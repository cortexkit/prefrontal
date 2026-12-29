//! The entries a refire adds to the ledger of its source campaign: the rulings it
//! supplies and the inherited rulings it withdraws. They are worked out in memory for
//! the successor's draft, and the store writes them only together with the successor.
//! A refused refire therefore changes nothing that the next one obeys, and of two
//! refires that race, only the winner's rulings are recorded.

use super::*;

pub(super) struct SpecRefireLedger {
    source_id: String,
    round_cursor: i64,
    /// The stored entries in ledger order, followed by the added ones.
    entries: Vec<SpecDecisionRecord>,
    stored: usize,
    /// Round and sequence of the entries that count. An entry whose refire never took
    /// effect stays stored, but no reader sees it.
    effective: BTreeSet<(i64, i64)>,
}

impl SpecRefireLedger {
    pub(super) fn load(
        store: &AlfonsoCoreStore,
        source: &CampaignRecord,
    ) -> Result<Self, ManagerOpError> {
        let entries = store
            .list_spec_decisions(&source.campaign_id)
            .map_err(ManagerOpError::store)?;
        let effective = spec_lineage_decisions(store, source, None)?
            .pop()
            .unwrap_or_default()
            .iter()
            .map(|d| (d.round_index, d.seq))
            .collect();
        Ok(Self {
            source_id: source.campaign_id.clone(),
            round_cursor: source.round_cursor,
            stored: entries.len(),
            entries,
            effective,
        })
    }

    pub(super) fn added(&self) -> &[SpecDecisionRecord] {
        &self.entries[self.stored..]
    }

    /// Add the rulings that an older fold holds only as text, then the rulings file.
    pub(super) fn supply_rulings(
        &mut self,
        source: &CampaignRecord,
        document: &SpecDocument,
        file: Option<(&str, String)>,
    ) -> Vec<(i64, i64)> {
        let legacy_path = source.spec_draft_path.as_deref().unwrap_or_default();
        for body in legacy_supplied_rulings(document) {
            self.supply(legacy_path, body, true);
        }
        // A rulings file holding only front matter sets the evidence list and
        // records no ruling.
        file.filter(|(_, body)| !body.trim().is_empty())
            .and_then(|(path, body)| self.supply(path, body, false))
            .into_iter()
            .collect()
    }

    /// Add a supplied input and return its round and sequence, also when an identical
    /// input is recorded and counts already. A legacy import is not a fresh ruling and
    /// returns nothing.
    pub(super) fn supply(&mut self, path: &str, body: String, legacy: bool) -> Option<(i64, i64)> {
        let provenance = if legacy {
            "legacy_generated_section"
        } else {
            "supplied_file"
        };
        let recorded = self
            .entries
            .iter()
            .rev()
            .take(if legacy { usize::MAX } else { 1 })
            .find(|d| {
                d.kind == SpecDecisionKind::SuppliedRuling
                    && self.effective.contains(&(d.round_index, d.seq))
                    && d.payload_text == body
                    && serde_json::from_str::<Value>(d.trigger.as_deref().unwrap_or(""))
                        .ok()
                        .is_some_and(|p| p["source_path"] == path && p["provenance"] == provenance)
            })
            .map(|d| (d.round_index, d.seq));
        let position = recorded.unwrap_or_else(|| {
            let order = self.entries.iter().map(|d| d.seq).max().unwrap_or(-1) + 1;
            let round_index = self
                .entries
                .iter()
                .map(|d| d.round_index)
                .max()
                .unwrap_or(0)
                .max(self.round_cursor);
            let trigger = json!({"source_path":path,"provenance":provenance,"order":order,"body_bytes":body.len(),"boundary":"ledger_payload"});
            self.add(
                round_index,
                SpecDecisionKind::SuppliedRuling,
                trigger.to_string(),
                body,
                "chair",
            )
        });
        (!legacy).then_some(position)
    }

    /// Withdraw inherited rulings. The store keeps an identical decision only once per
    /// round. A withdrawn ruling can't be withdrawn again, so an identical entry came
    /// with a refire that never took effect, and this one needs another round to count.
    pub(super) fn withdraw(&mut self, ids: &BTreeSet<String>) {
        if ids.is_empty() {
            return;
        }
        let payload = json!(ids).to_string();
        let mut round_index = self.round_cursor.max(0);
        while self.entries.iter().any(|d| {
            d.round_index == round_index
                && d.trigger.as_deref() == Some(SPEC_RULING_WITHDRAWAL_TRIGGER)
                && d.payload_text == payload
        }) {
            round_index += 1;
        }
        self.add(
            round_index,
            SpecDecisionKind::Override,
            SPEC_RULING_WITHDRAWAL_TRIGGER.to_string(),
            payload,
            "campaign_owner",
        );
    }

    /// Append an entry at the position the store will give it.
    fn add(
        &mut self,
        round_index: i64,
        kind: SpecDecisionKind,
        trigger: String,
        payload_text: String,
        actor: &str,
    ) -> (i64, i64) {
        let seq = self
            .entries
            .iter()
            .filter(|d| d.round_index == round_index)
            .map(|d| d.seq + 1)
            .max()
            .unwrap_or(0);
        self.entries.push(SpecDecisionRecord {
            campaign_id: self.source_id.clone(),
            round_index,
            seq,
            kind,
            // The store derives the edition when it inserts the entry.
            edition: String::new(),
            verdict: None,
            trigger: Some(trigger),
            trajectory_json: "[]".into(),
            novelty_rate: None,
            chair_supply_ids_json: "[]".into(),
            section_citations_json: "[]".into(),
            payload_text,
            actor: actor.into(),
            created_at_ms: now_ms(),
        });
        self.effective.insert((round_index, seq));
        (round_index, seq)
    }

    /// The added entries, for the store to insert in this order.
    pub(super) fn into_inserts(self) -> Vec<InsertSpecDecisionInput> {
        self.entries
            .into_iter()
            .skip(self.stored)
            .map(|entry| InsertSpecDecisionInput {
                campaign_id: entry.campaign_id,
                round_index: entry.round_index,
                kind: entry.kind,
                verdict: entry.verdict,
                trigger: entry.trigger,
                trajectory_json: entry.trajectory_json,
                novelty_rate: entry.novelty_rate,
                chair_supply_ids_json: entry.chair_supply_ids_json,
                section_citations_json: entry.section_citations_json,
                payload_text: entry.payload_text,
                actor: entry.actor,
                created_at_ms: entry.created_at_ms,
            })
            .collect()
    }
}

/// Tests build a ledger that earlier refires have written to without firing them.
#[cfg(any(test, feature = "test-support"))]
impl CampaignService {
    pub fn retain_spec_refire_rulings(
        &self,
        ports: &dyn CampaignPorts,
        source: &CampaignRecord,
        document: &SpecDocument,
        path: Option<&str>,
    ) -> Result<Vec<(i64, i64)>, ManagerOpError> {
        let mut ledger = SpecRefireLedger::load(ports.store(), source)?;
        let file = path
            .map(|path| read_spec_ruling_file(path).map(|body| (path, body)))
            .transpose()?;
        let supplied = ledger.supply_rulings(source, document, file);
        store_added_entries(ports, ledger)?;
        Ok(supplied)
    }

    pub fn retain_spec_refire_ruling_inputs(
        &self,
        ports: &dyn CampaignPorts,
        source: &CampaignRecord,
        inputs: Vec<(String, String, bool)>,
    ) -> Result<Vec<(i64, i64)>, ManagerOpError> {
        let mut ledger = SpecRefireLedger::load(ports.store(), source)?;
        let supplied = inputs
            .into_iter()
            .filter_map(|(path, body, legacy)| ledger.supply(&path, body, legacy))
            .collect();
        store_added_entries(ports, ledger)?;
        Ok(supplied)
    }
}

#[cfg(any(test, feature = "test-support"))]
fn store_added_entries(
    ports: &dyn CampaignPorts,
    ledger: SpecRefireLedger,
) -> Result<(), ManagerOpError> {
    for entry in ledger.into_inserts() {
        ports
            .store()
            .insert_spec_decision(&entry)
            .map_err(ManagerOpError::store)?;
    }
    Ok(())
}
