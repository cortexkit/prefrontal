//! Evidence that the module itself puts into a consult: the frozen includes, the
//! comparison diff and the files a prompt names.

use prefrontal_core::consult::evidence::evidence_source_fingerprint;
use prefrontal_core::consult::store::{ConsultStoreError, ConsultStoreResult};
use prefrontal_core::consult::types::EvidenceDraft;
use prefrontal_core::evidence::types::EvidenceUnit;
use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::Value;

use super::{err, evidence_publication_fingerprint, existing_evidence_id, invariant};
use crate::spec_decision::{insert_spec_decision_conn, InsertSpecDecisionInput};
use crate::AlfonsoCoreStore;

const INCLUDE_KINDS: &[&str] = &["include", "image_include"];
const COMPARISON_KINDS: &[&str] = &["git_fact"];

/// What a new consult needs from its first moment. It is written in the transaction
/// that inserts the consult, so that a stop can't leave a consult whose manifest
/// names files that nobody will ever store, and a refused consult leaves nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct ConsultAdmission<'a> {
    /// The comparison diff, which readers see before the included files.
    pub comparison: &'a [EvidenceDraft],
    pub includes: &'a [EvidenceDraft],
    /// Rulings and withdrawals that a refire adds to the ledger of its source. They
    /// exist only if this successor does.
    pub refire_decisions: &'a [InsertSpecDecisionInput],
}

impl ConsultAdmission<'_> {
    pub(super) fn write_tx(
        &self,
        tx: &Transaction<'_>,
        consult_id: &str,
        now: i64,
    ) -> rusqlite::Result<()> {
        for (producer_key, kinds, drafts) in [
            ("comparison", COMPARISON_KINDS, self.comparison),
            ("include", INCLUDE_KINDS, self.includes),
        ] {
            if !drafts.is_empty() {
                seed_module_evidence_tx(tx, consult_id, producer_key, kinds, drafts, now)?;
            }
        }
        for decision in self.refire_decisions {
            // Readers count an entry for the first successor that is not older than the
            // entry. With the same time, that is this one.
            let decision = InsertSpecDecisionInput {
                created_at_ms: now,
                ..decision.clone()
            };
            insert_spec_decision_conn(tx, &decision)?;
        }
        Ok(())
    }
}

impl AlfonsoCoreStore {
    /// Idempotently publish frozen includes before gatherer units claim a sequence.
    pub fn seed_include_evidence(
        &self,
        consult_id: &str,
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> Result<Vec<String>, ConsultStoreError> {
        self.seed_module_evidence(consult_id, "include", INCLUDE_KINDS, drafts, now)
    }

    /// Reserve the module-produced comparison diff before whole-file context.
    pub fn seed_comparison_evidence(
        &self,
        consult_id: &str,
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> Result<Vec<String>, ConsultStoreError> {
        self.seed_module_evidence(consult_id, "comparison", COMPARISON_KINDS, drafts, now)
    }

    /// Publish the units that record how the files a consult prompt mentions were
    /// sent to the panel (whole includes, symbol signatures, search-selected
    /// snippets and traces, and omissions for what was left out), all in one
    /// transaction so a placement is recorded entirely or not at all. Repeated
    /// calls are idempotent for byte-identical drafts.
    pub fn seed_named_path_evidence(
        &self,
        consult_id: &str,
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> Result<Vec<String>, ConsultStoreError> {
        self.seed_module_evidence(
            consult_id,
            "named-path",
            &[
                "include",
                "signature",
                "snippet",
                "search_trace",
                "omission",
            ],
            drafts,
            now,
        )
    }

    fn seed_module_evidence(
        &self,
        consult_id: &str,
        producer_key: &str,
        kinds: &[&str],
        drafts: &[EvidenceDraft],
        now: i64,
    ) -> ConsultStoreResult<Vec<String>> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let published =
                seed_module_evidence_tx(&tx, consult_id, producer_key, kinds, drafts, now)?;
            tx.commit_input()?;
            Ok(published)
        })
        .map_err(err)
    }
}

/// Publish evidence units the module produced itself (not a gatherer) under
/// `producer_key`, refusing any unit whose kind is not in `kinds`.
fn seed_module_evidence_tx(
    tx: &Transaction<'_>,
    consult_id: &str,
    producer_key: &str,
    kinds: &[&str],
    drafts: &[EvidenceDraft],
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut next: i64 = tx
        .query_row(
            "SELECT next_unit_seq FROM consult WHERE consult_id=?1",
            params![consult_id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| invariant(format!("{producer_key} evidence consult does not exist")))?;
    let mut published = Vec::with_capacity(drafts.len());
    for draft in drafts {
        if !kinds.contains(&draft.kind.as_str()) {
            return Err(invariant(format!(
                "seed {producer_key} evidence received a {} unit",
                draft.kind
            )));
        }
        let mut value: Value = serde_json::from_str(&draft.unit_json).map_err(invariant)?;
        if value.get("kind").and_then(Value::as_str) != Some(draft.kind.as_str()) {
            return Err(invariant(format!(
                "{producer_key} evidence JSON kind does not match its draft"
            )));
        }
        let source_fingerprint = evidence_source_fingerprint(&value).map_err(invariant)?;
        if source_fingerprint != draft.source_fingerprint {
            return Err(invariant(format!(
                "{producer_key} evidence source fingerprint does not match its bytes"
            )));
        }
        let fingerprint = evidence_publication_fingerprint(&source_fingerprint, &draft.unit_json);
        if let Some(unit_id) = existing_evidence_id(tx, consult_id, producer_key, &fingerprint)? {
            published.push(unit_id);
            continue;
        }
        let unit_id = format!("ev-{next}");
        if let Some(object) = value.as_object_mut() {
            object.insert("id".into(), Value::String(unit_id.clone()));
        }
        serde_json::from_value::<EvidenceUnit>(value.clone()).map_err(invariant)?;
        tx.execute(
            "INSERT INTO consult_evidence
             (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
             VALUES (?1,?2,?3,?7,?4,?8,?5,?6)",
            params![
                consult_id,
                unit_id,
                next,
                serde_json::to_string(&value).map_err(invariant)?,
                fingerprint,
                now,
                draft.kind,
                producer_key
            ],
        )?;
        published.push(unit_id);
        next += 1;
    }
    tx.execute(
        "UPDATE consult SET next_unit_seq=?2,updated_at=?3 WHERE consult_id=?1",
        params![consult_id, next, now],
    )?;
    Ok(published)
}
