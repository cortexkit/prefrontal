use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use super::SpecCtx;

/// One complete section body received through the merge session's tool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecSectionEmission {
    pub section_name: String,
    pub body: String,
    pub tool_call_id: String,
}

/// A copy of the emissions observed for one merge attempt. The copy keeps tool
/// ingress independent from the state lock and lets the final reply perform its
/// authority checks without losing a partial fold on an error.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpecMergeEmissionSnapshot {
    pub emissions: Vec<SpecSectionEmission>,
    pub bodies: BTreeMap<String, String>,
    pub tool_call_count: usize,
    pub budget: usize,
}

impl SpecMergeEmissionSnapshot {
    /// Build the merge view from durable rows. A provider retry under a fresh
    /// tool-call id is retained in the ledger but folded here so it does not
    /// consume a second logical budget slot.
    pub fn from_durable(
        records: Vec<prefrontal_core_store::SpecMergeEmissionRecord>,
        budget: usize,
    ) -> Self {
        // The ledger returns rows in ascending sequence order. Keep the last
        // copy of each body so a rewrite back to an earlier body still wins.
        let mut seen = BTreeSet::new();
        let mut emissions = records
            .into_iter()
            .rev()
            .filter_map(|record| {
                let key = (record.section_name.clone(), record.body.clone());
                seen.insert(key).then_some(SpecSectionEmission {
                    section_name: record.section_name,
                    body: record.body,
                    tool_call_id: record.tool_call_id,
                })
            })
            .collect::<Vec<_>>();
        emissions.reverse();
        let mut bodies: BTreeMap<String, String> = BTreeMap::new();
        for emission in &emissions {
            if let Some(existing) = bodies
                .keys()
                .find(|name| name.eq_ignore_ascii_case(&emission.section_name))
            {
                bodies.insert(existing.clone(), emission.body.clone());
            } else {
                bodies.insert(emission.section_name.clone(), emission.body.clone());
            }
        }
        Self {
            tool_call_count: emissions.len(),
            budget,
            emissions,
            bodies,
        }
    }
}

/// The final skeleton selects sections; each selected section must either have
/// a changed tool body or an explicit named suppression in the skeleton reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecEmissionPostcondition {
    pub missing_or_unchanged: Vec<String>,
    pub tool_call_count: usize,
    pub budget: usize,
}

/// SHA-256 over the exact UTF-8 body bytes. Comparing digests, rather than
/// normalized text, makes an accidental no-op emission visible to the round
/// report while preserving markdown whitespace as authored.
pub fn section_body_digest(body: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(body.as_bytes()))
}

pub fn emit_section_tool_budget(selected_section_count: usize) -> usize {
    selected_section_count.saturating_mul(2).saturating_add(4)
}

/// Every section may grow to at least this many bytes in a round, even when the
/// fold has no headroom left, so a short section can still be rewritten with a
/// few more words. The same value is the weight a small or new section carries
/// when the remaining headroom is shared out.
pub const SPEC_SECTION_BUDGET_FLOOR_BYTES: usize = 2_048;

/// The byte budget one section body gets for a merge round.
///
/// Answering blockers tends to append to a few sections every round until the
/// whole fold crosses its ceiling and the merge is re-asked after the fact. The
/// budget spreads the remaining headroom under `ceiling_bytes` across the
/// sections in proportion to their current size: a section may grow to its
/// current size plus its share. As the fold approaches the ceiling the share
/// shrinks toward nothing, so large sections must be consolidated instead of
/// extended. Sections smaller than [`SPEC_SECTION_BUDGET_FLOOR_BYTES`] (and
/// sections the fold does not have yet) are treated as that size, which keeps
/// them editable at any fold size.
///
/// `counted_sizes` holds the current byte size of every section the fold
/// ceiling counts; `section` is matched case-insensitively.
pub fn spec_section_byte_budget(
    counted_sizes: &BTreeMap<String, usize>,
    section: &str,
    ceiling_bytes: usize,
) -> usize {
    let section = section.trim();
    let total = counted_sizes.values().sum::<usize>();
    let headroom = ceiling_bytes.saturating_sub(total);
    let weighted = |bytes: usize| bytes.max(SPEC_SECTION_BUDGET_FLOOR_BYTES);
    let current = counted_sizes
        .iter()
        .find(|(name, _)| name.trim().eq_ignore_ascii_case(section))
        .map(|(_, bytes)| *bytes);
    let mut weight_total = counted_sizes.values().copied().map(weighted).sum::<usize>();
    if current.is_none() {
        weight_total = weight_total.saturating_add(SPEC_SECTION_BUDGET_FLOOR_BYTES);
    }
    let weight = weighted(current.unwrap_or(0));
    let share = if weight_total == 0 {
        headroom
    } else {
        // u128 keeps the product exact for any realistic fold size.
        (headroom as u128 * weight as u128 / weight_total as u128) as usize
    };
    weight.saturating_add(share)
}

/// Decode the final merge reply.
///
/// The reply must be exactly one JSON value. One tolerance applies: the whole
/// reply may be a single fenced block (```json or a bare ```), because models
/// routinely wrap their final object that way and refusing it re-runs the
/// whole merge. Text before or after the fence, a second fence, or more than
/// one value inside the fence is still refused: JSON embedded in prose could
/// carry a section body outside the emit_section ledger.
pub fn decode_spec_merge_reply_json(text: &str) -> Result<serde_json::Value, serde_json::Error> {
    let trimmed = text.trim();
    let strict = serde_json::from_str::<serde_json::Value>(trimmed);
    if strict.is_ok() {
        return strict;
    }
    single_json_fence_body(trimmed)
        .map(|body| serde_json::from_str::<serde_json::Value>(body.trim()))
        .unwrap_or(strict)
}

/// The inner text of a reply that is one fenced block and nothing else.
fn single_json_fence_body(trimmed: &str) -> Option<&str> {
    let rest = trimmed.strip_prefix("```")?;
    let (language, body) = rest.split_once('\n')?;
    let language = language.trim();
    if !(language.is_empty() || language.eq_ignore_ascii_case("json")) {
        return None;
    }
    let body = body.trim_end().strip_suffix("```")?;
    // A fence marker inside the body means more than one block was returned.
    // Backticks inside a JSON string are a code block quoted in a value, not a
    // second fence, so they do not refuse the reply.
    prefrontal_base::gather::reply::first_fence_outside_json_string(body)
        .is_none()
        .then_some(body)
}

pub fn check_emission_postcondition(
    selected_sections: &[String],
    previous_bodies: &BTreeMap<String, String>,
    snapshot: &SpecMergeEmissionSnapshot,
    suppressions: &BTreeMap<String, String>,
) -> SpecEmissionPostcondition {
    let mut selected = Vec::new();
    let mut seen = BTreeSet::new();
    for section in selected_sections {
        let normalized = section.trim().to_ascii_lowercase();
        if !normalized.is_empty() && seen.insert(normalized) {
            selected.push(section.trim().to_string());
        }
    }
    let missing_or_unchanged = selected
        .into_iter()
        .filter(|section| {
            if suppressions.iter().any(|(name, reason)| {
                name.eq_ignore_ascii_case(section) && !reason.trim().is_empty()
            }) {
                return false;
            }
            let Some(emitted) = snapshot
                .bodies
                .iter()
                .find(|(name, body)| name.eq_ignore_ascii_case(section) && !body.trim().is_empty())
                .map(|(_, body)| body)
            else {
                return true;
            };
            let previous = previous_bodies
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(section))
                .map(|(_, body)| body.as_str());
            previous.is_some_and(|previous| {
                section_body_digest(previous) == section_body_digest(emitted)
            })
        })
        .collect();
    SpecEmissionPostcondition {
        missing_or_unchanged,
        tool_call_count: snapshot.tool_call_count,
        budget: snapshot.budget,
    }
}

const BOOT_REPROBE_JITTER_MS: i64 = 5_000;
const MAX_FENCE_REPAIR_CAMPAIGNS: usize = 128;

/// A deferred spec-dispatch launch waits before the dispatcher tries the same
/// intent again. The intent ID is the durable retry identity; the campaign and
/// item identify the pending dispatch that owns the in-memory registration.
#[derive(Debug, Clone)]
struct SpecDispatchReprobe {
    campaign_id: String,
    item_id: String,
    due_at: i64,
}
prefrontal_core::held_bytes!(SpecDispatchReprobe {
    campaign_id,
    item_id
});

#[derive(PartialEq, Eq)]
pub(crate) enum SliceFenceRepairSource {
    Document(blake3::Hash),
    AppendOnlyFiles(Vec<String>),
}

#[derive(PartialEq, Eq)]
struct SliceFenceRepair {
    revision: i64,
    slice_ids: Vec<(usize, String)>,
    source: SliceFenceRepairSource,
}
prefrontal_core::held_bytes!(SliceFenceRepair { slice_ids });

/// Specification-pipeline mutable process state.
///
/// The registry is private to this component. Its operations copy identifiers
/// out of the lock and perform one state transition, so callers cannot retain a
/// lock or recover a general-purpose store handle.
#[derive(Clone)]
pub struct Spec {
    spec_dispatch_reprobes: Arc<Mutex<HashMap<String, SpecDispatchReprobe>>>,
    /// The last intent a due re-probe pass returned. The next pass starts after
    /// it, so re-probes that stay due cannot keep the rest from their turn.
    reprobe_cursor: Arc<Mutex<Option<String>>>,
    slice_fence_repairs: Arc<Mutex<HashMap<String, SliceFenceRepair>>>,
}

impl Spec {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("spec.dispatch_reprobes", &self.spec_dispatch_reprobes);
        report.collection("spec.fence_repairs", &self.slice_fence_repairs);
    }
}

impl Default for Spec {
    fn default() -> Self {
        Self {
            spec_dispatch_reprobes: Arc::new(Mutex::new(HashMap::new())),
            reprobe_cursor: Arc::new(Mutex::new(None)),
            slice_fence_repairs: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

impl Spec {
    /// Minted fences are immutable within a graph. Repair once per slice set and
    /// revision in this process; a restart or failed repair must try again.
    pub(crate) fn repair_slice_fences_once<E>(
        &self,
        campaign_id: &str,
        revision: i64,
        slice_ids: Vec<(usize, String)>,
        source: SliceFenceRepairSource,
        repair: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        let key = SliceFenceRepair {
            revision,
            slice_ids,
            source,
        };
        let mut repaired = self
            .slice_fence_repairs
            .lock()
            .expect("slice fence repairs poisoned");
        if repaired.get(campaign_id) == Some(&key) {
            return Ok(());
        }
        repair()?;
        if repaired.len() >= MAX_FENCE_REPAIR_CAMPAIGNS && !repaired.contains_key(campaign_id) {
            // A miss repeats the idempotent fence repair; no dispatch depends
            // on which campaign stays cached when the sweep hasn't kept up.
            if let Some(evicted) = repaired.keys().next().cloned() {
                repaired.remove(&evicted);
            }
        }
        repaired.insert(campaign_id.to_string(), key);
        Ok(())
    }

    pub(crate) fn evict_slice_fence_repair(&self, campaign_id: &str) {
        self.slice_fence_repairs
            .lock()
            .expect("slice fence repairs poisoned")
            .remove(campaign_id);
    }

    pub(crate) fn evict_ended_slice_fence_repairs(
        &self,
        store: &prefrontal_core_store::AlfonsoCoreStore,
    ) {
        let ids = self
            .slice_fence_repairs
            .lock()
            .expect("slice fence repairs poisoned")
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        let Ok(ended) = store.ended_or_missing_consult_ids(&ids) else {
            return;
        };
        if !ended.is_empty() {
            let mut repaired = self
                .slice_fence_repairs
                .lock()
                .expect("slice fence repairs poisoned");
            for id in ended {
                repaired.remove(&id);
            }
        }
    }

    /// Rebuild one process-local registration from its durable intent after boot.
    /// A short deterministic spread avoids sending every recovered campaign into
    /// the dispatcher on the same scheduler tick.
    pub fn reseed_spec_dispatch_reprobe(
        &self,
        intent_id: &str,
        campaign_id: &str,
        item_id: &str,
        now: i64,
    ) -> bool {
        let jitter = intent_id.bytes().fold(0_u64, |hash, byte| {
            hash.wrapping_mul(31).wrapping_add(u64::from(byte))
        }) % (BOOT_REPROBE_JITTER_MS as u64 + 1);
        let reprobe = SpecDispatchReprobe {
            campaign_id: campaign_id.to_owned(),
            item_id: item_id.to_owned(),
            due_at: now.saturating_add(jitter as i64),
        };
        let mut reprobes = self
            .spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned");
        if reprobes.contains_key(intent_id) {
            return false;
        }
        reprobes.insert(intent_id.to_owned(), reprobe);
        true
    }

    /// Arm the shared re-probe cadence for one deferred spec-dispatch intent.
    /// Re-reading an existing environment fault keeps its original due time,
    /// while a fresh launch deferral moves an already-due intent forward.
    pub fn arm_spec_dispatch_reprobe(
        &self,
        ctx: &dyn SpecCtx,
        intent_id: &str,
        campaign_id: &str,
        item_id: &str,
        due_at_base: i64,
    ) {
        let due_at = due_at_base.saturating_add(ctx.spec_dispatch_reprobe_delay_ms());
        self.spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .entry(intent_id.to_owned())
            .and_modify(|reprobe| {
                if due_at > reprobe.due_at {
                    reprobe.due_at = due_at;
                }
            })
            .or_insert_with(|| SpecDispatchReprobe {
                campaign_id: campaign_id.to_owned(),
                item_id: item_id.to_owned(),
                due_at,
            });
    }

    /// True while a named intent remains inside its re-probe wait window.
    pub fn spec_dispatch_reprobe_waiting(&self, intent_id: &str, now: i64) -> bool {
        self.spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .get(intent_id)
            .is_some_and(|reprobe| reprobe.due_at > now)
    }

    /// True while any previous dispatch for one item still owns the shared
    /// re-probe window. This stops a failed environment-fault attempt from
    /// claiming its successor before the same cadence is due.
    pub fn spec_dispatch_item_reprobe_waiting(
        &self,
        campaign_id: &str,
        item_id: &str,
        now: i64,
    ) -> bool {
        self.spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .values()
            .any(|reprobe| {
                reprobe.campaign_id == campaign_id
                    && reprobe.item_id == item_id
                    && reprobe.due_at > now
            })
    }

    /// Return deferred launch identities that are ready for a cadence retry.
    /// Entries remain armed until a launch succeeds or the intent leaves pending,
    /// which makes a missed kick self-heal on the next recovery pass. When more
    /// are due than `limit`, passes take them in turn by intent id, starting after
    /// the last one the previous pass took.
    pub fn due_spec_dispatch_reprobe_intents(&self, now: i64, limit: usize) -> Vec<String> {
        let mut due = self
            .spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .iter()
            .filter(|(_, reprobe)| reprobe.due_at <= now)
            .map(|(intent_id, _)| intent_id.clone())
            .collect::<Vec<_>>();
        due.sort_unstable();
        let mut cursor = self
            .reprobe_cursor
            .lock()
            .expect("spec dispatch re-probe cursor poisoned");
        let start = cursor.as_deref().map_or(0, |last| {
            due.partition_point(|intent_id| intent_id.as_str() <= last)
        });
        due.rotate_left(start);
        due.truncate(limit.max(1));
        *cursor = due.last().cloned();
        due
    }

    pub fn spec_dispatch_reprobe_campaign(&self, intent_id: &str) -> Option<String> {
        self.spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .get(intent_id)
            .map(|reprobe| reprobe.campaign_id.clone())
    }

    pub fn clear_spec_dispatch_reprobe(&self, intent_id: &str) {
        self.spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .remove(intent_id);
    }

    /// One item has one live dispatch path. Clearing all of its registrations
    /// prevents a failed predecessor from waking a campaign after its successor
    /// launched successfully.
    pub fn clear_spec_dispatch_reprobes_for_item(&self, campaign_id: &str, item_id: &str) {
        self.spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .retain(|_, reprobe| reprobe.campaign_id != campaign_id || reprobe.item_id != item_id);
    }

    /// A paused or escalation-parked campaign launches nothing, so a re-probe of
    /// it would stay due and be driven for nothing on every pass. Its re-probes
    /// are armed again from the durable intents when it resumes.
    pub fn clear_spec_dispatch_reprobes_for_campaign(&self, campaign_id: &str) -> usize {
        let mut reprobes = self
            .spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned");
        let before = reprobes.len();
        reprobes.retain(|_, reprobe| reprobe.campaign_id != campaign_id);
        before - reprobes.len()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn has_spec_dispatch_reprobe(&self, intent_id: &str) -> bool {
        self.spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .contains_key(intent_id)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn make_spec_dispatch_reprobe_due(&self, intent_id: &str) {
        if let Some(reprobe) = self
            .spec_dispatch_reprobes
            .lock()
            .expect("spec dispatch re-probes poisoned")
            .get_mut(intent_id)
        {
            reprobe.due_at = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{SliceFenceRepairSource, Spec, SpecCtx};

    #[test]
    fn fence_repair_cache_bounds_distinct_dispatched_campaigns() {
        let spec = Spec::default();
        let mut repairs = 0;
        let mut repair = |campaign: &str| {
            spec.repair_slice_fences_once(
                campaign,
                1,
                vec![(1, format!("{campaign}:s1"))],
                SliceFenceRepairSource::AppendOnlyFiles(vec![]),
                || {
                    repairs += 1;
                    Ok::<_, ()>(())
                },
            )
            .unwrap();
        };
        for i in 0..129 {
            repair(&format!("ct_{i:03}"));
        }
        assert!(spec.slice_fence_repairs.lock().unwrap().len() <= 128);
        let retained = spec
            .slice_fence_repairs
            .lock()
            .unwrap()
            .keys()
            .next()
            .unwrap()
            .clone();
        repair(&retained);
        assert_eq!(repairs, 129, "a retained campaign repeats its fence reads");
    }

    #[test]
    fn fence_repair_cache_evicts_ended_and_missing_campaigns_not_active_ones() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

        let scratch = ScratchDir::new("ended-fence-repairs");
        let store = open_migrated_for_tests(&dev_descriptor(
            "ended-fence-repairs",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store.with_board_write_for_test(|conn| conn.execute_batch(
            "INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,
              prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,
              caller_project_id,caller_project_id_provisional,available_models_json,round)
             VALUES ('ended','spec','test','/fixture','{}','{}','done',1,1,'/fixture','fixture',0,'[]',0),
                    ('active','spec','test','/fixture','{}','{}','dispatch',1,1,'/fixture','fixture',0,'[]',0);",
        )).unwrap();
        let spec = Spec::default();
        for id in ["ended", "active", "missing"] {
            spec.repair_slice_fences_once(
                id,
                1,
                vec![(1, format!("{id}:s1"))],
                SliceFenceRepairSource::AppendOnlyFiles(vec![]),
                || Ok::<_, ()>(()),
            )
            .unwrap();
        }
        spec.evict_ended_slice_fence_repairs(&store);
        let cached = spec.slice_fence_repairs.lock().unwrap();
        assert_eq!(cached.len(), 1);
        assert!(cached.contains_key("active"));
    }

    struct TestCtx;

    impl SpecCtx for TestCtx {
        fn spec_dispatch_reprobe_delay_ms(&self) -> i64 {
            50
        }
    }

    #[test]
    fn boot_reseed_is_idempotent_and_due_within_the_jitter_window() {
        let spec = Spec::default();
        assert!(spec.reseed_spec_dispatch_reprobe(
            "intent-reseed",
            "campaign-reseed",
            "item-reseed",
            100,
        ));
        assert!(!spec.reseed_spec_dispatch_reprobe(
            "intent-reseed",
            "campaign-reseed",
            "item-reseed",
            200,
        ));
        assert_eq!(
            spec.due_spec_dispatch_reprobe_intents(5_100, 1),
            vec!["intent-reseed".to_owned()]
        );
    }

    #[test]
    fn selected_sections_need_changed_digest_or_named_suppression() {
        let previous = std::collections::BTreeMap::from([
            ("design".to_string(), "old design".to_string()),
            ("interfaces".to_string(), "old interfaces".to_string()),
        ]);
        let snapshot = super::SpecMergeEmissionSnapshot {
            bodies: std::collections::BTreeMap::from([
                ("design".to_string(), "old design".to_string()),
                ("interfaces".to_string(), "new interfaces".to_string()),
            ]),
            tool_call_count: 7,
            budget: 10,
            ..Default::default()
        };
        let missing = super::check_emission_postcondition(
            &["design".to_string(), "interfaces".to_string()],
            &previous,
            &snapshot,
            &std::collections::BTreeMap::new(),
        );
        assert_eq!(missing.missing_or_unchanged, vec!["design"]);
        let suppressed = super::check_emission_postcondition(
            &["design".to_string(), "interfaces".to_string()],
            &previous,
            &snapshot,
            &std::collections::BTreeMap::from([(
                "design".to_string(),
                "unchanged by named authority".to_string(),
            )]),
        );
        assert!(suppressed.missing_or_unchanged.is_empty());
        assert_eq!((suppressed.tool_call_count, suppressed.budget), (7, 10));
    }

    fn sizes(entries: &[(&str, usize)]) -> std::collections::BTreeMap<String, usize> {
        entries
            .iter()
            .map(|(name, bytes)| (name.to_string(), *bytes))
            .collect()
    }

    #[test]
    fn section_budget_is_current_size_plus_a_size_weighted_share_of_headroom() {
        // 60 KB of 100 KB used: 40 KB of headroom split 40/20 by size.
        let fold = sizes(&[("constraints", 40_000), ("design", 20_000)]);
        assert_eq!(
            super::spec_section_byte_budget(&fold, "constraints", 100_000),
            40_000 + 40_000 * 40_000 / 60_000
        );
        assert_eq!(
            super::spec_section_byte_budget(&fold, "Design", 100_000),
            20_000 + 40_000 * 20_000 / 60_000
        );
    }

    #[test]
    fn section_budget_shrinks_as_the_fold_approaches_the_ceiling() {
        let roomy = sizes(&[("constraints", 40_000), ("design", 20_000)]);
        let tight = sizes(&[("constraints", 60_000), ("design", 36_000)]);
        let full = sizes(&[("constraints", 64_000), ("design", 40_000)]);
        let growth = |fold: &std::collections::BTreeMap<String, usize>| {
            super::spec_section_byte_budget(fold, "constraints", 100_000) - fold["constraints"]
        };
        assert!(
            growth(&roomy) > growth(&tight),
            "less headroom must mean less growth"
        );
        assert!(growth(&tight) > 0);
        assert_eq!(
            growth(&full),
            0,
            "a fold at or over the ceiling allows no growth"
        );
    }

    #[test]
    fn small_and_new_sections_keep_the_floor_when_the_fold_is_full() {
        let full = sizes(&[("constraints", 99_700), ("summary", 300)]);
        assert_eq!(
            super::spec_section_byte_budget(&full, "summary", 100_000),
            super::SPEC_SECTION_BUDGET_FLOOR_BYTES
        );
        assert_eq!(
            super::spec_section_byte_budget(&full, "risks", 100_000),
            super::SPEC_SECTION_BUDGET_FLOOR_BYTES
        );
    }

    #[test]
    fn merge_reply_decoder_accepts_one_whole_reply_fence() {
        let plain = super::decode_spec_merge_reply_json(" {\"a\": 1} ").unwrap();
        assert_eq!(plain["a"], 1);
        let fenced = super::decode_spec_merge_reply_json("```json\n{\"a\": 2}\n```\n").unwrap();
        assert_eq!(fenced["a"], 2);
        let bare = super::decode_spec_merge_reply_json("```\n{\"a\": 3}\n```").unwrap();
        assert_eq!(bare["a"], 3);
        // A code block quoted inside a string value is not a second fence.
        let quoted = super::decode_spec_merge_reply_json(
            "```json\n{\"body\": \"Run:\\n```sh\\ncargo test\\n```\"}\n```",
        )
        .unwrap();
        assert_eq!(quoted["body"], "Run:\n```sh\ncargo test\n```");
    }

    #[test]
    fn merge_reply_decoder_refuses_prose_other_languages_and_multiple_objects() {
        for refused in [
            "Here is the merge:\n```json\n{\"a\": 1}\n```",
            "```json\n{\"a\": 1}\n```\nDone.",
            "```json\n{\"a\": 1}\n```\n```json\n{\"b\": 2}\n```",
            "```json\n{\"a\": 1}\n{\"b\": 2}\n```",
            "```markdown\n{\"a\": 1}\n```",
            "{\"a\": 1} {\"b\": 2}",
            "prose {\"a\": 1}",
        ] {
            assert!(
                super::decode_spec_merge_reply_json(refused).is_err(),
                "must refuse {refused:?}"
            );
        }
    }

    #[test]
    fn dispatch_reprobe_state_stays_private_to_spec() {
        let spec = Spec::default();
        spec.arm_spec_dispatch_reprobe(&TestCtx, "intent-1", "campaign-1", "item-1", 100);

        assert!(spec.spec_dispatch_reprobe_waiting("intent-1", 149));
        assert!(!spec.spec_dispatch_reprobe_waiting("intent-1", 150));
        assert_eq!(
            spec.due_spec_dispatch_reprobe_intents(150, 1),
            vec!["intent-1".to_owned()]
        );
        assert_eq!(
            spec.spec_dispatch_reprobe_campaign("intent-1"),
            Some("campaign-1".to_owned())
        );

        spec.clear_spec_dispatch_reprobes_for_item("campaign-1", "item-1");
        assert!(!spec.has_spec_dispatch_reprobe("intent-1"));
    }

    /// A pass whose drives change nothing (a paused or escalation-parked
    /// campaign) leaves its re-probes armed and due. Every due re-probe must
    /// still get a turn when more are due than one pass takes.
    #[test]
    fn due_reprobes_beyond_one_pass_limit_all_get_a_turn() {
        let spec = Spec::default();
        for index in 0..9 {
            spec.arm_spec_dispatch_reprobe(
                &TestCtx,
                &format!("intent-{index}"),
                &format!("campaign-{index}"),
                "item",
                100,
            );
        }
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..20 {
            seen.extend(spec.due_spec_dispatch_reprobe_intents(1_000, 8));
        }
        assert_eq!(
            seen.len(),
            9,
            "one due re-probe is never returned while eight others stay due: {seen:?}"
        );
    }

    #[test]
    fn a_section_reemitted_after_another_body_folds_its_final_body() {
        let record = |seq: i64, body: &str| prefrontal_core_store::SpecMergeEmissionRecord {
            attempt_id: "attempt".into(),
            tool_call_id: format!("call-{seq}"),
            section_name: "design".into(),
            body: body.into(),
            seq,
            created_at_ms: seq,
        };
        let full = "full revised design body";
        let snapshot = super::SpecMergeEmissionSnapshot::from_durable(
            vec![record(0, full), record(1, "(unchanged)"), record(2, full)],
            6,
        );
        assert_eq!(
            snapshot.bodies.get("design").map(String::as_str),
            Some(full),
            "the postcondition must see the final body, not the placeholder"
        );
        assert_eq!(snapshot.tool_call_count, 2);
        let last = snapshot.emissions.last().unwrap();
        assert_eq!(last.body, full);
        assert_eq!(last.tool_call_id, "call-2");
    }
}
