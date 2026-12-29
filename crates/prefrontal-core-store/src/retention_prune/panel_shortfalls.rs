use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

pub(super) struct RoundPayload {
    pub(super) panel: String,
    pub(super) runner_up: String,
    pub(super) shortfall: Option<String>,
    pub(super) meta: Option<String>,
    caller_names: Vec<String>,
}

pub(super) struct Compacted {
    pub(super) panel: Option<String>,
    pub(super) shortfall: Option<String>,
    pub(super) meta: Option<String>,
}

impl RoundPayload {
    pub(super) fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            panel: row.get(0)?,
            runner_up: row.get(1)?,
            shortfall: row.get(2)?,
            meta: row.get(3)?,
            caller_names: (4..8)
                .map(|col| row.get(col))
                .collect::<rusqlite::Result<_>>()?,
        })
    }

    pub(super) fn compacted(&self) -> Option<Compacted> {
        // If a member or runner-up cannot be decoded, we cannot tell which
        // candidate explanations belong to the models selected for this round.
        let mut panel: Vec<Value> = serde_json::from_str(&self.panel).ok()?;
        let runner_up: Vec<Value> = serde_json::from_str(&self.runner_up).ok()?;
        let mut shortfall = parse_optional(self.shortfall.as_deref())?;
        let mut meta = parse_optional(self.meta.as_deref())?;
        let mut keep = ProtectedRoutes {
            models: BTreeSet::new(),
            caller_names: self
                .caller_names
                .iter()
                .map(|name| name.to_ascii_lowercase())
                .collect(),
        };
        for member in panel
            .iter()
            .chain(&runner_up)
            .filter(|member| !member.is_null())
        {
            keep.add(member.get("routeKey")?.as_str()?);
            keep.routing_record(&member["promptParams"]["panel_record"]);
        }
        keep.routing_record(&meta["routing_v1_panel"]);

        let mut panel_changed = false;
        for member in &mut panel {
            if let Some(record) = member.pointer_mut("/promptParams/panel_record") {
                panel_changed |= compact_record(record, &keep);
            }
        }
        let meta_changed = meta
            .get_mut("routing_v1_panel")
            .is_some_and(|record| compact_record(record, &keep));
        let shortfall_changed = compact_shortfall(&mut shortfall, &keep);
        (panel_changed || meta_changed || shortfall_changed).then(|| Compacted {
            panel: panel_changed.then(|| Value::Array(panel).to_string()),
            shortfall: shortfall_changed.then(|| shortfall.to_string()),
            meta: meta_changed.then(|| meta.to_string()),
        })
    }
}

fn parse_optional(raw: Option<&str>) -> Option<Value> {
    raw.map_or(Some(Value::Null), |raw| serde_json::from_str(raw).ok())
}

struct ProtectedRoutes {
    models: BTreeSet<String>,
    caller_names: Vec<String>,
}

fn model_part(name: &str) -> &str {
    name.split_once('/').map_or(name, |(_, model)| model)
}

fn without_variant(name: &str) -> &str {
    name.split_once(':').map_or(name, |(model, _)| model)
}

impl ProtectedRoutes {
    fn add(&mut self, route: &str) {
        self.add_model(model_part(route));
    }

    fn add_model(&mut self, model: &str) {
        self.models
            .insert(without_variant(model).to_ascii_lowercase());
    }

    fn contains(&self, route: &str) -> bool {
        let name = without_variant(route).to_ascii_lowercase();
        let model = model_part(&name);
        self.models.contains(&name)
            || self.models.contains(model)
            || self.caller_names.iter().any(|text| text.contains(model))
    }

    fn routing_record(&mut self, record: &Value) {
        let seats = record["answer"]["seats"].as_array().into_iter().flatten();
        let replaced = record["history"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|entry| &entry["seat"]);
        for seat in seats.chain(replaced) {
            if let Some(model) = seat["answer"]["route"]["model"].as_str() {
                self.add_model(model);
            }
        }
        if let Some(excluded) = record["request"].get("exclude") {
            self.caller_names
                .push(excluded.to_string().to_ascii_lowercase());
        }
    }
}

fn compact_record(record: &mut Value, keep: &ProtectedRoutes) -> bool {
    // Reseating reconstructs its history from this answer. Its seats, policy,
    // and replacement history stay intact; only the initial rejection list ages.
    record
        .pointer_mut("/answer/shortfall")
        .is_some_and(|shortfall| compact_shortfall(shortfall, keep))
}

fn compact_shortfall(shortfall: &mut Value, keep: &ProtectedRoutes) -> bool {
    let mut changed = compact_causes(shortfall, keep);
    if let Some(detail) = shortfall.get_mut("detail") {
        changed |= compact_causes(detail, keep);
    }
    // Core mirrors Routing's detail for each unfilled slot. Preserve the slot
    // evidence and compact only the nested catalog list, just as on the answer.
    if let Some(causes) = shortfall.get_mut("causes").and_then(Value::as_array_mut) {
        for cause in causes
            .iter_mut()
            .filter(|cause| cause["source"] == "routing_shortfall")
        {
            if let Some(detail) = cause.get_mut("detail") {
                changed |= compact_causes(detail, keep);
            }
        }
    }
    changed
}

fn compact_causes(value: &mut Value, keep: &ProtectedRoutes) -> bool {
    let Some(object) = value.as_object_mut() else {
        return false;
    };
    // An aged shortfall can be carried into another round. The existing summary
    // counts the old list; never recount that round from its survivors.
    if object.contains_key("candidateSummary") {
        return false;
    }
    let Some(causes) = object.get_mut("causes").and_then(Value::as_array_mut) else {
        return false;
    };
    let mut reasons = BTreeMap::<String, usize>::new();
    let mut total = 0;
    causes.retain(|cause| {
        let Some(model) = cause["model"].as_str().filter(|model| !model.is_empty()) else {
            return true;
        };
        if !cause["slot"].is_null() || !cause["attemptId"].is_null() || !cause["source"].is_null() {
            return true;
        }
        total += 1;
        let Some(reason) = diagnostic_reason(cause) else {
            return true;
        };
        if keep.contains(model) {
            return true;
        }
        *reasons.entry(reason.to_string()).or_default() += 1;
        false
    });
    if reasons.is_empty() {
        return false;
    }
    object.insert(
        "candidateSummary".into(),
        json!({"total": total, "omittedByReason": reasons}),
    );
    true
}

fn diagnostic_reason(cause: &Value) -> Option<&str> {
    // A structured detail or an unfamiliar field can carry a refusal, a reset,
    // or a package budget used in later recovery. Keep those entries verbatim.
    if !cause
        .as_object()?
        .keys()
        .all(|key| matches!(key.as_str(), "model" | "reason" | "detail"))
        || !(cause["detail"].is_null() || cause["detail"].is_string())
    {
        return None;
    }
    let reason = cause["reason"].as_str()?;
    (matches!(
        reason,
        "excluded"
            | "excluded_by_operator"
            | "unscored_awaiting_placement"
            | "capability"
            | "below_iq_floor"
            | "missing_fact"
            | "family_unlabeled"
            | "family_duplicate"
            | "deprecated_upstream"
            | "not_chat_model"
    ) || reason.starts_with("not_chat_model:"))
    .then_some(reason)
}
