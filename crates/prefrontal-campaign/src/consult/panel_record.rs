//! The record of a panel that Routing seated, and the replacements made since.
//!
//! Routing checks every replacement against the whole panel: a route or decision
//! that was seated once is never seated again, and no two standing seats share a
//! family. A panel round stores the record this check needs once, in its selection
//! metadata. Between two revisions of that row, each replacement is stored with
//! the attempt that seats it. [`current`] puts both together.

use prefrontal_base::routing_cooldown::{
    PanelMember, MEMBER_PANEL_RECORD, PANEL_RECORD, PANEL_REPLACEMENT,
};
use prefrontal_core::consult::{LlmAttemptRecord, PanelRoundInput};
use serde_json::Value;

/// The record of the panel that `member` sits on, including every replacement in
/// `attempts`, in `members`, and in `prepared`: replacements seated since the
/// attempts were read, oldest first. `None` when Routing keeps no panel for this
/// member, as for an admitted spare.
pub(crate) fn current<'a>(
    selection_meta_json: Option<&str>,
    member: &PanelMember,
    members: &[Option<PanelMember>],
    attempts: impl IntoIterator<Item = &'a LlmAttemptRecord>,
    prepared: &[PanelMember],
) -> Option<Value> {
    let panel = &member.prompt_params["panel_id"];
    let mut record = selection_meta_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|mut meta| meta.get_mut(PANEL_RECORD).map(Value::take))
        .filter(|record| panel.is_string() && record["answer"]["panel_id"] == *panel)
        // Members stored by older versions bring their own copy.
        .or_else(|| member.prompt_params.get(MEMBER_PANEL_RECORD).cloned())
        .filter(Value::is_object)?;
    let mut history = History::take(&mut record);
    for params in attempts.into_iter().filter_map(attempt_params) {
        history.add(&params);
    }
    for member in members.iter().flatten().chain(prepared) {
        history.add(&member.prompt_params);
    }
    record["history"] = Value::Array(history.steps);
    Some(record)
}

/// Move the replacements of `attempts` and of the panel's own members into the
/// record of the round, and remove them from the members. A later round then
/// starts with a complete record, and its attempts don't store them again.
pub(crate) fn keep_in_round<'a>(
    panel: &mut PanelRoundInput,
    attempts: impl IntoIterator<Item = &'a LlmAttemptRecord>,
) -> Result<(), serde_json::Error> {
    let Some(mut meta) = panel
        .selection_meta_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    else {
        return Ok(());
    };
    // Without a record in the round, the copies in the members are the only ones.
    let Some(record) = meta
        .get_mut(PANEL_RECORD)
        .filter(|record| record["answer"]["panel_id"].is_string())
    else {
        return Ok(());
    };
    let mut history = History::take(record);
    let stored = history.steps.len();
    for params in attempts.into_iter().filter_map(attempt_params) {
        history.add(&params);
    }
    let mut members: Vec<Option<PanelMember>> = serde_json::from_str(&panel.panel_json)?;
    let mut trimmed = false;
    for member in members.iter_mut().flatten() {
        history.add(&member.prompt_params);
        if member.prompt_params["panel_id"] != history.panel {
            continue;
        }
        if let Some(params) = member.prompt_params.as_object_mut() {
            for key in [PANEL_REPLACEMENT, MEMBER_PANEL_RECORD] {
                trimmed |= params.remove(key).is_some();
            }
        }
    }
    let grown = history.steps.len() > stored;
    record["history"] = Value::Array(history.steps);
    if grown {
        panel.selection_meta_json = Some(meta.to_string());
    }
    if trimmed {
        panel.panel_json = serde_json::to_string(&members)?;
    }
    Ok(())
}

/// The replacements of one panel, oldest first and each only once.
struct History {
    panel: Value,
    steps: Vec<Value>,
}

impl History {
    /// Take the history out of `record`, which must be a JSON object.
    fn take(record: &mut Value) -> Self {
        Self {
            panel: record["answer"]["panel_id"].clone(),
            steps: match record["history"].take() {
                Value::Array(steps) => steps,
                _ => Vec::new(),
            },
        }
    }

    /// Add the replacements that a member of this panel carries. Two members
    /// stored by an older version can each know a replacement the other lacks.
    fn add(&mut self, params: &Value) {
        if params["panel_id"] != self.panel {
            return;
        }
        let copied = params
            .get(MEMBER_PANEL_RECORD)
            .and_then(|record| record["history"].as_array())
            .into_iter()
            .flatten();
        for step in copied.chain(params.get(PANEL_REPLACEMENT)) {
            if !self.steps.iter().any(|known| same_step(known, step)) {
                self.steps.push(step.clone());
            }
        }
    }
}

/// A decision seats one member once, so it identifies a replacement even if two
/// versions stored it with different fields. A step without a seat has none.
fn same_step(left: &Value, right: &Value) -> bool {
    let decision = |step: &Value| {
        step["seat"]["answer"]["decision_id"]
            .as_str()
            .map(str::to_owned)
    };
    match (decision(left), decision(right)) {
        (Some(left), Some(right)) => left == right,
        _ => left == right,
    }
}

/// What the attempt stores of its member, if that can hold a replacement.
fn attempt_params(attempt: &LlmAttemptRecord) -> Option<Value> {
    let raw = attempt.registry_context_json.as_deref()?;
    if !raw.contains(PANEL_REPLACEMENT) && !raw.contains(MEMBER_PANEL_RECORD) {
        return None;
    }
    let mut context: Value = serde_json::from_str(raw).ok()?;
    context
        .get_mut("member")?
        .get_mut("promptParams")
        .map(Value::take)
}

#[cfg(test)]
#[path = "panel_record_tests.rs"]
mod tests;
