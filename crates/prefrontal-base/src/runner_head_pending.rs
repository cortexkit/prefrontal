//! Added and removed tools and system-text diffs for the operator's view of
//! a head's newest unapplied plan. Reads only retained plans and text.

use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::BTreeMap;
use subc_protocol::ErrorBody;

use super::{
    error, next_view,
    pass::{head_for, require_converted, Pass},
    PlanWait,
};
use prefrontal_core_store::runner_head_typed::{
    changed_tool_definitions, changes_model, internal_only, plan_model, system_text_changes,
    JournalEntry, PlanToolChanges, PreparedPlan, ToolDefinitions, Waiting,
};
use prefrontal_core_store::{runner_head::RunnerHeadBinding, AlfonsoCoreStore};

pub async fn flush_state(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<(bool, bool, i64, i64), ErrorBody> {
    require_converted(store, &binding.agent_id).await?;
    let head = head_for(store, binding)?;
    let applied = head.state.observed_applied_generation();
    let generation = head.state.reservation.map_or(0, |row| row.generation);
    if head.state.details.scope_park.is_some() {
        return Ok((true, false, generation, applied));
    }
    let pass = Pass::load(store, binding)?;
    Ok((false, !pass.waiting()?.is_empty(), generation, applied))
}

pub async fn waiting_generation(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<Option<i64>, ErrorBody> {
    require_converted(store, &binding.agent_id).await?;
    let pass = Pass::load(store, binding)?;
    Ok(pass.visible_waiting()?.newest())
}

pub async fn pending_changes(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<Value, ErrorBody> {
    pending_changes_with_wait(store, binding, PlanWait::FreePoints).await
}

pub async fn pending_changes_with_wait(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    wait: PlanWait,
) -> Result<Value, ErrorBody> {
    require_converted(store, &binding.agent_id).await?;
    let pass = Pass::load(store, binding)?;
    let waiting = pass.visible_waiting()?;
    let Some(plan) = newest_waiting_plan(&pass, &waiting)? else {
        // The phone reads this reply after a flush tap to tell "it applied"
        // from "nothing is waiting", so the empty reply carries the observed
        // baseline like the full reply below does.
        let mut reply = empty_reply(&binding.agent_id);
        reply["applied_generation"] = json!(pass.head.observed_applied_generation());
        return Ok(reply);
    };
    let applied = pass.applied_body()?;
    let pending = &plan.body;
    let before = plan_model(&applied, &binding.model);
    let after = plan_model(pending, &binding.model);
    if changes_model(before, after) {
        // A model-only waiting plan stays hidden until the next message, but
        // the caller still needs the observed baseline (see above).
        let mut reply = empty_reply(&binding.agent_id);
        reply["applied_generation"] = json!(pass.head.observed_applied_generation());
        return Ok(reply);
    }
    let generation = plan.generation;
    let row = plan.row.as_deref();
    let text = if waiting.row.is_some_and(|r| r.generation == generation) {
        pass.current_text.clone()
    } else {
        match row.and_then(|row| row.archived.as_ref()) {
            Some(archived) => store
                .read_runner_head_text(&archived.snapshot)
                .map_err(error)?
                .unwrap_or(Value::Null),
            None => Value::Null,
        }
    };
    let applied_generation = pass.head.observed_applied_generation();
    let schemas = store
        .runner_head_tool_snapshots(&binding.agent_id, applied_generation, generation)
        .map_err(error)?;
    let tools = PlanToolChanges::new(&applied, pending);
    let mut reply = diff(
        &binding.agent_id,
        generation,
        waiting.requested_since(),
        &tools,
        &pass.applied_text,
        &text,
    );
    reply["applied_generation"] = json!(applied_generation);
    reply["pending_generation"] = json!(generation);
    reply["next_view_supported"] = json!(next_view::pending_supports_next_view(
        &pass,
        &applied,
        pending,
        schemas.as_ref(),
        &text,
    ));
    if let Some(at) = wait.deadline(waiting.requested_since()) {
        reply["next_view_at_ms"] = json!(at);
    }
    let model = |selection: &Value| {
        serde_json::from_value::<crate::runner_head::ModelRef>(selection.clone())
            .ok()
            .map(|model| model.selection())
    };
    reply["model_before"] = json!(model(before));
    reply["model_after"] = json!(model(after));
    let timing = store
        .runner_head_pending_timing(&binding.agent_id, &pass.head, &waiting, generation, row)
        .map_err(error)?;
    reply.as_object_mut().unwrap().extend(
        serde_json::to_value(timing)
            .unwrap()
            .as_object()
            .unwrap()
            .clone(),
    );
    if let Some((before, after)) = schemas {
        reply["tools_changed"] = changed_tools(&before, &after);
    } else {
        reply["schemas"] = json!("unavailable");
    }
    let notice_templates_changed =
        super::sender_templates(&applied) != super::sender_templates(pending);
    reply["notice_templates_changed"] = json!(notice_templates_changed);
    let internal = internal_only(
        notice_templates_changed,
        || tools.names_changed(),
        || {
            Ok::<_, ErrorBody>(
                reply["tools_changed"]
                    .as_array()
                    .is_some_and(|tools| !tools.is_empty()),
            )
        },
        || {
            Ok(reply["system_text"]
                .as_array()
                .is_some_and(|items| !items.is_empty()))
        },
    )?;
    reply["other_plan_details_changed"] =
        json!(reply["model_before"] == reply["model_after"] && internal);
    Ok(reply)
}

struct WaitingPlan<'a> {
    generation: i64,
    row: Option<Cow<'a, JournalEntry>>,
    body: Value,
}

fn newest_waiting_plan<'a>(
    pass: &Pass<'_>,
    waiting: &Waiting<'a>,
) -> Result<Option<WaitingPlan<'a>>, ErrorBody> {
    let Some(generation) = waiting.newest() else {
        return Ok(None);
    };
    let row = if let Some(row) = waiting.row.filter(|row| row.generation == generation) {
        Some(Cow::Borrowed(row))
    } else {
        pass.store
            .typed_runner_head_journal(&pass.binding.agent_id, generation)
            .map_err(error)?
            .map(Cow::Owned)
    };
    let retained = match row.as_deref().and_then(|row| row.plan_key.as_deref()) {
        Some(key) => pass
            .store
            .runner_head_plan_comparison_body(key)
            .map_err(error)?,
        None => None,
    };
    let body = match retained {
        Some(body) => body,
        None => PreparedPlan::comparison_body(&pass.binding.plan).map_err(error)?,
    };
    Ok(Some(WaitingPlan {
        generation,
        row,
        body,
    }))
}

pub(crate) fn pending_model_changes(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<(usize, Option<i64>, Option<crate::runner_head::ModelRef>), ErrorBody> {
    if store
        .typed_runner_head_for(binding)
        .map_err(error)?
        .is_none()
    {
        return Ok((0, None, None));
    }
    let pass = Pass::load(store, binding)?;
    let waiting = pass.visible_waiting()?;
    let Some(plan) = newest_waiting_plan(&pass, &waiting)? else {
        return Ok((0, None, None));
    };
    let applied = pass.applied_body()?;
    if changes_model(
        plan_model(&applied, &binding.model),
        plan_model(&plan.body, &binding.model),
    ) {
        return Ok((0, None, None));
    }
    let model = serde_json::from_value(applied["model"].clone()).ok();
    Ok((waiting.count(), waiting.requested_since(), model))
}

fn empty_reply(agent_id: &str) -> Value {
    json!({"agent_id":agent_id,"pending":false,"tools_added":[],"tools_removed":[],"tools_changed":[],"system_text":[]})
}

#[cfg(test)]
pub fn build(agent_id: &str, state: &Value, binding_plan: &Value) -> Value {
    let Some(newest) =
        super::unapplied_changes(state).max_by_key(|change| change["generation"].as_u64())
    else {
        return empty_reply(agent_id);
    };
    let generation = newest["generation"].as_u64().unwrap();
    let pending = newest
        .get("plan")
        .filter(|plan| plan.is_object())
        .or_else(|| {
            state["accepted_plans"]
                .get(generation.to_string())
                .filter(|plan| plan.is_object())
        })
        .unwrap_or(binding_plan);
    let applied = state
        .get("applied_plan")
        .filter(|plan| plan.is_object())
        .unwrap_or(binding_plan);
    diff(
        agent_id,
        generation as i64,
        super::pending_plan_changes(state).1,
        &PlanToolChanges::new(applied, pending),
        &state["applied_system_text"],
        &newest["system_text"],
    )
}

fn changed_tools(before: &ToolDefinitions, after: &ToolDefinitions) -> Value {
    let schema = |tool: &Value| {
        ["input_schema", "schema", "inputSchema"]
            .iter()
            .find_map(|key| tool.get(*key).filter(|value| value.is_object()))
            .cloned()
            .unwrap_or(Value::Null)
    };
    json!(changed_tool_definitions(before, after)
        .map(|(name, old, new)| json!({"name":name,"module":new["module"],"before_schema":schema(old),"after_schema":schema(new)}))
        .collect::<Vec<_>>())
}

fn diff(
    agent_id: &str,
    generation: i64,
    since: Option<i64>,
    tools: &PlanToolChanges,
    applied_text: &Value,
    pending_text: &Value,
) -> Value {
    let mut reply = empty_reply(agent_id);
    reply["pending"] = json!(true);
    reply["generation"] = json!(generation);
    if let Some(since) = since {
        reply["since_ms"] = json!(since);
    }
    reply["tools_added"] = json!(tools.added().map(|(name, _)| name).collect::<Vec<_>>());
    reply["tools_removed"] = json!(tools.removed().map(|(name, _)| name).collect::<Vec<_>>());
    reply["tool_modules"] = json!(tools
        .added()
        .chain(tools.removed())
        .collect::<BTreeMap<_, _>>());
    reply["system_text"] = json!(system_text_changes(applied_text, pending_text)
        .map(|(before, after)| text_change(before, after))
        .collect::<Vec<_>>());
    reply
}

fn text_change(before: Option<&Value>, after: Option<&Value>) -> Value {
    let mut change = json!({"item":after.or(before).unwrap()["item"],"change":match (before, after) {
        (None, _) => "added", (_, None) => "removed", _ => "changed",
    }});
    change["module"] = change["item"]["provider"].clone();
    if before.is_some_and(|entry| entry["text"].as_str().is_none())
        || after.is_some_and(|entry| entry["text"].as_str().is_none())
    {
        change["change"] = json!("changed");
        return change;
    }
    let (diff, truncated) = unified_diff(
        before
            .and_then(|entry| entry["text"].as_str())
            .unwrap_or_default(),
        after
            .and_then(|entry| entry["text"].as_str())
            .unwrap_or_default(),
    );
    change["diff"] = json!(diff);
    if truncated {
        change["truncated"] = json!(true);
    }
    change
}

fn unified_diff(before: &str, after: &str) -> (String, bool) {
    let old: Vec<_> = before.split_inclusive('\n').collect();
    let new: Vec<_> = after.split_inclusive('\n').collect();
    let prefix = old.iter().zip(&new).take_while(|(a, b)| a == b).count();
    let suffix = old[prefix..]
        .iter()
        .rev()
        .zip(new[prefix..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let start = prefix.saturating_sub(3);
    let old_end = (old.len() - suffix + 3).min(old.len());
    let new_end = (new.len() - suffix + 3).min(new.len());
    let range = |start: usize, end: usize| {
        if start == end {
            format!("{start},0")
        } else {
            format!("{},{}", start + 1, end - start)
        }
    };
    let mut diff = format!(
        "--- applied\n+++ pending\n@@ -{} +{} @@\n",
        range(start, old_end),
        range(start, new_end)
    );
    let mut line = |kind: char, text: &str| {
        diff.push(kind);
        diff.push_str(text);
        if !text.ends_with('\n') {
            diff.push_str("\n\\ No newline at end of file\n");
        }
    };
    for text in &old[start..prefix] {
        line(' ', text);
    }
    for text in &old[prefix..old.len() - suffix] {
        line('-', text);
    }
    for text in &new[prefix..new.len() - suffix] {
        line('+', text);
    }
    for text in &old[old.len() - suffix..old_end] {
        line(' ', text);
    }
    let truncated = diff.len() > 16 * 1024;
    if truncated {
        let mut end = 16 * 1024;
        while !diff.is_char_boundary(end) {
            end -= 1;
        }
        diff.truncate(end);
    }
    (diff, truncated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unified_line_diff_handles_addition_removal_and_no_final_newline() {
        assert_eq!(
            unified_diff("", "new\n"),
            (
                "--- applied\n+++ pending\n@@ -0,0 +1,1 @@\n+new\n".into(),
                false
            )
        );
        assert_eq!(
            unified_diff("old\n", ""),
            (
                "--- applied\n+++ pending\n@@ -1,1 +0,0 @@\n-old\n".into(),
                false
            )
        );
        assert_eq!(unified_diff("old", "new"), ("--- applied\n+++ pending\n@@ -1,1 +1,1 @@\n-old\n\\ No newline at end of file\n+new\n\\ No newline at end of file\n".into(), false));
    }

    #[test]
    fn pending_diff_is_utf8_and_bounded_per_item() {
        let entry = |text: String| json!({"item":{"provider":"core"},"text":text,"sha256":"hash"});
        let before = entry("old\n".into());
        let after = entry("é".repeat(10000));
        let change = text_change(Some(&before), Some(&after));
        assert_eq!(change["truncated"], true);
        assert!(change["diff"].as_str().unwrap().len() <= 16 * 1024);
    }

    #[test]
    fn latest_unapplied_accepted_plan_survives_a_newer_refusal() {
        let applied =
            json!({"composition":{"providers":[{"provider":"p","tools":[{"name":"old"}]}]}});
        let pending =
            json!({"composition":{"providers":[{"provider":"p","tools":[{"name":"new"}]}]}});
        let state = json!({"baseline":{"applied_generation":1},"applied_plan":applied,"accepted_plans":{"2":pending},"generation":3,"outcome":"refused","history":[{"generation":2,"outcome":"accepted","requested_at_ms":4}]});
        let result = build("head", &state, &applied);
        assert_eq!(result["generation"], 2);
        assert_eq!(result["tools_added"], json!(["new"]));
        assert_eq!(result["tools_removed"], json!(["old"]));
    }

    #[test]
    fn retained_items_report_added_removed_and_hash_only_without_a_diff() {
        let item = json!({"item":{"provider":"p","preset":"head","params":{}},"text":"line\n","sha256":"hash"});
        assert_eq!(text_change(None, Some(&item))["change"], "added");
        assert_eq!(text_change(Some(&item), None)["change"], "removed");
        let hash_only = json!({"item":item["item"],"sha256":"oversized"});
        let result = text_change(None, Some(&hash_only));
        assert_eq!(result["change"], "changed");
        assert!(result.get("diff").is_none());
    }
}
