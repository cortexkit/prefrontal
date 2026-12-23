use super::{invariant, PrepareLlmAttemptInput};
use rusqlite::{params, Transaction};
use serde_json::{json, Value};

/// A new review chair and the attempt that uses it must commit together:
/// a crash must not revive the old route or seat a chair that never started.
pub(super) fn insert_attempt_body(
    tx: &Transaction<'_>,
    input: &PrepareLlmAttemptInput,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO llm_attempt_body(attempt_id,send_payload_json) VALUES (?1,?2)",
        params![input.attempt_id, input.send_payload_json],
    )?;
    let Some(context) = input
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    else {
        return Ok(());
    };
    let Some(change) = context.get("reviewReselectedChair") else {
        return Ok(());
    };
    let (Some(model), Some(previous), Some(reason)) = (
        change["pin"]["model"].as_str(),
        change["fromRoute"].as_str(),
        change["reason"].as_str(),
    ) else {
        return Err(invariant(
            "review chair replacement is missing its route or reason",
        ));
    };
    use rusqlite::OptionalExtension;
    let Some(raw) = tx
        .query_row(
            "SELECT selection_meta_json FROM panel_round WHERE consult_id=?1 AND round=0",
            [&input.consult_id],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
    else {
        // When a restarted campaign has no review panel, the prepared attempt freezes the route.
        return Ok(());
    };
    let mut meta = raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or_else(|| json!({}));
    if !meta["pins"].is_object() {
        meta["pins"] = json!({});
    }
    meta["pins"]["synthesizer"] = change["pin"].clone();
    if !meta["replacements"].is_array() {
        meta["replacements"] = json!([]);
    }
    meta["replacements"]
        .as_array_mut()
        .expect("replacement history")
        .push(json!({
            "slot": "chair", "replacedRouteKey": previous, "replacementRouteKey": model,
            "reason": reason, "decisionId": context["decisionId"],
        }));
    tx.execute(
        "UPDATE panel_round SET selection_meta_json=?2 WHERE consult_id=?1 AND round=0",
        params![input.consult_id, meta.to_string()],
    )?;
    Ok(())
}
