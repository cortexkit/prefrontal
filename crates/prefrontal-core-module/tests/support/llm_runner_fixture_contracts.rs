//! Wire facts shared by the daemon fake and lib-level fixture contract tests.

use std::collections::HashMap;

use serde_json::{json, Value};

/// Find a tool on its actual declaring provider, not by its position in a catalog.
/// When `plan` is present, inspect its provider tools only; do not fall back to inline `tools`.
pub fn declared_tool<'a>(request: &'a Value, module: &str, name: &str) -> Option<&'a Value> {
    if let Some(plan) = request.get("plan") {
        return plan["composition"]["providers"]
            .as_array()?
            .iter()
            .find(|provider| provider["provider"] == module)?["tools"]
            .as_array()?
            .iter()
            .find(|tool| tool["name"] == name);
    }
    request["tools"]
        .as_array()?
        .iter()
        .find(|tool| tool["module"] == module && tool["name"] == name)
}

/// A queued submission is named `sub-<allocated_run>`, using its admission's run id.
pub fn pending_send_reply(allocated_run: &str) -> Value {
    json!({"state": "pending", "submission_id": format!("sub-{allocated_run}")})
}

/// Match a pending queued send by session and receipt `submission_id`.
/// A send ID alone is not enough to retract an unknown submission.
pub fn queued_send_for_submission<'a>(
    receipts: &'a HashMap<(String, String), Value>,
    queued_sends: &[String],
    session: &str,
    submission: &str,
) -> Option<&'a str> {
    receipts.iter().find_map(|((owner, send), receipt)| {
        (owner == session
            && queued_sends.contains(send)
            && receipt["state"] == "pending"
            && receipt["submission_id"] == submission)
            .then_some(send.as_str())
    })
}

/// Settle only the matched queued admission. Keep its submission id for receipt audits.
/// `drained_run` identifies a run that already started; no value means a successful retraction.
pub fn retract_queued_submission(
    receipts: &mut HashMap<(String, String), Value>,
    queued_sends: &mut Vec<String>,
    session: &str,
    submission: &str,
    drained_run: Option<&str>,
) -> Option<String> {
    let send = queued_send_for_submission(receipts, queued_sends, session, submission)?.to_owned();
    let receipt = receipts
        .get_mut(&(session.to_owned(), send.clone()))
        .unwrap();
    receipt["state"] = json!(if drained_run.is_some() {
        "active"
    } else {
        "retracted"
    });
    if let Some(run) = drained_run {
        receipt["run_id"] = json!(run);
    }
    let position = queued_sends
        .iter()
        .position(|queued| queued == &send)
        .unwrap();
    queued_sends.remove(position);
    Some(send)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(test)]
    #[test]
    fn planned_tool_lookup_uses_provider_and_name_not_position() {
        let request = json!({"plan": {"composition": {"providers": [
            {"provider": "repository", "tools": [{"name": "ask", "marker": "not-core"}]},
            {"provider": prefrontal_core::MODULE_ID, "tools": [{"name": "knowhow"}, {"name": "ask", "marker": "core"}]}
        ]}}});
        assert_eq!(
            declared_tool(&request, prefrontal_core::MODULE_ID, "ask").unwrap()["marker"],
            "core"
        );
        assert!(declared_tool(&request, prefrontal_core::MODULE_ID, "missing").is_none());
    }

    #[cfg(test)]
    #[test]
    fn missing_planned_ask_cannot_be_hidden_by_inline_tools() {
        let request = json!({
            "plan": {"composition": {"providers": [{"provider": prefrontal_core::MODULE_ID, "tools": [{"name": "knowhow"}]}]}},
            "tools": [{"name": "ask", "module": prefrontal_core::MODULE_ID}]
        });
        assert!(declared_tool(&request, prefrontal_core::MODULE_ID, "ask").is_none());
    }

    #[cfg(test)]
    #[test]
    fn legacy_tool_lookup_checks_its_declaring_module() {
        let request = json!({"tools": [
            {"name": "ask", "module": "other"},
            {"name": "ask", "module": prefrontal_core::MODULE_ID}
        ]});
        assert_eq!(
            declared_tool(&request, prefrontal_core::MODULE_ID, "ask").unwrap()["module"],
            prefrontal_core::MODULE_ID
        );
    }

    #[cfg(test)]
    #[test]
    fn queued_receipt_uses_the_allocated_broca_run_identity() {
        assert_eq!(
            pending_send_reply("run-sid-B3MSYYAqLJYvGTqiPHbQv"),
            json!({"state": "pending", "submission_id": "sub-run-sid-B3MSYYAqLJYvGTqiPHbQv"})
        );
    }

    #[cfg(test)]
    #[test]
    fn queued_submission_lookup_rejects_wrong_identity() {
        let submission = "sub-run-sid-B3MSYYAqLJYvGTqiPHbQv";
        let mut receipts = HashMap::from([(
            ("alfonso:worker".into(), "effect-42".into()),
            json!({"state": "pending", "submission_id": submission}),
        )]);
        let mut queued = vec!["effect-42".into()];
        assert_eq!(
            queued_send_for_submission(&receipts, &queued, "alfonso:worker", submission),
            Some("effect-42")
        );
        assert!(retract_queued_submission(
            &mut receipts,
            &mut queued,
            "alfonso:worker",
            "sub-1",
            None
        )
        .is_none());
        assert_eq!(queued, ["effect-42"]);
        assert_eq!(
            receipts[&("alfonso:worker".into(), "effect-42".into())]["state"],
            "pending"
        );
        assert!(
            queued_send_for_submission(&receipts, &queued, "alfonso:other", submission).is_none()
        );
        assert!(queued_send_for_submission(&receipts, &[], "alfonso:worker", submission).is_none());
        assert_eq!(
            retract_queued_submission(
                &mut receipts,
                &mut queued,
                "alfonso:worker",
                submission,
                None
            ),
            Some("effect-42".into())
        );
        assert!(queued.is_empty());
        let receipt = &receipts[&("alfonso:worker".into(), "effect-42".into())];
        assert_eq!(receipt["state"], "retracted");
        assert_eq!(receipt["submission_id"], submission);
    }

    #[cfg(test)]
    #[test]
    fn draining_a_submission_preserves_other_sessions_with_the_same_send_id() {
        let mut receipts = HashMap::from([
            (
                ("session-a".into(), "same-send".into()),
                pending_send_reply("run-a"),
            ),
            (
                ("session-b".into(), "same-send".into()),
                pending_send_reply("run-b"),
            ),
        ]);
        let mut queued = vec!["same-send".into(), "same-send".into()];
        assert_eq!(
            retract_queued_submission(
                &mut receipts,
                &mut queued,
                "session-a",
                "sub-run-a",
                Some("run-a")
            ),
            Some("same-send".into())
        );
        assert_eq!(queued.len(), 1);
        assert!(queued_send_for_submission(&receipts, &queued, "session-a", "sub-run-a").is_none());
        assert_eq!(
            queued_send_for_submission(&receipts, &queued, "session-b", "sub-run-b"),
            Some("same-send")
        );
        assert_eq!(
            receipts[&("session-a".into(), "same-send".into())]["run_id"],
            "run-a"
        );
    }
}
