use super::*;
use cortexkit_role_llm_runner::{capabilities, plan_notes::PlanNotesRefreshRequest};

const INITIAL: &str = "Keep this paragraph.\n\nOld paragraph.";
const CHANGED: &str = "Keep this paragraph.\n\nNew paragraph.";
const CORRECTION: &str = "Your system instructions changed. The changed part now reads:\n\nOld paragraph.\n\nThis part no longer applies:\n\nNew paragraph.\n\nFollow the updated instructions from now on.";
const REPLACED_ITEM_CORRECTION: &str = "Your system instructions changed. The changed part now reads:\n\nKeep this paragraph.\n\nOld paragraph.\n\nThis part no longer applies:\n\nNew paragraph.\n\nFollow the updated instructions from now on.";

fn pending_notes(generation: u64) -> Result<Value, ErrorBody> {
    let mut reply = pending(generation)?;
    reply["baseline"]["pending"]["policy"] = json!("notes_until_rebuild");
    Ok(reply)
}

fn check_request(wire: &Value, generation: u64, plan: &Value, text_changed: bool) {
    assert_eq!(wire["plan"], *plan);
    assert_eq!(wire["generation"], generation);
    assert_eq!(wire["policy"], "notes_until_rebuild");
    let request: PlanNotesRefreshRequest = serde_json::from_value(wire.clone()).unwrap();
    request
        .check(
            &[capabilities::SESSION_CHANGE, capabilities::PLAN_NOTES],
            text_changed,
        )
        .unwrap();
}

fn kit_case(name: &str) {
    assert!(cortexkit_role_llm_runner_conformance::CASES
        .iter()
        .any(|case| case.name == name));
}

async fn send(
    store: &AlfonsoCoreStore,
    runner: &NotesRunner,
    plan: &Value,
    text: &str,
    now: i64,
) -> Result<RefreshOutcome, ErrorBody> {
    *runner.text.lock().unwrap() = text.to_owned();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    refresh(store, &binding, runner, plan, None, false, now).await
}

/// Mirrors kit `plan_notes_restore_after_delivery`: compose a new correction
/// for restored bytes, even when the fetch-plan identity never changed. The
/// runner checks delivery, preservation of the first note, and reconciliation.
#[tokio::test]
async fn plan_notes_restore_after_delivery() {
    kit_case("plan_notes_restore_after_delivery");
    let (store, binding) = setup();
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        pending_notes(1),
        accepted(2, Policy::NotesUntilRebuild),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    send(&store, &runner, &binding.plan, CHANGED, 2)
        .await
        .unwrap();
    let restored = send(&store, &runner, &binding.plan, INITIAL, 3)
        .await
        .unwrap();

    assert_eq!(restored.action, RefreshAction::Sent);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].0, "session.refresh");
    check_request(&calls[0].1, 1, &binding.plan, true);
    assert_eq!(calls[1].0, "session.baseline");
    assert_eq!(calls[2].0, "session.refresh");
    assert_eq!(calls[2].1["system_note"], CORRECTION);
    check_request(&calls[2].1, 2, &binding.plan, true);
}

/// Mirrors kit `plan_notes_restore_before_delivery`: an accepted but unapplied
/// send is enough to require a correction on the wire. Only the runner knows
/// whether to use the note or elide it and apply the restored plan next run.
#[tokio::test]
async fn plan_notes_restore_before_delivery() {
    kit_case("plan_notes_restore_before_delivery");
    let (store, binding) = setup();
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        pending_notes(1),
        accepted(2, Policy::NotesUntilRebuild),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    let changed_plan = plan("changed", &["a", "b"]);
    send(&store, &runner, &changed_plan, CHANGED, 2)
        .await
        .unwrap();
    let restored = send(&store, &runner, &binding.plan, INITIAL, 3)
        .await
        .unwrap();

    assert_eq!(restored.action, RefreshAction::Sent);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    check_request(&calls[0].1, 1, &changed_plan, true);
    assert_eq!(calls[2].1["system_note"], REPLACED_ITEM_CORRECTION);
    check_request(&calls[2].1, 2, &binding.plan, true);
}

/// Mirrors kit `plan_notes_restore_requires_system_note`: use the last
/// accepted send, not the applied or a newer refused snapshot, so the very
/// first restoration request has a valid note. Refusing a missing note and
/// preserving delivery state are runner checks.
#[tokio::test]
async fn plan_notes_restore_requires_system_note() {
    kit_case("plan_notes_restore_requires_system_note");
    let (store, binding) = setup();
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        pending_notes(1),
        Err(ErrorBody::new("fetch_unavailable", "test refusal")),
        pending_notes(1),
        accepted(3, Policy::NotesUntilRebuild),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    let changed_plan = plan("changed", &["a", "b"]);
    send(&store, &runner, &changed_plan, CHANGED, 2)
        .await
        .unwrap();
    let refused = send(&store, &runner, &changed_plan, "Never accepted.", 3)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "fetch_unavailable");
    let restored = send(&store, &runner, &binding.plan, INITIAL, 4)
        .await
        .unwrap();

    assert_eq!(restored.action, RefreshAction::Sent);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 5, "restoration must not need a retry");
    assert_eq!(calls[4].1["system_note"], REPLACED_ITEM_CORRECTION);
    check_request(&calls[4].1, 3, &binding.plan, true);
}

#[tokio::test]
async fn plan_notes_tool_change_does_not_repeat_last_sent_system_note() {
    let (store, binding) = setup();
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        pending_notes(1),
        accepted(2, Policy::NotesUntilRebuild),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    let changed_plan = plan("changed", &["a", "b"]);
    send(&store, &runner, &changed_plan, CHANGED, 2)
        .await
        .unwrap();

    let new_tools = plan("changed", &["a", "b", "c"]);
    let outcome = send(&store, &runner, &new_tools, CHANGED, 3).await.unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(calls[2].1.get("system_note").is_none());
    check_request(&calls[2].1, 2, &new_tools, false);
}
