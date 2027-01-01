use super::*;
use prefrontal_core::ask::{
    store::AskStore,
    types::{PersistAnswerResult, ResolveUserAskResult, SilencePolicyMode},
};

const REGISTERED: u64 = 100;

mod registration_revision;

fn stage(f: &Fixture) {
    f.store
        .stage_follow_newest_rollback(NOW - 60_000, NOW)
        .unwrap();
}

fn a_head(at: Option<u64>, state: &str) -> Result<Value, ErrorBody> {
    Ok(
        json!({"history_version":0,"incarnation":"old","updated_at":at,"last_ordinal":1,
        "last_run_state":{"run_id":"old-run","state":state}}),
    )
}

fn assert_released(f: &Fixture, item: &str, now: i64) {
    assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_none());
    assert_eq!(f.binding().native_session, A);
    assert!(matches!(f.claim(item, now), ClaimReply::Claimed(_)));
}

#[tokio::test]
async fn rollback_with_no_newer_registration_releases_a_and_does_not_repeat() {
    let f = Fixture::new();
    let item = f.message("no-newer");
    stage(&f);
    assert!(!matches!(f.claim(&item, NOW), ClaimReply::Claimed(_)));
    let registry = sessions(A);
    let runner = TestRunner::default();
    f.pass(&registry, &runner, NOW).await;
    let reopened = f.reopen();
    stage(&reopened);
    reopened.pass(&registry, &runner, NOW + 1).await;
    assert_released(&reopened, &item, NOW + 1);
    assert_eq!(registry.calls("agent.sessions").len(), 1);
    assert!(runner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn residence_move_in_progress_keeps_the_rollback_check_until_it_can_retry() {
    let f = Fixture::new();
    let item = f.message("during-move");
    stage(&f);
    let moving = Fake {
        where_reply: Some(
            serde_json::to_vec(&json!({"result": {
                "known": true, "status": "held_here", "holder": "local", "epoch": 1,
                "stale": false, "moving": {
                    "cut_id": "fixture-cut", "peer": "destination", "side": "source", "step": "staged"
                }
            }}))
            .unwrap(),
        ),
        ..Fake::default()
    };
    let moving_refusal =
        prefrontal_ground::entorhinal_session_service::check_not_moving(&moving, AGENT)
            .await
            .unwrap_err();
    assert_eq!(moving_refusal.code, "agent_moving");
    let runner = TestRunner::default();
    f.pass(&moving, &runner, NOW).await;
    let attempt = f.store.follow_newest_attempt(AGENT).unwrap().unwrap();
    assert_eq!(attempt.phase, Phase::CheckRollback);
    assert!(attempt.retry_at_ms > NOW);
    assert!(!matches!(f.claim(&item, NOW + 1), ClaimReply::Claimed(_)));
    assert!(moving.calls("agent.sessions").is_empty());

    let f = f.reopen();
    f.pass(&sessions(A), &runner, attempt.retry_at_ms).await;
    assert_released(&f, &item, attempt.retry_at_ms);
}

#[tokio::test]
async fn dropping_a_rollback_check_clears_its_hold_if_no_move_froze_the_agent() {
    let f = Fixture::new();
    let item = f.message("departed-in-registry");
    stage(&f);
    let departed = Fake {
        held_elsewhere: true,
        ..Fake::default()
    };
    f.pass(&departed, &TestRunner::default(), NOW).await;
    let f = f.reopen();
    assert_released(&f, &item, NOW + 1);
}

#[tokio::test]
async fn aborting_a_harness_switch_lets_the_waiting_rollback_check_release_delivery() {
    use prefrontal_core_store::runner_head::switch_harness::{app::AppSwitchCancel, StartSwitch};

    let f = Fixture::new();
    let item = f.message("switch-overlap");
    stage(&f);
    assert!(matches!(
        f.store
            .seed_legacy_copy_switch(
                "switch",
                AGENT,
                Some(&f.binding()),
                B_HARNESS,
                &json!({"provider":"test","model":"b"}),
                NOW,
            )
            .unwrap(),
        StartSwitch::Held
    ));
    let runner = TestRunner::default();
    f.pass(&sessions(A), &runner, NOW).await;
    assert!(f.store.follow_newest_holds_delivery(AGENT).unwrap());

    assert_eq!(
        f.store
            .cancel_app_runner_head_switch("switch", "fixture", NOW + 1)
            .unwrap(),
        AppSwitchCancel::Started
    );
    assert!(f.store.abort_runner_head_switch("switch", NOW + 2).unwrap());
    assert!(!matches!(f.claim(&item, NOW + 2), ClaimReply::Claimed(_)));
    f.pass(&sessions(A), &runner, NOW + 3).await;
    assert_released(&f, &item, NOW + 3);
}

#[tokio::test]
async fn rollback_retries_an_unreachable_registry_without_sending_or_registering() {
    let f = Fixture::new();
    let item = f.message("registry-down");
    stage(&f);
    let registry = sessions(A);
    registry
        .pages
        .lock()
        .unwrap()
        .push_front(Err(ErrorBody::new("timeout", "timeout")));
    let runner = TestRunner::default();
    f.pass(&registry, &runner, NOW).await;
    assert_eq!(
        f.store
            .follow_newest_attempt(AGENT)
            .unwrap()
            .unwrap()
            .retry_at_ms,
        NOW + 1000
    );
    let reopened = f.reopen();
    stage(&reopened);
    entorhinal_session_sync::sync_head_bindings(
        &reopened.store,
        &registry,
        true,
        NOW + 1,
        Some(AGENT),
    )
    .await;
    assert!(registry
        .calls(crate::entorhinal_sessions::REGISTER)
        .is_empty());
    assert!(!matches!(
        reopened.claim(&item, NOW + 1),
        ClaimReply::Claimed(_)
    ));
    assert!(runner.calls.lock().unwrap().is_empty());
    reopened.pass(&registry, &runner, NOW + 999).await;
    assert_eq!(registry.calls("agent.sessions").len(), 1);
    reopened.pass(&registry, &runner, NOW + 1000).await;
    assert_released(&reopened, &item, NOW + 1000);
}

async fn rejected_newer_keeps_a(head: Result<Value, ErrorBody>) {
    let f = Fixture::new();
    let item = f.message("unusable-newer");
    stage(&f);
    let runner = TestRunner::default();
    runner.b_heads.lock().unwrap().push_back(head);
    f.pass(&sessions(B), &runner, NOW).await;
    assert_eq!(runner.calls.lock().unwrap()[0].0, B);
    assert_released(&f, &item, NOW + 1);
    assert_eq!(ask_count(&f), 0);
}

#[tokio::test]
async fn rollback_releases_a_if_b_left() {
    rejected_newer_keeps_a(Err(ErrorBody::new("session_left", "left"))).await;
}

#[tokio::test]
async fn rollback_releases_a_if_b_is_moving() {
    rejected_newer_keeps_a(Err(ErrorBody::new("session_moving", "moving"))).await;
}

#[tokio::test]
async fn rollback_releases_a_if_b_is_unknown() {
    rejected_newer_keeps_a(Err(ErrorBody::new("session_unknown", "unknown"))).await;
}

#[tokio::test]
async fn rollback_releases_a_if_b_is_empty() {
    rejected_newer_keeps_a(Ok(json!({"history_version":0,"incarnation":"empty"}))).await;
}

#[tokio::test]
async fn rollback_retries_an_unreadable_b_instead_of_releasing_a() {
    let f = Fixture::new();
    stage(&f);
    let runner = TestRunner::default();
    runner
        .b_heads
        .lock()
        .unwrap()
        .push_back(Err(ErrorBody::new("timeout", "timed out")));
    f.pass(&sessions(B), &runner, NOW).await;
    assert!(f.store.follow_newest_holds_delivery(AGENT).unwrap());
    assert_eq!(f.binding().native_session, A);
    assert_eq!(ask_count(&f), 0);
}

#[tokio::test]
async fn rollback_unchanged_a_follows_b_and_delivers_once_across_restarts() {
    let f = Fixture::new();
    let item = f.message("auto-follow");
    stage(&f);
    let f = f.reopen();
    let runner = TestRunner::default();
    let unchanged = a_head(Some(REGISTERED), "completed");
    runner
        .a_heads
        .lock()
        .unwrap()
        .extend([unchanged.clone(), unchanged]);
    // The automatic decision compares A's time with the registry, not with B's clock.
    let undated_b = Ok(
        json!({"history_version":0,"incarnation":"recorded","last_ordinal":1,
        "model":{"provider":"test","model":"b","variant":"high"},"service_tier":"standard"}),
    );
    runner
        .b_heads
        .lock()
        .unwrap()
        .extend([undated_b.clone(), undated_b]);
    let registry = sessions(B);
    f.pass(&registry, &runner, NOW).await;
    assert_eq!(f.binding().native_session, B);
    assert_eq!(
        f.store.follow_newest_attempt(AGENT).unwrap().unwrap().phase,
        Phase::Adopt
    );
    let f = f.reopen();
    assert!(!matches!(f.claim(&item, NOW + 1), ClaimReply::Claimed(_)));
    f.pass(&registry, &runner, NOW + 1).await;
    let f = f.reopen();
    f.pass(&registry, &runner, NOW + 2).await;
    assert_eq!(ask_count(&f), 0);
    assert!(registry
        .calls(crate::entorhinal_sessions::REGISTER)
        .is_empty());
    deliver_once_on_b(&f, &item, NOW + 3).await;
}

fn ask_count(f: &Fixture) -> i64 {
    rusqlite::Connection::open(&f.db)
        .unwrap()
        .query_row("SELECT count(*) FROM ask_requests", [], |r| r.get(0))
        .unwrap()
}

fn choice(f: &Fixture) -> prefrontal_core::ask::types::AskRequest {
    let attempt = f.store.follow_newest_attempt(AGENT).unwrap().unwrap();
    assert_eq!(attempt.phase, Phase::AwaitChoice);
    f.store.get(&attempt.choice.unwrap().ask).unwrap().unwrap()
}

async fn diverged(
    f: &Fixture,
    old: Result<Value, ErrorBody>,
) -> prefrontal_core::ask::types::AskRequest {
    stage(f);
    let runner = TestRunner::default();
    runner.a_heads.lock().unwrap().push_back(old);
    f.pass(&sessions(B), &runner, NOW).await;
    choice(f)
}

#[tokio::test]
async fn rollback_changed_a_delivers_there_and_asks_once_without_registering_over_b() {
    let f = Fixture::new();
    let item = f.message("diverged");
    let asked = diverged(&f, a_head(Some(REGISTERED + 1), "completed")).await;
    let f = f.reopen();
    let registry = sessions(B);
    entorhinal_session_sync::sync_head_bindings(&f.store, &registry, true, NOW + 1, Some(AGENT))
        .await;
    f.pass(&registry, &TestRunner::default(), NOW + 1).await;
    assert!(registry
        .calls(crate::entorhinal_sessions::REGISTER)
        .is_empty());
    assert!(registry.calls("agent.sessions").is_empty());
    assert_eq!(f.hand_over(&item, NOW + 1).address["session"], A);
    assert!(!f.store.follow_newest_holds_delivery(AGENT).unwrap());
    assert_eq!(ask_count(&f), 1);
    assert_eq!(choice(&f).request_id, asked.request_id);
    assert_eq!(asked.asker_session_id, A);
    assert_eq!(asked.default_decision, None);
    assert_eq!(asked.silence_policy.unwrap().mode, SilencePolicyMode::Block);
    let options = asked.options.unwrap();
    assert_eq!(options.len(), 2);
    assert!(options[0]
        .description
        .as_ref()
        .unwrap()
        .starts_with("In Claude Code, last used "));
    assert!(options[1]
        .description
        .as_ref()
        .unwrap()
        .starts_with("In OpenCode 2, last used "));
}

#[tokio::test]
async fn rollback_asks_when_a_is_active_even_with_an_older_transcript() {
    let f = Fixture::new();
    diverged(&f, a_head(Some(REGISTERED - 1), "active")).await;
    assert_eq!(f.binding().native_session, A);
    assert_eq!(ask_count(&f), 1);
}

#[tokio::test]
async fn rollback_asks_when_a_has_no_transcript_time() {
    let f = Fixture::new();
    let ask = diverged(&f, a_head(None, "completed")).await;
    assert_eq!(
        ask.options.unwrap()[1].description.as_deref(),
        Some("In OpenCode 2")
    );
}

#[tokio::test]
async fn rollback_rechecks_a_just_before_binding() {
    let f = Fixture::new();
    stage(&f);
    let runner = TestRunner::default();
    runner.a_heads.lock().unwrap().extend([
        a_head(Some(REGISTERED), "completed"),
        a_head(Some(REGISTERED + 1), "completed"),
        a_head(Some(REGISTERED + 1), "completed"),
    ]);
    f.pass(&sessions(B), &runner, NOW).await;
    assert_eq!(f.binding().native_session, A);
    assert_eq!(ask_count(&f), 0);
    f.pass(&sessions(B), &runner, NOW + 1000).await;
    assert_eq!(choice(&f).asker_session_id, A);
}

async fn stay_or_dismiss(dismiss: bool) {
    let f = Fixture::new();
    let before = sessions(A);
    entorhinal_session_sync::sync_head_bindings(&f.store, &before, true, NOW - 1, Some(AGENT))
        .await;
    assert_eq!(before.calls(crate::entorhinal_sessions::REGISTER).len(), 1);
    let ask = diverged(&f, a_head(Some(REGISTERED + 1), "completed")).await;
    if dismiss {
        assert!(matches!(
            f.store
                .resolve_user_ask_by(&ask.request_id, A, false, None, NOW + 1)
                .unwrap(),
            ResolveUserAskResult::Ok(_)
        ));
    } else {
        let label = &ask.options.unwrap()[1].label;
        assert!(matches!(
            f.store
                .persist_answer_by(&ask.request_id, label, NOW + 1, None)
                .unwrap(),
            PersistAnswerResult::Ok {
                already_answered: false,
                ..
            }
        ));
    }
    let f = f.reopen();
    let registry = sessions(B);
    entorhinal_session_sync::sync_head_bindings(&f.store, &registry, true, NOW + 1, Some(AGENT))
        .await;
    entorhinal_session_sync::sync_head_bindings(&f.store, &registry, true, NOW + 2, Some(AGENT))
        .await;
    let calls = registry.calls(crate::entorhinal_sessions::REGISTER);
    assert_eq!(calls.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&calls[0]).unwrap()["params"]["session_id"],
        A
    );
    assert_eq!(f.binding().native_session, A);
    assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_none());
    assert_eq!(ask_count(&f), 1);
}

#[tokio::test]
async fn rollback_stay_registers_a_even_when_a_has_a_receipt() {
    stay_or_dismiss(false).await;
}

#[tokio::test]
async fn an_answered_rollback_chat_choice_cannot_be_opened_again() {
    use prefrontal_core_store::{CountdownClock, KeepForLaterChange};

    let f = Fixture::new();
    let ask = diverged(&f, a_head(Some(REGISTERED + 1), "completed")).await;
    let id = ask.request_id;
    let label = &ask.options.unwrap()[1].label;
    assert!(matches!(
        f.store
            .persist_answer_by(&id, label, NOW + 1, None)
            .unwrap(),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    let closed = f.store.agent_details_closed_asks(AGENT, None, 2).unwrap();
    let row = closed.iter().find(|row| row.ask_id == id).unwrap();
    assert!(row.reopen_blocked.is_some());
    assert!(f
        .store
        .reopen_user_ask(&id, row.revision, None, NOW + 2)
        .is_err());
    assert!(f
        .store
        .set_ask_keep_for_later_checked(
            &id,
            KeepForLaterChange::Keep(None),
            Some(row.revision),
            NOW + 2,
            &CountdownClock::PLAIN,
        )
        .is_err());
    assert_eq!(
        f.store.get(&id).unwrap().unwrap().answer.as_deref(),
        Some(label.as_str())
    );
}

#[tokio::test]
async fn rollback_dismissal_registers_a_like_stay() {
    stay_or_dismiss(true).await;
}

#[tokio::test]
async fn rollback_question_refuses_a_non_option_without_closing() {
    let f = Fixture::new();
    let asked = diverged(&f, a_head(Some(REGISTERED + 1), "completed")).await;
    assert!(f
        .store
        .persist_answer_by(&asked.request_id, "another answer", NOW + 1, None)
        .is_err());
    let still_open = choice(&f);
    assert_eq!(still_open.request_id, asked.request_id);
    assert!(still_open.answered_at.is_none());
    assert_eq!(f.binding().native_session, A);
}

#[tokio::test]
async fn rollback_answer_newer_waits_for_a_and_survives_restart_without_reapplying_answer() {
    let f = Fixture::new();
    let item = f.message("after-the-answer");
    let ask = diverged(&f, a_head(Some(REGISTERED + 1), "completed")).await;
    let label = &ask.options.unwrap()[0].label;
    assert!(matches!(
        f.store
            .persist_answer_by(&ask.request_id, label, NOW + 1, None)
            .unwrap(),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    let f = f.reopen();
    assert_eq!(
        f.store.follow_newest_attempt(AGENT).unwrap().unwrap().phase,
        Phase::UseNewer
    );
    assert!(matches!(
        f.store
            .persist_answer_by(&ask.request_id, label, NOW + 2, None)
            .unwrap(),
        PersistAnswerResult::Ok {
            already_answered: true,
            ..
        }
    ));
    assert!(!matches!(f.claim(&item, NOW + 2), ClaimReply::Claimed(_)));
    let runner = TestRunner::default();
    runner.a_heads.lock().unwrap().extend([
        a_head(Some(REGISTERED + 10), "active"),
        a_head(Some(REGISTERED + 20), "completed"),
    ]);
    // The operator's choice is between chats, not their last observed transcripts.
    runner.b_heads.lock().unwrap().push_back(Ok(json!({"history_version":0,"incarnation":"recorded",
        "updated_at":200,"last_ordinal":2,"model":{"provider":"test","model":"b","variant":"high"},"service_tier":"standard"})));
    let registry = sessions(B);
    let again = registry.pages.lock().unwrap()[0].clone();
    registry
        .pages
        .lock()
        .unwrap()
        .extend([again.clone(), again.clone(), again]);
    f.pass(&registry, &runner, NOW + 2).await;
    assert_eq!(f.binding().native_session, A);
    f.pass(&registry, &runner, NOW + 1002).await;
    assert_eq!(f.binding().native_session, B);
    f.pass(&registry, &runner, NOW + 1003).await;
    f.pass(&registry, &runner, NOW + 1004).await;
    deliver_once_on_b(&f, &item, NOW + 1005).await;
    assert_eq!(ask_count(&f), 1);
}

#[tokio::test]
async fn rollback_answer_newer_keeps_a_when_b_has_gone() {
    let f = Fixture::new();
    let ask = diverged(&f, a_head(Some(REGISTERED + 1), "completed")).await;
    f.store
        .persist_answer_by(
            &ask.request_id,
            &ask.options.unwrap()[0].label,
            NOW + 1,
            None,
        )
        .unwrap();
    f.pass(&sessions(A), &TestRunner::default(), NOW + 1).await;
    assert_eq!(f.binding().native_session, A);
    assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_none());
    let notices: i64 = rusqlite::Connection::open(&f.db)
        .unwrap()
        .query_row("SELECT count(*) FROM user_notice", [], |r| r.get(0))
        .unwrap();
    assert_eq!(notices, 1);
    assert_eq!(ask_count(&f), 1);
}

#[tokio::test]
async fn rollback_idle_pass_on_a_current_store_has_no_runner_or_registry_calls() {
    let f = Fixture::new();
    let registry = sessions(B);
    let runner = TestRunner::default();
    f.pass(&registry, &runner, NOW).await;
    assert!(registry.calls.lock().unwrap().is_empty());
    assert!(runner.calls.lock().unwrap().is_empty());
    assert_released(&f, &f.message("current-store"), NOW);
}
