use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use prefrontal_core_store::runner_session_release::reason;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};

use super::*;

#[path = "thalamus_session_retention_tests.rs"]
pub mod thalamus_session_retention_tests;

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(1);

fn fresh_store() -> AlfonsoCoreStore {
    let id = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let scratch = prefrontal_test_support::ScratchDir::new("prefrontal-runner-session-release");
    let root = scratch.path();
    open_migrated_for_tests(&dev_descriptor(
        &format!("runner-session-release-{id}"),
        root.join("core.sqlite").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch)
}

fn intend(store: &AlfonsoCoreStore, session: &str, at: i64) {
    store
        .record_runner_session_release("/project", session, reason::REQUEST_FINISHED, at)
        .unwrap();
}

fn transport_error() -> LlmRunnerConsumerError {
    LlmRunnerConsumerError::Message("route.open failed: module_reloading".into())
}

#[tokio::test]
async fn pending_deleted_and_absent_all_finish_the_intent() {
    let store = fresh_store();
    for session in ["sidekick-pending", "sidekick-deleted", "sidekick-absent"] {
        intend(&store, session, 1_000);
    }
    let calls = Mutex::new(Vec::new());
    let pass = run_release_pass(&store, Some(true), 2_000, |root, session| {
        calls.lock().unwrap().push((root.clone(), session.clone()));
        async move {
            Ok(match session.as_str() {
                "sidekick-pending" => ReleaseState::pending(),
                "sidekick-deleted" => ReleaseState::deleted(),
                _ => ReleaseState::absent(),
            })
        }
    })
    .await;
    assert_eq!(pass.released, 3, "{pass:?}");
    assert_eq!(calls.lock().unwrap().len(), 3);
    assert!(calls
        .lock()
        .unwrap()
        .iter()
        .all(|(root, _)| root == &PathBuf::from("/project")));
    for (session, outcome) in [
        ("sidekick-pending", "pending"),
        ("sidekick-deleted", "deleted"),
        ("sidekick-absent", "absent"),
    ] {
        let row = store
            .runner_session_release("/project", session)
            .unwrap()
            .unwrap();
        assert_eq!(row.outcome.as_deref(), Some(outcome));
        assert_eq!(row.finished_at_ms, Some(2_000));
    }
    // Nothing is due any more, so a second pass calls nothing.
    let again = run_release_pass(&store, Some(true), 10_000, |_, _| async {
        panic!("a finished release must not be called again")
    })
    .await;
    assert_eq!(again, ReleasePass::default());
}

#[tokio::test]
async fn terminal_agents_release_the_native_head_session_even_without_ephemeral_policy() {
    let store = fresh_store();
    let placement = WorkerPlacement::new("thalamus-harness", Some("opencode2"));
    store
        .record_placed_runner_session_releases(
            &[("/project".into(), "ses_terminal".into(), placement.clone())],
            reason::AGENT_TERMINAL,
            1_000,
        )
        .unwrap();
    let pass = run_placed_release_pass(
        &store,
        2_000,
        may_release,
        |route, root, session, run, release, target, acknowledged| {
            assert_eq!(route, placement);
            assert_eq!(root, PathBuf::from("/project"));
            assert_eq!(session, "ses_terminal");
            assert_eq!(run, None);
            assert_eq!(acknowledged, None);
            assert!(release && target == ReleaseTarget::FormerHead);
            async { Some(Ok(CleanupOutcome::Released(ReleaseState::deleted()))) }
        },
    )
    .await;
    assert_eq!(pass.released, 1);
}

#[tokio::test]
async fn unavailable_runner_cleanup_does_not_starve_an_available_runner() {
    let store = fresh_store();
    let offline = WorkerPlacement::new("offline-harness", Some("offline"));
    let online = WorkerPlacement::new("online-harness", Some("online"));
    let blocked: Vec<_> = (0..PASS_LIMIT)
        .map(|index| {
            (
                "/project".into(),
                format!("sidekick-old-{index}"),
                offline.clone(),
            )
        })
        .collect();
    store
        .record_placed_runner_session_releases(&blocked, reason::REQUEST_FINISHED, 1_000)
        .unwrap();
    store
        .record_placed_runner_session_releases(
            &[("/project".into(), "sidekick-online".into(), online.clone())],
            reason::REQUEST_FINISHED,
            2_000,
        )
        .unwrap();

    let pass = |now, offline_available| {
        let (online, offline) = (&online, &offline);
        run_placed_release_pass(
            &store,
            now,
            |_, _| true,
            move |route, _, _, _, _, _, _| {
                let ready = route == *online || (offline_available && route == *offline);
                async move { ready.then(|| Ok(CleanupOutcome::Released(ReleaseState::deleted()))) }
            },
        )
    };
    pass(2_000, false).await;
    pass(2_001, false).await;

    let ready = store
        .runner_session_release("/project", "sidekick-online")
        .unwrap()
        .unwrap();
    assert_eq!(
        ready.outcome.as_deref(),
        Some("deleted"),
        "cleanup for the available runner must not wait behind a full batch on another runner"
    );
    assert_eq!(pass(2_000 + FIRST_RETRY_MS - 1, true).await.released, 0);
    assert_eq!(
        pass(2_000 + FIRST_RETRY_MS, true).await.released,
        blocked.len()
    );
    for (root, session, _) in blocked {
        let row = store
            .runner_session_release(&root, &session)
            .unwrap()
            .unwrap();
        assert_eq!(row.outcome.as_deref(), Some("deleted"), "{row:?}");
    }
}

#[tokio::test]
async fn former_head_wait_persists_growing_backoff_and_caps_it() {
    let store = fresh_store();
    store
        .record_runner_session_release("/project", "head", reason::AGENT_TERMINAL, 1_000)
        .unwrap();
    let calls = AtomicU64::new(0);
    let pass = |now| {
        run_placed_release_pass(&store, now, may_release, |_, _, _, _, _, _, _| {
            calls.fetch_add(1, Ordering::Relaxed);
            async {
                Some(Ok(CleanupOutcome::AwaitingRunEnd {
                    state: Some(LlmRunnerLineageRunState::Paused),
                    run_id: Some("run-1".into()),
                    cancel_acknowledged: false,
                }))
            }
        })
    };
    let mut due = 2_000;
    for (attempt, delay) in [
        60_000, 120_000, 240_000, 480_000, 960_000, 1_920_000, 3_600_000, 3_600_000,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(pass(due).await.deferred, 1);
        assert_eq!(pass(due + 30_000).await, ReleasePass::default());
        assert_eq!(calls.load(Ordering::Relaxed), attempt as u64 + 1);
        let row = store
            .runner_session_release("/project", "head")
            .unwrap()
            .unwrap();
        due += delay;
        assert_eq!(row.next_attempt_at_ms, due);
        assert_eq!(row.attempts, attempt as i64 + 1);
        assert!(row.finished_at_ms.is_none());
        let reason = row.last_error.unwrap();
        assert!(
            reason.contains("Paused") && reason.contains("run-1"),
            "{reason}"
        );
    }
}

#[tokio::test]
async fn former_heads_waiting_for_run_end_do_not_starve_other_releases() {
    let store = fresh_store();
    let placement = WorkerPlacement::new("thalamus-harness", Some("opencode2"));
    let heads: Vec<_> = (0..PASS_LIMIT)
        .map(|index| {
            (
                "/project".into(),
                format!("head-{index}"),
                placement.clone(),
            )
        })
        .collect();
    store
        .record_placed_runner_session_releases(&heads, reason::AGENT_TERMINAL, 1_000)
        .unwrap();
    intend(&store, "sidekick-later", 2_000);

    let pass = |now| {
        run_placed_release_pass(
            &store,
            now,
            |_, _| true,
            |_, _, _, _, _, target, _| async move {
                Some(Ok(if target == ReleaseTarget::FormerHead {
                    CleanupOutcome::AwaitingRunEnd {
                        state: None,
                        run_id: None,
                        cancel_acknowledged: false,
                    }
                } else {
                    CleanupOutcome::Released(ReleaseState::deleted())
                }))
            },
        )
    };
    assert_eq!(pass(3_000).await.deferred as i64, PASS_LIMIT);
    assert_eq!(pass(33_000).await.released, 1);
    assert_eq!(
        store
            .runner_session_release("/project", "sidekick-later")
            .unwrap()
            .unwrap()
            .outcome
            .as_deref(),
        Some("deleted")
    );
    assert_eq!(
        store
            .due_runner_session_releases(33_000, PASS_LIMIT)
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn former_head_does_not_cancel_an_acknowledged_run_again() {
    use crate::test_support::runner::ScriptedBroca;
    use std::sync::Arc;

    let store = fresh_store();
    store
        .record_runner_session_release("/project", "head", reason::PROBE_REPLACED, 1_000)
        .unwrap();
    let polls = Arc::new(AtomicU64::new(0));
    let runner = ScriptedBroca::new(Arc::new(move |_, request| {
        let polls = Arc::clone(&polls);
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                OP_RUN_STATUS => match polls.fetch_add(1, Ordering::Relaxed) {
                    0 => json!({"state":"active", "run_id":"run-1"}),
                    1 => return Err(json!({"code":"unavailable", "message":"try again"})),
                    2 => json!({"state":"paused", "run_id":"run-1"}),
                    3 => json!({"state":"active", "run_id":"run-2"}),
                    4 => json!({"state":"completed", "run_id":"run-2"}),
                    _ => panic!("a finished intent must not be polled again"),
                },
                OP_RUN_CANCEL => json!({"state":"ack"}),
                OP_SESSION_RELEASE => json!({"state":"deleted"}),
                method => panic!("unexpected call {method}"),
            })
        })
    }));
    let mut due = 2_000;
    for (index, expected_ack) in ["run-1", "run-1", "run-1", "run-2", "run-2"]
        .into_iter()
        .enumerate()
    {
        // The next pass gets its cancellation knowledge from the row, not from
        // a consumer's in-memory state.
        let consumer = runner.consumer();
        let pass =
            run_placed_release_pass(&store, due, may_release, |_, _, session, _, _, _, ack| {
                let consumer = Arc::clone(&consumer);
                async move { Some(release_former_head(&consumer, &session, ack.as_deref()).await) }
            })
            .await;
        let row = store
            .runner_session_release("/project", "head")
            .unwrap()
            .unwrap();
        assert_eq!(
            row.acknowledged_cancel_run_id.as_deref(),
            Some(expected_ack)
        );
        assert_eq!(pass.released, usize::from(index == 4));
        due = row.next_attempt_at_ms;
    }
    let calls = runner.calls.lock().unwrap();
    let cancelled: Vec<_> = calls
        .iter()
        .filter(|(_, _, request)| request["method"] == OP_RUN_CANCEL)
        .map(|(_, _, request)| request["params"]["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(cancelled, ["run-1", "run-2"]);
    assert_eq!(calls.last().unwrap().2["method"], OP_SESSION_RELEASE);
}

#[tokio::test]
async fn a_transport_error_is_retried_with_backoff() {
    let store = fresh_store();
    intend(&store, "sidekick-flaky", 1_000);
    let pass = run_release_pass(&store, Some(true), 1_000, |_, _| async {
        Err(transport_error())
    })
    .await;
    assert_eq!(pass.deferred, 1);
    let row = store
        .runner_session_release("/project", "sidekick-flaky")
        .unwrap()
        .unwrap();
    assert_eq!(row.attempts, 1);
    assert_eq!(row.next_attempt_at_ms, 1_000 + FIRST_RETRY_MS);
    assert!(row.finished_at_ms.is_none());
    assert!(row.last_error.unwrap().contains("module_reloading"));

    // Not due before the backoff ends.
    let early = run_release_pass(&store, Some(true), 1_500, |_, _| async {
        panic!("called before the backoff ended")
    })
    .await;
    assert_eq!(early, ReleasePass::default());

    // The second failure doubles the delay.
    run_release_pass(&store, Some(true), 2_000, |_, _| async {
        Err(transport_error())
    })
    .await;
    let row = store
        .runner_session_release("/project", "sidekick-flaky")
        .unwrap()
        .unwrap();
    assert_eq!(row.next_attempt_at_ms, 2_000 + 2 * FIRST_RETRY_MS);

    let pass = run_release_pass(&store, Some(true), 4_000, |_, _| async {
        Ok(ReleaseState::deleted())
    })
    .await;
    assert_eq!(pass.released, 1);
}

#[tokio::test]
async fn a_crash_between_intent_and_call_only_repeats_the_call() {
    let store = fresh_store();
    intend(&store, "sidekick-crash", 1_000);
    // The first process called the runner (which deleted the session) and died
    // before marking the row done: the row is still due after restart.
    let first = run_release_pass(&store, Some(true), 1_000, |_, _| async {
        Err(LlmRunnerConsumerError::Message(
            "process killed mid call".into(),
        ))
    })
    .await;
    assert_eq!(first.deferred, 1);
    // After restart the release is repeated; the runner now has no session
    // under that name and answers absent, which finishes the intent.
    let calls = AtomicU64::new(0);
    let second = run_release_pass(&store, Some(true), 60_000, |_, _| {
        calls.fetch_add(1, Ordering::Relaxed);
        async { Ok(ReleaseState::absent()) }
    })
    .await;
    assert_eq!(second.released, 1);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    // A replayed ending event writes the intent again: it keeps the finished row.
    intend(&store, "sidekick-crash", 70_000);
    let third = run_release_pass(&store, Some(true), 80_000, |_, _| async {
        panic!("a replayed intent must not release twice")
    })
    .await;
    assert_eq!(third, ReleasePass::default());
}

#[tokio::test]
async fn intents_back_off_while_the_runner_does_not_declare_the_group() {
    let store = fresh_store();
    intend(&store, "sidekick-wait", 1_000);
    let mut due = 1_000;
    for (attempts, declared) in [None, Some(false)].into_iter().enumerate() {
        let pass = run_release_pass(&store, declared, due, |_, _| async {
            panic!("release called on a runner without session_retention")
        })
        .await;
        assert_eq!(pass.deferred, 1);
        let row = store
            .runner_session_release("/project", "sidekick-wait")
            .unwrap()
            .unwrap();
        due += FIRST_RETRY_MS * (1 << attempts);
        assert_eq!(row.next_attempt_at_ms, due);
        assert_eq!(row.attempts, attempts as i64 + 1);
        assert!(row.finished_at_ms.is_none());
    }
    let pass = run_release_pass(&store, Some(true), due, |_, _| async {
        Ok(ReleaseState::deleted())
    })
    .await;
    assert_eq!(pass.released, 1);
}

#[tokio::test]
async fn an_intent_older_than_the_longest_policy_expires_without_a_call() {
    let store = fresh_store();
    intend(&store, "sidekick-old", 0);
    let pass = run_release_pass(&store, Some(true), GIVE_UP_AFTER_MS, |_, _| async {
        panic!("an expired release must not be called")
    })
    .await;
    assert_eq!(pass.expired, 1);
    let row = store
        .runner_session_release("/project", "sidekick-old")
        .unwrap()
        .unwrap();
    assert_eq!(row.outcome.as_deref(), Some("expired"));
}

/// The runner keeps a head's chat for as long as nobody releases it.
#[tokio::test]
async fn a_retired_agents_chat_is_released_however_long_the_runner_was_away() {
    let store = fresh_store();
    let placement = WorkerPlacement::new("thalamus-harness", Some("opencode2"));
    store
        .record_placed_runner_session_releases(
            &[("/project".into(), "ses_terminal".into(), placement)],
            reason::AGENT_TERMINAL,
            0,
        )
        .unwrap();
    let away = run_placed_release_pass(
        &store,
        GIVE_UP_AFTER_MS,
        may_release,
        |_, _, _, _, _, _, _| async { None },
    )
    .await;
    assert_eq!((away.expired, away.deferred), (0, 1));
    let back = run_placed_release_pass(
        &store,
        2 * GIVE_UP_AFTER_MS,
        may_release,
        |_, _, session, _, _, _, _| async move {
            assert_eq!(session, "ses_terminal");
            Some(Ok(CleanupOutcome::Released(ReleaseState::deleted())))
        },
    )
    .await;
    assert_eq!(back.released, 1);
}

#[tokio::test]
async fn unavailable_cleanup_keeps_an_outstanding_run_past_the_expiry_age() {
    let store = fresh_store();
    let session = "sidekick-with-run";
    intend(&store, session, 0);
    store.record_owned_run_start(session, "run", 1).unwrap();

    let pass = run_placed_release_pass(
        &store,
        GIVE_UP_AFTER_MS,
        |_, _| true,
        |_, _, _, run, _, _, _| {
            assert_eq!(run.as_deref(), Some("run"));
            async { None }
        },
    )
    .await;
    assert_eq!(pass.expired, 0);
    assert_eq!(pass.deferred, 1);
    let row = store
        .runner_session_release("/project", session)
        .unwrap()
        .unwrap();
    assert!(row.finished_at_ms.is_none());
    assert_eq!(row.next_attempt_at_ms, GIVE_UP_AFTER_MS + FIRST_RETRY_MS);
}

#[tokio::test]
async fn an_intent_for_a_kept_session_is_dropped_and_never_sent() {
    // Intents an earlier core recorded when a worker settled or a consult ended.
    // Those sessions are kept for days so their
    // transcripts stay readable, so none may reach the runner.
    let store = fresh_store();
    let kept = [
        "bg_0000006789abcdef",
        "alfonso:bg_0000006789abcdef",
        "consult-cn_1-panel-r1-a1",
        "seat-core-never-named",
    ];
    for session in kept {
        intend(&store, session, 1_000);
    }
    intend(&store, "sidekick-lead", 1_000);
    let calls = Mutex::new(Vec::new());
    let pass = run_release_pass(&store, Some(true), 2_000, |_, session| {
        calls.lock().unwrap().push(session);
        async { Ok(ReleaseState::absent()) }
    })
    .await;
    assert_eq!(
        calls.into_inner().unwrap(),
        vec!["sidekick-lead".to_string()]
    );
    assert_eq!(pass.released, 1, "{pass:?}");
    assert_eq!(pass.superseded, kept.len(), "{pass:?}");
    for session in kept {
        let row = store
            .runner_session_release("/project", session)
            .unwrap()
            .unwrap();
        assert_eq!(row.outcome.as_deref(), Some("superseded"), "{session}");
    }
    // Nothing is due any more.
    let again = run_release_pass(&store, Some(true), i64::MAX / 2, |_, _| async {
        panic!("a superseded intent must never be sent")
    })
    .await;
    assert_eq!(again, ReleasePass::default());
}

#[tokio::test]
async fn kept_intents_are_dropped_even_while_the_runner_does_not_declare_the_group() {
    let store = fresh_store();
    intend(&store, "bg_0000006789abcdef", 1_000);
    intend(&store, "gather-wait", 1_000);
    let pass = run_release_pass(&store, None, 2_000, |_, _| async {
        panic!("release called on a runner without session_retention")
    })
    .await;
    assert_eq!(pass.superseded, 1, "{pass:?}");
    let waiting = store
        .runner_session_release("/project", "gather-wait")
        .unwrap()
        .unwrap();
    assert!(waiting.finished_at_ms.is_none());
}

#[test]
fn only_sessions_kept_for_nothing_are_recorded_for_release() {
    let store = fresh_store();
    let root = prefrontal_test_support::ScratchDir::new("session-retention-record-policy");
    crate::core_config::applied::fixtures::publish_process_project(
        root.path(),
        json!({"session_retention":{"sidekicks":0}}),
    );
    let sessions: Vec<_> = [
        "sidekick-lead",
        "sidekick-reader",
        "gather-1",
        "bg_0000006789abcdef",
        "consult-cn_1-panel-r1-a1",
    ]
    .into_iter()
    .map(|session| {
        (
            root.path().to_str().unwrap().to_string(),
            session.to_string(),
            WorkerPlacement::default(),
        )
    })
    .collect();
    record_placed_releases(&store, &sessions, reason::REQUEST_FINISHED, 1_000).unwrap();
    let mut recorded: Vec<String> = store
        .list_runner_session_releases()
        .unwrap()
        .into_iter()
        .map(|row| row.session_id)
        .collect();
    recorded.sort();
    assert_eq!(recorded, vec!["sidekick-lead", "sidekick-reader"]);
}

/// The runner's owner allows deleting the hidden copy of an archived or moved
/// chat from some version on. Older ones refuse for as long as they run.
#[tokio::test]
async fn a_hidden_copy_is_asked_for_until_an_updated_runner_deletes_it() {
    use crate::test_support::runner::ScriptedBroca;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    let store = fresh_store();
    let placement = WorkerPlacement::new("thalamus", Some("opencode2"));
    store
        .record_placed_runner_session_releases(
            &[("/project".into(), "ses_hidden".into(), placement)],
            reason::HIDDEN_COPY,
            1_000,
        )
        .unwrap();
    let updated = Arc::new(AtomicBool::new(false));
    let runner = ScriptedBroca::new(Arc::new({
        let updated = Arc::clone(&updated);
        move |_, request| {
            assert_eq!(
                request["method"], OP_SESSION_RELEASE,
                "a hidden copy runs nothing that could be probed or cancelled"
            );
            let updated = updated.load(Ordering::Relaxed);
            Box::pin(async move {
                if updated {
                    Ok(json!({"state": "deleted"}))
                } else {
                    Err(json!({"code": "session_held_elsewhere", "message": "held elsewhere"}))
                }
            })
        }
    }));
    let consumer = runner.consumer();
    let pass = |now| {
        run_placed_release_pass(
            &store,
            now,
            |_, _| false,
            |_, _, session, run, release, target, _| {
                assert!(release && run.is_none() && target == ReleaseTarget::LeftSession);
                let consumer = Arc::clone(&consumer);
                async move { Some(release_head_session(&consumer, &session).await) }
            },
        )
    };
    let row = || {
        store
            .runner_session_release("/project", "ses_hidden")
            .unwrap()
            .unwrap()
    };

    let mut now = 1_000;
    let mut pauses = Vec::new();
    for _ in 0..14 {
        assert_eq!(pass(now).await.deferred, 1);
        let row = row();
        assert_eq!((row.finished_at_ms, row.outcome), (None, None));
        assert!(row.last_error.unwrap().contains("session_held_elsewhere"));
        pauses.push(row.next_attempt_at_ms - now);
        now = row.next_attempt_at_ms;
    }
    assert_eq!(pauses[..3], [1_000, 2_000, 4_000]);
    assert_eq!(pauses[12..], [MAX_RETRY_MS, MAX_RETRY_MS]);
    now += 2 * GIVE_UP_AFTER_MS;
    assert_eq!(pass(now).await.deferred, 1, "the row never expires");

    updated.store(true, Ordering::Relaxed);
    assert_eq!(pass(now + MAX_RETRY_MS).await.released, 1);
    assert_eq!(row().outcome.as_deref(), Some("deleted"));
    assert_eq!(pass(i64::MAX / 2).await, ReleasePass::default());
}

#[tokio::test]
async fn a_hidden_copy_that_lives_again_is_not_released() {
    let store = fresh_store();
    store
        .record_placed_runner_session_releases(
            &[(
                "/project".into(),
                "ses_hidden".into(),
                WorkerPlacement::new("broca", Some("broca")),
            )],
            reason::HIDDEN_COPY,
            1_000,
        )
        .unwrap();
    store
        .register_inbox_test_head("agent_survivor", "broca", "ses_hidden")
        .unwrap();
    let pass = run_placed_release_pass(
        &store,
        2_000,
        |_, _| false,
        |_, _, session, _, _, _, _| async move {
            panic!("{session} is the chat of a live agent");
        },
    )
    .await;
    assert_eq!(pass.superseded, 1);
}
