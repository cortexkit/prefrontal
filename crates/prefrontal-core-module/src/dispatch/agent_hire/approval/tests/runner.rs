use std::{cell::Cell, collections::VecDeque, pin::pin, sync::Mutex};

use futures_util::poll;
use prefrontal_base::agent_identity_relay::RelayFailure;
use subc_protocol::ErrorBody;
use tokio::time::{sleep, Instant};

use super::*;

fn runtime(dir: &ScratchDir, store: &Arc<AlfonsoCoreStore>) -> Arc<ManagerRuntime> {
    Arc::new(ManagerRuntime::new_for_tests(
        Arc::clone(store),
        dir.join("conn.json"),
        dir.join("core.db"),
        dir.path().to_path_buf(),
    ))
}

fn approved_catalog_hire(dir: &ScratchDir, store: &AlfonsoCoreStore, code: &str) -> AskRequest {
    let mut raw = params();
    raw["persona"] = json!({"package":"@example/persona"});
    let ask = record(
        store,
        HEAD,
        &HireDecisionAction::Hire {
            params: raw.clone(),
        },
    )
    .unwrap();
    answer(store, &ask, "Approve");
    let decision = due(store, AT);
    let key = decision.request_key();
    raw["request_key"] = json!(key);
    assert!(matches!(
        store
            .register_hire_request_for(
                &key,
                &raw,
                &HirePlacement::Hiree(PROJECT.into()),
                Ok(&launch(dir, &raw)),
                AT,
                Some(HEAD),
                None,
                None,
            )
            .unwrap(),
        RegisterHireRequest::Present(_)
    ));
    for step in [HireStep::B, HireStep::C] {
        store.checkpoint_hire_step(&key, step, HIREE, AT).unwrap();
    }
    store
        .record_hire_reply(
            &key,
            &HireReply::failed(HireStep::D, code, Some(HIREE.into())),
            AT,
        )
        .unwrap();
    ask
}

#[tokio::test(start_paused = true)]
async fn permanent_catalog_failure_survives_restart_without_a_retry_or_short_poll() {
    let (dir, store) = fixture();
    let ask = approved_catalog_hire(&dir, &store, "harness_not_supported");
    let key = format!("hire-ask:{}", ask.request_id);
    let failed = store.hire_request(&key).unwrap().unwrap();
    drop(store);

    let store = Arc::new(open(&dir));
    let manager = runtime(&dir, &store);
    let retirement_wake = Notify::new();
    let start = Instant::now();
    let drains = Cell::new(0);
    let mut runner = pin!(run_approval_loop(
        &store,
        &manager,
        &retirement_wake,
        || AT + start.elapsed().as_millis() as i64,
        || drains.set(drains.get() + 1),
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(wire(&store, &ask)["resolution"], "harness_not_supported");
    assert_eq!(store.hire_request(&key).unwrap(), Some(failed.clone()));
    let after_drain = drains.get();

    sleep(SAFETY_PASS - Duration::from_secs(1)).await;
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(
        drains.get(),
        after_drain,
        "permanent failures must not schedule an early drain"
    );

    sleep(Duration::from_secs(1)).await;
    assert!(poll!(runner.as_mut()).is_pending());
    assert!(drains.get() > after_drain);
    assert_eq!(store.hire_request(&key).unwrap(), Some(failed));
}

#[tokio::test]
async fn retryable_catalog_failure_uses_only_the_capped_recovery_deadline() {
    async fn recover(
        store: &AlfonsoCoreStore,
        retries: &mut HashMap<String, CatalogHireRetry>,
        now: i64,
        attempts: &Cell<usize>,
    ) -> i64 {
        recover_catalog_hires(
            store,
            retries,
            || now,
            |request, decision| async move {
                assert!(decision.is_some(), "resume under the recorded approval");
                attempts.set(attempts.get() + 1);
                request.reply
            },
            |_, _| panic!("a retryable reply doesn't finish the approval"),
        )
        .await
        .unwrap()
    }

    let (dir, store) = fixture();
    let ask = approved_catalog_hire(&dir, &store, "folder_not_approved");
    assert!(store.due_hire_decisions(i64::MAX).unwrap().is_empty());
    assert_eq!(store.next_hire_decision_at(AT - 1).unwrap(), None);

    let mut retries = HashMap::new();
    let attempts = Cell::new(0);
    let mut at = AT;
    for (count, delay) in [
        1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000, 512_000, 600_000,
        600_000,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            recover(&store, &mut retries, at, &attempts).await,
            at + delay
        );
        at += delay;
        assert_eq!(recover(&store, &mut retries, at - 1, &attempts).await, at);
        assert_eq!(
            attempts.get(),
            count,
            "no attempt before its recovery deadline"
        );
    }
    assert!(wire(&store, &ask)["resolution"].is_null());
}

#[tokio::test(start_paused = true)]
async fn idle_runner_only_reads_again_on_the_safety_pass() {
    let (dir, store) = fixture();
    let store = Arc::new(store);
    let mut runner = pin!(run_approval_runner(
        Arc::clone(&store),
        runtime(&dir, &store),
        Arc::new(Notify::new()),
    ));
    let before = store.connection_access_call_count();
    assert!(poll!(runner.as_mut()).is_pending());
    let after_drain = store.connection_access_call_count();
    assert!(after_drain > before);

    sleep(Duration::from_secs(30)).await;
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(store.connection_access_call_count(), after_drain);

    sleep(SAFETY_PASS - Duration::from_secs(30)).await;
    assert!(poll!(runner.as_mut()).is_pending());
    assert!(store.connection_access_call_count() > after_drain);
}

#[tokio::test(start_paused = true)]
async fn committed_answer_wakes_waiting_runner_without_advancing_time() {
    let (dir, store) = fixture();
    let ask = proposal(&store);
    let store = Arc::new(store);
    let mut runner = pin!(run_approval_runner(
        Arc::clone(&store),
        runtime(&dir, &store),
        Arc::new(Notify::new()),
    ));
    let start = Instant::now();
    assert!(poll!(runner.as_mut()).is_pending());
    assert!(wire(&store, &ask)["resolution"].is_null());
    answer(&store, &ask, "Decline");
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(wire(&store, &ask)["resolution"], "declined");
    assert_eq!(Instant::now(), start);
}

#[tokio::test(start_paused = true)]
async fn edited_hire_end_wakes_waiting_runner_without_an_ask_write() {
    let (dir, store) = fixture();
    let ask = proposal(&store);
    let key = "runner-edited-hire";
    let mut raw = params();
    raw["request_key"] = json!(key);
    raw["proposal"] = json!(ask.request_id);
    let registered = store
        .register_hire_request_for(
            key,
            &raw,
            &HirePlacement::Hiree(PROJECT.into()),
            Ok(&launch(&dir, &raw)),
            AT,
            None,
            Some((&ask.request_id, "person")),
            None,
        )
        .unwrap();
    assert!(matches!(registered, RegisterHireRequest::Present(_)));
    let app_request = try_lock_hire_request(key).unwrap();
    let store = Arc::new(store);
    let mut runner = pin!(run_approval_runner(
        Arc::clone(&store),
        runtime(&dir, &store),
        Arc::new(Notify::new()),
    ));
    let start = Instant::now();
    assert!(poll!(runner.as_mut()).is_pending());
    assert!(wire(&store, &ask)["resolution"].is_null());
    assert_eq!(store.active_edited_hire(key).unwrap().unwrap().attempts, 0);
    store
        .record_hire_reply(key, &HireReply::refused("model_not_offered"), AT)
        .unwrap();
    drop(app_request);
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(wire(&store, &ask)["resolution"], "model_not_offered");
    assert_eq!(Instant::now(), start);
}

#[tokio::test(start_paused = true)]
async fn restarted_runner_drains_an_answer_committed_before_subscribing() {
    let (dir, store) = fixture();
    let ask = proposal(&store);
    answer(&store, &ask, "Decline");
    drop(store);

    let store = Arc::new(open(&dir));
    let mut runner = pin!(run_approval_runner(
        Arc::clone(&store),
        runtime(&dir, &store),
        Arc::new(Notify::new()),
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(wire(&store, &ask)["resolution"], "declined");
}

#[tokio::test(start_paused = true)]
async fn persisted_retry_fires_at_its_deadline_after_restart_without_a_commit() {
    let (dir, store) = fixture();
    let ask = proposal(&store);
    answer(&store, &ask, "Approve");
    let key = due(&store, AT).request_key();
    assert!(store
        .begin_hire_decision_attempt(&ask.request_id, 0, AT)
        .unwrap());
    store
        .record_hire_decision_retry(&ask.request_id, "identity_pending", None, false, AT + 10)
        .unwrap();
    // A terminal request lets the next attempt reconcile the stored result
    // without calling a relay or starting a hire.
    assert!(matches!(
        store
            .register_hire_request_for(
                &key,
                &params(),
                &HirePlacement::Hiree(PROJECT.into()),
                Err("model_not_offered"),
                AT + 11,
                Some(HEAD),
                None,
                None,
            )
            .unwrap(),
        RegisterHireRequest::Present(_)
    ));
    drop(store);

    let store = Arc::new(open(&dir));
    let manager = runtime(&dir, &store);
    let retirement_wake = Notify::new();
    let start = Instant::now();
    let now = || AT + start.elapsed().as_millis() as i64;
    let mut runner = pin!(run_approval_loop(
        &store,
        &manager,
        &retirement_wake,
        now,
        || {},
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    sleep(Duration::from_millis(30_009)).await;
    assert!(poll!(runner.as_mut()).is_pending());
    assert!(wire(&store, &ask)["resolution"].is_null());
    sleep(Duration::from_millis(1)).await;
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(wire(&store, &ask)["resolution"], "model_not_offered");
}

#[tokio::test(start_paused = true)]
async fn answer_racing_the_first_empty_drain_is_not_lost_before_waiting() {
    let (dir, store) = fixture();
    let ask = proposal(&store);
    let store = Arc::new(store);
    let manager = runtime(&dir, &store);
    let retirement_wake = Notify::new();
    let mut race = Some(&ask);
    let mut runner = pin!(run_approval_loop(
        &store,
        &manager,
        &retirement_wake,
        || AT,
        || {
            if let Some(ask) = race.take() {
                assert!(wire(&store, ask)["resolution"].is_null());
                answer(&store, ask, "Decline");
            }
        }
    ));
    let start = Instant::now();
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(wire(&store, &ask)["resolution"], "declined");
    assert_eq!(Instant::now(), start);
}

const EDITED_KEY: &str = "edited-hire";

fn edited_hire(dir: &ScratchDir, store: &AlfonsoCoreStore, catalog: bool) -> AskRequest {
    let ask = proposal(store);
    let mut raw = params();
    if catalog {
        raw["persona"] = json!({"package":"@example/persona"});
    }
    raw["request_key"] = json!(EDITED_KEY);
    raw["proposal"] = json!(ask.request_id);
    let mut launch = launch(dir, &raw);
    // A malformed frozen model makes each local start fail without a runner or relay.
    launch.model = Value::Null;
    assert!(matches!(
        store
            .register_hire_request_for(
                EDITED_KEY,
                &raw,
                &HirePlacement::Hiree(PROJECT.into()),
                Ok(&launch),
                AT,
                None,
                Some((&ask.request_id, "person")),
                None,
            )
            .unwrap(),
        RegisterHireRequest::Present(_)
    ));
    for step in [HireStep::B, HireStep::C] {
        store
            .checkpoint_hire_step(EDITED_KEY, step, HIREE, AT)
            .unwrap();
    }
    ask
}

fn assert_edited_outcome(store: &AlfonsoCoreStore, ask: &AskRequest, code: &str) {
    assert_eq!(wire(store, ask)["answer"], "approved_with_changes");
    assert_eq!(wire(store, ask)["resolution"], code);
    let notice = notices(store, "hire_outcome");
    assert_eq!(notice.len(), 1);
    let source: Value = serde_json::from_str(&notice[0]).unwrap();
    assert_eq!(source["outcome"], code);
    assert_eq!(source["agent_id"], HIREE);
    assert_eq!(source["ask_id"], ask.request_id);
    assert_eq!(source["decision"], "approved_with_changes");
}

#[tokio::test(start_paused = true)]
async fn edited_hire_permanent_failures_report_the_outcome_and_settle_the_ask() {
    for (catalog, in_backoff) in [(true, false), (false, false), (false, true)] {
        let (dir, store) = fixture();
        let ask = edited_hire(&dir, &store, catalog);
        let at = if in_backoff {
            store
                .record_hire_reply(
                    EDITED_KEY,
                    &HireReply::failed(HireStep::D, "start_failed", Some(HIREE.into())),
                    AT,
                )
                .unwrap();
            store
                .count_initial_edited_hire_attempt(&ask.request_id)
                .unwrap();
            let retry_at = AT + 30_000;
            assert!(store
                .begin_hire_decision_attempt(&ask.request_id, 1, retry_at)
                .unwrap());
            retry_at
        } else {
            AT
        };
        let code = "harness_not_supported";
        let failure = HireReply::failed(HireStep::D, code, Some(HIREE.into()));
        store.record_hire_reply(EDITED_KEY, &failure, at).unwrap();
        drop(store);
        let store = Arc::new(open(&dir));
        let manager = runtime(&dir, &store);
        let retirement_wake = Notify::new();
        let start = Instant::now();
        let mut runner = pin!(run_approval_loop(
            &store,
            &manager,
            &retirement_wake,
            || at + start.elapsed().as_millis() as i64,
            || {},
        ));
        assert!(poll!(runner.as_mut()).is_pending());
        assert_edited_outcome(&store, &ask, code);
        sleep(SAFETY_PASS).await;
        assert!(poll!(runner.as_mut()).is_pending());
        assert_edited_outcome(&store, &ask, code);
        assert_eq!(
            store.hire_request(EDITED_KEY).unwrap().unwrap().reply,
            Some(failure)
        );
        assert!(store.due_hire_decisions(i64::MAX).unwrap().is_empty());
        // The decision is settled, but a hire decision is a question to the
        // person, and those are kept forever.
        assert!(wire(&store, &ask)["resolutionAtMs"].is_number());
        assert_eq!(store.prune_resolved_asks(i64::MAX, 10).unwrap(), 0);
        assert!(AskStore::get(store.as_ref(), &ask.request_id)
            .unwrap()
            .is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn pending_edited_local_hire_runs_its_first_card_attempt_after_restart() {
    let _installed =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let (dir, store) = fixture();
    let ask = edited_hire(&dir, &store, false);
    assert_eq!(
        store
            .active_edited_hire(EDITED_KEY)
            .unwrap()
            .unwrap()
            .attempts,
        0
    );
    assert!(store
        .hire_request(EDITED_KEY)
        .unwrap()
        .unwrap()
        .reply
        .is_none());
    drop(store);

    let store = Arc::new(open(&dir));
    let manager = runtime(&dir, &store);
    let retirement_wake = Notify::new();
    let mut runner = pin!(run_approval_loop(
        &store,
        &manager,
        &retirement_wake,
        || AT,
        || {},
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(
        store
            .active_edited_hire(EDITED_KEY)
            .unwrap()
            .unwrap()
            .attempts,
        1
    );
    assert_eq!(
        store.hire_request(EDITED_KEY).unwrap().unwrap().reply,
        Some(HireReply::failed(
            HireStep::D,
            "start_failed",
            Some(HIREE.into())
        ))
    );
    assert!(wire(&store, &ask)["resolution"].is_null());
    assert_eq!(store.next_hire_decision_at(AT).unwrap(), Some(AT + 30_000));
}

#[tokio::test(start_paused = true)]
async fn edited_local_hire_retries_on_the_card_schedule_and_reports_the_last_failure() {
    let _installed =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let (dir, store) = fixture();
    let ask = edited_hire(&dir, &store, false);
    let code = "start_failed";
    let failure = HireReply::failed(HireStep::D, code, Some(HIREE.into()));
    store.record_hire_reply(EDITED_KEY, &failure, AT).unwrap();
    let retirement_wake = Notify::new();
    {
        let store = Arc::new(store);
        let manager = runtime(&dir, &store);
        let mut runner = pin!(run_approval_loop(
            &store,
            &manager,
            &retirement_wake,
            || AT,
            || {}
        ));
        assert!(poll!(runner.as_mut()).is_pending());
        assert!(wire(&store, &ask)["resolution"].is_null());
        assert_eq!(store.next_hire_decision_at(AT).unwrap(), Some(AT + 30_000));
    }
    let store = Arc::new(open(&dir));
    let manager = runtime(&dir, &store);
    let start = Instant::now();
    let mut runner = pin!(run_approval_loop(
        &store,
        &manager,
        &retirement_wake,
        || AT + start.elapsed().as_millis() as i64,
        || {},
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    for (count, delay) in (1..=9).zip([30, 60, 120, 240, 480, 960, 1920, 3600, 3600]) {
        sleep(Duration::from_secs(delay) - Duration::from_millis(1)).await;
        assert!(poll!(runner.as_mut()).is_pending());
        assert!(wire(&store, &ask)["resolution"].is_null());
        assert!(notices(&store, "hire_outcome").is_empty());
        assert_eq!(
            store
                .active_edited_hire(EDITED_KEY)
                .unwrap()
                .unwrap()
                .attempts,
            count
        );
        sleep(Duration::from_millis(1)).await;
        assert!(poll!(runner.as_mut()).is_pending());
    }
    assert_edited_outcome(&store, &ask, code);
    // Settled, and kept: a hire decision is a question to the person.
    assert!(wire(&store, &ask)["resolutionAtMs"].is_number());
    assert_eq!(store.prune_resolved_asks(i64::MAX, 10).unwrap(), 0);
}

/// The proposer reads why, whether the hire failed itself, or its deferred
/// start failed before or after the approval closed.
#[test]
fn the_proposers_notice_says_why_the_start_failed() {
    use prefrontal_core_store::hire_request::HireFailure;

    let code = "start_failed";
    for detail in [Some("The team-rules module didn't answer in time."), None] {
        let failure = HireFailure {
            code: code.into(),
            detail: detail.map(str::to_owned),
        };
        for (deferred, closed_first) in [(false, false), (true, false), (true, true)] {
            let (dir, store) = fixture();
            let ask = edited_hire(&dir, &store, deferred);
            let decision = store.active_edited_hire(EDITED_KEY).unwrap().unwrap();
            let finish = |code| {
                assert!(store
                    .finish_hire_decision(&decision, code, Some(HIREE), false, AT + 1)
                    .unwrap());
            };
            if deferred {
                let package = Some("@example/persona");
                assert!(store
                    .prepare_deferred_catalog_hire_start(EDITED_KEY, HIREE, package, None)
                    .unwrap());
                store
                    .defer_catalog_hire_start(EDITED_KEY, HIREE, AT)
                    .unwrap();
                if closed_first {
                    finish("started");
                }
                store
                    .record_deferred_catalog_hire_failure(
                        EDITED_KEY,
                        HIREE,
                        HireStep::D,
                        &failure,
                        true,
                        None,
                        AT,
                    )
                    .unwrap();
                if !closed_first {
                    finish("started");
                }
            } else {
                let reply = HireReply::failed(HireStep::D, failure.clone(), Some(HIREE.into()));
                store.record_hire_reply(EDITED_KEY, &reply, AT).unwrap();
                finish(code);
            }
            let key = if closed_first {
                format!("hire-deferred-failure:{}", ask.request_id)
            } else {
                format!("hire-outcome:{}", ask.request_id)
            };
            let text: String = store
                .with_board_write_for_test(|conn| {
                    conn.query_row(
                        "SELECT json_extract(notice_json,'$.content.text') FROM inbox_item
                         WHERE idempotency_key=?1",
                        [&key],
                        |row| row.get(0),
                    )
                })
                .unwrap();
            let why = detail
                .map(|detail| format!(" {detail}"))
                .unwrap_or_default();
            assert_eq!(
                text,
                format!("Your proposal was approved but didn't finish (start_failed).{why} {HIREE} exists without a finished start; it shows as failed in hire(action=\"list\"), and you can propose retiring it.")
            );
        }
    }
}

#[tokio::test]
async fn edited_hire_can_still_finish_with_started() {
    let (dir, store) = fixture();
    let ask = edited_hire(&dir, &store, false);
    for step in [HireStep::D, HireStep::E, HireStep::F] {
        store
            .checkpoint_hire_step(EDITED_KEY, step, HIREE, AT)
            .unwrap();
    }
    store
        .record_hire_reply(
            EDITED_KEY,
            &HireReply::Started {
                agent_id: HIREE.into(),
            },
            AT,
        )
        .unwrap();
    let store = Arc::new(store);
    let mut runner = pin!(run_approval_runner(
        Arc::clone(&store),
        runtime(&dir, &store),
        Arc::new(Notify::new())
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    assert_edited_outcome(&store, &ask, "started");
}

#[tokio::test]
async fn edited_catalog_hire_recovers_under_the_app_key_and_finishes_its_decision() {
    let (dir, store) = fixture();
    let ask = edited_hire(&dir, &store, true);
    let failure = HireReply::failed(HireStep::D, "start_failed", Some(HIREE.into()));
    store.record_hire_reply(EDITED_KEY, &failure, AT).unwrap();
    assert!(store.due_hire_decisions(i64::MAX).unwrap().is_empty());
    let store = &store;
    let mut retries = HashMap::new();
    let attempts = Cell::new(0);
    for (time, deadline, count) in [
        (0, Some(1_000), 0),
        (1_000, Some(3_000), 1),
        (3_000, None, 2),
    ] {
        let next = recover_catalog_hires(
            store,
            &mut retries,
            || AT + time,
            |request, edited| {
                let attempts = &attempts;
                async move {
                    assert_eq!(request.request_key, EDITED_KEY);
                    assert_eq!(
                        edited.unwrap().edited_request_key.as_deref(),
                        Some(EDITED_KEY)
                    );
                    attempts.set(attempts.get() + 1);
                    if attempts.get() == 1 {
                        return request.reply;
                    }
                    for step in [HireStep::D, HireStep::E, HireStep::F] {
                        store
                            .checkpoint_hire_step(EDITED_KEY, step, HIREE, AT + time)
                            .unwrap();
                    }
                    let reply = HireReply::Started {
                        agent_id: HIREE.into(),
                    };
                    store
                        .record_hire_reply(EDITED_KEY, &reply, AT + time)
                        .unwrap();
                    Some(reply)
                }
            },
            |decision, reply| {
                let (code, agent) = reply_outcome(reply);
                assert!(store.finish_hire_decision(decision, code, agent, false, AT + time)?);
                Ok(())
            },
        )
        .await;
        assert_eq!(next, deadline.map(|at| AT + at));
        assert_eq!(attempts.get(), count);
        if deadline.is_some() {
            assert!(wire(store, &ask)["resolution"].is_null());
        }
    }
    assert_edited_outcome(store, &ask, "started");
}

/// The app's own hire names the persona by a string or leaves it out. No approval
/// stands behind it, so only this recovery sends its first message again.
#[tokio::test]
async fn a_direct_hire_by_persona_name_recovers_without_another_call() {
    let key = "app-hire";
    for persona in [Some("swe-head"), None] {
        let (dir, store) = fixture();
        let mut raw = params();
        match persona {
            Some(persona) => raw["persona"] = json!(persona),
            None => drop(raw.as_object_mut().unwrap().remove("persona")),
        }
        raw["request_key"] = json!(key);
        assert!(matches!(
            store
                .register_hire_request(
                    key,
                    &raw,
                    &HirePlacement::Hiree(PROJECT.into()),
                    Ok(&launch(&dir, &raw)),
                    AT,
                )
                .unwrap(),
            RegisterHireRequest::Present(_)
        ));
        for step in [HireStep::B, HireStep::C, HireStep::D] {
            store.checkpoint_hire_step(key, step, HIREE, AT).unwrap();
        }
        let failure = HireReply::failed(HireStep::E, "note_failed", Some(HIREE.into()));
        store.record_hire_reply(key, &failure, AT).unwrap();

        let store = &store;
        let raw = &raw;
        let mut retries = HashMap::new();
        let attempts = Cell::new(0);
        for (time, deadline, count) in [
            (0, Some(1_000), 0),
            (1_000, Some(3_000), 1),
            (3_000, None, 2),
        ] {
            let next = recover_catalog_hires(
                store,
                &mut retries,
                || AT + time,
                |request, decision| {
                    let attempts = &attempts;
                    async move {
                        assert!(decision.is_none());
                        assert_eq!(&request.params, raw, "the frozen request is resumed");
                        attempts.set(attempts.get() + 1);
                        if attempts.get() == 1 {
                            // The installed personas aren't read yet.
                            return Some(HireReply::refused("persona_not_ready"));
                        }
                        for step in [HireStep::E, HireStep::F] {
                            store
                                .checkpoint_hire_step(key, step, HIREE, AT + time)
                                .unwrap();
                        }
                        let reply = HireReply::Started {
                            agent_id: HIREE.into(),
                        };
                        store.record_hire_reply(key, &reply, AT + time).unwrap();
                        Some(reply)
                    }
                },
                |_, _| panic!("no approval stands behind this hire"),
            )
            .await;
            assert_eq!(next, deadline.map(|at| AT + at));
            assert_eq!(attempts.get(), count);
        }
        assert!(store.pending_catalog_hires().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_hire_that_the_app_still_runs_holds_up_no_approval() {
    let (dir, store) = fixture();
    let ask = proposal(&store);
    let key = "app-hire-in-progress";
    let mut raw = params();
    raw.as_object_mut().unwrap().remove("persona");
    raw["request_key"] = json!(key);
    assert!(matches!(
        store
            .register_hire_request(
                key,
                &raw,
                &HirePlacement::Hiree(PROJECT.into()),
                Ok(&launch(&dir, &raw)),
                AT,
            )
            .unwrap(),
        RegisterHireRequest::Present(_)
    ));
    store
        .checkpoint_hire_step(key, HireStep::B, HIREE, AT)
        .unwrap();
    assert_eq!(store.pending_catalog_hires().unwrap().len(), 1);
    let _app_request = try_lock_hire_request(key).unwrap();

    let store = Arc::new(store);
    let manager = runtime(&dir, &store);
    let retirement_wake = Notify::new();
    let start = Instant::now();
    let drains = Cell::new(0);
    let mut runner = pin!(run_approval_loop(
        &store,
        &manager,
        &retirement_wake,
        || AT + start.elapsed().as_millis() as i64,
        || drains.set(drains.get() + 1),
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    assert!(drains.get() > 0, "the turn ends while the app's call runs");

    answer(&store, &ask, "Approve");
    // This hire already has a recorded refusal, so the runner only has to publish it. It
    // needs no connection to the registry that creates agents.
    assert!(matches!(
        store
            .register_hire_request_for(
                &format!("hire-ask:{}", ask.request_id),
                &params(),
                &HirePlacement::Hiree(PROJECT.into()),
                Err("model_not_offered"),
                AT,
                Some(HEAD),
                None,
                None,
            )
            .unwrap(),
        RegisterHireRequest::Present(_)
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    assert_eq!(wire(&store, &ask)["resolution"], "model_not_offered");
}

fn queued_replacement(dir: &ScratchDir, store: &AlfonsoCoreStore) -> AskRequest {
    let mut raw = params();
    raw["persona"] = json!({"package":"@example/persona"});
    let ask = record(
        store,
        HEAD,
        &HireDecisionAction::Hire {
            params: raw.clone(),
        },
    )
    .unwrap();
    answer(store, &ask, "Approve");
    let key = due(store, AT).request_key();
    raw["request_key"] = json!(key);
    assert!(matches!(
        store
            .register_hire_request_for(
                &key,
                &raw,
                &HirePlacement::Hiree(PROJECT.into()),
                Ok(&launch(dir, &raw)),
                AT,
                Some(HEAD),
                None,
                None,
            )
            .unwrap(),
        RegisterHireRequest::Present(_)
    ));
    store
        .record_hire_reply(&key, &HireReply::refused("hire_review_changed"), AT)
        .unwrap();
    assert_eq!(store.pending_hire_replacements().unwrap().len(), 1);
    ask
}

#[tokio::test(start_paused = true)]
async fn failing_replacement_prepare_does_not_drain_every_second() {
    let (dir, store) = fixture();
    let ask = queued_replacement(&dir, &store);
    let store = Arc::new(store);
    let manager = runtime(&dir, &store);
    let retirement_wake = Notify::new();
    let start = Instant::now();
    let drains = Cell::new(0);
    let mut runner = pin!(run_approval_loop(
        &store,
        &manager,
        &retirement_wake,
        || AT + start.elapsed().as_millis() as i64,
        || drains.set(drains.get() + 1),
    ));
    assert!(poll!(runner.as_mut()).is_pending());
    // The hire is open until its new card is filed or refused for good.
    assert_eq!(wire(&store, &ask)["resolution"], Value::Null);
    let first = drains.get();
    for _ in 0..600 {
        sleep(Duration::from_secs(1)).await;
        assert!(poll!(runner.as_mut()).is_pending());
    }
    let per_ten_minutes = drains.get() - first;
    assert_eq!(store.pending_hire_replacements().unwrap().len(), 1);
    assert!(
        (1..=11).contains(&per_ten_minutes),
        "expected only deadline or safety drains, got {per_ten_minutes} in 600 s"
    );
}

type PrepareResult = Result<Value, RelayFailure>;

struct ReplacementRelay {
    ask_id: String,
    results: Mutex<VecDeque<PrepareResult>>,
}

#[subc_client_rs::async_trait]
impl IdentityRelay for ReplacementRelay {
    async fn call(&self, op: &str, body: Value) -> PrepareResult {
        assert_eq!(op, "catalog.hire_prepare");
        assert_eq!(
            body,
            json!({"package":"@example/persona", "project_id":PROJECT, "review":"v2",
            "requested_by":{"agent_id":HEAD},
            "request_key":format!("hire-replacement:{}:resolve", self.ask_id)})
        );
        self.results
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected prepare")
    }
}

async fn file_replacements(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    retries: &mut HashMap<String, RetryDeadline>,
    now: impl Fn() -> i64,
) -> Option<i64> {
    let end = |decision: &HireDecision, code: &str| {
        let ended = store.finish_hire_decision(decision, code, None, false, AT);
        ended.map(|_| ())
    };
    file_catalog_hire_replacements(store, relay, retries, now, end).await
}

#[tokio::test]
async fn replacement_prepare_caps_the_backoff_and_still_files_a_card() {
    let (dir, store) = fixture();
    let ask = queued_replacement(&dir, &store);
    let delays = [
        1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000, 512_000, 600_000,
        600_000,
    ];
    let relay = ReplacementRelay {
        ask_id: ask.request_id.clone(),
        results: Mutex::new(
            delays
                .iter()
                .map(|_| Err(RelayFailure::NotSent("offline".into())))
                .chain(std::iter::once(Ok(
                    json!({"already":true, "agent_id":HIREE,
                "persona":{"name":"@example/persona", "version":"2.0.0"}}),
                )))
                .collect(),
        ),
    };
    let mut retries = HashMap::new();
    let mut at = AT;
    for (count, delay) in delays.into_iter().enumerate() {
        assert_eq!(
            file_replacements(&store, &relay, &mut retries, || at).await,
            Some(at + delay)
        );
        at += delay;
        assert_eq!(
            file_replacements(&store, &relay, &mut retries, || at - 1).await,
            Some(at)
        );
        assert_eq!(relay.results.lock().unwrap().len(), delays.len() - count);
    }
    assert_eq!(
        file_replacements(&store, &relay, &mut retries, || at).await,
        None
    );
    assert!(relay.results.lock().unwrap().is_empty());
    assert!(store.pending_hire_replacements().unwrap().is_empty());
    let replacement_id: String = store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT replacement_ask_id FROM catalog_hire_replacement WHERE original_ask_id=?1",
                [&ask.request_id],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_ne!(replacement_id, ask.request_id);
    assert_eq!(wire(&store, &ask)["resolution"], "hire_review_changed");
    let replacement = AskStore::get(&store, &replacement_id).unwrap().unwrap();
    assert_eq!(
        wire(&store, &replacement)["hireDecision"]["persona"]["version"],
        "2.0.0"
    );
    assert!(wire(&store, &replacement)["answer"].is_null());
    let row = wire(&store, &replacement);
    let name = row["hireDecision"]["name"].as_str().unwrap();
    assert_eq!(
        row["question"],
        format!("Hire {name} although what the persona installs has changed?")
    );
    assert_eq!(
        row["words"],
        json!({
            "question":{"code":"hire_again_approve","values":{"name":name}},
            "why_it_matters":{"code":"hire_changed"},
        })
    );
    let bytes = format!(
        "{}\n",
        serde_json::to_string_pretty(&json!({
            "question":row["question"], "whyItMatters":row["whyItMatters"],
            "options":row["options"], "words":row["words"],
        }))
        .unwrap()
    );
    if let Some(output) = std::env::var_os("HIRE_REPLACEMENT_WORDS_SAMPLE") {
        std::fs::write(output, bytes).unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/hire-app-v1/replacement-words.json");
        assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
    }
    assert_eq!(
        file_replacements(&store, &relay, &mut retries, || at + 600_000).await,
        None
    );
}

#[tokio::test]
async fn permanent_replacement_prepare_refusal_ends_the_hire_with_its_code() {
    let (dir, store) = fixture();
    let ask = queued_replacement(&dir, &store);
    let (decision, _) = store.pending_hire_replacements().unwrap().remove(0);
    assert!(!store
        .finish_hire_decision(&decision, "hire_review_changed", None, false, AT)
        .unwrap());
    assert!(notices(&store, "hire_outcome").is_empty());
    let relay = ReplacementRelay {
        ask_id: ask.request_id.clone(),
        results: Mutex::new(VecDeque::from([Err(RelayFailure::Refused(
            ErrorBody::new("publisher_not_trusted", "refused"),
        ))])),
    };
    let mut retries = HashMap::new();
    assert_eq!(
        file_replacements(&store, &relay, &mut retries, || AT).await,
        None
    );
    assert!(relay.results.lock().unwrap().is_empty());
    assert!(store.pending_hire_replacements().unwrap().is_empty());
    assert_eq!(wire(&store, &ask)["resolution"], "publisher_not_trusted");
    let told = notices(&store, "hire_outcome");
    assert_eq!(told.len(), 1);
    assert!(told[0].contains("publisher_not_trusted"), "{told:?}");
    let cards: i64 = store
        .with_board_write_for_test(|conn| {
            conn.query_row("SELECT count(*) FROM hire_decisions", [], |row| row.get(0))
        })
        .unwrap();
    assert_eq!(cards, 1);
    drop(store);
    let store = open(&dir);
    assert_eq!(
        file_replacements(&store, &relay, &mut HashMap::new(), || AT + 600_000).await,
        None
    );
}
