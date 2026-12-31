use super::*;

fn keys(f: &Fixture, call: OwnerCall) -> Vec<(String, bool)> {
    f.owners
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(op, row, _, _)| *op == call && row == "head0")
        .map(|(_, _, key, resend)| (key.clone(), *resend))
        .collect()
}

fn retry(f: &Fixture) -> ImportRow {
    retry_row(&f.store, RUN, "head0", None, None, None, f.clock.now_ms())
        .unwrap()
        .unwrap()
}

fn busy() -> OwnerOutcome {
    OwnerOutcome::Retry {
        code: "busy".into(),
        retry_after: None,
        progress: None,
    }
}

#[tokio::test]
async fn refused_tag_floor_stops_before_prepare_and_retries_the_check() {
    let f = Fixture::new(
        |req| {
            if req.call == OwnerCall::Check && req.row.attempt == 0 {
                assert!(req.row.agent_id.is_none());
                return stop("invalid_params", json!({"source":"unreadable"}));
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "opencode2", false)]);
    f.driver().run(RUN).await.unwrap();
    let run = f.run();
    let head = find_row(&run, "head0");
    assert_eq!(head.step, ImportStep::Check);
    assert!(head.failure.as_ref().unwrap().retryable);
    assert!(keys(&f, OwnerCall::Prepare).is_empty());
    assert!(f.relay.sends.lock().unwrap().is_empty());
    retry(&f);
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Done);
    assert_eq!(
        keys(&f, OwnerCall::Check),
        [
            (format!("import:{RUN}:head0:check:0"), false),
            (format!("import:{RUN}:head0:check:1"), false),
        ]
    );
}

#[tokio::test]
async fn gone_preparation_reuses_the_fonso_and_refreshes_both_owner_keys() {
    let first_agent = Arc::new(Mutex::new(None));
    let seen = first_agent.clone();
    let f = Fixture::new(
        move |req| {
            if req.call == OwnerCall::Install {
                let prepared = &req.row.calls["prepare"].reply.as_ref().unwrap()["prepared"];
                assert_eq!(
                    prepared["prepare_id"],
                    format!("prepared-head0-{}", req.row.attempt)
                );
                if req.row.attempt == 0 {
                    *seen.lock().unwrap() = req.row.agent_id.clone();
                    return stop("prepare_gone", Value::Null);
                }
                assert_eq!(req.row.agent_id, *seen.lock().unwrap());
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Done);
    assert_eq!(
        f.relay
            .sends
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, _)| op == "agent.create")
            .count(),
        1
    );
    for call in [OwnerCall::Prepare, OwnerCall::Install] {
        assert_eq!(
            keys(&f, call),
            [
                (format!("import:{RUN}:head0:{}:0", call.as_str()), false),
                (format!("import:{RUN}:head0:{}:1", call.as_str()), false),
            ]
        );
    }
    assert_eq!(keys(&f, OwnerCall::Check).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn restart_without_prepare_receipt_replaces_the_pending_install_key() {
    let sent = Arc::new(Notify::new());
    let notified = sent.clone();
    let f = Fixture::new(
        move |req| {
            if req.call == OwnerCall::Install {
                assert_eq!(
                    req.row.calls["prepare"].reply.as_ref().unwrap()["prepared"]["prepare_id"],
                    format!("prepared-head0-{}", req.row.attempt)
                );
                if req.row.attempt == 0 {
                    notified.notify_one();
                    return Some(busy());
                }
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "opencode2", false)]);
    {
        let driver = f.driver();
        tokio::select! {
            result = driver.run(RUN) => panic!("driver ended before install checkpoint: {result:?}"),
            () = sent.notified() => (),
        }
    }
    let run = f.run();
    let head = find_row(&run, "head0");
    assert_eq!(head.step, ImportStep::Install);
    let mut before_prepare = head.clone();
    before_prepare.calls.remove("prepare").unwrap();
    assert!(before_prepare.calls.contains_key("install"));
    assert_eq!(
        f.store
            .advance_import_row(head, &before_prepare, f.clock.now_ms())
            .unwrap(),
        ImportAdvance::Applied
    );

    let f = f.reopen();
    f.driver().run(RUN).await.unwrap();
    let completed = f.run();
    assert_eq!(completed.state, ImportRunState::Done);
    assert_eq!(find_row(&completed, "head0").agent_id, head.agent_id);
    assert_eq!(keys(&f, OwnerCall::Check).len(), 1);
    for call in [OwnerCall::Prepare, OwnerCall::Install] {
        assert_eq!(
            keys(&f, call),
            [
                (format!("import:{RUN}:head0:{}:0", call.as_str()), false),
                (format!("import:{RUN}:head0:{}:1", call.as_str()), false),
            ]
        );
    }
}

fn expired_receipt(expires_at_ms: i64) -> Value {
    json!({"prepared": {"prepare_id":"expired-receipt", "expires_at_ms": expires_at_ms}})
}

#[tokio::test(start_paused = true)]
async fn expired_prepare_receipt_is_discarded_before_the_first_create() {
    let sent = Arc::new(Notify::new());
    let notified = sent.clone();
    let f = Fixture::new(
        move |req| {
            if req.call == OwnerCall::Prepare {
                assert!(req.row.agent_id.is_none());
                if req.row.attempt == 0 {
                    if !req.is_resend {
                        notified.notify_one();
                        return Some(busy());
                    }
                    return Some(OwnerOutcome::Done {
                        reply: expired_receipt(2_000),
                        binding: None,
                    });
                }
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    {
        let driver = f.driver();
        tokio::select! {
            result = driver.run(RUN) => panic!("driver ended before prepare reply loss: {result:?}"),
            () = sent.notified() => (),
        }
    }
    tokio::time::advance(Duration::from_secs(2)).await;
    let f = f.reopen();
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Done);
    assert_eq!(*f.owners.discards.lock().unwrap(), ["expired-receipt"]);
    assert_eq!(
        keys(&f, OwnerCall::Prepare),
        [
            (format!("import:{RUN}:head0:prepare:0"), false),
            (format!("import:{RUN}:head0:prepare:0"), true),
            (format!("import:{RUN}:head0:prepare:1"), false),
        ]
    );
    assert_eq!(
        keys(&f, OwnerCall::Install),
        [(format!("import:{RUN}:head0:install:1"), false)]
    );
    let sends = f.relay.sends.lock().unwrap();
    let creates = sends
        .iter()
        .filter(|(op, _)| op == "agent.create")
        .collect::<Vec<_>>();
    assert_eq!(creates.len(), 1);
    assert_eq!(
        creates[0].1["request_key"],
        format!("hire:import:{RUN}:head0:agent.create:1")
    );
}

#[tokio::test(start_paused = true)]
async fn expired_receipt_before_first_install_preserves_the_created_fonso() {
    struct AdvanceOnCreate {
        clock: Arc<FixedSources>,
        relay: Arc<RelayFake>,
    }
    impl Sources for AdvanceOnCreate {
        fn now_ms(&self) -> i64 {
            let created = self
                .relay
                .sends
                .lock()
                .unwrap()
                .iter()
                .any(|(op, _)| op == "agent.create");
            self.clock.now_ms() + if created { 10_000 } else { 0 }
        }

        fn fill_random(&self, bytes: &mut [u8]) {
            self.clock.fill_random(bytes);
        }
    }

    let f = Fixture::new(
        |req| {
            if req.call == OwnerCall::Prepare && req.row.attempt == 0 {
                return Some(OwnerOutcome::Done {
                    reply: expired_receipt(2_000),
                    binding: None,
                });
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    Driver::new(
        f.store.clone(),
        f.relay.clone(),
        f.owners.clone(),
        Arc::new(AdvanceOnCreate {
            clock: f.clock.clone(),
            relay: f.relay.clone(),
        }),
    )
    .run(RUN)
    .await
    .unwrap();
    let run = f.run();
    assert_eq!(
        run.state,
        ImportRunState::Done,
        "{:?}",
        find_row(&run, "head0").failure
    );
    assert_eq!(
        f.relay
            .sends
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, _)| op == "agent.create")
            .count(),
        1
    );
    assert!(find_row(&run, "head0").agent_id.is_some());
    assert_eq!(*f.owners.discards.lock().unwrap(), ["expired-receipt"]);
    assert_eq!(
        keys(&f, OwnerCall::Prepare),
        [
            (format!("import:{RUN}:head0:prepare:0"), false),
            (format!("import:{RUN}:head0:prepare:1"), false),
        ]
    );
    assert_eq!(
        keys(&f, OwnerCall::Install),
        [(format!("import:{RUN}:head0:install:1"), false)]
    );
}

#[tokio::test(start_paused = true)]
async fn prepare_mismatch_stops_and_discard_retries_without_blocking_the_stop() {
    let f = Fixture::new(
        |req| {
            (req.call == OwnerCall::Install).then(|| stop("prepare_mismatch", Value::Null).unwrap())
        },
        None,
    );
    f.owners.discard_busy.store(true, Ordering::SeqCst);
    f.start(vec![f.project(0, "opencode2", false)]);
    f.driver().run(RUN).await.unwrap();
    let run = f.run();
    let head = find_row(&run, "head0");
    assert_eq!(run.state, ImportRunState::Stopped);
    assert!(head.agent_id.is_some());
    let failure = head.failure.as_ref().unwrap();
    assert_eq!(failure.code, "prepare_mismatch");
    assert!(!failure.retryable);
    assert!(
        f.owners.discard_busy.load(Ordering::SeqCst),
        "stop returned before the cleanup ran"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            f.owners.discard_entered.notified().await;
            if f.owners.discards.lock().unwrap().len() == 2 {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *f.owners.discards.lock().unwrap(),
        ["prepared-head0-0", "prepared-head0-0"]
    );
    assert_eq!(keys(&f, OwnerCall::Prepare).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn restart_mid_prepare_recovers_the_lost_reply_with_the_persisted_key() {
    let sent = Arc::new(Notify::new());
    let notified = sent.clone();
    let f = Fixture::new(
        move |req| {
            if req.call == OwnerCall::Prepare && !req.is_resend {
                notified.notify_one();
                return Some(busy());
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    {
        let driver = f.driver();
        tokio::select! {
            result = driver.run(RUN) => panic!("driver ended before prepare reply loss: {result:?}"),
            () = sent.notified() => (),
        }
    }
    let run = f.run();
    let head = find_row(&run, "head0");
    assert_eq!(head.step, ImportStep::Prepare);
    assert!(head.agent_id.is_none());
    let mark = &head.calls["prepare"];
    assert!(mark.reply.is_none());
    let key = mark.request_key.clone().unwrap();
    tokio::time::advance(Duration::from_secs(1_000)).await;
    let f = f.reopen();
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Done);
    assert_eq!(
        keys(&f, OwnerCall::Prepare),
        [(key.clone(), false), (key, true)]
    );
    assert!(f.owners.discards.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn restart_after_preparation_expiry_replays_the_started_install_without_discard() {
    let sent = Arc::new(Notify::new());
    let notified = sent.clone();
    let original_success = Mutex::new(None::<(String, Value)>);
    let f = Fixture::new(
        move |req| {
            if req.call == OwnerCall::Install {
                let mut saved = original_success.lock().unwrap();
                if let Some((key, reply)) = saved.as_ref() {
                    assert_eq!(req.request_key, key.as_str());
                    return Some(OwnerOutcome::Done {
                        reply: reply.clone(),
                        binding: None,
                    });
                }
                *saved = Some((
                    req.request_key.to_owned(),
                    json!({"session_id_new":"ses_original"}),
                ));
                notified.notify_one();
                return Some(OwnerOutcome::Retry {
                    code: "transport".into(),
                    retry_after: None,
                    progress: None,
                });
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    {
        let driver = f.driver();
        tokio::select! {
            result = driver.run(RUN) => panic!("driver ended before install reply loss: {result:?}"),
            () = sent.notified() => (),
        }
    }
    let run = f.run();
    let head = find_row(&run, "head0");
    assert_eq!(head.step, ImportStep::Install);
    let preparation = &head.calls["prepare"].reply.as_ref().unwrap()["prepared"];
    let expiry = preparation["expires_at_ms"].as_i64().unwrap();
    let key = head.calls["install"].request_key.clone().unwrap();
    tokio::time::advance(Duration::from_secs(4_000)).await;
    assert!(f.clock.now_ms() > expiry);
    let f = f.reopen();
    f.driver().run(RUN).await.unwrap();
    let run = f.run();
    assert_eq!(run.state, ImportRunState::Done);
    assert_eq!(
        find_row(&run, "head0")
            .binding
            .as_ref()
            .unwrap()
            .native_session
            .as_deref(),
        Some("ses_original")
    );
    assert_eq!(
        keys(&f, OwnerCall::Install),
        [(key.clone(), false), (key, true)]
    );
    assert_eq!(keys(&f, OwnerCall::Prepare).len(), 1);
    assert!(f.owners.discards.lock().unwrap().is_empty());
}

#[tokio::test]
async fn already_installed_refusal_stops_without_inventing_a_destination() {
    let f = Fixture::new(
        |req| {
            if req.call == OwnerCall::Install {
                assert!(req.row.binding.as_ref().unwrap().native_session.is_none());
                return stop(
                    "already_installed",
                    json!({"session_id_new":"unverified-destination"}),
                );
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    f.driver().run(RUN).await.unwrap();
    let run = f.run();
    assert_eq!(run.state, ImportRunState::Stopped);
    let row = find_row(&run, "head0");
    let failure = row.failure.as_ref().unwrap();
    assert_eq!(failure.code, "already_installed");
    assert_eq!(failure.detail["session_id_new"], "unverified-destination");
    assert!(failure.retryable);
    assert!(row.binding.as_ref().unwrap().native_session.is_none());
    assert_eq!(keys(&f, OwnerCall::Prepare).len(), 1);
    assert_eq!(keys(&f, OwnerCall::Install).len(), 1);
}

#[tokio::test]
async fn already_installed_refusal_can_be_retried_on_the_same_fonso() {
    let installs = AtomicUsize::new(0);
    let f = Fixture::new(
        move |req| {
            if req.call == OwnerCall::Install {
                return match installs.fetch_add(1, Ordering::SeqCst) {
                    0 => stop(
                        "already_installed",
                        json!({"session_id_new":"unverified-destination"}),
                    ),
                    // Stopping discarded the unused preparation, so retrying
                    // Install on its old snapshot is answered prepare_gone.
                    1 => stop("prepare_gone", Value::Null),
                    _ => None,
                };
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    f.driver().run(RUN).await.unwrap();
    let stopped = f.run();
    assert_eq!(stopped.state, ImportRunState::Stopped);
    let row = find_row(&stopped, "head0");
    let failure = row.failure.as_ref().unwrap();
    assert_eq!(failure.code, "already_installed");
    assert!(failure.retryable);
    assert!(row.binding.as_ref().unwrap().native_session.is_none());
    let fonso = row.agent_id.clone().unwrap();

    retry(&f);
    f.driver().run(RUN).await.unwrap();
    let run = f.run();
    assert_eq!(run.state, ImportRunState::Done);
    let head = find_row(&run, "head0");
    assert_eq!(head.agent_id.as_deref(), Some(fonso.as_str()));
    assert_eq!(
        head.binding.as_ref().unwrap().native_session.as_deref(),
        Some("ses_head0")
    );
    assert_eq!(
        f.relay
            .sends
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, _)| op == "agent.create")
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn unavailable_claim_retries_the_original_install_without_discard_or_refresh() {
    let installs = AtomicUsize::new(0);
    let f = Fixture::new(
        move |req| {
            if req.call == OwnerCall::Install {
                return match installs.fetch_add(1, Ordering::SeqCst) {
                    0 => stop("unavailable", json!({"code":"staging_damaged"})),
                    1 => stop("prepare_gone", Value::Null),
                    _ => None,
                };
            }
            None
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    f.driver().run(RUN).await.unwrap();
    let run = f.run();
    assert_eq!(run.state, ImportRunState::Stopped);
    let head = find_row(&run, "head0");
    assert_eq!(head.failure.as_ref().unwrap().code, "unavailable");
    assert!(head.calls["install"].install_claimed);
    let f = f.reopen();
    retry(&f);
    f.driver().run(RUN).await.unwrap();
    let run = f.run();
    assert_eq!(run.state, ImportRunState::Stopped);
    assert_eq!(
        find_row(&run, "head0").failure.as_ref().unwrap().code,
        "prepare_gone"
    );
    retry(&f);
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Done);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(f.owners.discards.lock().unwrap().is_empty());
    assert_eq!(keys(&f, OwnerCall::Prepare).len(), 1);
    let key = format!("import:{RUN}:head0:install:0");
    assert_eq!(
        keys(&f, OwnerCall::Install),
        [(key.clone(), false), (key.clone(), true), (key, true)]
    );
}

#[tokio::test(start_paused = true)]
async fn retry_recovers_an_unanswered_preparation_and_discards_it_before_using_a_new_key() {
    let ready = Arc::new(AtomicBool::new(false));
    let answer = ready.clone();
    let f = Fixture::new(
        move |req| (req.call == OwnerCall::Prepare && !answer.load(Ordering::SeqCst)).then(busy),
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Stopped);
    assert!(f.relay.sends.lock().unwrap().is_empty());
    ready.store(true, Ordering::SeqCst);
    assert_eq!(retry(&f).step, ImportStep::Check);
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Done);
    assert_eq!(*f.owners.discards.lock().unwrap(), ["prepared-head0-0"]);
    let prepares = keys(&f, OwnerCall::Prepare);
    assert_eq!(
        &prepares[prepares.len() - 2..],
        [
            (format!("import:{RUN}:head0:prepare:0"), true),
            (format!("import:{RUN}:head0:prepare:1"), false),
        ]
    );
    assert_eq!(keys(&f, OwnerCall::Check).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn discard_owned_preparation_preserves_the_original_install_even_past_expiry() {
    let ready = Arc::new(AtomicBool::new(false));
    let answer = ready.clone();
    let f = Fixture::new(
        move |req| (req.call == OwnerCall::Install && !answer.load(Ordering::SeqCst)).then(busy),
        None,
    );
    f.owners.discard_owned.store(true, Ordering::SeqCst);
    f.start(vec![f.project(0, "pi", false)]);
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Stopped);
    f.owners.discard_entered.notified().await;
    tokio::time::advance(Duration::from_secs(4_000)).await;
    ready.store(true, Ordering::SeqCst);
    assert_eq!(retry(&f).step, ImportStep::Install);
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Done);
    assert_eq!(*f.owners.discards.lock().unwrap(), ["prepared-head0-0"]);
    assert_eq!(keys(&f, OwnerCall::Prepare).len(), 1);
    let installs = keys(&f, OwnerCall::Install);
    assert_eq!(installs.last().unwrap(), &(installs[0].0.clone(), true));
}

#[tokio::test]
async fn a_hire_whose_head_another_import_took_over_cant_be_retried_but_imported_again() {
    let f = Fixture::new(
        |req| {
            (req.call == OwnerCall::Check)
                .then(|| stop("unsupported", Value::Null))
                .flatten()
        },
        None,
    );
    let project = f.project(0, "opencode2", true);
    f.start(vec![project.clone()]);
    f.driver().run(RUN).await.unwrap();
    let run = f.run();
    assert_eq!(run.state, ImportRunState::Stopped);
    assert_eq!(find_row(&run, "hire0").waiting_on.as_deref(), Some("head0"));

    let now = f.clock.now_ms();
    let start = |id: &str, project: FrozenProject| {
        f.store
            .start_import_run(&NewImportRun {
                import_id: id.into(),
                request_key: format!("start:{id}"),
                body_digest: "digest".into(),
                projects: vec![project],
                started_at_ms: now,
            })
            .unwrap()
    };
    let mut head_again = project.clone();
    head_again.hires.clear();
    start("head-again", head_again).unwrap();
    // End the second import, however it goes. While one runs, every retry is refused
    // for that reason alone, which would hide the refusal under test.
    let again = f.store.import_run("head-again").unwrap().unwrap();
    let knowledge = find_row(&again, "project0");
    let mut failed = knowledge.clone();
    failed.state = ImportRowState::Failed;
    failed.failure = Some(policy::failure(
        knowledge,
        None,
        "not_found".into(),
        Value::Null,
        policy::Disposition::Final,
        false,
    ));
    f.store.advance_import_row(knowledge, &failed, now).unwrap();
    let again = f.store.import_run("head-again").unwrap().unwrap();
    assert!(f.store.finish_import_run(&again, false, now).unwrap());

    let refused = retry_row(&f.store, RUN, "hire0", None, None, None, now).unwrap();
    assert_eq!(refused.unwrap_err().code, "row_not_retryable");
    let mut hire_again = project;
    hire_again.project_id = "project-1".into();
    hire_again.head = hire_again.hires.pop();
    start("hire-again", hire_again).unwrap();
}
