use super::*;
use prefrontal_core_module::inbox::scheduler::PassReport;
use prefrontal_core_store::inbox::{
    read_cache::with_inbox_pass_reads,
    read_metrics::{measure_inbox_reads, InboxReadMetrics},
};
use std::time::Instant;

struct UnknownReader;

#[async_trait::async_trait]
impl HeadActivityReader for UnknownReader {
    async fn read(&self, _: &InboxResidence) -> Result<HeadActivityReading, String> {
        Ok(HeadActivityReading::Unknown)
    }
}

fn measure_restoring_pass(
    scheduler: &InboxScheduler,
    recovery: &ActivityRecovery,
    tracker: &SessionActivityTracker,
    now_ms: i64,
) -> (PassReport, InboxReadMetrics) {
    // Keep the opt-in read accounting scope on one thread.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    measure_inbox_reads(|| {
        runtime
            .block_on(scheduler.run_pass_restoring_activity(
                recovery,
                tracker,
                &UnknownReader,
                now_ms,
            ))
            .unwrap()
    })
}

fn adopt_head(f: &Fixture, id: &str) {
    super::super::runner_head_fixture::adopt(
        &f.store,
        id,
        &format!("session-{id}"),
        f.dir.path().to_str().unwrap(),
    );
    f.store
        .record_runner_head_observation(
            &f.store.runner_head_binding(id).unwrap().unwrap(),
            &prefrontal_core_store::runner_head::RunnerHeadObservation {
                busy: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
    f.activity(id, true, json!({}));
}

#[test]
fn warm_deadline_walks_do_not_decode_or_copy_held_payloads() {
    let f = Fixture::new();
    let native = InboxTarget::Head("native-head".into());
    f.store
        .register_inbox_test_head("native-head", "opencode", "native-session")
        .unwrap();
    for (index, target) in [head(), native].iter().enumerate() {
        for item in 0..5 {
            let key = format!("held-{index}-{item}");
            f.held.0.lock().unwrap().insert(key.clone());
            let mut notice = Notice::new(
                &key,
                Content::text("notice body ".repeat(80)),
                Attention::Wake,
            );
            notice.expires_at_ms = Some(80_000);
            f.insert_to(
                target,
                notice,
                json!({"details": ["source metadata ".repeat(64)]}),
                false,
                &[],
            );
        }
    }
    let scheduler = f.scheduler();
    with_inbox_pass_reads(&f.store, || {
        let (report, reads) = measure_inbox_reads(|| scheduler.run_pass(20_000).unwrap());
        assert_eq!((report.claimed, report.failures), (0, 0));
        for id in [HEAD, "native-head"] {
            assert_eq!(reads[&(format!("head:{id}"), "pending_items")].calls, 1);
        }
        let (deadlines, reads) = measure_inbox_reads(|| {
            scheduler.next_actions_with_activity(
                &ActivityRecovery::default(),
                &SessionActivityTracker::default(),
                20_000,
            )
        });
        assert_eq!(deadlines.map(Result::unwrap), [Some(80_000), None]);
        assert!(
            reads.keys().all(|(_, op)| !op.starts_with("pending_items")),
            "deadline walk materialized pending payloads: {reads:?}"
        );
    });
}

struct CommitDuringSelection {
    store: Arc<AlfonsoCoreStore>,
    arrival: Mutex<Option<(Notice, Value)>>,
}

impl FamilyReadiness for CommitDuringSelection {
    fn readiness(&self, item: &InboxItem, _: i64) -> Readiness {
        if item.notice.idempotency_key == "held-trigger" {
            if let Some((notice, source)) = self.arrival.lock().unwrap().take() {
                self.store
                    .inbox_insert(
                        &InboxContext::core("test", Attention::Wake).with_source(source, false),
                        &item.target,
                        &notice,
                        &[],
                        20_000,
                    )
                    .unwrap()
                    .unwrap();
            }
            return Readiness::NotReady;
        }
        item.source["held_until"]
            .as_i64()
            .map_or(Readiness::Ready, Readiness::NotReadyUntil)
    }
}

#[test]
fn deadline_walk_refreshes_pending_rows_after_an_in_pass_commit() {
    for (source_key, expected_due) in [
        ("expiry", 40_000),
        ("quiet", 60_000),
        ("cool", 70_000),
        ("source", 50_000),
    ] {
        let f = Fixture::new();
        f.quiet_policy("cool", None, Some(60_000));
        f.policy_item("previous-delivery", "cool");
        f.pass(10_000);
        f.land_last(10_000);
        f.store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Global,
                scope_key: String::new(),
                source_kind: WakeSourceKind::ExternalEvent,
                source_key: "quiet".into(),
                urgency_action: None,
                min_interval_ms: None,
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: Some("00:00".into()),
                quiet_end_local: Some("00:01".into()),
                quiet_zone: Some("UTC".into()),
                break_through: None,
                created_by: "test".into(),
                now: 1,
            })
            .unwrap();
        f.post("held-trigger", Attention::Wake);
        let mut arrival = Notice::new(
            "arrived-during-selection",
            Content::text("new body"),
            Attention::Wake,
        );
        let mut source =
            json!({"wake_policy": {"source_kind": "external_event", "source_key": source_key}});
        match source_key {
            "expiry" => arrival.expires_at_ms = Some(40_000),
            "source" => source["held_until"] = json!(50_000),
            _ => {}
        }
        let scheduler = InboxScheduler::new(
            f.store.clone(),
            f.observer.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(CommitDuringSelection {
                store: f.store.clone(),
                arrival: Mutex::new(Some((arrival, source))),
            }),
        )
        .with_adapter(TargetKind::Head, RUNNER_HEAD_ADAPTER, f.adapter.clone());
        let tracker = SessionActivityTracker::default();
        let recovery = ActivityRecovery::default();
        let (report, reads) = measure_restoring_pass(&scheduler, &recovery, &tracker, 20_000);
        assert_eq!((report.claimed, report.failures), (0, 0));
        assert_eq!(reads[&(format!("head:{HEAD}"), "pending_items")].calls, 2);
        let [policy, activity] = scheduler.next_actions_with_activity(&recovery, &tracker, 20_000);
        assert_eq!(activity.unwrap(), None);
        assert_eq!(policy.unwrap(), Some(expected_due), "{source_key}");
        assert_eq!(
            report.next_due.unwrap().unwrap(),
            Some(expected_due),
            "{source_key}: fresh pending row must contribute its deadline"
        );
    }
}

#[test]
fn scheduler_pass_decodes_residence_and_reads_agent_once_per_target() {
    let f = Fixture::new();
    let targets = [HEAD, "head-b", "head-c"];
    for id in &targets[1..] {
        adopt_head(&f, id);
    }
    for id in targets {
        for index in 0..8 {
            let key = format!("{id}-{index}");
            f.insert_to(
                &InboxTarget::Head(id.into()),
                Notice::new(&key, Content::text(&key), Attention::Wake),
                json!({"wake_policy": {"source_kind": "external_event", "source_key": "counter"}}),
                false,
                &[],
            );
        }
    }
    let scheduler = f.scheduler();
    let tracker = SessionActivityTracker::default();
    let recovery = ActivityRecovery::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // The current-thread runtime keeps the opt-in accounting scope on one thread.
    let (report, metrics) = measure_inbox_reads(|| {
        runtime.block_on(scheduler.run_pass_restoring_activity(
            &recovery,
            &tracker,
            &UnknownReader,
            10,
        ))
    });
    let report = report.unwrap();
    assert_eq!((report.claimed, report.sent, report.failures), (3, 3, 0));
    for id in targets {
        for operation in ["residence_decode", "agent_row"] {
            let metric = metrics.get(&(format!("head:{id}"), operation)).unwrap();
            assert_eq!(metric.calls, 1, "{id} {operation}: {metrics:?}");
        }
    }
}

fn measured_pass<T>(f: &Fixture, read: impl FnOnce() -> T) -> (T, usize) {
    let (result, metrics) = measure_inbox_reads(|| {
        prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads(&f.store, read)
    });
    (result, metrics.values().map(|metric| metric.calls).sum())
}

#[test]
fn readiness_agent_reuses_unchanged_input_and_sees_external_change_next_pass() {
    let f = Fixture::new();
    let read = || f.store.inbox_readiness_agent(HEAD).unwrap().unwrap();
    let (agent, calls) = measured_pass(&f, read);
    assert_eq!(agent.project_id.as_deref(), Some("project-fixture"));
    assert_eq!(calls, 1);
    assert_eq!(measured_pass(&f, read), (agent, 0));
    // This connection bypasses the process-local change feed.
    f.conn
        .execute(
            "UPDATE agent SET project_id='project-other' WHERE agent_id=?1",
            [HEAD],
        )
        .unwrap();
    let (agent, calls) = measured_pass(&f, read);
    assert_eq!(agent.project_id.as_deref(), Some("project-other"));
    assert_eq!(calls, 1);
}

#[test]
fn wake_policy_reuses_empty_rows_and_sees_policy_change_next_pass() {
    let f = Fixture::new();
    let read = || {
        f.store
            .wake_policy_rows_for_source(WakeSourceKind::ExternalEvent, "cache-policy")
            .unwrap()
    };
    assert_eq!(measured_pass(&f, read).1, 1);
    let (rows, calls) = measured_pass(&f, read);
    assert!(rows.is_empty());
    assert_eq!(calls, 0);
    f.quiet_policy("cache-policy", None, None);
    let (rows, calls) = measured_pass(&f, read);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].quiet_zone.as_deref(), Some("UTC"));
    assert_eq!(calls, 1);
}

#[test]
fn unrelated_inbox_commits_keep_all_readiness_inputs_warm() {
    let f = Fixture::new();
    let read = || {
        assert!(f.store.inbox_readiness_agent(HEAD).unwrap().is_some());
        assert!(f
            .store
            .wake_policy_rows_for_source(WakeSourceKind::ExternalEvent, "counter")
            .unwrap()
            .is_empty());
    };
    assert_eq!(measured_pass(&f, read).1, 2);
    f.policy_item("unrelated-inbox-commit", "counter");
    assert_eq!(
        measured_pass(&f, read).1,
        0,
        "inbox writes must not invalidate registry or policy inputs"
    );
}

#[test]
fn readiness_inputs_invalidate_after_in_pass_commits() {
    let f = Fixture::new();
    prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads(&f.store, || {
        let project = || {
            f.store
                .inbox_readiness_agent(HEAD)
                .unwrap()
                .unwrap()
                .project_id
        };
        assert_eq!(project().as_deref(), Some("project-fixture"));
        f.store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE agent SET project_id='project-other' WHERE agent_id=?1",
                    [HEAD],
                )
            })
            .unwrap();
        assert_eq!(project().as_deref(), Some("project-other"));
        assert!(f
            .store
            .wake_policy_rows_for_source(WakeSourceKind::ExternalEvent, "counter")
            .unwrap()
            .is_empty());
        f.quiet_policy("counter", None, None);
        assert_eq!(
            f.store
                .wake_policy_rows_for_source(WakeSourceKind::ExternalEvent, "counter")
                .unwrap()
                .len(),
            1
        );
    });
}

#[test]
fn retained_readiness_inputs_are_revalidated_after_waiting_for_another_pass() {
    use prefrontal_core_store::inbox::read_cache::{
        refresh_inbox_readiness_inputs, with_inbox_pass_reads_async,
    };
    let f = Fixture::new();
    let read = || f.store.inbox_readiness_agent(HEAD).unwrap().unwrap();
    assert_eq!(
        measured_pass(&f, read).0.project_id.as_deref(),
        Some("project-fixture")
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(with_inbox_pass_reads_async(&f.store, async {
        // The cache was installed before a preceding pass released its lock.
        // The commit through f.conn is deliberately invisible to the change feed.
        f.conn
            .execute(
                "UPDATE agent SET project_id='project-other' WHERE agent_id=?1",
                [HEAD],
            )
            .unwrap();
        tokio::task::yield_now().await;
        refresh_inbox_readiness_inputs(&f.store).unwrap();
        assert_eq!(read().project_id.as_deref(), Some("project-other"));
    }));
}

#[test]
fn pass_reads_follow_committed_agent_and_inbox_changes() {
    use prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads;
    let f = Fixture::new();
    f.policy_item("first", "counter");
    with_inbox_pass_reads(&f.store, || {
        let persona = || f.store.get_agent_row(HEAD).unwrap().unwrap().persona_ref;
        assert!(persona().is_none());
        assert_eq!(
            f.store
                .inbox_target_residence(&head())
                .unwrap()
                .unwrap()
                .epoch,
            1
        );
        assert_eq!(f.store.inbox_pending_items(&head()).unwrap().len(), 1);
        assert_eq!(
            f.store
                .inbox_last_landed_ms(&head(), "core", "test")
                .unwrap(),
            None
        );
        f.store
            .set_agent_persona_ref(HEAD, Some("persona://test"), 2)
            .unwrap();
        f.policy_item("second", "counter");
        assert_eq!(persona().as_deref(), Some("persona://test"));
        assert_eq!(
            f.store
                .inbox_target_residence(&head())
                .unwrap()
                .unwrap()
                .epoch,
            1
        );
        assert_eq!(f.store.inbox_pending_items(&head()).unwrap().len(), 2);
        assert_eq!(
            f.store
                .inbox_last_landed_ms(&head(), "core", "test")
                .unwrap(),
            None
        );
    });
}

#[test]
fn cached_residence_cannot_bypass_the_claim_epoch_check() {
    use prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads;
    let f = Fixture::new();
    let id = f.policy_item("first", "counter");
    with_inbox_pass_reads(&f.store, || {
        assert_eq!(
            f.store
                .inbox_target_residence(&head())
                .unwrap()
                .unwrap()
                .epoch,
            1
        );
        f.conn
            .execute(
                "UPDATE agent SET residence_epoch=2 WHERE agent_id=?1",
                [HEAD],
            )
            .unwrap();
        assert_eq!(store_claim(&f, &[id], &[]), ClaimReply::EpochMismatch);
    });
}

#[test]
fn authoritative_claim_decodes_a_changed_runner_binding_even_at_the_same_epoch() {
    use prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads;
    let f = Fixture::new();
    let id = f.policy_item("first", "counter");
    with_inbox_pass_reads(&f.store, || {
        assert_eq!(
            f.store
                .inbox_target_residence(&head())
                .unwrap()
                .unwrap()
                .address["session"],
            "session-a"
        );
        f.conn.execute("UPDATE agent SET residence_address_json=json_set(residence_address_json,'$.session','session-new')
            WHERE agent_id=?1", [HEAD]).unwrap();
        f.conn
            .execute(
                "UPDATE runner_head_binding SET native_session='session-new' WHERE agent_id=?1",
                [HEAD],
            )
            .unwrap();
        let ClaimReply::Claimed(claimed) = store_claim(&f, &[id], &[]) else {
            panic!("claim should use the new authoritative residence");
        };
        assert_eq!(claimed.attempt.address["session"], "session-new");
    });
}

#[test]
fn pending_signals_preserve_order_and_classification_without_notice_bodies() {
    let f = Fixture::new();
    f.policy_item("first", "counter");
    f.user_message("second", "person's own words");
    let full = f.store.inbox_pending_items(&head()).unwrap();
    let signals = f.store.inbox_pending_signals(&head()).unwrap();
    assert_eq!(full.len(), signals.len());
    for (item, signal) in full.iter().zip(signals) {
        assert_eq!(signal.item_id, item.item_id);
        assert_eq!(signal.insert_seq, item.insert_seq);
        assert_eq!(signal.family, item.family);
        assert_eq!(signal.principal, item.principal);
        assert_eq!(signal.source, item.source);
        assert_eq!(signal.attention, item.notice.attention);
    }
}

#[test]
#[ignore = "requires an explicitly supplied disposable store snapshot"]
fn scheduler_snapshot_read_cost() {
    let path = std::env::var("INBOX_PROBE_STORE").expect("INBOX_PROBE_STORE");
    let path = std::path::Path::new(&path).canonicalize().unwrap();
    let scratch = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/scratch")
        .canonicalize()
        .unwrap();
    assert!(path.starts_with(scratch), "probe requires a scratch clone");
    let store = Arc::new(
        AlfonsoCoreStore::open_cut_release(&dev_descriptor(
            "inbox-read-probe",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let scheduler = InboxScheduler::new(
        store.clone(),
        Arc::new(Observer::default()),
        Arc::new(EmptyTemplateCatalog),
        Arc::new(prefrontal_core_module::inbox::scheduler::NoFamilyRules),
    );
    let tracker = SessionActivityTracker::default();
    let reader = UnknownReader;
    let recovery = ActivityRecovery::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let now = std::env::var("INBOX_PROBE_NOW")
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let targets = store.inbox_scheduler_targets().unwrap();
    for pass in 0..1000 {
        let events: usize = targets
            .iter()
            .map(|target| store.inbox_backfill_room_facts(target).unwrap())
            .sum();
        println!("backfill_pass={pass} events={events}");
        if events == 0 {
            break;
        }
        assert!(pass < 999, "backfill did not drain");
    }
    for pass in 0..3 {
        let start = Instant::now();
        let (result, metrics) = measure_inbox_reads(|| {
            runtime.block_on(scheduler.run_pass_restoring_activity(
                &recovery,
                &tracker,
                &reader,
                now + pass * 1000,
            ))
        });
        let report = result.unwrap();
        println!(
            "pass={pass} total_us={} claimed={} sent={} failures={}",
            start.elapsed().as_micros(),
            report.claimed,
            report.sent,
            report.failures
        );
        let mut totals = std::collections::BTreeMap::<&str, (usize, u128)>::new();
        let mut targets = std::collections::BTreeMap::new();
        for ((target, operation), metric) in metrics {
            let next = targets.len();
            let index = *targets.entry(target).or_insert(next);
            println!(
                "pass={pass} target={index} op={operation} calls={} us={}",
                metric.calls,
                metric.elapsed.as_micros()
            );
            let total = totals.entry(operation).or_default();
            total.0 += metric.calls;
            total.1 += metric.elapsed.as_micros();
        }
        for (operation, (calls, us)) in totals {
            println!("pass={pass} op={operation} calls={calls} us={us}");
        }
    }
}

/// Hold every item and commit once from a separate connection to a table the inbox never reads.
struct UnrelatedCommitDuringSelection {
    conn: Mutex<Option<Connection>>,
}

impl FamilyReadiness for UnrelatedCommitDuringSelection {
    fn readiness(&self, _: &InboxItem, _: i64) -> Readiness {
        if let Some(conn) = self.conn.lock().unwrap().take() {
            conn.execute("INSERT INTO unrelated_write(x) VALUES (1)", [])
                .unwrap();
        }
        Readiness::NotReady
    }
}

#[test]
fn unrelated_commit_during_a_pass_preserves_pending_reads() {
    use prefrontal_core_store::background_pass::PassOwner;
    let targets = [HEAD, "head-b", "head-c"];
    for commit in [false, true] {
        let f = Fixture::new();
        f.conn
            .execute("CREATE TABLE unrelated_write(x INTEGER)", [])
            .unwrap();
        assert!(!PassOwner::Inbox.input_tables().contains(&"unrelated_write"));
        for id in &targets[1..] {
            adopt_head(&f, id);
        }
        for id in targets {
            for index in 0..8 {
                let key = format!("{id}-{index}");
                f.insert_to(
                    &InboxTarget::Head(id.into()),
                    Notice::new(&key, Content::text(&key), Attention::Wake),
                    json!({"wake_policy": {"source_kind": "external_event", "source_key": "counter"}}),
                    false,
                    &[],
                );
            }
        }
        let raw = commit.then(|| Connection::open(f.dir.join("store.sqlite")).unwrap());
        let adapter: Arc<dyn InboxAdapter> = f.adapter.clone();
        let scheduler = InboxScheduler::new(
            f.store.clone(),
            f.observer.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(UnrelatedCommitDuringSelection {
                conn: Mutex::new(raw),
            }),
        )
        .with_adapter(TargetKind::Head, RUNNER_HEAD_ADAPTER, adapter);
        let (report, metrics) = measure_restoring_pass(
            &scheduler,
            &ActivityRecovery::default(),
            &SessionActivityTracker::default(),
            10,
        );
        assert_eq!((report.claimed, report.failures), (0, 0));
        let rows: i64 = f
            .conn
            .query_row("SELECT count(*) FROM unrelated_write", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, i64::from(commit));
        assert_eq!(
            targets.map(|id| metrics[&(format!("head:{id}"), "pending_items")].calls),
            [1, 1, 1],
            "unrelated commit={commit}",
        );
    }
}

#[test]
fn claim_invalidates_pending_reads_only_for_its_target() {
    let f = Fixture::new();
    let targets = [HEAD, "head-b", "head-c"];
    for id in &targets[1..] {
        adopt_head(&f, id);
    }
    for id in targets {
        let key = format!("held-{id}");
        f.held.0.lock().unwrap().insert(key.clone());
        f.insert_to(
            &InboxTarget::Head(id.into()),
            Notice::new(&key, Content::text(&key), Attention::Wake),
            json!({}),
            false,
            &[],
        );
    }
    let claimed_target = InboxTarget::Head("head-b".into());
    f.insert_to(
        &claimed_target,
        Notice::new("ready", Content::text("ready"), Attention::Wake),
        json!({}),
        false,
        &[],
    );
    let (report, reads) = measure_restoring_pass(
        &f.scheduler(),
        &ActivityRecovery::default(),
        &SessionActivityTracker::default(),
        10,
    );
    assert_eq!((report.claimed, report.sent, report.failures), (1, 1, 0));
    assert_eq!(f.adapter.sent.lock().unwrap()[0].target, claimed_target);
    assert_eq!(
        targets.map(|id| reads[&(format!("head:{id}"), "pending_items")].calls),
        [1, 2, 1],
    );
}

#[test]
fn later_passes_reread_only_changed_pending_targets() {
    let f = Fixture::new();
    let targets = [HEAD, "head-b", "head-c"];
    let mut raw_item = String::new();
    for id in &targets[1..] {
        adopt_head(&f, id);
    }
    for id in targets {
        for index in 0..8 {
            let key = format!("{id}-{index}");
            let id_inserted = f.insert_to(
                &InboxTarget::Head(id.into()),
                Notice::new(&key, Content::text(&key), Attention::Wake),
                json!({"wake_policy": {"source_kind": "external_event", "source_key": "counter"}}),
                false,
                &[],
            );
            if id == "head-c" && index == 0 {
                raw_item = id_inserted;
            }
        }
    }
    let scheduler = InboxScheduler::new(
        f.store.clone(),
        f.observer.clone(),
        Arc::new(EmptyTemplateCatalog),
        Arc::new(UnrelatedCommitDuringSelection {
            conn: Mutex::new(None),
        }),
    )
    .with_adapter(TargetKind::Head, RUNNER_HEAD_ADAPTER, f.adapter.clone());
    let recovery = ActivityRecovery::default();
    let tracker = SessionActivityTracker::default();
    let pass = |now| {
        let (report, metrics) = measure_restoring_pass(&scheduler, &recovery, &tracker, now);
        assert_eq!((report.claimed, report.failures), (0, 0));
        assert!(report.next_due.is_some(), "pass was coalesced at {now}");
        targets.map(|id| {
            metrics
                .get(&(format!("head:{id}"), "pending_items"))
                .map_or(0, |metric| metric.calls)
        })
    };

    assert_eq!(pass(10_000), [1, 1, 1]);
    assert_eq!(pass(13_000), [0, 0, 0]);
    assert_eq!(pass(16_000), [0, 0, 0]);
    f.insert_to(
        &InboxTarget::Head("head-b".into()),
        Notice::new("head-b-new", Content::text("new"), Attention::Wake),
        json!({}),
        false,
        &[],
    );
    assert_eq!(pass(19_000), [0, 1, 0]);

    // This connection has no change-feed triggers, so the owner must use data_version.
    assert_eq!(
        f.conn
            .execute(
                "UPDATE inbox_item SET expires_at_ms=90000 WHERE item_id=?1",
                [raw_item],
            )
            .unwrap(),
        1,
    );
    assert_eq!(pass(22_000), [1, 1, 1]);
    assert_eq!(pass(25_000), [0, 0, 0]);
}
