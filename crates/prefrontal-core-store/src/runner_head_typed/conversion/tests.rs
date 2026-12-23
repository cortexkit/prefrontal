use super::*;
use crate::runner_head_typed::{
    Acknowledgement, Baseline, JournalEntry, Outcome, Policy, PreparedFirstSend, PreparedPlan,
    RefreshRequest, TextSnapshot,
};
use crate::{dev_descriptor, open_migrated_for_tests, runner_head::RunnerHeadBinding, ScratchDir};
use serde_json::{json, Value};

#[test]
fn legacy_head_storage_is_only_named_by_conversion_and_migrations() {
    fn check(root: &std::path::Path, dir: &std::path::Path, violations: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                check(root, &path, violations);
                continue;
            }
            if !matches!(
                path.extension().and_then(|e| e.to_str()),
                Some("rs" | "sql")
            ) {
                continue;
            }
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .replace('\\', "/");
            if relative.starts_with("prefrontal-core-store/src/runner_head_typed/conversion/")
                || matches!(relative.as_str(),
                    "prefrontal-core-store/src/runner_head_typed/conversion.rs"
                    | "prefrontal-core-store/migrations/000_baseline.sql"
                    | "prefrontal-core-store/migrations/387_runner_head_refresh.sql"
                    | "prefrontal-core-store/migrations/510_runner_head_refresh_history.sql"
                    | "prefrontal-core-store/migrations/517_runner_head_original_send_policy.sql")
            {
                continue;
            }
            if std::fs::read_to_string(&path)
                .unwrap()
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .any(|name| {
                    matches!(
                        name,
                        "refresh_json" | "runner_head_refresh_history" | "runner_head_refresh_text"
                    )
                })
            {
                violations.push(relative);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    let mut violations = Vec::new();
    check(root, root, &mut violations);
    assert!(
        violations.is_empty(),
        "legacy runner-head storage used outside conversion: {violations:?}"
    );
}

fn open(dir: &ScratchDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "head-conversion",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
}

fn binding(agent: &str) -> RunnerHeadBinding {
    RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: "cortexkit-broca-llm-runner".into(),
        harness: "broca".into(),
        native_session: format!("{agent}-session"),
        project_root: "/project".into(),
        model: json!({}),
        plan: json!({"initial":agent}),
        plan_identity: format!("{agent}-plan"),
        host_started_at_ms: None,
        adopted_at_ms: None,
    }
}

fn legacy_binding(
    store: &AlfonsoCoreStore,
    agent: &str,
    generation: i64,
    raw: &str,
) -> RunnerHeadBinding {
    let binding = binding(agent);
    store
        .seed_raw_runner_head_conversion_fixture(&binding, raw, generation)
        .unwrap();
    binding
}

fn fixture(
    store: &AlfonsoCoreStore,
    agent: &str,
    generation: i64,
    document: Value,
) -> RunnerHeadBinding {
    legacy_binding(store, agent, generation, &document.to_string())
}

fn raw(store: &AlfonsoCoreStore, agent: &str) -> String {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT refresh_json FROM runner_head_binding WHERE agent_id=?1",
                [agent],
                |r| r.get(0),
            )
        })
        .unwrap()
}

fn count(store: &AlfonsoCoreStore, table: &str) -> i64 {
    store
        .with_read(|conn| {
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        })
        .unwrap()
}

fn assert_dropped(store: &AlfonsoCoreStore) {
    assert_eq!(store.with_read(phase).unwrap(), Phase::Finalized);
    assert!(store
        .with_read(|conn| conn
            .prepare("SELECT refresh_json FROM runner_head_binding")
            .map(|_| ()))
        .is_err());
    for table in ["runner_head_refresh_history", "runner_head_refresh_text"] {
        assert!(store
            .with_read(|conn| conn.prepare(&format!("SELECT * FROM {table}")).map(|_| ()))
            .is_err());
    }
}

fn row(store: &AlfonsoCoreStore, agent: &str, generation: i64) -> JournalEntry {
    store
        .typed_runner_head_journal(agent, generation)
        .unwrap()
        .unwrap()
}

fn head(store: &AlfonsoCoreStore, agent: &str) -> HeadState {
    store.typed_runner_head(agent).unwrap().unwrap().state
}

fn convert(store: &AlfonsoCoreStore) -> ConversionPass {
    store
        .runner_head_converter()
        .run_pending()
        .unwrap()
        .unwrap()
}

#[test]
fn bad_agents_keep_every_legacy_byte_and_do_not_block_good_agents_or_new_admission() {
    let dir = ScratchDir::new("head-conversion-quarantine");
    let store = open(&dir);
    let cases = [
        ("broken", "  {bad"),
        ("array", "[]"),
        ("unknown", r#"{"unknown_key":true}"#),
        ("bad-first", r#"{"first_send":{"plan":{}}}"#),
        (
            "bad-value",
            r#"{"generation":7,"outcome":"unknown","policy":"immediately","plan":42}"#,
        ),
        ("bad-clock", r#"{"checked_at_ms":"yesterday"}"#),
        (
            "conflict",
            r#"{"generation":8,"outcome":"accepted","plan":{},"accepted_plans":{"7":{"n":1}},"applied_generation":7,"applied_plan":{"n":1.0}}"#,
        ),
        (
            "overlap",
            r#"{"generation":7,"outcome":"accepted","plan":{},"plan_identity":"live"}"#,
        ),
    ];
    let mut bindings = Vec::new();
    for (agent, bytes) in cases {
        bindings.push(legacy_binding(&store, agent, 8, bytes));
        assert_eq!(
            store.runner_head_conversion_state(agent).unwrap(),
            Some(ConversionState::InProgress)
        );
    }
    assert_eq!(store.runner_head_conversion_state("missing").unwrap(), None);
    store.with_conn(|c| c.execute_batch(
        "INSERT INTO runner_head_refresh_text VALUES (1,'[]');
         INSERT INTO runner_head_refresh_history(agent_id,generation,outcome,immediate,plan_identity,snapshot_id)
         VALUES ('overlap',7,'unknown',0,'archived',1), ('good',1,'accepted',0,'good-1',1);"
    )).unwrap();
    let good = fixture(&store, "good", 0, json!({}));
    let early = binding("early");
    store
        .record_typed_runner_head_plan_mode(&early, false, 2)
        .unwrap();
    assert_eq!(
        store.runner_head_conversion_state("early").unwrap(),
        Some(ConversionState::Converted)
    );
    assert_eq!(
        store
            .record_typed_runner_head_plan_mode(&good, false, 2)
            .unwrap_err(),
        RunnerHeadAdmissionError::InProgress
    );

    let mut driver = store.runner_head_converter();
    let pass = driver.run_pending().unwrap().unwrap();
    assert_eq!(pass.converted, ["good"]);
    assert_eq!(pass.blocked.len(), cases.len());
    assert!(!pass.finalized);
    for (agent, bytes) in cases {
        assert_eq!(raw(&store, agent), bytes);
        assert_eq!(
            store.runner_head_conversion_state(agent).unwrap(),
            Some(ConversionState::Blocked)
        );
        assert!(store.typed_runner_head(agent).unwrap().is_none());
    }
    assert_eq!(raw(&store, "good"), "{}");
    assert_eq!(count(&store, "runner_head_refresh_history"), 1);
    assert_eq!(
        count(&store, "runner_head_refresh_text"),
        1,
        "shared legacy text is still referenced"
    );
    assert_eq!(
        store
            .expand_runner_head_plan(row(&store, "good", 0).plan_key.as_deref().unwrap())
            .unwrap(),
        Some(good.plan)
    );
    assert_eq!(
        store
            .record_typed_runner_head_plan_mode(bindings.last().unwrap(), false, 3)
            .unwrap_err(),
        RunnerHeadAdmissionError::Blocked
    );
    assert_eq!(raw(&store, "overlap"), cases.last().unwrap().1);

    let late = binding("late");
    store
        .record_typed_runner_head_plan_mode(&late, false, 3)
        .unwrap();
    assert_eq!(
        store.runner_head_conversion_state("late").unwrap(),
        Some(ConversionState::Converted)
    );
    let mut moved = bindings.pop().unwrap();
    moved.native_session = "replacement".into();
    store
        .record_typed_runner_head_plan_mode(&moved, false, 4)
        .unwrap();
    assert_eq!(raw(&store, "overlap"), "{}");
    assert_eq!(count(&store, "runner_head_refresh_history"), 0);
    assert_eq!(count(&store, "runner_head_refresh_text"), 0);
    assert!(store.await_typed_runner_head_first_send(&moved, 5).unwrap());
    let first = PreparedFirstSend::new(
        &moved.plan_identity,
        &json!({"plan":moved.plan,"send_id":"new"}),
    )
    .unwrap();
    assert!(store
        .record_typed_runner_head_first_send(&moved, &first)
        .unwrap());
    assert_eq!(
        store.runner_head_conversion_state("overlap").unwrap(),
        Some(ConversionState::Converted)
    );
    assert_eq!(
        driver.run_pending().unwrap().unwrap(),
        ConversionPass::default()
    );
}

#[test]
fn first_send_parts_are_independent_of_adoption_and_the_binding_identity() {
    let dir = ScratchDir::new("head-conversion-first-send");
    let store = open(&dir);
    let waiting = fixture(
        &store,
        "awaiting",
        0,
        json!({"awaiting_first_send":"awaiting-plan"}),
    );
    let request = json!({"send_id":"s","plan":{"value":1.0},"auth":null,"parts":[]});
    let saved = fixture(
        &store,
        "saved",
        0,
        json!({"awaiting_first_send":"saved-plan","first_send":request}),
    );
    let adopted = fixture(&store, "adopted", 0, json!({"first_send":request}));
    let mismatched = fixture(
        &store,
        "mismatch",
        0,
        json!({"awaiting_first_send":"different"}),
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE runner_head_binding SET adopted_at_ms=1 WHERE agent_id='adopted'",
                [],
            )
        })
        .unwrap();
    assert!(convert(&store).finalized);
    assert_eq!(
        store
            .typed_runner_head_first_send(&waiting)
            .unwrap()
            .unwrap()
            .awaited_identity,
        Some(waiting.plan_identity.clone())
    );
    assert!(store
        .typed_runner_head_first_send(&waiting)
        .unwrap()
        .unwrap()
        .send_id
        .is_none());
    assert!(store
        .typed_runner_head_first_send(&saved)
        .unwrap()
        .unwrap()
        .is_awaiting(&saved));
    assert!(store
        .typed_runner_head_first_send(&mismatched)
        .unwrap()
        .unwrap()
        .awaited_identity
        .is_none());
    assert!(store
        .typed_runner_head_first_send(&adopted)
        .unwrap()
        .unwrap()
        .awaited_identity
        .is_none());
    for b in [saved, adopted] {
        let replayed = store
            .replay_typed_runner_head_first_send(&b, "s")
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::to_vec(&replayed).unwrap(),
            serde_json::to_vec(&request).unwrap()
        );
    }
}

#[test]
fn active_history_overlap_uses_live_replay_but_first_archive_wins() {
    let dir = ScratchDir::new("head-conversion-overlap");
    let store = open(&dir);
    let plan = json!({"senders":[{"templates":[{"a":1.0}]}],"v":"pending"});
    let b = fixture(
        &store,
        "head",
        7,
        json!({
            "generation":7,"outcome":"unknown","plan":plan,"plan_identity":"live",
            "policy":"on_system_rebuild","original_send_policy":"notes_until_rebuild",
            "policy_escalation":{"previous_policy":"on_prefix_rebuild"},"requested_at_ms":30,"deferred_at_ms":31,
            "required":false,"refetch":[],"system_note":"note","flush":true,"newly_required":false,
            "urgency_cause":"overdue_six_hours",
            "system_text":[], "provider_fingerprints":{"sample":{"catalog_digest":"current","generation":23}},
            "accepted_plans":{"5":{"old":true}},"applied_generation":4,"applied_plan":{"older":true},
            "applied_system_text":[{"text":"applied"}],
            "baseline":{"applied_generation":4,"accepted_generation":6},"observed_generation":6,
            "pending_failure":{"generation":6,"reason":"failure","attempts":2},
            "unapplied_since_ms":12,"system_text_deferred_since_ms":22,"required_generation":6,
            "fixed_member_changes":{"flag":{"old_value":true,"new_value":false,"since_ms":13}},
            "schema_change_attempts":{"file":null},"scope_park":{"scope":["repo",2]},
            "app_server":{"reader":true,"module":"legacy"},
            "provider_absent_since_ms":{"sample":10},"provider_refresh_diagnostics":{"other":{"action":"keep","stage":"probe","reason":"failed"}},
            "history":[],"history_pending":null
        }),
    );
    store.with_conn(|c| c.execute_batch(
        "INSERT INTO runner_head_refresh_text VALUES (1,'null');
         INSERT INTO runner_head_refresh_history(agent_id,generation,outcome,requested_at_ms,deferred_at_ms,
            policy,immediate,plan_identity,snapshot_id,original_send_policy)
         VALUES ('head',7,'accepted',20,21,'on_history_rebuild',1,'live',1,NULL),
                ('head',6,'unknown',25,NULL,'on_prefix_rebuild',0,NULL,NULL,NULL);"
    )).unwrap();
    assert!(convert(&store).finalized);
    let h = head(&store, "head");
    assert_eq!(h.applied_ref, Some(4));
    assert_eq!(h.details.unapplied_since_ms, Some(12));
    assert_eq!(h.details.pending_failure.unwrap().attempts, Some(2));
    assert_eq!(h.details.required_generation, Some(6));
    assert_eq!(h.details.fixed_member_changes.unwrap()["flag"].since_ms, 13);
    assert_eq!(h.details.schema_change_attempts.unwrap()["file"], None);
    assert_eq!(
        h.details.scope_park.unwrap().scope,
        Some(("repo".into(), 2))
    );
    assert_eq!(
        store.read_runner_head_text(&h.applied_system_text).unwrap(),
        Some(json!([{"text":"applied"}]))
    );
    assert_eq!(
        store.typed_runner_head_app_server(&b).unwrap(),
        Some(json!({"reader":true,"module":"legacy"}))
    );
    let providers = store.typed_runner_head_provider_absence("head").unwrap();
    assert_eq!(providers["sample"].absent_since_ms, Some(10));
    assert_eq!(
        providers["other"].diagnostics.as_ref().unwrap().stage,
        "probe"
    );
    let replay = store
        .typed_runner_head_reserved_refresh(&b, 7)
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&replay.plan).unwrap(),
        serde_json::to_vec(&plan).unwrap()
    );
    let request = replay.entry.request.unwrap();
    assert_eq!(request.required, Some(false));
    assert_eq!(request.refetch, Some(vec![]));
    assert_eq!(request.system_note.as_deref(), Some("note"));
    assert_eq!(request.urgency_cause.as_deref(), Some("overdue_six_hours"));
    assert_eq!(replay.entry.previous_policy, Some(Policy::OnPrefixRebuild));
    assert_eq!(
        replay.entry.original_send_policy,
        Some(Policy::NotesUntilRebuild)
    );
    assert_eq!(replay.entry.requested_at_ms, Some(30));
    assert!(!replay.entry.immediate);
    assert_eq!(
        store.read_runner_head_text(&replay.entry.snapshot).unwrap(),
        Some(json!([]))
    );
    for g in [4, 5] {
        assert!(row(&store, "head", g).archived.is_none());
    }
    let history = store.typed_runner_head_history("head", None, 20).unwrap();
    assert_eq!(
        history.iter().map(|r| r.generation).collect::<Vec<_>>(),
        [7, 6]
    );
    let projected = &history[0].projection;
    assert_eq!(projected.requested_at_ms, Some(20));
    assert_eq!(projected.deferred_at_ms, Some(21));
    assert_eq!(projected.policy, Some(Policy::OnHistoryRebuild));
    assert_eq!(projected.original_send_policy, None);
    assert!(projected.immediate);
    assert_eq!(projected.snapshot, TextSnapshot::Unavailable);
    assert_eq!(history[1].projection.snapshot, TextSnapshot::Absent);
    assert_eq!(row(&store, "head", 6).outcome, Some(Outcome::Unknown));
    assert!(store
        .typed_runner_head_reserved_refresh(&b, 6)
        .unwrap()
        .is_none());
    let pending = store
        .typed_runner_head_history_pending("head")
        .unwrap()
        .unwrap();
    assert_eq!(
        (pending.generation, pending.count, pending.policy),
        (7, 2, Policy::Immediately)
    );

    let prepared = PreparedPlan::new("live", &plan).unwrap();
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &b,
            7,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(&prepared),
                head_change: None,
            },
            2
        )
        .unwrap());
    assert_eq!(
        store.typed_runner_head_history("head", None, 20).unwrap(),
        history
    );
    assert_eq!(
        store.typed_runner_head_history_pending("head").unwrap(),
        Some(pending.clone())
    );
    let current = store.runner_head_binding("head").unwrap().unwrap();
    let expected = store.typed_runner_head("head").unwrap().unwrap();
    assert_eq!(
        store
            .reserve_typed_runner_head_refresh(
                &current,
                &expected,
                &expected.state,
                &prepared,
                JournalEntry {
                    policy: Some(Policy::Immediately),
                    request: Some(RefreshRequest::default()),
                    ..JournalEntry::default()
                },
                None,
                3
            )
            .unwrap(),
        Some(8)
    );
    assert_eq!(
        store.typed_runner_head_history("head", None, 20).unwrap(),
        history
    );
    assert_eq!(
        store.typed_runner_head_history_pending("head").unwrap(),
        Some(pending)
    );
}

#[test]
fn equal_baseline_uses_the_uncertain_active_attempts_saved_inputs() {
    let dir = ScratchDir::new("head-conversion-uncertain");
    let store = open(&dir);
    let plan = json!({"active":true});
    let b = fixture(
        &store,
        "uncertain",
        7,
        json!({
            "generation":7,"outcome":"unknown","plan":plan,"plan_identity":"attempt",
            "policy":"on_prefix_rebuild","provider_fingerprints":{"sample":{"catalog_digest":"saved"}},
            "system_text":[{"text":"saved"}],"baseline":{"applied_generation":5,"accepted_generation":5}
        }),
    );
    assert!(convert(&store).finalized);
    let prev = head(&store, "uncertain");
    assert!(prev.details.applied_plan_unknown);
    assert_eq!(prev.applied_ref, None);
    assert_eq!(
        store
            .typed_runner_head_reserved_refresh(&b, 7)
            .unwrap()
            .unwrap()
            .plan,
        plan
    );
    let mut next = prev.clone();
    next.details.baseline = Some(Baseline {
        applied_generation: 7,
        accepted_generation: Some(7),
        pending: None,
        pending_failure: None,
        extensions: Default::default(),
    });
    let accepted_plan = PreparedPlan::new("attempt", &plan).unwrap();
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &b,
            7,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(&accepted_plan),
                head_change: Some((&prev, &next)),
            },
            2
        )
        .unwrap());
    let applied = head(&store, "uncertain");
    assert_eq!(applied.applied_ref, Some(7));
    assert!(!applied.details.applied_plan_unknown);
    assert_eq!(
        applied.details.applied_provider_fingerprints.unwrap()["sample"].catalog_digest,
        "saved"
    );
    assert_eq!(
        store
            .read_runner_head_text(&applied.applied_system_text)
            .unwrap(),
        Some(json!([{"text":"saved"}]))
    );
}

#[test]
fn assumed_applied_bytes_are_not_anchored_and_a_refused_body_is_collected() {
    let dir = ScratchDir::new("head-conversion-assumed");
    let store = open(&dir);
    let accepted = json!({"accepted":"P7"});
    let refused = json!({"senders":[{"templates":["unique"]}]});
    let b = fixture(
        &store,
        "assumed",
        8,
        json!({
            "generation":8,"outcome":"refused","plan_identity":"refused","plan":refused,
            "applied_plan_assumed":true,"applied_plan":accepted,"applied_generation":0,
            "accepted_plans":{"7":accepted},"applied_system_text":null,"system_text_unavailable":true
        }),
    );
    fixture(
        &store,
        "immediate",
        2,
        json!({"generation":2,"outcome":"accepted","plan":{},
            "policy":"on_prefix_rebuild","original_send_policy":"on_prefix_rebuild",
            "reply":{"pending":{"generation":2,"policy":"immediately"}}}),
    );
    assert!(convert(&store).finalized);
    let immediate = row(&store, "immediate", 2);
    assert_eq!(
        immediate.original_send_policy,
        Some(Policy::OnPrefixRebuild)
    );
    assert!(immediate.immediate);
    assert!(store
        .typed_runner_head_journal("assumed", 0)
        .unwrap()
        .is_none());
    let anchor = row(&store, "assumed", 7);
    assert!(anchor.archived.is_none());
    assert_eq!(
        store
            .expand_runner_head_plan(anchor.plan_key.as_deref().unwrap())
            .unwrap(),
        Some(accepted)
    );
    let refused = row(&store, "assumed", 8);
    assert_eq!(refused.plan_identity.as_deref(), Some("refused"));
    assert_eq!(refused.snapshot, TextSnapshot::Unavailable);
    assert!(store
        .expand_runner_head_plan(refused.plan_key.as_deref().unwrap())
        .unwrap()
        .is_none());
    assert_eq!(count(&store, "runner_head_template_bundle"), 0);
    let prev = head(&store, "assumed");
    assert_eq!(prev.applied_system_text, TextSnapshot::Unavailable);
    assert!(prev.details.applied_plan_unknown);
    let mut next = prev.clone();
    next.details.baseline = Some(Baseline {
        applied_generation: 0,
        accepted_generation: Some(7),
        pending: None,
        pending_failure: None,
        extensions: Default::default(),
    });
    assert!(store
        .record_typed_runner_head_state(&b, &prev, &next, None, 2)
        .unwrap());
    assert!(head(&store, "assumed").details.applied_plan_unknown);
    assert_eq!(head(&store, "assumed").applied_ref, None);
}

#[test]
fn cut_store_terminal_only_commit_wakes_the_waiting_converter() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let dir = ScratchDir::new("head-conversion-terminal");
    let descriptor = dev_descriptor(
        "head-conversion-terminal",
        dir.join("store.db").to_string_lossy(),
    );
    {
        let store = open_migrated_for_tests(&descriptor).unwrap();
        legacy_binding(&store, "agent_00000001", 0, "{not-json");
        legacy_binding(&store, "agent_00000002", 0, "{already-terminal");
    }
    let store = AlfonsoCoreStore::open_cut_release(&descriptor).unwrap();
    store.with_board_write_for_test(|c| c.execute_batch(
        "INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,
             tag,labels_json,role,created_at_ms,updated_at_ms,generation,row_json,terminal_reason,terminal_at_ms)
         VALUES ('agent_00000001','A',1,1,'tag','[]','assistant',1,1,1,'{}',NULL,NULL),
                ('agent_00000002','B',1,1,'tag','[]','assistant',1,1,1,'{}','deleted',1);"
    )).unwrap();
    let mut driver = store.runner_head_converter();
    let calls = Arc::new(AtomicUsize::new(0));
    let wake_calls = Arc::clone(&calls);
    driver.set_waker(Arc::new(move || {
        wake_calls.fetch_add(1, Ordering::Relaxed);
    }));
    let first = driver.run_pending().unwrap().unwrap();
    assert_eq!(first.blocked, ["agent_00000001"]);
    assert_eq!(first.discarded, ["agent_00000002"]);
    assert!(first.converted.is_empty());
    assert!(!first.finalized);
    // Drain the wake from clearing the already-terminal binding. The next pass
    // must be driven only by the subsequent replica-table change.
    assert_eq!(
        driver.run_pending().unwrap().unwrap(),
        ConversionPass::default()
    );
    assert!(driver.run_pending().unwrap().is_none());
    let before = calls.load(Ordering::Relaxed);
    let witness = store.change_feed().subscribe(Some(INPUT_TABLES));
    store.with_board_write_for_test(|c| c.execute(
        "UPDATE agent_identity_replica_agent SET terminal_reason='deleted',terminal_at_ms=2 WHERE agent_id='agent_00000001'", []
    )).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), before + 1);
    assert_eq!(
        witness
            .take()
            .unwrap()
            .tables
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        ["agent_identity_replica_agent"]
    );
    let last = driver.run_pending().unwrap().unwrap();
    assert_eq!(last.discarded, ["agent_00000001"]);
    assert!(last.finalized);
    assert!(driver.run_pending().unwrap().is_none());
    assert_dropped(&store);
}

#[test]
fn reopen_resumes_at_transaction_boundaries_without_reseeding_or_reimporting() {
    let dir = ScratchDir::new("head-conversion-reopen");
    {
        let store = open(&dir);
        fixture(&store, "A", 0, json!({}));
        fixture(&store, "B", 0, json!({}));
        assert_eq!(store.with_read(phase).unwrap(), Phase::Unseeded);
    }
    {
        let store = open(&dir);
        assert_eq!(
            store.runner_head_conversion_state("A").unwrap(),
            Some(ConversionState::InProgress)
        );
        seed(&store).unwrap();
        assert_eq!(count(&store, "runner_head_conversion_state"), 2);
    }
    {
        let store = open(&dir);
        assert_eq!(store.with_read(phase).unwrap(), Phase::Converting);
        store
            .with_conn(|c| {
                c.execute_batch(
            "CREATE TEMP TRIGGER interrupt_conversion BEFORE DELETE ON runner_head_conversion_state
             WHEN OLD.agent_id='A' BEGIN SELECT RAISE(ABORT,'interrupt conversion'); END;"
        )
            })
            .unwrap();
        assert!(convert_agent(&store, "A").is_err());
        assert!(store.typed_runner_head("A").unwrap().is_none());
        assert_eq!(count(&store, "runner_head_plan"), 0);
        assert_eq!(count(&store, "runner_head_conversion_state"), 2);
    }
    {
        let store = open(&dir);
        assert_eq!(convert_agent(&store, "A").unwrap(), Published::Converted);
        assert_eq!(
            store.runner_head_conversion_state("A").unwrap(),
            Some(ConversionState::Converted)
        );
    }
    {
        let store = open(&dir);
        seed(&store).unwrap();
        assert_eq!(
            convert_agent(&store, "A").unwrap(),
            Published::AlreadyHandled
        );
        assert_eq!(convert_agent(&store, "B").unwrap(), Published::Converted);
        assert_eq!(count(&store, "runner_head_conversion_state"), 0);
        assert_eq!(store.with_read(phase).unwrap(), Phase::Converting);
    }
    {
        let store = open(&dir);
        store
            .with_conn(|c| {
                let tx = transaction(c)?;
                drop_legacy(&tx)?;
                assert_eq!(phase(&tx)?, Phase::Finalized);
                tx.rollback()
            })
            .unwrap();
        assert_eq!(raw(&store, "A"), "{}");
        assert_eq!(count(&store, "runner_head_refresh_history"), 0);
        assert_eq!(count(&store, "runner_head_refresh_text"), 0);
        assert_eq!(store.with_read(phase).unwrap(), Phase::Converting);
    }
    {
        let store = open(&dir);
        assert_eq!(
            convert(&store),
            ConversionPass {
                finalized: true,
                ..ConversionPass::default()
            }
        );
        assert_dropped(&store);
        assert_eq!(
            store.runner_head_conversion_state("A").unwrap(),
            Some(ConversionState::Converted)
        );
        store
            .record_typed_runner_head_plan_mode(&binding("C"), false, 3)
            .unwrap();
        assert_eq!(head(&store, "C").applied_ref, Some(0));
    }
    let store = open(&dir);
    assert_dropped(&store);
    assert_eq!(head(&store, "A").applied_ref, Some(0));
    let writers = store.writer_access_call_count();
    assert_eq!(
        convert(&store),
        ConversionPass {
            finalized: true,
            ..ConversionPass::default()
        }
    );
    assert_eq!(store.writer_access_call_count(), writers);
}

#[test]
fn stale_parsed_agent_is_retried_against_the_new_binding_revision() {
    let dir = ScratchDir::new("head-conversion-guard");
    let store = open(&dir);
    fixture(&store, "head", 0, json!({"checked_at_ms":1}));
    seed(&store).unwrap();
    let snapshot = store
        .with_read(|c| legacy::Input::read(c, "head"))
        .unwrap()
        .unwrap();
    let prepared = snapshot.prepare();
    store.with_conn(|c| c.execute(
        "UPDATE runner_head_binding SET updated_at_ms=2,refresh_json='{\"checked_at_ms\":2}' WHERE agent_id='head'", []
    )).unwrap();
    assert_eq!(
        store
            .with_conn(|c| publish(c, "head", &snapshot, &prepared))
            .unwrap(),
        Published::Retry
    );
    assert!(store.typed_runner_head("head").unwrap().is_none());
    assert_eq!(convert_agent(&store, "head").unwrap(), Published::Converted);
    assert_eq!(head(&store, "head").details.checked_at_ms, Some(2));
}
