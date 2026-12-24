use super::*;
use crate::{open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

fn store() -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("runner-head-typed");
    open_migrated_for_tests(&crate::dev_descriptor(
        "runner-head-typed",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

fn binding(agent: &str, identity: &str, marker: Value) -> RunnerHeadBinding {
    let templates = json!([{"template":"large template"}]);
    RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: "broca".into(),
        harness: "broca".into(),
        native_session: format!("{agent}-session"),
        project_root: "/project".into(),
        model: json!({}),
        plan: json!({"marker":marker,"senders":[{"templates":templates},{"templates":templates},{"templates":[]},{}]}),
        plan_identity: identity.into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    }
}

fn admit(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> RunnerHeadBinding {
    store
        .record_typed_runner_head_plan_mode(binding, false, 1)
        .unwrap()
}

fn count(store: &AlfonsoCoreStore, table: &str) -> i64 {
    store
        .with_read(|c| c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)))
        .unwrap()
}

fn projection(group: &str) -> RouteProjection {
    RouteProjection {
        selected_groups: [group.into()].into(),
        head_program_tools: true,
        ..Default::default()
    }
}

#[test]
fn head_route_projection_follows_its_applied_generation_even_with_equal_plan_bytes() {
    let store = store();
    let binding = binding("head", "same", json!(0));
    let a = projection("prefrontal:board/v1");
    let b = projection("prefrontal:ask/v1");
    let binding = store
        .record_rechecked_runner_head_plan_mode(&binding, false, 1, None, Some(a.clone()))
        .unwrap();
    let new = PreparedPlan::new(&binding.plan_identity, &binding.plan)
        .unwrap()
        .with_route_projection(Some(b.clone()));
    let g = reserve(&store, &binding, &new, pending_request(), None);
    assert_eq!(
        store.accepted_head_routes("head").unwrap(),
        PlanRoutes::Projected(Some(a.clone()))
    );
    assert!(store
        .acknowledge_typed_runner_head_refresh(&binding, g, ack(Outcome::Accepted, Some(&new)), 3)
        .unwrap());
    assert_eq!(
        store.accepted_head_routes("head").unwrap(),
        PlanRoutes::Projected(Some(b.clone()))
    );
    let (body_a, routes_a) = store.applied_head_route_plan(&binding).unwrap();
    assert_eq!(routes_a, PlanRoutes::Projected(Some(a)));
    observe(&store, &binding, baseline(g, Some(g)));
    let (body_b, routes_b) = store.applied_head_route_plan(&binding).unwrap();
    assert_eq!(body_a, body_b);
    assert_eq!(routes_b, PlanRoutes::Projected(Some(b.clone())));

    let option_refresh = PreparedPlan::new(&binding.plan_identity, &binding.plan)
        .unwrap()
        .with_inherited_routes();
    let next = reserve(&store, &binding, &option_refresh, pending_request(), None);
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &binding,
            next,
            ack(Outcome::Accepted, Some(&option_refresh)),
            4
        )
        .unwrap());
    observe(&store, &binding, baseline(next, Some(next)));
    assert_eq!(
        store.applied_head_route_plan(&binding).unwrap(),
        (body_b, PlanRoutes::Projected(Some(b)))
    );
    assert_eq!(count(&store, "runner_head_plan"), 1);
}

#[test]
fn head_route_marker_survives_restart_without_a_projection() {
    let dir = crate::ScratchDir::new("head-route-marker");
    let descriptor =
        crate::dev_descriptor("runner-head-typed", dir.join("store.db").to_string_lossy());
    let store = open_migrated_for_tests(&descriptor).unwrap();
    let legacy = admit(&store, &binding("legacy", "same", json!(0)));
    let modern = store
        .record_rechecked_runner_head_plan_mode(
            &binding("modern", "same", json!(0)),
            false,
            1,
            None,
            Some(projection("prefrontal:board/v1")),
        )
        .unwrap();
    store.with_conn(|conn| {
        conn.execute_batch("UPDATE runner_head_journal SET route_marked=0,route_mode=NULL WHERE agent_id='legacy';
                            UPDATE runner_head_journal SET route_projection_json=NULL WHERE agent_id='modern';")
    }).unwrap();
    drop(store);
    let store = open_migrated_for_tests(&descriptor).unwrap();
    let (legacy_body, legacy_routes) = store.applied_head_route_plan(&legacy).unwrap();
    let (modern_body, modern_routes) = store.applied_head_route_plan(&modern).unwrap();
    assert_eq!(legacy_body, modern_body);
    assert_eq!(legacy_routes, PlanRoutes::Unmarked);
    assert_eq!(modern_routes, PlanRoutes::Projected(None));

    let option_refresh = PreparedPlan::new(&legacy.plan_identity, &legacy.plan)
        .unwrap()
        .with_inherited_routes();
    let g = reserve(&store, &legacy, &option_refresh, pending_request(), None);
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &legacy,
            g,
            ack(Outcome::Accepted, Some(&option_refresh)),
            3
        )
        .unwrap());
    observe(&store, &legacy, baseline(g, Some(g)));
    assert_eq!(
        store.applied_head_route_plan(&legacy).unwrap(),
        (legacy_body, PlanRoutes::Legacy)
    );
}

#[test]
fn head_route_projection_replaces_pending_broca_start_on_equal_plan_bytes() {
    let store = store();
    let session = "alfonso:head:head";
    store
        .register_inbox_test_head("head", "broca", session)
        .unwrap();
    let mut previous = binding("head", "same", json!(0));
    previous.native_session = session.into();
    let a = projection("prefrontal:board/v1");
    let b = projection("prefrontal:ask/v1");
    let previous = store
        .record_rechecked_runner_head_plan_mode(&previous, false, 1, None, Some(a.clone()))
        .unwrap();
    let residence = store
        .get_agent_row("head")
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let (body, routes) = store.applied_head_route_plan(&previous).unwrap();
    assert_eq!(routes, PlanRoutes::Projected(Some(a)));
    assert!(store
        .replace_typed_broca_head_start(
            &previous,
            &previous,
            &residence,
            &json!({}),
            2,
            None,
            Some(b.clone()),
            None,
        )
        .unwrap());
    assert_eq!(
        store.applied_head_route_plan(&previous).unwrap(),
        (body, PlanRoutes::Projected(Some(b)))
    );
}

#[test]
fn discarded_binding_keeps_content_named_by_another_heads_history() {
    let store = store();
    let leaving = admit(&store, &binding("leaving", "shared", json!(1)));
    admit(&store, &binding("remaining", "shared", json!(1)));
    let key = PreparedPlan::content_key(&leaving.plan).unwrap();
    store
        .with_conn(|c| {
            let tx = transaction(c)?;
            tx.execute_batch(
            "UPDATE runner_head_journal SET archived=1,outcome='refused' WHERE agent_id='remaining';
             UPDATE runner_head_state SET applied_ref=NULL WHERE agent_id='remaining';",
        )?;
            let candidates = discard_candidates_conn(&tx, "leaving")?;
            tx.execute(
                "DELETE FROM runner_head_binding WHERE agent_id='leaving'",
                [],
            )?;
            candidates.collect_unreferenced(&tx)?;
            tx.commit()
        })
        .unwrap();
    assert_eq!(
        store.expand_runner_head_plan(&key).unwrap(),
        Some(leaving.plan)
    );
}

#[test]
fn runner_head_orphan_sweep_is_bounded_and_preserves_every_reference_kind() {
    let store = store();
    admit(&store, &binding("head", "applied-plan", json!(1)));
    store.with_conn(|c| {
        c.execute_batch(
            "INSERT INTO runner_head_plan VALUES ('legacy-plan','orphan',X'7B7D','[]'),
                 ('history-plan','history',X'7B7D','[]'), ('first-send-plan','first',X'7B7D','[]');
             INSERT INTO runner_head_template_bundle VALUES ('loose-bundle',X'5B5D'),
                 ('legacy-linked-bundle',X'5B5D'), ('shared-bundle',X'5B5D');
             INSERT INTO runner_head_plan_bundle VALUES ('legacy-plan','legacy-linked-bundle'),
                 ('legacy-plan','shared-bundle'), ('first-send-plan','shared-bundle');
             INSERT INTO runner_head_text_item VALUES ('state-text',X'5B5D'),
                 ('snapshot-text',X'5B5D'), ('archived-text',X'5B5D');
             UPDATE runner_head_state SET applied_system_text_key='state-text' WHERE agent_id='head';
             INSERT INTO runner_head_journal(agent_id,generation,plan_key,outcome,effects_json,immediate,
                 snapshot_key,archived,archived_snapshot_key)
                 VALUES ('head',1,'history-plan','refused','{}',0,'snapshot-text',1,'archived-text');
             INSERT INTO runner_head_first_send(agent_id,send_id,request_json,plan_key)
                 VALUES ('head','first','{}','first-send-plan');",
        )?;
        c.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO runner_head_text_item SELECT printf('orphan-%03d',i), X'5B5D' FROM n",
            [(orphan_sweep::CHUNK + 1) as i64],
        )?;
        Ok(())
    }).unwrap();

    assert!(!store.sweep_runner_head_orphan_chunk().unwrap());
    assert!(!store.sweep_runner_head_orphan_chunk().unwrap());
    assert!(
        count(&store, "runner_head_text_item") > 3,
        "more than one page must be needed"
    );
    assert!(!store.sweep_runner_head_orphan_chunk().unwrap());
    assert!(store.sweep_runner_head_orphan_chunk().unwrap());

    let keys = |table: &str| -> Vec<String> {
        store
            .with_read(|c| {
                c.prepare(&format!(
                    "SELECT content_key FROM {table} ORDER BY content_key"
                ))?
                .query_map([], |r| r.get(0))?
                .collect()
            })
            .unwrap()
    };
    assert_eq!(
        keys("runner_head_text_item"),
        ["archived-text", "snapshot-text", "state-text"]
    );
    assert_eq!(count(&store, "runner_head_plan"), 3);
    assert!(store
        .expand_runner_head_plan("history-plan")
        .unwrap()
        .is_some());
    assert!(store
        .expand_runner_head_plan("first-send-plan")
        .unwrap()
        .is_some());
    let bundles = keys("runner_head_template_bundle");
    assert_eq!(bundles.len(), 2);
    assert!(bundles.iter().any(|key| key == "shared-bundle"));
}

fn pending_request() -> JournalEntry {
    JournalEntry {
        request: Some(RefreshRequest {
            required: Some(false),
            refetch: Some(vec![]),
            flush: None,
            ..RefreshRequest::default()
        }),
        policy: Some(Policy::OnPrefixRebuild),
        original_send_policy: Some(Policy::OnPrefixRebuild),
        requested_at_ms: Some(2),
        deferred_at_ms: Some(3),
        ..JournalEntry::default()
    }
}

fn reserve(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    plan: &PreparedPlan,
    row: JournalEntry,
    text: Option<&PreparedText>,
) -> i64 {
    let head = store.typed_runner_head(&binding.agent_id).unwrap().unwrap();
    store
        .reserve_typed_runner_head_refresh(binding, &head, &head.state, plan, row, text, 2)
        .unwrap()
        .unwrap()
}

fn ack(outcome: Outcome, plan: Option<&PreparedPlan>) -> Acknowledgement<'_> {
    Acknowledgement {
        outcome,
        reply: None,
        refused_runner_capabilities: None,
        accepted_plan: plan,
        head_change: None,
    }
}

fn baseline(applied_generation: i64, accepted_generation: Option<i64>) -> Baseline {
    Baseline {
        applied_generation,
        accepted_generation,
        pending: None,
        pending_failure: None,
        extensions: Default::default(),
    }
}

fn observe(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding, baseline: Baseline) {
    let head = store.typed_runner_head(&binding.agent_id).unwrap().unwrap();
    let mut next = head.state.clone();
    next.details.baseline = Some(baseline);
    store
        .record_typed_runner_head_state(binding, &head.state, &next, None, 3)
        .unwrap();
}

fn first_send(binding: &RunnerHeadBinding, send_id: &str) -> (PreparedFirstSend, Value) {
    let request = json!({"send_id":send_id,"plan":binding.plan,"messages":[{"text":"hello"}],"extension":null});
    (
        PreparedFirstSend::new(&binding.plan_identity, &request).unwrap(),
        request,
    )
}

#[test]
fn reservation_gate_reads_only_reservation_and_liveness_columns() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

    let store = store();
    let live = admit(&store, &binding("agent_00000001", "live", json!(1)));
    let ended = admit(&store, &binding("agent_00000002", "ended", json!(2)));
    let idle = admit(&store, &binding("agent_00000003", "idle", json!(3)));
    for head in [&live, &ended] {
        reserve(
            &store,
            head,
            &PreparedPlan::new(&head.plan_identity, &head.plan).unwrap(),
            pending_request(),
            None,
        );
    }
    store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms)
         VALUES ('agent_00000001','Live','tag','assistant',1,1,NULL,NULL),
                ('agent_00000002','Ended','tag','assistant',1,2,'deleted',2);",
    )).unwrap();

    let cases = [
        (live.agent_id.as_str(), true),
        (ended.agent_id.as_str(), false),
        (idle.agent_id.as_str(), false),
        ("missing", false),
    ];
    for (agent, expected) in cases {
        assert_eq!(
            store.typed_runner_head_has_reservation(agent).unwrap(),
            expected
        );
    }
    store
        .with_conn_mut(|conn| {
            conn.flush_prepared_statement_cache();
            conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "runner_head_binding",
                    column_name: "agent_id",
                }
                | AuthAction::Read {
                    table_name: "runner_head_state",
                    column_name: "agent_id" | "reserved_generation" | "reserved_outcome",
                } => Authorization::Allow,
                AuthAction::Read {
                    table_name: "runner_head_binding" | "runner_head_state",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            let results =
                cases.map(|(agent, expected)| (state::has_reservation(conn, agent), expected));
            conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            for (result, expected) in results {
                assert_eq!(result.unwrap(), expected);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn exact_numeric_bytes_share_identity_but_not_bodies_and_bundles_are_shared() {
    let store = store();
    let mut integer = binding("a", "", json!(1));
    let mut decimal = binding("b", "", json!(1.0));
    let identity =
        |value: &Value| format!("{:x}", Sha256::digest(serde_jcs::to_vec(value).unwrap()));
    integer.plan_identity = identity(&integer.plan);
    decimal.plan_identity = identity(&decimal.plan);
    assert_eq!(integer.plan_identity, decimal.plan_identity);
    let mut duplicate = integer.clone();
    duplicate.agent_id = "c".into();
    duplicate.native_session = "c-session".into();
    for binding in [&integer, &decimal, &duplicate] {
        admit(&store, binding);
    }
    assert_eq!(count(&store, "runner_head_plan"), 2);
    assert_eq!(count(&store, "runner_head_template_bundle"), 1);
    assert_eq!(count(&store, "runner_head_plan_bundle"), 2);
    for original in [integer, decimal] {
        let row = store
            .typed_runner_head_journal(&original.agent_id, 0)
            .unwrap()
            .unwrap();
        let key = row.plan_key.unwrap();
        let bytes = serde_json::to_vec(&original.plan).unwrap();
        assert_eq!(key, format!("{:x}", Sha256::digest(&bytes)));
        let expanded = store.expand_runner_head_plan(&key).unwrap().unwrap();
        assert_eq!(expanded, original.plan);
        assert_eq!(serde_json::to_vec(&expanded).unwrap(), bytes);
        assert_eq!(
            row.plan_identity.as_deref(),
            Some(original.plan_identity.as_str())
        );
    }
    assert_eq!(store.runner_head_plan_body_decode_count(), 2);
    assert_eq!(store.runner_head_bundle_row_read_count(), 2);
}

#[test]
fn reservation_and_acknowledgement_roll_back_all_projections_on_error() {
    let store = store();
    let binding = admit(&store, &binding("head", "initial", json!(0)));
    let plan = PreparedPlan::new("next", &json!({"marker":1})).unwrap();
    let g = reserve(&store, &binding, &plan, pending_request(), None);
    assert_eq!(g, 1);
    assert!(store
        .typed_runner_head_history("head", None, 20)
        .unwrap()
        .is_empty());
    assert!(store
        .typed_runner_head_history_pending("head")
        .unwrap()
        .is_none());
    let active = store
        .typed_runner_head_reserved_refresh(&binding, g)
        .unwrap()
        .unwrap();
    assert_eq!(active.entry.request, pending_request().request);
    let before = store.typed_runner_head("head").unwrap().unwrap();
    store
        .with_conn(|c| {
            c.execute_batch(
                "CREATE TEMP TRIGGER fail_binding BEFORE UPDATE ON runner_head_binding
        WHEN old.agent_id='head' BEGIN SELECT RAISE(ABORT,'fixture abort'); END;",
            )
        })
        .unwrap();
    assert!(store
        .reserve_typed_runner_head_refresh(
            &binding,
            &before,
            &before.state,
            &plan,
            pending_request(),
            None,
            4
        )
        .is_err());
    assert!(store
        .acknowledge_typed_runner_head_refresh(&binding, g, ack(Outcome::Accepted, Some(&plan)), 5)
        .is_err());
    assert_eq!(
        store.typed_runner_head("head").unwrap(),
        Some(before.clone())
    );
    assert_eq!(
        store.typed_runner_head_journal("head", g).unwrap(),
        Some(active.entry)
    );
    assert!(store
        .typed_runner_head_journal("head", 2)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .runner_head_binding("head")
            .unwrap()
            .unwrap()
            .plan_identity,
        "initial"
    );
    store
        .with_conn(|c| c.execute_batch("DROP TRIGGER fail_binding"))
        .unwrap();
    let mut after = before.state.clone();
    after.details.baseline = Some(baseline(g, Some(g)));
    let inferred = Acknowledgement {
        head_change: Some((&before.state, &after)),
        ..ack(Outcome::Accepted, Some(&plan))
    };
    assert!(store
        .acknowledge_typed_runner_head_refresh(&binding, g, inferred, 5)
        .unwrap());
    let head = store.typed_runner_head("head").unwrap().unwrap();
    assert_eq!(head.state.applied_ref, Some(g));
    assert_eq!(
        head.state.reservation,
        Some(Reservation {
            generation: g,
            outcome: Outcome::Accepted
        })
    );
    assert_eq!(
        store
            .runner_head_binding("head")
            .unwrap()
            .unwrap()
            .plan_identity,
        "next"
    );
    assert!(!store
        .acknowledge_typed_runner_head_refresh(&binding, g, ack(Outcome::Refused, None), 6)
        .unwrap());
}

#[test]
fn archived_overlap_is_write_once_and_pending_uses_observed_applied() {
    let store = store();
    let binding = admit(&store, &binding("head", "initial", json!(0)));
    let plan = PreparedPlan::new("updated", &json!({"q":1})).unwrap();
    let head = store.typed_runner_head("head").unwrap().unwrap();
    let mut next = head.state.clone();
    next.details.observed_generation = Some(7);
    let g = store
        .reserve_typed_runner_head_refresh(
            &binding,
            &head,
            &next,
            &plan,
            pending_request(),
            None,
            2,
        )
        .unwrap()
        .unwrap();
    assert_eq!(g, 8);
    // Conversion can import history and a live request for the same generation.
    // Later changes to the live row must leave the imported history intact.
    store.with_conn(|c|c.execute("UPDATE runner_head_journal SET archived=1,archived_outcome='unknown',
        archived_policy='on_history_rebuild',archived_requested_at_ms=99,archived_immediate=0,
        archived_plan_identity='updated',archived_snapshot_key='' WHERE agent_id='head' AND generation=8",[])).unwrap();
    let projection = store.typed_runner_head_history("head", None, 20).unwrap()[0]
        .projection
        .clone();
    let reply = json!({"pending":{"policy":"immediately"}});
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &binding,
            g,
            Acknowledgement {
                reply: Some(reply),
                ..ack(Outcome::Accepted, Some(&plan))
            },
            3
        )
        .unwrap());
    let row = store.typed_runner_head_journal("head", g).unwrap().unwrap();
    assert_eq!(row.outcome, Some(Outcome::Accepted));
    assert!(row.immediate);
    assert_eq!(row.archived, Some(projection.clone()));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(reserve(&store, &binding, &plan, pending_request(), None), 9);
    assert_eq!(
        store.typed_runner_head_history("head", None, 20).unwrap()[0].projection,
        projection
    );
    assert!(store
        .typed_runner_head_history("head", Some(8), 20)
        .unwrap()
        .is_empty());
    let pending = store
        .typed_runner_head_history_pending("head")
        .unwrap()
        .unwrap();
    assert_eq!(
        (pending.generation, pending.policy, pending.requested_at_ms),
        (8, Policy::OnPrefixRebuild, Some(99))
    );
    observe(&store, &binding, baseline(9, Some(9)));
    let head = store.typed_runner_head("head").unwrap().unwrap();
    assert_eq!(head.state.applied_ref, Some(0));
    assert_eq!(head.state.observed_applied_generation(), 9);
    assert!(store
        .typed_runner_head_history_pending("head")
        .unwrap()
        .is_none());
    // The unknown successor uses the same bytes, so this archived body is still present.
    assert!(!store.typed_runner_head_history("head", None, 20).unwrap()[0].body_pruned);
    assert!(!store
        .acknowledge_typed_runner_head_refresh(&binding, 8, ack(Outcome::Refused, None), 6)
        .unwrap());
}

#[test]
fn collection_checks_shared_roots_and_never_decodes_a_plan() {
    let store = store();
    let a = admit(&store, &binding("a", "base", json!(0)));
    let b = admit(&store, &binding("b", "base", json!(0)));
    let value = binding("a", "variant", json!(1)).plan;
    let body = PreparedPlan::new("variant", &value).unwrap();
    let variant = PreparedPlan::new("variant", &binding("a", "variant", json!(1.0)).plan).unwrap();
    let text = PreparedText::new(&[json!({"provider":"p","text":"shared"})]).unwrap();
    let empty = PreparedText::new(&[]).unwrap();
    let rootless = PreparedText::new(&[json!("only on the head")]).unwrap();
    assert_ne!(text.key(), empty.key());
    assert_eq!(
        store
            .read_runner_head_text(&TextSnapshot::Unavailable)
            .unwrap(),
        Some(Value::Null)
    );
    assert_eq!(
        store.read_runner_head_text(&TextSnapshot::Absent).unwrap(),
        None
    );
    let with_text = JournalEntry {
        snapshot: text.snapshot(),
        ..pending_request()
    };
    let g = reserve(&store, &a, &body, with_text.clone(), Some(&text));
    assert!(store
        .acknowledge_typed_runner_head_refresh(&a, g, ack(Outcome::Refused, None), 3)
        .unwrap());
    let follow = reserve(&store, &a, &variant, pending_request(), None);
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &a,
            follow,
            ack(Outcome::Accepted, Some(&variant)),
            4
        )
        .unwrap());
    let bgen = reserve(&store, &b, &variant, with_text, Some(&text));
    assert!(store
        .acknowledge_typed_runner_head_refresh(&b, bgen, ack(Outcome::Accepted, Some(&variant)), 4)
        .unwrap());
    let b = store.runner_head_binding("b").unwrap().unwrap();
    let a = store.runner_head_binding("a").unwrap().unwrap();
    let archived = store.typed_runner_head_history("a", None, 20).unwrap();
    assert!(archived[0].body_pruned);
    assert_eq!(
        archived[0].projection.plan_identity.as_deref(),
        Some("variant")
    );
    assert_eq!(count(&store, "runner_head_plan"), 2);
    assert_eq!(count(&store, "runner_head_text_item"), 1);
    let head = store.typed_runner_head("a").unwrap().unwrap();
    let mut next = head.state.clone();
    next.applied_system_text = rootless.snapshot();
    store
        .record_typed_runner_head_state(&a, &head.state, &next, Some(&rootless), 5)
        .unwrap();
    observe(&store, &a, baseline(0, Some(follow)));
    assert_eq!(
        store
            .typed_runner_head("a")
            .unwrap()
            .unwrap()
            .state
            .applied_system_text,
        rootless.snapshot()
    );
    observe(&store, &a, baseline(follow, Some(follow)));
    // A's accepted row lacks a snapshot; the text held by head state is unchanged.
    assert_eq!(count(&store, "runner_head_text_item"), 2);
    let head = store.typed_runner_head("a").unwrap().unwrap();
    let mut next = head.state.clone();
    next.applied_system_text = empty.snapshot();
    store
        .record_typed_runner_head_state(&a, &head.state, &next, Some(&empty), 6)
        .unwrap();
    assert!(store.read_runner_head_text(&rootless.snapshot()).is_err());
    assert_eq!(
        store.read_runner_head_text(&empty.snapshot()).unwrap(),
        Some(json!([]))
    );
    observe(&store, &b, baseline(bgen, Some(bgen)));
    assert_eq!(count(&store, "runner_head_plan"), 1);
    let moved = RunnerHeadBinding {
        native_session: "moved".into(),
        plan: json!({}),
        plan_identity: "moved".into(),
        ..a
    };
    admit(&store, &moved);
    assert_eq!(count(&store, "runner_head_plan"), 2);
    assert_eq!(count(&store, "runner_head_template_bundle"), 1);
    assert_eq!(count(&store, "runner_head_text_item"), 1);
    let moved = RunnerHeadBinding {
        native_session: "moved-b".into(),
        plan: json!({}),
        plan_identity: "moved".into(),
        ..b
    };
    admit(&store, &moved);
    assert_eq!(count(&store, "runner_head_plan"), 1);
    assert_eq!(count(&store, "runner_head_template_bundle"), 0);
    assert_eq!(count(&store, "runner_head_text_item"), 0);
    assert_eq!(store.runner_head_plan_body_decode_count(), 0);
}

#[test]
fn first_send_replacement_and_late_verdicts_are_incarnation_guarded() {
    let store = store();
    let a = admit(&store, &binding("head", "same", json!(0)));
    let (request, _) = first_send(&a, "send");
    assert!(store.await_typed_runner_head_first_send(&a, 1).unwrap());
    assert!(store
        .record_typed_runner_head_first_send(&a, &request)
        .unwrap());
    let b = admit(
        &store,
        &RunnerHeadBinding {
            native_session: "b".into(),
            ..a.clone()
        },
    );
    let (request, wire) = first_send(&b, "send");
    assert!(store.await_typed_runner_head_first_send(&b, 2).unwrap());
    assert!(store
        .record_typed_runner_head_first_send(&b, &request)
        .unwrap());
    assert!(!store
        .clear_typed_runner_head_first_send(&a, "send")
        .unwrap());
    assert!(!store
        .accept_typed_runner_head_first_send(&a, "send", 4)
        .unwrap());
    assert!(!store.await_typed_runner_head_first_send(&a, 4).unwrap());
    assert!(!store
        .record_typed_runner_head_first_send(&a, &request)
        .unwrap());
    let same = RunnerHeadBinding {
        plan: json!({"other":1.0}),
        ..b.clone()
    };
    let (same_request, _) = first_send(&same, "send");
    assert!(!store
        .replace_typed_runner_head_first_send(&b, &same_request, &json!({"app":"new"}), 4)
        .unwrap());
    let different = RunnerHeadBinding {
        plan: json!({"other":1.0}),
        plan_identity: "replacement".into(),
        ..b.clone()
    };
    let (different_request, replacement_wire) = first_send(&different, "send");
    let shadow = RunnerHeadBinding {
        agent_id: "shadow".into(),
        native_session: "shadow".into(),
        ..different.clone()
    };
    let shadow_routes = projection("prefrontal:board/v1");
    let replacement_routes = projection("prefrontal:ask/v1");
    let shadow = store
        .record_rechecked_runner_head_plan_mode(
            &shadow,
            false,
            3,
            None,
            Some(shadow_routes.clone()),
        )
        .unwrap();
    let different_request =
        different_request.with_route_projection(Some(replacement_routes.clone()));
    assert!(!store
        .replace_typed_runner_head_first_send(&a, &different_request, &json!({"app":"stale"}), 4)
        .unwrap());
    assert_eq!(
        store
            .replay_typed_runner_head_first_send(&b, "send")
            .unwrap(),
        Some(wire)
    );
    assert!(store
        .typed_runner_head_first_send(&b)
        .unwrap()
        .unwrap()
        .is_awaiting(&b));
    assert_eq!(
        store
            .runner_head_binding("head")
            .unwrap()
            .unwrap()
            .adopted_at_ms,
        None
    );
    assert!(store
        .replace_typed_runner_head_first_send(&b, &different_request, &json!({"app":"new"}), 5)
        .unwrap());
    let zero = store.typed_runner_head_journal("head", 0).unwrap().unwrap();
    assert_eq!(zero.plan_identity.as_deref(), Some("replacement"));
    assert_eq!(
        zero.plan_key.as_deref(),
        Some(different_request.plan().key())
    );
    assert_eq!(count(&store, "runner_head_plan"), 1);
    assert_eq!(count(&store, "runner_head_template_bundle"), 0);
    assert_eq!(
        store.applied_head_route_plan(&different).unwrap(),
        (
            shadow.plan.clone(),
            PlanRoutes::Projected(Some(replacement_routes))
        )
    );
    assert_eq!(
        store.applied_head_route_plan(&shadow).unwrap(),
        (
            shadow.plan.clone(),
            PlanRoutes::Projected(Some(shadow_routes))
        )
    );
    assert!(store
        .accept_typed_runner_head_first_send(&different, "send", 5)
        .unwrap());
    assert!(!store
        .typed_runner_head_first_send(&different)
        .unwrap()
        .unwrap()
        .is_awaiting(&different));
    assert_eq!(
        store
            .replay_typed_runner_head_first_send(&different, "send")
            .unwrap(),
        Some(replacement_wire.clone())
    );
    assert_eq!(
        store
            .typed_runner_head_app_server::<Value>(&different)
            .unwrap(),
        Some(json!({"app":"new"}))
    );
    assert_eq!(
        store
            .runner_head_binding("head")
            .unwrap()
            .unwrap()
            .adopted_at_ms,
        Some(5)
    );
    let refreshed = PreparedPlan::new("refreshed", &json!({"refresh":true})).unwrap();
    let generation = reserve(&store, &different, &refreshed, pending_request(), None);
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &different,
            generation,
            ack(Outcome::Accepted, Some(&refreshed)),
            6
        )
        .unwrap());
    let current = store.runner_head_binding("head").unwrap().unwrap();
    observe(&store, &current, baseline(generation, Some(generation)));
    assert_eq!(
        store
            .replay_typed_runner_head_first_send(&current, "send")
            .unwrap(),
        Some(replacement_wire)
    );
}

#[test]
fn admission_keeps_replay_roots_and_first_send_clear_releases_them() {
    let store = store();
    let a = admit(&store, &binding("head", "first", json!(0)));
    let (request, _) = first_send(&a, "old");
    assert!(store.await_typed_runner_head_first_send(&a, 1).unwrap());
    assert!(store
        .record_typed_runner_head_first_send(&a, &request)
        .unwrap());
    // Re-admission at the same identity can change the exact bytes. The saved
    // request still pins the previous generation-zero body after admission.
    let b = admit(
        &store,
        &RunnerHeadBinding {
            plan: json!({"changed":1.0}),
            ..a
        },
    );
    assert_eq!(count(&store, "runner_head_plan"), 2);
    assert_eq!(
        store
            .typed_runner_head_journal("head", 0)
            .unwrap()
            .unwrap()
            .plan_key
            .as_deref(),
        Some(PreparedPlan::new("first", &b.plan).unwrap().key())
    );
    observe(&store, &b, baseline(0, Some(0)));
    assert_eq!(count(&store, "runner_head_plan"), 2);
    assert!(store.clear_typed_runner_head_first_send(&b, "old").unwrap());
    assert_eq!(count(&store, "runner_head_plan"), 1);
    assert!(store
        .typed_runner_head_first_send(&b)
        .unwrap()
        .unwrap()
        .is_awaiting(&b));
    let (request, _) = first_send(&b, "retry");
    assert!(store
        .record_typed_runner_head_first_send(&b, &request)
        .unwrap());
    assert!(!store.clear_typed_runner_head_first_send(&b, "old").unwrap());
    assert_eq!(
        store
            .typed_runner_head_first_send(&b)
            .unwrap()
            .unwrap()
            .send_id
            .as_deref(),
        Some("retry")
    );
}

#[test]
fn unchanged_state_and_app_server_have_no_writer_and_no_bundle_reads() {
    let store = store();
    let mut binding = binding("head", "initial", json!(0));
    binding.plan["senders"][0]["templates"][0]["template"] = json!("x".repeat(64 * 1024));
    let binding = admit(&store, &binding);
    let head = store.typed_runner_head("head").unwrap().unwrap();
    let app = json!({"module":"server","reader":true});
    assert!(store
        .record_typed_runner_head_app_server(&binding, &app, 2)
        .unwrap());
    let before = (
        store.writer_access_call_count(),
        store.runner_head_bundle_row_read_count(),
    );
    assert_eq!(store.typed_runner_head("head").unwrap(), Some(head.clone()));
    assert!(store
        .typed_runner_head_history("head", None, 20)
        .unwrap()
        .is_empty());
    assert!(!store
        .record_typed_runner_head_state(&binding, &head.state, &head.state, None, 3)
        .unwrap());
    assert!(!store
        .record_typed_runner_head_app_server(&binding, &app, 3)
        .unwrap());
    assert_eq!(
        before,
        (
            store.writer_access_call_count(),
            store.runner_head_bundle_row_read_count()
        )
    );
    let mut next = head.state.clone();
    next.details.checked_at_ms = Some(3);
    assert!(store
        .record_typed_runner_head_state(&binding, &head.state, &next, None, 3)
        .unwrap());
    assert_eq!(
        store
            .typed_runner_head_app_server::<Value>(&binding)
            .unwrap(),
        Some(app)
    );
}

#[test]
fn expansion_replaces_only_extracted_template_slots() {
    let store = store();
    let mut binding = binding("head", "plan", json!(0));
    let bytes = serde_json::to_vec(&binding.plan["senders"][0]["templates"]).unwrap();
    let bundle_key = format!("{:x}", Sha256::digest(bytes));
    binding.plan["senders"][1]["templates"] = json!(bundle_key);
    admit(&store, &binding);
    let key = store
        .typed_runner_head_journal("head", 0)
        .unwrap()
        .unwrap()
        .plan_key
        .unwrap();
    assert_eq!(
        store.expand_runner_head_plan(&key).unwrap(),
        Some(binding.plan)
    );
}

#[test]
fn refused_start_deletes_roots_and_late_ack_writes_nothing() {
    let store = store();
    let binding = admit(&store, &binding("head", "initial", json!(0)));
    let plan = PreparedPlan::new("next", &json!({"next":1})).unwrap();
    let generation = reserve(&store, &binding, &plan, pending_request(), None);
    assert!(store
        .discard_refused_runner_head_start(&binding, None, None, 3)
        .unwrap());
    assert!(!store
        .acknowledge_typed_runner_head_refresh(
            &binding,
            generation,
            ack(Outcome::Accepted, Some(&plan)),
            4
        )
        .unwrap());
    assert_eq!(count(&store, "runner_head_plan"), 0);
    assert_eq!(count(&store, "runner_head_journal"), 0);
    assert_eq!(count(&store, "runner_head_template_bundle"), 0);
}

#[test]
fn amendments_respect_policy_and_resumable_flush_guards() {
    let store = store();
    let binding = admit(&store, &binding("head", "initial", json!(0)));
    let plan = PreparedPlan::new("next", &json!({"next": 1})).unwrap();
    let g = reserve(
        &store,
        &binding,
        &plan,
        JournalEntry {
            policy: Some(Policy::NotesUntilRebuild),
            ..pending_request()
        },
        None,
    );
    let row = store.typed_runner_head_journal("head", g).unwrap().unwrap();
    assert!(store
        .amend_typed_runner_head_refresh(
            &binding,
            &row,
            RefreshAmendment::SystemNote("note".into())
        )
        .unwrap());
    assert!(!store
        .amend_typed_runner_head_refresh(
            &binding,
            &row,
            RefreshAmendment::SystemNote("stale".into())
        )
        .unwrap());
    let replay = store
        .typed_runner_head_reserved_refresh(&binding, g)
        .unwrap()
        .unwrap();
    assert_eq!(
        replay.entry.request.unwrap().system_note.as_deref(),
        Some("note")
    );
    assert!(store
        .acknowledge_typed_runner_head_refresh(&binding, g, ack(Outcome::Accepted, Some(&plan)), 3)
        .unwrap());
    let row = store.typed_runner_head_journal("head", g).unwrap().unwrap();
    assert!(store
        .amend_typed_runner_head_refresh(
            &binding,
            &row,
            RefreshAmendment::Escalation {
                reply: json!({"code":"invalid"}),
                accepted: false
            }
        )
        .unwrap());
    let row = store.typed_runner_head_journal("head", g).unwrap().unwrap();
    assert_eq!(row.policy, Some(Policy::NotesUntilRebuild));
    assert!(store
        .amend_typed_runner_head_refresh(
            &binding,
            &row,
            RefreshAmendment::Escalation {
                reply: json!({"generation":g}),
                accepted: true
            }
        )
        .unwrap());
    let row = store.typed_runner_head_journal("head", g).unwrap().unwrap();
    assert_eq!(row.previous_policy, Some(Policy::NotesUntilRebuild));
    assert_eq!(row.policy, Some(Policy::Immediately));
    assert!(store
        .amend_typed_runner_head_refresh(
            &binding,
            &row,
            RefreshAmendment::Flush {
                reply: json!({"ok":true}),
                complete: true
            }
        )
        .unwrap());
    let row = store.typed_runner_head_journal("head", g).unwrap().unwrap();
    assert!(!store
        .amend_typed_runner_head_refresh(
            &binding,
            &row,
            RefreshAmendment::Flush {
                reply: json!({"ok":false}),
                complete: false
            }
        )
        .unwrap());
    assert_eq!(
        store.typed_runner_head("head").unwrap().unwrap().generation,
        g
    );
}

/// Accept `marker`'s plan with `policy`, with routes that name the same marker,
/// so a plan read with another generation's routes is visible.
fn accept_plan(
    store: &AlfonsoCoreStore,
    marker: &str,
    policy: Policy,
    outcome: Outcome,
) -> (i64, PreparedPlan) {
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let plan = PreparedPlan::new(marker, &json!({ "marker": marker }))
        .unwrap()
        .with_route_projection(Some(projection(marker)));
    let row = JournalEntry {
        policy: Some(policy),
        original_send_policy: Some(policy),
        ..pending_request()
    };
    let generation = reserve(store, &binding, &plan, row, None);
    assert!(store
        .acknowledge_typed_runner_head_refresh(&binding, generation, ack(outcome, Some(&plan)), 3)
        .unwrap());
    (generation, plan)
}

fn program_plan(store: &AlfonsoCoreStore) -> (i64, String) {
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let followed = store.head_program_plan(&binding).unwrap();
    let marker = followed.plan["marker"].as_str().unwrap().to_owned();
    assert_eq!(followed.identity, marker);
    assert_eq!(
        followed.routes,
        PlanRoutes::Projected(Some(projection(&marker))),
        "the plan and its routes must come from one generation"
    );
    (followed.generation, marker)
}

fn head_with_applied_plan() -> AlfonsoCoreStore {
    let store = store();
    store
        .record_rechecked_runner_head_plan_mode(
            &binding("head", "applied", json!("applied")),
            false,
            1,
            None,
            Some(projection("applied")),
        )
        .unwrap();
    store
}

/// The stored body has its templates replaced by keys, so nobody can compute
/// from it the identity that the runner knows the plan by.
#[test]
fn a_program_plan_names_the_identity_it_was_sent_under() {
    let store = store();
    let mut binding = binding("head", "sent-identity", json!("applied"));
    binding.plan["senders"] = json!([{"kind":"mail","templates":[{"id":"a","text":"Hello"}]}]);
    store
        .record_rechecked_runner_head_plan_mode(&binding, false, 1, None, None)
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    observe_head(&store, baseline(0, Some(0)));
    let followed = store.head_program_plan(&binding).unwrap();
    assert!(followed.plan["senders"][0]["templates"].is_string());
    assert_eq!(followed.identity, "sent-identity");
}

fn observe_head(store: &AlfonsoCoreStore, baseline: Baseline) {
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    observe(store, &binding, baseline);
}

#[test]
fn programs_follow_an_accepted_plan_only_once_the_model_is_told_about_it() {
    for (policy, announced) in [
        (Policy::NotesUntilRebuild, true),
        (Policy::OnPrefixRebuild, false),
        (Policy::OnSystemRebuild, false),
        (Policy::OnHistoryRebuild, false),
        (Policy::OnNextView, false),
        (Policy::Immediately, false),
    ] {
        let store = head_with_applied_plan();
        assert_eq!(program_plan(&store), (0, "applied".into()));
        let (g, _) = accept_plan(&store, "next", policy, Outcome::Accepted);
        let expected = if announced {
            (g, "next".to_owned())
        } else {
            (0, "applied".to_owned())
        };
        assert_eq!(program_plan(&store), expected, "{policy:?}");
        observe_head(&store, baseline(0, Some(g)));
        assert_eq!(program_plan(&store), expected, "{policy:?}");
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        assert_eq!(
            store.applied_head_route_plan(&binding).unwrap().0["marker"],
            "applied",
            "readers that describe the prompt keep the applied plan"
        );
        observe_head(&store, baseline(g, Some(g)));
        assert_eq!(program_plan(&store), (g, "next".into()), "{policy:?}");
    }
}

#[test]
fn programs_keep_the_applied_plan_when_the_pending_one_is_refused_or_fails() {
    for outcome in [Outcome::Refused, Outcome::Superseded, Outcome::Unknown] {
        let store = head_with_applied_plan();
        accept_plan(&store, "next", Policy::NotesUntilRebuild, outcome);
        assert_eq!(program_plan(&store), (0, "applied".into()), "{outcome:?}");
    }

    let store = head_with_applied_plan();
    let (g, _) = accept_plan(&store, "next", Policy::NotesUntilRebuild, Outcome::Accepted);
    let fail = |failure| {
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        let head = store.typed_runner_head("head").unwrap().unwrap();
        let mut next = head.state.clone();
        next.details.pending_failure = failure;
        assert!(store
            .record_typed_runner_head_state(&binding, &head.state, &next, None, 4)
            .unwrap());
    };
    fail(Some(PendingFailure {
        generation: g,
        reason: "restart failed".into(),
        attempts: Some(1),
        last_attempt_ms: None,
        extensions: Default::default(),
    }));
    assert_eq!(program_plan(&store), (0, "applied".into()));
    fail(None);
    assert_eq!(program_plan(&store), (g, "next".into()));

    // A refused newer plan leaves the announced one waiting at the runner.
    accept_plan(
        &store,
        "refused",
        Policy::NotesUntilRebuild,
        Outcome::Refused,
    );
    assert_eq!(program_plan(&store), (g, "next".into()));
}

#[test]
fn programs_keep_an_announced_plan_when_it_moves_to_an_earlier_apply_point() {
    // An expired wait changes only the head state.
    let store = head_with_applied_plan();
    let (g, _) = accept_plan(&store, "next", Policy::NotesUntilRebuild, Outcome::Accepted);
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let head = store.typed_runner_head("head").unwrap().unwrap();
    let mut next = head.state.clone();
    next.details.next_view_policy = Some(NextViewPolicy {
        generation: g,
        policy: Policy::OnNextView,
        state: NextViewState::Accepted,
    });
    next.details.baseline = Some(Baseline {
        pending: Some(Pending {
            generation: g,
            policy: state::PendingPolicy::Known(Policy::OnNextView),
            extensions: Default::default(),
        }),
        ..baseline(0, Some(g))
    });
    assert!(store
        .record_typed_runner_head_state(&binding, &head.state, &next, None, 4)
        .unwrap());
    assert_eq!(program_plan(&store), (g, "next".into()));

    // An escalation replaces the policy in the journal row.
    let row = store.typed_runner_head_journal("head", g).unwrap().unwrap();
    assert!(store
        .amend_typed_runner_head_refresh(
            &binding,
            &row,
            RefreshAmendment::Escalation {
                reply: json!({"generation":g}),
                accepted: true
            }
        )
        .unwrap());
    assert_eq!(program_plan(&store), (g, "next".into()));
}

#[test]
fn an_announced_plan_stays_stored_below_a_newer_one_the_model_has_not_heard_of() {
    let stored = |store: &AlfonsoCoreStore, plan: &PreparedPlan| {
        store.expand_runner_head_plan(plan.key()).unwrap().is_some()
    };
    for apply_newer in [false, true] {
        let store = head_with_applied_plan();
        let accept = |marker, policy| {
            let (g, plan) = accept_plan(&store, marker, policy, Outcome::Accepted);
            observe_head(&store, baseline(0, Some(g)));
            (g, plan)
        };
        let (_, first) = accept("first", Policy::NotesUntilRebuild);
        let (g, announced) = accept("announced", Policy::NotesUntilRebuild);
        assert!(!stored(&store, &first), "only the newest one is needed");
        let (silent_g, silent) = accept("silent", Policy::OnNextView);
        assert_eq!(program_plan(&store), (g, "announced".into()));
        let (newest, _) = accept("newest", Policy::OnNextView);
        assert_eq!(program_plan(&store), (g, "announced".into()));
        assert!(!stored(&store, &silent), "{silent_g} is superseded");

        if apply_newer {
            observe_head(&store, baseline(newest, Some(newest)));
            assert_eq!(program_plan(&store), (newest, "newest".into()));
        } else {
            let (told, _) = accept("told", Policy::NotesUntilRebuild);
            assert_eq!(program_plan(&store), (told, "told".into()));
        }
        assert!(!stored(&store, &announced), "nothing reads it any more");
    }
}
