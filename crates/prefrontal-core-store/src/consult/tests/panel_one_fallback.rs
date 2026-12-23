use super::*;

#[test]
fn fanout_skips_equal_panel_watermark_and_advances_changed_watermark() {
    let db = TestDb::new("fanout-watermark-equality");
    let store = db.open();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE panel_updates (consult_id TEXT NOT NULL);
         CREATE TRIGGER count_panel_update AFTER UPDATE ON panel_round
         BEGIN INSERT INTO panel_updates VALUES (NEW.consult_id); END;",
            )
        })
        .unwrap();
    for (id, latest_seq, expected_writes) in [("same", 2, 0), ("changed", 3, 1)] {
        let consult = create(&store, id, 1);
        store
            .with_conn(|conn| {
                conn.execute(
            "UPDATE consult SET phase='gather',round=-1,next_unit_seq=2 WHERE consult_id=?1", [id],
        )
            })
            .unwrap();
        let panel = PanelRoundInput {
            consult_id: id.into(),
            round: 0,
            panel_json: "[]".into(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "preselected".into(),
            shortfall_json: None,
            selection_meta_json: None,
        };
        assert!(matches!(
            store
                .record_panel_selection(ConsultPhase::Gather, consult.phase_epoch, &panel, 2)
                .unwrap(),
            FenceOutcome::Applied(true)
        ));
        if latest_seq != 2 {
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE consult SET next_unit_seq=?2 WHERE consult_id=?1",
                        params![id, latest_seq],
                    )
                })
                .unwrap();
        }
        assert!(matches!(
            store
                .enter_fanout(ConsultPhase::Gather, consult.phase_epoch, &panel, 3)
                .unwrap(),
            ConsultCasOutcome::Applied { .. }
        ));
        assert_eq!(
            store.list_panel_rounds(id).unwrap()[0].evidence_watermark,
            latest_seq - 1
        );
        let writes = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM panel_updates WHERE consult_id=?1",
                    [id],
                    |r| r.get::<_, i64>(0),
                )
            })
            .unwrap();
        assert_eq!(writes, expected_writes, "panel writes for {id}");
    }
}

#[test]
fn classify_failure_executes_qualified_fallback() {
    let db = TestDb::new("panel-one");
    let store = db.open();
    create(&store, "ct-panel-one", 1);
    let classify = attempt(
        "panel-classify",
        "ct-panel-one",
        ConsultPhase::Classify,
        -1,
        "",
        1,
        0,
    );
    store.prepare_llm_attempt(&classify, 2).unwrap();
    send(&store, "panel-classify", 3);
    store
        .record_classify_result(
            "panel-classify",
            None,
            Some("{\"code\":\"invalid_json\"}"),
            true,
            4,
        )
        .unwrap();
    let classified = store.get_consult_snapshot("ct-panel-one").unwrap().unwrap();
    let plan_view = classified.plan_view.as_ref().unwrap();
    assert_eq!(
        plan_view.requested_plan(),
        &serde_json::from_str::<Value>(CONSERVATIVE_REQUESTED_PLAN_JSON).unwrap()
    );
    assert!(
        plan_view.executed_plan().is_none(),
        "the module must qualify the configured requested default before execution"
    );
    assert!(plan_view.classifier_default_applied());
    let qualified = serde_json::json!({"requestedPlan": plan_view.requested_plan(), "executedPlan": {"schema":1,"class":"EVALUATE","evidence_mode":"shared","execution_mode":"vocabulary-restricted","panel_spec":{"size":1,"iq_floor":60,"diversity":"none","class":"EVALUATE"},"gather":true},"clamps":["panel_size:3->1"],"requestedPanelOfOne":false});
    store
        .record_executable_plan(
            "ct-panel-one",
            classified.consult.phase_epoch,
            &qualified.to_string(),
            4,
        )
        .unwrap();
    store
        .transition_consult(
            "ct-panel-one",
            ConsultPhase::Classify,
            classified.consult.phase_epoch,
            ConsultPhase::Gather,
            -1,
            5,
        )
        .unwrap();
    let gather = store.get_consult("ct-panel-one").unwrap().unwrap();
    store
        .enter_fanout(
            ConsultPhase::Gather,
            gather.phase_epoch,
            &PanelRoundInput {
                consult_id: "ct-panel-one".into(),
                round: 0,
                panel_json: "[{\"routeKey\":\"openai/model\",\"promptParams\":{}}]".into(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "decision-1".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            6,
        )
        .unwrap();
    let member = attempt(
        "panel-member",
        "ct-panel-one",
        ConsultPhase::Fanout,
        0,
        "slot0:openai/model",
        1,
        0,
    );
    store.prepare_llm_attempt(&member, 7).unwrap();
    send(&store, "panel-member", 8);
    store
        .record_member_verdict(
            "panel-member",
            "slot0:openai/model",
            "{\"verdict_status\":\"final\",\"claims\":[],\"narrative\":\"ok\"}",
            "{}",
            9,
        )
        .unwrap();
    let fanout = store.get_consult("ct-panel-one").unwrap().unwrap();
    store
        .transition_consult(
            "ct-panel-one",
            ConsultPhase::Fanout,
            fanout.phase_epoch,
            ConsultPhase::Synthesize,
            -1,
            10,
        )
        .unwrap();
    let synth = store.get_consult("ct-panel-one").unwrap().unwrap();
    let first = store
        .record_passthrough_synthesis(
            "ct-panel-one",
            synth.phase_epoch,
            "panel-member",
            "{\"result\":\"ok\"}",
            11,
        )
        .unwrap();
    let replay = store
        .record_passthrough_synthesis(
            "ct-panel-one",
            synth.phase_epoch,
            "panel-member",
            "{\"result\":\"ok\"}",
            12,
        )
        .unwrap();
    assert_eq!(first, replay);
    assert!(store
        .get_consult_snapshot("ct-panel-one")
        .unwrap()
        .unwrap()
        .synthesis_result
        .is_some());
}
