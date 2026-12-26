/// Three reviewers of an audit in fanout, seated the way routing's public panels
/// are: no stored spares, and the panel's record in the round.
async fn seat_public_panel(
    rt: &Arc<ManagerRuntime>,
    recorder: &FakeRouteCooldownRecorder,
    id: &str,
) {
    rt.campaign.consult.use_manual_drives_for_test();
    let snapshot = seed_panel_snapshot(rt, id, "AUDIT", 3);
    let mut panel = selected_panel(3, None);
    for (slot, member) in panel.members.iter_mut().enumerate() {
        member.prompt_params = json!({"panel_id":"panel", "panel_slot":slot});
    }
    panel.policy = Some(json!({"size":3, "width":3, "routing_v1_panel":{
        "request":{"class":"audit"}, "answer":{"panel_id":"panel"}, "history":[],
        "project_id":null, "exclude_providers":[],
    }}));
    *recorder.panel_select_result.lock().unwrap() = Some(Ok(panel));
    assert!(rt
        .campaign
        .select_and_enter_fanout(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap());
    drive_public_panel(rt, id).await;
}

async fn drive_public_panel(rt: &Arc<ManagerRuntime>, id: &str) {
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    rt.campaign
        .drive_consult_fanout(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap();
}

/// End the running attempt of each slot with `error`.
fn fail_public_seats(rt: &ManagerRuntime, id: &str, slots: &[usize], error: &Value) {
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    for attempt in policy_width_live_fanout(&snapshot) {
        if slots.contains(&member_slot(&attempt.subject_key).unwrap()) {
            conn.execute(
                "UPDATE llm_attempt SET state='failed',error_json=?2 WHERE attempt_id=?1",
                rusqlite::params![attempt.attempt_id, error.to_string()],
            )
            .unwrap();
        }
    }
}

fn replaced_by(record: &Value) -> Vec<String> {
    record["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| {
            step["seat"]["answer"]["decision_id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

#[tokio::test]
async fn every_replacement_of_a_panel_reaches_routing_in_one_pass_and_after_a_restart() {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    let id = "ct-panel-record";
    seat_public_panel(&rt, &recorder, id).await;

    *recorder.panel_replace_routes.lock().unwrap() =
        ["mock/next-0", "mock/next-1"].map(String::from).into();
    // Neither model has a lower effort left to try.
    let exhausted =
        json!({"code":"output_exhausted_without_answer", "recovery":{"action":"reseat"}});
    fail_public_seats(&rt, id, &[0, 1], &exhausted);
    drive_public_panel(&rt, id).await;
    assert_eq!(*recorder.panel_replace_calls.lock().unwrap(), [0, 1]);
    let asked = recorder
        .panel_replace_records
        .lock()
        .unwrap()
        .iter()
        .map(replaced_by)
        .collect::<Vec<_>>();
    assert_eq!(asked, [vec![], vec!["replacement:mock/next-0".to_owned()]]);

    // Each seat stores its own answer only, and the round alone stores the record.
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    for attempt in &snapshot.attempts {
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap();
        assert!(
            context["member"]["promptParams"]
                .get("panel_record")
                .is_none(),
            "{context}"
        );
        assert_eq!(
            context["consumer"],
            prefrontal_core::module_name!(".athena")
        );
        assert_eq!(
            context["member"]["promptParams"]["panel_replacement"]["seat"]["answer"]["decision_id"]
                .is_string(),
            context["replaces_subject"].is_string(),
            "{context}"
        );
    }

    let (restarted, recorder) = restarted_spare_runtime(&rt);
    restarted.campaign.consult.use_manual_drives_for_test();
    *recorder.panel_replace_routes.lock().unwrap() = [String::from("mock/next-2")].into();
    fail_public_seats(&restarted, id, &[2], &json!({"code":"provider_refused"}));
    drive_public_panel(&restarted, id).await;
    assert_eq!(*recorder.panel_replace_calls.lock().unwrap(), [2]);
    assert_eq!(
        replaced_by(&recorder.panel_replace_records.lock().unwrap()[0]),
        ["replacement:mock/next-0", "replacement:mock/next-1"]
    );

    // The next pass moves all three into the round's record.
    drive_public_panel(&restarted, id).await;
    assert_eq!(
        replaced_by(&policy_width_meta(&restarted, id)["routing_v1_panel"]),
        [
            "replacement:mock/next-0",
            "replacement:mock/next-1",
            "replacement:mock/next-2"
        ]
    );
    assert!(!policy_width_round_zero(&restarted, id)
        .panel_json
        .contains("panel_replacement"));
}
