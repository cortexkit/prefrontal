//! `work show` for spec campaigns: which review artifacts and folded spec files it names.

use super::*;

#[tokio::test]
async fn work_show_restores_only_the_latest_stored_spec_fold_in_an_approved_folder() {
    use prefrontal_base::task_lifecycle::launch_admission::tests::FixtureRootAuthority;
    let (store, database_path) = fresh_store_with_path("work-campaign-fold-backfill");
    let caller = database_path.with_extension("caller");
    std::fs::create_dir_all(&caller).unwrap();
    let id = "ct_00000000-0000-4000-8000-00000000010b";
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(id),
        now_ms(),
    )
    .unwrap();

    let conn = rusqlite::Connection::open(&database_path).unwrap();
    conn.execute(
        "UPDATE consult SET caller_directory=?1, phase='merge', round=3, consult_kind='spec',
            caller_project_id='original-project',caller_project_id_provisional=0 WHERE consult_id=?2",
        rusqlite::params![caller.to_string_lossy(), id],
    ).unwrap();
    let folded_body = "é".repeat(49_812);
    conn.execute(
        "UPDATE campaign SET phase='merge', round_cursor=3, spec_document_json=?1 WHERE campaign_id=?2",
        rusqlite::params![json!({"schema": 1, "sections": {"constraints": folded_body, "chair rulings (refire)": "R1. Keep the constraints."}}).to_string(), id],
    ).unwrap();
    for round in [1, 2] {
        conn.execute(
            "INSERT INTO spec_round (campaign_id, round, finding_counts_json, findings_json, accepted_sections_json, validation_json, aggregator_json, created_at)
             VALUES (?1, ?2, '{}', '[]', '{}', '{}', '{}', ?3)",
            rusqlite::params![id, round, now_ms()],
        ).unwrap();
    }
    drop(conn);

    let outputs = caller.join(format!(".cortexkit/prefrontal/task-outputs/consult-{id}"));
    let old = outputs.join("round-1-spec.md");
    let current = outputs.join("round-2-spec.md");
    std::fs::create_dir_all(&outputs).unwrap();
    std::fs::write(&old, "The previous fold").unwrap();
    assert!(!current.exists());
    let runtime = crate::ManagerRuntime::new_with_sqlite_path(
        store.clone(),
        database_path.with_extension("nats"),
        database_path.clone(),
        caller.clone(),
    );
    runtime
        .core_ctx
        .projects_consumer
        .store(std::sync::Arc::new(FixtureRootAuthority(
            "original-project".into(),
            Some(true),
        )));

    for delivery in [None, Some("full")] {
        let view = checked_campaign_view(&json!({"id": id}), &runtime, None)
            .await
            .unwrap();
        let mut input = json!({"value": view, "now_ms": now_ms()});
        if let Some(delivery) = delivery {
            input["delivery"] = json!(delivery);
        }
        let rendered = prefrontal_core_module::work_view_render::dispatch(
            prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
            &input,
        )
        .unwrap();
        let text = rendered["rendered_text"].as_str().unwrap();
        assert!(
            text.lines()
                .any(|line| line == "fold: 99,624 of 100,000 bytes"),
            "{text}"
        );
        assert!(
            text.contains(current.canonicalize().unwrap().to_string_lossy().as_ref()),
            "{text}"
        );
        assert!(!text.contains("round-1-spec.md"), "{text}");
        assert!(!text.contains(folded_body.as_str()), "{text}");
        if delivery.is_none() {
            assert!(std::fs::read_to_string(&current)
                .unwrap()
                .contains(folded_body.as_str()));
            std::fs::write(&current, "Already published").unwrap();
        }
    }
    assert_eq!(
        std::fs::read_to_string(&current).unwrap(),
        "Already published"
    );

    let moved = caller.with_extension("moved");
    std::fs::rename(&caller, &moved).unwrap();
    std::fs::create_dir(&caller).unwrap();
    runtime
        .core_ctx
        .projects_consumer
        .store(std::sync::Arc::new(FixtureRootAuthority(
            "replacement-project".into(),
            Some(true),
        )));
    let view = checked_campaign_view(&json!({"id": id}), &runtime, None)
        .await
        .unwrap();
    assert!(!caller.join(".cortexkit").exists());
    let private = view["campaign"]["reviewArtifacts"][0].as_str().unwrap();
    assert!(Path::new(private)
        .starts_with(prefrontal_campaign::consult::runtime::default_task_output_directory()));
    assert!(std::fs::read_to_string(private)
        .unwrap()
        .contains(&folded_body));
    std::fs::remove_file(private).unwrap();
}

#[test]
fn parked_campaign_view_names_existing_review_artifacts_and_running_view_stays_unchanged() {
    let (store, database_path) = fresh_store_with_path("work-campaign-review-artifacts");
    let project_root = database_path.with_extension("project");
    std::fs::create_dir_all(&project_root).unwrap();
    let with_report = "ct_00000000-0000-4000-8000-000000000108";
    let parked_empty = "ct_00000000-0000-4000-8000-000000000109";
    let running = "ct_00000000-0000-4000-8000-00000000010a";
    for id in [with_report, parked_empty, running] {
        prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(store.as_ref(), &campaign_input(id), now_ms())
            .unwrap();
    }

    let connection = rusqlite::Connection::open(&database_path).unwrap();
    connection
        .execute(
            "UPDATE consult SET caller_directory=?1, phase='fanout', consult_kind='spec'",
            [project_root.to_string_lossy().as_ref()],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE campaign SET phase='fanout', holding_reason='escalation_parked'
             WHERE campaign_id IN (?1, ?2)",
            rusqlite::params![with_report, parked_empty],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE campaign SET phase='fanout', holding_reason=NULL WHERE campaign_id=?1",
            [running],
        )
        .unwrap();

    let task_outputs = project_root.join(".cortexkit/prefrontal/task-outputs");
    let campaign_outputs = task_outputs.join(format!("consult-{with_report}"));
    std::fs::create_dir_all(&campaign_outputs).unwrap();
    let old_report = campaign_outputs.join("owner-loop-round-1.md");
    let latest_report = campaign_outputs.join("owner-loop-round-2.md");
    let old_fold = campaign_outputs.join("owner-loop-round-1-fold-sections.md");
    let latest_fold = campaign_outputs.join("owner-loop-round-2-fold-sections.md");
    let fold_candidate = campaign_outputs.join("fold-candidate-over-budget.md");
    let ruling_application = campaign_outputs.join("ruling-application.md");
    let failure_report = task_outputs.join(format!("consult-{with_report}.md"));
    let draft = project_root.join("spec.md");
    for (path, body) in [
        (&old_report, "old findings"),
        (&latest_report, "## Slice-plan rejection\nlatest findings"),
        (&old_fold, "old fold"),
        (&latest_fold, "latest fold"),
        (&fold_candidate, "over-budget fold"),
        (&ruling_application, "ruling report"),
        (&failure_report, "spec findings"),
        (&draft, "current draft"),
    ] {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, body).unwrap();
    }
    connection
        .execute(
            "UPDATE campaign SET spec_draft_path=?1 WHERE campaign_id=?2",
            rusqlite::params![draft.to_string_lossy(), with_report],
        )
        .unwrap();
    drop(connection);

    let view_for = |id: &str| campaign_view_for_id(id.into(), &store, Some(&task_outputs)).unwrap();
    let view = view_for(with_report);
    assert_eq!(view["campaign"]["phase"], "escalation_parked");
    let absolute = |path: &Path| path.canonicalize().unwrap().to_string_lossy().into_owned();
    let expected = vec![
        absolute(&latest_report),
        absolute(&latest_fold),
        absolute(&fold_candidate),
        absolute(&ruling_application),
        absolute(&failure_report),
        absolute(&draft),
    ];
    assert_eq!(view["campaign"]["reviewArtifacts"], json!(expected));
    assert!(!view["campaign"]["reviewArtifacts"]
        .to_string()
        .contains("owner-loop-round-1"));

    let show = prefrontal_core_module::work_view_render::dispatch(
        prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
        &json!({"value": view.clone(), "now_ms": now_ms()}),
    )
    .unwrap()["rendered_text"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(show.contains(&absolute(&latest_report)), "{show}");

    let no_artifacts = view_for(parked_empty);
    assert_eq!(no_artifacts["campaign"]["reviewArtifacts"], json!([]));
    let list = prefrontal_core_module::work_view_render::dispatch(
        prefrontal_core_module::work_view_render::OP_RENDER_SCOPED_LIST,
        &json!({"value": no_artifacts, "now_ms": now_ms()}),
    )
    .unwrap()["rendered_text"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(list.contains("review artifacts: none exist yet"), "{list}");

    let running_view = view_for(running);
    assert!(running_view["campaign"].get("reviewArtifacts").is_none());
    let running_show = prefrontal_core_module::work_view_render::dispatch(
        prefrontal_core_module::work_view_render::OP_RENDER_SHOW,
        &json!({"value": running_view, "now_ms": now_ms()}),
    )
    .unwrap()["rendered_text"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        running_show,
        format!("{running} · fanout · round -1\nno slices yet\nevidence.include: none, from fire; includeEntries unknown, includedFiles 0")
    );

    let _ = std::fs::remove_dir_all(&project_root);
    let _ = std::fs::remove_file(&database_path);
}
