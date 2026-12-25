use super::*;

// Keep the former per-item projection as an independent compatibility
// oracle: the batched query must preserve both row order and JSON fields.
pub(super) fn legacy_campaign_rows(store: &SharedStore, campaign_id: &str) -> Value {
    let items = store.list_campaign_items(campaign_id).unwrap();
    let legacy = store.list_legacy_campaign_children(campaign_id).unwrap();
    let mut rows = Vec::new();
    for item in items.iter().map(|entry| &entry.item).chain(legacy.iter()) {
        let blocked_on = store
            .deps(&item.id)
            .unwrap()
            .into_iter()
            .filter(|dep| {
                dep.dep_type == prefrontal_core::work_graph::types::WorkItemDepType::Blocks
            })
            .filter(|dep| {
                !store
                    .get_item(&dep.from_id)
                    .unwrap()
                    .is_some_and(|source| source.status == WorkItemStatus::Done)
            })
            .map(|dep| dep.from_id)
            .collect::<Vec<_>>();
        let newest_execution = store.executions(&item.id).unwrap().last().map(|id| {
            let task = store.get_task(id).unwrap();
            let mut execution = json!({
                "id": id,
                "state": task.as_ref().map_or("unbound", |task| task.public_state_token()),
                "finalized": task.as_ref().is_some_and(|task| task.finalized_at.is_some()),
            });
            if let Some(task) = task.as_ref() {
                prefrontal_core_module::add_execution_routing_facts(&mut execution, task);
                if let Some(status) = prefrontal_core_module::execution_idle_status(task, now_ms())
                {
                    execution["idleStatus"] = json!(status);
                }
                if let Some(reason) = task
                    .progress_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .and_then(|progress| progress.pointer("/follow_up_failure/reason").cloned())
                {
                    execution["followUpFailure"] = reason;
                }
            }
            execution
        });
        let mut row = json!({
            "id": item.id, "title": item.title, "status": item.status.as_str(),
            "legacyParentOnly": legacy.iter().any(|child| child.id == item.id),
            "strikeCancelled": store.work_item_strike_cancelled(&item.id).unwrap(),
            "infrastructureFailed": store.work_item_infrastructure_failed(&item.id).unwrap(),
            "failedExecutionRearmable": store.work_item_failed_execution_rearmable(&item.id).unwrap(),
            "blockedOn": blocked_on, "newestExecution": newest_execution,
        });
        if item.status == WorkItemStatus::Done {
            if let Some(settlement) = store.latest_settlement(&item.id).unwrap() {
                if settlement.unscored {
                    row["settledDelivery"] = json!({
                        "unscored": true, "mergedRef": settlement.resolved_merged_ref,
                        "notes": settlement.notes,
                    });
                }
            }
        }
        if blocked_on.is_empty() && item.status == WorkItemStatus::Open {
            if let Some(leaf) = store.spec_verification_leaf(&item.id).unwrap() {
                row["verification"] = json!(leaf.waiting_message());
            }
        }
        rows.push(row);
    }
    json!(rows)
}

#[test]
fn campaign_view_batch_preserves_legacy_rendered_bytes() {
    let (store, path) = fresh_store_with_path("work-campaign-batch.db");
    let campaign_id = "ct_batch_view";
    let verifier_ref = "a".repeat(40);
    let minted = mint_graph_fixture(
        &store,
        &prefrontal_core::work_graph::types::MintGraphInput {
            campaign_id: campaign_id.into(),
            revision: 2,
            rigor: prefrontal_core::work_graph::types::RigorLevel::R2,
            epic_title: "Batched campaign".into(),
            spec_document_ref: "draft.md".into(),
            slices: (1..=4)
                .map(
                    |ordinal| prefrontal_core::work_graph::types::MintSliceInput {
                        title: format!("slice {ordinal}"),
                        acceptance_criteria: vec!["ready".into()],
                        dependencies: if ordinal == 2 { vec![1] } else { vec![] },
                        file_fence: vec![],
                        description: None,
                    },
                )
                .collect(),
        },
    );
    prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign::seed_spec_campaign(
        store.as_ref(),
        &campaign_input(campaign_id),
        now_ms(),
    )
    .unwrap();
    let item = |role: &str| format!("wi:{campaign_id}:2:{role}");
    record_linked_task(&store, &item("s1"), "bg_batch_completed", "completed");
    // Equal timestamps must select by execution ID rather than insertion
    // order. Among non-adopted executions, the IDs below put the error
    // last despite inserting it first.
    record_linked_task(&store, &item("s2"), "bg_batch_error", "error");
    record_linked_task(&store, &item("s2"), "bg_batch_prior", "completed");
    record_linked_task(&store, &item("s2"), "bg_batch_adopted", "completed");
    record_linked_task(&store, &item("s3"), "bg_batch_cancelled", "interrupt");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(&format!(
        "UPDATE work_items SET status='done',merged_ref='abc123' WHERE id='{s1}';
         UPDATE work_items SET merged_ref='{verifier_ref}' WHERE id='{s1v}';
         UPDATE work_items SET status='cancelled' WHERE id='{s3}';
         UPDATE work_item_executions SET created_at=20,
           id=CASE background_task_id
             WHEN 'bg_batch_prior' THEN 'wex_batch_a_prior'
             WHEN 'bg_batch_error' THEN 'wex_batch_z_error'
             ELSE 'wex_batch_zz_adopted' END
           WHERE work_item_id='{s2}';
         UPDATE work_item_executions SET adoption_state='superseded_by_adoption'
           WHERE background_task_id='bg_batch_adopted';
         UPDATE manager_task SET last_error='plan_unavailable: plans_unadvertised',
           finalized_at=30,progress_json='{{\"follow_up_failure\":{{\"reason\":\"provider stopped\"}}}}'
           WHERE background_task_id='bg_batch_error';
         INSERT INTO work_items (id,type,title,status,parent_id,created_at,updated_at)
           VALUES ('wi_batch_legacy','task','Hand attached','open','{epic}',1,1),
             ('wi_batch_nested','task','Nested attachment','open','wi_batch_legacy',2,2),
             ('wi_batch_external','task','Outside dependency','open',NULL,1,1);
          INSERT INTO work_items (id,type,title,status,campaign_id,campaign_revision,campaign_role,created_at,updated_at)
            VALUES ('wi_batch_old','task','Old revision','open','{campaign_id}',1,'s1',1,1);
          INSERT INTO manager_task (background_task_id,task_state,status_snapshot,model_json,routing_json,
                                    progress_json,substrate_run_json,time_created,time_updated)
            VALUES ('bg_batch_wait','running','running','{{\"providerID\":\"fixture\",\"modelID\":\"m\",\"variant\":\"high\"}}',
                    '{{\"decisionID\":\"wait-decision\"}}',
                    '{{\"idleWait\":{{\"since\":1}},\"substrateWait\":{{\"on\":\"restart\",\"since\":1,\"runId\":\"current\"}}}}',
                    '{{\"active_run_id\":\"previous\"}}',1,2);
          INSERT INTO manager_task_run_heartbeat (background_task_id,time_updated,run_observation_json)
            VALUES ('bg_batch_wait',2,'{{\"active_run_id\":\"current\"}}');
          INSERT INTO work_item_executions (id,work_item_id,background_task_id,created_at)
            VALUES ('wie_batch_unbound','{s4}','bg_batch_missing',1),
              ('wie_batch_wait','wi_batch_legacy','bg_batch_wait',1);
         INSERT INTO work_item_deps (id,from_id,to_id,type,created_at)
           VALUES ('wid_batch_external','wi_batch_external','{s2}','blocks',1),
             ('wid_batch_missing','wi_batch_missing','{s2}','blocks',2),
             ('wid_batch_validates','wi_batch_external','{s4}','validates',1);
         INSERT INTO work_dispatch_intent
           (intent_id,item_id,campaign_id,campaign_revision,bg_task_id,launch_payload_json,launch_payload_hash,state,failure_reason,created_at,ordinal)
           VALUES ('wdi_batch_failed','{s2}','{campaign_id}',2,'bg_batch_error','{{}}','h','launched',NULL,10,2),
             ('wdi_batch_retired','{s2}','{campaign_id}',2,'bg_batch_prior','{{}}','h','failed',NULL,9,1),
             ('wdi_batch_strike','{s3}','{campaign_id}',2,'bg_batch_cancelled','{{}}','h','failed',NULL,10,1);
         UPDATE work_dispatch_intent SET superseded_at=10 WHERE intent_id='wdi_batch_retired';
         INSERT INTO work_settlement_saga
           (operation_id,idempotency_key,item_id,expected_state_version,state_version,phase,outcome,
            resolved_merged_ref,provenance_ref,affected_items_json,created_at,updated_at,unscored,notes)
           VALUES ('wss_batch_old','batch_old','{s1}',0,1,'settled','settled','old','p','[]',10,10,0,'scored'),
             ('wss_batch_latest','batch_latest','{s1}',0,2,'settled','settled','abc123','p','[]',10,10,1,'owner accepted');",
        s1=item("s1"), s1v=item("s1v"), s2=item("s2"), s3=item("s3"), s4=item("s4"), epic=minted.epic_id,
    )).unwrap();
    let view = dispatch("campaign_view", json!({"id": campaign_id}), &store).unwrap();
    let mut old_view = view.clone();
    old_view["rows"] = legacy_campaign_rows(&store, campaign_id);
    let row_differences = view["rows"]
        .as_array()
        .unwrap()
        .iter()
        .zip(old_view["rows"].as_array().unwrap())
        .enumerate()
        .filter(|(_, (batched, legacy))| batched != legacy)
        .map(|(index, (batched, legacy))| {
            format!(
                "row {index}:\nbatched: {}\nlegacy: {}",
                serde_json::to_string_pretty(batched).unwrap(),
                serde_json::to_string_pretty(legacy).unwrap(),
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(
        serde_json::to_vec(&view).unwrap(),
        serde_json::to_vec(&old_view).unwrap(),
        "decoded JSON differences:\n{row_differences}"
    );
    let rows = view["rows"].as_array().unwrap();
    let row = |id: &str| rows.iter().find(|row| row["id"] == id).unwrap();
    assert_eq!(row(&item("s2"))["failedExecutionRearmable"], true);
    assert_eq!(row(&item("s2"))["infrastructureFailed"], true);
    assert_eq!(row(&item("s2"))["newestExecution"]["id"], "bg_batch_error");
    assert_eq!(row(&item("s3"))["strikeCancelled"], true);
    // Compact lists defer the owner's stamp instructions to campaign show.
    let verification = format!(
        "verify leaf {} needs work(action=\"stamp\", id=\"{}\", merged_ref=\"{verifier_ref}\")",
        item("s1v"),
        item("s1v")
    );
    assert!(row(&item("s1v"))["verification"]
        .as_str()
        .unwrap()
        .contains(&verification));
    assert_eq!(row("wi_batch_legacy")["failedExecutionRearmable"], false);
    let waiting = &row("wi_batch_legacy")["newestExecution"];
    assert_eq!(waiting["id"], "bg_batch_wait");
    assert_eq!(waiting["routing"]["decisionID"], "wait-decision");
    assert_eq!(waiting["variant"], "high");
    // The heartbeat's current run owns the wait, so the stale idle marker is hidden.
    assert!(waiting.get("idleStatus").is_none());
    assert_eq!(row("wi_batch_nested")["legacyParentOnly"], true);
    assert_eq!(row(&item("s4"))["newestExecution"]["state"], "unbound");
    assert_eq!(
        row(&item("s1"))["settledDelivery"]["notes"],
        "owner accepted"
    );
    assert!(!rows.iter().any(|row| row["id"] == "wi_batch_old"));
    // Campaign show and list both use work.render_show.
    for action in ["show", "list"] {
        let render = |value: &Value| {
            prefrontal_core_module::work_view_render::dispatch(
                "work.render_show",
                &json!({"value": value, "now_ms": 100}),
            )
            .unwrap()["rendered_text"]
                .as_str()
                .unwrap()
                .as_bytes()
                .to_vec()
        };
        let rendered = render(&view);
        assert!(String::from_utf8_lossy(&rendered).contains("slice 2"));
        assert!(String::from_utf8_lossy(&rendered).contains(&verification));
        assert_eq!(rendered, render(&old_view), "campaign {action}");
    }
}
