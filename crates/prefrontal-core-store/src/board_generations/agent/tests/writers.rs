use super::*;
use prefrontal_core::{
    ask::{store::AskStore, types::RecordAskInput},
    harness::{
        CreateHarnessInstanceInput, HarnessAdapterClass, HarnessLifecycleStore, HarnessOwnership,
        HarnessSessionScope, LifecycleHarness, LifecycleOperationKind, RecordPortIntentInput,
    },
    manager::{ManagerTaskStore, RecordTaskInput},
    work_graph::types::{MintGraphInput, MintSliceInput, RigorLevel},
};

#[test]
fn old_candidates_are_pruned_by_activity_clock() {
    let store = fixture();
    let assert_idle_prune = |cutoff| {
        let before = store.writer_access_call_count();
        assert_eq!(store.prune_primary_session_evidence(cutoff).unwrap(), 0);
        assert_eq!(store.writer_access_call_count(), before);
    };
    assert_idle_prune(200);
    let identity =
        crate::ProjectIdentitySnapshot::new("/repo", "fixture-project", false, None).unwrap();
    for (session, activity) in [("ses_old", 100), ("ses_new", 200)] {
        store
            .upsert_primary_session_evidence_with_project_identity(
                session, "/repo", &identity, activity,
            )
            .unwrap();
    }
    assert_idle_prune(100);
    assert_eq!(store.prune_primary_session_evidence(200).unwrap(), 1);
    assert_idle_prune(200);
    let rows = store.list_primary_session_evidence().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].session_id, "ses_new");
}

#[test]
fn primary_evidence_and_harness_writers_publish_for_a_head_without_a_board() {
    let store = fixture();
    let session = "Head";
    let owner = make_agent(&store, session, AgentRole::Head);
    let since = store.board_change_snapshot().unwrap().0;
    let identity =
        crate::ProjectIdentitySnapshot::new("/first", "fixture-project", false, None).unwrap();
    store
        .upsert_primary_session_evidence_with_project_identity(session, "/first", &identity, 10)
        .unwrap();
    changed(&store, since, &[&owner]);
    store.touch_primary_session_activity(session, 12).unwrap();
    assert_eq!(store.board_change_snapshot().unwrap().0, since + 1);
    assert_eq!(store.prune_primary_session_evidence(15).unwrap(), 1);
    changed(&store, since + 1, &[&owner]);

    let since = since + 2;
    let machine = store.ensure_local_machine_binding().unwrap();
    store
        .create_harness_instance(&CreateHarnessInstanceInput {
            instance_id: "head-instance".into(),
            harness: LifecycleHarness::Opencode,
            adapter_class: HarnessAdapterClass::TcpServer,
            ownership: HarnessOwnership::Owned,
            machine_id: machine.machine_id,
            work_directory: "/head".into(),
            session_scope: Some(HarnessSessionScope {
                session_id: session.into(),
                directory_ref: "/head".into(),
            }),
            cooldown_key: None,
            created_at_ms: 20,
        })
        .unwrap();
    changed(&store, since, &[&owner]);
    store
        .record_port_intent(&RecordPortIntentInput {
            instance_id: "head-instance".into(),
            expected_generation: 0,
            operation_id: "spawn-head".into(),
            operation_kind: LifecycleOperationKind::Spawn,
            port: 42_042,
            recorded_at_ms: 21,
        })
        .unwrap();
    changed(&store, since + 1, &[&owner]);
    store
        .with_read(|conn| {
            assert!(!conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM board WHERE agent=?1)",
                [&owner],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn permission_notice_release_and_close_each_publish_for_a_waiter() {
    let store = fixture();
    let owner = make_agent(&store, "Head", AgentRole::Head);
    let id = "acc_permission";
    write(&store, |tx| {
        add_board(tx, &owner, Some(&format!("ask:{id}")))
    });
    let input: RecordAskInput = serde_json::from_value(serde_json::json!({
        "requestID": id, "recipientKind": "parent_session", "askerSessionID": "worker",
        "parentSessionID": "Head", "taskID": "task", "question": "Allow?",
        "blocking": true, "askedAt": 1,
    }))
    .unwrap();
    let since = store.board_change_snapshot().unwrap().0;
    let result = store
        .record_tool_permission_notice(id, "head_ask", "{}", Some(&input), None, &[], 1)
        .unwrap();
    assert_eq!(
        result,
        crate::tool_permission::ToolPermissionNoticeReceipt::Recorded
    );
    changed(&store, since, &[&owner]);
    assert!(store.release_tool_permission_wait("task", id).unwrap());
    changed(&store, since + 1, &[&owner]);
    store.close_tool_permission_wait(id, 3).unwrap();
    changed(&store, since + 2, &[&owner]);

    let since = since + 3;
    let id = "acc_task_pending";
    write(&store, |tx| {
        tx.execute("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,task_id) VALUES(?1,'user','worker','Allow?',10,'task')", [id])?;
        tx.execute(
            "UPDATE board_item SET wait_ref=?1 WHERE agent=?2",
            params![format!("ask:{id}"), owner],
        )?;
        Ok(())
    });
    assert_eq!(
        store
            .mark_pending_canceled_for_task("task", 11)
            .unwrap()
            .len(),
        1
    );
    changed(&store, since + 1, &[&owner]);
}

#[test]
fn work_fence_writer_publishes_for_subscribers() {
    let store = fixture_with(|descriptor| crate::open_cut_migrated_for_tests(descriptor));
    let owner = "ag_owner";
    write(&store, |tx| {
        tx.execute("INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
                    VALUES(?1,?1,1,1,'fixture','[]','head',?1,1,1,1,'{}')", [owner])?;
        Ok(())
    });
    let work = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "work"))
        .unwrap()
        .id;
    write(&store, |tx| {
        add_board(tx, &owner, Some(&format!("work:{work}")))
    });
    let since = store.board_change_snapshot().unwrap().0;
    assert!(store
        .set_standalone_file_fence(&work, &["src/lib.rs".into()])
        .unwrap());
    changed(&store, since, &[&owner]);
}

#[test]
fn unchanged_operator_launch_model_pin_does_not_publish_board_changes() {
    let store = fixture();
    let session = "Head";
    let owner = make_agent(&store, session, AgentRole::Head);
    let task = RecordTaskInput {
        background_task_id: "bg_pin".into(),
        parent_session_id: Some(session.into()),
        routing_json: Some("{}".into()),
        status_snapshot: "pending".into(),
        ..Default::default()
    };
    let mut item = CreateWorkItemInput::new(WorkItemType::Task, "pin test");
    item.id = Some("wi_pin".into());
    store
        .record_task_with_operator_launch_item(&task, Some("wi_pin"), Some(&item), "pin-key", 10)
        .unwrap();
    write(&store, |tx| add_board(tx, &owner, Some("work:wi_pin")));

    let feed = store.change_feed();
    let assert_pin = |pin: Option<&str>, publishes| {
        let board_before = store.board_change_snapshot().unwrap();
        let feed_before = feed.current_seq();
        let wake = feed.subscribe(Some(&["board_owner_generation"]));
        store.retain_operator_launch_model_pin("bg_pin").unwrap();
        let work = store.get_item("wi_pin").unwrap().unwrap();
        assert_eq!(work.model_pin.as_deref(), pin);
        if publishes {
            changed(&store, board_before.0, &[&owner]);
            assert!(wake.take().is_some());
        } else {
            assert_eq!(store.board_change_snapshot().unwrap(), board_before);
            assert_eq!(feed.current_seq(), feed_before);
            assert!(wake.take().is_none());
        }
    };
    let set_launch_routing = |routing| {
        write(&store, |tx| {
            tx.execute(
                "UPDATE manager_task SET routing_json=?1 WHERE background_task_id='bg_pin'",
                [routing],
            )?;
            Ok(())
        });
    };
    assert_pin(None, false);
    set_launch_routing(r#"{"modelPin":"openai/gpt-5.5:high"}"#);
    assert_pin(Some("openai/gpt-5.5:high"), true);
    assert_pin(Some("openai/gpt-5.5:high"), false);
    set_launch_routing("{}");
    assert_pin(None, true);
}

#[test]
fn consult_mint_and_sidekick_writers_notify_existing_waiters() {
    let store = fixture();
    let session = "Head";
    let owner = make_agent(&store, session, AgentRole::Head);
    let campaign = "ct_writer";
    let sidekick = "sk_0123456789abcdef0123456789abcdef";
    let identity =
        crate::ProjectIdentitySnapshot::new("/writer", "fixture-project", false, None).unwrap();
    store
        .upsert_primary_session_evidence_with_project_identity(session, "/writer", &identity, 10)
        .unwrap();
    write(&store, |tx| {
        tx.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,round,phase_epoch,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES(?1,'verdict','primary','/writer','{}','{}','gather',0,0,1,1,'/writer','fixture-project',0)", [campaign])?;
        add_board(tx, &owner, Some(&format!("consult:{campaign}")))
    });
    let since = store.board_change_snapshot().unwrap().0;
    store
        .defer_consult_routing(campaign, Some("{}"), Some(20))
        .unwrap();
    changed(&store, since, &[&owner]);
    store
        .mint_graph(&MintGraphInput {
            campaign_id: campaign.into(),
            revision: 1,
            rigor: RigorLevel::R2,
            epic_title: "A graph".into(),
            spec_document_ref: "plan.md".into(),
            slices: vec![MintSliceInput {
                title: "Slice".into(),
                acceptance_criteria: vec!["Done".into()],
                dependencies: vec![],
                file_fence: vec!["src/".into()],
                description: None,
            }],
        })
        .unwrap();
    changed(&store, since + 1, &[&owner]);
    write(&store, |tx| {
        tx.execute(
            "UPDATE board_item SET wait_ref=?1 WHERE agent=?2",
            params![format!("work:{sidekick}"), owner],
        )?;
        Ok(())
    });
    write(&store, |tx| {
        tx.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at) VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode',?1,?2,10,10)", params![owner,session])?;
        Ok(())
    });
    let before_open = store.board_change_snapshot().unwrap().0;
    store
        .open_sidekick_item(sidekick, session, None, 30)
        .unwrap()
        .unwrap();
    changed(&store, before_open, &[&owner]);
    let before_cancel = store.board_change_snapshot().unwrap().0;
    assert!(store.cancel_sidekick_item(sidekick, 40).unwrap());
    changed(&store, before_cancel, &[&owner]);
}

#[test]
fn changing_head_session_and_managing_it_replace_session_subscriptions() {
    let store = fixture();
    let owner = make_agent(&store, "Old head", AgentRole::Head);
    let old = store
        .get_agent_row(&owner)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let new = AgentResidence {
        address_json: serde_json::json!({"server":"server","session":"New head","version":1})
            .to_string(),
        epoch: old.epoch + 1,
        ..old.clone()
    };
    let before = store.board_change_snapshot().unwrap().0;
    store
        .set_runner_head_residence(&owner, Some(&old), &new, 21)
        .unwrap();
    changed(&store, before, &[&owner]);
    let head_session = || {
        store
            .with_read(|c| {
                c.query_row(
        "SELECT object_key FROM board_dependency WHERE owner=?1 AND kind='head_session'",
        [&owner], |r| r.get::<_, String>(0),
    ).optional()
            })
            .unwrap()
    };
    assert_eq!(head_session().as_deref(), Some("New head"));
    write(&store, |tx| {
        tx.execute("INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated) VALUES('bg_manage','New head','pending',1,1)", [])?;
        Ok(())
    });
    changed(&store, before + 1, &[&owner]);
    assert_eq!(head_session(), None);
    write(&store, |tx| {
        tx.execute("UPDATE manager_task SET session_id='somewhere-else' WHERE background_task_id='bg_manage'", [])?;
        Ok(())
    });
    changed(&store, before + 2, &[&owner]);
    assert_eq!(head_session().as_deref(), Some("New head"));

    let neighbor = make_agent(&store, "Neighbor", AgentRole::Head);
    let before = store.board_change_snapshot().unwrap().0;
    write(&store, |tx| {
        tx.execute(
            "UPDATE agent SET residence_address_json=?1 WHERE agent_id=?2",
            params![new.address_json, neighbor],
        )?;
        Ok(())
    });
    changed(&store, before, &[&owner, &neighbor]);
    assert_eq!(head_session(), None);
    write(&store, |tx| {
        tx.execute(
            "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=22 WHERE agent_id=?1",
            [&owner],
        )?;
        Ok(())
    });
    changed(&store, before + 1, &[&owner, &neighbor]);
    assert_eq!(head_session(), None);
}

#[test]
fn peer_prune_review_delete_and_artifact_release_flush_waiter_changes() {
    use crate::artifact::{ArtifactKind, CreateArtifact};

    let store = fixture();
    let owner = make_agent(&store, "Head", AgentRole::Head);
    let artifact = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: owner.clone(),
            project_id: None,
            title: "Link".into(),
            mime: "text/uri-list".into(),
            kind: ArtifactKind::Link,
            sealed: true,
            digest: None,
            byte_count: None,
            url: Some("https://example.test/link".into()),
            source_path: None,
            staged_from: None,
            declared_size: None,
            created_at: 1,
            sealed_at: None,
        })
        .unwrap();
    let (message, ask, review) = ("pm_legacy", "ask_review", "rev_linked");
    write(&store, |tx| {
        tx.execute("INSERT INTO peer_messages(id,from_name,to_name,body,urgency,created_at,delivered_at,to_session_id,recipient_origin_dir,recipient_project_id,recipient_project_id_provisional)
                    VALUES(?1,'Other','Head','Follow-up','normal',1,2,'Head','/head','project-head',0)", [message])?;
        tx.execute("INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,ask_request_id,created_at_ms,updated_at_ms)
                    VALUES(?1,?2,'user','file','{}',?3,1,1)", params![review, owner, ask])?;
        add_board(tx, &owner, Some(&format!("pm:{message}")))
    });
    let since = store.board_change_snapshot().unwrap().0;
    assert!(store
        .mark_read_for_project(message, "project-head", Some("Head"), 3)
        .unwrap());
    changed(&store, since, &[&owner]);
    assert_eq!(store.prune_settled_peer_messages(4, 1).unwrap(), 1);
    changed(&store, since + 1, &[&owner]);

    let retarget = |reference: String| {
        write(&store, |tx| {
            tx.execute(
                "UPDATE board_item SET wait_ref=?1 WHERE agent=?2",
                params![reference, owner],
            )?;
            Ok(())
        })
    };
    retarget(format!("ask:{ask}"));
    store.review_delete(review).unwrap();
    changed(&store, since + 3, &[&owner]);
    retarget(format!("artifact:{}", artifact.artifact_id));
    assert!(store
        .release_unattached_artifact(&artifact.artifact_id)
        .unwrap());
    changed(&store, since + 5, &[&owner]);
}

#[test]
fn resumed_worker_and_provider_notice_drain_ask_generation_changes() {
    let store = fixture();
    let owner = make_agent(&store, "Head", AgentRole::Head);
    write(&store, |tx| {
        tx.execute_batch("INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated) VALUES('bg_paused','pending',1,1);
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,task_id,answered_at,answer)
             VALUES('ask_resume','user','worker','Continue?',1,'bg_paused',2,'yes');
             INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason,resume_ask_ids_json)
             VALUES('bg_paused','Head',1,'pause','[\"ask_resume\"]');")?;
        add_board(tx, &owner, Some("ask:ask_resume"))
    });
    let before = store.board_change_snapshot().unwrap().0;
    store.complete_task_resume("bg_paused", 3).unwrap();
    assert_eq!(
        store.get("ask_resume").unwrap().unwrap().consumed_at,
        Some(3)
    );
    changed(&store, before, &[&owner]);

    write(&store, |tx| {
        tx.execute_batch("INSERT INTO ask_requests(request_id,purpose,recipient_kind,asker_session_id,question,asked_at,answered_at,answer)
             VALUES('ask_consent','provider_consent','user','worker','Allow?',1,2,'yes');
             INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at,next_reconcile_at,settled_at)
             VALUES('consent-notice-ask_consent','prompt_session','worker','provider',1,'{}','completed',2,3,3);")?;
        tx.execute(
            "UPDATE board_item SET wait_ref='ask:ask_consent' WHERE agent=?1",
            [&owner],
        )?;
        Ok(())
    });
    let consent = store.get("ask_consent").unwrap().unwrap();
    assert!(store
        .inbox_record_provider_consent_notice(&consent, "Allowed", 4)
        .unwrap()
        .is_none());
    changed(&store, before + 2, &[&owner]);
}
