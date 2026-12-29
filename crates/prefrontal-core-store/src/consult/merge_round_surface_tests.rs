use prefrontal_core::consult::{build_failed_partition_assessment, ChildFailureReasonV1};
use prefrontal_core::effects::store::EffectStore;

use super::tests::{
    attempt, classify_for_partitioning, create, monolithic_decision, promoted_decision,
    seeded_envelope, send, TestDb,
};
use super::*;

fn create_at_fanout(store: &AlfonsoCoreStore, id: &str) -> ConsultRecord {
    {
        let input = &CreateConsultInput {
            consult_id: id.to_string(),
            caller_kind: "primary".to_string(),
            caller_session: Some("parent".to_string()),
            caller_directory: ".".to_string(),
            prompt_json: "{}".to_string(),
            panel_context: None,
            resolved_scope_json: "{}".to_string(),
            roster_json: "[]".to_string(),
            selection_mode: "roster".to_string(),
            effective_config_json: None,
            available_models_json: "[]".to_string(),
            exclude_route_keys_json: "[]".to_string(),
            subscription_keys_json: "[]".to_string(),
            caller_provider_id: "host".to_string(),
            evidence_head_sha: String::new(),
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
            spec_draft_snapshot: None,
        };
        store.create_consult_with_project_identity(
            input,
            &crate::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            1,
        )
    }
    .unwrap();
    let classify = store.get_consult(id).unwrap().unwrap();
    store
        .transition_consult(
            id,
            ConsultPhase::Classify,
            classify.phase_epoch,
            ConsultPhase::Gather,
            -1,
            2,
        )
        .unwrap();
    let gather = store.get_consult(id).unwrap().unwrap();
    store
        .enter_fanout(
            ConsultPhase::Gather,
            gather.phase_epoch,
            &PanelRoundInput {
                consult_id: id.to_string(),
                round: 0,
                panel_json: "[]".to_string(),
                runner_up_json: "[]".to_string(),
                admission_snapshot_ref: "decision".to_string(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            3,
        )
        .unwrap();
    store.get_consult(id).unwrap().unwrap()
}

#[test]
fn enter_merge_commits_phase_plan_and_requests_atomically() {
    let db = TestDb::new("atomic-enter-merge");
    let store = db.open();
    let fanout = create_at_fanout(&store, "ct-atomic-merge");
    let member = attempt(
        "member-slot1-a1",
        "ct-atomic-merge",
        ConsultPhase::Fanout,
        0,
        "slot1:provider/model",
        1,
        999,
    );
    store.prepare_llm_attempt(&member, 3).unwrap();
    send(&store, &member.attempt_id, 3);
    store
        .record_member_verdict(
            &member.attempt_id,
            &member.subject_key,
            "{\"verdict_status\":\"final\"}",
            "{}",
            3,
        )
        .unwrap();
    let grouped = store
        .list_verdicts_by_round_grouped_by_slot("ct-atomic-merge", 0)
        .unwrap();
    assert_eq!(grouped.len(), 1);
    assert_eq!(grouped[0].slot, 1);
    assert_eq!(grouped[0].verdicts[0].member_key, member.subject_key);
    let input = MergeRoundInput {
        consult_id: fanout.consult_id.clone(),
        round: 0,
        resolved_requests_json: "[{\"key\":\"read:a\"}]".to_string(),
        budget_json: "{\"grants\":1}".to_string(),
        requests: vec![RequestExecutionInput {
            request_key: "read:a".to_string(),
            kind: RequestKind::Deterministic,
        }],
    };
    assert!(matches!(
        store.enter_merge(ConsultPhase::Fanout, fanout.phase_epoch, &input, 4),
        Ok(ConsultCasOutcome::Applied { .. })
    ));
    let consult = store.get_consult("ct-atomic-merge").unwrap().unwrap();
    assert_eq!(consult.phase, LifecyclePhase::Merge);
    assert_eq!(
        store
            .get_merge_round("ct-atomic-merge", 0)
            .unwrap()
            .unwrap()
            .budget_json,
        input.budget_json
    );
    let requests = store.list_request_executions("ct-atomic-merge", 0).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].state, RequestState::Pending);

    assert!(matches!(
        store.enter_merge(ConsultPhase::Fanout, fanout.phase_epoch, &input, 5),
        Ok(ConsultCasOutcome::Lost)
    ));
    assert_eq!(
        store
            .list_request_executions("ct-atomic-merge", 0)
            .unwrap()
            .len(),
        1
    );

    assert!(matches!(
        store.settle_deterministic_request("ct-atomic-merge", 0, "read:a", &[], 6),
        Ok(PromotionOutcome::Published(_))
    ));
    assert_eq!(
        store.list_request_executions("ct-atomic-merge", 0).unwrap()[0].state,
        RequestState::Executed
    );
    let merge = store.get_consult("ct-atomic-merge").unwrap().unwrap();
    assert_eq!(merge.phase, LifecyclePhase::Merge);
    assert!(matches!(
        store.enter_fanout(
            ConsultPhase::Merge,
            merge.phase_epoch,
            &PanelRoundInput {
                consult_id: "ct-atomic-merge".to_string(),
                round: 1,
                panel_json: "[]".to_string(),
                runner_up_json: "[]".to_string(),
                admission_snapshot_ref: "decision".to_string(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            7,
        ),
        Ok(ConsultCasOutcome::Applied { .. })
    ));
    assert_eq!(store.list_panel_rounds("ct-atomic-merge").unwrap().len(), 2);
}

#[test]
fn terminalization_rejects_a_classify_to_done_transition() {
    let db = TestDb::new("terminal-transition-legality");
    let store = db.open();
    let consult = {
        let input = &CreateConsultInput {
            consult_id: "ct-illegal-terminal".to_owned(),
            caller_kind: "primary".to_owned(),
            caller_session: Some("parent".to_owned()),
            caller_directory: ".".to_owned(),
            prompt_json: "{}".to_owned(),
            panel_context: None,
            resolved_scope_json: "{}".to_owned(),
            roster_json: "[]".to_owned(),
            selection_mode: "roster".to_owned(),
            effective_config_json: None,
            available_models_json: "[]".to_owned(),
            exclude_route_keys_json: "[]".to_owned(),
            subscription_keys_json: "[]".to_owned(),
            caller_provider_id: "provider".to_owned(),
            evidence_head_sha: String::new(),
            evidence_ref: None,
            evidence_includes_json: "[]".into(),
            spec_draft_snapshot: None,
        };
        store.create_consult_with_project_identity(
            input,
            &crate::ProjectIdentitySnapshot::new(
                input.caller_directory.clone(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            1,
        )
    }
    .unwrap();
    let notify = TerminalNotifyIntent {
        effect_id: "notify-illegal-terminal".to_owned(),
        target_session: Some("parent".to_owned()),
        owner_provider: "provider".to_owned(),
        intent_epoch: 0,
        transport: Some("live_server".to_owned()),
        payload_json: "{}".to_owned(),
        next_reconcile_at: 2,
        reconcile_deadline: 10,
    };

    let result = store.terminalize_consult_with_intents(
        &consult.consult_id,
        ConsultPhase::Classify,
        consult.phase_epoch,
        ConsultPhase::Done,
        "completed",
        &notify,
        2,
    );

    assert!(result.is_err());
    assert_eq!(
        store
            .get_consult(&consult.consult_id)
            .unwrap()
            .unwrap()
            .phase,
        LifecyclePhase::Classify
    );
    assert!(store.get_intent(&notify.effect_id).unwrap().is_none());
}

#[test]
fn force_final_synthesis_is_atomic_when_only_banked_verdicts_remain() {
    let db = TestDb::new("force-final-synthesis");
    let store = db.open();
    create_at_fanout(&store, "ct-force-final");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET phase='merge',round=1,phase_epoch=5
                 WHERE consult_id='ct-force-final'",
                [],
            )?;
            conn.execute(
                "INSERT INTO llm_attempt
                 (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
                  input_evidence_watermark,payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at,settled_at)
                 VALUES ('banked-attempt','ct-force-final','verdict','fanout',0,'member',1,1,
                  0,'digest','session','send','replied',1,1,1,1)",
                [],
            )?;
            conn.execute(
                "INSERT INTO member_verdict
                 (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
                 VALUES ('ct-force-final',0,'member','banked-attempt','{}',0,'{}',1)",
                [],
            )?;
            conn.execute(
                "INSERT INTO merge_round
                 (consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at)
                 VALUES ('ct-force-final',1,'[]','{}',0,2)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        store.force_final_synthesis(
            "ct-force-final",
            VerdictFence {
                phase: ConsultPhase::Merge,
                round: 1,
                phase_epoch: 5,
            },
            3,
        ),
        Ok(ConsultCasOutcome::Applied { .. })
    ));
    let snapshot = store
        .get_consult_snapshot("ct-force-final")
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
    assert!(snapshot.synthesis_result.unwrap().mechanical);
}

#[test]
fn force_final_synthesis_salvages_same_round_verdicts_with_a_dead_merge_attempt() {
    // Fanout round N banked its verdicts, the merge round N delta attempt DIED, and the
    // drive loop finds "no surviving panel members". Survivorship must mean live
    // attempts: counting the same round's verdicts as survivors would make this CAS lose
    // forever on exactly these consults.
    let db = TestDb::new("force-final-same-round");
    let store = db.open();
    create_at_fanout(&store, "ct-force-same-round");
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE consult SET phase='merge',round=0,phase_epoch=3
                 WHERE consult_id='ct-force-same-round'",
                [],
            )?;
            conn.execute(
                "INSERT INTO llm_attempt
                 (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,
                  input_evidence_watermark,payload_digest,session_id,send_id,state,next_action_at,created_at,sent_at,settled_at)
                 VALUES ('fanout-replied','ct-force-same-round','verdict','fanout',0,'slot0',1,1,
                  0,'digest','session','send-a','replied',1,1,1,1),
                 ('merge-dead','ct-force-same-round','verdict','merge',0,'search',1,3,
                  0,'digest2','session','send-b','dead',1,2,2,2)",
                [],
            )?;
            conn.execute(
                "INSERT INTO member_verdict
                 (consult_id,round,member_key,attempt_id,verdict_json,based_on,ingest_flags_json,created_at)
                 VALUES ('ct-force-same-round',0,'slot0','fanout-replied','{}',0,'{}',1)",
                [],
            )?;
            conn.execute(
                "INSERT INTO merge_round
                 (consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at)
                 VALUES ('ct-force-same-round',0,'[]','{}',0,2)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        store.force_final_synthesis(
            "ct-force-same-round",
            VerdictFence {
                phase: ConsultPhase::Merge,
                round: 0,
                phase_epoch: 3,
            },
            3,
        ),
        Ok(ConsultCasOutcome::Applied { .. })
    ));
    let snapshot = store
        .get_consult_snapshot("ct-force-same-round")
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.consult.phase, LifecyclePhase::Synthesize);
    assert!(snapshot.synthesis_result.unwrap().mechanical);
}

#[test]
fn partition_planning_decision_is_write_once_and_digest_protected() {
    let db = TestDb::new("partition-decision");
    let store = db.open();
    create(&store, "ct-partition-decision", 1);
    classify_for_partitioning(&store, "ct-partition-decision");
    let decision = promoted_decision();

    assert!(matches!(
        store
            .record_partition_planning_decision("ct-partition-decision", &decision, 2)
            .unwrap(),
        WriteOnceOutcome::Inserted(_)
    ));
    let replay = store
        .record_partition_planning_decision("ct-partition-decision", &decision, 3)
        .unwrap();
    assert!(matches!(replay, WriteOnceOutcome::ExistingIdentical(_)));

    let mut changed = decision.clone();
    let PartitionPlanningDecision::Promoted { plan } = &mut changed else {
        unreachable!()
    };
    plan.sentinels
        .push(prefrontal_core::consult::PartitionSentinelV1::PartitionFallbackSplit);
    plan.plan_digest = plan.canonical_digest();
    let error = store
        .record_partition_planning_decision("ct-partition-decision", &changed, 4)
        .unwrap_err();
    assert!(error.to_string().contains("digest mismatch"));
    assert_eq!(
        store
            .get_partition_planning_decision("ct-partition-decision")
            .unwrap()
            .unwrap()
            .digest,
        decision.canonical_digest()
    );

    create(&store, "ct-monolithic-decision", 5);
    classify_for_partitioning(&store, "ct-monolithic-decision");
    let monolithic = monolithic_decision();
    store
        .record_partition_planning_decision("ct-monolithic-decision", &monolithic, 6)
        .unwrap();
    assert_eq!(
        store
            .get_partition_planning_decision("ct-monolithic-decision")
            .unwrap()
            .unwrap()
            .decision,
        monolithic
    );
    assert!(store
        .promote_to_partition_parent("ct-monolithic-decision", 0, 7)
        .is_err());
    let untouched = store
        .get_consult("ct-monolithic-decision")
        .unwrap()
        .unwrap();
    assert_eq!(untouched.role, ConsultRole::Standalone);
    assert_eq!(untouched.phase, LifecyclePhase::Classify);
}

#[test]
fn partition_parent_promotion_is_atomic_and_fenced_by_role_phase_and_epoch() {
    let db = TestDb::new("partition-promotion-fences");
    let store = db.open();

    for id in ["ct-promote", "ct-stale", "ct-wrong-phase"] {
        create(&store, id, 1);
        classify_for_partitioning(&store, id);
        store
            .record_partition_planning_decision(id, &promoted_decision(), 2)
            .unwrap();
    }
    assert_eq!(
        store.promote_to_partition_parent("ct-stale", 9, 3).unwrap(),
        PartitionPromotionOutcome::Lost
    );
    let wrong_phase = store.get_consult("ct-wrong-phase").unwrap().unwrap();
    store
        .transition_consult(
            "ct-wrong-phase",
            ConsultPhase::Classify,
            wrong_phase.phase_epoch,
            ConsultPhase::Gather,
            -1,
            3,
        )
        .unwrap();
    assert_eq!(
        store
            .promote_to_partition_parent("ct-wrong-phase", 1, 4)
            .unwrap(),
        PartitionPromotionOutcome::Lost
    );

    assert_eq!(
        store
            .promote_to_partition_parent("ct-promote", 0, 3)
            .unwrap(),
        PartitionPromotionOutcome::Applied { phase_epoch: 1 }
    );
    let promoted = store.get_consult("ct-promote").unwrap().unwrap();
    assert_eq!(promoted.role, ConsultRole::PartitionParent);
    assert_eq!(promoted.phase, LifecyclePhase::Plan);
    assert_eq!(store.count_active_leaves("ct-promote").unwrap(), 3);
    assert_eq!(
        store
            .promote_to_partition_parent("ct-promote", 0, 4)
            .unwrap(),
        PartitionPromotionOutcome::Lost
    );

    let direct_role_change = store.with_conn(|conn| {
        conn.execute(
            "UPDATE consult SET consult_role='partition_child',parent_consult_id='x',
             partition_id=1,partition_generation=0 WHERE consult_id='ct-stale'",
            [],
        )
    });
    assert!(direct_role_change.is_err());
}

#[test]
fn package_ceiling_estimates_are_first_writer_per_class_and_survive_reopen() {
    let db = TestDb::new("package-ceiling-estimates");
    let store = db.open();
    create(&store, "ct-estimates", 1);
    let first = PackageCeilingEstimate {
        class: "AUDIT".into(),
        panel_width: 4,
        seated_members: 3,
        ceiling: Some(prefrontal_core::consult::seat_package_ceiling(
            "mock/large",
            Some(500_000),
            Some(32_000),
        )),
        shortfall: None,
    };
    let original_prompt: Value = serde_json::from_str(
        &store
            .get_consult("ct-estimates")
            .unwrap()
            .unwrap()
            .prompt_json,
    )
    .unwrap();
    assert_eq!(
        store
            .record_package_ceiling_estimate("ct-estimates", &first, 2)
            .unwrap(),
        first
    );
    let changed = PackageCeilingEstimate {
        panel_width: 1,
        ceiling: None,
        ..first.clone()
    };
    assert_eq!(
        store
            .record_package_ceiling_estimate("ct-estimates", &changed, 3)
            .unwrap(),
        first
    );
    let other = PackageCeilingEstimate {
        class: "EXPLAIN".into(),
        ..changed
    };
    assert_eq!(
        store
            .record_package_ceiling_estimate("ct-estimates", &other, 4)
            .unwrap(),
        other
    );
    drop(store);
    let reopened = db.open();
    let mut envelope: Value = serde_json::from_str(
        &reopened
            .get_consult("ct-estimates")
            .unwrap()
            .unwrap()
            .prompt_json,
    )
    .unwrap();
    let estimates = envelope
        .as_object_mut()
        .unwrap()
        .remove("packageCeilingEstimates")
        .unwrap();
    assert_eq!(estimates, json!({"AUDIT": first, "EXPLAIN": other}));
    assert_eq!(
        envelope, original_prompt,
        "capacity metadata must preserve the request"
    );
}

#[test]
fn package_ceiling_estimate_on_a_bare_string_request_is_returned_unstored() {
    let db = TestDb::new("package-ceiling-bare-request");
    let store = db.open();
    create(&store, "ct-bare", 1);
    let conn = Connection::open(&db.path).unwrap();
    conn.execute(
        "UPDATE consult SET prompt_json=?2 WHERE consult_id=?1",
        params!["ct-bare", json!("Review the cache design").to_string()],
    )
    .unwrap();
    let estimate = PackageCeilingEstimate {
        class: "AUDIT".into(),
        panel_width: 3,
        seated_members: 3,
        ceiling: None,
        shortfall: None,
    };
    assert_eq!(
        store
            .record_package_ceiling_estimate("ct-bare", &estimate, 2)
            .unwrap(),
        estimate
    );
    assert_eq!(
        store.get_consult("ct-bare").unwrap().unwrap().prompt_json,
        json!("Review the cache design").to_string(),
        "a bare request stays byte-identical"
    );
}

#[test]
fn canceling_an_orphaned_partition_child_closes_its_pause() {
    let db = TestDb::new("partition-child-terminal-pause");
    let store = db.open();
    let parent = "ct-parent";
    create(&store, parent, 1);
    classify_for_partitioning(&store, parent);
    let decision = promoted_decision();
    let PartitionPlanningDecision::Promoted { plan } = &decision else {
        unreachable!()
    };
    store
        .record_partition_planning_decision(parent, &decision, 2)
        .unwrap();
    store.promote_to_partition_parent(parent, 0, 3).unwrap();
    let partition = &plan.partitions[0];
    let result = store
        .create_partition_child(
            &CreatePartitionChildInput {
                parent_consult_id: parent.into(),
                partition_id: partition.partition_id,
                generation: partition.generation,
                envelope: seeded_envelope(&plan.plan_digest),
            },
            4,
        )
        .unwrap();
    let PartitionCreateOutcome::Created(child) = result else {
        panic!("first child write must create")
    };
    let id = &child.consult.consult_id;
    // Recovery can select the child just before its owner pauses it.
    let (page, _) = store
        .consult_recovery_page_inputs_for_ids(5, std::slice::from_ref(id))
        .unwrap();
    assert!(page
        .consults
        .iter()
        .any(|consult| consult.consult_id == *id));
    assert!(store
        .record_consult_pause(id, "child-pause", "owner", "Waiting", 5)
        .unwrap());

    assert!(matches!(
        store
            .terminalize_consult_silent(
                parent,
                ConsultPhase::Plan,
                1,
                ConsultPhase::Failed,
                "canceled",
                6
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    assert!(store.is_consult_paused(id).unwrap());
    assert!(matches!(
        store
            .terminalize_consult_silent(
                id,
                ConsultPhase::Gather,
                child.consult.phase_epoch,
                ConsultPhase::Failed,
                "canceled",
                7
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    assert_eq!(
        store.consult_pause(id).unwrap().unwrap().resumed_at,
        Some(7)
    );
}

#[test]
fn partition_child_and_assessment_replays_are_deterministic_and_fail_closed() {
    let db = TestDb::new("partition-child-assessment");
    let store = db.open();
    create(&store, "ct-parent", 1);
    store
        .with_conn(|connection| {
            connection.execute(
                "UPDATE consult SET evidence_head_sha=?2,evidence_ref=?3,evidence_includes_json=?4 WHERE consult_id=?1",
                params![
                    "ct-parent",
                    "1234567890abcdef1234567890abcdef12345678",
                    "feature/evidence",
                    r#"[{"path":"private/review.md","sha256":"abc","size":3}]"#,
                ],
            )
        })
        .unwrap();
    classify_for_partitioning(&store, "ct-parent");
    let decision = promoted_decision();
    let PartitionPlanningDecision::Promoted { plan } = &decision else {
        unreachable!()
    };
    // Older plans omit background files. Their digest is still the one the
    // stored partition fences and seeded child envelopes refer to.
    assert!(!decision.canonical_json().contains("background_files"));
    assert_eq!(
        plan.plan_digest,
        "193a3a21d62961dd2b06e309b4b719ee47468318223fd8169c407fc4fc796d2a"
    );
    store
        .record_partition_planning_decision("ct-parent", &decision, 2)
        .unwrap();
    store
        .promote_to_partition_parent("ct-parent", 0, 3)
        .unwrap();
    drop(store);
    let store = db.open();
    let partition = &plan.partitions[0];
    let child_input = CreatePartitionChildInput {
        parent_consult_id: "ct-parent".into(),
        partition_id: partition.partition_id,
        generation: partition.generation,
        envelope: seeded_envelope(&plan.plan_digest),
    };
    let created = store.create_partition_child(&child_input, 4).unwrap();
    let PartitionCreateOutcome::Created(child) = created else {
        panic!("first child write must create")
    };
    assert_eq!(
        child.consult.consult_id,
        format!("ct-parent-p{}-g0", partition.partition_id)
    );
    assert_eq!(child.consult.role, ConsultRole::PartitionChild);
    assert_eq!(child.consult.phase, LifecyclePhase::Gather);
    assert_eq!(
        child.consult.evidence_head_sha.as_deref(),
        Some("1234567890abcdef1234567890abcdef12345678")
    );
    assert_eq!(
        child.consult.evidence_ref.as_deref(),
        Some("feature/evidence")
    );
    assert_eq!(
        child.consult.evidence_includes_json,
        r#"[{"path":"private/review.md","sha256":"abc","size":3}]"#
    );
    let snapshot = store
        .get_consult_snapshot(&child.consult.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot.plan_view.as_ref().unwrap().role(),
        ConsultRole::PartitionChild
    );
    assert!(matches!(
        store.create_partition_child(&child_input, 5).unwrap(),
        PartitionCreateOutcome::Existing(_)
    ));
    let mut mismatched = child_input.clone();
    mismatched.envelope.clamps.push("unexpected".into());
    assert!(store.create_partition_child(&mismatched, 6).is_err());
    assert_eq!(store.list_partition_children("ct-parent").unwrap().len(), 1);

    store
        .transition_consult(
            &child.consult.consult_id,
            ConsultPhase::Gather,
            child.consult.phase_epoch,
            ConsultPhase::Failed,
            -1,
            7,
        )
        .unwrap();
    let assessment = build_failed_partition_assessment(
        partition.partition_id,
        partition.generation,
        partition.fence_digest.clone(),
        ChildFailureReasonV1::PanelExhausted,
    )
    .unwrap();
    assert!(matches!(
        store
            .record_partition_assessment(&child.consult.consult_id, &assessment, 8)
            .unwrap(),
        WriteOnceOutcome::Inserted(_)
    ));
    assert!(matches!(
        store
            .record_partition_assessment(&child.consult.consult_id, &assessment, 9)
            .unwrap(),
        WriteOnceOutcome::ExistingIdentical(_)
    ));
    let mut invalid = assessment.clone();
    invalid.digest = "0".repeat(64);
    let error = store
        .record_partition_assessment(&child.consult.consult_id, &invalid, 10)
        .unwrap_err();
    assert!(error.is_invariant(), "{error:?}");
    assert!(error
        .to_string()
        .ends_with("partition assessment digest is invalid"));
    let changed = build_failed_partition_assessment(
        partition.partition_id,
        partition.generation,
        partition.fence_digest.clone(),
        ChildFailureReasonV1::PhaseStateLost,
    )
    .unwrap();
    assert!(store
        .record_partition_assessment(&child.consult.consult_id, &changed, 10)
        .is_err());
}

#[test]
fn synthesis_fallback_preserves_frozen_mechanical_payload() {
    let db = TestDb::new("mechanical-fallback");
    let store = db.open();
    let fanout = create_at_fanout(&store, "ct-mechanical");
    store
        .transition_consult(
            "ct-mechanical",
            ConsultPhase::Fanout,
            fanout.phase_epoch,
            ConsultPhase::Synthesize,
            -1,
            4,
        )
        .unwrap();
    let frozen = json!({
        "matrix": {"stance_edges": [], "evidence_overlap": [{"cell":"exact"}], "citation_health": []},
        "sentinels": ["evidence_insufficient"],
        "verdict_refs": ["member-a"]
    });
    let mut input = attempt(
        "synth-fallback-a1",
        "ct-mechanical",
        ConsultPhase::Synthesize,
        -1,
        "aggregator",
        1,
        999,
    );
    input.registry_context_json = Some(frozen.to_string());
    store.prepare_llm_attempt(&input, 5).unwrap();
    send(&store, &input.attempt_id, 6);
    store
        .begin_canceling(
            &store.get_llm_attempt(&input.attempt_id).unwrap().unwrap(),
            7,
        )
        .unwrap();
    store
        .mark_cancel_attempted(&input.attempt_id, 7, 7, 7)
        .unwrap();
    store
        .settle_canceling(&input.attempt_id, ProbeDisposition::ConfirmedTerminal, 8)
        .unwrap();
    store.apply_attempt_fallback(&input.attempt_id, 9).unwrap();
    let result: Value = serde_json::from_str(
        &store
            .get_consult_snapshot("ct-mechanical")
            .unwrap()
            .unwrap()
            .synthesis_result
            .unwrap()
            .result_json,
    )
    .unwrap();
    assert_eq!(result["matrix"], frozen["matrix"]);
    assert_eq!(result["sentinels"], frozen["sentinels"]);
    assert_eq!(result["verdict_refs"], frozen["verdict_refs"]);
    assert_eq!(result["aggregator_failed"], true);
}
