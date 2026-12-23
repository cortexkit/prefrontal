use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::campaign::{
    CampaignFence, CampaignPhase, CampaignStore, MutationOutcome, PromoteSpecClassificationInput,
};
use prefrontal_core::consult::{
    store::{ConsultStore, SpecValidationStore},
    types::SpecValidationRecord,
    LifecyclePhase,
};
use prefrontal_core::manager::{
    store::{FinalizeDisposition, FinalizeLatchOutcome, ManagerTaskStore},
    task_record::RecordTaskInput,
};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::{
    ClaimDispatchInput, MintGraphInput, MintSliceInput, RigorLevel, WorkItemStatus,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use rusqlite::{params, Connection};

static NEXT_DB: AtomicU64 = AtomicU64::new(0);

struct TestDb {
    directory: PathBuf,
    database: PathBuf,
    store: AlfonsoCoreStore,
}

impl TestDb {
    fn new(label: &str) -> Self {
        let serial = NEXT_DB.fetch_add(1, Ordering::Relaxed);
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let directory = prefrontal_core_store::scratch_root().join(format!(
            "spec-campaign-s2-{label}-{}-{nanos}-{serial}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let database = directory.join("store.sqlite");
        let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            "spec-campaign-s2",
            database.to_string_lossy().to_string(),
        ))
        .unwrap();
        Self {
            directory,
            database,
            store,
        }
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn campaign_input(
    id: &str,
) -> prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
    prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
        campaign_id: id.into(),
        caller_kind: "task".into(),
        caller_session: Some("parent-session".into()),
        caller_directory: "/tmp/project".into(),
        prompt_json: "{}".into(),
        resolved_scope_json: "{}".into(),
        roster_json: "[]".into(),
        selection_mode: "roster".into(),
        effective_config_json: None,
        available_models_json: "[]".into(),
        exclude_route_keys_json: "[]".into(),
        subscription_keys_json: "[]".into(),
        caller_provider_id: "provider".into(),
        panel_context: None,
        caller_harness: None,
        caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
            origin_dir: "/tmp/project".into(),
            project_id: "fixture-project".into(),
            provisional: false,
            provisional_since: None,
        }),
    }
}

fn prepare_campaign(store: &AlfonsoCoreStore, database: &PathBuf, id: &str, now: i64) {
    store.seed_spec_campaign(&campaign_input(id), now).unwrap();
    let connection = Connection::open(database).unwrap();
    let tx = connection.unchecked_transaction().unwrap();
    tx.execute(
        "UPDATE consult SET consult_kind='spec',phase='mint',round=-1,phase_epoch=7
         WHERE consult_id=?1",
        params![id],
    )
    .unwrap();
    tx.execute(
        "UPDATE campaign SET phase='mint',round_cursor=-1,phase_epoch=7,lease_generation=3
         WHERE campaign_id=?1",
        params![id],
    )
    .unwrap();
    tx.execute(
        // The edition column is NOT NULL with a 16-char CHECK; a fixed test
        // edition satisfies the dedup key shape.
        "INSERT INTO spec_decision
         (campaign_id,round_index,seq,kind,verdict,trigger,trajectory_json,
          novelty_rate,chair_supply_ids_json,payload_text,actor,created_at_ms,edition)
         VALUES (?1,0,0,'verdict','FOLD_AND_MINT',NULL,'[]',NULL,'[]',
                 'FOLD_AND_MINT','module',?2,'test-edition-000')",
        params![id, now],
    )
    .unwrap();
    tx.commit().unwrap();
}

fn graph_input(id: &str) -> MintGraphInput {
    MintGraphInput {
        campaign_id: id.into(),
        revision: 2,
        rigor: RigorLevel::R2,
        epic_title: "S2 graph".into(),
        spec_document_ref: "draft.md".into(),
        slices: vec![MintSliceInput {
            title: "slice one".into(),
            acceptance_criteria: vec!["the slice is durable".into()],
            dependencies: vec![],
            file_fence: vec!["src/**".into()],
            description: None,
        }],
    }
}

#[test]
fn rejection_reopens_slice_reblocks_verifier_and_is_idempotent() {
    let db = TestDb::new("reject");
    let id = "ct_00000000-0000-4000-8000-000000000113";
    let now = 1_700_000_000_000;
    prepare_campaign(&db.store, &db.database, id, now);
    db.store
        .mint_spec_graph(
            &graph_input(id),
            CampaignFence {
                phase: CampaignPhase::Mint,
                round: -1,
                phase_epoch: 7,
                lease_generation: 3,
            },
            now,
        )
        .unwrap();
    let slice = format!("wi:{id}:2:s1");
    let intent = db
        .store
        .claim_dispatch(&ClaimDispatchInput {
            item_id: slice.clone(),
            revision: 2,
            launch_payload_json: serde_json::json!({"agent":"mason"}).to_string(),
        })
        .unwrap();
    db.store
        .record_task(
            &RecordTaskInput {
                background_task_id: intent.bg_task_id.clone(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    db.store.mark_dispatch_launched(&intent.intent_id).unwrap();
    assert_eq!(
        db.store
            .mark_finalized_if_terminal(&intent.bg_task_id, FinalizeDisposition::Accept, now + 1,)
            .unwrap()
            .outcome,
        FinalizeLatchOutcome::Latched
    );
    let outcome = db
        .store
        .record_campaign_delivery_rejection(&intent.bg_task_id, "not integrated", now + 2)
        .unwrap();
    assert!(matches!(
        outcome,
        prefrontal_core_store::CampaignDeliveryRejectionOutcome::Reopened { .. }
    ));
    assert_eq!(
        db.store.get_item(&slice).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    assert_eq!(
        db.store
            .get_item(&format!("wi:{id}:2:s1v"))
            .unwrap()
            .unwrap()
            .status,
        WorkItemStatus::Blocked
    );
    let connection = Connection::open(&db.database).unwrap();
    let attempts: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM work_dispatch_intent WHERE item_id=?1",
            params![slice],
            |row| row.get(0),
        )
        .unwrap();
    let history: String = connection
        .query_row(
            "SELECT rejection_history_json FROM work_items WHERE id=?1",
            params![slice],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 2);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&history)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let duplicate = db
        .store
        .record_campaign_delivery_rejection(&intent.bg_task_id, "not integrated", now + 3)
        .unwrap();
    assert!(matches!(
        duplicate,
        prefrontal_core_store::CampaignDeliveryRejectionOutcome::AlreadyReopened { .. }
    ));
}

#[test]
fn validation_marker_is_write_once_and_durable() {
    let db = TestDb::new("validation");
    let id = "ct_00000000-0000-4000-8000-000000000114";
    let now = 1_700_000_000_000;
    db.store
        .seed_spec_campaign(&campaign_input(id), now)
        .unwrap();
    let connection = Connection::open(&db.database).unwrap();
    connection
        .execute(
            "UPDATE consult SET consult_kind='spec' WHERE consult_id=?1",
            params![id],
        )
        .unwrap();
    let marker = SpecValidationRecord {
        consult_id: id.into(),
        validation_only: true,
        requested_at: now,
    };
    assert!(matches!(
        db.store.record_spec_validation(&marker).unwrap(),
        prefrontal_core::consult::types::WriteOnceOutcome::Inserted(_)
    ));
    assert!(matches!(
        db.store.record_spec_validation(&marker).unwrap(),
        prefrontal_core::consult::types::WriteOnceOutcome::ExistingIdentical(_)
    ));
    assert_eq!(db.store.get_spec_validation(id).unwrap(), Some(marker));
    let _ = now;
}

// The rounds_cap lever: draft front matter sets the cap within the parser's
// range (1..=8, one round being a validation-only fold); an out-of-range value
// is refused by name rather than clamped, because a silent clamp would
// run another number of rounds than the owner asked for.
#[test]
fn promote_honors_the_rounds_cap_and_persists_integration_ref() {
    use prefrontal_core::campaign::PromoteSpecClassificationInput;
    for (ordinal, requested, expected) in [
        (0i64, None, 4i64),
        (1, Some(7), 7),
        (2, Some(8), 8),
        (3, Some(1), 1),
    ] {
        let db = TestDb::new(&format!("rounds-cap-{ordinal}"));
        let integration_ref = (ordinal == 1).then(|| "campaign/spec-integration".to_string());
        let id = format!("ct_00000000-0000-4000-98c4-00000000cap{ordinal}");
        db.store
            .seed_spec_campaign(&campaign_input(&id), 1_700_000_000_000)
            .unwrap();
        // Rewind the consult into the pre-promotion classify shape the CAS requires,
        // and drop the campaign row create_campaign minted so promotion re-creates it.
        {
            let connection = Connection::open(&db.database).unwrap();
            connection
                .execute(
                    "UPDATE consult SET consult_kind='verdict',phase='classify',phase_epoch=3,
                       classified_plan_json='{\"route\":\"spec\"}' WHERE consult_id=?1",
                    params![id],
                )
                .unwrap();
            connection
                .execute(
                    "INSERT INTO classify_attempt(consult_id,plan_json,applied_default,attempt_id,created_at)
                     VALUES (?1,'{\"route\":\"spec\"}',0,'att-cap',1700000000000)",
                    params![id],
                )
                .unwrap();
            connection
                .execute("DELETE FROM campaign WHERE campaign_id=?1", params![id])
                .unwrap();
        }
        let outcome = db
            .store
            .promote_classification_to_spec(&PromoteSpecClassificationInput {
                consult_id: id.clone(),
                expected_phase_epoch: 3,
                route_reason: "classifier_spec_draft".to_string(),
                draft_path: "/tmp/draft.md".to_string(),
                draft_digest: "d".repeat(64),
                spec_document_json: serde_json::json!({
                    "schema": 1,
                    "sections": {"intent": "test"}
                })
                .to_string(),
                complexity_estimate: "medium".to_string(),
                rigor_assessed: "r2".to_string(),
                rigor_user_ceiling: "r3".to_string(),
                normalized_plan_json: "{}".to_string(),
                integration_ref: integration_ref.clone(),
                rounds_cap: requested,
                refired_from: None,
                evidence_reused_from: None,
                supersession_correction: None,
                now: 1_700_000_000_500,
            })
            .unwrap();
        assert_eq!(outcome, MutationOutcome::Applied, "requested {requested:?}");
        let connection = Connection::open(&db.database).unwrap();
        let cap: i64 = connection
            .query_row(
                "SELECT spec_round_cap FROM campaign WHERE campaign_id=?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(cap, expected, "requested {requested:?}");
        assert_eq!(
            db.store.get_campaign(&id).unwrap().unwrap().integration_ref,
            integration_ref,
            "the authored ref must survive promotion into the campaign row"
        );
    }
}

#[test]
fn promote_refuses_an_out_of_range_rounds_cap_by_name() {
    use prefrontal_core::campaign::PromoteSpecClassificationInput;
    for (ordinal, requested) in [(0i64, 0i64), (1, 99)] {
        let db = TestDb::new(&format!("rounds-cap-refuse-{ordinal}"));
        let id = format!("ct_00000000-0000-4000-98c4-0000000rcap{ordinal}");
        db.store
            .seed_spec_campaign(&campaign_input(&id), 1_700_000_000_000)
            .unwrap();
        {
            let connection = Connection::open(&db.database).unwrap();
            connection
                .execute(
                    "UPDATE consult SET consult_kind='verdict',phase='classify',phase_epoch=3,
                       classified_plan_json='{\"route\":\"spec\"}' WHERE consult_id=?1",
                    params![id],
                )
                .unwrap();
            connection
                .execute("DELETE FROM campaign WHERE campaign_id=?1", params![id])
                .unwrap();
        }
        let error = db
            .store
            .promote_classification_to_spec(&PromoteSpecClassificationInput {
                consult_id: id.clone(),
                expected_phase_epoch: 3,
                route_reason: "classifier_spec_draft".to_string(),
                draft_path: "/tmp/draft.md".to_string(),
                draft_digest: "d".repeat(64),
                spec_document_json: serde_json::json!({
                    "schema": 1,
                    "sections": {"intent": "test"}
                })
                .to_string(),
                complexity_estimate: "medium".to_string(),
                rigor_assessed: "r2".to_string(),
                rigor_user_ceiling: "r3".to_string(),
                normalized_plan_json: "{}".to_string(),
                integration_ref: None,
                rounds_cap: Some(requested),
                refired_from: None,
                evidence_reused_from: None,
                supersession_correction: None,
                now: 1_700_000_000_500,
            })
            .expect_err("an out-of-range rounds_cap is refused, not clamped");
        let message = error.to_string();
        assert!(
            message.contains(&format!("rounds_cap {requested}")),
            "{message}"
        );
        assert!(message.contains("1..=8"), "{message}");
        let connection = Connection::open(&db.database).unwrap();
        let rows: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM campaign WHERE campaign_id=?1",
                params![id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, 0, "a refused promotion writes no campaign row");
    }
}

#[test]
fn one_live_successor_guard_refuses_second_pre_admitted_refire_naming_winner_mutation_proof() {
    let db = TestDb::new("one-live-refire-successor");
    let source_id = "ct_00000000-0000-4000-98c4-race-source";
    let winner_id = "ct_00000000-0000-4000-98c4-race-winner";
    let loser_id = "ct_00000000-0000-4000-98c4-race-loser";
    let now = 1_700_000_000_000;
    for (id, offset) in [(source_id, 0), (winner_id, 10), (loser_id, 20)] {
        db.store
            .seed_spec_campaign(&campaign_input(id), now + offset)
            .unwrap();
    }

    let connection = Connection::open(&db.database).unwrap();
    connection
        .execute(
            "UPDATE consult SET consult_kind='spec',phase='fanout',round=4,phase_epoch=7
             WHERE consult_id=?1",
            params![source_id],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE campaign SET phase='fanout',round_cursor=4,phase_epoch=7,
                    holding_reason='escalation_parked' WHERE campaign_id=?1",
            params![source_id],
        )
        .unwrap();
    for candidate_id in [winner_id, loser_id] {
        connection
            .execute(
                "UPDATE consult SET consult_kind='verdict',phase='classify',phase_epoch=3,
                        classified_plan_json='{\"route\":\"spec\"}' WHERE consult_id=?1",
                params![candidate_id],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO classify_attempt
                   (consult_id,plan_json,applied_default,attempt_id,created_at)
                 VALUES (?1,'{\"route\":\"spec\"}',0,?2,?3)",
                params![candidate_id, format!("att-{candidate_id}"), now + 30],
            )
            .unwrap();
        connection
            .execute(
                "DELETE FROM campaign WHERE campaign_id=?1",
                params![candidate_id],
            )
            .unwrap();
    }
    drop(connection);

    let promote = |candidate_id: &str, promoted_at: i64| {
        db.store
            .promote_classification_to_spec(&PromoteSpecClassificationInput {
                consult_id: candidate_id.to_string(),
                expected_phase_epoch: 3,
                route_reason: "classifier_spec_draft".to_string(),
                draft_path: format!("/tmp/{candidate_id}.md"),
                draft_digest: "d".repeat(64),
                spec_document_json: serde_json::json!({
                    "schema": 1,
                    "sections": {"intent": "refired spec"}
                })
                .to_string(),
                complexity_estimate: "medium".to_string(),
                rigor_assessed: "r2".to_string(),
                rigor_user_ceiling: "r3".to_string(),
                normalized_plan_json: "{}".to_string(),
                integration_ref: None,
                rounds_cap: None,
                refired_from: Some(source_id.to_string()),
                evidence_reused_from: None,
                supersession_correction: None,
                now: promoted_at,
            })
    };

    assert_eq!(
        promote(winner_id, now + 40).unwrap(),
        MutationOutcome::Applied
    );
    let refusal = promote(loser_id, now + 50).unwrap_err().to_string();
    assert!(refusal.contains("spec_refire_live_successor_exists"));
    assert!(refusal.contains(winner_id));
    assert_eq!(
        db.store
            .live_spec_refire_successor(source_id)
            .unwrap()
            .as_deref(),
        Some(winner_id)
    );
    assert!(db.store.get_campaign(loser_id).unwrap().is_none());
    let loser_consult = ConsultStore::get_consult(&db.store, loser_id)
        .unwrap()
        .unwrap();
    assert_eq!(loser_consult.kind.token(), "verdict");
    assert_eq!(loser_consult.phase, LifecyclePhase::Classify);
}

#[test]
fn every_owner_refire_park_promotes_with_answered_or_pending_ask() {
    for (phase, holding, ask_prefix, ask_suffix) in [
        (
            "mint",
            Some("mint_pending"),
            "spec-finding-detail-missing-",
            "",
        ),
        (
            "mint",
            None,
            "slice-plan-rejected-fence_citation_refused-",
            "",
        ),
        (
            "mint",
            Some("mint_pending"),
            "slice-plan-rejected-fence_citation_refused-other-",
            "",
        ),
        ("merge", None, "spec-merge-exhausted-", ""),
        ("merge", None, "spec-ruling-application-failed-", ""),
        ("fanout", None, "spec-ruling-application-failed-", ""),
        ("synthesize", None, "slice-plan-absent-", ""),
        ("synthesize", None, "slice-plan-rejected-fence_overlap-", ""),
        ("fanout", Some("escalation_parked"), "owner-loop-", ""),
        // A round-0 seating shortfall parks before the first round; any answer
        // other than "continue" leaves it parked for a refire.
        ("spec_rounds_pending", None, "owner-loop-wall-", "-seating"),
        ("gather", None, "owner-loop-wall-", "-seating"),
    ] {
        for answered in [false, true] {
            let db = TestDb::new("owner-parks");
            let source = "ct_park_source";
            let successor = "ct_park_successor";
            let now = 1_700_000_000_000;
            prepare_campaign(&db.store, &db.database, source, now);
            db.store
                .seed_spec_campaign(&campaign_input(successor), now + 1)
                .unwrap();
            let conn = Connection::open(&db.database).unwrap();
            conn.execute(
                "UPDATE consult SET phase=?2 WHERE consult_id=?1",
                params![source, phase],
            )
            .unwrap();
            conn.execute(
                "UPDATE campaign SET phase=?2,holding_reason=?3 WHERE campaign_id=?1",
                params![source, phase, holding],
            )
            .unwrap();
            conn.execute("INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,question,asked_at,answered_at,answer)
                VALUES (?1,'parent_session',?2,'Supply content and refire with rulings',?3,?4,?5)",
                params![format!("{ask_prefix}{source}{ask_suffix}"), source, now, answered.then_some(now + 1), answered.then_some("refire")]).unwrap();
            conn.execute(
                "UPDATE consult SET consult_kind='verdict',phase='classify',phase_epoch=3,
                classified_plan_json='{\"route\":\"spec\"}',prompt_json=?2 WHERE consult_id=?1",
                params![
                    successor,
                    serde_json::json!({"refiredFrom":source}).to_string()
                ],
            )
            .unwrap();
            conn.execute("DELETE FROM campaign WHERE campaign_id=?1", [successor])
                .unwrap();
            conn.execute("INSERT INTO classify_attempt (consult_id,plan_json,applied_default,attempt_id,created_at)
                VALUES (?1,'{\"route\":\"spec\"}',0,'att-park',?2)", params![successor, now]).unwrap();
            drop(conn);
            assert!(
                db.store
                    .spec_resume_reminder_source_is_parked(source)
                    .unwrap(),
                "{phase}/{holding:?}/{ask_prefix}/{answered}"
            );
            let outcome = db
                .store
                .promote_classification_to_spec(&PromoteSpecClassificationInput {
                    consult_id: successor.into(),
                    expected_phase_epoch: 3,
                    route_reason: "classifier_spec_draft".into(),
                    draft_path: "/tmp/park.md".into(),
                    draft_digest: "d".repeat(64),
                    spec_document_json: "{\"schema\":1,\"sections\":{\"intent\":\"recover\"}}"
                        .into(),
                    complexity_estimate: "small".into(),
                    rigor_assessed: "r1".into(),
                    rigor_user_ceiling: "r2".into(),
                    normalized_plan_json: "{}".into(),
                    integration_ref: None,
                    rounds_cap: Some(2),
                    refired_from: Some(source.into()),
                    evidence_reused_from: None,
                    supersession_correction: None,
                    now: now + 2,
                })
                .unwrap();
            assert_eq!(outcome, MutationOutcome::Applied);
            assert_eq!(
                db.store.get_campaign(source).unwrap().unwrap().phase,
                CampaignPhase::Superseded
            );
        }
    }
}

#[test]
fn pending_refire_fences_already_answered_owner_consumption_and_phase_release() {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core_store::{InsertSpecDecisionInput, SpecDecisionKind};
    let db = TestDb::new("answer-refire-fence");
    let source = "ct_pending_source";
    let successor = "ct_pending_successor";
    let now = 1_700_000_000_000;
    prepare_campaign(&db.store, &db.database, source, now);
    db.store
        .seed_spec_campaign(&campaign_input(successor), now + 1)
        .unwrap();
    let conn = Connection::open(&db.database).unwrap();
    conn.execute(
        "UPDATE consult SET phase='fanout',round=1 WHERE consult_id=?1",
        [source],
    )
    .unwrap();
    conn.execute("UPDATE campaign SET phase='fanout',round_cursor=1,holding_reason='escalation_parked' WHERE campaign_id=?1", [source]).unwrap();
    let ask_id = format!("owner-loop-{source}-r0");
    conn.execute("INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,question,asked_at,answered_at,answer)
        VALUES (?1,'parent_session',?2,'Continue, fold, or park and refire',?3,?3,'continue')", params![ask_id, source, now]).unwrap();
    conn.execute("UPDATE consult SET consult_kind='verdict',phase='classify',prompt_json=?2 WHERE consult_id=?1",
        params![successor, serde_json::json!({"refiredFrom":source}).to_string()]).unwrap();
    conn.execute("DELETE FROM campaign WHERE campaign_id=?1", [successor])
        .unwrap();
    drop(conn);
    let error = db
        .store
        .consume_spec_owner_answer_with_ruling(
            &InsertSpecDecisionInput {
                campaign_id: source.into(),
                round_index: 0,
                kind: SpecDecisionKind::OwnerAnswer,
                verdict: None,
                trigger: None,
                trajectory_json: "[]".into(),
                novelty_rate: None,
                chair_supply_ids_json: "[]".into(),
                section_citations_json: "[]".into(),
                payload_text: "{\"decision\":\"continue\"}".into(),
                actor: "owner".into(),
                created_at_ms: now,
            },
            &ask_id,
            "continue",
            None,
            now + 2,
            None,
            "owner_loop_answer",
        )
        .unwrap_err();
    assert!(error.contains(successor), "{error}");
    assert!(AskStore::get(&db.store, &ask_id)
        .unwrap()
        .unwrap()
        .consumed_at
        .is_none());
    assert!(db
        .store
        .resume_spec_escalation(source, now + 2)
        .unwrap()
        .is_none());
    assert!(!db.store.fold_spec_escalation(source, 0, now + 2).unwrap());
    let source_row = db.store.get_campaign(source).unwrap().unwrap();
    assert_eq!(source_row.phase, CampaignPhase::Fanout);
    assert_eq!(
        source_row.holding_reason.unwrap().token(),
        "escalation_parked"
    );
}

#[test]
fn dropping_supersession_retirement_arm_reddens_resume_and_corrective_contract() {
    use prefrontal_core::campaign::PromoteSpecClassificationInput;

    let db = TestDb::new("refire-source-superseded");
    // A three-deep refire exercises successor promotion clearing escalation_parked
    // and stamping the source superseded instead of leaving the retired source resumable.
    let source_id = "ct_fa4e0000-0000-4000-8000-000000000022";
    let successor_id = "ct_fa4e0000-0000-4000-8000-000000000019";
    let now = 1_700_000_000_000;
    db.store
        .seed_spec_campaign(&campaign_input(source_id), now)
        .unwrap();
    db.store
        .seed_spec_campaign(&campaign_input(successor_id), now + 10)
        .unwrap();

    let connection = Connection::open(&db.database).unwrap();
    connection
        .execute(
            "UPDATE consult
             SET consult_kind='spec',phase='fanout',round=4,phase_epoch=7,updated_at=?2
             WHERE consult_id=?1",
            params![source_id, now],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE campaign
             SET phase='fanout',round_cursor=4,phase_epoch=7,
                 holding_reason='escalation_parked',updated_at=?2,
                 refired_from='ct_fa4e0000-0000-4000-8000-000000000029'
             WHERE campaign_id=?1",
            params![source_id, now],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO llm_attempt
               (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
                phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
             VALUES ('att-refire-source-old',?1,'spec','fanout',4,'seat-a',1,7,
                     'digest','session-old','send-old','failed',?2,?2)",
            params![source_id, now - 3 * 60 * 60 * 1000],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE consult
             SET consult_kind='verdict',phase='classify',phase_epoch=3,
                 classified_plan_json='{\"route\":\"spec\"}'
             WHERE consult_id=?1",
            params![successor_id],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO classify_attempt
               (consult_id,plan_json,applied_default,attempt_id,created_at)
             VALUES (?1,'{\"route\":\"spec\"}',0,'att-refire-classify',?2)",
            params![successor_id, now + 10],
        )
        .unwrap();
    let resume_payload = serde_json::json!({
        "parts": [{
            "type": "text",
            "text": format!("work(action=\"spec\", id=\"{source_id}\")")
        }]
    })
    .to_string();
    connection
        .execute(
            "INSERT INTO effect_intent
             (effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,
              transport,payload_json,status,result_json,next_reconcile_at,reconcile_deadline,
              created_at,settled_at)
             VALUES
             (?1,NULL,'notify_parent','owner-session','owner-provider',0,'live_server',?4,
              'sent_pending',NULL,?5,?6,?5,NULL),
             (?2,?7,'renudge_parent','owner-session','owner-provider',0,'live_server',?4,
              'outcome_unknown',NULL,?5,?6,?5,NULL),
             (?3,NULL,'notify_parent','owner-session','owner-provider',0,'live_server',?4,
              'completed','{}',NULL,?6,?5,?5)",
            params![
                format!("notify-owner-loop-escalation-{source_id}-r4"),
                format!("ask-wake-owner-loop-{source_id}-r4-{now}"),
                format!("notify-owner-loop-park-consumed-{source_id}-r4"),
                resume_payload,
                now + 10,
                now + 60_000,
                source_id,
            ],
        )
        .unwrap();
    connection
        .execute(
            "DELETE FROM campaign WHERE campaign_id=?1",
            params![successor_id],
        )
        .unwrap();

    db.store
        .register_inbox_test_head("head-owner", "opencode", "owner-session")
        .unwrap();
    let outcome = db
        .store
        .promote_classification_to_spec(&PromoteSpecClassificationInput {
            consult_id: successor_id.to_string(),
            expected_phase_epoch: 3,
            route_reason: "classifier_spec_draft".to_string(),
            draft_path: "/tmp/refire-draft.md".to_string(),
            draft_digest: "d".repeat(64),
            spec_document_json: serde_json::json!({
                "schema": 1,
                "sections": {"intent": "refired spec"}
            })
            .to_string(),
            complexity_estimate: "medium".to_string(),
            rigor_assessed: "r2".to_string(),
            rigor_user_ceiling: "r3".to_string(),
            normalized_plan_json: "{}".to_string(),
            integration_ref: None,
            rounds_cap: None,
            refired_from: Some(source_id.to_string()),
            evidence_reused_from: None,
            supersession_correction: Some(prefrontal_core::consult::TerminalNotifyIntent {
                effect_id: format!("notify-spec-supersession-{source_id}-by-{successor_id}"),
                target_session: Some("owner-session".to_string()),
                owner_provider: "owner-provider".to_string(),
                intent_epoch: 0,
                transport: Some("live_server".to_string()),
                payload_json: serde_json::json!({
                    "parts": [{
                        "type": "text",
                        "text": format!(
                            "superseded by {successor_id}, no action needed"
                        )
                    }]
                })
                .to_string(),
                next_reconcile_at: now + 20,
                reconcile_deadline: now + 60_000,
            }),
            now: now + 20,
        })
        .unwrap();
    assert_eq!(outcome, MutationOutcome::Applied);

    let source = db.store.get_campaign(source_id).unwrap().unwrap();
    assert_eq!(source.phase, CampaignPhase::Superseded);
    assert_eq!(
        source.terminal_outcome.as_deref(),
        Some(format!("superseded by {successor_id}").as_str())
    );
    assert_eq!(source.holding_reason, None);
    let source_consult = ConsultStore::get_consult(&db.store, source_id)
        .unwrap()
        .unwrap();
    assert_eq!(source_consult.phase, LifecyclePhase::Superseded);
    assert_eq!(
        source_consult.terminal_reason.as_deref(),
        Some(format!("superseded by {successor_id}").as_str())
    );
    assert!(source_consult.phase.is_terminal());
    assert_eq!(
        db.store
            .get_campaign(successor_id)
            .unwrap()
            .unwrap()
            .refired_from
            .as_deref(),
        Some(source_id)
    );

    let sentinel_match: i64 = connection
        .query_row(
            "SELECT EXISTS(
               SELECT 1
               FROM consult c
               LEFT JOIN llm_attempt a ON a.consult_id=c.consult_id
               WHERE c.consult_id=?1
                 AND c.phase NOT IN ('done','failed','superseded')
               GROUP BY c.consult_id,c.phase
               HAVING MAX(a.created_at) < ?2
                 AND SUM(CASE WHEN a.state IN ('prepared','sent','canceling') THEN 1 ELSE 0 END)=0
             )",
            params![source_id, now - 2 * 60 * 60 * 1000],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(sentinel_match, 0);

    // The corrective notice is an inbox item for the owner's head.
    let failure_wakes: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM inbox_item
             WHERE family='campaign_notice' AND json_extract(source_json,'$.campaign_id')=?1",
            params![source_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        failure_wakes, 1,
        "only the delivered stale reminder earns one corrective notice"
    );
    let live_resume_reminders: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM effect_intent
             WHERE status IN ('sent_pending','outcome_unknown')
               AND ((instr(effect_id, 'notify-owner-loop-escalation-' || ?1 || '-r')=1)
                 OR (instr(effect_id, 'notify-owner-loop-park-consumed-' || ?1 || '-r')=1)
                 OR (effect_type='renudge_parent' AND instr(payload_json, ?1)>0
                     AND instr(lower(payload_json), 'refire')>0))",
            params![source_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(live_resume_reminders, 0);
    let corrective: (String, String) = connection
        .query_row(
            "SELECT state,notice_json FROM inbox_item
             WHERE json_extract(source_json,'$.notice_id')=?1",
            params![format!(
                "notify-spec-supersession-{source_id}-by-{successor_id}"
            )],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(corrective.0, "pending");
    assert!(corrective.1.contains(successor_id));
    assert!(corrective.1.contains("no action needed"));
}

// A spec campaign whose rounds_cap lever grants six rounds must record rounds
// 0..=5 and continue to round 6 through record_spec_round WITHOUT a CHECK
// constraint violation. A schema that caps rounds at 4 fails the consult and
// llm_attempt round CHECKs as soon as the round-4 harvest moves round_cursor to 5.
#[test]
fn spec_round_cap_six_records_rounds_through_six_without_constraint_error() {
    use prefrontal_core::campaign::RecordSpecRoundInput;
    use prefrontal_core::consult::PanelRoundInput;

    let db = TestDb::new("spec-round-cap-six");
    let id = "ct_00000000-0000-4000-98c4-00000000cap6".to_string();
    db.store
        .seed_spec_campaign(&campaign_input(&id), 1_700_000_000_000)
        .unwrap();

    let conn = Connection::open(&db.database).unwrap();
    // Turn the freshly minted campaign consult into a standalone spec consult and
    // pin the cap the lever grants (six rounds).
    conn.execute(
        "UPDATE consult SET consult_kind='spec', consult_role='standalone' WHERE consult_id=?1",
        params![id],
    )
    .unwrap();
    conn.execute(
        "UPDATE campaign SET spec_round_cap=6 WHERE campaign_id=?1",
        params![id],
    )
    .unwrap();

    let document_json = serde_json::json!({"schema":1,"sections":{"intent":"test"}}).to_string();
    for round in 0i64..=5 {
        // Reset the campaign and consult into the Merge shape record_spec_round's
        // CAS expects at this round, with spec_rounds_used matching the round so
        // the continuation guard (used < cap) still holds at round 5.
        conn.execute(
            "UPDATE campaign SET phase='merge', round_cursor=?2, phase_epoch=0,
               lease_generation=1, spec_rounds_used=?2, holding_reason=NULL,
               spec_document_json=?3 WHERE campaign_id=?1",
            params![id, round, document_json],
        )
        .unwrap();
        conn.execute(
            "UPDATE consult SET phase='merge', round=?2, phase_epoch=0, terminal_reason=NULL
               WHERE consult_id=?1",
            params![id, round],
        )
        .unwrap();
        // The aggregator attempt record_spec_round settles must exist at this round
        // in a settleable state; its round column exercises the widened llm_attempt
        // CHECK directly (round 5 already exceeds the old <=4 ceiling).
        let attempt_id = format!("at-cap6-merge-{round}");
        conn.execute(
            "INSERT INTO llm_attempt
               (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
                phase_epoch,payload_digest,session_id,send_id,state,
                next_action_at,created_at)
             VALUES (?1,?2,'spec','merge',?3,'spec-aggregator',1,0,'d',?4,?5,'sent',0,0)",
            params![
                attempt_id,
                id,
                round,
                format!("session-cap6-{round}"),
                format!("send-cap6-{round}")
            ],
        )
        .unwrap();

        let outcome = db
            .store
            .record_spec_round(&RecordSpecRoundInput {
                campaign_id: id.clone(),
                expected_generation: 1,
                expected_phase_epoch: 0,
                round,
                finding_counts_json: "{}".to_string(),
                findings_json: "[]".to_string(),
                accepted_sections_json: "{}".to_string(),
                validation_json: "{\"schema\":1}".to_string(),
                aggregator_json: "{}".to_string(),
                aggregator_attempt_id: attempt_id,
                document_json: document_json.clone(),
                next_phase: CampaignPhase::Fanout,
                next_panel: Some(PanelRoundInput {
                    consult_id: id.clone(),
                    round: round + 1,
                    panel_json: "[]".to_string(),
                    runner_up_json: "[]".to_string(),
                    admission_snapshot_ref: "ref".to_string(),
                    shortfall_json: None,
                    selection_meta_json: None,
                }),
                ignore_round_cap: false,
                owner_loop_escalated: false,
                failure_reason: None,
                now: 1_700_000_000_000 + round * 1000,
            })
            .unwrap();
        assert_eq!(outcome, MutationOutcome::Applied, "round {round}");
    }

    // The round-5 harvest's continuation advanced the cursor and the consult to
    // round 6 - the exact write the old round<=4 CHECK refused.
    let cursor: i64 = conn
        .query_row(
            "SELECT round_cursor FROM campaign WHERE campaign_id=?1",
            params![id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(cursor, 6);
    let consult_round: i64 = conn
        .query_row(
            "SELECT round FROM consult WHERE consult_id=?1",
            params![id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(consult_round, 6);
}

// A park pre-seats the next round's panel so a "continue" can resume it, but that
// round has not run. Counting it made parked campaigns read 5/4 and 2/1. The count
// equals the spec_round rows while parked, and the pre-seated round is counted only
// when a resume actually releases it.
#[test]
fn escalation_park_counts_rounds_that_ran_not_the_pre_seated_round() {
    use prefrontal_core::campaign::RecordSpecRoundInput;
    use prefrontal_core::consult::PanelRoundInput;

    let db = TestDb::new("spec-park-rounds-ran");
    let id = "ct_00000000-0000-4000-98c4-0000parkran1".to_string();
    db.store
        .seed_spec_campaign(&campaign_input(&id), 1_700_000_000_000)
        .unwrap();
    let conn = Connection::open(&db.database).unwrap();
    conn.execute(
        "UPDATE consult SET consult_kind='spec', consult_role='standalone' WHERE consult_id=?1",
        params![id],
    )
    .unwrap();
    let document_json = serde_json::json!({"schema":1,"sections":{"intent":"test"}}).to_string();
    // Round 0 is running: its panel was seated by open_spec_round, which counted it.
    conn.execute(
        "UPDATE campaign SET phase='merge', round_cursor=0, phase_epoch=0, lease_generation=1,
           spec_rounds_used=1, spec_round_cap=1, spec_document_json=?2 WHERE campaign_id=?1",
        params![id, document_json],
    )
    .unwrap();
    conn.execute(
        "UPDATE consult SET phase='merge', round=0, phase_epoch=0 WHERE consult_id=?1",
        params![id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
           (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
            phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
         VALUES ('at-park-merge-0',?1,'spec','merge',0,'spec-aggregator',1,0,'d',
                 'session-park-0','send-park-0','sent',0,0)",
        params![id],
    )
    .unwrap();
    let outcome = db
        .store
        .record_spec_round(&RecordSpecRoundInput {
            campaign_id: id.clone(),
            expected_generation: 1,
            expected_phase_epoch: 0,
            round: 0,
            finding_counts_json: "{}".to_string(),
            findings_json: "[]".to_string(),
            accepted_sections_json: "{}".to_string(),
            validation_json: "{\"schema\":1}".to_string(),
            aggregator_json: "{}".to_string(),
            aggregator_attempt_id: "at-park-merge-0".to_string(),
            document_json: document_json.clone(),
            next_phase: CampaignPhase::Fanout,
            next_panel: Some(PanelRoundInput {
                consult_id: id.clone(),
                round: 1,
                panel_json: "[]".to_string(),
                runner_up_json: "[]".to_string(),
                admission_snapshot_ref: "ref".to_string(),
                shortfall_json: None,
                selection_meta_json: None,
            }),
            ignore_round_cap: true,
            owner_loop_escalated: true,
            failure_reason: None,
            now: 1_700_000_001_000,
        })
        .unwrap();
    assert_eq!(outcome, MutationOutcome::Applied);

    let rounds_ran: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM spec_round WHERE campaign_id=?1",
            params![id],
            |row| row.get(0),
        )
        .unwrap();
    let parked = db.store.get_campaign(&id).unwrap().unwrap();
    assert!(
        parked.is_escalation_parked(),
        "the round parked at escalation"
    );
    assert_eq!(
        parked.round_cursor, 1,
        "the next round's panel is pre-seated"
    );
    assert_eq!(
        parked.spec_rounds_used, rounds_ran,
        "a parked campaign reads the rounds that ran, not the pre-seated one"
    );
    assert_eq!(parked.spec_rounds_ran(), 1);
    assert_eq!(parked.presented_phase_token(), "escalation_parked");

    // The owner answers continue: the pre-seated round now runs and is counted.
    assert!(db
        .store
        .resume_spec_escalation(&id, 1_700_000_002_000)
        .unwrap()
        .is_some());
    let resumed = db.store.get_campaign(&id).unwrap().unwrap();
    assert_eq!(resumed.spec_rounds_used, 2);
    assert_eq!(resumed.presented_phase_token(), "fanout");

    // A park written before this change already counted the pre-seated round; a
    // resume must not count it twice, and its reader still sees the rounds that ran.
    conn.execute(
        "UPDATE campaign SET holding_reason='escalation_parked', spec_rounds_used=2 WHERE campaign_id=?1",
        params![id],
    )
    .unwrap();
    let legacy = db.store.get_campaign(&id).unwrap().unwrap();
    assert_eq!(
        legacy.spec_rounds_ran(),
        1,
        "legacy park reads rounds that ran"
    );
    assert!(db
        .store
        .resume_spec_escalation(&id, 1_700_000_003_000)
        .unwrap()
        .is_some());
    assert_eq!(
        db.store
            .get_campaign(&id)
            .unwrap()
            .unwrap()
            .spec_rounds_used,
        2
    );
}

/// Seat a spec campaign at SPEC_ROUNDS_PENDING with a round-0 panel_round row
/// already stored, the way a round-0 seating shortfall leaves it while it parks
/// for the owner.
fn spec_campaign_with_parked_round_zero_panel_round(db: &TestDb, id: &str) {
    db.store
        .seed_spec_campaign(&campaign_input(id), 1_700_000_000_000)
        .unwrap();
    let conn = Connection::open(&db.database).unwrap();
    conn.execute(
        "UPDATE consult SET consult_kind='spec', phase='spec_rounds_pending', round=-1, phase_epoch=5
         WHERE consult_id=?1",
        params![id],
    )
    .unwrap();
    conn.execute(
        "UPDATE campaign SET phase='spec_rounds_pending', round_cursor=-1, phase_epoch=5,
           lease_generation=2, spec_rounds_used=0 WHERE campaign_id=?1",
        params![id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO panel_round
           (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,
            shortfall_json,selection_meta_json,created_at)
         VALUES (?1,0,'[{\"routeKey\":\"a/one\"}]','[]','first-seating',0,
                 '{\"code\":\"diversity_unmeetable\"}',NULL,1700000000100)",
        params![id],
    )
    .unwrap();
}

fn open_round_zero(
    db: &TestDb,
    id: &str,
    panel_json: &str,
) -> Result<MutationOutcome, prefrontal_core::campaign::CampaignStoreError> {
    use prefrontal_core::campaign::OpenSpecRoundInput;
    use prefrontal_core::consult::PanelRoundInput;
    db.store.open_spec_round(&OpenSpecRoundInput {
        campaign_id: id.into(),
        expected_generation: 2,
        expected_phase_epoch: 5,
        expected_phase: CampaignPhase::SpecRoundsPending,
        round: 0,
        panel: PanelRoundInput {
            consult_id: id.into(),
            round: 0,
            panel_json: panel_json.into(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "resumed-seating".into(),
            shortfall_json: Some("{\"code\":\"diversity_unmeetable\"}".into()),
            selection_meta_json: None,
        },
        now: 1_700_000_000_200,
    })
}

#[test]
fn open_spec_round_preserves_identical_preselected_panel() {
    let db = TestDb::new("spec-open-identical-round-zero");
    let id = "ct_00000000-0000-4000-98c4-0000seatsame";
    spec_campaign_with_parked_round_zero_panel_round(&db, id);
    let conn = Connection::open(&db.database).unwrap();
    conn.execute(
        "UPDATE panel_round SET admission_snapshot_ref='resumed-seating',
           evidence_watermark=(SELECT next_unit_seq-1 FROM consult WHERE consult_id=?1)
         WHERE consult_id=?1 AND round=0",
        [id],
    )
    .unwrap();
    conn.execute_batch(
        "CREATE TRIGGER forbid_panel_update BEFORE UPDATE ON panel_round
         BEGIN SELECT RAISE(ABORT, 'identical preselected panel was rewritten'); END;",
    )
    .unwrap();

    assert_eq!(
        open_round_zero(&db, id, r#"[{"routeKey":"a/one"}]"#).unwrap(),
        MutationOutcome::Applied
    );
    assert_eq!(
        db.store.get_campaign(id).unwrap().unwrap().phase,
        CampaignPhase::Fanout
    );
    assert_eq!(
        db.store.list_panel_rounds(id).unwrap()[0].panel_json,
        r#"[{"routeKey":"a/one"}]"#
    );
}

#[test]
fn spec_regather_skips_equal_panel_watermark_and_advances_changed_watermark() {
    let db = TestDb::new("spec-regather-watermark-equality");
    let conn = Connection::open(&db.database).unwrap();
    conn.execute_batch(
        "CREATE TABLE regather_panel_updates (consult_id TEXT NOT NULL);
         CREATE TRIGGER count_regather_panel_update AFTER UPDATE ON panel_round
         BEGIN INSERT INTO regather_panel_updates VALUES (NEW.consult_id); END;",
    )
    .unwrap();
    for (id, watermark, expected_writes) in [
        ("ct_00000000-0000-4000-98c4-0000gathersame", 3, 0),
        ("ct_00000000-0000-4000-98c4-0000gatheredit", 2, 1),
    ] {
        spec_campaign_with_parked_round_zero_panel_round(&db, id);
        conn.execute(
            "UPDATE consult SET next_unit_seq=4 WHERE consult_id=?1",
            [id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO panel_round
              (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,evidence_watermark,created_at)
             VALUES (?1,1,'[]','[]','decision',?2,1700000000100)",
            params![id, watermark],
        ).unwrap();
        let record = || {
            db.store
                .record_spec_evidence_regather_without_evidence(
                    id,
                    0,
                    None,
                    "budget_spent",
                    &[],
                    "budget exhausted",
                    1_700_000_000_200,
                )
                .unwrap()
        };
        assert!(record(), "an equal watermark must not skip the outcome row");
        assert!(!record(), "replay returns no new outcome");
        assert_eq!(
            db.store.list_panel_rounds(id).unwrap()[1].evidence_watermark,
            3
        );
        let writes = conn
            .query_row(
                "SELECT count(*) FROM regather_panel_updates WHERE consult_id=?1",
                [id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(writes, expected_writes, "panel writes for {id}");
    }
}

// Resuming a parked round-0 seating opens round 0 over the selection it parked
// with. That opening once INSERTed a second round-0 row and failed on the
// panel_round primary key, which the drive then retried until it gave up.
#[test]
fn open_spec_round_supersedes_a_parked_round_zero_panel_round() {
    let db = TestDb::new("spec-open-parked-round-zero");
    let id = "ct_00000000-0000-4000-98c4-0000seatpark";
    spec_campaign_with_parked_round_zero_panel_round(&db, id);
    let resumed = r#"[{"routeKey":"b/two"}]"#;
    assert_eq!(
        open_round_zero(&db, id, resumed).unwrap(),
        MutationOutcome::Applied
    );
    let campaign = db.store.get_campaign(id).unwrap().unwrap();
    assert_eq!(campaign.phase, CampaignPhase::Fanout);
    assert_eq!(campaign.spec_rounds_used, 1);
    let rounds = db.store.list_panel_rounds(id).unwrap();
    assert_eq!(rounds.len(), 1, "round 0 keeps one panel row");
    assert_eq!(
        rounds[0].panel_json, resumed,
        "the opening's selection replaces the parked one"
    );
    assert_eq!(rounds[0].admission_snapshot_ref, "resumed-seating");
}

// A stored round whose seats were already sent is history, not a parked
// selection: the opening refuses by name instead of overwriting it.
#[test]
fn open_spec_round_refuses_to_overwrite_a_panel_round_with_sent_seats() {
    let db = TestDb::new("spec-open-sent-round-zero");
    let id = "ct_00000000-0000-4000-98c4-0000seatsent";
    spec_campaign_with_parked_round_zero_panel_round(&db, id);
    let conn = Connection::open(&db.database).unwrap();
    conn.execute(
        "INSERT INTO llm_attempt
           (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
            phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
         VALUES ('at-seat-sent-0',?1,'spec','fanout',0,'slot0',1,5,'d',
                 'session-seat-sent-0','send-seat-sent-0','failed',0,0)",
        params![id],
    )
    .unwrap();
    let error = open_round_zero(&db, id, r#"[{"routeKey":"b/two"}]"#)
        .expect_err("a round with sent seats is never overwritten")
        .to_string();
    assert!(error.contains("seats were already sent"), "{error}");
    let rounds = db.store.list_panel_rounds(id).unwrap();
    assert_eq!(rounds.len(), 1);
    assert_eq!(rounds[0].admission_snapshot_ref, "first-seating");
    assert_eq!(
        db.store.get_campaign(id).unwrap().unwrap().phase,
        CampaignPhase::SpecRoundsPending,
        "the refused opening rolls back with the panel untouched"
    );
}

// Migration-052 probe proof: after the migration runs, every round-gating table
// (consult, llm_attempt, panel_round, merge_round) accepts a spec row at round 8
// (the lever's real maximum). The migration's own in-transaction probe inserts
// these same shapes; this asserts the widened CHECKs hold for later writers too,
// so a silently no-opped rebuild (still round<=4) fails here instead of shipping
// the defect.
#[test]
fn migration_052_probe_round_eight_is_accepted_on_all_round_tables() {
    let db = TestDb::new("migration-052-probe");
    let conn = Connection::open(&db.database).unwrap();
    conn.execute(
        "INSERT INTO consult
           (consult_id, consult_kind, consult_role, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('ct_probe052', 'spec', 'standalone', 'probe', '/tmp', '{}', '{}', 'merge', 8, 0, 0, '/tmp', 'fixture-project', 0, NULL)",
        [],
    )
    .expect("consult must accept a spec row at round 8");
    conn.execute(
        "INSERT INTO llm_attempt
           (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
            phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
         VALUES ('at_probe052','ct_probe052','spec','merge',8,'spec-aggregator',1,0,'d',
                 'session-probe052','send-probe052','prepared',0,0)",
        [],
    )
    .expect("llm_attempt must accept a spec row at round 8");
    conn.execute(
        "INSERT INTO panel_round
           (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,
            evidence_watermark,created_at)
         VALUES ('ct_probe052',8,'[]','[]','probe',0,0)",
        [],
    )
    .expect("panel_round must accept a row at round 8");
    conn.execute(
        "INSERT INTO merge_round
           (consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at)
         VALUES ('ct_probe052',8,'[]','{}',0,0)",
        [],
    )
    .expect("merge_round must accept a row at round 8");
    conn.execute("DELETE FROM merge_round WHERE consult_id='ct_probe052'", [])
        .unwrap();
    conn.execute("DELETE FROM panel_round WHERE consult_id='ct_probe052'", [])
        .unwrap();
    conn.execute("DELETE FROM llm_attempt WHERE attempt_id='at_probe052'", [])
        .unwrap();
    conn.execute("DELETE FROM consult WHERE consult_id='ct_probe052'", [])
        .unwrap();
}

// Migration-099 probe proof: after the migration runs, every round-gating table
// (consult, llm_attempt, panel_round, merge_round) accepts a spec row at round 9
// (past the deleted rounds_cap ceiling) and still refuses round -2 (the lower
// bound is unchanged). The migration's own in-transaction probe inserts the
// round-9 shape; this asserts both directions for later writers too, so a
// silently no-opped CHECK rewrite (still round<=8) or a rewrite that dropped
// round>=-1 fails here instead of shipping the defect.
#[test]
fn unbounded_spec_round_accepts_round_nine_and_refuses_round_negative_two() {
    let db = TestDb::new("migration-099-probe");
    let conn = Connection::open(&db.database).unwrap();
    conn.execute(
        "INSERT INTO consult
           (consult_id, consult_kind, consult_role, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('ct_probe099', 'spec', 'standalone', 'probe', '/tmp', '{}', '{}', 'merge', 9, 0, 0, '/tmp', 'fixture-project', 0, NULL)",
        [],
    )
    .expect("consult must accept a spec row at round 9");
    conn.execute(
        "INSERT INTO llm_attempt
           (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
            phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
         VALUES ('at_probe099','ct_probe099','spec','merge',9,'spec-aggregator',1,0,'d',
                 'session-probe099','send-probe099','prepared',0,0)",
        [],
    )
    .expect("llm_attempt must accept a spec row at round 9");
    conn.execute(
        "INSERT INTO panel_round
           (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,
            evidence_watermark,created_at)
         VALUES ('ct_probe099',9,'[]','[]','probe',0,0)",
        [],
    )
    .expect("panel_round must accept a row at round 9");
    conn.execute(
        "INSERT INTO merge_round
           (consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at)
         VALUES ('ct_probe099',9,'[]','{}',0,0)",
        [],
    )
    .expect("merge_round must accept a row at round 9");

    let consult_neg2 = conn.execute(
        "INSERT INTO consult
           (consult_id, consult_kind, consult_role, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, round, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since)
         VALUES ('ct_probe099_neg2', 'spec', 'standalone', 'probe', '/tmp', '{}', '{}', 'merge', -2, 0, 0, '/tmp', 'fixture-project', 0, NULL)",
        [],
    );
    assert_check_refused(consult_neg2, "consult");
    let attempt_neg2 = conn.execute(
        "INSERT INTO llm_attempt
           (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,
            phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
         VALUES ('at_probe099_neg2','ct_probe099','spec','merge',-2,'spec-aggregator',1,0,'d',
                 'session-probe099-neg2','send-probe099-neg2','prepared',0,0)",
        [],
    );
    assert_check_refused(attempt_neg2, "llm_attempt");
    let panel_neg2 = conn.execute(
        "INSERT INTO panel_round
           (consult_id,round,panel_json,runner_up_json,admission_snapshot_ref,
            evidence_watermark,created_at)
         VALUES ('ct_probe099',-2,'[]','[]','probe',0,0)",
        [],
    );
    assert_check_refused(panel_neg2, "panel_round");
    let merge_neg2 = conn.execute(
        "INSERT INTO merge_round
           (consult_id,round,resolved_requests_json,budget_json,input_evidence_watermark,created_at)
         VALUES ('ct_probe099',-2,'[]','{}',0,0)",
        [],
    );
    assert_check_refused(merge_neg2, "merge_round");

    conn.execute("DELETE FROM merge_round WHERE consult_id='ct_probe099'", [])
        .unwrap();
    conn.execute("DELETE FROM panel_round WHERE consult_id='ct_probe099'", [])
        .unwrap();
    conn.execute("DELETE FROM llm_attempt WHERE attempt_id='at_probe099'", [])
        .unwrap();
    conn.execute("DELETE FROM consult WHERE consult_id='ct_probe099'", [])
        .unwrap();
}

fn assert_check_refused(result: rusqlite::Result<usize>, table: &str) {
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("CHECK constraint failed"),
        "{table} must still refuse round -2 with a CHECK failure, got: {error}"
    );
}

use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign as _;
