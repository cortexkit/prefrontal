use std::collections::BTreeMap;
use std::path::PathBuf;

use prefrontal_bus_rig::{
    check_permission_golden, require_recorded_a9_for_edit, run_queued_herd, ArmId,
    BurstThenPacedLimiter, FProvEvidence, FProvPlan, NoLimiter, ReportError, ResultStatus,
    RigReport, SkipRecord, SlidingWindowLimiter, REQUIRED_ARMS,
};

fn complete_f_prov() -> FProvEvidence {
    FProvEvidence {
        account: "box_goldenfixture".into(),
        stream_count: 11,
        census_bucket: "CK_BOX_GOLDENFIXTURE_CENSUS".into(),
        durable_consumers: 9,
        declared_durable_consumers: 9,
        minted_credentials: 3,
        declared_credentials: 3,
        census_keys: 3,
        census_written_before_first_publish: true,
    }
}

fn passed_controls(arm: ArmId) -> Vec<(&'static str, bool)> {
    arm.declared_controls()
        .iter()
        .map(|control| (*control, true))
        .collect()
}

#[test]
fn incomplete_f_prov_cannot_unlock_arm_results() {
    let mut report = RigReport::new();
    let mut incomplete = complete_f_prov();
    incomplete.declared_durable_consumers += 1;
    assert_eq!(
        report.record_f_prov(incomplete),
        Err(ReportError::InvalidFProv)
    );
}

#[test]
fn f_prov_requires_the_exact_declared_stream_count() {
    assert!(complete_f_prov().validates());
    for stream_count in [0, 6, 8, 9, 10, 12] {
        let mut evidence = complete_f_prov();
        evidence.stream_count = stream_count;
        assert!(!evidence.validates(), "{stream_count} streams");
    }
}

#[test]
fn arm_result_without_f_prov_fails_the_rig() {
    let mut report = RigReport::new();
    let error = report
        .record_result(
            ArmId::A4DurabilityFanoutRekey,
            ResultStatus::Passed,
            "would otherwise pass",
            passed_controls(ArmId::A4DurabilityFanoutRekey),
        )
        .expect_err("a result without F-PROV must fail");
    assert_eq!(
        error,
        ReportError::ResultWithoutFProv {
            arm: ArmId::A4DurabilityFanoutRekey
        }
    );
}

#[test]
fn unnamed_skip_and_missing_declared_control_fail_the_rig() {
    assert_eq!(
        SkipRecord::named("spawn stream", "", None),
        Err(ReportError::UnnamedSkip)
    );

    let mut report = RigReport::new();
    report.record_f_prov(complete_f_prov()).unwrap();
    let error = report
        .record_result(
            ArmId::A8Sentinel,
            ResultStatus::Passed,
            "incomplete controls",
            [("misrouted-reply-reports-down", true)],
        )
        .expect_err("a partial control set must fail");
    assert!(matches!(
        error,
        ReportError::ControlSetMismatch {
            arm: ArmId::A8Sentinel,
            ..
        }
    ));
}

#[test]
fn every_required_arm_has_a_named_disposition_and_declared_controls() {
    let mut report = RigReport::new();
    // A1 records before F-PROV exists: its result does not depend on that fixture.
    report
        .record_result(
            ArmId::A1SupervisedLifecycle,
            ResultStatus::Passed,
            "fixture result",
            passed_controls(ArmId::A1SupervisedLifecycle),
        )
        .unwrap();
    report.record_f_prov(complete_f_prov()).unwrap();
    for arm in REQUIRED_ARMS
        .iter()
        .filter(|arm| **arm != ArmId::A1SupervisedLifecycle)
    {
        report
            .record_result(
                *arm,
                ResultStatus::Passed,
                "fixture result",
                passed_controls(*arm),
            )
            .unwrap();
    }
    report.validate().unwrap();
}

#[test]
fn f_prov_declares_every_credential_and_durable_with_constants() {
    let plan = FProvPlan::golden_fixture().unwrap();
    assert_eq!(plan.credentials.len(), 3);
    assert_eq!(plan.consumers.len(), 9);
    assert_eq!(
        plan.credentials
            .iter()
            .map(|credential| credential.module_id.as_str())
            .collect::<Vec<_>>(),
        ["ckbus", "module_gold_a", "module_gold_b"]
    );
    for consumer in &plan.consumers {
        assert_eq!(consumer.ack_wait.as_secs(), 30);
        if consumer.stream.ends_with("_EFFECT") {
            assert_eq!(consumer.max_deliver, 5);
        } else {
            assert_eq!(consumer.max_deliver, -1);
        }
    }
}

#[test]
fn rekey_preserves_consumer_names_but_delete_and_recreate_does_not() {
    let original = FProvPlan::golden_fixture().unwrap();
    let original_participant = original
        .credentials
        .iter()
        .find(|credential| credential.module_id == "module_gold_a")
        .unwrap()
        .clone();

    let rekeyed_plan = original
        .remint_membership(
            "module_gold_a",
            "participant_gold_a_rotated",
            &["room_gold_joined"],
        )
        .unwrap();
    let rekeyed_credential = rekeyed_plan
        .credentials
        .iter()
        .find(|credential| credential.module_id == "module_gold_a")
        .unwrap();
    assert_eq!(
        rekeyed_credential.generation,
        original_participant.generation
    );
    assert_eq!(rekeyed_credential.epoch, original_participant.epoch + 1);
    assert_eq!(rekeyed_credential.bound_rooms, ["room_gold_joined"]);
    assert_eq!(rekeyed_credential.record_name, "nats.module_gold_a.g7.e1");
    assert_ne!(
        rekeyed_credential.record_name, "nats.module_gold_a.g8.e0",
        "membership re-mint must not consume the next spawn record"
    );
    let original_names = original
        .consumers
        .iter()
        .filter(|consumer| consumer.durable == "c_agent_gold_a")
        .map(|consumer| (&consumer.stream, &consumer.durable))
        .collect::<Vec<_>>();
    let rekeyed_names = rekeyed_plan
        .consumers
        .iter()
        .filter(|consumer| consumer.durable == "c_agent_gold_a")
        .map(|consumer| (&consumer.stream, &consumer.durable))
        .collect::<Vec<_>>();
    assert_eq!(original_names, rekeyed_names);

    let mut recreated = original_participant;
    recreated.module_id = "module_gold_recreated".into();
    recreated.record_name = "nats.module_gold_recreated.g1.e0".into();
    recreated.generation = 1;
    recreated.epoch = 0;
    recreated.bound_agents = vec!["agent_gold_recreated".into()];
    let recreated_plan = FProvPlan::new(
        original.account.clone(),
        vec![original.credentials[0].clone(), recreated],
    )
    .unwrap();
    assert!(recreated_plan
        .consumers
        .iter()
        .all(|consumer| consumer.durable != "c_agent_gold_a"));
}

#[test]
fn cold_start_herd_checks_the_admission_schedule_without_claiming_bus_outcomes() {
    let conforming = run_queued_herd(&mut SlidingWindowLimiter::normative());
    assert!(conforming.passes_normative_admission_bound());
    assert_eq!(conforming.max_in_normative_window(), 16);
    assert_eq!(conforming.delayed_observations, 16);
    let debug = format!("{conforming:?}");
    assert!(!debug.contains("authenticated_publishes"));
    assert!(!debug.contains("unavailable_failures"));

    let removed = run_queued_herd(&mut NoLimiter);
    assert!(removed.max_in_normative_window() > 16);

    let paced = run_queued_herd(&mut BurstThenPacedLimiter::rate_16_after_burst_16());
    assert_eq!(paced.admissions[15], std::time::Duration::ZERO);
    assert_eq!(
        paced.admissions[16],
        std::time::Duration::from_nanos(62_500_000)
    );
    assert_eq!(paced.admissions[31], std::time::Duration::from_secs(1));
    assert!(paced.max_in_normative_window() > 16);
    assert!(!paced.passes_normative_admission_bound());
}

#[test]
fn a9_regenerates_pinned_literals_and_a_skip_cannot_authorize_a_golden_edit() {
    let golden =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/grants/permission_golden.txt");
    let checked = check_permission_golden(&golden).unwrap();
    assert!(checked.is_exact());
    for literal in [
        "box_goldenfixture",
        "ckbus",
        "agent_gold_a",
        "agent_gold_b",
        "room_gold_bound",
        "room_gold_unbound",
    ] {
        assert!(checked.generated.contains(literal));
    }
    assert!(require_recorded_a9_for_edit("same", "same", false).is_ok());
    assert!(require_recorded_a9_for_edit("old", "new", false).is_err());
    assert!(require_recorded_a9_for_edit("old", "new", true).is_ok());
}

#[test]
fn census_value_schema_keeps_generation_and_epoch_separate() {
    let plan = FProvPlan::golden_fixture().unwrap();
    let process = plan
        .credentials
        .iter()
        .find(|credential| credential.module_id == "module_gold_a")
        .unwrap();
    let encoded = serde_json::to_value(prefrontal_bus_rig::CensusValue::from(process)).unwrap();
    assert_eq!(encoded["spawn_generation"], 7);
    assert_eq!(encoded["credential_epoch"], 0);
    assert_eq!(encoded["identities"], serde_json::json!(["agent_gold_a"]));
    assert_eq!(
        encoded["schema_versions"],
        serde_json::to_value(BTreeMap::from([("message-plane", 1)])).unwrap()
    );
}
