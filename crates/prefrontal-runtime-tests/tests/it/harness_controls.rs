use std::sync::atomic::{AtomicU64, Ordering};

use prefrontal_core::harness::{ControlSupport, ControlVerb, EmulationStrategy};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_module::harness_controls::{
    capability_report, dispatch, route, ControlRoute, HarnessKind, HostEffect, RunnerOperation,
    CONTROL_VERBS, OP_CAPABILITIES,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::Value;

static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Deserialize)]
struct ContractFixture {
    vectors: Vec<ContractVector>,
}

#[derive(Debug, Deserialize)]
struct ContractVector {
    name: String,
    request: Value,
    reply: Option<Value>,
    error: Option<ExpectedError>,
}

#[derive(Debug, Deserialize)]
struct ExpectedError {
    code: String,
    message: String,
}

fn fixture() -> ContractFixture {
    serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/harness_controls/contract_vectors.json"
    ))
    .expect("decode harness control vectors")
}

fn fresh_store() -> AlfonsoCoreStore {
    let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos();
    let path = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-harness-controls-{}-{serial}-{nanos}.sqlite",
        std::process::id()
    ));
    prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        &format!("harness-controls-test-{}-{serial}", std::process::id()),
        path.to_string_lossy(),
    ))
    .expect("open harness control fixture store")
}

fn seed_session(
    store: &AlfonsoCoreStore,
    task_id: &str,
    session_id: &str,
    substrate: Option<&str>,
) {
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.to_owned(),
                substrate: substrate.map(str::to_owned),
                status_snapshot: "running".to_owned(),
                task_state: Some("running".to_owned()),
                ..Default::default()
            },
            1,
        )
        .expect("record fixture task");
    store
        .set_task_session(task_id, session_id, task.row_version, 2)
        .expect("bind fixture session");
}

fn seeded_store() -> AlfonsoCoreStore {
    let store = fresh_store();
    seed_session(&store, "bg_opencode", "ses_opencode", Some("opencode"));
    seed_session(&store, "bg_broca", "ses_broca", Some("broca"));
    store
}

fn assert_vector(store: &AlfonsoCoreStore, vector: &ContractVector) {
    let outcome = dispatch(OP_CAPABILITIES, vector.request.clone(), store);
    match (outcome, vector.reply.as_ref(), vector.error.as_ref()) {
        (Ok(reply), Some(expected), None) => assert_eq!(
            serde_json::to_vec(&reply).expect("serialize live reply"),
            serde_json::to_vec(expected).expect("serialize committed reply"),
            "reply bytes for vector {}",
            vector.name
        ),
        (Err(error), None, Some(expected)) => {
            let live = serde_json::json!({
                "code": error.code,
                "message": error.message,
            });
            let committed = serde_json::json!({
                "code": expected.code,
                "message": expected.message,
            });
            assert_eq!(
                serde_json::to_vec(&live).expect("serialize live refusal"),
                serde_json::to_vec(&committed).expect("serialize committed refusal"),
                "refusal bytes for vector {}",
                vector.name
            );
        }
        (outcome, reply, error) => panic!(
            "vector {} outcome mismatch: outcome={outcome:?}, reply={reply:?}, error={error:?}",
            vector.name
        ),
    }
}

#[test]
fn harness_capabilities_contract_vectors_are_producer_real() {
    let store = seeded_store();
    let fixture = fixture();
    assert_eq!(fixture.vectors.len(), 4, "vector census is contractual");
    for vector in &fixture.vectors {
        assert_vector(&store, vector);
    }
}

#[test]
fn capability_report_derives_from_routing_table_never_hand_written() {
    let fixture = fixture();
    for (name, session_id, harness) in [
        (
            "opencode_capabilities",
            "ses_opencode",
            HarnessKind::Opencode,
        ),
        ("broca_capabilities", "ses_broca", HarnessKind::Broca),
    ] {
        let committed = fixture
            .vectors
            .iter()
            .find(|vector| vector.name == name)
            .and_then(|vector| vector.reply.as_ref())
            .expect("committed capability reply");
        let derived = serde_json::to_value(capability_report(session_id, harness))
            .expect("serialize derived capability report");
        assert_eq!(
            serde_json::to_vec(&derived).expect("serialize derived reply"),
            serde_json::to_vec(committed).expect("serialize committed reply"),
            "derived capability bytes for {name}"
        );
    }
}

#[test]
fn stored_unregistered_substrate_refuses_harness_unknown() {
    let store = fresh_store();
    seed_session(
        &store,
        "bg_unknown_substrate",
        "ses_unknown_substrate",
        Some("unregistered_harness"),
    );
    let error = dispatch(
        OP_CAPABILITIES,
        serde_json::json!({ "session_id": "ses_unknown_substrate" }),
        &store,
    )
    .expect_err("an unregistered substrate must not be guessed");
    assert_eq!(error.code, "harness_unknown");
}

#[test]
fn routing_table_census_has_exactly_one_route_for_each_harness_control_pair() {
    let mut routed_pairs = 0;
    for harness in HarnessKind::ALL {
        for control in CONTROL_VERBS {
            let _single_route = route(harness, control);
            routed_pairs += 1;
        }
    }
    assert_eq!(HarnessKind::ALL.len(), 3);
    assert_eq!(CONTROL_VERBS.len(), 5);
    assert_eq!(routed_pairs, 15);
}

#[test]
fn routing_table_names_the_existing_execution_seams() {
    assert_eq!(
        route(HarnessKind::Opencode, ControlVerb::Abort),
        ControlRoute::HostEffect(HostEffect::AbortSession)
    );
    assert_eq!(HostEffect::AbortSession.effect_type(), "abort_session");
    for control in [
        ControlVerb::ModelSwitch,
        ControlVerb::Steer,
        ControlVerb::Prompt,
    ] {
        assert_eq!(
            route(HarnessKind::Opencode, control),
            ControlRoute::HostEffect(HostEffect::PromptSession)
        );
    }
    assert_eq!(HostEffect::PromptSession.effect_type(), "prompt_session");
    assert_eq!(
        route(HarnessKind::Opencode, ControlVerb::Enqueue),
        ControlRoute::EmulatedEnqueue {
            strategy: "turn_end_trigger",
        }
    );
    assert_eq!(
        route(HarnessKind::Broca, ControlVerb::Abort),
        ControlRoute::RunnerOp(RunnerOperation::AbortSessionIdempotent)
    );
    assert_eq!(
        RunnerOperation::AbortSessionIdempotent.effect_type(),
        "abort_session"
    );
    assert_eq!(
        RunnerOperation::AbortSessionIdempotent.wire_ops(),
        ["session.retract", "run.cancel"]
    );
    assert_eq!(
        route(HarnessKind::Broca, ControlVerb::Prompt),
        ControlRoute::RunnerOp(RunnerOperation::SessionSend)
    );
    assert_eq!(RunnerOperation::SessionSend.effect_type(), "prompt_session");
    assert_eq!(RunnerOperation::SessionSend.wire_ops(), ["session.send"]);
    assert_eq!(
        route(HarnessKind::Broca, ControlVerb::Steer),
        ControlRoute::EmulatedSteer {
            default: EmulationStrategy::EnqueueNextTurn,
        }
    );
    for control in [
        ControlVerb::Prompt,
        ControlVerb::Abort,
        ControlVerb::ModelSwitch,
        ControlVerb::Steer,
        ControlVerb::Enqueue,
    ] {
        assert_eq!(
            route(HarnessKind::Pi, control),
            ControlRoute::PiNative(control)
        );
    }
}

#[test]
fn pi_capabilities_describe_native_controls_but_not_part_delta() {
    let report = capability_report("ses_pi", HarnessKind::Pi);
    assert_eq!(report.part_delta, ControlSupport::Unsupported);
    let capabilities = report.controls;
    assert_eq!(capabilities.prompt, ControlSupport::Native);
    assert_eq!(capabilities.abort, ControlSupport::Native);
    assert_eq!(capabilities.model_switch, ControlSupport::Native);
    assert_eq!(capabilities.steer, ControlSupport::Native);
    assert_eq!(capabilities.enqueue, ControlSupport::Native);
}

#[test]
fn stored_session_resolution_uses_manager_substrate_vocabulary_and_prefix() {
    let store = fresh_store();
    seed_session(&store, "bg_broca", "ses_broca", Some("broca"));
    let report = dispatch(
        OP_CAPABILITIES,
        serde_json::json!({ "session_id": "alfonso:ses_broca" }),
        &store,
    )
    .expect("resolve prefixed Broca session");
    assert_eq!(report["session_id"], "alfonso:ses_broca");
    assert_eq!(report["controls"]["steer"]["kind"], "emulated");
}
