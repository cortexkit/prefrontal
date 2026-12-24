use super::super::*;
use sha2::{Digest, Sha256};

macro_rules! body {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../test-vectors/broca-step-liveness-1126/",
            $name
        ))
    };
}

const SAMPLES: [(&str, &[u8], LlmRunnerLineageRunState); 6] = [
    (
        "awaiting_response.json",
        body!("awaiting_response.json"),
        LlmRunnerLineageRunState::Active,
    ),
    (
        "completed.json",
        body!("completed.json"),
        LlmRunnerLineageRunState::Completed,
    ),
    (
        "preparing.json",
        body!("preparing.json"),
        LlmRunnerLineageRunState::Active,
    ),
    (
        "retrying.json",
        body!("retrying.json"),
        LlmRunnerLineageRunState::Active,
    ),
    (
        "running_tools.json",
        body!("running_tools.json"),
        LlmRunnerLineageRunState::Active,
    ),
    (
        "streaming.json",
        body!("streaming.json"),
        LlmRunnerLineageRunState::Active,
    ),
];

#[test]
fn broca_step_liveness_sample_bytes_match_sha256sums() {
    let manifest = std::str::from_utf8(body!("SHA256SUMS")).unwrap();
    assert_eq!(manifest.lines().count(), SAMPLES.len());
    for (name, bytes, _) in SAMPLES {
        let digest = format!("{:x}", Sha256::digest(bytes));
        assert!(
            manifest
                .lines()
                .any(|line| { line.split_whitespace().eq([digest.as_str(), name]) }),
            "checksum mismatch for {name}"
        );
    }
}

#[tokio::test]
async fn broca_step_liveness_samples_keep_status_and_step_readable() {
    for (name, bytes, state) in SAMPLES {
        assert_status_readers(name, bytes, state).await;
    }
}

#[tokio::test]
async fn broca_step_liveness_unknown_phase_is_readable() {
    let mut reply: Value = serde_json::from_slice(body!("streaming.json")).unwrap();
    reply["result"]["step"]["phase"] = json!("waiting_for_moonrise");
    let bytes = serde_json::to_vec(&reply).unwrap();
    assert_status_readers("unknown phase", &bytes, LlmRunnerLineageRunState::Active).await;
}

async fn assert_status_readers(name: &str, bytes: &[u8], state: LlmRunnerLineageRunState) {
    // The head's scoped port reads run.status as Value, then the inbox checks for a refusal.
    let raw: Value = cortexkit_role_llm_runner::wire::read_reply(bytes)
        .unwrap_or_else(|error| panic!("{name}: raw head status: {error}"));
    assert_eq!(raw["state"], serde_json::to_value(state).unwrap(), "{name}");
    assert!(
        crate::inbox::runner_head::run_status_prewrite_refusal(&raw).is_none(),
        "{name}"
    );

    let root = Path::new("/synthetic");
    let scope =
        subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
    // Without send_status, unknown-send recovery reads only run.status.
    let mut describe = crate::broca_contract_0748_fixtures::result(
        crate::broca_contract_0748_fixtures::DESCRIBES[0].1,
    );
    describe["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != "send_status");
    let runner = broca_generation_tests::consumer_with_description(
        bytes,
        &serde_json::to_vec(&describe).unwrap(),
    );
    assert!(
        runner
            .unknown_send_resolution(root, name, "send", None, Some("r1"))
            .await
            .unwrap_or_else(|error| panic!("{name}: unknown send status: {error}"))
            .is_none(),
        "{name}: a status with no delivery receipt did not settle a send"
    );

    let snapshots = [
        (
            "status_snapshot",
            runner.status_snapshot(root, name, Some("r1")).await,
        ),
        (
            "status_snapshot_in",
            runner
                .status_snapshot_in(root, name, Some("r1"), Some(&scope))
                .await,
        ),
        (
            "run_or_session_status_snapshot",
            runner
                .run_or_session_status_snapshot(root, name, Some("r1"))
                .await,
        ),
        (
            "prompt_status_snapshot",
            runner
                .prompt_status_snapshot(root, name)
                .await
                .map_err(|error| msg(error.reason)),
        ),
    ];
    let mut without_liveness = raw.clone();
    if let Some(step) = without_liveness
        .get_mut("step")
        .and_then(Value::as_object_mut)
    {
        for key in [
            "phase",
            "idle_deadline_ms",
            "content_deadline_ms",
            "last_event_at_ms",
        ] {
            step.remove(key);
        }
    }
    let baseline = decode_run_status_reply_for_test(without_liveness);
    for (reader, status) in snapshots {
        let mut status = status.unwrap_or_else(|error| panic!("{name}: {reader}: {error}"));
        let label = format!("{name}: {reader}");
        assert_eq!(status.state, Some(state), "{label}");
        assert!(status.error.is_none(), "{label}");
        assert_eq!(
            status.step.is_some(),
            state == LlmRunnerLineageRunState::Active,
            "{label}"
        );
        if let Some(step) = &status.step {
            assert_eq!(step.step_id, 1, "{label}");
        }
        // Some entry points supply the requested run ID when Broca omits it.
        assert!(
            status.run_id.as_deref().is_none_or(|run| run == "r1"),
            "{label}"
        );
        status.run_id = None;
        assert_eq!(status, baseline, "{label}");
    }
}
