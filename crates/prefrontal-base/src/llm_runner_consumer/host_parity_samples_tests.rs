use super::*;
use crate::test_support::runner::ScriptedBroca;
use sha2::{Digest, Sha256};

mod claude_code;
mod pi_delivery;
mod pi_shared;
mod restart_resume;

const PI_SHARED: &str = "pi-shared-groups-v1";
const PI_DELIVERY: &str = "synthetic-readers-v1/pi-delivery-groups-v1";
const PI_LIMITS: &str = "pi-run-limits-v1";
const CLAUDE: &str = "claude-code-groups-v1";
const THALAMUS_RESUME: &str = "thalamus-resume-reply-v1";
const BROCA_RESUME: &str = "broca-restart-resume-v1";
const SESSION: &str = "sample";

fn root() -> &'static Path {
    Path::new("/synthetic")
}

fn vectors(set: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set)
}

fn sample(set: &str, name: &str) -> Value {
    let path = vectors(set).join(format!("{name}.json"));
    let bytes = std::fs::read(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
    if set == CLAUDE {
        return crate::test_support::steer_frame_claude_code::frame_json(
            std::str::from_utf8(&bytes).unwrap(),
        );
    }
    serde_json::from_slice(&bytes).unwrap_or_else(|err| panic!("{}: {err}", path.display()))
}

// Captures are body-only. Only the transport supplies the RPC envelope or module error.
fn runner(set: &str, replies: &[(&'static str, Result<Value, Value>)]) -> Arc<ScriptedBroca> {
    let replies: BTreeMap<_, _> = replies.iter().cloned().collect();
    let wire = ScriptedBroca::new(Arc::new(move |_, request| {
        let method = request["method"].as_str().unwrap();
        let reply = replies
            .get(method)
            .unwrap_or_else(|| panic!("unexpected call: {request}"))
            .clone();
        Box::pin(async move { reply })
    }));
    *wire.description.lock().unwrap() = sample(set, "role-describe");
    wire
}

fn send_reply(method: &str, value: &Value) -> LlmRunnerSendReply {
    let bytes = serde_json::to_vec(&json!({"result": value})).unwrap();
    decode_send_reply_envelope(method, &bytes).unwrap()
}

fn module_error(method: &str, body: &Value) -> LlmRunnerConsumerError {
    mapped_module_error(method, serde_json::from_value(body.clone()).unwrap())
}

#[test]
fn captures_match_their_recorded_manifests() {
    for (set, expected, count) in [
        (
            PI_SHARED,
            "1d5f4d00fe1c977f76a24f66ba43bc4583fd9f0b1574676ebfc552d65fb2cba1",
            22,
        ),
        (
            PI_DELIVERY,
            "2c57b4343797d5dbfca9cae2575cdcfea092a1d772c2703ccc163a7479701ea0",
            8,
        ),
        (
            PI_LIMITS,
            "a95c08ae11fb5248de50cbf9413eb272e10164258a0cbcb8c27262f7ee86561c",
            5,
        ),
        (
            CLAUDE,
            "a0e015603a1dbed483e5d71927655bd9aba71238e312709fdfcdbe430c6fbe2d",
            26,
        ),
        (
            THALAMUS_RESUME,
            "12a7b841bf2a2e341f2d8322fa599c8bb300519f18772b8129aebfbbcafe8b1f",
            3,
        ),
        (
            BROCA_RESUME,
            "c7dafe7b389181d5b2e9d3997412e9c087a1f630c6c768e5bc193f230d3af4e8",
            14,
        ),
    ] {
        let dir = vectors(set);
        let manifest = std::fs::read(dir.join("SHA256SUMS")).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&manifest)),
            expected,
            "{set}"
        );
        let manifest = std::str::from_utf8(&manifest).unwrap();
        assert_eq!(manifest.lines().count(), count, "{set}");
        for line in manifest.lines() {
            let (expected, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(dir.join(name)).unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(&bytes)),
                expected,
                "{set}/{name}"
            );
        }
    }
}

#[test]
fn restart_resends_decode_as_the_original_paused_run() {
    for (body, run_id, delivered) in crate::runner_restart_resume_samples::send_cases() {
        let reply = send_reply("session.send", &body);
        assert_eq!(
            reply.response,
            LlmRunnerSendResponse::Paused {
                run_id: run_id.into(),
                pause_reason: "restart".into(),
            }
        );
        assert_eq!(
            reply.delivered,
            delivered.then_some(LlmRunnerDeliveredAs::Turn)
        );
    }
}

#[tokio::test]
async fn descriptions_negotiate_groups_and_name_their_operations() {
    use crate::fetch_plan::{admission::describe_advertises_plans, plan::StepHooks};
    let cases: [(&str, &[&str], &[&str]); 4] = [
        (
            PI_SHARED,
            &[
                "head_sender",
                "turn_directives",
                "rich_ui_stamp",
                "system_text_default",
                "run_usage",
                "session_usage",
            ],
            &["session.head", "session.send", "run.result", "run.status"],
        ),
        (
            PI_DELIVERY,
            &[
                "retract",
                "interrupt",
                "user_commands",
                "streaming",
                "retention",
            ],
            &[
                "session.retract",
                "session.user_command",
                "session.user_command_status",
                "session.subscribe",
            ],
        ),
        (
            PI_LIMITS,
            &["plan_notes", "max_steps", "max_output_tokens"],
            &["session.send", "run.result"],
        ),
        (
            CLAUDE,
            &["send_ids", "call_yield", "notice_yield"],
            &[
                "session.send",
                "session.send_status",
                "session.read",
                "session.history",
                "run.status",
            ],
        ),
    ];
    for (set, groups, ops) in cases {
        let wire = runner(set, &[]);
        let consumer = wire.consumer();
        let description = consumer.read_role_description().await.unwrap();
        assert!(describe_advertises_plans(&description), "{set}");
        for group in groups {
            assert!(
                consumer.mode3_feature_advertised(group).await,
                "{set}: {group}"
            );
        }
        let major = description["majors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|major| major["version"] == "llm-runner/v1")
            .unwrap();
        for op in ops {
            assert!(
                major["ops"].as_array().unwrap().contains(&json!(op)),
                "{set}: {op}"
            );
        }
        assert_eq!(
            StepHooks::from_describe(&description),
            StepHooks {
                pre_user: true,
                ..Default::default()
            }
        );
        if set == CLAUDE {
            for group in ["tool_versions", "refresh_relaunch"] {
                assert!(!consumer.mode3_feature_advertised(group).await, "{group}");
            }
        }
    }
}
