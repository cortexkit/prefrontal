//! The hosted harnesses' recorded answers with the exact causes of a refusal, an ended turn
//! and a wait. What a worker's or a Fonso's reader decides must not depend on them.
use super::*;
use crate::inbox::{
    broca::send_error_verdict,
    runner_head::{final_refusal, refusal_return_cause, run_status_prewrite_refusal},
};
use cortexkit_role_llm_runner::{read::HeadMeta, wire::read_reply};
use std::path::PathBuf;

fn recorded(set: &str) -> Vec<(String, Value)> {
    let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set);
    let mut files: Vec<_> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|kind| kind == "json"))
        .flat_map(|path| {
            let name = path.file_stem().unwrap().to_str().unwrap().to_owned();
            let value: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            if name == "cases" {
                value
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(name, case)| (name.clone(), case.clone()))
                    .collect()
            } else {
                vec![(name, value)]
            }
        })
        .collect();
    files.sort_by(|a, b| a.0.cmp(&b.0));
    files
}

fn without_causes(value: &Value) -> Value {
    match value {
        Value::Object(members) => members
            .iter()
            .filter(|(name, _)| !matches!(name.as_str(), "causes" | "last_run_causes"))
            .map(|(name, value)| (name.clone(), without_causes(value)))
            .collect(),
        Value::Array(items) => items.iter().map(without_causes).collect(),
        other => other.clone(),
    }
}

fn leaked(value: &Value) -> &'static [u8] {
    Box::leak(serde_json::to_vec(value).unwrap().into_boxed_slice())
}

async fn snapshot(status: &Value) -> Value {
    let core =
        crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReplies {
            status: leaked(status),
            head: b"{}",
        }));
    let snapshot = core
        .status_snapshot(Path::new("/synthetic"), "sample", Some("sample-run"))
        .await
        .unwrap();
    serde_json::to_value(snapshot).unwrap()
}

#[tokio::test]
async fn causes_change_nothing_that_a_reader_decides() {
    let mut read = [0; 4];
    for set in [
        "thalamus-causes-v1",
        "thalamus-causes-waits-v1",
        "thalamus-effort-unavailable-v1",
    ] {
        for (name, case) in recorded(set) {
            let plain = without_causes(&case);
            // The one case in which the program gave no reason.
            assert_eq!(plain == case, name == "missing", "{name}");
            if let Some(refusal) = case.get("session.send") {
                read[0] += 1;
                let decided = |value: &Value| {
                    let body: subc_protocol::ErrorBody =
                        serde_json::from_value(value.clone()).unwrap();
                    let reply = Err(body.clone());
                    format!(
                        "{:?} {:?} {:?}",
                        send_error_verdict(&LlmRunnerConsumerError::Module {
                            method: "session.send".into(),
                            code: body.code,
                            message: body.message,
                            detail: None,
                        }),
                        refusal_return_cause(&reply, 1_000_000),
                        final_refusal(&reply).map(|body| body.code.clone()),
                    )
                };
                assert_eq!(decided(refusal), decided(&plain["session.send"]), "{name}");
            }
            if let Some(status) = case.get("run.status") {
                read[1] += 1;
                let plain = &plain["run.status"];
                assert_eq!(
                    without_causes(&snapshot(status).await),
                    snapshot(plain).await,
                    "{name}"
                );
                let refused = |status| run_status_prewrite_refusal(status).map(|body| body.code);
                assert_eq!(refused(status), refused(plain), "{name}");
            }
            if let Some(status) = case.get("session.send_status") {
                read[2] += 1;
                let decoded = |value: &Value| {
                    let envelope = serde_json::to_vec(&json!({ "result": value })).unwrap();
                    decode_send_reply_envelope("session.send_status", &envelope).unwrap()
                };
                assert_eq!(
                    decoded(status),
                    decoded(&plain["session.send_status"]),
                    "{name}"
                );
            }
            if let Some(head) = case.get("session.head") {
                read[3] += 1;
                let meta = |value: &Value| {
                    let envelope = serde_json::to_vec(&json!({ "result": value })).unwrap();
                    let meta: HeadMeta = read_reply(&envelope).unwrap();
                    without_causes(&serde_json::to_value(meta).unwrap())
                };
                assert_eq!(meta(head), meta(&plain["session.head"]), "{name}");
            }
        }
    }
    assert_eq!(read, [4, 16, 8, 10]);
}

/// The program may have begun the turn before it rejected the effort, so sending the message again
/// could deliver it twice.
#[test]
fn a_rejected_effort_is_never_sent_again() {
    for (name, case) in recorded("thalamus-effort-unavailable-v1") {
        assert!(
            run_status_prewrite_refusal(&case["run.status"]).is_none(),
            "{name}"
        );
    }
}

/// Each agent program words a safety refusal in its own way and ends the run with another
/// `finish`. The provider code is the same in all four, and the note after a blocked reply
/// goes by it alone.
#[tokio::test]
async fn every_programs_safety_refusal_is_recognized() {
    use prefrontal_core::manager::provider_policy::ProviderPolicyRefusal;
    let recorded = recorded("thalamus-content-refusal-v1");
    assert_eq!(recorded.len(), 4);
    for (name, status) in recorded {
        let read = snapshot(&status).await;
        let refusal = ProviderPolicyRefusal::from_error("sample", &read["error"], 1)
            .unwrap_or_else(|| panic!("{name}: {read}"));
        assert_eq!(refusal.provider_code, "content_filter", "{name}");
        assert_eq!(read["error"]["class"], "permanent", "{name}");
    }
}
