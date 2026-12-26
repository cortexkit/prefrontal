//! A spec campaign's frozen pictures, from the stored evidence to the seat's send.

use super::seat_module_hooks::{drive, reread, seat, sends, Broca};
use prefrontal_base::fetch_plan::plan::plan_identity;
use prefrontal_base::test_support::runner::ScriptedBroca;
use prefrontal_campaign::campaign::scaffolding::sha256_bytes;
use prefrontal_campaign::consult::repository_session;
use prefrontal_campaign::consult::runtime::seed_frozen_include_evidence;
use prefrontal_campaign::consult::service_items::{
    FrozenEvidenceInclude, PreparedEvidenceSnapshot,
};
use prefrontal_core::consult::{
    payload_digest, ConsultKind, ConsultPhase, ConsultStore, LlmAttemptState,
    PrepareLlmAttemptInput,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const PNG: &[u8] = b"\x89PNG\r\n\x1a\n";
const PATH: &str = "shots/settings.png";

/// A runner that takes pictures and numbers its uploads across all sessions.
fn picture_runner(mut description: Value) -> Broca {
    let uploads = Arc::new(AtomicUsize::new(0));
    let broca = ScriptedBroca::new(Arc::new(move |_, request| {
        let uploads = uploads.clone();
        Box::pin(async move {
            let params = &request["params"];
            Ok(match request["method"].as_str().unwrap() {
                "session.adopt" => json!({
                    "applied_plan_digest": plan_identity(&params["plan"]).unwrap(),
                    "owner_bound": true,
                }),
                "session.upload_begin" => {
                    let number = uploads.fetch_add(1, Ordering::SeqCst) + 1;
                    json!({"upload_id": format!("upload-{number}")})
                }
                "session.upload_append" => json!({"received": PNG.len()}),
                "session.upload_commit" => json!({
                    "state": "committed",
                    "bytes": PNG.len(),
                    "mime": "image/png",
                    "sha256": sha256_bytes(PNG),
                }),
                "session.baseline" => json!({"state": "not_yet"}),
                "session.send" => json!({"state": "active", "run_id": "picture-run"}),
                "session.plan_view" => json!({}),
                other => panic!("unexpected picture seat call {other}"),
            })
        })
    }));
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("adopt_open"));
    *broca.description.lock().unwrap() = description;
    broca
}

/// The picture is only in the store, so the seat has to find it there. A retry in a
/// session of its own repeats the first seat's context and must stage it again: the
/// first session's uploads and plan are of no use in another one.
#[tokio::test]
async fn a_stored_picture_is_attached_to_the_seats_send_and_again_in_a_retrys_session() {
    let subject = "slot0:mock/model";
    let (rt, attempt, runner) = seat(ConsultKind::Spec, ConsultPhase::Fanout, subject);
    let description = runner.description.lock().unwrap().clone();
    let runner = picture_runner(description);
    rt.work
        .set_llm_runner_consumer_for_test(runner.consumer_with_store(rt.store.clone()));
    seed_frozen_include_evidence(
        rt.store.as_ref(),
        &attempt.consult_id,
        &PreparedEvidenceSnapshot {
            head_sha: String::new(),
            revision: None,
            includes: vec![FrozenEvidenceInclude {
                record: serde_json::from_value(json!({
                    "path": PATH, "sha256": sha256_bytes(PNG), "bytes": PNG.len(), "image": true,
                }))
                .unwrap(),
                bytes: PNG.to_vec(),
            }],
            named_paths: Vec::new(),
            draft_evidence_paths: None,
            comparison: None,
            package_ceiling_estimates: Default::default(),
        },
    )
    .unwrap();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt SET input_evidence_watermark=1,
               registry_context_json=json_set(COALESCE(registry_context_json,'{}'),
                 '$.repositorySession',json('{\"version\":1,\"pictureSeat\":true}'))
             WHERE attempt_id=?1",
            [&attempt.attempt_id],
        )
        .unwrap();

    let attached = |upload: &str| json!([{"type": "upload", "upload_id": upload}]);
    let note = format!("Picture {PATH:?} ({} bytes): attached", PNG.len());
    let sent = drive(&rt, &reread(&rt, &attempt.attempt_id)).await;
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
    let send = sends(&runner).remove(0);
    assert_eq!(send["content"], attached("upload-1"));
    assert!(send["prompt"].as_str().unwrap().contains(&note), "{send}");
    assert!(send.get("plan").is_none(), "{send}");

    let mut payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    payload["send_id"] = json!("send-seat-retry");
    let retry = PrepareLlmAttemptInput {
        attempt_id: format!("{}-retry", attempt.attempt_id),
        consult_id: attempt.consult_id.clone(),
        phase: attempt.phase,
        round: attempt.round,
        subject_key: "slot1:mock/model".into(),
        attempt_n: 1,
        input_evidence_watermark: 1,
        payload_digest: payload_digest(&payload.to_string()).unwrap(),
        send_payload_json: payload.to_string(),
        registry_context_json: repository_session::mark_new(
            ConsultKind::Spec,
            attempt.phase,
            subject,
            &payload,
            sent.registry_context_json.clone(),
        )
        .unwrap(),
        session_id: "consult-seat-retry".into(),
        send_id: "send-seat-retry".into(),
        next_action_at: attempt.next_action_at,
    };
    rt.store
        .prepare_llm_attempt(&retry, retry.next_action_at)
        .unwrap();
    let sent = drive(&rt, &reread(&rt, &retry.attempt_id)).await;
    assert_eq!(
        sent.state,
        LlmAttemptState::Sent,
        "{:?}",
        sent.registry_context_json
    );
    let sends = sends(&runner);
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[1]["content"], attached("upload-2"));
    assert!(
        sends[1]["prompt"].as_str().unwrap().contains(&note),
        "{}",
        sends[1]
    );
}
