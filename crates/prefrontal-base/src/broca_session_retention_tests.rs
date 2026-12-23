use super::{session_released, worker_head_end_state, BrocaSessionEndState};
use crate::llm_runner_consumer::{
    is_permanent_send_refusal, mapped_module_error, refused_send::retryable_send_refusal,
    runner_read_unavailable, session_read_gone, LlmRunnerConsumer, LlmRunnerConsumerError,
    RawCallTransport,
};
use crate::runner_head::RunnerHeadPort;
use crate::test_support::runner::{consumer_with_raw_call_transport, NO_DISPLAY_FACTS_DESCRIBE};
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use cortexkit_role_llm_runner::{session_retention::ReleaseState, wire::read_reply};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{future::Future, path::Path, pin::Pin, sync::Arc};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-session-retention-1123/",
            $name
        ))
    };
}

struct Runner {
    method: &'static str,
    reply: Result<Vec<u8>, ErrorBody>,
    calls: AtomicUsize,
}

impl Runner {
    fn consumer(
        method: &'static str,
        reply: Result<Vec<u8>, ErrorBody>,
    ) -> (LlmRunnerConsumer, Arc<Self>) {
        let runner = Arc::new(Self {
            method,
            reply,
            calls: AtomicUsize::new(0),
        });
        (consumer_with_raw_call_transport(runner.clone()), runner)
    }

    fn answer(&self, method: &str, params: &Value) -> Result<Vec<u8>, ErrorBody> {
        assert_eq!(method, self.method);
        if method == "session.head" || method == "session.release" {
            assert_eq!(params, &json!({}));
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.reply.clone()
    }

    fn source(&self) -> RunnerSource<'_> {
        RunnerSource {
            session_id: "sample".into(),
            source_key: "runner:sample".into(),
            port: self,
            max_bytes: 16 * 1024,
        }
    }
}

impl RawCallTransport for Runner {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap();
            if method == "role.describe" {
                return Ok(NO_DISPLAY_FACTS_DESCRIBE.to_vec());
            }
            self.answer(method, &request["params"])
                .map_err(CallError::Module)
        })
    }
}

#[async_trait::async_trait]
impl RunnerHeadPort for Runner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let bytes = self.answer(method, &params)?;
        read_reply(&bytes)
            .map_err(|error| ErrorBody::new("runner_head_reply_invalid", error.to_string()))
    }
}

async fn check_head(bytes: Vec<u8>, incarnation: &str, next: u64) -> Value {
    let (consumer, runner) = Runner::consumer("session.head", Ok(bytes));
    let head = consumer
        .session_head(Path::new("/synthetic"), "sample")
        .await
        .unwrap();
    let scan = runner.source().scan(Value::Null, 1).await.unwrap();
    assert_eq!(
        scan.cursor,
        json!({"next_ordinal": next, "history_version": 1, "incarnation": incarnation})
    );
    assert!(scan.rows.is_empty());
    assert!(!scan.reset);
    head
}

#[tokio::test]
async fn assigned_head() {
    let head = check_head(
        sample!("retention.assigned.head.json").to_vec(),
        "5bbffa07f075a89dd9c0f92af31d1d6e",
        3,
    )
    .await;
    assert_eq!(
        head["retention_policy"],
        json!({"keep":"forever", "archive_after_days":0, "backup":false, "request_dumps":false})
    );
    assert_eq!(head["retention_state"], json!({"source":"runner"}));
    assert_eq!(session_released(&head), None);
    assert_eq!(
        worker_head_end_state(Ok(head)).unwrap(),
        BrocaSessionEndState::Finished
    );
}

#[tokio::test]
async fn starter_head() {
    let head = check_head(
        sample!("retention.starter.head.json").to_vec(),
        "e7d278c4012e5c91fb6c34d0fb81f60f",
        3,
    )
    .await;
    assert_eq!(
        head["retention_policy"],
        json!({"keep":{"days":7}, "archive_after_days":0, "backup":false, "request_dumps":true})
    );
    assert_eq!(
        head["retention_state"],
        json!({"source":"starter", "request_dumps_unsupported":true})
    );
    assert_eq!(session_released(&head), None);
    assert_eq!(
        worker_head_end_state(Ok(head)).unwrap(),
        BrocaSessionEndState::Finished
    );
}

#[tokio::test]
async fn released_head() {
    let head = check_head(
        sample!("retention.released.head.json").to_vec(),
        "6e42337391a9f2e85be752e10d6f1e0a",
        2,
    )
    .await;
    assert_eq!(head["retention_policy"]["keep"], "none");
    assert_eq!(head["retention_state"], json!({"source":"starter"}));
    let released = session_released(&head).unwrap();
    assert_eq!(released.at_ms, 1_795_394_242_735);
    assert_eq!(released.delete_after_ms, 1_795_394_242_735);
    assert_eq!(
        worker_head_end_state(Ok(head)).unwrap_err().code,
        "session_not_finished"
    );
}

#[tokio::test]
async fn deleted_head_finishes_entorhinal_liveness() {
    let body: ErrorBody = serde_json::from_slice(sample!("retention.deleted.head.json")).unwrap();
    assert_eq!(body.code, "unknown_session");
    let root = Path::new("/synthetic");
    let (consumer, runner) = Runner::consumer("session.head", Err(body.clone()));
    let reply = consumer
        .session_head(root, "alfonso:bg_retention_deleted")
        .await;
    assert!(session_read_gone(reply.as_ref().unwrap_err()));
    assert!(!runner_read_unavailable(reply.as_ref().unwrap_err()));
    assert_eq!(
        worker_head_end_state(reply).unwrap(),
        BrocaSessionEndState::Finished
    );
    assert_eq!(
        runner.source().scan(Value::Null, 1).await.err().unwrap(),
        "unknown_session"
    );

    let (consumer, _) = Runner::consumer("session.read", Err(body));
    let error = consumer
        .read_page(root, "alfonso:bg_retention_deleted", None, 10)
        .await
        .unwrap_err();
    assert!(
        matches!(error, LlmRunnerConsumerError::Module { code, .. } if code == "unknown_session")
    );
}

#[tokio::test]
async fn expired_session_reads_are_gone_and_cancel_settles_without_polling() {
    use crate::llm_runner_consumer::LlmRunnerCancelOutcome;
    let root = Path::new("/synthetic");
    let session = "expired-session";
    let mut body = ErrorBody::new("expired", "session expired");
    body.detail = Some(json!({"expired_at_ms": 123}));
    let (consumer, runner) = Runner::consumer("session.read", Err(body.clone()));
    let error = consumer.read(root, session).await.unwrap_err();
    assert!(session_read_gone(&error));
    assert!(!runner_read_unavailable(&error));
    assert!(
        matches!(error, LlmRunnerConsumerError::Module { detail: Some(detail), .. } if detail["expired_at_ms"] == 123)
    );
    assert_eq!(runner.calls.load(Ordering::Relaxed), 1);

    let (consumer, runner) = Runner::consumer("session.head", Err(body.clone()));
    let reply = consumer.session_head(root, session).await;
    assert!(session_read_gone(reply.as_ref().unwrap_err()));
    assert_eq!(
        worker_head_end_state(reply).unwrap(),
        BrocaSessionEndState::Finished
    );
    assert_eq!(runner.calls.load(Ordering::Relaxed), 1);

    let (consumer, runner) = Runner::consumer("run.cancel", Err(body.clone()));
    assert_eq!(
        consumer.cancel(root, session, "old-run").await.unwrap(),
        LlmRunnerCancelOutcome::AlreadyEnded { state: None }
    );
    assert_eq!(runner.calls.load(Ordering::Relaxed), 1);

    let (consumer, runner) = Runner::consumer("run.status", Err(body));
    let error = consumer
        .prompt_status_snapshot(root, session)
        .await
        .unwrap_err();
    assert!(error.session_gone);
    assert!(!error.retryable);
    assert_eq!(runner.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn expired_session_aborts_without_retrying_retract_or_cancel() {
    use crate::llm_runner_consumer::{abort_session_on, ConsumerAbortWire, LlmRunnerRunState};
    use prefrontal_core::effects::DispatchOutcome;
    let root = Path::new("/synthetic");
    let session = "expired-session";
    let mut body = ErrorBody::new("expired", "session expired");
    body.detail = Some(json!({"expired_at_ms": 123}));
    for (method, queued_submission_ids) in [
        ("session.retract", vec!["old-submission".to_owned()]),
        ("run.cancel", vec![]),
    ] {
        let (consumer, runner) = Runner::consumer(method, Err(body.clone()));
        let wire = ConsumerAbortWire {
            consumer: &consumer,
            project_root: root,
            session,
        };
        let state = LlmRunnerRunState {
            queued_submission_ids,
            active_run_id: Some("old-run".into()),
            ..Default::default()
        };
        let (outcome, _) = abort_session_on(&wire, root, session, &state)
            .await
            .unwrap();
        assert!(matches!(outcome, DispatchOutcome::Result { .. }));
        assert_eq!(runner.calls.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn other_head_refusal_stays_unreadable() {
    let (consumer, _) = Runner::consumer(
        "session.head",
        Err(ErrorBody::new("session_not_found", "not found")),
    );
    let reply = consumer
        .session_head(Path::new("/synthetic"), "sample")
        .await;
    assert_eq!(
        worker_head_end_state(reply).unwrap_err().code,
        "status_unreadable"
    );
}

#[test]
fn unknown_session_at_route_open_stays_unreadable() {
    let body: ErrorBody = serde_json::from_slice(sample!("retention.deleted.head.json")).unwrap();
    let error = mapped_module_error("route.open", body);
    assert_eq!(
        worker_head_end_state(Err(error)).unwrap_err().code,
        "status_unreadable"
    );
}

async fn check_send_refusal(body: ErrorBody, code: &str, detail: Value, retryable: bool) {
    let (consumer, runner) = Runner::consumer("session.send", Err(body.clone()));
    let root = Path::new("/synthetic");
    let request = json!({"send_id":"retention-probe", "prompt":"hello"});
    let error = consumer
        .send_frozen(root, code, &request.to_string())
        .await
        .unwrap_err();
    assert_eq!(runner.calls.load(Ordering::Relaxed), 1);
    let followed = consumer
        .follow_send_receipt(root, code, None, &request)
        .await
        .unwrap_err();
    assert_eq!(runner.calls.load(Ordering::Relaxed), 2);
    assert_eq!(retryable_send_refusal(&body), retryable);
    for error in [error, followed] {
        assert_eq!(is_permanent_send_refusal(&error), !retryable);
        assert!(
            matches!(error, LlmRunnerConsumerError::Module { method, code: actual, message, detail: Some(actual_detail) }
            if method == "session.send" && actual == code && message == body.message && actual_detail == detail)
        );
    }
}

#[tokio::test]
async fn retention_conflict_send() {
    let body = serde_json::from_slice(sample!("retention.conflict.send.json")).unwrap();
    check_send_refusal(body, "retention_conflict", json!({"frozen":{"keep":{"days":7}, "archive_after_days":0, "backup":false, "request_dumps":true}}), false).await;
}

#[tokio::test]
async fn session_released_send() {
    let body: ErrorBody = serde_json::from_slice(sample!("retention.released.send.json")).unwrap();
    let head: Value = read_reply(sample!("retention.released.head.json")).unwrap();
    let deadline = session_released(&head).unwrap().delete_after_ms;
    check_send_refusal(
        body,
        "session_released",
        json!({"delete_after_ms":deadline}),
        true,
    )
    .await;
}

async fn check_release(bytes: Vec<u8>, expected: ReleaseState) {
    let (consumer, runner) = Runner::consumer("session.release", Ok(bytes));
    assert_eq!(
        consumer
            .release_session(Path::new("/synthetic"), "alfonso:sidekick-sample")
            .await
            .unwrap(),
        expected
    );
    assert_eq!(runner.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn release_deleted() {
    check_release(
        sample!("retention.release.deleted.json").to_vec(),
        ReleaseState::Deleted,
    )
    .await;
}

#[tokio::test]
async fn release_pending() {
    check_release(
        sample!("retention.release.pending.json").to_vec(),
        ReleaseState::Pending,
    )
    .await;
}

#[tokio::test]
async fn release_absent() {
    check_release(
        sample!("retention.release.absent.json").to_vec(),
        ReleaseState::Absent,
    )
    .await;
}
