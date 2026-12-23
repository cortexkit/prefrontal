use super::{fresh_store, intend, run_release_pass, ReleasePass};
use crate::entorhinal_sessions::{broca_head_finished, session_released};
use crate::llm_runner_consumer::{
    is_permanent_send_refusal, mapped_module_error, parse_envelope,
    refused_send::retryable_send_refusal, LlmRunnerConsumer, LlmRunnerConsumerError,
    LlmRunnerSendReply, LlmRunnerSendResponse, RawCallTransport, THALAMUS_MODULE_ID,
};
use crate::test_support::runner::consumer_with_raw_call_transport;
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use prefrontal_core::manager::substrate::WorkerPlacement;
use serde_json::{json, Value};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/thalamus-session-retention-v1/",
            $name,
            ".json"
        ))
        .as_slice()
    };
}

fn envelope(bytes: &[u8]) -> Vec<u8> {
    [b"{\"result\":".as_slice(), bytes, b"}"].concat()
}

type Reply = Result<&'static [u8], ErrorBody>;

struct Runner {
    script: Mutex<std::collections::VecDeque<(&'static str, Reply)>>,
}

impl Runner {
    fn consumer(
        script: impl IntoIterator<Item = (&'static str, Reply)>,
    ) -> (LlmRunnerConsumer, Arc<Self>) {
        let runner = Arc::new(Self {
            script: Mutex::new(script.into_iter().collect()),
        });
        let consumer =
            consumer_with_raw_call_transport(runner.clone()).with_worker_placement_for_test(
                WorkerPlacement::new(THALAMUS_MODULE_ID, Some("opencode")),
            );
        (consumer, runner)
    }

    fn assert_complete(&self) {
        assert!(self.script.lock().unwrap().is_empty());
    }

    fn answer(&self, method: &str, params: &Value) -> Reply {
        let (expected, reply) = self
            .script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| panic!("unexpected runner call: {method}"));
        assert_eq!(method, expected);
        if matches!(method, "session.release" | "session.head") {
            assert_eq!(params, &json!({}));
        }
        reply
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
            self.answer(method, &request["params"])
                .map(envelope)
                .map_err(CallError::Module)
        })
    }
}

#[async_trait::async_trait]
impl crate::runner_head::RunnerHeadPort for Runner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let bytes = self.answer(method, &params)?;
        parse_envelope(method, &envelope(bytes))
            .map_err(|error| ErrorBody::new("invalid_sample", error.to_string()))
    }
}

#[test]
fn first_send_reply_preserves_the_pending_submission_id() {
    let wrapped = envelope(sample!("first-send"));
    let reply: LlmRunnerSendReply = parse_envelope("session.send", &wrapped).unwrap();
    assert_eq!(
        reply.response,
        LlmRunnerSendResponse::Pending {
            submission_id: Some(r#"["prefrontal-core","first"]"#.into()),
            send_awaits: None,
        }
    );
    assert!(reply.delivered.is_none());
    let raw: Value = parse_envelope("session.send", &wrapped).unwrap();
    let baseline = crate::fetch_plan::admission::baseline_from_send_reply(&raw).unwrap();
    assert_eq!(baseline["accepted_generation"], 0);
    assert_eq!(baseline["items"], json!([]));
}

#[tokio::test]
async fn released_head_is_readable_but_its_active_run_is_not_finished() {
    let (consumer, runner) = Runner::consumer([
        ("session.head", Ok(sample!("head"))),
        ("session.head", Ok(sample!("head-released"))),
    ]);
    let root = Path::new("/synthetic");
    let mut heads = Vec::new();
    for _ in 0..2 {
        let head = consumer
            .session_head(root, "bg_retention_probe")
            .await
            .unwrap();
        assert_eq!(
            head["retention_policy"],
            json!({"keep":{"days":7}, "archive_after_days":0, "backup":false, "request_dumps":false})
        );
        assert_eq!(head["retention_state"], json!({"source":"starter"}));
        assert_eq!(
            broca_head_finished(&head).unwrap_err().code,
            "session_not_finished"
        );
        heads.push(head);
    }
    assert_eq!(session_released(&heads[0]), None);
    let released = session_released(&heads[1]).unwrap();
    assert_eq!(
        (released.at_ms, released.delete_after_ms),
        (1_000_000, 1_000_000)
    );
    runner.assert_complete();
}

#[tokio::test]
async fn released_head_does_not_reset_the_tool_result_cursor() {
    let (_, runner) = Runner::consumer([
        ("session.head", Ok(sample!("head"))),
        ("session.head", Ok(sample!("head-released"))),
    ]);
    let source = RunnerSource {
        session_id: "bg_retention_probe".into(),
        source_key: "runner:bg_retention_probe".into(),
        port: runner.as_ref(),
        max_bytes: 16 * 1024,
    };
    for _ in 0..2 {
        let scan = source.scan(Value::Null, 1).await.unwrap();
        assert_eq!(
            scan.cursor,
            json!({
                "next_ordinal":2,"history_version":0,"incarnation":"inc_188d1740e5a34f4ea8dfad44db5d88f0"
            })
        );
        assert!(scan.rows.is_empty());
        assert!(!scan.reset);
    }
    runner.assert_complete();
}

#[tokio::test]
async fn role_describe_decodes_the_retention_group_from_each_runner() {
    for (bytes, declared) in [
        (sample!("role-describe-opencode2"), true),
        (sample!("role-describe-claude-code"), true),
        (
            include_bytes!("../../../test-vectors/pi-shared-groups-v1/role-describe.json")
                .as_slice(),
            false,
        ),
    ] {
        let (consumer, runner) = Runner::consumer([("role.describe", Ok(bytes))]);
        assert_eq!(consumer.session_retention_declared().await, Some(declared));
        runner.assert_complete();
    }
}

#[tokio::test]
async fn backup_unsupported_does_not_repeat_a_worker_send_without_backup() {
    use crate::llm_runner_consumer::session_retention::{policy_for, send_with_backup_fallback};
    let describe: Value = serde_json::from_slice(sample!("role-describe-opencode2")).unwrap();
    let policy = policy_for("bg_sample", &describe).unwrap();
    let params = json!({"retention_policy": policy});
    assert_eq!(params["retention_policy"]["backup"], false);
    let body: ErrorBody = serde_json::from_slice(sample!("backup-unsupported")).unwrap();
    let (sent, result) =
        send_with_backup_fallback(THALAMUS_MODULE_ID, "bg_sample", params.clone(), {
            let mut response = Some(body);
            move |_| {
                std::future::ready(Err(CallError::Module(
                    response.take().expect("no second send"),
                )))
            }
        })
        .await;
    assert_eq!(sent, params);
    assert!(matches!(result, Err(CallError::Module(body)) if body.code == "backup_unsupported"));
}

#[test]
fn send_refusals_preserve_the_runner_code_and_detail() {
    for (bytes, code, detail, retryable) in [
        (
            sample!("retention-conflict"),
            "retention_conflict",
            json!({"frozen":{"keep":{"days":7},"archive_after_days":0,"backup":false,"request_dumps":false}}),
            false,
        ),
        (
            sample!("session-released"),
            "session_released",
            json!({"delete_after_ms":1_000_000}),
            true,
        ),
        (
            sample!("scope-owner-mismatch"),
            "scope_owner_mismatch",
            json!({"owner":{"kind":"reserved","module_id":"prefrontal-core"}}),
            false,
        ),
        (
            sample!("backup-unsupported"),
            "backup_unsupported",
            json!({"reason":"message_bodies_not_backed_up"}),
            false,
        ),
    ] {
        let body: ErrorBody = serde_json::from_slice(bytes).unwrap();
        assert_eq!(retryable_send_refusal(&body), retryable, "{code}");
        let error = mapped_module_error("session.send", body);
        assert_eq!(is_permanent_send_refusal(&error), !retryable, "{code}");
        assert!(
            matches!(error, LlmRunnerConsumerError::Module { method, code: actual, detail: Some(actual_detail), .. }
            if method == "session.send" && actual == code && actual_detail == detail)
        );
    }
}

#[tokio::test]
async fn release_outcomes_finish_the_cleanup_intent_without_retry() {
    for (bytes, outcome) in [
        (sample!("release-pending"), "pending"),
        (sample!("release-deleted"), "deleted"),
        (sample!("release-absent"), "absent"),
    ] {
        let (consumer, runner) = Runner::consumer([("session.release", Ok(bytes))]);
        let store = fresh_store();
        intend(&store, "sidekick-sample", 1_000);
        let pass = run_release_pass(&store, Some(true), 2_000, |root, session| {
            let consumer = &consumer;
            async move { consumer.release_session(&root, &session).await }
        })
        .await;
        assert_eq!(pass.released, 1, "{outcome}: {pass:?}");
        let row = store
            .runner_session_release("/project", "sidekick-sample")
            .unwrap()
            .unwrap();
        assert_eq!(row.outcome.as_deref(), Some(outcome));
        assert_eq!(row.finished_at_ms, Some(2_000));
        let next = run_release_pass(&store, Some(true), 10_000, |_, _| async {
            panic!("the runner is responsible for any remaining deletion work")
        })
        .await;
        assert_eq!(next, ReleasePass::default());
        runner.assert_complete();
    }
}

#[tokio::test]
async fn release_scope_owner_mismatch_is_recorded_without_retry() {
    let body = serde_json::from_slice(sample!("scope-owner-mismatch")).unwrap();
    let (consumer, runner) = Runner::consumer([("session.release", Err(body))]);
    let store = fresh_store();
    intend(&store, "sidekick-mismatch", 1_000);
    let pass = run_release_pass(&store, Some(true), 2_000, |root, session| {
        let consumer = &consumer;
        async move { consumer.release_session(&root, &session).await }
    })
    .await;
    assert_eq!(pass.deferred, 0, "{pass:?}");
    let row = store
        .runner_session_release("/project", "sidekick-mismatch")
        .unwrap()
        .unwrap();
    assert_eq!(row.finished_at_ms, Some(2_000));
    assert_eq!(row.outcome.as_deref(), Some("scope_owner_mismatch"));
    let error: Value = serde_json::from_str(&row.last_error.unwrap()).unwrap();
    assert_eq!(
        error["detail"]["owner"],
        json!({"kind":"reserved", "module_id":"prefrontal-core"})
    );
    assert_eq!(error["code"], "scope_owner_mismatch");
    let next = run_release_pass(&store, Some(true), 10_000, |_, _| async {
        panic!("the wrong owner cannot release the session by retrying")
    })
    .await;
    assert_eq!(next, ReleasePass::default());
    runner.assert_complete();
}
