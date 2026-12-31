use super::*;

const SCHEDULED: &str = "wrapup-start-scheduled";
const READ: &str = "summarizer-read";
const HINT: &str = "summarizer-watch-hint";

fn sample(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/mc-harness-switch-v2-preview")
        .join(format!("{name}.json"));
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn start_reply(sample: &Value) -> Result<Value, Value> {
    if let Some(reply) = sample.get("reply") {
        Ok(reply.clone())
    } else {
        Err(sample.get("refusal").unwrap().clone())
    }
}

fn source_chat() -> Value {
    json!({"harness":"opencode2", "session":app::tests::OLD, "runner":THALAMUS})
}

async fn terminal(name: &str, reason: &str, runner_reason: Option<&str>) {
    let sample = sample(name);
    let mut rig = Rig::new("opencode2", false).await;
    rig.owners.mc_start_replies([start_reply(&sample)]);
    let id = rig.drive_legacy_copy("claude-code");
    rig.wait("final wrap-up answer did not abort", || {
        rig.row(&id).state == SwitchState::Aborted
    })
    .await;

    assert!(!rig.held());
    let row = rig.row(&id);
    assert!(row.destination.is_none());
    assert_eq!(
        rig.state.store.runner_head_binding(AGENT).unwrap().unwrap(),
        row.source
    );
    let progress = row.app.unwrap();
    assert!(progress.point_of_no_return_at_ms.is_none());
    let mut detail = json!({"reason":reason});
    if let Some(runner_reason) = runner_reason {
        detail["runner_reason"] = json!(runner_reason);
    }
    let saved = &progress.call_replies[&SwitchCall::WrapUpStart];
    if let Some(refusal) = sample.get("refusal") {
        assert_eq!(saved["Refused"]["message"], refusal["message"]);
        assert_eq!(saved["Refused"]["detail"], refusal["detail"]);
    } else {
        assert_eq!(
            saved["Accepted"]["NothingToDo"]["through_message_id"],
            Value::Null
        );
    }
    let status = rig.request(app::STATUS, json!({"agentId":AGENT})).await;
    let status = &status["switch"];
    assert_eq!(status["state"], "aborted");
    assert_eq!(status["step"], "wrap_up");
    assert_eq!(
        status["steps"][1],
        json!({"name":"wrap_up","state":"failed"})
    );
    assert_eq!(status["stopped"]["code"], "wrap_up_failed");
    assert_eq!(status["stopped"]["detail"], detail);
    let message = status["stopped"]["message"].as_str().unwrap();
    assert!(
        message.contains("Nothing moved") || message.contains("Nothing changed"),
        "{reason}: {message}"
    );
    assert_eq!(
        names(&rig.owners.switch_calls()),
        [
            (THALAMUS, "harness_move.freeze"),
            (CONTEXT, "wrapup.start"),
            (THALAMUS, "harness_move.abort"),
        ]
    );
    request_samples::assert_abort_request(rig.owners.switch_calls().last().unwrap());
    rig.close().await;
}

macro_rules! terminal_sample {
    ($test:ident, $file:literal, $reason:literal, $runner_reason:expr) => {
        #[tokio::test]
        async fn $test() {
            terminal($file, $reason, $runner_reason).await;
        }
    };
}

terminal_sample!(
    transcript_behind,
    "refusal-not-ready-transcript-behind",
    "transcript_behind",
    None
);
terminal_sample!(
    summarizer_never_set_up,
    "refusal-summarizer-off-never-set-up",
    "summarizer_off",
    None
);
terminal_sample!(
    preset_has_no_summarizer,
    "refusal-summarizer-off-no-summarizer",
    "summarizer_off",
    None
);
terminal_sample!(
    summarizer_runner_refused,
    "refusal-summarizer-off-runner-refused",
    "summarizer_off",
    Some("provider_mismatch")
);
terminal_sample!(
    session_moving,
    "refusal-session-moving",
    "session_moving",
    None
);
terminal_sample!(
    session_moved,
    "refusal-session-moved",
    "session_moved",
    None
);
terminal_sample!(
    session_unknown,
    "refusal-session-unknown",
    "session_unknown",
    None
);
terminal_sample!(
    request_conflict,
    "refusal-request-conflict",
    "request_conflict",
    None
);
terminal_sample!(
    no_safe_boundary,
    "refusal-no-safe-boundary",
    "no_safe_boundary",
    None
);
terminal_sample!(
    nothing_to_do_without_anchor,
    "wrapup-start-nothing-to-do",
    "nothing_to_do",
    None
);

async fn retries(name: &str) {
    let sample = sample(name);
    let rig = Rig::new("opencode2", false).await;
    rig.owners.mc_start_replies([start_reply(&sample)]);
    let id = rig.drive_legacy_copy("claude-code");
    rig.wait("wrap-up did not enter retry wait", || {
        rig.row(&id).app.unwrap().until_ms.is_some()
    })
    .await;
    assert!(rig.held());
    let progress = rig.row(&id).app.unwrap();
    assert!(progress.point_of_no_return_at_ms.is_none());
    assert_eq!(
        progress.retry_deadline_ms.unwrap() - progress.until_ms.unwrap(),
        895_000
    );

    rig.done(&id).await;
    let calls: Vec<_> = rig
        .owners
        .calls()
        .into_iter()
        .filter(|call| call.method == "wrapup.start")
        .collect();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].params, calls[1].params);
    assert_eq!(
        calls[0].params,
        json!({"switch_id":id, "chat":source_chat()})
    );
    assert!(calls[1].at.duration_since(calls[0].at) >= Duration::from_secs(5));
    rig.close().await;
}

#[tokio::test]
async fn not_ready_retries_same_request() {
    retries("refusal-not-ready-retry").await;
}

#[tokio::test]
async fn chat_held_retries_same_request() {
    retries("refusal-chat-held").await;
}

async fn scheduled(hint: Option<Value>, finish: bool) -> (Rig, String, Value) {
    let rig = Rig::new("opencode2", false).await;
    rig.owners
        .mc_start_replies([start_reply(&sample(SCHEDULED))]);
    let read = sample(READ)["reply"].clone();
    rig.owners.mc_read_replies([read.clone()]);
    if finish {
        let mut finished = read.clone();
        finished["result"]["row"]["summarizer"]["wrapup"]["ended"] = json!("finished");
        finished["result"]["row"]["summarizer"]["wrapup"]["through_message_id"] =
            json!("last-mc-message");
        rig.owners.mc_read_replies([finished]);
    }
    rig.owners.mc_watch(hint);
    let id = rig.drive_legacy_copy("claude-code");
    (rig, id, read["result"]["row"]["summarizer"].clone())
}

async fn wait_for_read(rig: &Rig, id: &str) {
    rig.wait(
        "preview summarizer read did not enter wrap-up waiting",
        || rig.row(id).app.unwrap().until_ms == Some(0),
    )
    .await;
}

async fn cancel(rig: &mut Rig, id: &str) {
    rig.request(app::CANCEL, json!({"switchId":id})).await;
    rig.wait("cancel did not release wrap-up hold", || !rig.held())
        .await;
}

#[tokio::test]
async fn wrapup_start_scheduled_opens_watch_and_reads() {
    let (mut rig, id, _) = scheduled(None, false).await;
    wait_for_read(&rig, &id).await;
    let progress = rig.row(&id).app.unwrap();
    assert_eq!(
        progress.call_replies[&SwitchCall::WrapUpStart]["Accepted"]["Scheduled"]["total_messages"],
        24
    );
    let calls: Vec<_> = rig
        .owners
        .calls()
        .into_iter()
        .filter(|call| call.owner == CONTEXT)
        .collect();
    assert_eq!(
        names(&calls),
        [
            (CONTEXT, "wrapup.start"),
            (CONTEXT, "summarizer.watch"),
            (CONTEXT, "summarizer.read"),
        ]
    );
    for (call, vector) in calls.iter().zip([SCHEDULED, HINT, READ]) {
        let mut request = sample(vector)["request"].clone();
        request["params"]["chat"] = source_chat();
        if call.method == "wrapup.start" {
            request["params"]["switch_id"] = json!(id);
        }
        assert_eq!(json!({"method":call.method,"params":call.params}), request);
    }
    cancel(&mut rig, &id).await;
    rig.close().await;
}

#[tokio::test]
async fn route_open_refusal_is_a_retry_with_visible_cause() {
    let mut rig = Rig::new("opencode2", false).await;
    rig.owners.refuse_next_mc_route(
        "internal_service_unavailable",
        "Magic Context is warming up",
    );
    let id = rig.drive_legacy_copy("claude-code");
    let cause = json!({
        "module":"magic-context", "call":"wrap_up_start", "code":"route_open_refused",
        "owner_code":"internal_service_unavailable", "message":"Magic Context is warming up",
    });
    rig.wait("route refusal was not recorded", || {
        rig.row(&id)
            .app
            .unwrap()
            .progress
            .is_some_and(|p| p["owner_transport"] == cause)
    })
    .await;
    let status = rig.request(app::STATUS, json!({"agentId":AGENT})).await;
    assert_eq!(status["switch"]["state"], "running");
    assert_eq!(
        status["switch"]["steps"][1]["progress"]["owner_transport"],
        cause
    );
    assert!(rig.held());
    rig.done(&id).await;
    assert_eq!(
        rig.owners
            .switch_calls()
            .iter()
            .filter(|call| call.method == "wrapup.start")
            .count(),
        1
    );
    assert!(rig.row(&id).app.unwrap().progress.is_none());
    rig.close().await;
}

#[tokio::test]
async fn summarizer_read_publishes_owner_progress() {
    let (mut rig, id, progress) = scheduled(None, false).await;
    wait_for_read(&rig, &id).await;
    let status = rig.request(app::STATUS, json!({"agentId":AGENT})).await;
    assert_eq!(
        status["switch"]["steps"][1],
        json!({
            "name":"wrap_up", "state":"waiting", "untilMs":0, "progress":progress,
        })
    );
    cancel(&mut rig, &id).await;
    rig.close().await;
}

#[tokio::test]
async fn summarizer_watch_hint_prompts_an_authoritative_read() {
    let mut hint = sample(HINT)["hint"].clone();
    // Substitute the test chat and the actual runner module id for the preview identifiers.
    hint["result"]["chat"] = source_chat();
    let (rig, id, _) = scheduled(Some(hint), true).await;
    rig.done(&id).await;
    let calls = rig.owners.calls();
    let reads: Vec<_> = calls
        .iter()
        .filter(|call| call.method == "summarizer.read")
        .collect();
    assert_eq!(reads.len(), 2);
    assert!(reads[1].at.duration_since(reads[0].at) < Duration::from_secs(5));
    let translation = calls
        .iter()
        .find(|call| call.method == "harness_move.translate")
        .unwrap();
    assert_eq!(translation.params["through_mid"], "last-mc-message");
    for method in ["move.check", "move.run"] {
        let call = calls.iter().find(|call| call.method == method).unwrap();
        assert_eq!(call.params["source"], source_chat(), "{method}");
        assert_eq!(call.params["destination"]["runner"], THALAMUS, "{method}");
    }
    rig.close().await;
}

#[tokio::test]
async fn summarizer_unwatch_closes_the_watch_route_without_an_rpc() {
    let unwatch = sample("summarizer-unwatch");
    let active = unwatch["reply_when_watching"]["result"]["unwatched"]
        .as_bool()
        .unwrap();
    let inactive = unwatch["reply_when_not_watching"]["result"]["unwatched"]
        .as_bool()
        .unwrap();
    let (mut rig, id, _) = scheduled(None, false).await;
    wait_for_read(&rig, &id).await;
    let (opened, closed) = rig.owners.watches();
    assert_eq!(opened, 1);
    assert_eq!(opened > closed, active);
    cancel(&mut rig, &id).await;
    rig.wait("summarizer watch outlived wrap-up", || {
        let (opened, closed) = rig.owners.watches();
        opened == closed
    })
    .await;
    let (opened, closed) = rig.owners.watches();
    assert_eq!(opened > closed, inactive);
    assert!(!rig
        .owners
        .calls()
        .iter()
        .any(|call| call.method == unwatch["request"]["method"]));
    rig.close().await;
}
