use super::*;

const TAG: u64 = 2;

macro_rules! model_capture {
    ($name:literal) => {
        include_bytes!(concat!(
            "../tests/fixtures/tag-read-history-v1/",
            $name,
            ".json"
        ))
    };
}

macro_rules! thalamus_capture {
    ($name:literal) => {
        include_bytes!(concat!(
            "../tests/fixtures/thalamus-tag-read-history-v1/",
            $name,
            ".json"
        ))
    };
}

fn admit_person(f: &Fixture, sender: &str) {
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"] = json!([{"module":sender,"person":true}]);
    f.state.store.record_runner_head_plan(&binding, 2).unwrap();
}

async fn say_link(f: &Fixture, harness: &str, runner: &str, call_key: &str) -> (Value, Value) {
    let display = SayDisplayPort::new();
    let caller = prefrontal_core_module::say::Caller {
        harness,
        runner: Some(runner),
        ..say_caller(f, call_key, runner)
    };
    let result = f
        .state
        .manager
        .say_call(
            caller,
            json!({"text":"I’ll check.","reply_to":TAG}),
            3,
            &display,
        )
        .await;
    let writes = display.writes.lock().unwrap();
    assert_eq!(writes.len(), 1, "{call_key}");
    let body = writes[0]["arguments"]["body"].clone();
    assert!(body.get("quote").is_none(), "{call_key}");
    (result, body)
}

fn assert_not_linked(result: &Value, body: &Value, call_key: &str) {
    assert_eq!(result["isError"], false, "{call_key}");
    assert_eq!(
        result["structuredContent"],
        json!({"warning":"reply_unverified","tag":TAG}),
        "{call_key}"
    );
    assert!(body.get("reply_to").is_none(), "{call_key}");
}

fn assert_history_reads(daemon: &RunnerDaemon, call_keys: &[&str]) {
    let calls = daemon.calls.lock().unwrap();
    let reads: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "session.read")
        .map(|call| call["params"].clone())
        .collect();
    let expected: Vec<_> = call_keys
        .iter()
        .map(|call_key| json!({"tag":TAG,"call_key":call_key,"window":"history"}))
        .collect();
    assert_eq!(reads, expected);
}

#[tokio::test]
async fn say_reads_model_runner_tag_history_captures() {
    if !in_nonce_child("tag_read_captures::say_reads_model_runner_tag_history_captures") {
        return;
    }
    let (f, _owner, daemon) = sending_head_on("broca", "broca").await;
    admit_person(&f, "prefrontal-core");
    *daemon.compacted_tag.lock().unwrap() = Some(TAG);

    let refusals: [(&str, &[u8]); 7] = [
        ("window_requests-0", model_capture!("window_requests-0")),
        ("window_invalid-0", model_capture!("window_invalid-0")),
        ("window_invalid-1", model_capture!("window_invalid-1")),
        ("window_invalid-2", model_capture!("window_invalid-2")),
        ("window_invalid-3", model_capture!("window_invalid-3")),
        ("window_refusals-0", model_capture!("window_refusals-0")),
        ("window_refusals-1", model_capture!("window_refusals-1")),
    ];
    let mut keys = Vec::new();
    for (name, body) in refusals {
        daemon
            .tag_read_captures
            .lock()
            .unwrap()
            .replies
            .push_back((FrameType::Error, body.to_vec()));
        let (result, body) = say_link(&f, "broca", "broca", name).await;
        assert_not_linked(&result, &body, name);
        keys.push(name);
    }

    daemon.tag_read_captures.lock().unwrap().replies.push_back((
        FrameType::Response,
        model_capture!("window_requests-1").to_vec(),
    ));
    let (result, body) = say_link(&f, "broca", "broca", "window_requests-1").await;
    assert_eq!(result["content"][0]["text"], "sent");
    assert_eq!(body["reply_to"], "g2bbb8ffa6b114e18.5");
    keys.push("window_requests-1");
    assert_history_reads(&daemon, &keys);
}

#[tokio::test]
async fn say_reads_thalamus_tag_history_captures() {
    if !in_nonce_child("tag_read_captures::say_reads_thalamus_tag_history_captures") {
        return;
    }
    let descriptions: [(&str, &[u8]); 3] = [
        ("opencode2", thalamus_capture!("role-describe-opencode2")),
        ("pi", thalamus_capture!("role-describe-pi")),
        (
            "claude-code",
            thalamus_capture!("role-describe-claude-code"),
        ),
    ];
    for (harness, describe) in descriptions {
        let (f, _owner, daemon) = sending_head_on(harness, RUNNER).await;
        admit_person(&f, "phone-sender");
        {
            let mut captures = daemon.tag_read_captures.lock().unwrap();
            captures.description = Some(serde_json::from_slice(describe).unwrap());
            captures
                .replies
                .push_back((FrameType::Error, thalamus_capture!("unknown-tag").to_vec()));
        }
        let (result, body) = say_link(&f, harness, RUNNER, "unknown-tag").await;
        assert_not_linked(&result, &body, harness);
        let mut keys = vec!["unknown-tag"];

        if harness == "opencode2" {
            // Thalamus captured the answer inside the result envelope. Keep its bytes intact.
            let mut envelope = b"{\"result\":".to_vec();
            envelope.extend_from_slice(thalamus_capture!("history-answer"));
            envelope.push(b'}');
            daemon
                .tag_read_captures
                .lock()
                .unwrap()
                .replies
                .push_back((FrameType::Response, envelope));
            let (result, body) = say_link(&f, harness, RUNNER, "history-answer").await;
            assert_eq!(result["content"][0]["text"], "sent");
            assert_eq!(body["reply_to"], "msg_2737c8128001jgHLkufAQNM7PP");
            keys.push("history-answer");
        }
        assert_history_reads(&daemon, &keys);
    }
}
