use super::*;
use prefrontal_core_module::attestation::TagReadReply;

const VOICE: &str = "colliculus";
const TAG: u64 = 10658;
const VOICE_MID: &str = "runner-voice-message";

enum VoiceAnswer {
    Outcome(&'static str),
    Refusal,
    Disconnect,
}

pub(super) struct VoiceWire {
    answer: VoiceAnswer,
    hold_first: bool,
    requests: Mutex<Vec<Value>>,
    seen: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl VoiceWire {
    fn new(answer: VoiceAnswer, hold_first: bool) -> Self {
        Self {
            answer,
            hold_first,
            requests: Mutex::new(vec![]),
            seen: Default::default(),
            release: Default::default(),
        }
    }

    pub(super) fn opens(&self, request: &Value) -> bool {
        if request["target"]["module_id"] != VOICE {
            return false;
        }
        assert_eq!(
            request["target"],
            json!({"kind":"management_surface", "module_id":VOICE})
        );
        assert!(request.get("scope").is_none_or(Value::is_null));
        assert_eq!(request["identity"]["harness"], prefrontal_core::MODULE_ID);
        assert_eq!(
            request["consumer_identity"]["module_id"],
            prefrontal_core::MODULE_ID
        );
        true
    }

    pub(super) async fn answer(&self, request: Value) -> Option<(FrameType, Value)> {
        assert_eq!(request["method"], "voice_front.reply");
        let count = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(request);
            requests.len()
        };
        self.seen.notify_one();
        if self.hold_first && count == 1 {
            self.release.notified().await;
        }
        match self.answer {
            VoiceAnswer::Outcome(outcome) => {
                Some((FrameType::Response, json!({"result":{"outcome":outcome}})))
            }
            VoiceAnswer::Refusal => Some((
                FrameType::Error,
                json!({"code":"refused","message":"refused by the test voice front"}),
            )),
            VoiceAnswer::Disconnect => None,
        }
    }

    async fn wait_for(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.requests.lock().unwrap().len() < count {
                self.seen.notified().await;
            }
        })
        .await
        .expect("voice front did not receive the expected number of requests");
    }

    async fn expect_no_more(&self, count: usize) {
        let extra = tokio::time::timeout(Duration::from_millis(300), async {
            while self.requests.lock().unwrap().len() <= count {
                self.seen.notified().await;
            }
        })
        .await;
        assert!(
            extra.is_err(),
            "unexpected voice front retry: {:?}",
            self.requests.lock().unwrap()
        );
        assert_eq!(self.requests.lock().unwrap().len(), count);
    }
}

async fn fixture(providers: &[&str]) -> (Fixture, RegisteredScope, RunnerDaemon) {
    fixture_with_voice(
        providers,
        Arc::new(VoiceWire::new(VoiceAnswer::Outcome("no_call"), false)),
    )
    .await
}

async fn fixture_with_voice(
    providers: &[&str],
    voice: Arc<VoiceWire>,
) -> (Fixture, RegisteredScope, RunnerDaemon) {
    let f = Fixture::with_runner("broca", "broca", &["say"], |_| {}).await;
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"] = json!([{"module":"occipital", "person":true}]);
    f.state.store.record_runner_head_plan(&binding, 2).unwrap();
    let scope = f.head.scope.as_ref().unwrap();
    let mut held = prefrontal_core_module::scope_owner::SyncedView::default();
    held.scopes
        .insert(scope.scope_ref.clone(), scope.scope_epoch);
    let owner = RegisteredScope(Arc::new(HeldHeadScope(tokio::sync::watch::channel(held).0)));
    prefrontal_core_module::scope_owner::set_current_scope_owner(owner.0.clone());
    let modules = providers
        .iter()
        .map(|id| {
            json!({
                "module_id":id, "roles":[], "control_ops":[],
                "capabilities":{"provides":["head-session-voice-front/v1"]}
            })
        })
        .collect();
    let daemon = RunnerDaemon::start_with_catalog(
        &f.head.route_origin_path.join("subc.json"),
        "broca",
        "broca",
        modules,
        Some(voice),
    )
    .await;
    (f, owner, daemon)
}

fn handoff() -> TagReadReply {
    let mut entry = cortexkit_role_llm_runner::read::ReadMessage::new(
        1,
        VOICE_MID,
        json!({"content":"Could you check the build?"}),
    )
    .with_role("user");
    entry.sender = Some(VOICE.into());
    entry.send_id = Some("voice-send-1".into());
    TagReadReply::new(entry, 0)
}

async fn say(f: &Fixture, call_key: &str, quote: &str) -> Value {
    say_with_args(
        f,
        call_key,
        json!({"text":"I’ll check.", "reply_to":TAG, "quote":quote}),
    )
    .await
}

async fn say_with_args(f: &Fixture, call_key: &str, args: Value) -> Value {
    let port = SayDisplayPort::new();
    let reply = f
        .state
        .manager
        .say_call(say_caller(f, call_key, "broca"), args.clone(), 3, &port)
        .await;
    let writes = port.writes.into_inner().unwrap();
    assert!(writes.len() <= 1);
    json!({"request":{"name":"say", "arguments":args}, "reply":reply, "display_write":writes.first()})
}

fn sample(name: &str, sample: &Value) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/voice-handoff-v1");
    let bytes = format!("{}\n", serde_json::to_string_pretty(sample).unwrap());
    let path = root.join(name);
    if std::env::var_os("VOICE_HANDOFF_RECORD").is_some()
        && std::fs::read_to_string(&path).as_deref().ok() != Some(bytes.as_str())
    {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes, "{name}");
}

fn display_body(sample: &Value) -> &Value {
    &sample["display_write"]["arguments"]["body"]
}

fn assert_unlinked(sample: &Value) {
    assert_eq!(sample["reply"]["isError"], false);
    assert_eq!(
        sample["reply"]["structuredContent"],
        json!({"warning":"reply_not_person","tag":TAG})
    );
    assert!(display_body(sample).get("reply_to").is_none());
    assert!(display_body(sample).get("quote").is_none());
}

fn assert_routed(sample: &Value) {
    assert_eq!(sample["reply"]["isError"], false);
    assert_eq!(
        sample["reply"]["content"][0]["text"],
        "sent\nQueued for the voice call this replies to; that doesn't confirm the call spoke it."
    );
}

#[tokio::test]
async fn say_voice_handoff_routes_broca_steer_by_stamped_send_id() {
    if !in_nonce_child("voice_handoff::say_voice_handoff_routes_broca_steer_by_stamped_send_id") {
        return;
    }
    let voice = Arc::new(VoiceWire::new(VoiceAnswer::Outcome("accepted"), false));
    let (f, _owner, daemon) = fixture_with_voice(&[VOICE], voice.clone()).await;
    let recording: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/voice-handoff-v1/broca-tag-read-voice-steer.json"
    ))
    .unwrap();
    // The synthetic Broca reply resolves tag 7 to ordinal 4, part 0.
    let steer = &recording["entries"]["4"];
    let mut tag_reply = json!({"entry": steer["as_tag_read_entry"], "part": steer["part"]});
    let key = "say-broca-voice-steer";
    let args = json!({"text":"I’ll check.", "reply_to":7});
    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(tag_reply.clone());
    let linked = say_with_args(&f, key, args.clone()).await;
    assert_eq!(display_body(&linked)["reply_to"], "g1111111111111111.4");
    assert!(display_body(&linked).get("quote").is_none());
    assert_routed(&linked);
    assert_eq!(
        daemon
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "session.read")
            .map(|call| call["params"].clone())
            .collect::<Vec<_>>(),
        vec![json!({"tag":7,"call_key":key})]
    );
    voice.wait_for(1).await;
    assert_eq!(
        voice.requests.lock().unwrap()[0],
        json!({"method":"voice_front.reply", "params":{
            "agent_id":f.agent_id, "session":"ses_caller", "send_id":"vf-0000000000000000000000000000000000000000000000000000000000000001-1",
            "mid":"g1111111111111111.4", "call_key":key, "text":"I’ll check.",
            "has_media":false, "level":"chat"
        }})
    );

    tag_reply["entry"]["sender"] = json!("occipital");
    daemon.tag_replies.lock().unwrap().push_back(tag_reply);
    let imitation = say_with_args(&f, "say-imitation-voice-steer", args).await;
    assert!(display_body(&imitation).get("reply_to").is_none());
    assert_eq!(
        imitation["reply"]["structuredContent"]["warning"],
        "reply_not_person"
    );
    voice.expect_no_more(1).await;
}

#[tokio::test]
async fn say_voice_handoff_links_and_quotes_after_lease_ends() {
    if !in_nonce_child("voice_handoff::say_voice_handoff_links_and_quotes_after_lease_ends") {
        return;
    }
    let (f, _owner, daemon) = fixture(&[VOICE]).await;
    assert!(f.state.store.head_reader_list(None).unwrap().is_empty());
    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(json!(handoff()));
    let linked = say(&f, "say-voice-handoff", "check the build").await;
    assert_routed(&linked);
    assert_eq!(display_body(&linked)["reply_to"], VOICE_MID);
    assert_eq!(display_body(&linked)["quote"], "check the build");
    assert_eq!(daemon.calls_to("session.read"), 1);
    sample("say-handoff.json", &linked);

    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(json!(handoff()));
    let mismatch = say(&f, "say-voice-bad-quote", "Check the build").await;
    assert_eq!(display_body(&mismatch)["reply_to"], VOICE_MID);
    assert!(display_body(&mismatch).get("quote").is_none());
    assert_eq!(
        mismatch["reply"]["structuredContent"]["warning"],
        "quote_mismatch"
    );
}

#[tokio::test]
async fn say_voice_handoff_requires_one_matching_catalog_provider() {
    if !in_nonce_child("voice_handoff::say_voice_handoff_requires_one_matching_catalog_provider") {
        return;
    }
    for (providers, filename) in [
        (&[][..], "say-voice-module-missing.json"),
        (
            &[VOICE, "another-voice-provider"][..],
            "say-voice-module-ambiguous.json",
        ),
        (&["unrelated-voice-provider"][..], ""),
    ] {
        let (f, _owner, daemon) = fixture(providers).await;
        daemon
            .tag_replies
            .lock()
            .unwrap()
            .push_back(json!(handoff()));
        let unlinked = say(&f, "say-voice-unlinked", "check the build").await;
        assert_unlinked(&unlinked);
        if !filename.is_empty() {
            sample(filename, &unlinked);
        }
    }
}

#[tokio::test]
async fn say_voice_handoff_refuses_host_assistant_and_missing_id() {
    if !in_nonce_child("voice_handoff::say_voice_handoff_refuses_host_assistant_and_missing_id") {
        return;
    }
    let (f, _owner, daemon) = fixture(&[VOICE]).await;
    for (case, edit) in [
        (
            "host",
            (|row: &mut TagReadReply| row.host = true) as fn(&mut TagReadReply),
        ),
        ("assistant", |row| row.entry.role = Some("assistant".into())),
        ("client-id-only", |row| {
            row.entry.send_id = None;
            row.entry.client_message_id = Some("voice-send-1".into());
        }),
        ("blank-id", |row| row.entry.send_id = Some(" ".into())),
    ] {
        let mut row = handoff();
        edit(&mut row);
        daemon.tag_replies.lock().unwrap().push_back(json!(row));
        assert_unlinked(&say(&f, &format!("say-voice-{case}"), "check the build").await);
    }
}

#[tokio::test]
async fn attest_refuses_a_voice_handoff_even_from_the_catalog_provider() {
    if !in_nonce_child(
        "voice_handoff::attest_refuses_a_voice_handoff_even_from_the_catalog_provider",
    ) {
        return;
    }
    let (f, _owner, daemon) = fixture(&[VOICE]).await;
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"]
        .as_array_mut()
        .unwrap()
        .push(json!({"module":VOICE, "person":false}));
    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(json!(handoff()));
    let refs = prefrontal_core_module::attestation::references(Some(
        &json!([{"user_message":{"tag":TAG}}]),
    ))
    .unwrap();
    let error = f
        .state
        .manager
        .resolve_head_attestations(&binding, &refs, Some("attest-voice-handoff"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "attest_not_person_message");
    assert_eq!(daemon.calls_to("session.read"), 1);
}

#[tokio::test]
async fn say_voice_handoff_person_reply_is_unchanged() {
    if !in_nonce_child("voice_handoff::say_voice_handoff_person_reply_is_unchanged") {
        return;
    }
    let voice = Arc::new(VoiceWire::new(VoiceAnswer::Outcome("accepted"), false));
    let (f, _owner, daemon) = fixture_with_voice(&[VOICE], voice.clone()).await;
    let person = say(&f, "say-person-reply", "Keep the rollout small.").await;
    assert_eq!(person["reply"]["content"][0]["text"], "sent");
    assert_eq!(display_body(&person)["reply_to"], "runner-message");
    assert_eq!(display_body(&person)["quote"], "Keep the rollout small.");
    assert_eq!(daemon.calls_to("session.read"), 1);
    voice.expect_no_more(0).await;
    sample("say-person-reply.json", &person);
}

fn assert_voice_request(f: &Fixture, request: &Value, key: &str, has_media: bool) -> Value {
    assert_eq!(
        *request,
        json!({"method":"voice_front.reply","params":{
            "agent_id":f.agent_id, "session":"ses_caller", "send_id":"voice-send-1",
            "mid":VOICE_MID, "call_key":key, "text":"I’ll check.", "has_media":has_media,
            "level":"chat",
        }})
    );
    let mut stable = request.clone();
    stable["params"]["agent_id"] = json!("agent-sample");
    stable
}

#[tokio::test]
async fn say_voice_handoff_posts_replies_without_waiting_and_never_replays() {
    if !in_nonce_child(
        "voice_handoff::say_voice_handoff_posts_replies_without_waiting_and_never_replays",
    ) {
        return;
    }
    for (outcome, name) in [
        ("accepted", "voice-reply-accepted.json"),
        ("no_call", "voice-reply-no-call.json"),
        ("duplicate", "voice-reply-duplicate.json"),
    ] {
        let voice = Arc::new(VoiceWire::new(VoiceAnswer::Outcome(outcome), true));
        let (f, _owner, daemon) = fixture_with_voice(&[VOICE], voice.clone()).await;
        daemon
            .tag_replies
            .lock()
            .unwrap()
            .push_back(json!(handoff()));
        let call_key = format!("voice-reply-{outcome}");
        let mut args = json!({"text":"I’ll check.", "reply_to":TAG});
        let has_media = outcome == "accepted";
        if has_media {
            args["media"] = json!([{"url":"https://example.test/build"}]);
        }
        let sent = tokio::time::timeout(
            Duration::from_secs(1),
            say_with_args(&f, &call_key, args.clone()),
        )
        .await
        .expect("say waited for the voice front's reply");
        assert_routed(&sent);
        assert_eq!(display_body(&sent)["reply_to"], VOICE_MID);
        voice.wait_for(1).await;
        voice.release.notify_one();
        let replay = say_with_args(&f, &call_key, args).await;
        assert_eq!(replay["reply"], sent["reply"]);
        assert!(replay["display_write"].is_null());
        assert_eq!(daemon.calls_to("session.read"), 1);
        voice.expect_no_more(1).await;
        let request =
            assert_voice_request(&f, &voice.requests.lock().unwrap()[0], &call_key, has_media);
        sample(
            name,
            &json!({"request":request, "reply":{"result":{"outcome":outcome}}}),
        );
    }
}

#[tokio::test]
async fn say_voice_handoff_passes_say_key_and_done_to_the_voice_front() {
    if !in_nonce_child(
        "voice_handoff::say_voice_handoff_passes_say_key_and_done_to_the_voice_front",
    ) {
        return;
    }
    for (call_key, extra, name) in [
        (
            "voice-reply-keyed-progress",
            json!({"key":"build-check"}),
            "voice-reply-keyed-progress.json",
        ),
        (
            "voice-reply-keyed-done",
            json!({"key":"build-check", "done":true}),
            "voice-reply-keyed-done.json",
        ),
    ] {
        let voice = Arc::new(VoiceWire::new(VoiceAnswer::Outcome("accepted"), false));
        let (f, _owner, daemon) = fixture_with_voice(&[VOICE], voice.clone()).await;
        daemon
            .tag_replies
            .lock()
            .unwrap()
            .push_back(json!(handoff()));
        let mut args = json!({"text":"I’ll check.", "reply_to":TAG});
        for (field, value) in extra.as_object().unwrap() {
            args[field] = value.clone();
        }
        let sent = say_with_args(&f, call_key, args).await;
        assert_routed(&sent);
        voice.wait_for(1).await;
        let request = voice.requests.lock().unwrap()[0].clone();
        let mut expected = json!({"method":"voice_front.reply","params":{
            "agent_id":f.agent_id, "session":"ses_caller", "send_id":"voice-send-1",
            "mid":VOICE_MID, "call_key":call_key, "text":"I’ll check.", "has_media":false,
            "level":"chat", "key":"build-check",
        }});
        if extra.get("done").is_some() {
            expected["params"]["done"] = json!(true);
        }
        assert_eq!(request, expected);
        let mut stable = request;
        stable["params"]["agent_id"] = json!("agent-sample");
        sample(
            name,
            &json!({"request":stable, "reply":{"result":{"outcome":"accepted"}}}),
        );
    }
}

#[tokio::test]
async fn say_voice_handoff_drops_after_transport_retries_without_changing_reply() {
    if !in_nonce_child(
        "voice_handoff::say_voice_handoff_drops_after_transport_retries_without_changing_reply",
    ) {
        return;
    }
    let voice = Arc::new(VoiceWire::new(VoiceAnswer::Disconnect, false));
    let (f, _owner, daemon) = fixture_with_voice(&[VOICE], voice.clone()).await;
    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(json!(handoff()));
    let key = "voice-reply-transport-failure";
    let sent = say(&f, key, "check the build").await;
    assert_routed(&sent);
    assert_eq!(display_body(&sent)["reply_to"], VOICE_MID);
    voice.wait_for(3).await;
    voice.expect_no_more(3).await;
    let replay = say(&f, key, "check the build").await;
    assert_eq!(replay["reply"], sent["reply"]);
    assert!(replay["display_write"].is_null());
    let attempts = voice.requests.lock().unwrap().clone();
    let request = assert_voice_request(&f, &attempts[0], key, false);
    assert!(attempts.iter().all(|attempt| attempt == &attempts[0]));
    sample(
        "voice-reply-transport-failure.json",
        &json!({
            "request":request, "attempts":attempts.len(), "transport":"disconnect_before_reply",
            "say_reply":sent["reply"],
        }),
    );
}

#[tokio::test]
async fn say_voice_handoff_does_not_retry_unexpected_reply_or_refusal() {
    if !in_nonce_child(
        "voice_handoff::say_voice_handoff_does_not_retry_unexpected_reply_or_refusal",
    ) {
        return;
    }
    for answer in [VoiceAnswer::Outcome("unrecognized"), VoiceAnswer::Refusal] {
        let voice = Arc::new(VoiceWire::new(answer, false));
        let (f, _owner, daemon) = fixture_with_voice(&[VOICE], voice.clone()).await;
        daemon
            .tag_replies
            .lock()
            .unwrap()
            .push_back(json!(handoff()));
        let sent = say(&f, "voice-reply-unexpected", "check the build").await;
        assert_routed(&sent);
        voice.wait_for(1).await;
        voice.expect_no_more(1).await;
    }
}
