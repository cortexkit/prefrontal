use prefrontal_core_module::inbox::voice_call::OP;
use prefrontal_core_store::inbox::{voice_call::FAMILY, InboxTarget};

use super::serve_voice_call;
use crate::chat_deliver_tests::Rig;
use crate::*;

const VOICE: &str = "example-voice";
const AGENT: &str = "agent_example_called";
const CALL: &str = "call_example_1";
const HOUR: i64 = 3_600_000;

struct Calls {
    rig: Rig,
    conn: rusqlite::Connection,
    now: i64,
}

impl Calls {
    async fn new() -> Self {
        let rig = Rig::new().await;
        let conn = rusqlite::Connection::open(rig.root.join("store.sqlite")).unwrap();
        rig.store()
            .register_inbox_test_head(AGENT, "opencode", "ses_called")
            .unwrap();
        Self {
            rig,
            conn,
            now: now_ms() as i64,
        }
    }

    /// The lease of one call, ended `ended_hours_ago`, or still open for `None`.
    fn lease(
        &self,
        agent: &str,
        module: &str,
        purpose: &str,
        call: &str,
        ended_hours_ago: Option<i64>,
    ) {
        let ended = ended_hours_ago.map(|hours| self.now - hours * HOUR);
        self.conn
            .execute(
                "INSERT INTO head_reader_lease(agent_id,reader_module,app_route,granted_at,expires_at,
                    ended_at,end_reason,runner_module,native_session,residence_epoch,purpose,call_id)
                 VALUES(?1,?2,'phone',1,?3,?4,CASE WHEN ?4 IS NULL THEN NULL ELSE 'expired' END,
                    'example-runner','ses_called',1,?5,?6)",
                rusqlite::params![agent, module, self.now + HOUR, ended, purpose, call],
            )
            .unwrap();
    }

    async fn deliver(&mut self, module: &str, params: &Value) -> Result<Value, Value> {
        let route = self.rig.gateway(module).await;
        self.rig.call(route, OP, params).await
    }

    async fn refused(&mut self, params: &Value) -> String {
        let refusal = self.deliver(VOICE, params).await.unwrap_err();
        refusal["code"].as_str().unwrap().to_owned()
    }

    fn waiting(&self, agent: &str) -> Vec<prefrontal_core_store::inbox::InboxItem> {
        self.rig
            .store()
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap()
    }
}

fn request(send_id: &str) -> Value {
    json!({
        "agent_id": AGENT, "call_id": CALL, "send_id": send_id,
        "text": "You: Is the release out?\nYou said: It went out at noon.",
        "said_at_ms": 1_798_000_000_000_i64,
    })
}

fn with(mut params: Value, member: &str, value: Value) -> Value {
    params[member] = value;
    params
}

#[tokio::test]
async fn the_samples_are_the_operations_answers() {
    let mut calls = Calls::new().await;
    let store = calls.rig.store();
    store
        .register_inbox_test_head("agent_example_retired", "opencode", "ses_retired")
        .unwrap();
    calls.lease(AGENT, VOICE, "voice_front", CALL, None);
    calls.lease(AGENT, VOICE, "voice_front", "call_example_old", Some(25));
    calls.lease("agent_example_retired", VOICE, "voice_front", CALL, Some(1));
    calls
        .conn
        .execute(
            "UPDATE agent_identity_replica_agent SET terminal_reason='deleted', terminal_at_ms=2
             WHERE agent_id='agent_example_retired'",
            [],
        )
        .unwrap();

    let with_card = with(
        request("send_example_1"),
        "notice_record",
        json!({"writer": VOICE, "id": "card_example_1"}),
    );
    let ok = |duplicate: bool| Ok(json!({"accepted": true, "duplicate": duplicate}));
    let err = |code: &str, message: &str| Err((code.to_owned(), message.to_owned()));
    let cases = [
        ("accepted-with-card", VOICE, with_card.clone(), ok(false)),
        ("repeated", VOICE, with_card, ok(true)),
        (
            "accepted-without-card",
            VOICE,
            request("send_example_2"),
            ok(false),
        ),
        (
            "not-permitted",
            "",
            request("send_example_3"),
            err(
                "not_permitted",
                "Only a module on its own route can hand over a call.",
            ),
        ),
        (
            "voice-call-unknown",
            VOICE,
            with(
                request("send_example_4"),
                "call_id",
                json!("call_example_other"),
            ),
            err(
                "voice_call_unknown",
                "This module had no lease for this call with this agent.",
            ),
        ),
        (
            "voice-call-over",
            VOICE,
            with(
                request("send_example_5"),
                "call_id",
                json!("call_example_old"),
            ),
            err(
                "voice_call_over",
                "The call's lease ended more than 24 hours ago.",
            ),
        ),
        (
            "request-invalid",
            VOICE,
            with(request("send_example_6"), "text", json!("")),
            err(
                "request_invalid",
                "A member of the request is missing or wrong.",
            ),
        ),
        (
            "voice-call-conflict",
            VOICE,
            with(request("send_example_2"), "text", json!("Another text.")),
            err(
                "voice_call_conflict",
                "This send_id was used before with another text.",
            ),
        ),
        (
            "agent-gone",
            VOICE,
            with(
                request("send_example_7"),
                "agent_id",
                json!("agent_example_retired"),
            ),
            err(
                "agent_gone",
                "This agent is retired, archived or merged into another one.",
            ),
        ),
    ];
    let folder =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/voice-call-deliver-v1");
    let update = std::env::var_os("UPDATE_VOICE_CALL_VECTORS").is_some();
    for (name, module, params, expected) in cases {
        let answer = if module.is_empty() {
            let route = calls.rig.bind(Some(subc_protocol::Principal::Direct)).await;
            calls.rig.call(route, OP, &params).await
        } else {
            calls.deliver(module, &params).await
        };
        let told = answer.as_ref().map(Value::clone).map_err(|error| {
            let member = |name: &str| error[name].as_str().unwrap().to_owned();
            (member("code"), member("message"))
        });
        assert_eq!(told, expected, "{name}");
        let reply = match answer {
            Ok(result) => json!({"result": result}),
            Err(error) => json!({"error": error}),
        };
        let sample = json!({"request": {"method": OP, "params": params}, "reply": reply});
        let text = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        let path = folder.join(format!("{name}.json"));
        if update {
            std::fs::write(&path, &text).unwrap();
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text, "{name}");
    }

    let waiting = calls.waiting(AGENT);
    assert_eq!(waiting.len(), 2, "a repeat delivers nothing twice");
    assert!(waiting
        .iter()
        .all(|item| item.family == FAMILY && item.passes_dnd()));
}

#[tokio::test]
async fn recorded_calls_are_accepted_once() {
    let request = |bytes: &str| {
        let recorded: Value = serde_json::from_str(bytes).unwrap();
        assert_eq!(recorded["method"], OP);
        recorded["params"].clone()
    };
    macro_rules! recorded {
        ($name:literal) => {
            request(include_str!(concat!(
                "../../../test-vectors/colliculus-voice-call-v1/",
                $name,
                ".json"
            )))
        };
    }
    for (sent, again) in [
        (recorded!("with-card"), recorded!("repeated")),
        (recorded!("without-card"), recorded!("without-card")),
    ] {
        let mut calls = Calls::new().await;
        let agent = sent["agent_id"].as_str().unwrap();
        calls
            .rig
            .store()
            .register_inbox_test_head(agent, "opencode", "ses_recorded_call")
            .unwrap();
        let call = sent["call_id"].as_str().unwrap();
        calls.lease(agent, "colliculus", "voice_front", call, Some(1));
        for (params, duplicate) in [(&sent, false), (&again, true)] {
            assert_eq!(
                calls.deliver("colliculus", params).await.unwrap(),
                json!({"accepted": true, "duplicate": duplicate})
            );
        }
        assert_eq!(calls.waiting(agent).len(), 1);
    }
}

#[tokio::test]
async fn only_the_module_that_held_the_calls_lease_may_hand_it_over() {
    let mut calls = Calls::new().await;
    let store = calls.rig.store();
    store
        .register_inbox_test_head("agent_example_other", "opencode", "ses_other")
        .unwrap();
    calls.lease(AGENT, "another-voice", "voice_front", CALL, None);
    calls.lease(AGENT, VOICE, "read", CALL, None);
    calls.lease("agent_example_other", VOICE, "voice_front", CALL, None);
    assert_eq!(
        calls.refused(&request("send_1")).await,
        "voice_call_unknown"
    );

    calls.lease(AGENT, VOICE, "voice_front", CALL, Some(23));
    let ok = |duplicate: bool| Ok(json!({"accepted": true, "duplicate": duplicate}));
    let params = request("send_1");
    assert_eq!(calls.deliver(VOICE, &params).await, ok(false));

    // The answer to a repeat doesn't depend on the lease, which may be too old
    // by then or already deleted.
    calls
        .conn
        .execute("DELETE FROM head_reader_lease WHERE agent_id=?1", [AGENT])
        .unwrap();
    assert_eq!(calls.deliver(VOICE, &params).await, ok(true));
    let elsewhere = with(params, "agent_id", json!("agent_example_other"));
    assert_eq!(calls.refused(&elsewhere).await, "voice_call_conflict");
    assert_eq!(calls.waiting(AGENT).len(), 1);
    assert!(calls.waiting("agent_example_other").is_empty());
}

#[tokio::test]
async fn an_agent_on_another_computer_gets_the_call_and_an_archived_one_does_not() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
    let mut calls = Calls::new().await;
    let store = calls.rig.store();
    for (agent, status) in [
        ("agent_example_moved", "held_elsewhere"),
        ("agent_example_archived", "archived"),
    ] {
        calls.lease(agent, VOICE, "voice_front", CALL, Some(1));
        store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: agent.into(),
                status: status.into(),
                holder: None,
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms: 2,
            })
            .unwrap();
    }
    let to = |agent: &str| with(request(agent), "agent_id", json!(agent));
    let accepted = calls.deliver(VOICE, &to("agent_example_moved")).await;
    assert_eq!(accepted.unwrap()["accepted"], true);
    assert_eq!(calls.waiting("agent_example_moved").len(), 1);
    assert_eq!(
        calls.refused(&to("agent_example_archived")).await,
        "agent_gone"
    );
}

#[tokio::test]
async fn a_wrong_member_is_named_and_the_text_may_have_80000_bytes() {
    let mut calls = Calls::new().await;
    calls.lease(AGENT, VOICE, "voice_front", CALL, None);
    for (field, member, value) in [
        ("agent_id", "agent_id", json!(7)),
        ("call_id", "call_id", json!("two words")),
        ("send_id", "send_id", json!("x".repeat(129))),
        ("send_id", "send_id", json!("é")),
        ("text", "text", Value::Null),
        ("text", "text", json!("é".repeat(40_001))),
        ("said_at_ms", "said_at_ms", json!(-1)),
        ("said_at_ms", "said_at_ms", json!("noon")),
        ("title", "title", json!("A member nobody knows")),
        ("notice_record", "notice_record", json!("card")),
        (
            "notice_record.id",
            "notice_record",
            json!({"writer": VOICE, "id": ""}),
        ),
        (
            "notice_record.writer",
            "notice_record",
            json!({"writer": "another-module", "id": "card"}),
        ),
        (
            "notice_record.view",
            "notice_record",
            json!({"writer": VOICE, "id": "card", "view": "x"}),
        ),
    ] {
        let params = with(request("send_1"), member, value);
        let refusal = calls.deliver(VOICE, &params).await.unwrap_err();
        assert_eq!(refusal["code"], "request_invalid", "{field}");
        assert_eq!(refusal["detail"], json!({"field": field}));
    }
    assert!(calls.waiting(AGENT).is_empty());

    let longest = with(request("send_1"), "text", json!("é".repeat(40_000)));
    calls.deliver(VOICE, &longest).await.unwrap();
    assert_eq!(calls.waiting(AGENT).len(), 1);
}

/// A module may also hold a route on an agent's own scope. That route acts for
/// the agent, not for the module.
#[tokio::test]
async fn a_modules_route_on_an_agents_scope_is_refused() {
    let (handler, scoped) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut route = scoped.clone();
    assert!(route.scope.is_some());
    route.surface = RouteSurface::Management;
    route.carrier = Some(subc_protocol::Principal::Reserved {
        module_id: VOICE.into(),
    });
    let envelope: MethodEnvelope =
        serde_json::from_value(json!({"method": OP, "params": request("send_1")})).unwrap();
    let code = |route: &RouteContext| match serve_voice_call(&state, Some(route), &envelope) {
        Some(HandlerOutcome::Error { code, .. }) => code,
        _ => panic!("expected a refusal"),
    };
    assert_eq!(code(&route), "not_permitted");
    route.scope = None;
    assert_eq!(code(&route), "voice_call_unknown");
}
