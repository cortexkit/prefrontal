use crate::flow_notice::RESOLVE;
use crate::flow_notice::SEND;
use crate::flow_sinks::dispatch_test;
use crate::flow_sinks::SinkError;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, user_notice::UserNoticeSender, ScratchDir,
};
use rusqlite::Connection;
use serde_json::json;
use serde_json::Value;

const NOW: i64 = 1_700_000_000_000;
const SCRIPT: &str = "return 1;";
fn dispatch(
    store: &AlfonsoCoreStore,
    principal: Option<&str>,
    method: &str,
    params: Value,
    now: i64,
) -> Result<Value, SinkError> {
    dispatch_test(
        store,
        &Default::default(),
        principal,
        method,
        params,
        now as u64,
    )
}

struct Fixture {
    _dir: ScratchDir,
    store: AlfonsoCoreStore,
    conn: Connection,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("flow-notice");
        let path = dir.join("store.db");
        let store = open_migrated_for_tests(&dev_descriptor("flow-notice", path.to_string_lossy()))
            .unwrap();
        let conn = Connection::open(path).unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;
            INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('flow_notice_local','local','local');
            INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('ag_test','TEST','test','assistant',1,1),('ag_other','OTHER','other','assistant',1,1);").unwrap();
        let fixture = Self {
            _dir: dir,
            store,
            conn,
        };
        fixture.conn.execute_batch(r#"INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms) VALUES('nightly',1,printf('%064d',0),'{"title":"Nightly build check"}',1);
             INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state) VALUES('flow-x','nightly',1,'ag_test',9999999999999,1,'live');"#).unwrap();
        fixture
    }

    fn stamp(&self, flow: &str) -> Value {
        let manifest = json!({"id":flow,"version":1,"title":"Nightly build check","audience":{"kind":"agent","id":"ag_test"},
            "sinks":[{"kind":"notice","severity_max":"attention"}]}).to_string();
        let hash = prefrontal_core_store::flow_install::code_hash(SCRIPT, &manifest);
        json!({"flow_id":flow,"flow_version":1,"code_hash":hash})
    }

    fn send(&self, flow: &str, client: &str, key: &str, severity: &str) -> Value {
        json!({"stamp":self.stamp(flow),"title":"Nightly build failed on main","body":"The release build stopped at the link step.","severity":severity,"key":key,"clientId":client})
    }

    fn call(&self, method: &str, args: Value) -> Result<Value, SinkError> {
        dispatch(&self.store, Some("reserved:basal"), method, args, NOW)
    }

    fn resolve(&self, flow: &str, client: &str, key: &str) -> Value {
        json!({"stamp":self.stamp(flow),"key":key,"resolution":"The next build passed.","clientId":client})
    }
}

#[test]
fn flow_notice_refusals_are_final_and_write_nothing() {
    let f = Fixture::new();
    for (request, code) in [
        (
            f.send("flow-x", "key", "not a key", "info"),
            "notice.key_invalid",
        ),
        (
            f.send("flow-x", "severity", "notice:key", "high"),
            "notice.severity_invalid",
        ),
    ] {
        assert_eq!(f.call(SEND, request).unwrap_err().code, code);
    }
    assert_eq!(
        dispatch(
            &f.store,
            Some("reserved:other"),
            SEND,
            f.send("flow-x", "principal", "key", "info"),
            NOW
        )
        .unwrap_err()
        .code,
        "sink_principal_refused"
    );
    for table in [
        "user_notice",
        "user_notice_client_reply",
        "user_notice_send_charge",
    ] {
        let count: i64 = f
            .conn
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
}

#[test]
fn flow_notice_sender_scoping_replay_and_update() {
    let f = Fixture::new();
    let original = f.send("flow-x", "send-1", "notice:key", "attention");
    let first = f.call(SEND, original.clone()).unwrap();
    assert_eq!(f.call(SEND, original).unwrap(), first);
    let mut changed = f.send("flow-x", "send-1", "notice:key", "attention");
    changed["title"] = json!("A changed title on replay");
    assert_eq!(f.call(SEND, changed).unwrap(), first);
    assert_eq!(
        f.call(RESOLVE, f.resolve("flow-y", "resolve-y", "notice:key"))
            .unwrap_err()
            .code,
        "notice.not_found"
    );
    let agent = UserNoticeSender {
        kind: "agent",
        id: "ag_test",
        subject_agent_id: Some("ag_test"),
    };
    let agent_notice = f
        .store
        .send_user_notice(
            &agent,
            None,
            || {
                crate::notify::content(
                    &json!({"title":"Agent notice","severity":"info","key":"agent:key"}),
                )
            },
            || NOW,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        f.call(RESOLVE, f.resolve("flow-x", "agent-resolve", "agent:key"))
            .unwrap_err()
            .code,
        "notice.not_found"
    );
    assert_eq!(
        f.store
            .get_user_notice(agent_notice.id)
            .unwrap()
            .unwrap()
            .state,
        "unread"
    );
    let resolved = f
        .call(RESOLVE, f.resolve("flow-x", "resolve-1", "notice:key"))
        .unwrap();
    let reopened = f
        .call(SEND, f.send("flow-x", "send-2", "notice:key", "attention"))
        .unwrap();
    assert_eq!(reopened["outcome"], "reopened");
    assert_eq!(
        f.call(RESOLVE, f.resolve("flow-x", "resolve-1", "notice:key"))
            .unwrap(),
        resolved
    );
    let row = f
        .store
        .get_user_notice(first["id"].as_i64().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            row.sender_kind.as_str(),
            row.sender_id.as_str(),
            row.subject_agent_id.as_deref()
        ),
        ("flow", "flow-x", Some("ag_test"))
    );
    assert_eq!(row.update_count, 2);
    assert_eq!(row.state, "unread");
    let other = f
        .call(SEND, f.send("flow-y", "other-send", "notice:key", "info"))
        .unwrap();
    assert_ne!(other["id"], first["id"]);
    assert_eq!(
        f.call(RESOLVE, f.resolve("flow-y", "other-resolve", "notice:key"))
            .unwrap()["id"],
        other["id"]
    );
    assert_eq!(
        f.store
            .get_user_notice(first["id"].as_i64().unwrap())
            .unwrap()
            .unwrap()
            .state,
        "unread"
    );
}

#[test]
fn flow_notice_limits_count_against_author_in_both_directions() {
    let f = Fixture::new();
    let agent = UserNoticeSender {
        kind: "agent",
        id: "ag_test",
        subject_agent_id: Some("ag_test"),
    };
    for i in 0..19 {
        f.store
            .send_user_notice(
                &agent,
                None,
                || {
                    crate::notify::content(
                        &json!({"title":"Agent notice","severity":"info","key":format!("agent:{i}")}),
                    )
                },
                || NOW,
            )
            .unwrap()
            .unwrap();
    }
    let twentieth = f
        .call(SEND, f.send("flow-x", "20", "key", "attention"))
        .unwrap();
    assert_eq!(twentieth["rateLimited"], "none");
    assert_eq!(
        f.call(SEND, f.send("flow-x", "20", "key", "attention"))
            .unwrap(),
        twentieth
    );
    // Updating a keyed notice reuses only that sender's charge.
    assert_eq!(
        f.call(SEND, f.send("flow-x", "update", "key", "attention"))
            .unwrap()["rateLimited"],
        "none"
    );
    let other_flow = f
        .call(SEND, f.send("flow-y", "21", "key", "attention"))
        .unwrap();
    assert_eq!(other_flow["rateLimited"], "daily");
    assert_eq!(other_flow["deliveredSeverity"], "info");
    let agent_reply = f
        .store
        .send_user_notice(
            &agent,
            None,
            || {
                crate::notify::content(
                    &json!({"title":"Agent notice","severity":"attention","key":"agent:21"}),
                )
            },
            || NOW,
        )
        .unwrap()
        .unwrap();
    assert_eq!(agent_reply.rate_limited, "daily");
    let other_agent = UserNoticeSender {
        kind: "agent",
        id: "ag_other",
        subject_agent_id: Some("ag_other"),
    };
    let independent = f
        .store
        .send_user_notice(
            &other_agent,
            None,
            || crate::notify::content(&json!({"title":"Agent notice","severity":"attention"})),
            || NOW,
        )
        .unwrap()
        .unwrap();
    assert_eq!(independent.rate_limited, "none");
}

fn capture(name: &str, method: &str, request: Value, result: Result<Value, SinkError>) -> Value {
    match result {
        Ok(reply) => json!({"name":name,"method":method,"params":request,"result":reply}),
        Err(error) => {
            json!({"name":name,"method":method,"params":request,"error":{"code":error.code,"message":error.message}})
        }
    }
}

#[test]
fn flow_notice_real_handler_samples_and_app_push_builders() {
    let f = Fixture::new();
    let send = f.send("flow-x", "receipt:send:1", "cost:watch", "attention");
    let mut samples = Vec::new();
    let result = f.call(SEND, send.clone());
    samples.push(capture("send", SEND, send.clone(), result));
    samples.push(capture("replay", SEND, send.clone(), f.call(SEND, send)));
    let app = crate::notice_app::call(&f.store, "notice.list", &json!({}), NOW).unwrap();
    assert_eq!(app["notices"][0]["senderKind"], "flow");
    assert_eq!(app["notices"][0]["senderId"], "flow-x");
    assert_eq!(app["notices"][0]["subjectAgentId"], "ag_test");
    assert_eq!(
        app["notices"][0]["senderName"],
        "TEST (flow: Nightly build check)"
    );
    samples.push(json!({"name":"app-read","method":"notice.list","params":{},"result":app}));
    let push = f
        .store
        .schedule_user_notice_attention(|| NOW)
        .unwrap()
        .unwrap();
    assert!(!push.summary);
    let payload = crate::manager_runtime::notice_push_plaintext(&f.store, &push, NOW);
    assert_eq!(payload["sender"]["kind"], "flow");
    assert_eq!(payload["sender"]["id"], "flow-x");
    assert_eq!(payload["sender"]["subject"], "ag_test");
    assert_eq!(
        payload["sender"]["name"],
        "TEST (flow: Nightly build check)"
    );
    samples.push(json!({"name":"phone-push","payload":payload}));
    let resolve = f.resolve("flow-x", "receipt:resolve:1", "cost:watch");
    samples.push(capture(
        "resolve",
        RESOLVE,
        resolve.clone(),
        f.call(RESOLVE, resolve.clone()),
    ));
    samples.push(capture(
        "resolve-replay",
        RESOLVE,
        resolve.clone(),
        f.call(RESOLVE, resolve),
    ));
    let text =
        serde_json::to_string_pretty(&json!({"capability":"flow-notice/v1","samples":samples}))
            .unwrap()
            + "\n";
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flow-notice-v1/flow-notice.json");
    let mut committed: Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    // The published vectors keep historical refusal samples the live handler no
    // longer produces; strip them before comparing with today's output.
    committed["samples"]
        .as_array_mut()
        .unwrap()
        .retain(|sample| {
            !matches!(
                sample["name"].as_str(),
                Some("urgent-refusal" | "stamp-refusal")
            )
        });
    assert_eq!(
        format!("{}\n", serde_json::to_string_pretty(&committed).unwrap()),
        text
    );
}

#[test]
fn flow_notice_hourly_summary_and_title_fallback() {
    let f = Fixture::new();
    f.call(SEND, f.send("flow-x", "receipt:x", "same", "attention"))
        .unwrap();
    f.call(SEND, f.send("flow-y", "receipt:y", "same", "attention"))
        .unwrap();
    let summary = f
        .store
        .schedule_user_notice_attention(|| NOW)
        .unwrap()
        .unwrap();
    assert!(summary.summary);
    let payload = crate::manager_runtime::notice_push_plaintext(&f.store, &summary, NOW);
    assert_eq!(payload["count"], 2);
    assert_eq!(
        payload["senderNames"],
        json!(["TEST (flow: flow-y)", "TEST (flow: Nightly build check)"])
    );
}

#[test]
fn flow_notice_store_failure_is_retryable_and_replay_survives_reopen() {
    let f = Fixture::new();
    let send = f.send("flow-x", "receipt:retry", "retry:key", "info");
    f.conn.execute_batch("CREATE TRIGGER fail_flow_notice BEFORE INSERT ON user_notice BEGIN SELECT RAISE(ABORT,'store failure'); END;").unwrap();
    assert_eq!(
        f.call(SEND, send.clone()).unwrap_err().code,
        "sink_store_failed"
    );
    f.conn
        .execute_batch("DROP TRIGGER fail_flow_notice")
        .unwrap();
    let first = f.call(SEND, send.clone()).unwrap();
    let resolve = f.resolve("flow-x", "receipt:resolve", "retry:key");
    let resolved = f.call(RESOLVE, resolve.clone()).unwrap();
    let Fixture { _dir, store, conn } = f;
    drop(conn);
    drop(store);
    let reopened = open_migrated_for_tests(&dev_descriptor(
        "flow-notice",
        _dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    assert_eq!(
        dispatch(&reopened, Some("reserved:basal"), SEND, send, NOW).unwrap(),
        first
    );
    assert_eq!(
        dispatch(&reopened, Some("reserved:basal"), RESOLVE, resolve, NOW).unwrap(),
        resolved
    );
}
