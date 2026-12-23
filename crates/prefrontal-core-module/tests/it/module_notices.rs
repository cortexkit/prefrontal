use prefrontal_core_module::{
    manager_runtime::ManagerRuntime,
    module_notice::{dispatch, POST, RESOLVE},
};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests,
    user_notice::{UserNoticeContent, UserNoticeSender},
    AlfonsoCoreStore, ScratchDir,
};
use serde_json::{json, Value};
use std::sync::Arc;

const NOW: i64 = 1_700_000_000_000;
const CALLER: &str = "reserved:callosum";

struct Fixture {
    dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("module-notices");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "module-notices",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        Self { dir, store }
    }

    fn call(&self, method: &str, params: Value) -> Value {
        dispatch(&self.store, Some(CALLER), method, params, NOW).unwrap()
    }

    fn count(&self) -> i64 {
        rusqlite::Connection::open(self.dir.join("store.sqlite"))
            .unwrap()
            .query_row("SELECT count(*) FROM user_notice", [], |r| r.get(0))
            .unwrap()
    }
}

fn post() -> Value {
    json!({"title":"Test iPhone registered a new approval key", "severity":"attention", "key":"consent-key:phone", "client_id":"registration-1"})
}

#[tokio::test]
async fn module_notice_admission_and_direct_dispatch_refuse_spoofing() {
    let f = Fixture::new();
    for method in [POST, RESOLVE] {
        assert!(ManagerRuntime::handles(method));
        for principal in [
            None,
            Some("reserved:basal"),
            Some(prefrontal_core::module_name!("reserved:", "")),
            Some("callosum"),
            Some("agent:callosum"),
        ] {
            let mut params = post();
            params["principal"] = json!(CALLER);
            assert_eq!(
                dispatch(&f.store, principal, method, params, NOW)
                    .unwrap_err()
                    .code,
                "notice.module_principal_refused"
            );
        }
        let mut spoof = post();
        spoof["principal"] = json!(CALLER);
        assert_eq!(
            dispatch(&f.store, Some(CALLER), method, spoof.clone(), NOW)
                .unwrap_err()
                .code,
            "invalid_request"
        );
        let runtime = Arc::new(ManagerRuntime::new_for_tests(
            f.store.clone(),
            f.dir.join("subc.json"),
            f.dir.join("store.sqlite"),
            f.dir.path().to_path_buf(),
        ));
        assert_eq!(
            runtime.dispatch(method, spoof).await.unwrap_err().code,
            "notice.module_principal_refused"
        );
    }
    assert_eq!(f.count(), 0);
    assert_eq!(f.call(POST, post())["outcome"], "created");
}

#[test]
fn module_notice_from_browser_and_computer_use_speaks_for_the_installation() {
    let f = Fixture::new();
    let key = "os-permission:screen-recording";
    let sent = dispatch(
        &f.store,
        Some("reserved:cerebellum"),
        POST,
        json!({"title":"macOS asks for a permission", "severity":"urgent", "key":key}),
        NOW,
    )
    .unwrap();
    assert_eq!(sent["outcome"], "created");
    assert_eq!(sent["deliveredSeverity"], "urgent");
    let listed =
        prefrontal_core_module::notice_app::call(&f.store, "notice.list", &json!({}), NOW).unwrap();
    assert_eq!(listed["notices"][0]["senderName"], "CortexKit");

    // The other listed module has no notice with this key.
    assert_eq!(
        dispatch(&f.store, Some(CALLER), RESOLVE, json!({"key":key}), NOW)
            .unwrap_err()
            .code,
        "notice.not_found"
    );
    let closed = dispatch(
        &f.store,
        Some("reserved:cerebellum"),
        RESOLVE,
        json!({"key":key}),
        NOW,
    )
    .unwrap();
    assert_eq!(closed["state"], "resolved");
}

/// The request Usage Limits sends after it used a saved reset by itself.
#[test]
fn module_notice_from_usage_limits_about_a_used_reset_arrives_once() {
    let f = Fixture::new();
    let send = || {
        dispatch(
            &f.store,
            Some("reserved:insula"),
            POST,
            json!({
                "title":"A saved reset was used for Claude (second)",
                "body":"All accounts were at their limit. 1 left.",
                "severity":"attention",
                "key":"saved-reset:claude.0123456789abcdef",
                "client_id":"saved-reset:claude.0123456789abcdef",
            }),
            NOW,
        )
        .unwrap()
    };
    let sent = send();
    assert_eq!(sent["outcome"], "created");
    assert_eq!(sent["deliveredSeverity"], "attention");
    assert_eq!(send(), sent);
    assert_eq!(f.count(), 1);
    let listed =
        prefrontal_core_module::notice_app::call(&f.store, "notice.list", &json!({}), NOW).unwrap();
    assert_eq!(listed["notices"][0]["senderName"], "Usage Limits");
}

#[test]
fn module_notice_key_update_client_replay_namespaces_and_resolve() {
    let f = Fixture::new();
    let first = f.call(POST, post());
    let id = first["id"].as_i64().unwrap();
    let before = f.store.get_user_notice(id).unwrap().unwrap();
    assert_eq!(
        (
            &*before.sender_kind,
            &*before.sender_id,
            before.subject_agent_id
        ),
        ("module", CALLER, None)
    );
    let mut update = post();
    update["client_id"] = json!("registration-2");
    update["title"] = json!("Test iPhone registered another approval key");
    let updated = f.call(POST, update);
    assert_eq!(updated["id"], first["id"]);
    assert_eq!(updated["outcome"], "updated");
    let row = f.store.get_user_notice(id).unwrap().unwrap();
    assert_eq!(row.update_count, 2);
    assert_ne!(row.title, before.title);
    assert_eq!(row.created_at, before.created_at);
    // Retry validation runs after the durable first-reply lookup, even after updates.
    assert_eq!(
        f.call(
            POST,
            json!({"client_id":"registration-1", "title":17, "severity":"invalid"})
        ),
        first
    );
    assert_eq!(f.count(), 1);

    let other = UserNoticeSender {
        kind: "module",
        id: "reserved:other",
        subject_agent_id: None,
    };
    let other_reply = f
        .store
        .send_user_notice(
            &other,
            Some("registration-1"),
            || {
                Ok(UserNoticeContent {
                    title: "A notice from another module".into(),
                    body: None,
                    severity: "info".into(),
                    key: Some("consent-key:phone".into()),
                    attachments: None,
                })
            },
            || NOW,
        )
        .unwrap()
        .unwrap();
    assert_ne!(other_reply.id, id);
    let resolved = f.call(
        RESOLVE,
        json!({"key":"consent-key:phone", "resolution":"The new key was confirmed"}),
    );
    assert_eq!(resolved["id"], id);
    assert_eq!(resolved["state"], "resolved");
    assert_eq!(
        f.store
            .get_user_notice(other_reply.id)
            .unwrap()
            .unwrap()
            .state,
        "unread"
    );
    assert_eq!(f.call(POST, post()), first);
    assert_eq!(
        f.store.get_user_notice(id).unwrap().unwrap().state,
        "resolved"
    );
    assert_eq!(
        dispatch(
            &f.store,
            Some(CALLER),
            RESOLVE,
            json!({"key":"missing"}),
            NOW
        )
        .unwrap_err()
        .code,
        "notice.not_found"
    );
}

#[test]
fn module_notice_field_limits_match_notify() {
    let f = Fixture::new();
    for (field, value, code) in [
        ("title", json!("x".repeat(121)), "notice.title_invalid"),
        ("title", json!("two\nlines"), "notice.title_invalid"),
        ("body", json!("x".repeat(2001)), "notice.body_too_long"),
        ("severity", json!("unknown"), "notice.severity_invalid"),
        ("severity", Value::Null, "notice.severity_invalid"),
        ("key", json!("with space"), "notice.key_invalid"),
        (
            "client_id",
            json!("x".repeat(129)),
            "notice.client_id_invalid",
        ),
        ("client_id", json!("\n"), "notice.client_id_invalid"),
    ] {
        let mut params = post();
        params[field] = value;
        assert_eq!(
            dispatch(&f.store, Some(CALLER), POST, params, NOW)
                .unwrap_err()
                .code,
            code
        );
    }
    assert_eq!(
        dispatch(
            &f.store,
            Some(CALLER),
            RESOLVE,
            json!({"key":"valid", "resolution":"x".repeat(121)}),
            NOW
        )
        .unwrap_err()
        .code,
        "notice.resolution_invalid"
    );
    assert_eq!(f.count(), 0);
    f.call(POST, json!({"title":"x".repeat(120),"body":"x".repeat(2000),"severity":"info","key":"x".repeat(128),"client_id":"x".repeat(128)}));
    f.call(
        POST,
        json!({"title":"A notice with no key or client id", "severity":"info"}),
    );
    assert_eq!(f.count(), 2);
}

#[test]
fn module_notice_rate_limits_and_push_reservations_use_shared_policy() {
    let f = Fixture::new();
    for n in 0..21 {
        let reply = f.call(POST, json!({"title":"A module notice", "severity":"urgent", "client_id":format!("send-{n}")}));
        let expected = if n < 3 {
            "urgent"
        } else if n < 20 {
            "attention"
        } else {
            "info"
        };
        assert_eq!(reply["deliveredSeverity"], expected, "send {n}");
        let row = f
            .store
            .get_user_notice(reply["id"].as_i64().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(row.pushed_at.is_some(), n < 3);
    }
    let attention = f
        .store
        .schedule_user_notice_attention(|| NOW)
        .unwrap()
        .unwrap();
    assert_eq!(attention.notices[0].sender_kind, "module");
    assert_eq!(attention.notices[0].delivered_severity, "attention");
    let reply = f
        .store
        .send_user_notice(
            &UserNoticeSender {
                kind: "module",
                id: "reserved:other",
                subject_agent_id: None,
            },
            None,
            || {
                Ok(UserNoticeContent {
                    title: "A notice from another module".into(),
                    body: None,
                    severity: "urgent".into(),
                    key: None,
                    attachments: None,
                })
            },
            || NOW,
        )
        .unwrap()
        .unwrap();
    assert_eq!(reply.delivered_severity, "urgent");
}

#[test]
fn module_notice_real_handler_samples() {
    let f = Fixture::new();
    let mut samples = Vec::new();
    let mut capture = |name: &str, method: &str, params: Value, principal: Option<&str>| {
        let response = match dispatch(&f.store, principal, method, params.clone(), NOW) {
            Ok(result) => json!({"result":result}),
            Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
        };
        samples.push(json!({"name":name,"principal":principal,"method":method,"params":params,"reply":response}));
    };
    capture("post-new", POST, post(), Some(CALLER));
    let mut update = post();
    update["client_id"] = json!("registration-2");
    update["title"] = json!("Test iPhone registered another approval key");
    capture("post-key-update", POST, update, Some(CALLER));
    capture("post-client-replay", POST, post(), Some(CALLER));
    capture("non-allowlisted", POST, post(), Some("reserved:basal"));
    let app =
        prefrontal_core_module::notice_app::call(&f.store, "notice.list", &json!({}), NOW).unwrap();
    assert_eq!(app["notices"][0]["senderKind"], "module");
    assert_eq!(app["notices"][0]["senderName"], "Connected Devices");
    samples.push(json!({"name":"app-list","method":"notice.list","params":{},"result":app}));
    let push = f
        .store
        .schedule_user_notice_attention(|| NOW)
        .unwrap()
        .unwrap();
    let plaintext =
        prefrontal_core_module::manager_runtime::notice_push_plaintext(&f.store, &push, NOW);
    assert_eq!(plaintext["sender"]["kind"], "module");
    assert_eq!(plaintext["sender"]["name"], "Connected Devices");
    samples.push(json!({"name":"push-plaintext","payload":plaintext}));
    let mute = prefrontal_core_module::notice_app::call(
        &f.store,
        "notice.mute",
        &json!({"noticeId":1,"scope":"sender","duration":"forever"}),
        NOW,
    )
    .unwrap();
    assert_eq!(mute["senderKind"], "module");
    samples.push(json!({"name":"app-mute","method":"notice.mute","params":{"noticeId":1,"scope":"sender","duration":"forever"},"result":mute}));
    let muted =
        prefrontal_core_module::notice_app::call(&f.store, "notice.list", &json!({}), NOW).unwrap();
    samples
        .push(json!({"name":"app-list-muted","method":"notice.list","params":{},"result":muted}));
    let params = json!({"key":"consent-key:phone","resolution":"The new key was confirmed"});
    samples.push(json!({"name":"resolve","method":RESOLVE,"params":params,"result":f.call(RESOLVE,params.clone())}));
    let text = serde_json::to_string_pretty(&json!({"samples":samples})).unwrap() + "\n";
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/module-notice-v1/module-notice.json");
    if std::env::var_os("RECORD_MODULE_NOTICE_SAMPLES").is_some() {
        std::fs::write(&path, &text).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), text);
}

#[test]
fn module_notice_sample_checksums() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/module-notice-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut files = Vec::new();
    for line in sums.lines() {
        let (expected, file) = line.split_once("  ").unwrap();
        let actual = format!(
            "{:x}",
            Sha256::digest(std::fs::read(root.join(file)).unwrap())
        );
        assert_eq!(actual, expected, "{file}");
        files.push(file);
    }
    assert_eq!(files, ["module-notice.json", "notice-watch.json"]);
}
