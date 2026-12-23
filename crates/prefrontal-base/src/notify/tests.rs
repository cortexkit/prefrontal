use super::*;

pub(super) const HEAD_REF: &str = "0123456789abcdef0123456789abcdef";

pub(super) fn fixture() -> (
    prefrontal_core_store::ScratchDir,
    AlfonsoCoreStore,
    ScopeStamp,
) {
    let scratch = prefrontal_core_store::ScratchDir::new("notify-tool");
    let descriptor = prefrontal_core_store::dev_descriptor(
        "notify-tool",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    rusqlite::Connection::open(scratch.join("store.db")).unwrap().execute(
        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
         VALUES (?1,'head',1,'opencode','head-a','opencode:head-session',0,0)", [HEAD_REF],
    ).unwrap();
    let stamp = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
        "ref":HEAD_REF,"scope_epoch":1,"kind":"head","owner_authorized":true,"attributes":{"agent_id":"head-a"}
    }))
    .unwrap();
    (scratch, store, stamp)
}

fn send() -> Value {
    json!({"action":"send","title":"Release 0.4 build failed","severity":"info"})
}

fn code(result: Result<Value, ErrorBody>) -> String {
    result.unwrap_err().code
}

fn writes(scratch: &prefrontal_core_store::ScratchDir) -> (i64, i64, i64) {
    rusqlite::Connection::open(scratch.join("store.db"))
        .unwrap()
        .query_row(
            "SELECT (SELECT count(*) FROM user_notice),
            (SELECT count(*) FROM user_notice_client_reply),
            (SELECT count(*) FROM user_notice_send_charge)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
}

#[test]
fn admission_and_send_refusal_order_write_nothing() {
    let (scratch, store, head) = fixture();
    let mut worker = head.clone();
    worker.kind = ScopeKind::Worker;
    let mut missing = head.clone();
    missing.attributes.agent_id = None;
    let mut stale = head.clone();
    stale.scope_epoch = 2;
    let mut foreign_owner = head.clone();
    foreign_owner.owner = subc_protocol::Principal::Reserved {
        module_id: "other".into(),
    };
    for scope in [
        None,
        Some(&worker),
        Some(&missing),
        Some(&stale),
        Some(&foreign_owner),
    ] {
        for action in ["send", "resolve", "list"] {
            assert_eq!(
                code(call(
                    &store,
                    scope,
                    &json!({"action":action,"clientId":"","title":""}),
                    || 0
                )),
                "notice.not_a_head"
            );
            assert_eq!(writes(&scratch), (0, 0, 0));
        }
    }
    let mut args = json!({"action":"send","clientId":"","title":"","body":"x".repeat(2001),"severity":"bad","key":"!","attachments":[false]});
    for (field, value, expected) in [
        ("clientId", json!(""), "notice.client_id_invalid"),
        ("clientId", json!("retry"), "notice.title_invalid"),
        ("title", json!("valid"), "notice.body_too_long"),
        ("body", json!("valid"), "notice.severity_invalid"),
        ("severity", json!("info"), "notice.key_invalid"),
        ("key", json!("valid"), "notice.attachment_invalid"),
    ] {
        args[field] = value;
        assert_eq!(code(call(&store, Some(&head), &args, || 0)), expected);
        assert_eq!(writes(&scratch), (0, 0, 0));
    }
    args["attachments"] = json!([]);
    let first = call(&store, Some(&head), &args, || 0).unwrap();
    assert_eq!(writes(&scratch), (1, 1, 1));
    let replay = json!({"action":"send","clientId":"retry","title":false,"key":false});
    assert_eq!(
        call(&store, Some(&head), &replay, || panic!(
            "replay stamped a send"
        ))
        .unwrap(),
        first
    );
    assert_eq!(writes(&scratch), (1, 1, 1));
}

/// The schema lists only `action` as required, so a send may leave severity
/// out. It is listed as info rather than refused; a wrong value still refuses.
#[test]
fn send_without_severity_is_info() {
    for args in [
        json!({"title":"Build done"}),
        json!({"title":"Build done","severity":null}),
    ] {
        assert_eq!(crate::notify::content(&args).unwrap().severity, "info");
    }
    assert_eq!(
        crate::notify::content(&json!({"title":"Build done","severity":"high"})).err(),
        Some("notice.severity_invalid")
    );
}

#[test]
fn unicode_lengths_formats_and_resolve_validation() {
    let (scratch, store, head) = fixture();
    for key in ["".into(), "x".repeat(129), "invalid!".into(), "é".into()] {
        let mut args = send();
        args["key"] = json!(key);
        assert_eq!(
            code(call(&store, Some(&head), &args, || 0)),
            "notice.key_invalid"
        );
    }
    for id in [
        "".into(),
        "x".repeat(129),
        "é".into(),
        "\n".into(),
        "\u{7f}".into(),
    ] {
        let mut args = send();
        args["clientId"] = json!(id);
        assert_eq!(
            code(call(&store, Some(&head), &args, || 0)),
            "notice.client_id_invalid"
        );
    }
    for title in ["".into(), "é".repeat(121), "first\nsecond".into()] {
        let mut args = send();
        args["title"] = json!(title);
        assert_eq!(
            code(call(&store, Some(&head), &args, || 0)),
            "notice.title_invalid"
        );
    }
    for resolution in ["é".repeat(121), "first\nsecond".into()] {
        assert_eq!(
            code(call(
                &store,
                Some(&head),
                &json!({"action":"resolve","id":1,"resolution":resolution}),
                || 0
            )),
            "notice.resolution_invalid"
        );
    }
    assert_eq!(writes(&scratch), (0, 0, 0));
    let mut args = send();
    args["title"] = json!("é".repeat(120));
    args["body"] = json!("文".repeat(2000));
    args["key"] = json!("._:-".repeat(32));
    args["clientId"] = json!(" ".repeat(128));
    args["attachments"] =
        json!(["https://example.com", {"url":"https://example.com/file.txt","title":"file"}]);
    let first = call(&store, Some(&head), &args, || 0).unwrap();
    let resolved = call(
        &store,
        Some(&head),
        &json!({"action":"resolve","id":first["id"],"resolution":"文".repeat(120)}),
        || 1,
    )
    .unwrap();
    assert_eq!(resolved["state"], "resolved");
    assert_eq!(
        call(&store, Some(&head), &json!({"action":"list"}), || 1).unwrap(),
        json!({"notices":[]})
    );
}

#[test]
fn sender_list_filters_and_limits_to_one_hundred() {
    let (scratch, store, head) = fixture();
    for time in 0..102 {
        call(&store, Some(&head), &send(), || time).unwrap();
    }
    let list = call(&store, Some(&head), &json!({"action":"list"}), || 0).unwrap();
    assert_eq!(list["notices"].as_array().unwrap().len(), 100);
    assert_eq!(list["notices"][0]["updatedAt"], 101);
    let id = list["notices"][0]["id"].as_i64().unwrap();
    let mut row = store.get_user_notice(id).unwrap().unwrap();
    row.expired_at = Some(102);
    store.save_user_notice(&row).unwrap();
    row = store.get_user_notice(id - 1).unwrap().unwrap();
    row.state = "dismissed".into();
    row.dismissed_at = Some(102);
    store.save_user_notice(&row).unwrap();
    row = store.get_user_notice(id - 2).unwrap().unwrap();
    row.state = "read".into();
    row.read_at = Some(102);
    store.save_user_notice(&row).unwrap();
    let list = call(&store, Some(&head), &json!({"action":"list"}), || 0).unwrap();
    assert_eq!(list["notices"][0]["id"], id - 2);
    assert_eq!(list["notices"][0]["state"], "read");
    rusqlite::Connection::open(scratch.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE session_scope SET removed_at=103 WHERE scope_ref=?1",
            [HEAD_REF],
        )
        .unwrap();
    assert_eq!(
        code(call(&store, Some(&head), &send(), || 104)),
        "notice.not_a_head"
    );
}

#[test]
fn catalog_and_runner_contract_offer_notify() {
    let catalog = catalog_tools();
    assert_eq!(catalog.len(), 1);
    assert!(crate::persona::tool_gate::HEAD_PROVIDER_CAPABILITIES.contains(&CAPABILITY));
    assert!(crate::runner_head_tools::TOOLS.contains(&"notify"));
    assert!(crate::persona::tool_gate::module_tool_granted(
        "notify", true
    ));
    assert!(crate::persona::tool_gate::module_tool_granted(
        "notify", false
    ));
    let served = crate::forwarding_provider::ServedTools::from_catalog_modules(&[]);
    let answer =
        crate::forwarding_provider::answer_catalog(&json!({"params":{}}), &served).unwrap();
    let tool = answer["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "notify")
        .unwrap();
    assert_eq!(tool["modes"], json!(["classic", "codemode"]));
    assert_eq!(
        crate::runner_head_tools::input_schema("notify").unwrap(),
        definition()["inputSchema"]
    );
    assert_eq!(
        crate::runner_head_tools::description("notify"),
        definition()["description"].as_str().unwrap()
    );
}

#[test]
fn attachment_shapes_follow_the_ask_contract() {
    let schema = definition()["inputSchema"]["properties"]["attachments"].clone();
    let validator = jsonschema::validator_for(&schema).unwrap();
    for (value, valid) in [
        (
            json!(["https://example.com", {"path":"file.txt","title":"file","mime":"text/plain"}, {"url":"https://example.com"}, {"artifact_id":"art_0123456789abcdef"}]),
            true,
        ),
        (json!([{"path":"file.txt","extra":true}]), false),
        (
            json!([{"path":"file.txt","url":"https://example.com"}]),
            false,
        ),
        (
            json!([{"artifact_id":"art_0123456789abcdef","title":"file"}]),
            false,
        ),
        (json!([false]), false),
    ] {
        assert_eq!(validator.is_valid(&value), valid);
        assert_eq!(attachments(Some(&value)).is_ok(), valid);
    }
    assert!(attachments(Some(&json!([{"artifact_id":"art_bad"}]))).is_err());
}

#[test]
fn captured_head_tool_samples() {
    let (_scratch, store, head) = fixture();
    let mut worker = head.clone();
    worker.kind = ScopeKind::Worker;
    let requests = vec![
        ("created", send()),
        (
            "keyed",
            json!({"action":"send","key":"release:1","severity":"urgent","title":"Release 0.4 build failed"}),
        ),
        (
            "updated",
            json!({"action":"send","key":"release:1","severity":"info","title":"Release 0.4 is published"}),
        ),
        ("list", json!({"action":"list"})),
        (
            "resolved",
            json!({"action":"resolve","key":"release:1","resolution":"Fixed in 0.4.1"}),
        ),
        (
            "repeat-resolve",
            json!({"action":"resolve","id":2,"resolution":"Retried by hand"}),
        ),
        (
            "reopened",
            json!({"action":"send","key":"release:1","severity":"attention","title":"Release 0.4 build failed again"}),
        ),
        ("notice.not_a_head", send()),
        (
            "notice.title_invalid",
            json!({"action":"send","severity":"info","title":""}),
        ),
        (
            "notice.body_too_long",
            json!({"action":"send","severity":"info","title":"Release 0.4 build failed","body":"x".repeat(2001)}),
        ),
        (
            "notice.severity_invalid",
            json!({"action":"send","severity":"bad","title":"Release 0.4 build failed"}),
        ),
        (
            "notice.key_invalid",
            json!({"action":"send","severity":"info","title":"Release 0.4 build failed","key":"!"}),
        ),
        (
            "notice.client_id_invalid",
            json!({"action":"send","clientId":""}),
        ),
        (
            "notice.attachment_invalid",
            json!({"action":"send","severity":"info","title":"Release 0.4 build failed","attachments":[false]}),
        ),
        (
            "notice.resolution_invalid",
            json!({"action":"resolve","id":1,"resolution":"first\nsecond"}),
        ),
        ("notice.target_missing", json!({"action":"resolve"})),
        ("notice.not_found", json!({"action":"resolve","id":999})),
    ];
    let samples: Vec<Value> = requests.into_iter().map(|(label, request)| {
        let scope = if label == "notice.not_a_head" { &worker } else { &head };
        let reply = tool_result(call(&store, Some(scope), &request, || 1_000));
        if label.starts_with("notice.") { assert_eq!(reply["structuredContent"]["code"], label); }
        json!({"label":label,"caller":if label == "notice.not_a_head" {"worker"} else {"head"},"request":request,"reply":reply})
    }).collect();
    let actual = serde_json::to_string_pretty(&samples).unwrap() + "\n";
    if std::env::var_os("UPDATE_NOTIFY_SAMPLES").is_some() {
        std::fs::write(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/fixtures/notify/head-tool.json"
            ),
            actual,
        )
        .unwrap();
    } else {
        assert_eq!(
            actual,
            include_str!("../../../prefrontal-core-module/tests/fixtures/notify/head-tool.json")
        );
    }
}

#[test]
fn an_agent_call_key_is_the_send_retry_id_and_an_agent_client_id_is_dropped() {
    let args = json!({"action":"send","title":"t","clientId":"made-up"});
    let first = super::with_call_key(&args, Some("msg_1/toolu_1"));
    let repeat = super::with_call_key(&args, Some("msg_1/toolu_1"));
    let other = super::with_call_key(&args, Some("msg_1/toolu_2"));
    assert_eq!(first["clientId"], repeat["clientId"]);
    assert_ne!(first["clientId"], other["clientId"]);
    assert!(first["clientId"].as_str().unwrap().starts_with("call:"));
    assert!(super::client_id(&first).is_ok());
    assert!(super::with_call_key(&args, None).get("clientId").is_none());
}
