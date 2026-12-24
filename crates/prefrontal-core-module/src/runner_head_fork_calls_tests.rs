use super::*;

const CLAUDE_CODE: &str = include_str!("../../../test-vectors/fork-tools-v1/claude-code.json");
const OPENCODE: &str = include_str!("../../../test-vectors/fork-tools-v1/opencode2.json");
const PI: &str = include_str!("../../../test-vectors/fork-tools-v1/pi.json");

fn request(sample: &str, name: &str) -> Value {
    let sample: Value = serde_json::from_str(sample).unwrap();
    let mut request = sample["tool.call"]["request"].clone();
    request["name"] = json!(name);
    if let Some(tool) = runner_head_tools::catalog_tool(name) {
        request["schema_pin"] = json!(tool.schema_pin().encode().unwrap());
    }
    assert!(request["fork_id"].is_string());
    request
}

async fn send(
    module: &mut ModuleHarness,
    route: RouteHandle,
    request: &Value,
) -> (FrameType, Value) {
    let corr = module
        .send_request(route, serde_json::to_vec(request).unwrap())
        .await;
    let reply = module.read_reply(route, corr).await;
    (
        reply.header.ty,
        serde_json::from_slice(&reply.body).unwrap(),
    )
}

fn data_version(db: &rusqlite::Connection) -> i64 {
    db.query_row("PRAGMA data_version", [], |row| row.get(0))
        .unwrap()
}

#[tokio::test]
async fn head_fork_tool_samples_are_refused_before_writes() {
    let tools = ["ask", "say", "peer_send", "board", "browser_use"];
    let f = Fixture::new(&tools).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1003).await;
    let db = rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
    let before = data_version(&db);
    let mut normal = Vec::new();
    for (host, sample) in [
        ("claude-code", CLAUDE_CODE),
        ("opencode2", OPENCODE),
        ("pi", PI),
    ] {
        for name in tools {
            let mut request = request(sample, name);
            let (ty, body) = send(&mut module, route, &request).await;
            assert_eq!(ty, FrameType::Error, "{host}/{name}: {body}");
            assert_eq!(
                body["code"], "fork_calls_unsupported",
                "{host}/{name}: {body}"
            );
            assert!(body["message"]
                .as_str()
                .unwrap()
                .contains("a fork can't call it"));
            request.as_object_mut().unwrap().remove("fork_id");
            normal.push((host, name, request));
        }
    }
    assert_eq!(data_version(&db), before, "a fork committed a store change");

    for (host, name, request) in normal {
        let (ty, body) = send(&mut module, route, &request).await;
        let (expected_type, field, expected) = match name {
            "say" => (FrameType::Response, "isError", json!(false)),
            "ask" => (FrameType::Response, "errorCode", json!("invalid_argument")),
            "board" | "peer_send" => (FrameType::Response, "errorCode", json!("invalid_request")),
            // The retired head relay is refused before the sample's stale pin is checked.
            "browser_use" => (FrameType::Error, "code", json!("tool_schema_changed")),
            _ => unreachable!(),
        };
        assert_eq!(ty, expected_type, "{host}/{name}: {body}");
        assert_eq!(body[field], expected, "{host}/{name}: {body}");
    }
    assert_ne!(
        data_version(&db),
        before,
        "the ordinary say never stored its reply"
    );
    module.shutdown().await;
}

#[tokio::test]
async fn worker_fork_tool_calls_are_refused_even_with_a_null_fork_id() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1004, 1),
                RouteTarget::ToolProvider {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(BROCA_TOOL_ROUTE_HARNESS, "ses_worker"),
            )
            .with_principal(Principal::Reserved {
                module_id: "broca".into(),
            }),
        )
        .await;
    let db = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
    let before = data_version(&db);
    let mut request = request(PI, "ask");
    request["arguments"] = json!({"question": "Should the worker continue?"});
    for fork_id in [request["fork_id"].clone(), Value::Null] {
        request["fork_id"] = fork_id;
        let (ty, body) = send(&mut module, route, &request).await;
        assert_eq!(ty, FrameType::Error, "{body}");
        assert_eq!(body["code"], "fork_calls_unsupported", "{body}");
    }
    assert_eq!(data_version(&db), before, "a fork committed a store change");
    request.as_object_mut().unwrap().remove("fork_id");
    let (ty, body) = send(&mut module, route, &request).await;
    assert_eq!(ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], "session_scope_required", "{body}");
    module.shutdown().await;
}

#[tokio::test]
async fn owned_tool_catalog_pins_gate_real_runner_head_execution() {
    use cortexkit_role_tool_provider::call::{SchemaPin, ToolMajorPin, VersionedSchemaPin};

    let f = Fixture::new(&["say"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1005).await;
    let db = rusqlite::Connection::open(f.head.route_origin_path.join("store.sqlite")).unwrap();
    let tool = runner_head_tools::catalog_tool("say").unwrap();
    let version = tool.version.unwrap();
    let current = tool.schema_pin().encode().unwrap();
    let stale_digest = "0".repeat(64);
    let older =
        VersionedSchemaPin::Tp2(ToolMajorPin::new(&tool.name, &stale_digest, version.major))
            .encode()
            .unwrap();
    let legacy = VersionedSchemaPin::Tp1(SchemaPin::new(
        &tool.name,
        &tool.schema_digest,
        tool.semantics,
    ))
    .encode()
    .unwrap();
    let unfamiliar =
        VersionedSchemaPin::Tp1(SchemaPin::new(&tool.name, &stale_digest, tool.semantics))
            .encode()
            .unwrap();
    let breaking = VersionedSchemaPin::Tp2(ToolMajorPin::new(
        &tool.name,
        &tool.schema_digest,
        version.major + 1,
    ))
    .encode()
    .unwrap();

    for (index, (pin, refusal)) in [
        (older, None),
        (legacy, None),
        (
            unfamiliar,
            Some((
                "tool_schema_changed",
                json!({"tool": tool.name,"expected": stale_digest,"current": tool.schema_digest}),
            )),
        ),
        (
            breaking.clone(),
            Some((
                "tool_major_changed",
                json!({"tool": tool.name,"expected": breaking,"current": current}),
            )),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let before = data_version(&db);
        let request = json!({"name":tool.name,"arguments":{"text":"hello"},"schema_pin":pin,"call_key":format!("version-test:{index}")});
        let (ty, body) = send(&mut module, route, &request).await;
        if let Some((code, detail)) = refusal {
            assert_eq!(ty, FrameType::Error, "{body}");
            assert_eq!(body["code"], code);
            assert_eq!(body["detail"], detail);
            assert_eq!(data_version(&db), before);
        } else {
            assert_eq!(ty, FrameType::Response, "{body}");
            assert_eq!(body["isError"], false, "{body}");
            assert_ne!(data_version(&db), before);
        }
    }
    module.shutdown().await;
}

/// A runner reports a refusal as `tool_changed`, and so gets the head its new
/// tool, only when the refusal names the called tool and the exact pin the call
/// carried. The reply on the wire must therefore keep all three members.
#[tokio::test]
async fn an_older_major_of_an_owned_tool_is_refused_with_the_pins_a_runner_reports() {
    const OLD: &str = "tp2:room:a4f504bc99cfb94cfaf9d92dd031a3dc059de7808a977be04f5886baa5332a0b:1";
    let f = Fixture::new(&["room"]).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1006).await;
    let current = runner_head_tools::catalog_tool("room")
        .unwrap()
        .schema_pin()
        .encode()
        .unwrap();
    let request = json!({
        "name": "room", "arguments": {"action": "list"},
        "schema_pin": OLD, "call_key": "older-room",
    });
    let (ty, body) = send(&mut module, route, &request).await;
    assert_eq!(ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], "tool_major_changed", "{body}");
    assert_eq!(
        body["detail"],
        json!({"tool": "room", "expected": OLD, "current": current}),
        "{body}"
    );
    module.shutdown().await;
}
