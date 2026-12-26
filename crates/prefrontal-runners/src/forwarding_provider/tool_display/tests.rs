use super::*;
use cortexkit_role_tool_display::schema::validate_record;
use subc_client_rs::HandlerOutcome;

fn call(tool: &str) -> Value {
    json!({"name":tool,"call_key":"host-call","schema_pin":"tp1:host-pin","arguments":{}})
}
fn capture(tool: &str) -> Capture {
    Capture::new(
        &subc_protocol::Principal::Reserved {
            module_id: "runner".into(),
        },
        &call(tool),
    )
    .unwrap()
}

#[test]
fn principal_json_is_identical_across_protocol_versions() {
    let runner = subc_protocol::Principal::Reserved {
        module_id: "broca".into(),
    };
    assert_eq!(
        serde_json::to_vec(&runner).unwrap(),
        br#"{"kind":"reserved","module_id":"broca"}"#
    );
    let display_runner: cortexkit_role_tool_display::Principal =
        serde_json::from_value(serde_json::to_value(&runner).unwrap()).unwrap();
    assert_eq!(
        serde_json::to_vec(&display_runner).unwrap(),
        br#"{"kind":"reserved","module_id":"broca"}"#
    );
    for (old, expected) in [
        (
            subc_protocol::Principal::Reserved {
                module_id: "runner".into(),
            },
            json!({"kind":"reserved","module_id":"runner"}),
        ),
        (subc_protocol::Principal::Direct, json!({"kind":"direct"})),
        (
            subc_protocol::Principal::Unverified,
            json!({"kind":"unverified"}),
        ),
    ] {
        let wire = serde_json::to_value(&old).unwrap();
        assert_eq!(wire, expected);
        let new: cortexkit_role_tool_display::Principal =
            serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(new).unwrap(), wire);
        assert_eq!(
            serde_json::to_value(capture_with(&old).write.runner).unwrap(),
            expected
        );
    }
}
fn capture_with(principal: &subc_protocol::Principal) -> Capture {
    Capture::new(principal, &call("ask")).unwrap()
}

#[test]
fn keys_and_pins_come_only_from_the_call() {
    for missing in ["call_key", "schema_pin"] {
        let mut request = call("ask");
        request["arguments"] =
            json!({"call_key":"forged-key","schema_pin":"forged-pin","runner":{"kind":"direct"}});
        request.as_object_mut().unwrap().remove(missing);
        assert!(Capture::new(&subc_protocol::Principal::Direct, &request).is_none());
    }
    let mut request = call("ask");
    request["arguments"] =
        json!({"call_key":"forged-key","schema_pin":"forged-pin","runner":{"kind":"direct"}});
    let write = Capture::new(
        &subc_protocol::Principal::Reserved {
            module_id: "attested".into(),
        },
        &request,
    )
    .unwrap()
    .finish(&HandlerOutcome::Response(vec![]))
    .unwrap();
    assert_eq!(write.call_key, "host-call");
    assert_eq!(write.schema_pin, "tp1:host-pin");
    assert_eq!(
        serde_json::to_value(write.runner).unwrap(),
        json!({"kind":"reserved","module_id":"attested"})
    );
}

#[tokio::test]
async fn all_record_fields_validate_and_free_text_never_leaks() {
    let c = capture("ask");
    c.scope(async {
        note_ask(
            &json!({"request":{"requestID":"ask-1","rounds":[{"questions":[{},{}],"answers":{
            "single":{"value":{"own":"private own single"},"source":"person"},
            "multi":{"value":["a",{"own":"private own multi"}],"source":"person"}
        }}]},"question":"private prose","asks":[]}),
        );
    })
    .await;
    let write = c.finish(&HandlerOutcome::Response(vec![])).unwrap();
    assert_eq!(write.body["askId"], "ask-1");
    assert_eq!(write.body["formQuestions"], 2);
    assert_eq!(write.body["listed"], 0);
    assert!(!write.body.contains_key("question"));
    assert!(!serde_json::to_string(&write.body)
        .unwrap()
        .contains("private own"));
    validate_record(&write.body, &record_schema("ask").unwrap()).unwrap();

    let c = capture("work");
    c.scope(async {
        note_work(&json!({"workItemId":"wi_1","backgroundTaskId":"bg_1","campaignId":"ct_1","state":"running","selectedModel":{"providerID":"openai","modelID":"model","variant":"high"},"serviceTier":"priority","iq":90,"eq":70,"score":8,"items":[]}));
    }).await;
    let write = c.finish(&HandlerOutcome::Response(vec![])).unwrap();
    for (field, expected) in [
        ("workId", "wi_1"),
        ("executionId", "bg_1"),
        ("campaignId", "ct_1"),
        ("state", "running"),
        ("model", "openai/model:high"),
        ("serviceTier", "priority"),
    ] {
        assert_eq!(write.body[field], expected);
    }
    assert_eq!(write.body["iq"], 90);
    assert_eq!(write.body["eq"], 70);
    assert_eq!(write.body["score"], 8);
    validate_record(&write.body, &record_schema("work").unwrap()).unwrap();
}

#[tokio::test]
async fn peer_records_capture_registry_and_external_delivery_without_message_text() {
    for (agent, held, state) in [
        (Some("agent_0000000000000041"), false, "sent"),
        (Some("agent_0000000000000041"), true, "held"),
        (None, false, "sent"),
    ] {
        let mut input = call("peer_send");
        input["arguments"] = json!({"message":"private message"});
        let capture = Capture::new(&subc_protocol::Principal::Direct, &input).unwrap();
        capture
            .scope(async { note_peer_send(agent, "pm_0000000000000041", held) })
            .await;
        let write = capture.finish(&HandlerOutcome::Response(vec![])).unwrap();
        assert_eq!(write.body.get("toAgent").and_then(Value::as_str), agent);
        assert_eq!(write.body["messageId"], "pm_0000000000000041");
        assert_eq!(write.body["state"], state);
        assert!(!write.body.contains_key("message"));
        validate_record(
            &write.body,
            &embedded_manifest("peer_send").unwrap().record_schema,
        )
        .unwrap();
    }
}

#[tokio::test]
async fn room_records_capture_every_action_and_only_posts_get_a_sequence() {
    for action in [
        "create", "invite", "join", "post", "leave", "adjourn", "list",
    ] {
        let mut input = call("room");
        input["arguments"] = json!({"action":action,"text":"private post"});
        let room = (action != "list").then_some("rm_known");
        if !matches!(action, "create" | "list") {
            input["arguments"]["room_id"] = json!(room);
        }
        let seq = (action == "post").then_some(3);
        let capture = Capture::new(&subc_protocol::Principal::Direct, &input).unwrap();
        capture
            .scope(async {
                if matches!(action, "create" | "post") {
                    note_room(room, || seq);
                }
            })
            .await;
        let write = capture.finish(&HandlerOutcome::Response(vec![])).unwrap();
        assert_eq!(write.body["action"], action);
        assert_eq!(write.body.get("roomId").and_then(Value::as_str), room);
        assert_eq!(write.body.get("seq").and_then(Value::as_i64), seq);
        assert!(!write.body.contains_key("text"));
        validate_record(
            &write.body,
            &embedded_manifest("room").unwrap().record_schema,
        )
        .unwrap();
    }
}

#[tokio::test]
async fn ask_completion_write_uses_create_identity_and_only_structured_facts() {
    for (state, option, answered) in [
        ("answered", Some(0), None),
        ("answered", None, Some(2)),
        ("default", Some(1), None),
        ("dismissed", None, None),
        ("cancelled", None, None),
    ] {
        let origin = capture("ask")
            .scope(async { ask_completion_call().unwrap().origin })
            .await;
        let write = ask_completion_write(prefrontal_core_store::AskToolCompletion {
            origin,
            state: state.into(),
            option_index: option,
            answered,
            answered_by_agent: None,
        })
        .unwrap();
        assert_eq!(write.kind, DisplayKind::Completion);
        assert_eq!(write.call_key, "host-call");
        assert_eq!(write.schema_pin, "tp1:host-pin");
        assert_eq!(
            serde_json::to_value(write.runner).unwrap(),
            json!({"kind":"reserved","module_id":"runner"})
        );
        assert_eq!(write.body["state"], state);
        assert_eq!(write.body.get("option").and_then(Value::as_i64), option);
        assert_eq!(write.body.get("answered").and_then(Value::as_i64), answered);
        assert_eq!(
            write.body.len(),
            3 + usize::from(option.is_some()) + usize::from(answered.is_some())
        );
        validate_record(
            &write.body,
            &embedded_manifest("ask").unwrap().record_schema,
        )
        .unwrap();
    }
}

#[tokio::test]
async fn board_refused_ops_are_partial_and_identifier_arrays_are_bounded() {
    let c = capture("board");
    c.scope(async {
        let ops: Vec<_> = (0..80)
            .map(|i| json!({"lane":format!("lane-{i}"),"item":format!("item-{i}")}))
            .collect();
        note_board(
            &json!({"ops":ops}),
            &json!({"update":{"results":[{"result":{}},{"refused":{"code":"validation"}}]}}),
        );
        note_error("refused");
    })
    .await;
    let write = c.finish(&HandlerOutcome::Response(vec![])).unwrap();
    assert_eq!(write.body["outcome"], "partial");
    assert_eq!(write.body["opsApplied"], 1);
    assert_eq!(write.body["opsRefused"], 1);
    assert_eq!(write.body["laneIds"].as_array().unwrap().len(), 64);
    assert_eq!(write.body["itemIds"].as_array().unwrap().len(), 64);
    validate_record(&write.body, &record_schema("board").unwrap()).unwrap();
    let c = capture("board");
    c.scope(async {
        note_board(&json!({"verb":"show"}), &json!({}));
    })
    .await;
    let write = c.finish(&HandlerOutcome::Response(vec![])).unwrap();
    assert!(!write.body.contains_key("laneIds"));
    assert!(!write.body.contains_key("itemIds"));
    validate_record(&write.body, &record_schema("board").unwrap()).unwrap();
}

#[test]
fn refused_calls_use_the_bounded_reason_vocabulary() {
    for tool in ["ask", "peer_send", "room", "work", "board"] {
        for (code, reason) in [
            ("invalid_argument", "invalid_arguments"),
            ("not_found", "not_found"),
            ("no_route", "no_route"),
            ("permission_denied", "refused"),
        ] {
            let write = capture(tool)
                .finish(&HandlerOutcome::Error {
                    code: code.into(),
                    message: "private error text".into(),
                })
                .unwrap();
            assert_eq!(write.body["outcome"], "error");
            assert_eq!(write.body["reason"], reason);
            validate_record(&write.body, &record_schema(tool).unwrap()).unwrap();
        }
    }
}

#[test]
fn tool_views_serves_templated_and_record_only_views_for_current_pins() {
    use cortexkit_role_tool_provider::call::{SchemaPin, VersionedSchemaPin};
    let describe = super::super::role_describe();
    assert!(describe["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("tool-views/v1")));
    assert!(describe["majors"][0]["ops"]
        .as_array()
        .unwrap()
        .contains(&json!("tool.views")));
    let tools = crate::runner_head_tools::catalog_tools()
        .into_iter()
        .chain(crate::codemode_head::catalog_tools())
        .chain([super::super::ask_catalog_tool()])
        .filter(|tool| record_schema(&tool.name).is_some())
        .collect::<Vec<_>>();
    let program_ask = crate::codemode_head::catalog_tool("ask").unwrap();
    let program_ask_pin = program_ask.schema_pin().encode().unwrap();
    for name in ["ask", "peer_send", "room", "work", "board"] {
        assert!(tools.iter().any(|tool| tool.name == name), "{name}");
    }
    let mut pins = vec!["never-served".to_owned()];
    for tool in &tools {
        pins.push(tool.schema_pin().encode().unwrap());
        pins.push(
            VersionedSchemaPin::Tp1(SchemaPin::new(
                &tool.name,
                &tool.schema_digest,
                tool.semantics,
            ))
            .encode()
            .unwrap(),
        );
    }
    let answer = answer_views(&json!({"pins":pins})).unwrap();
    assert_eq!(answer["views"]["never-served"], "unknown");
    for (tool, pin) in tools
        .iter()
        .flat_map(|tool| [tool, tool])
        .zip(pins.iter().skip(1))
    {
        let wire = &answer["views"][pin];
        let mut view: ViewManifest = serde_json::from_value(wire.clone()).unwrap();
        // Every view names its tool, so a display server can check the
        // templates even for a pin outside the catalog it reads; the tool's own
        // schema must recompute to the pin it was served under.
        let served = view.tool.take().expect("every view names its tool");
        assert_eq!(served.name, tool.name);
        if pin.starts_with("tp2:") {
            // The direct and program head catalogs share a major/schema pin.
            // A view for that pin describes the latest shipped minor version.
            let expected = if pin == &program_ask_pin {
                program_ask.version
            } else {
                tool.version
            };
            assert_eq!(served.version, expected);
            assert!(wire["tool"].get("semantics").is_none());
        } else {
            assert_eq!(served.semantics, tool.semantics);
            assert!(wire["tool"].get("version").is_none());
        }
        assert_eq!(&served.schema_pin().unwrap(), pin, "{}", tool.name);
        assert_eq!(view.record_schema, record_schema(&tool.name).unwrap());
        view.record_schema.validate().unwrap();
        assert!(view.reads.is_empty());
        if matches!(tool.name.as_str(), "work" | "board") {
            assert_eq!(view.template, json!({}));
        } else {
            assert_eq!(&view, embedded_manifest(&tool.name).unwrap());
            assert_eq!(view.template["row"]["profile"], "tool_row");
            assert_eq!(view.template["page"]["profile"], "tool_page");
        }
    }
    assert!(answer_views(&json!({"pins":["bad pin"]})).is_err());
    assert!(answer_views(&json!({"pins":vec!["pin";65]})).is_err());
}

#[test]
fn tool_views_are_unknown_for_unserved_pins_even_when_admission_accepts_the_major() {
    let tool = crate::runner_head_tools::catalog_tools()
        .into_iter()
        .find(|tool| tool.name == "ask")
        .unwrap();
    let pin = cortexkit_role_tool_provider::call::VersionedSchemaPin::Tp2(
        cortexkit_role_tool_provider::call::ToolMajorPin::new(
            &tool.name,
            "a".repeat(64),
            tool.version.unwrap().major,
        ),
    );
    super::super::check_catalog_pin(&pin, &tool).unwrap();
    let pin = pin.encode().unwrap();
    let views = answer_views(&json!({"pins":[&pin]})).unwrap();
    assert_eq!(views["views"][&pin], "unknown");
    let mut request = call("ask");
    request["schema_pin"] = json!(pin);
    let write = Capture::new(&subc_protocol::Principal::Direct, &request)
        .unwrap()
        .finish(&HandlerOutcome::Response(vec![]))
        .unwrap();
    assert_eq!(write.schema_pin, pin);
}

#[test]
fn tool_display_builds_occipital_check_files_from_the_live_catalog() {
    let tools: Vec<_> = crate::runner_head_tools::catalog_tools()
        .into_iter()
        .chain(crate::codemode_head::catalog_tools())
        .collect();
    let checker = std::env::var_os("OCCIPITAL_CHECK").filter(|binary| !binary.is_empty());
    for (name, samples) in [
        (
            "ask",
            include_str!("../../../../prefrontal-core-module/views/ask.samples.json"),
        ),
        (
            "peer_send",
            include_str!("../../../../prefrontal-core-module/views/peer_send.samples.json"),
        ),
        (
            "room",
            include_str!("../../../../prefrontal-core-module/views/room.samples.json"),
        ),
    ] {
        let tool = tools.iter().find(|tool| tool.name == name).unwrap();
        let view = embedded_manifest(name).unwrap();
        let samples: Vec<Value> = serde_json::from_str(samples).unwrap();
        assert!(!samples.is_empty());
        for sample in &samples {
            for kind in ["record", "completion"] {
                if let Some(body) = sample.get(kind) {
                    validate_record(body.as_object().unwrap(), &view.record_schema).unwrap();
                }
            }
        }
        let check = json!({"input_schema":tool.input_schema,"view":view,"samples":samples});
        assert!(check["input_schema"].is_object());
        let bytes = serde_json::to_vec(&check).unwrap();
        if let Some(binary) = &checker {
            let scratch = prefrontal_test_support::ScratchDir::new("occipital-check");
            let file = scratch.path().join(format!("{name}.json"));
            std::fs::write(&file, bytes).unwrap();
            let output = std::process::Command::new(binary)
                .arg(file)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{name}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}

struct Port {
    modules: Vec<Value>,
    limit: u64,
    requests: Mutex<Vec<Value>>,
}
#[async_trait::async_trait]
impl DisplayPort for Port {
    async fn server(&self) -> Option<DisplayServer> {
        display_server(&self.modules).map(|name| DisplayServer::new(name.to_owned()))
    }
    async fn request(&self, _: &str, request: Value) -> Result<Value, subc_client_rs::CallError> {
        self.requests.lock().unwrap().push(request.clone());
        if request["name"] == "role.describe" {
            Ok(
                json!({"tool_display":{"max_record_bytes":self.limit,"max_detail_bytes":0,"max_completion_bytes":0,"loading_window_ms":1}}),
            )
        } else {
            Ok(json!({"result":"stored"}))
        }
    }
}
fn server(id: &str) -> Value {
    json!({"module_id":id,"ready":false,"capabilities":{"provides":["tool-display/v1"]}})
}

#[tokio::test]
async fn writes_require_exactly_one_live_capability_and_obey_served_limits() {
    for (modules, limit, writes) in [
        (vec![], 16384, 0),
        (vec![server("one"), server("two")], 16384, 0),
        (vec![server("warming")], 0, 0),
        (vec![server("any-name")], 16384, 1),
    ] {
        let port = Port {
            modules,
            limit,
            requests: Mutex::new(vec![]),
        };
        let record = capture("ask")
            .finish(&HandlerOutcome::Response(vec![]))
            .unwrap();
        assert_eq!(write_record(&port, record).await.is_some(), writes == 1);
        let requests = port.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request["name"] == "display.write")
                .count(),
            writes
        );
        for request in requests
            .iter()
            .filter(|request| request["name"] == "display.write")
        {
            let write: DisplayWrite = serde_json::from_value(request["arguments"].clone()).unwrap();
            validate_record(&write.body, &record_schema("ask").unwrap()).unwrap();
        }
    }
}
