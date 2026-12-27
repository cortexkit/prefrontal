// Recorded `peer_send` display-record samples for the fleet's Chat Views.
//
// The desktop and phone apps render the recipient's face and open the right
// conversation from the `peer_send` display record prefrontal writes for
// every call, including when the replied-to message has left the context
// window and a `reply_to_pmid` reply names no agent in its input. The vectors
// in `test-vectors/tool-views-peer-send-v1` pin those records byte for byte.
// The recording below drives the real dispatch path (`peer.enqueue_message`
// inside a `peer_send` display capture, with the tool layer's refused-error
// mapping) and only redacts the volatile fields: random ids become fixed
// synthetic ids and the measured `durationMs` becomes zero. Everything else
// in the files is handler output, and the test asserts the live values
// before redacting them.

const PEER_SEND_VECTOR_DIRECTORY: &str = "../../test-vectors/tool-views-peer-send-v1";
const PEER_SEND_VECTOR_UPDATE: &str = "UPDATE_TOOL_VIEWS_PEER_SEND_VECTORS";

/// A display capture for the `peer_send` tool, the same capture the serving
/// path opens around the tool call.
fn peer_send_vector_capture() -> prefrontal_core_module::forwarding_provider::tool_display::Capture {
    let call = serde_json::json!({
        "name": "peer_send",
        "call_key": "host-call",
        "schema_pin": "tp1:host-pin",
        "arguments": {},
    });
    prefrontal_core_module::forwarding_provider::tool_display::Capture::new(&subc_protocol::Principal::Direct, &call)
        .expect("peer_send has a display record schema")
}

/// Run `peer.enqueue_message` inside the capture, mirroring the tool layer: a
/// refused outcome notes a refused display error, and every other outcome
/// leaves the success outcome to the finish step.
async fn peer_send_vector_enqueue(
    capture: &prefrontal_core_module::forwarding_provider::tool_display::Capture,
    params: serde_json::Value,
    store: &SharedStore,
) -> serde_json::Value {
    capture
        .scope(async {
            let binding = RouteBindingSnapshot {
                origin_path: "/fixture-peer".into(),
                project_id: "fixture-project".into(),
                provisional: false,
                provisional_since: None,
            };
            let reply = crate::management_request::store::call(
                crate::operations::Op::PeerEnqueueMessage,
                params,
                store,
                StoreContext {
                    route_binding: Some(&binding),
                    ..StoreContext::default()
                },
            ).expect("dispatch answers");
            if reply.get("outcome").and_then(serde_json::Value::as_str) == Some("refused") {
                prefrontal_core_module::forwarding_provider::tool_display::note_error("refused");
            }
            reply
        })
        .await
}

/// Finish a capture the way the tool layer does and check the body against
/// the served `core.peer_send` record schema before anything is redacted.
fn peer_send_vector_finish(
    capture: prefrontal_core_module::forwarding_provider::tool_display::Capture,
) -> serde_json::Map<String, serde_json::Value> {
    let write = capture
        .finish(&subc_client_rs::HandlerOutcome::Response(vec![]))
        .expect("a peer_send display record validates against its schema");
    let schema = prefrontal_core_module::forwarding_provider::tool_display::record_schema("peer_send")
        .expect("peer_send has a display record schema");
    assert_eq!(schema.name, "core.peer_send");
    cortexkit_role_tool_display::schema::validate_record(&write.body, &schema)
        .expect("the recorded peer_send body validates");
    write.body
}

/// The redacted file must stay a valid record, so the fixed synthetic ids
/// keep the schema's id shapes.
fn peer_send_vector_assert_still_valid(record: &serde_json::Map<String, serde_json::Value>) {
    let schema = prefrontal_core_module::forwarding_provider::tool_display::record_schema("peer_send")
        .expect("peer_send has a display record schema");
    cortexkit_role_tool_display::schema::validate_record(record, &schema)
        .expect("the redacted vector stays a valid record");
}

/// Free text never belongs in a display record: the body carries ids and
/// codes only, so message prose cannot leak through the record.
fn peer_send_vector_assert_no_free_text(body: &serde_json::Map<String, serde_json::Value>) {
    for field in [
        "message",
        "body",
        "text",
        "fromName",
        "from_name",
        "agent",
        "title",
    ] {
        assert!(
            !body.contains_key(field),
            "display records carry ids and codes, never prose: unexpected {field}"
        );
    }
}

fn peer_send_vector_keys(body: &serde_json::Map<String, serde_json::Value>) -> Vec<&str> {
    let mut keys: Vec<&str> = body.keys().map(String::as_str).collect();
    keys.sort_unstable();
    keys
}

#[tokio::test]
async fn peer_send_display_vectors_pin_every_sampled_case() {
    use sha2::Digest as _;

    // (file, tool-level input, redacted record).
    let mut served: Vec<(
        String,
        serde_json::Value,
        serde_json::Map<String, serde_json::Value>,
    )> = Vec::new();

    // 1. A direct send to an Alfonso by name.
    {
        let store = fresh_store("peer-send-vector-direct");
        let recipient = register_peer_sender(&store, "SampleRecipient", "ses_sample_recipient");
        let capture = peer_send_vector_capture();
        let reply = peer_send_vector_enqueue(
            &capture,
            json!({
                "agent": "SampleRecipient",
                "fromName": "SampleCaller",
                "fromSessionID": "ses_sample_caller",
                "fromHarness": "opencode",
                "body": "A direct sample send to a registry Alfonso.",
            }),
            &store,
        )
        .await;
        assert_ne!(reply["outcome"], "refused", "{reply}");
        let pmid = reply["pmid"]
            .as_str()
            .expect("a send mints a pmid")
            .to_owned();
        let body = peer_send_vector_finish(capture);
        assert_eq!(body["outcome"], "success");
        assert_eq!(
            body.get("toAgent").and_then(Value::as_str),
            Some(recipient.as_str())
        );
        assert_eq!(
            body.get("messageId").and_then(Value::as_str),
            Some(pmid.as_str())
        );
        assert_eq!(body.get("state").and_then(Value::as_str), Some("sent"));
        assert!(!body.contains_key("reason"));
        peer_send_vector_assert_no_free_text(&body);
        assert_eq!(
            peer_send_vector_keys(&body),
            ["durationMs", "messageId", "outcome", "state", "toAgent"]
        );
        let mut record = body;
        record.insert("toAgent".to_owned(), json!("agent_0000000000000041"));
        record.insert("messageId".to_owned(), json!("pm_0000000000000041"));
        record.insert("durationMs".to_owned(), json!(0));
        peer_send_vector_assert_still_valid(&record);
        served.push((
            "direct-send.json".to_owned(),
            json!({
                "agent": "SampleRecipient",
                "message": "A direct sample send to a registry Alfonso.",
                "urgency": "medium",
            }),
            record,
        ));
    }

    // 2. A `reply_to_pmid` reply to a message from an Alfonso names no agent
    // in its input, yet `toAgent` is that Alfonso's stable id.
    {
        let store = fresh_store("peer-send-vector-reply");
        let sender = register_peer_sender(&store, "SampleSender", "ses_sample_sender");
        register_peer_sender(&store, "SampleCaller", "ses_sample_caller");
        let original = dispatch(
            enqueue_message,
            json!({
                "agent": "SampleCaller",
                "fromName": "SampleSender",
                "fromSessionID": "ses_sample_sender",
                "fromHarness": "opencode",
                "body": "An original message to reply to.",
            }),
            &store,
            None,
        )
        .expect("the original send succeeds");
        let original_pmid = original["pmid"]
            .as_str()
            .expect("a send mints a pmid")
            .to_owned();
        let capture = peer_send_vector_capture();
        let reply = peer_send_vector_enqueue(
            &capture,
            json!({
                "reply_to_pmid": original_pmid,
                "fromName": "SampleCaller",
                "fromSessionID": "ses_sample_caller",
                "fromHarness": "opencode",
                "body": "A reply to the registry sender.",
            }),
            &store,
        )
        .await;
        assert_ne!(reply["outcome"], "refused", "{reply}");
        let pmid = reply["pmid"]
            .as_str()
            .expect("a reply mints a pmid")
            .to_owned();
        assert_ne!(pmid, original_pmid);
        let body = peer_send_vector_finish(capture);
        assert_eq!(body["outcome"], "success");
        assert_eq!(
            body.get("toAgent").and_then(Value::as_str),
            Some(sender.as_str()),
            "a reply to an Alfonso carries that Alfonso's id"
        );
        assert_eq!(
            body.get("messageId").and_then(Value::as_str),
            Some(pmid.as_str())
        );
        assert_eq!(body.get("state").and_then(Value::as_str), Some("sent"));
        assert!(!body.contains_key("reason"));
        peer_send_vector_assert_no_free_text(&body);
        assert_eq!(
            peer_send_vector_keys(&body),
            ["durationMs", "messageId", "outcome", "state", "toAgent"]
        );
        let mut record = body;
        record.insert("toAgent".to_owned(), json!("agent_0000000000000042"));
        record.insert("messageId".to_owned(), json!("pm_0000000000000042"));
        record.insert("durationMs".to_owned(), json!(0));
        peer_send_vector_assert_still_valid(&record);
        served.push((
            "reply-to-registry-sender.json".to_owned(),
            json!({
                "reply_to_pmid": "pm_00000000000000aa",
                "message": "A reply to the registry sender.",
                "urgency": "medium",
            }),
            record,
        ));
    }
    // 3. A send whose recipient is held on another computer stays a
    // success, with `state: "held"` so the app can show it as queued.
    {
        let store = fresh_store("peer-send-vector-held");
        let recipient = register_peer_sender(&store, "SampleHeld", "ses_sample_held");
        assert!(store
            .record_entorhinal_residence(
                &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                    agent_id: recipient.clone(),
                    status: "held_elsewhere".to_owned(),
                    holder: None,
                    holder_box: Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned()),
                    holder_name: Some("Other computer".to_owned()),
                    epoch: 1,
                    observed_at_ms: 1,
                },
            )
            .expect("the held claim records"));
        let capture = peer_send_vector_capture();
        let reply = peer_send_vector_enqueue(
            &capture,
            json!({
                "agent": "SampleHeld",
                "fromName": "SampleCaller",
                "fromSessionID": "ses_sample_caller",
                "fromHarness": "opencode",
                "body": "A sample send to a held recipient.",
            }),
            &store,
        )
        .await;
        assert_ne!(reply["outcome"], "refused", "{reply}");
        assert_eq!(reply["recipient_residence"], "held_elsewhere", "{reply}");
        let pmid = reply["pmid"]
            .as_str()
            .expect("a send mints a pmid")
            .to_owned();
        let body = peer_send_vector_finish(capture);
        assert_eq!(body["outcome"], "success");
        assert_eq!(
            body.get("toAgent").and_then(Value::as_str),
            Some(recipient.as_str())
        );
        assert_eq!(
            body.get("messageId").and_then(Value::as_str),
            Some(pmid.as_str())
        );
        assert_eq!(body.get("state").and_then(Value::as_str), Some("held"));
        assert!(!body.contains_key("reason"));
        peer_send_vector_assert_no_free_text(&body);
        assert_eq!(
            peer_send_vector_keys(&body),
            ["durationMs", "messageId", "outcome", "state", "toAgent"]
        );
        let mut record = body;
        record.insert("toAgent".to_owned(), json!("agent_0000000000000043"));
        record.insert("messageId".to_owned(), json!("pm_0000000000000043"));
        record.insert("durationMs".to_owned(), json!(0));
        peer_send_vector_assert_still_valid(&record);
        served.push((
            "held-elsewhere.json".to_owned(),
            json!({
                "agent": "SampleHeld",
                "message": "A sample send to a held recipient.",
                "urgency": "medium",
            }),
            record,
        ));
    }

    // 4. A `reply_to_pmid` reply to a message from an unregistered outside
    // session reaches its session, but there is no Alfonso to name: no
    // `toAgent`.
    {
        let (store, path) = fresh_store_at("peer-send-vector-outside");
        seed_host_session(&store, "ses_sample_outside", "/retained/ses_sample_outside");
        Connection::open(&path)
            .expect("the vector store opens")
            .execute(
                "INSERT INTO peer_messages(
                    id,from_name,from_session_id,from_harness,to_name,to_session_id,
                    to_harness,to_directory,body,urgency,created_at,attempts,
                    recipient_origin_dir,recipient_project_id,
                    recipient_project_id_provisional,
                    recipient_project_id_provisional_since,
                    sender_agent_id,recipient_agent_id
                 ) VALUES (?1,'SampleOutsider','ses_sample_outside','opencode',
                    'SampleCaller','ses_sample_caller','opencode',
                    '/retained/ses_sample_outside','An outside message to reply to.',
                    'medium',1,0,'/retained/ses_sample_outside','fixture-project',
                    0,NULL,NULL,NULL)",
                params!["pm_0000000000ee0001"],
            )
            .expect("the outside message seeds");
        let capture = peer_send_vector_capture();
        let reply = peer_send_vector_enqueue(
            &capture,
            json!({
                "reply_to_pmid": "pm_0000000000ee0001",
                "fromName": "SampleCaller",
                "fromSessionID": "ses_sample_caller",
                "fromHarness": "opencode",
                "body": "A reply to the outside session.",
            }),
            &store,
        )
        .await;
        assert_ne!(reply["outcome"], "refused", "{reply}");
        let pmid = reply["pmid"]
            .as_str()
            .expect("a reply mints a pmid")
            .to_owned();
        let body = peer_send_vector_finish(capture);
        assert_eq!(body["outcome"], "success");
        assert!(
            !body.contains_key("toAgent"),
            "an outside session is no Alfonso: {body:?}"
        );
        assert_eq!(
            body.get("messageId").and_then(Value::as_str),
            Some(pmid.as_str())
        );
        assert_eq!(body.get("state").and_then(Value::as_str), Some("sent"));
        assert!(!body.contains_key("reason"));
        peer_send_vector_assert_no_free_text(&body);
        assert_eq!(
            peer_send_vector_keys(&body),
            ["durationMs", "messageId", "outcome", "state"]
        );
        let mut record = body;
        record.insert("messageId".to_owned(), json!("pm_0000000000000044"));
        record.insert("durationMs".to_owned(), json!(0));
        peer_send_vector_assert_still_valid(&record);
        served.push((
            "reply-to-outside-session.json".to_owned(),
            json!({
                "reply_to_pmid": "pm_00000000000000ee",
                "message": "A reply to the outside session.",
                "urgency": "medium",
            }),
            record,
        ));
    }

    // 5. A refused send records the refusal outcome and mints nothing: no
    // `toAgent`, no `messageId`, no `state`.
    {
        let store = fresh_store("peer-send-vector-refused");
        store
            .insert_activation_marker_for_test(1)
            .expect("the activation marker records");
        register_peer_sender(&store, "SampleCaller", "ses_sample_caller");
        let capture = peer_send_vector_capture();
        let reply = peer_send_vector_enqueue(
            &capture,
            json!({
                "agent": "SampleMissing",
                "fromName": "SampleCaller",
                "fromSessionID": "ses_sample_caller",
                "fromHarness": "opencode",
                "body": "A sample send to nobody.",
            }),
            &store,
        )
        .await;
        assert_eq!(reply["outcome"], "refused", "{reply}");
        let body = peer_send_vector_finish(capture);
        assert_eq!(body["outcome"], "error");
        assert_eq!(body.get("reason").and_then(Value::as_str), Some("refused"));
        assert!(!body.contains_key("toAgent"));
        assert!(!body.contains_key("messageId"));
        assert!(!body.contains_key("state"));
        peer_send_vector_assert_no_free_text(&body);
        assert_eq!(
            peer_send_vector_keys(&body),
            ["durationMs", "outcome", "reason"]
        );
        let mut record = body;
        record.insert("durationMs".to_owned(), json!(0));
        peer_send_vector_assert_still_valid(&record);
        served.push((
            "refused-unknown-recipient.json".to_owned(),
            json!({
                "agent": "SampleMissing",
                "message": "A sample send to nobody.",
                "urgency": "medium",
            }),
            record,
        ));
    }

    served.sort_by(|left, right| left.0.cmp(&right.0));
    let directory =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(PEER_SEND_VECTOR_DIRECTORY);
    let update = std::env::var_os(PEER_SEND_VECTOR_UPDATE).is_some();
    let mut sums = String::new();
    for (file, input, record) in &served {
        // Canonical bytes: pretty JSON with sorted keys and a trailing
        // newline, the same form `shasum -a 256 -c SHA256SUMS` checks.
        let bytes = format!(
            "{}\n",
            serde_json::to_string_pretty(&json!({"input": input, "record": record}))
                .expect("vectors serialize")
        )
        .into_bytes();
        if update {
            std::fs::create_dir_all(&directory).expect("the vector directory creates");
            std::fs::write(directory.join(file), &bytes).expect("the vector writes");
        }
        assert_eq!(
            std::fs::read(directory.join(file)).expect("the vector exists"),
            bytes,
            "the recorded peer_send display record for {file} differs; only vectors may be regenerated with {PEER_SEND_VECTOR_UPDATE}=1"
        );
        sums.push_str(&format!("{:x}  {file}\n", sha2::Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(directory.join("SHA256SUMS"), &sums).expect("the sums write");
    }
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).expect("the sums exist"),
        sums,
        "SHA256SUMS must pin every peer_send display vector"
    );
    let mut extra: Vec<String> = std::fs::read_dir(&directory)
        .expect("the vector directory reads")
        .map(|entry| {
            entry
                .expect("the vector entry reads")
                .file_name()
                .into_string()
                .expect("vector names are UTF-8")
        })
        .filter(|name| name.ends_with(".json"))
        .collect();
    extra.sort();
    let files: Vec<String> = served.iter().map(|(file, _, _)| file.clone()).collect();
    assert_eq!(
        extra, files,
        "the vector directory must hold exactly the sampled cases"
    );
}

// Workspace and project replica used by the peer tests above and in the enclosing module.
fn workspace_projects() -> ProjectsEnumerateResult {
    ProjectsEnumerateResult {
        workspaces: vec![EnumeratedWorkspace {
            workspace_id: "workspace-1".to_string(),
            name: "Workspace One".to_string(),
            root: None,
        }],
        projects: vec![
            EnumeratedProject {
                rootless: false,
                project_id: "project-caller".to_string(),
                name: "Caller".to_string(),
                workspace_id: Some("workspace-1".to_string()),
                roots: vec!["/projects/caller".to_string()],
                root_records: None,
                implicit: false,
                ref_kind: "registered".to_string(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            },
            EnumeratedProject {
                rootless: false,
                project_id: "project-peer".to_string(),
                name: "Peer".to_string(),
                workspace_id: Some("workspace-1".to_string()),
                roots: vec!["/projects/peer".to_string()],
                root_records: None,
                implicit: false,
                ref_kind: "registered".to_string(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            },
        ],
        generation: 1,
    }
}
