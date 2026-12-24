//! Pinned real-handler samples of one `ask` append for the desktop app.
//!
//! The desktop draws an agent's append as a card that opens the ask at that
//! entry, so these vectors pin exactly what the runner-head tool path serves:
//! the tool input as the model sends it, the tool reply as prefrontal returns
//! it to the runner, and the `ask.get` reply the apps read afterwards.

use super::*;
use prefrontal_core::ask::store::AskStore;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::PathBuf;

const ASK_ID: &str = "ask_append_desktop_sample";
const QUESTION: &str = "Should the desktop card open at the new entry?";
const SEED_TEXT: &str = "Seed context: the restart finished cleanly.";
const APPEND_TEXT: &str = "New context: the restart log shows a clean shutdown.";

fn vector_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/ask-append-v1")
}

/// Pretty-printed JSON with a final newline: the byte form every file in
/// `test-vectors/ask-append-v1/` is stored in.
fn vector_bytes(value: &Value) -> String {
    format!("{}\n", serde_json::to_string_pretty(value).unwrap())
}

fn record_fixture_ask(f: &Fixture) {
    f.state
        .store
        .record(&prefrontal_core::ask::types::RecordAskInput {
            request_id: Some(ASK_ID.to_string()),
            recipient_kind: prefrontal_core::ask::types::AskRecipientKind::User,
            asker_session_id: f.head.session.clone(),
            task_id: None,
            parent_session_id: None,
            owner_instance_id: None,
            question: QUESTION.to_string(),
            context: None,
            why_it_matters: None,
            reversibility: None,
            scope: None,
            material_damage: None,
            refs: None,
            default_decision: None,
            silence_policy: Some(prefrontal_core::ask::types::AskSilencePolicy {
                mode: prefrontal_core::ask::types::SilencePolicyMode::Block,
                wait_until: None,
                effective_autonomy: 0.0,
            }),
            options: None,
            answer_kind: None,
            urgency: None,
            blocking: None,
            asked_at: Some(1000),
        })
        .unwrap();
}

async fn management_wire(
    module: &mut ModuleHarness,
    handle: RouteHandle,
    method: &str,
    params: &Value,
) -> Value {
    let corr = module
        .send_request(
            handle,
            serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
        )
        .await;
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        module.read_reply(handle, corr),
    )
    .await
    .unwrap();
    serde_json::from_slice(&reply.body).unwrap()
}

fn normalize_get(value: &mut Value) {
    let result = &mut value["reply"]["result"];
    result["askerSessionID"] = json!("<asking-session>");
    if result.get("askerAgentID").is_some() {
        result["askerAgentID"] = json!("<asking-agent>");
    }
    // The store stamps each entry with the wall clock. The samples pin the
    // order and content, not the capture time.
    let thread = result["thread"]
        .as_array_mut()
        .expect("ask.get shows the thread");
    for (index, entry) in thread.iter_mut().enumerate() {
        entry["atMs"] = json!(2000 + index as i64 * 1000);
    }
}

fn check_vectors(files: BTreeMap<&str, Value>) {
    let dir = vector_directory();
    let print = std::env::var_os("PRINT_ASK_APPEND_VECTORS").is_some();
    let update = std::env::var_os("UPDATE_ASK_APPEND_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, mut value) in files {
        if name == "ask-get.json" {
            normalize_get(&mut value);
        }
        let bytes = vector_bytes(&value);
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        if print {
            println!(
                "ASK_APPEND_VECTOR {name} {}",
                serde_json::to_string(&value).unwrap()
            );
        } else {
            if update {
                std::fs::write(dir.join(name), &bytes).unwrap();
            }
            assert_eq!(
                std::fs::read_to_string(dir.join(name)).unwrap_or_default(),
                bytes,
                "sample drifted: {name}"
            );
        }
    }
    if !print {
        if update {
            std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap_or_default(),
            sums
        );
    }
}

async fn append_with_two_copies(
    f: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
) -> PathBuf {
    let path = f.head.route_origin_path.join("draft.md");
    let evidence = f.head.route_origin_path.join("evidence.md");
    std::fs::write(&path, b"draft one").unwrap();
    std::fs::write(&evidence, b"supporting evidence").unwrap();
    let (_, first) = call(
        module,
        route,
        "ask",
        json!({"action": "append", "id": ASK_ID, "text": SEED_TEXT,
            "attachments": [path, evidence]}),
    )
    .await;
    assert_eq!(first["isError"], false, "{first}");

    std::fs::write(&path, b"second draft").unwrap();
    let (_, second) = call(
        module,
        route,
        "ask",
        json!({"action": "append", "id": ASK_ID, "text": APPEND_TEXT, "attachments": [path]}),
    )
    .await;
    assert_eq!(second["isError"], false, "{second}");
    path
}

#[tokio::test]
async fn ask_append_refreshes_only_the_newest_pointer_for_a_shared_path() {
    let f = Fixture::new(&["ask"]).await;
    record_fixture_ask(&f);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 992).await;
    let path = append_with_two_copies(&f, &mut module, route).await;
    let canonical = path.canonicalize().unwrap();
    let before = f.state.store.ask_artifact_pointers(ASK_ID).unwrap();
    assert_eq!(before.len(), 3);
    assert_eq!(before[0].source_path.as_deref(), canonical.to_str());
    assert_eq!(before[2].source_path.as_deref(), canonical.to_str());
    assert_eq!(before[0].byte_count, Some(9));
    assert_eq!(before[2].byte_count, Some(12));

    let revised = b"third and final draft";
    std::fs::write(&path, revised).unwrap();
    let (_, reply) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "append", "id": ASK_ID, "text": "The file is ready."}),
    )
    .await;
    assert_eq!(reply["isError"], false, "{reply}");
    let text = reply_text(&reply);
    assert!(!text.contains("wasn't refreshed"), "{text}");
    assert_eq!(
        text.matches("changed since you attached it").count(),
        1,
        "{text}"
    );
    assert!(text.contains("(12 → 21 bytes)"), "{text}");

    let after = f.state.store.ask_artifact_pointers(ASK_ID).unwrap();
    assert_eq!(after.len(), 3);
    assert_eq!(after[..2], before[..2]);
    assert_ne!(after[2].artifact_id, before[2].artifact_id);
    assert_eq!(
        prefrontal_core_module::artifacts_v2::read_core_file(&f.state.store, &after[2].artifact_id)
            .unwrap(),
        revised
    );
    module.shutdown().await;
}

#[tokio::test]
async fn ask_append_skips_older_copies_when_the_newest_pointer_is_current() {
    let f = Fixture::new(&["ask"]).await;
    record_fixture_ask(&f);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 992).await;
    append_with_two_copies(&f, &mut module, route).await;
    let before = f.state.store.ask_artifact_pointers(ASK_ID).unwrap();

    let (_, reply) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "append", "id": ASK_ID, "text": "No further edits."}),
    )
    .await;
    assert_eq!(reply["isError"], false, "{reply}");
    let text = reply_text(&reply);
    assert!(!text.contains("changed since you attached it"), "{text}");
    assert!(!text.contains("wasn't refreshed"), "{text}");
    assert_eq!(f.state.store.ask_artifact_pointers(ASK_ID).unwrap(), before);
    module.shutdown().await;
}

#[tokio::test]
async fn ask_append_uses_the_new_copy_after_update_keeps_old_thread_evidence() {
    let f = Fixture::new(&["ask"]).await;
    record_fixture_ask(&f);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 992).await;
    let path = f.head.route_origin_path.join("draft.md");
    std::fs::write(&path, b"draft one").unwrap();
    let (_, first) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "append", "id": ASK_ID, "text": SEED_TEXT,
            "attachments": [{"path": path}]}),
    )
    .await;
    assert_eq!(first["isError"], false, "{first}");

    std::fs::write(&path, b"second draft").unwrap();
    let (_, update) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "update", "id": ASK_ID, "attachments": [{"path": path}]}),
    )
    .await;
    assert_eq!(update["isError"], false, "{update}");
    let canonical = path.canonicalize().unwrap();
    let before = f.state.store.ask_artifact_pointers(ASK_ID).unwrap();
    assert_eq!(before.len(), 2);
    assert!(before
        .iter()
        .all(|copy| copy.source_path.as_deref() == canonical.to_str()));
    assert_eq!(before[0].byte_count, Some(12));
    assert_eq!(before[1].byte_count, Some(9));

    let (_, unchanged) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "append", "id": ASK_ID, "text": "No further edits."}),
    )
    .await;
    assert_eq!(unchanged["isError"], false, "{unchanged}");
    let text = reply_text(&unchanged);
    assert!(!text.contains("changed since you attached it"), "{text}");
    assert!(!text.contains("wasn't refreshed"), "{text}");
    assert_eq!(f.state.store.ask_artifact_pointers(ASK_ID).unwrap(), before);

    std::fs::write(&path, b"third and final draft").unwrap();
    let (_, revised) = call(
        &mut module,
        route,
        "ask",
        json!({"action": "append", "id": ASK_ID, "text": "This is the final draft."}),
    )
    .await;
    assert_eq!(revised["isError"], false, "{revised}");
    let text = reply_text(&revised);
    assert!(text.contains("(12 → 21 bytes)"), "{text}");
    let after = f.state.store.ask_artifact_pointers(ASK_ID).unwrap();
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].byte_count, Some(21));
    assert_eq!(after[1], before[1]);

    let get = crate::dispatch::dispatch(
        "ask.get",
        json!({"requestID": ASK_ID}),
        &f.state.store,
        None,
    )
    .unwrap();
    assert_eq!(get["attachments"].as_array().unwrap().len(), 1, "{get}");
    assert_eq!(get["attachments"][0]["artifactId"], after[0].artifact_id);
    assert_eq!(
        get["thread"][0]["attachments"][0]["artifactId"],
        before[1].artifact_id
    );
    let list = crate::dispatch::dispatch(
        "ask.list_pending_for_user",
        json!({"askerSessionID": f.head.session}),
        &f.state.store,
        None,
    )
    .unwrap();
    let listed = list
        .as_array()
        .unwrap()
        .iter()
        .find(|ask| ask["requestID"] == ASK_ID)
        .unwrap();
    assert_eq!(listed["attachments"], get["attachments"]);
    module.shutdown().await;
}

#[tokio::test]
async fn ask_append_vectors_match_real_runner_head_handler() {
    let f = Fixture::new(&["ask"]).await;
    record_fixture_ask(&f);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let tool_route = f.bind(&mut module, RUNNER, 992).await;

    // The fixture ask carries one earlier thread entry, filed through the same
    // tool path as the sampled append.
    let (_, seed) = call(
        &mut module,
        tool_route,
        "ask",
        json!({"action": "append", "id": ASK_ID, "text": SEED_TEXT}),
    )
    .await;
    assert_eq!(seed["isError"], false, "{seed}");
    assert!(
        seed.get("structuredContent").is_none(),
        "the append path returns prose only: {seed}"
    );
    assert_eq!(
        reply_text(&seed),
        format!(
            "{ASK_ID} · clarification appended (1 thread entries). The user reads it in the ask's thread, in the chat and on the phone, so don't repeat it in your reply."
        )
    );

    // The handler takes the ask under `id` only: the management `requestID`
    // and `request_id` spellings are not aliases on this tool.
    for alias in ["request_id", "requestID"] {
        let mut aliased = serde_json::Map::new();
        aliased.insert("action".to_string(), json!("append"));
        aliased.insert(alias.to_string(), json!(ASK_ID));
        aliased.insert("text".to_string(), json!("forged alias"));
        let (_, refused) = call(&mut module, tool_route, "ask", Value::Object(aliased)).await;
        assert_eq!(refused["isError"], true, "{alias}: {refused}");
    }
    let (_, missing) = call(
        &mut module,
        tool_route,
        "ask",
        json!({"action": "append", "text": "no id"}),
    )
    .await;
    assert_eq!(missing["isError"], true, "{missing}");
    assert_eq!(missing["errorCode"], "invalid_argument", "{missing}");

    // The sampled append: the tool input exactly as the model sends it, and
    // the tool reply exactly as prefrontal returns it to the runner.
    let input = json!({"action": "append", "id": ASK_ID, "text": APPEND_TEXT});
    let (frame, reply) = call_keyed(
        &mut module,
        tool_route,
        "ask",
        input.clone(),
        "append-sample",
    )
    .await;
    assert_eq!(frame, FrameType::Response, "{reply}");
    let result: cortexkit_role_tool_provider::result::ToolResult =
        serde_json::from_value(reply.clone()).unwrap();
    cortexkit_role_tool_provider::result::validate(&result)
        .unwrap_or_else(|error| panic!("{error}: {reply}"));
    assert_eq!(reply["isError"], false, "{reply}");
    assert!(
        reply.get("structuredContent").is_none(),
        "the append path returns prose only: {reply}"
    );
    assert_eq!(
        reply_text(&reply),
        format!(
            "{ASK_ID} · clarification appended (2 thread entries). The user reads it in the ask's thread, in the chat and on the phone, so don't repeat it in your reply."
        )
    );

    // The `ask.get` reply the apps read afterwards, showing the new entry.
    // The push task `ask_op` spawns records each entry's push-routing
    // decision asynchronously; without presence data the route is phone (see
    // `disconnected_or_expired_presence_is_unknown` in
    // `crates/prefrontal-ground/src/presence/tests.rs`). Wait for both
    // decisions so the capture is not a scheduling race, then read the reply
    // over the wire exactly as the desktop app does.
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let get = crate::dispatch::dispatch(
                "ask.get",
                json!({"requestID": ASK_ID}),
                &f.state.store,
                None,
            )
            .unwrap();
            if get["thread"].as_array().is_some_and(|thread| {
                thread.len() == 2 && thread.iter().all(|entry| entry.get("deliver").is_some())
            }) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the push task records both entry decisions");
    let desktop = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1013, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-install"),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_peer(crate::operator_app_authority::desktop_operator_peer()),
        )
        .await;
    let params = json!({"requestID": ASK_ID});
    let get = management_wire(&mut module, desktop, "ask.get", &params).await;
    assert_eq!(get["result"]["requestID"], ASK_ID, "{get}");
    assert_eq!(get["result"]["deliver"], "phone", "{get}");
    let thread = get["result"]["thread"].as_array().expect("thread");
    assert_eq!(thread.len(), 2, "{get}");
    // The reply count is the new entry's 1-based position: the store computes
    // the length from the same write that appended the entry.
    assert_eq!(thread[0]["text"], SEED_TEXT);
    assert_eq!(thread[0]["deliver"], "phone");
    assert_eq!(thread[1]["text"], APPEND_TEXT);
    assert_eq!(thread[1]["who"], "agent");
    assert_eq!(thread[1]["deliver"], "phone");
    for entry in thread {
        let mut keys = entry
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["atMs", "deliver", "text", "who"],
            "a context entry without attachments carries who, text, atMs and its push decision: {entry}"
        );
    }

    let mut files = BTreeMap::new();
    files.insert("input.json", input);
    files.insert("reply.json", reply);
    files.insert(
        "ask-get.json",
        json!({"request": {"method": "ask.get", "params": params}, "reply": get}),
    );
    module.shutdown().await;
    check_vectors(files);
}

#[tokio::test(start_paused = true)]
async fn ask_create_and_update_abandon_a_write_while_waiting_for_tool_order() {
    use std::time::Duration;

    let f = Fixture::new(&["ask"]).await;
    record_fixture_ask(&f);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(992, 1),
                RouteTarget::ToolProvider {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("runner", "runner-transport-session"),
            )
            .with_principal(Principal::Reserved {
                module_id: RUNNER.into(),
            })
            .with_scope(f.head.scope.clone().unwrap()),
        )
        .await;
    for (action, args) in [
        ("create", json!({"question": "Do not file this late"})),
        (
            "update",
            json!({"action": "update", "id": ASK_ID, "question": "Do not edit this late"}),
        ),
    ] {
        let held = module
            .send_request(
                route,
                serde_json::to_vec(&json!({
                    "name": "ask",
                    "call_key": format!("{action}-second"),
                    "arguments": args,
                    "step": {"message_id": action, "index": 1, "earlier": [0], "done": []},
                }))
                .unwrap(),
            )
            .await;
        let refused = tokio::time::timeout(Duration::from_secs(6), module.read_reply(route, held))
            .await
            .expect("the prepare limit must end before the ordering hold ends");
        let body: Value = serde_json::from_slice(&refused.body).unwrap();
        assert_eq!(refused.header.ty, FrameType::Response);
        assert_eq!(body["errorCode"], "ask_attachment_timeout", "{body}");

        let earlier = module
            .send_request(
                route,
                serde_json::to_vec(&json!({
                    "name": "ask",
                    "call_key": format!("{action}-first"),
                    "arguments": {"action": "list"},
                    "step": {"message_id": action, "index": 0, "earlier": [], "done": []},
                }))
                .unwrap(),
            )
            .await;
        let listed = module.read_reply(route, earlier).await;
        let body: Value = serde_json::from_slice(&listed.body).unwrap();
        assert_eq!(body["isError"], false, "{body}");
        let scope = prefrontal_core_store::AskListScope::User {
            session: &f.head.session,
        };
        assert_eq!(f.state.store.count_ask_list(scope, "all").unwrap(), 1);
        assert_eq!(
            f.state.store.get(ASK_ID).unwrap().unwrap().question,
            QUESTION
        );
    }
    module.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn tool_call_order_keeps_an_early_dismiss_behind_its_append() {
    use std::time::Duration;

    let f = Fixture::new(&["ask"]).await;
    record_fixture_ask(&f);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 992).await;
    let dismiss = module
        .send_request(
            route,
            serde_json::to_vec(&json!({
                "name": "ask",
                "call_key": "dismiss-second",
                "arguments": {"action": "dismiss", "id": ASK_ID, "resolution": "No longer needed"},
                "step": {"message_id": "ask-message", "index": 1, "earlier": [0], "done": []}
            }))
            .unwrap(),
        )
        .await;
    assert!(
        tokio::time::timeout(Duration::from_secs(2), module.read_reply(route, dismiss))
            .await
            .is_err(),
        "dismiss ran despite its missing earlier sibling"
    );

    // A legacy call on the same route can still run while the model call waits.
    let (frame, read) = tokio::time::timeout(
        Duration::from_secs(1),
        call(
            &mut module,
            route,
            "ask",
            json!({"action": "read", "id": ASK_ID}),
        ),
    )
    .await
    .expect("a call without step must not wait");
    assert_eq!(frame, FrameType::Response);
    assert_eq!(read["isError"], false, "{read}");
    assert!(f
        .state
        .store
        .get(ASK_ID)
        .unwrap()
        .unwrap()
        .canceled_at
        .is_none());

    let append = module
        .send_request(
            route,
            serde_json::to_vec(&json!({
                "name": "ask",
                "call_key": "append-first",
                "arguments": {"action": "append", "id": ASK_ID, "text": APPEND_TEXT},
                "step": {"message_id": "ask-message", "index": 0, "earlier": [], "done": []}
            }))
            .unwrap(),
        )
        .await;
    for (corr, description) in [(append, "append"), (dismiss, "dismiss")] {
        let reply = tokio::time::timeout(Duration::from_secs(1), module.read_reply(route, corr))
            .await
            .expect("the sibling must release the hold before the arrival limit");
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{description}: {body}"
        );
        assert_eq!(body["isError"], false, "{description}: {body}");
    }
    let resolved = f.state.store.get(ASK_ID).unwrap().unwrap();
    assert!(resolved.canceled_at.is_some());
    assert_eq!(resolved.answer.as_deref(), Some("No longer needed"));
    module.shutdown().await;
}
