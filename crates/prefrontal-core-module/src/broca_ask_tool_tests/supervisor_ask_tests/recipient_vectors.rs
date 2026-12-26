use super::*;
use crate::page_bundle_wire_tests::wire;
use cortexkit_role_tool_display::{DisplayKind, DisplayWrite};
use prefrontal_core_module::forwarding_provider::tool_display::{self, Capture, DisplayPort};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use subc_client_rs::test_support::ModuleHarness;

const ENDED: &str = "ask_ended";
const PERSON: &str = "ask_person";
const ATTACHED: &str = "ask_attached";

#[tokio::test]
async fn ask_recipient_vectors_match_real_handler_and_display_records() {
    let rig = Rig::with_names(true, None, ["Ada", "Birch"]);
    let handler = CoreHandler::new(
        prefrontal_core::MODULE_ID.into(),
        PathBuf::from("subc.json"),
        RequestLedger::new(),
        ProjectsRegistryConfig::default(),
    );
    assert!(handler.inner.state.set(rig.state.clone()).is_ok());
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            72,
            "ck-desktop",
            "ckdesk-install",
        ))
        .await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(73, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("fed-phone:baa6a4f7006ef70e", "ckios-install"),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;

    let mut samples = BTreeMap::new();
    for id in [ASK, ENDED, PERSON] {
        rig.file(id, question()).await;
    }
    let recipient = json!({"kind":"agent","agentId":SUPERVISOR,"name":"Ada"});
    let open = capture_get(&mut module, desktop, ASK, true).await;
    let row = &open["reply"]["result"];
    assert_eq!(row["recipient"], recipient);
    assert!(row.get("answeredAt").is_none());
    assert!(row.get("ownerSeenAtMs").is_none());
    assert_eq!(capture_get(&mut module, phone, ASK, true).await, open);
    let legacy = capture_get(&mut module, desktop, ASK, false).await;
    assert_eq!(legacy["reply"], json!({"result":null}));
    assert_eq!(
        wire(
            &mut module,
            desktop,
            "ask.get",
            &json!({"requestID":ASK,"with_recipient":false})
        )
        .await,
        legacy["reply"]
    );
    samples.insert("get-open.json", open.clone());
    samples.insert("get-without-member.json", legacy);

    refused_writes(&mut module, desktop).await;
    assert_eq!(capture_get(&mut module, desktop, ASK, true).await, open);
    for method in ["ask.get", "ask.attachment_content"] {
        let reply = wire(
            &mut module,
            phone,
            method,
            &json!({"requestID":ASK,"with_recipient":"true"}),
        )
        .await;
        assert_eq!(reply["code"], "invalid_request", "{method}: {reply}");
    }
    assert_attachment_reads(&rig, &mut module, phone).await;

    let store = &rig.state.store;
    store
        .answer_supervisor_ask(ASK, Some(SUPERVISOR), Some("Continue"), None, 2_000)
        .unwrap();
    let answered = capture_get(&mut module, desktop, ASK, true).await;
    assert_eq!(answered["reply"]["result"]["recipient"], recipient);
    assert_eq!(answered["reply"]["result"]["answer"], "Continue");
    assert_eq!(answered["reply"]["result"]["answeredAtMs"], 2_000);
    samples.insert("get-answered.json", answered);

    store
        .mark_pending_canceled_by_request_id(ENDED, 2_000)
        .unwrap()
        .unwrap();
    let ended = capture_get(&mut module, desktop, ENDED, true).await;
    assert_eq!(ended["reply"]["result"]["recipient"], recipient);
    assert_eq!(ended["reply"]["result"]["canceledAt"], 2_000);
    samples.insert("get-ended.json", ended);

    store
        .escalate_supervisor_ask(
            PERSON,
            Some(SUPERVISOR),
            "Please decide whether Birch should continue.",
            2_000,
        )
        .unwrap();
    let person = capture_get(&mut module, desktop, PERSON, true).await;
    assert_eq!(person["reply"]["result"]["recipientKind"], "user");
    assert!(person["reply"]["result"].get("recipient").is_none());
    assert_eq!(
        capture_get(&mut module, desktop, PERSON, false).await["reply"],
        person["reply"]
    );
    samples.insert("get-person.json", person);

    record_samples(&rig, &mut module, desktop, &mut samples).await;
    module.shutdown().await;
    check_vectors(samples);
}

async fn capture_get(
    module: &mut ModuleHarness,
    route: RouteHandle,
    id: &str,
    with_recipient: bool,
) -> Value {
    let mut params = json!({"requestID":id});
    if with_recipient {
        params["with_recipient"] = json!(true);
    }
    let reply = wire(module, route, "ask.get", &params).await;
    assert!(reply.get("result").is_some(), "{reply}");
    json!({"request":{"method":"ask.get","params":params},"reply":reply})
}

async fn refused_writes(module: &mut ModuleHarness, desktop: RouteHandle) {
    for (method, params) in [
        (
            "ask.persist_answer",
            json!({"requestID":ASK,"answer":"Continue"}),
        ),
        (
            "ask.request_clarification",
            json!({"requestID":ASK,"requestText":"Why?"}),
        ),
        (
            "ask.append_context",
            json!({"requestID":ASK,"text":"More context"}),
        ),
        (
            "ask.resolve_user_ask",
            json!({"requestID":ASK,"resolution":"Stop"}),
        ),
        (
            "ask.resolve_user_ask_checked",
            json!({"requestID":ASK,"resolution":"Stop","expectedRevision":1}),
        ),
        (
            "ask.update_user_ask",
            json!({"requestID":ASK,"context":"New context"}),
        ),
        ("ask.keep_for_later", json!({"id":ASK,"note":"Tomorrow"})),
        (
            "ask.supervisor_answer",
            json!({"requestID":ASK,"answer":"Continue"}),
        ),
        (
            "ask.supervisor_escalate",
            json!({"requestID":ASK,"note":"Please decide"}),
        ),
    ] {
        let reply = wire(module, desktop, method, &params).await;
        assert!(
            reply["code"].is_string() || reply["result"]["ok"] == false,
            "{method}: {reply}"
        );
    }
}

async fn assert_attachment_reads(rig: &Rig, module: &mut ModuleHarness, phone: RouteHandle) {
    use prefrontal_core_module::artifacts_v2::{self, ArtifactCaller};

    let store = &rig.state.store;
    let created = artifacts_v2::dispatch(
        artifacts_v2::OP_CREATE,
        json!({"kind":"file","title":"Draft file","mime":"text/plain","size":2,"bytes_b64":"b2s="}),
        store,
        &ArtifactCaller {
            agent_id: HIRE.into(),
            project_id: Some("project_fixture".into()),
        },
    )
    .unwrap();
    let artifact = created["artifact_id"].as_str().unwrap();
    let input = serde_json::from_value(json!({
        "requestID":ATTACHED,"recipientKind":"user","askerSessionID":"ses_parent",
        "question":"Should we use this draft?","askedAt":1_001,
    }))
    .unwrap();
    store
        .record_with_head_routing(
            AskPurpose::General,
            &input,
            &[prefrontal_core_store::AskAttachment {
                title: "Draft".into(),
                mime: "text/plain".into(),
                content_b64: "aGk=".into(),
                byte_count: 2,
            }],
            &[artifact.into()],
            4,
            None,
            Some(HIRE),
            &prefrontal_core_store::FilingHead::Inherited,
        )
        .unwrap();
    let mut params = json!({"requestID":ATTACHED,"index":0});
    let old = wire(module, phone, "ask.attachment_content", &params).await;
    assert_eq!(old["code"], "ask_not_found", "{old}");
    params["with_recipient"] = json!(true);
    let opted_in = wire(module, phone, "ask.attachment_content", &params).await;
    assert_eq!(opted_in["result"]["contentB64"], "aGk=", "{opted_in}");
    let mut params = json!({"requestID":ATTACHED,"artifactID":artifact});
    let old = wire(module, phone, "ask.attachment_content", &params).await;
    assert_eq!(old["code"], "ask_not_found", "{old}");
    params["with_recipient"] = json!(true);
    let file = wire(module, phone, "ask.attachment_content", &params).await;
    assert_eq!(file["result"]["contentB64"], "b2s=", "{file}");
    for named in [
        json!({"requestID":ATTACHED,"index":0}),
        json!({"requestID":ATTACHED,"artifactId":artifact}),
    ] {
        let stat = wire(module, phone, "artifact.stat", &named).await;
        assert_eq!(stat["result"]["size"], 2, "{named}: {stat}");
    }
    params["requestID"] = json!(ASK);
    let foreign = wire(module, phone, "ask.attachment_content", &params).await;
    assert_eq!(foreign["code"], "invalid_request", "{foreign}");
}

async fn record_samples(
    rig: &Rig,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    samples: &mut BTreeMap<&str, Value>,
) {
    let open = file_for_display(rig, "head").await;
    let passed_on = file_for_display(rig, "person").await;
    let open_id = open.body["askId"].as_str().unwrap();
    let person_id = passed_on.body["askId"].as_str().unwrap();
    let store = &rig.state.store;
    store
        .answer_supervisor_ask(
            open_id,
            Some(SUPERVISOR),
            Some("Continue"),
            None,
            now_ms() as i64,
        )
        .unwrap();
    store
        .escalate_supervisor_ask(
            person_id,
            Some(SUPERVISOR),
            "Please decide",
            now_ms() as i64,
        )
        .unwrap();
    let reply = wire(
        module,
        desktop,
        "ask.persist_answer",
        &json!({"requestID":person_id,"answer":"Continue"}),
    )
    .await;
    assert_eq!(reply["result"]["ok"], true, "{reply}");

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    assert_eq!(
        tool_display::drain_ask_completions_to(store, || Arc::new(Display(tx))),
        2
    );
    for _ in 0..2 {
        let completion = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for an ask completion record")
            .expect("display writes ended before both completion records arrived");
        assert_eq!(completion.kind, DisplayKind::Completion);
        assert_eq!(completion.body["state"], "answered");
        assert_eq!(completion.body["option"], 0);
        match completion.call_key.as_str() {
            "head" => {
                assert_eq!(completion.body["answeredByAgent"], SUPERVISOR);
                samples.insert("record-completed.json", json!(completion.body));
            }
            "person" => assert!(!completion.body.contains_key("answeredByAgent")),
            key => panic!("unexpected call key {key}"),
        }
    }
    let mut record = json!(open.body);
    record["askId"] = json!(ASK);
    record["durationMs"] = json!(0);
    samples.insert("record-open.json", record);
}

pub(super) async fn file_for_display(rig: &Rig, call_key: &str) -> DisplayWrite {
    let args = question();
    let pin = prefrontal_core_module::runner_head_tools::catalog_tool("ask")
        .unwrap()
        .schema_pin()
        .encode()
        .unwrap();
    let capture = Capture::for_call(&Principal::Direct, "ask", &args, call_key, &pin).unwrap();
    capture
        .scope(execute(
            &rig.state,
            &rig.route(HIRE),
            "ask",
            &args,
            now_ms() as i64,
        ))
        .await
        .unwrap();
    let write = capture.finish(&HandlerOutcome::Response(vec![])).unwrap();
    assert_eq!(write.body["recipientAgent"], SUPERVISOR);
    write
}

struct Display(tokio::sync::mpsc::UnboundedSender<DisplayWrite>);

#[async_trait::async_trait]
impl DisplayPort for Display {
    async fn server(&self) -> Option<tool_display::DisplayServer> {
        Some(tool_display::DisplayServer::new("display".into()))
    }

    async fn request(&self, _: &str, request: Value) -> Result<Value, subc_client_rs::CallError> {
        if request["name"] == "role.describe" {
            return Ok(
                json!({"tool_display":{"max_record_bytes":16384,"max_detail_bytes":0,"max_completion_bytes":16384,"loading_window_ms":1}}),
            );
        }
        assert_eq!(request["name"], "display.write");
        self.0
            .send(serde_json::from_value(request["arguments"].clone()).unwrap())
            .unwrap();
        Ok(json!({"result":"stored"}))
    }
}

fn check_vectors(samples: BTreeMap<&str, Value>) {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/ask-recipient-v1");
    let update = std::env::var_os("UPDATE_ASK_RECIPIENT_VECTORS").is_some();
    let check = |name, bytes: &str| {
        let path = root.join(name);
        if update {
            std::fs::write(&path, bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            bytes,
            "{}",
            path.display()
        );
    };
    let mut sums = String::new();
    for (name, sample) in samples {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        check(name, &bytes);
    }
    check("SHA256SUMS", &sums);
}
