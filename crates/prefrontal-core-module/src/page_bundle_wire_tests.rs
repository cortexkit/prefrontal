//! `page.bundle` on the management surface: the ask form of the request, and
//! the admission both forms share, through the real serving path (route
//! admission, manager dispatch and the store).

use crate::*;
use base64::Engine;
use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_module::page_bundle::{self, fake::AftFrameProvider};
use prefrontal_core_store::AskAttachment;
use subc_client_rs::test_support::ModuleHarness;

#[path = "page_bundle_ask_vectors_tests.rs"]
mod ask_vectors;

#[path = "ask_photo_vectors_tests.rs"]
mod ask_photos;

#[path = "ask_closed_vectors_tests.rs"]
mod ask_closed;

#[path = "ask_dismiss_checked_vectors_tests.rs"]
mod ask_dismiss_checked;

#[path = "artifacts_list_vectors_tests.rs"]
mod artifacts_list;

#[path = "artifact_module_maker_vectors_tests.rs"]
mod artifact_module_maker;

const REPORT: &[u8] = b"<!doctype html><link rel=stylesheet href=\"style.css\"><p>report</p>";
const STYLE: &[u8] = b"p { color: #222 }\n";

async fn request(module: &mut ModuleHarness, handle: RouteHandle, params: &Value) -> Value {
    wire(module, handle, page_bundle::OP, params).await
}

pub(crate) async fn wire(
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

async fn bind(module: &mut ModuleHarness, serial: u16, harness: &str) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(serial, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "ckios-page-bundle"),
            )
            .with_principal(subc_protocol::Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await
}

fn file_ask(store: &prefrontal_core_store::AlfonsoCoreStore, asker: &str) -> String {
    record_ask(
        store,
        asker,
        &[
            ReportPart {
                title: "report.html",
                mime: "text/html",
                bytes: REPORT,
            },
            ReportPart {
                title: "style.css",
                mime: "text/css",
                bytes: STYLE,
            },
        ],
        &[],
    )
}

fn record_ask(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    asker: &str,
    parts: &[ReportPart<'_>],
    artifacts: &[String],
) -> String {
    let attachments = parts
        .iter()
        .map(|part| AskAttachment {
            title: part.title.to_string(),
            mime: part.mime.to_string(),
            content_b64: base64::engine::general_purpose::STANDARD.encode(part.bytes),
            byte_count: part.bytes.len() as i64,
        })
        .collect::<Vec<_>>();
    store
        .record_with_attachments_and_artifacts(
            &RecordAskInput {
                request_id: None,
                recipient_kind: AskRecipientKind::User,
                asker_session_id: asker.to_string(),
                task_id: None,
                parent_session_id: None,
                owner_instance_id: None,
                question: "Which report?".into(),
                context: None,
                why_it_matters: None,
                reversibility: None,
                scope: None,
                material_damage: None,
                refs: None,
                default_decision: None,
                silence_policy: None,
                options: None,
                answer_kind: None,
                urgency: None,
                blocking: None,
                asked_at: None,
            },
            &attachments,
            artifacts,
            3_000_000,
        )
        .unwrap()
        .request_id
}

struct ReportPart<'a> {
    title: &'a str,
    mime: &'a str,
    bytes: &'a [u8],
}

fn manifest(store: &prefrontal_core_store::AlfonsoCoreStore, reply: &Value) -> Value {
    serde_json::from_slice(
        &prefrontal_core_module::artifacts_v2::read_core_file(
            store,
            reply["result"]["bundle"].as_str().unwrap(),
        )
        .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn a_staged_html_upload_uses_the_artifact_id_ask_get_lists() {
    use sha2::{Digest, Sha256};
    let (handler, head) = crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let author = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1020, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("opencode", &head.session),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_scope(head.scope.clone().unwrap()),
        )
        .await;
    let html = b"<!doctype html><p>Staged ask report</p>";
    let sha = format!("{:x}", Sha256::digest(html));
    let stage = |method, params| {
        crate::management_request::store::call(
            crate::operations::Op::from_name(method).unwrap(),
            params,
            &state.store,
            Default::default(),
        )
        .unwrap()
    };
    let begun = stage(
        "attachment.begin",
        json!({"sha256":sha,"size":html.len(),"mime":"text/html"}),
    );
    let upload = begun["attachment_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{begun}"));
    stage(
        "attachment.append",
        json!({"attachment_id":upload,"offset":0,"bytes_b64":base64::engine::general_purpose::STANDARD.encode(html)}),
    );
    let committed = stage("attachment.commit", json!({"attachment_id":upload}));
    assert_eq!(committed["committed"], true, "{committed}");
    let filed = wire(&mut module, author, "ask.record", &json!({"requestID":"ask-staged-html","recipientKind":"user","askerSessionID":head.session,"question":"Read the report?","askedAt":1000,"attachments":[{"attachment_id":upload,"title":"report.html","mime":"text/html"}]})).await;
    assert!(filed.get("result").is_some(), "{filed}");
    let phone = bind(&mut module, 1021, "fed-phone:pages").await;
    let get = wire(
        &mut module,
        phone,
        "ask.get",
        &json!({"requestID":"ask-staged-html"}),
    )
    .await;
    let artifact = get["result"]["attachments"][0]["artifactId"]
        .as_str()
        .unwrap_or_else(|| panic!("{get}"));
    let reply = request(
        &mut module,
        phone,
        &json!({"ask":"ask-staged-html","artifact":artifact}),
    )
    .await;
    let sealed = manifest(&state.store, &reply);
    let entry = sealed["entry"].as_str().unwrap();
    assert_eq!(sealed["files"][entry]["sha256"], sha);
    let bytes = prefrontal_core_module::artifacts_v2::read_core_file(
        &state.store,
        sealed["files"][entry]["artifact"].as_str().unwrap(),
    )
    .unwrap();
    assert_eq!(bytes, html);
    module.shutdown().await;
}

/// The same admission as the path form: the paired phone's route is served,
/// and unattested or module routes cannot read the ask by bundling it.
#[tokio::test]
async fn the_ask_form_is_admitted_exactly_as_the_path_form_is() {
    let (handler, head_route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    state.manager.set_page_provider_port(aft.clone());
    let ask = file_ask(&state.store, &head_route.session);
    let params = json!({"ask": ask, "artifact": "0"});
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    for (i, harness, principal) in [
        (971, "fed-phone:spoof", subc_protocol::Principal::Direct),
        (972, "opencode", subc_protocol::Principal::Unverified),
        (
            973,
            "fed-phone:other",
            subc_protocol::Principal::Reserved {
                module_id: "plexus".into(),
            },
        ),
    ] {
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(i, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new(harness, "ckios-page-bundle"),
                )
                .with_principal(principal),
            )
            .await;
        let reply = request(&mut module, route, &params).await;
        assert_eq!(
            reply["code"], "operator_carrier_required",
            "{harness}: {reply}"
        );
    }
    assert_eq!(
        state.store.page_bundle_last_returned("nothing").unwrap(),
        None,
        "a refused route seals nothing"
    );
    let phone = bind(&mut module, 974, "fed-phone:pages").await;
    let reply = request(&mut module, phone, &params).await;
    assert_eq!(reply["result"]["reused"], false, "{reply}");
    assert_eq!(reply["result"]["entry"], "report.html", "{reply}");
    assert_eq!(reply["result"]["files"], 2, "{reply}");
    assert!(reply["result"]["omitted"].as_array().unwrap().is_empty());
    module.shutdown().await;
}

#[tokio::test]
async fn the_ask_forms_refusals_reach_the_phone_with_their_own_codes() {
    let (handler, head_route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    state.manager.set_page_provider_port(aft.clone());
    let ask = file_ask(&state.store, &head_route.session);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 980, "fed-phone:pages").await;
    let missing = request(
        &mut module,
        phone,
        &json!({"ask": "ask-never-filed", "artifact": "0"}),
    )
    .await;
    assert_eq!(missing["code"], "ask_not_found", "{missing}");
    assert_eq!(missing["detail"]["ask"], "ask-never-filed", "{missing}");
    let foreign = request(&mut module, phone, &json!({"ask": ask, "artifact": "7"})).await;
    assert_eq!(foreign["code"], "artifact_not_on_ask", "{foreign}");
    assert_eq!(foreign["detail"]["ask"], json!(ask), "{foreign}");
    module.shutdown().await;
}

#[tokio::test]
async fn closed_asks_remain_readable_to_the_phone_and_stamped_desktop() {
    use prefrontal_core::ask::store::AskStore;
    let (handler, head) = crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 1010, "fed-phone:pages").await;
    let desktop = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1011, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-install"),
            )
            .with_principal(subc_protocol::Principal::Direct)
            .with_peer(crate::operator_app_authority::desktop_operator_peer()),
        )
        .await;
    for status in ["answered", "dismissed", "expired"] {
        let ask = file_ask(&state.store, &head.session);
        match status {
            "answered" => {
                state.store.persist_answer(&ask, "yes", 1000).unwrap();
            }
            "dismissed" => {
                state
                    .store
                    .mark_pending_canceled_by_request_id(&ask, 1000)
                    .unwrap();
            }
            _ => {
                assert!(state.store.mark_auto_proceeded(&ask, 1000).unwrap());
            }
        }
        for route in [phone, desktop] {
            let get = wire(&mut module, route, "ask.get", &json!({"requestID":ask})).await;
            assert_eq!(get["result"]["requestID"], ask, "{status}: {get}");
            assert_eq!(get["result"]["attachments"][0]["index"], 0);
            let reply = request(&mut module, route, &json!({"ask":ask,"artifact":"0"})).await;
            assert_eq!(reply["result"]["entry"], "report.html", "{status}: {reply}");
        }
    }
    module.shutdown().await;
}

/// A worker's ask names its own session, and the bundle belongs to the head
/// that owns the worker, as a page in the worker's checkout does.
#[tokio::test]
async fn a_workers_ask_bundles_for_its_head_with_the_workers_session() {
    let (handler, head_route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head = match state
        .store
        .resolve_live_agent_id_by_session_id(&head_route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("fixture head did not resolve: {other:?}"),
    };
    state
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_ask".into(),
                parent_session_id: Some(head_route.session.clone()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let row = state.store.get_task("bg_ask").unwrap().unwrap();
    state
        .store
        .set_task_session("bg_ask", "ses-asker", row.row_version, 1)
        .unwrap();
    let ask = file_ask(&state.store, "ses-asker");
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    state.manager.set_page_provider_port(aft);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 990, "fed-phone:pages").await;
    let reply = request(&mut module, phone, &json!({"ask": ask, "artifact": "0"})).await;
    assert_eq!(reply["result"]["reused"], false, "{reply}");
    let bundle = reply["result"]["bundle"].as_str().unwrap();
    let manifest: Value = serde_json::from_slice(
        &prefrontal_core_module::artifacts_v2::read_core_file(&state.store, bundle).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest["agent"], json!(head));
    assert_eq!(
        manifest["session"],
        json!({"harness": "broca", "session": "ses-asker"})
    );
    for (capabilities, network) in [
        (vec!["code.read/v1", "shell.exec/v1"], "yes"),
        (vec!["code.read/v1"], "no"),
    ] {
        let plan = json!({"composition":{"providers":[{"provider":"aft","tools":capabilities.iter().map(|capability| json!({"name":capability,"capabilities":[capability]})).collect::<Vec<_>>()}]}});
        let run = json!({"last_send":{"send_id":"first","request":{"plan":plan}}});
        state
            .store
            .set_task_substrate_run_json("bg_ask", Some(&run.to_string()), 1)
            .unwrap();
        let ask = file_ask(&state.store, "ses-asker");
        let reply = request(&mut module, phone, &json!({"ask":ask,"artifact":"0"})).await;
        let pinned = self::manifest(&state.store, &reply);
        assert_eq!(pinned["network"], network, "{reply}");
        assert_eq!(pinned["agent"], head);
    }
    for harness in ["opencode", "pi"] {
        let task = format!("bg_ask_{harness}");
        let session = format!("ses-asker-{harness}");
        state
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task.clone(),
                    parent_session_id: Some(head_route.session.clone()),
                    agent: Some("mason".into()),
                    substrate: Some(harness.into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        let row = state.store.get_task(&task).unwrap().unwrap();
        state
            .store
            .set_task_session(&task, &session, row.row_version, 1)
            .unwrap();
        let ask = file_ask(&state.store, &session);
        let reply = request(&mut module, phone, &json!({"ask":ask,"artifact":"0"})).await;
        let published = self::manifest(&state.store, &reply);
        assert_eq!(
            published["session"],
            json!({"harness":harness,"session":session})
        );
        assert_eq!(published["agent"], head);
    }
    module.shutdown().await;
}
