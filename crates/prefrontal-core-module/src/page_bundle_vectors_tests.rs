//! Samples in `test-vectors/page-bundle-v1/`, captured through the real
//! serving path: route admission on core's management surface, the manager
//! dispatch and the store. The provider's replies are AFT's captured reply
//! frames (`test-vectors/aft-page-collect-v1/frames`), replayed byte for byte;
//! `page.read` serves the captured page files in AFT's binary frame shape.
//!
//! Regenerate with `UPDATE_PAGE_BUNDLE_VECTORS=1` locally, or print the files
//! from a remote run with `PRINT_PAGE_BUNDLE_VECTORS=1` (see the README).

use super::*;
use base64::Engine;
use prefrontal_core_module::page_bundle::{
    self,
    fake::{aft_frame, aft_frames_named, AftFrameProvider},
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use subc_client_rs::test_support::ModuleHarness;

async fn request(module: &mut ModuleHarness, handle: RouteHandle, params: &Value) -> Value {
    let corr = module
        .send_request(
            handle,
            serde_json::to_vec(&json!({"method": page_bundle::OP, "params": params})).unwrap(),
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

async fn bind(
    module: &mut ModuleHarness,
    serial: u16,
    harness: &str,
    principal: subc_protocol::Principal,
) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(serial, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "ckios-page-bundle"),
            )
            .with_principal(principal),
        )
        .await
}

fn callosum() -> subc_protocol::Principal {
    subc_protocol::Principal::Reserved {
        module_id: "callosum".into(),
    }
}

/// Server time in `[from, to]` becomes a marker.
fn mark_times(value: &mut Value, from: i64, to: i64) {
    if value
        .as_i64()
        .is_some_and(|time| (from..=to).contains(&time))
    {
        *value = json!("<served-at>");
        return;
    }
    match value {
        Value::Array(items) => items.iter_mut().for_each(|item| mark_times(item, from, to)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| mark_times(field, from, to)),
        _ => {}
    }
}

/// AFT's page with `remote` omissions, as captured.
fn remote_page() -> std::sync::Arc<AftFrameProvider> {
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    assert!(
        aft.collected()["omitted"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["reason"] == "remote"),
        "the captured page omits a remote reference"
    );
    aft
}

/// A worker of the fixture head whose session was admitted with a plan that
/// composes AFT tools carrying these capabilities, recorded as the worker's
/// first send so core reads the plan as it does for a real worker.
fn seed_planned_worker(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    head_session: &str,
    session: &str,
    capabilities: &[&str],
) {
    let task = format!("bg_{session}");
    store
        .record_task(
            &prefrontal_core::manager::RecordTaskInput {
                background_task_id: task.clone(),
                parent_session_id: Some(head_session.to_string()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    let row = store.get_task(&task).unwrap().unwrap();
    store
        .set_task_session(&task, session, row.row_version, 1)
        .unwrap();
    let plan = json!({
        "tool_items": [{"provider": "aft", "preset": "worker"}],
        "composition": {"providers": [{"provider": "aft", "tools": capabilities.iter()
            .map(|capability| json!({"name": capability, "capabilities": [capability]}))
            .collect::<Vec<_>>()}]},
    });
    let state = json!({"last_send": {"send_id": "first", "request": {"plan": plan}}});
    store
        .set_task_substrate_run_json(&task, Some(&state.to_string()), 1)
        .unwrap();
}

fn page_params(session: &str, entry: &str) -> Value {
    json!({"harness": "opencode", "session": session, "path": entry})
}

/// The paired phone's route is the only one served; an agent or a spoofed
/// phone is refused before core reads anything or calls a provider.
#[tokio::test]
async fn page_bundle_is_registered_and_refuses_every_non_operator_route() {
    let (handler, head_route) =
        super::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    state.manager.set_page_provider_port(aft.clone());
    assert!(ManagerRuntime::handles(page_bundle::OP));
    let advertised: Vec<_> = manager_manifest_operations()
        .into_iter()
        .filter(|op| op.name == page_bundle::OP)
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(
        advertised[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Mutate
    );
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let params = page_params(&head_route.session, &aft.entry());
    for (i, harness, principal) in [
        (951, "fed-phone:spoof", subc_protocol::Principal::Direct),
        (952, "fed-sim:sim", callosum()),
        (953, "fed-phone:", callosum()),
        (954, "opencode", subc_protocol::Principal::Unverified),
        (
            955,
            "fed-phone:other",
            subc_protocol::Principal::Reserved {
                module_id: "plexus".into(),
            },
        ),
    ] {
        let route = bind(&mut module, i, harness, principal).await;
        let reply = request(&mut module, route, &params).await;
        assert_eq!(
            reply["code"], "operator_carrier_required",
            "{harness}: {reply}"
        );
    }
    assert!(aft.calls.lock().unwrap().is_empty());
    let phone = bind(&mut module, 956, "fed-phone:pages", callosum()).await;
    let reply = request(&mut module, phone, &params).await;
    assert_eq!(reply["result"]["reused"], false, "{reply}");
    module.shutdown().await;
}

#[tokio::test]
async fn page_bundle_vectors_match_real_serving_handler() {
    let (handler, head_route) =
        super::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head = match state
        .store
        .resolve_live_agent_id_by_session_id(&head_route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("fixture head did not resolve: {other:?}"),
    };
    let from = now_ms() as i64;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let phone = bind(&mut module, 960, "fed-phone:pages", callosum()).await;
    // A claimed phone harness does not attest that the route came from Callosum.
    let agent_route = bind(
        &mut module,
        961,
        "fed-phone:spoof",
        subc_protocol::Principal::Direct,
    )
    .await;
    let phone_route = json!({"principal": "reserved:callosum", "harness": "fed-phone:pages"});
    let mut replacements: Vec<(String, String)> = vec![
        (head.clone(), "<head-agent-id>".into()),
        (head_route.session.clone(), "<head-session>".into()),
    ];
    let mut vectors: BTreeMap<String, Value> = BTreeMap::new();
    let sample = |route: &Value, params: &Value, reply: &Value, aft: &AftFrameProvider| {
        json!({"request": {"method": page_bundle::OP, "params": params}, "route": route,
               "reply": reply, "provider_frames": aft.frames.lock().unwrap().clone()})
    };

    // Sealed fresh: AFT's page with omitted references, then its over-limit
    // page. Each manifest is kept as a sample too.
    for (name, collect, marker) in [
        (
            "bundle-with-omitted",
            "collect-bundle-with-omitted",
            "<bundle>",
        ),
        (
            "bundle-over-limits",
            "collect-over-limits-omitted",
            "<bundle:over-limits>",
        ),
    ] {
        let aft = AftFrameProvider::new(collect);
        state.manager.set_page_provider_port(aft.clone());
        let params = page_params(&head_route.session, &aft.entry());
        let sealed = request(&mut module, phone, &params).await;
        assert_eq!(sealed["result"]["reused"], false, "{sealed}");
        let bundle = sealed["result"]["bundle"].as_str().unwrap().to_string();
        replacements.push((bundle.clone(), marker.into()));
        let manifest_bytes =
            prefrontal_core_module::artifacts_v2::read_core_file(&state.store, &bundle).unwrap();
        let manifest: Value = serde_json::from_slice(&manifest_bytes).unwrap();
        assert_eq!(manifest["omitted"], aft.collected()["omitted"]);
        for (path, file) in manifest["files"].as_object().unwrap() {
            replacements.push((
                file["artifact"].as_str().unwrap().to_string(),
                format!("<artifact:{}:{path}>", aft.entry()),
            ));
        }
        vectors.insert(
            format!("{name}.json"),
            sample(&phone_route, &params, &sealed, &aft),
        );
        vectors.insert(
            format!("{}.json", name.replace("bundle", "manifest")),
            json!({"artifact": bundle, "mime": page_bundle::MANIFEST_MIME,
                   "size": manifest_bytes.len(), "manifest": manifest}),
        );
        if name == "bundle-with-omitted" {
            // The same page again: the bundle is reused and nothing is read.
            aft.frames.lock().unwrap().clear();
            let reused = request(&mut module, phone, &params).await;
            assert_eq!(reused["result"]["reused"], true, "{reused}");
            assert_eq!(reused["result"]["bundle"], json!(bundle));
            vectors.insert(
                "bundle-reused.json".into(),
                sample(&phone_route, &params, &reused, &aft),
            );
        }
    }

    // Every captured collect refusal passes through unchanged.
    // Sample names follow the frame names: collect-refused-X becomes refused-X.
    for frame in aft_frames_named("collect-refused-") {
        let file = frame.replacen("collect-", "", 1);
        let frame = frame.as_str();
        let aft = AftFrameProvider::new("collect-bundle-with-omitted");
        aft.set_collect(frame);
        state.manager.set_page_provider_port(aft.clone());
        let params = page_params(&head_route.session, &aft.entry());
        let reply = request(&mut module, phone, &params).await;
        assert_eq!(
            reply["code"],
            aft_frame(frame).json()["data"]["code"],
            "{reply}"
        );
        vectors.insert(
            format!("{file}.json"),
            sample(&phone_route, &params, &reply, &aft),
        );
    }

    // Reads AFT refuses part way, on a page not sealed yet (so it is not simply
    // reused): each refuses the bundle and the snapshot is still released.
    // read-refused-X becomes refused-read-X.
    for frame in aft_frames_named("read-refused-") {
        let file = frame.replacen("read-refused-", "refused-read-", 1);
        let aft = AftFrameProvider::new("collect-small-page-one-denied");
        let last = aft.collected()["files"].as_array().unwrap().last().unwrap()["path"]
            .as_str()
            .unwrap()
            .to_string();
        *aft.read_refusal.lock().unwrap() = Some((last, aft_frame(&frame)));
        state.manager.set_page_provider_port(aft.clone());
        let params = page_params(&head_route.session, &aft.entry());
        let reply = request(&mut module, phone, &params).await;
        assert_eq!(reply["code"], "collect_mismatch", "{reply}");
        vectors.insert(
            format!("{file}.json"),
            sample(&phone_route, &params, &reply, &aft),
        );
    }

    // Bytes that do not match the sha256 AFT's collect reported.
    let aft = AftFrameProvider::new("collect-small-page-one-denied");
    let first = aft.collected()["files"][0]["path"]
        .as_str()
        .unwrap()
        .to_string();
    *aft.corrupt.lock().unwrap() = Some(first);
    state.manager.set_page_provider_port(aft.clone());
    let params = page_params(&head_route.session, &aft.entry());
    let reply = request(&mut module, phone, &params).await;
    assert_eq!(reply["code"], "collect_mismatch", "{reply}");
    vectors.insert(
        "refused-collect-mismatch.json".into(),
        sample(&phone_route, &params, &reply, &aft),
    );

    // `remote` omissions (references to http, https or //host) on bundles
    // whose manifest says network yes and network no. The phone loads a remote
    // reference from the web only when the session can reach the network.
    for (name, session, capabilities) in [
        (
            "bundle-remote-network-yes",
            "ses-worker-network-yes",
            vec!["code.read/v1", "shell.exec/v1"],
        ),
        (
            "bundle-remote-network-no",
            "ses-worker-network-no",
            vec!["code.read/v1"],
        ),
    ] {
        seed_planned_worker(&state.store, &head_route.session, session, &capabilities);
        let aft = remote_page();
        state.manager.set_page_provider_port(aft.clone());
        let params = json!({"harness": "broca", "session": session, "path": aft.entry()});
        let sealed = request(&mut module, phone, &params).await;
        assert_eq!(sealed["result"]["reused"], false, "{sealed}");
        let bundle = sealed["result"]["bundle"].as_str().unwrap().to_string();
        replacements.push((bundle.clone(), format!("<bundle:{name}>")));
        let manifest: Value = serde_json::from_slice(
            &prefrontal_core_module::artifacts_v2::read_core_file(&state.store, &bundle).unwrap(),
        )
        .unwrap();
        assert_eq!(manifest["omitted"], aft.collected()["omitted"]);
        assert_eq!(
            manifest["agent"],
            json!(head),
            "a worker's page belongs to its head"
        );
        assert!(manifest["omitted"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["reason"] == "remote"));
        for (path, file) in manifest["files"].as_object().unwrap() {
            replacements.push((
                file["artifact"].as_str().unwrap().to_string(),
                format!("<artifact:{name}:{path}>"),
            ));
        }
        let mut value = sample(&phone_route, &params, &sealed, &aft);
        value["manifest"] = manifest;
        vectors.insert(format!("{name}.json"), value);
    }

    // A session core does not know.
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    state.manager.set_page_provider_port(aft.clone());
    let unknown = page_params("ses-never-seen", "site/index.html");
    let reply = request(&mut module, phone, &unknown).await;
    assert_eq!(reply["code"], "session_unknown", "{reply}");
    vectors.insert(
        "refused-session-unknown.json".into(),
        sample(&phone_route, &unknown, &reply, &aft),
    );

    // Two collectors and nothing tying one to the session.
    let params = page_params(&head_route.session, "site/index.html");
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    *aft.modules.lock().unwrap() = vec![
        page_bundle::fake::module("aft"),
        page_bundle::fake::module("second-reader"),
    ];
    state.manager.set_page_provider_port(aft.clone());
    let reply = request(&mut module, phone, &params).await;
    assert_eq!(reply["code"], "no_page_provider", "{reply}");
    vectors.insert(
        "refused-no-page-provider.json".into(),
        sample(&phone_route, &params, &reply, &aft),
    );

    // A route that is not the paired phone.
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    state.manager.set_page_provider_port(aft.clone());
    let reply = request(&mut module, agent_route, &params).await;
    assert_eq!(reply["code"], "operator_carrier_required", "{reply}");
    vectors.insert(
        "refused-non-operator.json".into(),
        sample(
            &json!({"principal": "direct", "harness": "fed-phone:spoof"}),
            &params,
            &reply,
            &aft,
        ),
    );
    module.shutdown().await;

    let to = now_ms() as i64;
    replacements.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
    let files: BTreeMap<String, Vec<u8>> = vectors
        .into_iter()
        .map(|(name, mut value)| {
            mark_times(&mut value, from, to);
            let mut text = serde_json::to_string_pretty(&value).unwrap();
            for (value, marker) in &replacements {
                text = text.replace(value.as_str(), marker);
            }
            (name, format!("{text}\n").into_bytes())
        })
        .collect();
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/page-bundle-v1");
    if std::env::var_os("PRINT_PAGE_BUNDLE_VECTORS").is_some() {
        println!(
            "PAGE_BUNDLE_VECTORS={}",
            base64::engine::general_purpose::STANDARD.encode(
                serde_json::to_vec(
                    &files
                        .iter()
                        .map(|(name, bytes)| (name, String::from_utf8_lossy(bytes)))
                        .collect::<BTreeMap<_, _>>()
                )
                .unwrap()
            )
        );
        return;
    }
    let update = std::env::var_os("UPDATE_PAGE_BUNDLE_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, bytes) in &files {
        if update {
            std::fs::write(root.join(name), bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(name)).unwrap_or_default(),
            *bytes,
            "served sample drifted: {name}"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes)));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
}
