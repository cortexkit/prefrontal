//! `page.bundle` against a fake provider answering the contract's shapes.

use super::fake::{module, FakePageProvider};
use super::*;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use std::sync::Arc;

const NOW: i64 = 1_700_000_000_000;
const HTML: &[u8] = b"<!doctype html><link rel=stylesheet href=style.css><img src=img/logo.png>";
const CSS: &[u8] = b"body { color: #222 }\n";

pub(super) struct Rig {
    // Close SQLite before removing the scratch directory; Windows locks its files while open.
    pub(super) store: AlfonsoCoreStore,
    _dir: ScratchDir,
}

impl Rig {
    pub(super) fn new(label: &str) -> Self {
        let dir = ScratchDir::new(label);
        let store = open_migrated_for_tests(&dev_descriptor(
            label,
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("head-a", "opencode", "ses-head")
            .unwrap();
        Self { store, _dir: dir }
    }

    pub(super) async fn bundle(
        &self,
        fake: &dyn PageProviderPort,
        params: Value,
        now: i64,
    ) -> Result<Value, ErrorBody> {
        build(&self.store, fake, params, now).await
    }

    /// A live head session of its own, for an ask filed outside the fixture's
    /// `ses-head`.
    pub(super) fn head(&self, agent_id: &str, harness: &str, session: &str) {
        self.store
            .register_inbox_test_head(agent_id, harness, session)
            .unwrap();
    }

    /// Store `bytes` as a sealed artifact the ask can carry, named `title`.
    pub(super) fn attachment(
        &self,
        agent_id: &str,
        title: &str,
        mime: &str,
        bytes: &[u8],
    ) -> String {
        crate::artifacts_v2::store_core_file(&self.store, agent_id, title, mime, bytes).unwrap()
    }

    /// File an ask from `asker` carrying `inline` parts (`title`, `mime`,
    /// bytes) and the artifacts named by `artifacts`.
    pub(super) fn ask(
        &self,
        asker: &str,
        inline: &[(&str, &str, &[u8])],
        artifacts: &[&str],
    ) -> String {
        use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
        use prefrontal_core_store::AskAttachment;
        let attachments: Vec<AskAttachment> = inline
            .iter()
            .map(|(title, mime, bytes)| AskAttachment {
                title: (*title).to_string(),
                mime: (*mime).to_string(),
                content_b64: base64::engine::general_purpose::STANDARD.encode(bytes),
                byte_count: bytes.len() as i64,
            })
            .collect();
        let ids = artifacts
            .iter()
            .map(|id| (*id).to_string())
            .collect::<Vec<_>>();
        self.store
            .record_with_attachments_and_artifacts(
                &RecordAskInput {
                    request_id: None,
                    recipient_kind: AskRecipientKind::User,
                    asker_session_id: asker.to_string(),
                    task_id: None,
                    parent_session_id: None,
                    owner_instance_id: None,
                    question: "Which page?".into(),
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
                &ids,
                262_144,
            )
            .unwrap()
            .request_id
    }

    /// The manifest a reply sealed.
    pub(super) fn manifest(&self, bundle: &str) -> Value {
        serde_json::from_slice(&crate::artifacts_v2::read_core_file(&self.store, bundle).unwrap())
            .unwrap()
    }

    pub(super) fn artifacts(&self) -> usize {
        self.store
            .list_artifacts_for_agent("head-a", None)
            .unwrap()
            .len()
    }

    /// A worker of `head-a` whose session `ses-worker` was admitted with a plan
    /// composing these `(provider, capability)` tools.
    fn worker(&self, tools: &[(&str, &str)]) {
        use crate::fetch_plan::admission::PlanRecord;
        use crate::llm_runner_consumer::{LlmRunnerRunState, RecordedSend};
        self.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_page".into(),
                    parent_session_id: Some("ses-head".into()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                NOW,
            )
            .unwrap();
        let task = self.store.get_task("bg_page").unwrap().unwrap();
        self.store
            .set_task_session("bg_page", "ses-worker", task.row_version, NOW)
            .unwrap();
        let providers: BTreeSet<&str> = tools.iter().map(|(provider, _)| *provider).collect();
        let plan = json!({
            "tool_items": providers.iter().map(|p| json!({"provider": p, "preset": "worker"})).collect::<Vec<_>>(),
            "composition": {"providers": providers.iter().map(|p| json!({"provider": p,
                "tools": tools.iter().filter(|(q, _)| q == p)
                    .map(|(_, cap)| json!({"name": cap, "capabilities": [cap]})).collect::<Vec<_>>()}))
                .collect::<Vec<_>>()},
        });
        let mut state = LlmRunnerRunState {
            plan: Some(PlanRecord {
                identity: "plan".into(),
                composition_digest: "composition".into(),
                send_id: "first".into(),
                baseline: None,
                granted_capabilities: Vec::new(),
            }),
            ..Default::default()
        };
        state.send_requests.insert(
            "first".into(),
            RecordedSend {
                send_id: "first".into(),
                request: json!({"plan": plan}).into(),
                project_root: None,
                scope: None,
            },
        );
        self.store
            .set_task_substrate_run_json(
                "bg_page",
                Some(&serde_json::to_string(&state).unwrap()),
                NOW,
            )
            .unwrap();
    }
}

fn head_request() -> Value {
    json!({"harness": "opencode", "session": "ses-head", "path": "index.html"})
}

fn page() -> Arc<FakePageProvider> {
    // Larger than one read range, so the bundle reads it in two.
    let logo: Vec<u8> = (0..(READ_RANGE_BYTES as usize + 4096))
        .map(|i| (i % 251) as u8)
        .collect();
    let fake = FakePageProvider::new(&[
        ("index.html", HTML),
        ("style.css", CSS),
        ("img/logo.png", &logo),
    ]);
    fake.mimes.lock().unwrap().extend([
        ("style.css".to_string(), "text/css".to_string()),
        ("img/logo.png".to_string(), "image/png".to_string()),
    ]);
    *fake.omitted.lock().unwrap() = vec![
        ("../secret.txt".into(), "denied".into()),
        ("private/keys.json".into(), "denied".into()),
        ("later.js".into(), "some_future_reason".into()),
    ];
    fake
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[tokio::test]
async fn bundle_seals_every_file_and_a_manifest_naming_them_with_omissions() {
    let rig = Rig::new("page-bundle-seal");
    let fake = page();
    let reply = rig.bundle(&fake, head_request(), NOW).await.unwrap();
    let logo = fake.files.lock().unwrap()["img/logo.png"].clone();
    assert_eq!(reply["reused"], false);
    assert_eq!(reply["entry"], "index.html");
    assert_eq!(reply["files"], 3);
    assert_eq!(reply["bytes"], HTML.len() + CSS.len() + logo.len());
    // Omissions come back in the provider's order with its reason strings.
    let omitted: Vec<Value> = fake
        .omitted
        .lock()
        .unwrap()
        .iter()
        .map(|(path, reason)| json!({"path": path, "reason": reason}))
        .collect();
    assert_eq!(reply["omitted"], json!(omitted));
    let bundle = reply["bundle"].as_str().unwrap();
    let record = rig.store.artifact(bundle).unwrap().unwrap();
    assert!(record.sealed);
    assert_eq!(record.mime, MANIFEST_MIME);
    assert_eq!(record.title, "index.html");
    assert_eq!(record.owner_agent_id, "head-a");
    let manifest: Value =
        serde_json::from_slice(&crate::artifacts_v2::read_core_file(&rig.store, bundle).unwrap())
            .unwrap();
    assert_eq!(manifest["version"], 1);
    assert_eq!(manifest["entry"], "index.html");
    assert_eq!(
        manifest["network"], "unknown",
        "a head has no recorded plan"
    );
    assert_eq!(manifest["agent"], "head-a");
    assert_eq!(
        manifest["session"],
        json!({"harness": "opencode", "session": "ses-head"})
    );
    assert_eq!(manifest["created_at_ms"], NOW);
    assert_eq!(manifest["omitted"], reply["omitted"]);
    for (path, bytes, mime) in [
        ("index.html", HTML.to_vec(), "text/html"),
        ("style.css", CSS.to_vec(), "text/css"),
        ("img/logo.png", logo.clone(), "image/png"),
    ] {
        let entry = &manifest["files"][path];
        assert_eq!(entry["sha256"], sha(&bytes), "{path}");
        assert_eq!(entry["size"], bytes.len(), "{path}");
        assert_eq!(entry["mime"], mime, "{path}");
        let id = entry["artifact"].as_str().unwrap();
        assert_eq!(
            crate::artifacts_v2::read_core_file(&rig.store, id).unwrap(),
            bytes
        );
        let file = rig.store.artifact(id).unwrap().unwrap();
        assert!(file.sealed);
        assert_eq!(file.owner_agent_id, "head-a");
        assert_eq!(file.mime, mime);
    }
    assert_eq!(rig.artifacts(), 4);
    let calls = fake.calls.lock().unwrap().clone();
    assert!(calls.iter().all(|(provider, _)| provider == "aft"));
    assert_eq!(calls[0].1["params"]["limits"], limits());
    assert_eq!(calls[0].1["params"]["entry"], "index.html");
    let reads: Vec<_> = calls
        .iter()
        .filter(|(_, call)| call["op"] == OP_READ)
        .map(|(_, call)| &call["params"])
        .collect();
    assert_eq!(reads.len(), 4, "the large file takes two ranges");
    assert!(reads
        .iter()
        .all(|read| read["length"].as_u64().unwrap() <= READ_RANGE_BYTES));
    assert!(reads.iter().all(|read| read["snapshot"] == "snap-1"));
    assert_eq!(
        calls.last().unwrap().1,
        json!({"op": OP_RELEASE, "params": {"harness": "opencode", "session": "ses-head", "snapshot": "snap-1"}})
    );
}

#[tokio::test]
async fn identical_page_reuses_its_bundle_without_reading_and_a_change_makes_a_new_one() {
    let rig = Rig::new("page-bundle-reuse");
    let fake = page();
    let first = rig.bundle(&fake, head_request(), NOW).await.unwrap();
    let bundle = first["bundle"].clone();
    let calls_before = fake.calls.lock().unwrap().len();
    let again = rig
        .bundle(&fake, head_request(), NOW + 5_000)
        .await
        .unwrap();
    assert_eq!(again["bundle"], bundle);
    assert_eq!(again["reused"], true);
    assert_eq!(again["files"], first["files"]);
    assert_eq!(again["bytes"], first["bytes"]);
    assert_eq!(again["omitted"], first["omitted"]);
    assert_eq!(
        fake.ops()[calls_before..],
        [OP_COLLECT.to_string(), OP_RELEASE.to_string()],
        "a reused bundle releases its snapshot and reads nothing"
    );
    assert_eq!(
        rig.store
            .page_bundle_last_returned(bundle.as_str().unwrap())
            .unwrap(),
        Some(NOW + 5_000)
    );
    assert_eq!(rig.artifacts(), 4);
    // A different omitted set is a different bundle.
    fake.omitted.lock().unwrap().pop();
    let fewer = rig
        .bundle(&fake, head_request(), NOW + 6_000)
        .await
        .unwrap();
    assert_eq!(fewer["reused"], false);
    assert_ne!(fewer["bundle"], bundle);
    // So is a changed file; its unchanged neighbours share blob bytes.
    fake.files
        .lock()
        .unwrap()
        .insert("style.css".into(), b"body { color: red }\n".to_vec());
    let changed = rig
        .bundle(&fake, head_request(), NOW + 7_000)
        .await
        .unwrap();
    assert_eq!(changed["reused"], false);
    assert_ne!(changed["bundle"], fewer["bundle"]);
}

#[tokio::test]
async fn sha256_mismatch_refuses_the_bundle_stores_nothing_and_releases() {
    let rig = Rig::new("page-bundle-sha");
    let fake = page();
    fake.claimed
        .lock()
        .unwrap()
        .insert("style.css".into(), (CSS.len() as u64, "0".repeat(64)));
    let error = rig.bundle(&fake, head_request(), NOW).await.unwrap_err();
    assert_eq!(error.code, "collect_mismatch");
    assert_eq!(error.detail.as_ref().unwrap()["path"], "style.css");
    assert_eq!(error.detail.as_ref().unwrap()["reason"], "sha256_mismatch");
    assert_eq!(rig.artifacts(), 0, "a refused bundle stores nothing");
    assert_eq!(fake.ops().last().unwrap(), OP_RELEASE);
}

#[tokio::test]
async fn size_mismatch_refuses_the_bundle_stores_nothing_and_releases() {
    let rig = Rig::new("page-bundle-size");
    let fake = page();
    // Collect claims more bytes than the snapshot serves: a short read.
    fake.claimed
        .lock()
        .unwrap()
        .insert("style.css".into(), (CSS.len() as u64 + 10, sha(CSS)));
    let error = rig.bundle(&fake, head_request(), NOW).await.unwrap_err();
    assert_eq!(error.code, "collect_mismatch");
    assert_eq!(error.detail.as_ref().unwrap()["path"], "style.css");
    assert_eq!(error.detail.as_ref().unwrap()["reason"], "short_read");
    assert_eq!(rig.artifacts(), 0);
    assert_eq!(fake.ops().last().unwrap(), OP_RELEASE);
}

#[tokio::test]
async fn failed_read_refuses_with_collect_mismatch_and_still_releases_the_snapshot() {
    let rig = Rig::new("page-bundle-read-fail");
    let fake = page();
    *fake.read_refusal.lock().unwrap() = Some((
        "img/logo.png".into(),
        ErrorBody::new("snapshot_expired", "the snapshot expired"),
    ));
    let error = rig.bundle(&fake, head_request(), NOW).await.unwrap_err();
    assert_eq!(error.code, "collect_mismatch");
    let detail = error.detail.unwrap();
    assert_eq!(detail["path"], "img/logo.png");
    assert_eq!(detail["provider_code"], "snapshot_expired");
    assert_eq!(rig.artifacts(), 0);
    let calls = fake.calls.lock().unwrap().clone();
    let (_, last) = calls.last().unwrap();
    assert_eq!(last["op"], OP_RELEASE);
    assert_eq!(last["params"]["snapshot"], "snap-1");
}

#[tokio::test]
async fn every_collect_refusal_passes_through_with_its_code_and_detail() {
    let rig = Rig::new("page-bundle-refusals");
    for (code, detail) in [
        ("session_not_bound", None),
        ("session_route_ambiguous", None),
        ("entry_unreadable", None),
        (
            "entry_too_large",
            Some(json!({"size": 3_000_000, "limit": 2_097_152})),
        ),
        ("entry_not_html", None),
        ("busy", Some(json!({"retry_after_ms": 250}))),
        ("a_code_core_has_never_seen", Some(json!({"why": "opaque"}))),
    ] {
        let fake = page();
        *fake.collect_refusal.lock().unwrap() = Some(ErrorBody {
            code: code.into(),
            message: format!("{code} message"),
            detail: detail.clone(),
        });
        let error = rig.bundle(&fake, head_request(), NOW).await.unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.message, format!("{code} message"));
        // The provider's envelope always carries a detail, `{}` when empty.
        assert_eq!(
            error.detail,
            Some(detail.clone().unwrap_or_else(|| json!({}))),
            "{code}"
        );
        assert_eq!(fake.ops(), [OP_COLLECT], "{code}: no snapshot to release");
    }
    assert_eq!(rig.artifacts(), 0);
}

#[test]
fn enveloped_refusals_and_results_are_read_like_error_frames() {
    let envelope = |value: Value| {
        Ok(ProviderReply {
            body: serde_json::to_vec(&value).unwrap(),
            binary: false,
        })
    };
    let refused = json_reply(
        OP_COLLECT,
        envelope(json!({"op": OP_COLLECT, "status": "error",
            "data": {"code": "busy", "message": "collecting", "retry_after_ms": 100}})),
    )
    .unwrap_err();
    assert_eq!(refused.code, "busy");
    assert_eq!(refused.detail, Some(json!({"retry_after_ms": 100})));
    let ok = json_reply(
        OP_COLLECT,
        envelope(json!({"op": OP_COLLECT, "status": "ok", "data": {"snapshot": "s"}})),
    )
    .unwrap();
    assert_eq!(ok, json!({"snapshot": "s"}));
    assert_eq!(
        json_reply(OP_COLLECT, envelope(json!({"snapshot": "bare"}))).unwrap(),
        json!({"snapshot": "bare"})
    );
}

#[tokio::test]
async fn unknown_sessions_are_refused_before_any_provider_call() {
    let rig = Rig::new("page-bundle-unknown");
    let fake = page();
    for request in [
        json!({"harness": "opencode", "session": "ses-nobody", "path": "index.html"}),
        json!({"harness": "pi", "session": "ses-head", "path": "index.html"}),
        json!({"harness": "emacs", "session": "ses-head", "path": "index.html"}),
    ] {
        let error = rig.bundle(&fake, request.clone(), NOW).await.unwrap_err();
        assert_eq!(error.code, "session_unknown", "{request}");
    }
    assert!(fake.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn provider_must_be_unique_or_tied_to_the_plans_file_reader() {
    let rig = Rig::new("page-bundle-provider");
    let fake = page();
    fake.modules.lock().unwrap().clear();
    let error = rig.bundle(&fake, head_request(), NOW).await.unwrap_err();
    assert_eq!(error.code, "no_page_provider");
    // Two collectors and no plan to choose between them.
    *fake.modules.lock().unwrap() = vec![module("aft"), module("other-reader")];
    let error = rig.bundle(&fake, head_request(), NOW).await.unwrap_err();
    assert_eq!(error.code, "no_page_provider");
    assert_eq!(
        error.detail.unwrap()["candidates"],
        json!(["aft", "other-reader"])
    );
    assert!(fake.calls.lock().unwrap().is_empty());

    // A worker's plan reads files through aft, so aft collects its page.
    rig.worker(&[("aft", "code.read/v1"), ("aft", "shell.exec/v1")]);
    let worker = json!({"harness": "broca", "session": "ses-worker", "path": "index.html"});
    let reply = rig.bundle(&fake, worker.clone(), NOW).await.unwrap();
    let calls = fake.calls.lock().unwrap().clone();
    assert!(calls.iter().all(|(provider, _)| provider == "aft"));
    let manifest: Value = serde_json::from_slice(
        &crate::artifacts_v2::read_core_file(&rig.store, reply["bundle"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(manifest["network"], "yes", "the plan composes a shell");
    assert_eq!(
        manifest["agent"], "head-a",
        "a worker's page belongs to its head"
    );
    assert_eq!(
        manifest["session"],
        json!({"harness": "broca", "session": "ses-worker"})
    );

    // The plan's reader does not collect pages, and another module does.
    *fake.modules.lock().unwrap() = vec![module("other-reader")];
    let error = rig.bundle(&fake, worker, NOW).await.unwrap_err();
    assert_eq!(error.code, "no_page_provider");
    assert_eq!(error.detail.unwrap()["file_readers"], json!(["aft"]));
}

#[tokio::test]
async fn a_plan_without_network_tools_records_network_no() {
    let rig = Rig::new("page-bundle-network-no");
    rig.worker(&[("aft", "code.read/v1")]);
    let fake = page();
    let reply = rig
        .bundle(
            &fake,
            json!({"harness": "broca", "session": "ses-worker", "path": "index.html"}),
            NOW,
        )
        .await
        .unwrap();
    let manifest: Value = serde_json::from_slice(
        &crate::artifacts_v2::read_core_file(&rig.store, reply["bundle"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(manifest["network"], "no");
}

#[tokio::test]
async fn retention_deletes_an_unreturned_bundle_and_keeps_blob_bytes_another_artifact_shares() {
    let rig = Rig::new("page-bundle-retention");
    let fake = page();
    // Bytes no other test stores, so freeing them cannot race another test.
    fake.files.lock().unwrap().insert(
        "index.html".into(),
        b"<!doctype html><p>retention only</p>".to_vec(),
    );
    let reply = rig.bundle(&fake, head_request(), NOW).await.unwrap();
    let bundle = reply["bundle"].as_str().unwrap().to_string();
    let files = rig.store.page_bundle_files(&bundle).unwrap();
    assert_eq!(files.len(), 3);
    let blob = |id: &str| {
        let digest = rig.store.artifact(id).unwrap().unwrap().digest.unwrap();
        crate::artifacts_v2::cas_path(&crate::artifacts_v2::artifact_store_location(), &digest)
    };
    let css = files
        .iter()
        .find(|(path, _)| path == "style.css")
        .unwrap()
        .1
        .clone();
    let css_blob = blob(&css);
    let manifest_blob = blob(&bundle);
    // Someone else keeps a copy of the stylesheet's bytes.
    let other =
        crate::artifacts_v2::store_core_file(&rig.store, "head-a", "copy.css", "text/css", CSS)
            .unwrap();
    // Returned 29 days ago: kept.
    assert_eq!(expire(&rig.store, NOW + RETENTION_MS - 1, 100).unwrap(), 0);
    assert!(rig.store.artifact(&bundle).unwrap().is_some());
    // Past 30 days: the bundle and its artifacts go, shared bytes stay.
    assert_eq!(expire(&rig.store, NOW + RETENTION_MS + 1, 100).unwrap(), 1);
    assert!(rig.store.artifact(&bundle).unwrap().is_none());
    for (path, id) in &files {
        assert!(rig.store.artifact(id).unwrap().is_none(), "{path}");
    }
    assert!(rig
        .store
        .page_bundle_last_returned(&bundle)
        .unwrap()
        .is_none());
    assert!(
        !manifest_blob.exists(),
        "the manifest's own bytes are freed"
    );
    assert!(
        css_blob.exists(),
        "bytes another artifact references survive"
    );
    assert_eq!(
        crate::artifacts_v2::read_core_file(&rig.store, &other).unwrap(),
        CSS
    );
    // The page is collected again into a new bundle.
    let again = rig
        .bundle(&fake, head_request(), NOW + RETENTION_MS + 2)
        .await
        .unwrap();
    assert_eq!(again["reused"], false);
    assert_ne!(again["bundle"], json!(bundle));
}

#[test]
fn manager_errors_keep_known_codes_and_name_unknown_ones() {
    let known = op_error(ErrorBody::new("busy", "later"));
    assert_eq!(known.code, "busy");
    let unknown = op_error(ErrorBody::new("brand_new", "why"));
    assert_eq!(unknown.code, "provider_refused");
    assert_eq!(unknown.message, "brand_new: why");
}

// ---- The ask form: `page.bundle {ask, artifact}` ----

const REPORT: &[u8] = br#"<!doctype html><html><head><base href="/wrong/root/"><link rel="stylesheet" href="style.css"></head><body>
<img src="logo%20mark.png">
<a href="https://example.com/ref">ref</a>
<a href="notes.html">notes</a>
<script src="missing.js"></script>
</body></html>"#;
const STYLE: &[u8] = b"body { color: #222 }\n";
const NOTES: &[u8] = b"<!doctype html><p>notes</p>";
const LOGO: &[u8] = b"\x89PNG logo";

fn ask_request(ask: &str, artifact: &str) -> Value {
    json!({"ask": ask, "artifact": artifact})
}

/// A head that moves from OpenCode 1 to the OpenCode 2 runner keeps its session id. The HTML
/// attachment of its open ask must still bundle, so the asking session is looked up under
/// the new harness too, not refused `session_unknown`.
#[tokio::test]
async fn an_ask_from_a_head_on_the_opencode2_runner_bundles() {
    let rig = Rig::new("page-bundle-ask-opencode2");
    rig.head("head-moved", "opencode2", "ses_moved");
    let ask = rig.ask("ses_moved", &[("styles.html", "text/html", REPORT)], &[]);
    let reply = rig
        .bundle(&page(), ask_request(&ask, "0"), NOW)
        .await
        .unwrap();
    let manifest = rig.manifest(reply["bundle"].as_str().unwrap());
    assert_eq!(manifest["agent"], "head-moved");
    assert_eq!(
        manifest["session"],
        json!({"harness": "opencode2", "session": "ses_moved"})
    );
}

/// Moving a head's chat to another harness gives it a new session, and the session that filed
/// its open ask then has no agent. The page is found through the agent the ask was filed for.
#[tokio::test]
async fn an_ask_bundles_after_its_head_moved_to_another_harness_and_session() {
    let rig = Rig::new("page-bundle-ask-switched");
    let report = rig.attachment("head-a", "report.html", "text/html", REPORT);
    let logo = rig.attachment("head-a", "logo mark.png", "image/png", LOGO);
    let ask = rig.ask("ses-head", &[], &[report.as_str(), logo.as_str()]);
    rig.worker(&[]);
    let worker_ask = rig.ask("ses-worker", &[("report.html", "text/html", REPORT)], &[]);
    let fake = page();
    for (harness, session) in [("claude-code", "chat-new"), ("opencode2", "ses_back")] {
        rig.head("head-a", harness, session);
        let reply = rig
            .bundle(&fake, ask_request(&ask, &report), NOW)
            .await
            .unwrap();
        assert_eq!(reply["files"], 2, "{reply}");
        let manifest = rig.manifest(reply["bundle"].as_str().unwrap());
        assert_eq!(manifest["files"]["logo mark.png"]["sha256"], sha(LOGO));
        assert_eq!(manifest["agent"], "head-a");
        assert_eq!(
            manifest["session"],
            json!({"harness": harness, "session": session})
        );
    }
    // A worker follows its head, and its page keeps the worker's own session.
    let worker = rig
        .bundle(&fake, ask_request(&worker_ask, "0"), NOW)
        .await
        .unwrap();
    let manifest = rig.manifest(worker["bundle"].as_str().unwrap());
    assert_eq!(manifest["agent"], "head-a");
    assert_eq!(
        manifest["session"],
        json!({"harness": "broca", "session": "ses-worker"})
    );
    // Without a stored agent, and with no record that ties the filing session
    // to one, nothing says whose page this is.
    rig.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE ask_requests SET asker_agent_id=NULL WHERE request_id=?1",
                [&ask],
            )
        })
        .unwrap();
    let unclear = rig
        .bundle(&fake, ask_request(&ask, &report), NOW)
        .await
        .unwrap_err();
    assert_eq!(unclear.code, "session_unknown");
}

#[tokio::test]
async fn an_ask_attachment_bundles_itself_with_the_digest_the_ask_lists_and_needs_no_provider() {
    let rig = Rig::new("page-bundle-ask-entry");
    let ask = rig.ask("ses-head", &[("report.html", "text/html", REPORT)], &[]);
    let fake = page();
    let reply = rig
        .bundle(&fake, ask_request(&ask, "0"), NOW)
        .await
        .unwrap();
    assert_eq!(reply["reused"], false);
    assert_eq!(reply["entry"], "report.html");
    assert_eq!(reply["files"], 1);
    assert_eq!(reply["bytes"], REPORT.len());
    assert_eq!(
        fake.calls.lock().unwrap().len(),
        0,
        "an attachment is stored, so nothing is collected"
    );
    let manifest = rig.manifest(reply["bundle"].as_str().unwrap());
    assert_eq!(manifest["entry"], "report.html");
    assert_eq!(
        manifest["files"]["report.html"]["sha256"],
        sha(REPORT),
        "the entry carries the digest the ask lists"
    );
    assert_eq!(manifest["files"]["report.html"]["size"], REPORT.len());
    assert_eq!(manifest["files"]["report.html"]["mime"], "text/html");
    assert_eq!(manifest["agent"], "head-a", "the asking session's agent");
    assert_eq!(
        manifest["session"],
        json!({"harness": "opencode", "session": "ses-head"}),
        "the ask's asking session is the publisher"
    );
    assert_eq!(
        manifest["network"], "unknown",
        "a head's session pins no plan, as the path form pins it"
    );
    let sealed = &manifest["files"]["report.html"];
    assert_eq!(
        crate::artifacts_v2::read_core_file(&rig.store, sealed["artifact"].as_str().unwrap())
            .unwrap(),
        REPORT
    );
    // A second request for the same attachment reuses the bundle.
    let again = rig
        .bundle(&fake, ask_request(&ask, "0"), NOW + 1)
        .await
        .unwrap();
    assert_eq!(again["reused"], true);
    assert_eq!(again["bundle"], reply["bundle"]);
}

#[tokio::test]
async fn a_reference_to_a_sibling_attachment_resolves_by_file_name_and_title() {
    let rig = Rig::new("page-bundle-ask-sibling");
    let ask = rig.ask(
        "ses-head",
        &[
            ("report.html", "text/html", REPORT),
            ("style.css", "text/css", STYLE),
            ("notes.html", "text/html", NOTES),
            ("logo mark.png", "image/png", LOGO),
        ],
        &[],
    );
    let fake = page();
    let reply = rig
        .bundle(&fake, ask_request(&ask, "0"), NOW)
        .await
        .unwrap();
    let manifest = rig.manifest(reply["bundle"].as_str().unwrap());
    assert_eq!(reply["files"], 4);
    // The stylesheet by its file name, and the logo by the title the ask lists
    // it under, whose space the page percent-encodes.
    for (path, bytes, mime) in [
        ("style.css", STYLE.to_vec(), "text/css"),
        ("logo mark.png", LOGO.to_vec(), "image/png"),
        ("notes.html", NOTES.to_vec(), "text/html"),
    ] {
        let file = &manifest["files"][path];
        assert_eq!(file["sha256"], sha(&bytes), "{path}");
        assert_eq!(file["size"], bytes.len(), "{path}");
        assert_eq!(file["mime"], mime, "{path}");
        assert_eq!(
            crate::artifacts_v2::read_core_file(&rig.store, file["artifact"].as_str().unwrap())
                .unwrap(),
            bytes,
            "{path}"
        );
    }
    let mut reasons: Vec<(String, String)> = manifest["omitted"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            (
                item["path"].as_str().unwrap().to_string(),
                item["reason"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    reasons.sort();
    assert_eq!(
        reasons,
        [
            ("https://example.com/ref".to_string(), "remote".to_string()),
            ("missing.js".to_string(), "not_in_attachment".to_string()),
        ]
    );
}

#[tokio::test]
async fn an_unreadable_ask_and_an_attachment_the_ask_does_not_carry_are_refused() {
    let rig = Rig::new("page-bundle-ask-refusals");
    let ask = rig.ask("ses-head", &[("report.html", "text/html", REPORT)], &[]);
    let fake = page();
    let missing = rig
        .bundle(&fake, ask_request("ask-never-filed", "0"), NOW)
        .await
        .unwrap_err();
    assert_eq!(missing.code, "ask_not_found");
    assert_eq!(missing.detail.unwrap()["ask"], "ask-never-filed");
    let foreign = rig
        .bundle(&fake, ask_request(&ask, "1"), NOW)
        .await
        .unwrap_err();
    assert_eq!(foreign.code, "artifact_not_on_ask");
    let stranger = rig
        .bundle(&fake, ask_request(&ask, "art_not_on_the_ask"), NOW)
        .await
        .unwrap_err();
    assert_eq!(stranger.code, "artifact_not_on_ask");
    assert_eq!(rig.artifacts(), 0, "a refused bundle stores nothing");
    // Both codes keep their own name on the manager surface, not
    // `provider_refused`.
    for code in ["ask_not_found", "artifact_not_on_ask"] {
        assert_eq!(op_error(ErrorBody::new(code, "why")).code, code);
    }
}

#[tokio::test]
async fn the_other_existing_refusals_hold_for_an_attachment() {
    let rig = Rig::new("page-bundle-ask-codes");
    let logo = rig.attachment("head-a", "logo.png", "image/png", LOGO);
    let ask = rig.ask(
        "ses-head",
        &[("logo.png", "image/png", LOGO)],
        &[logo.as_str()],
    );
    let fake = page();
    let not_html = rig
        .bundle(&fake, ask_request(&ask, "0"), NOW)
        .await
        .unwrap_err();
    assert_eq!(not_html.code, "entry_not_html");
    let artifact = rig
        .bundle(&fake, ask_request(&ask, &logo), NOW)
        .await
        .unwrap_err();
    assert_eq!(
        artifact.code, "entry_not_html",
        "an artifact is named by its id"
    );
    for params in [
        json!({"ask": &ask}),
        json!({"artifact": "0"}),
        json!({"harness": "opencode", "session": "ses-head"}),
        json!({"ask": &ask, "artifact": "0", "path": "report.html"}),
    ] {
        let error = rig.bundle(&fake, params.clone(), NOW).await.unwrap_err();
        assert_eq!(error.code, "invalid_request", "{params}");
    }
    // The ask's asking session must be one core can name, as the path form's
    // session must be.
    let unattached = rig.ask("ses-nobody", &[("report.html", "text/html", REPORT)], &[]);
    let unknown = rig
        .bundle(&fake, ask_request(&unattached, "0"), NOW)
        .await
        .unwrap_err();
    assert_eq!(unknown.code, "session_unknown");
}

#[tokio::test]
async fn a_closed_ask_still_bundles_because_the_phone_opens_it_read_only() {
    let rig = Rig::new("page-bundle-ask-closed");
    let ask = rig.ask("ses-head", &[("report.html", "text/html", REPORT)], &[]);
    rig.store.persist_answer(&ask, "answered", NOW).unwrap();
    assert!(rig.store.get(&ask).unwrap().unwrap().answered_at.is_some());
    let fake = page();
    let reply = rig
        .bundle(&fake, ask_request(&ask, "0"), NOW + 1)
        .await
        .unwrap();
    assert_eq!(reply["reused"], false);
    assert_eq!(reply["entry"], "report.html");
}

#[tokio::test]
async fn an_ask_filed_by_another_head_bundles_for_that_head_and_not_the_readers() {
    let rig = Rig::new("page-bundle-ask-reader");
    rig.head("head-b", "opencode", "ses-other");
    let ask = rig.ask("ses-other", &[("report.html", "text/html", REPORT)], &[]);
    let fake = page();
    let reply = rig
        .bundle(&fake, ask_request(&ask, "0"), NOW)
        .await
        .unwrap();
    let manifest = rig.manifest(reply["bundle"].as_str().unwrap());
    assert_eq!(
        manifest["agent"], "head-b",
        "the bundle belongs to the asking session's head"
    );
    assert_eq!(
        manifest["session"],
        json!({"harness": "opencode", "session": "ses-other"})
    );
    let record = rig
        .store
        .artifact(reply["bundle"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(record.owner_agent_id, "head-b");
}
