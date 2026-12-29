//! Review samples in `test-vectors/reviews-v1/`, generated from the real
//! handlers: the operator route's `review.*` admission and dispatch, the
//! head's `review` tool call, and `ask.persist_answer` with `reviewRound`.
//!
//! Regenerate with `UPDATE_REVIEW_VECTORS=1` (see the README there). Without
//! it the test compares the served JSON and `SHA256SUMS` with the committed
//! files.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use prefrontal_core::ask::store::AskStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::HandlerOutcome;

use crate::bind_identity_tests::session_state_fixture;
use crate::{RouteContext, ToolCallEnvelope};

#[path = "ask_attachment_refresh_tests.rs"]
mod ask_attachment_refresh_tests;
#[path = "ask_review_news_vectors_tests.rs"]
mod ask_review_news_vectors_tests;

fn vector_root() -> PathBuf {
    std::env::var_os("REVIEW_VECTORS_OUTPUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/reviews-v1")
        })
}

/// The user's phone: the attested operator route, as the apps call.
fn phone(route: &RouteContext) -> RouteContext {
    RouteContext {
        fed_operator: true,
        scope: None,
        harness: "ck-app".into(),
        session: "ckios-phone".into(),
        ..route.clone()
    }
}

fn outcome_value(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Response(body) => {
            let body: Value = serde_json::from_slice(&body).unwrap();
            match body.get("result") {
                Some(result) => json!({"reply": result}),
                None => json!({"reply": body}),
            }
        }
        HandlerOutcome::Error { code, message } => {
            json!({"error": {"code": code, "message": message}})
        }
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => json!({"error": {"code": code, "message": message, "detail": detail}}),
        HandlerOutcome::Streamed => json!({"streamed": true}),
    }
}

/// A tool result's JSON, or its refusal.
fn tool_value(outcome: HandlerOutcome) -> Value {
    let HandlerOutcome::Response(body) = outcome else {
        return outcome_value(outcome);
    };
    let body: Value = serde_json::from_slice(&body).unwrap();
    let text = body["content"][0]["text"].as_str().unwrap_or_default();
    if body["isError"] == json!(true) {
        json!({"error": body.get("structuredContent").cloned().unwrap_or_else(|| json!(text))})
    } else {
        json!({"result": body["structuredContent"], "text": text})
    }
}

struct Vectors {
    handler: crate::CoreHandler,
    state: Arc<crate::CoreState>,
    head_route: RouteContext,
    phone: RouteContext,
    /// Strings that differ between runs, each with the marker it is written as.
    replacements: Vec<(String, String)>,
    from: i64,
}

impl Vectors {
    async fn new() -> Self {
        let (handler, head_route) = session_state_fixture("opencode", true).await;
        Self {
            state: handler.state().unwrap(),
            handler,
            phone: phone(&head_route),
            head_route,
            replacements: Vec::new(),
            from: crate::now_ms() as i64,
        }
    }

    fn head(&self) -> String {
        match self
            .state
            .store
            .resolve_live_agent_id_by_session_id(&self.head_route.session)
            .unwrap()
        {
            prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
            other => panic!("fixture head did not resolve: {other:?}"),
        }
    }

    #[cfg(test)]
    fn attachment(&self, ask: &str, mime: &str, bytes: &[u8], user: bool) -> (String, String) {
        use prefrontal_core_module::artifacts_v2::{self, ArtifactCaller};
        let artifact = artifacts_v2::create_artifact(
            json!({"kind": "file", "title": "Design notes.md", "mime": mime}),
            &self.state.store,
            &ArtifactCaller {
                agent_id: self.head(),
                project_id: None,
            },
        )
        .unwrap();
        let id = artifact["artifact_id"].as_str().unwrap().to_string();
        self.append(&id, 0, bytes);
        self.associate(ask, &id, user, 1, None);
        (id, format!("{:x}", Sha256::digest(bytes)))
    }

    #[cfg(test)]
    fn associate(&self, ask: &str, artifact: &str, user: bool, asked_at: i64, agent: Option<&str>) {
        use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
        self.state
            .store
            .record_with_attachments_and_artifacts(
                &RecordAskInput {
                    request_id: Some(ask.into()),
                    recipient_kind: if user {
                        AskRecipientKind::User
                    } else {
                        AskRecipientKind::ParentSession
                    },
                    asker_session_id: self.head_route.session.clone(),
                    parent_session_id: Some("parent".into()),
                    question: "Is the attached design ready to build?".into(),
                    task_id: None,
                    owner_instance_id: None,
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
                    blocking: Some(false),
                    asked_at: Some(asked_at),
                },
                &[],
                &[artifact.to_string()],
                1024 * 1024,
            )
            .unwrap();
        self.state
            .store
            .bind_ask_head_agent(
                ask,
                &agent.map(str::to_string).unwrap_or_else(|| self.head()),
            )
            .unwrap();
    }

    fn append(&self, id: &str, offset: i64, bytes: &[u8]) {
        use base64::Engine;
        use prefrontal_core_module::artifacts_v2::{self, ArtifactCaller};
        artifacts_v2::append_artifact(json!({"artifact_id": id,
            "offset": offset, "bytes_b64": base64::engine::general_purpose::STANDARD.encode(bytes)}),
            &self.state.store, &ArtifactCaller { agent_id: self.head(), project_id: None }).unwrap();
    }

    async fn op(&self, method: &str, params: Value) -> Value {
        let outcome = crate::dispatch_review_op(
            &self.state,
            crate::operations::Op::from_name(method).unwrap(),
            params.clone(),
            Some(&self.phone),
        )
        .await;
        let mut sample = json!({"request": {"method": method, "params": params}});
        sample
            .as_object_mut()
            .unwrap()
            .extend(outcome_value(outcome).as_object().unwrap().clone());
        sample
    }

    async fn tool(&self, arguments: Value) -> Value {
        self.keyed_tool(arguments, None).await
    }

    async fn keyed_tool(&self, arguments: Value, call_key: Option<&str>) -> Value {
        let call = ToolCallEnvelope {
            name: "review".into(),
            arguments: arguments.clone(),
            call_key: call_key.map(str::to_owned),
            ..ToolCallEnvelope::default()
        };
        let outcome = crate::handle_review_tool_call(&self.state, &self.head_route, &call).await;
        let mut sample = json!({"tool": "review", "arguments": arguments});
        sample
            .as_object_mut()
            .unwrap()
            .extend(tool_value(outcome).as_object().unwrap().clone());
        sample
    }

    /// The message the agent's inbox delivers for `key`, rendered by core's
    /// template catalog as the inbox would.
    fn agent_message(&self, key: &str) -> String {
        use prefrontal_core_module::inbox::family_a::CoreTemplates;
        use prefrontal_core_module::inbox::render::{render_item, RenderMode};
        let item = self
            .state
            .store
            .inbox_core_item_by_key("review", key)
            .unwrap()
            .unwrap_or_else(|| panic!("no review item {key}"));
        render_item(
            &item,
            None,
            RenderMode::Idle,
            &CoreTemplates::new(Arc::clone(&self.state.store)),
        )
        .unwrap()
    }

    fn newest_review(&self) -> String {
        self.state
            .store
            .review_list(&Default::default(), 1)
            .unwrap()
            .remove(0)
            .review_id
    }

    fn name(&mut self, value: &str, marker: &str) {
        self.replacements
            .push((value.to_string(), marker.to_string()));
    }

    fn name_path(&mut self, path: &Path, marker: &str) {
        let encoded = serde_json::to_string(path).unwrap();
        let escaped = &encoded[1..encoded.len() - 1];
        self.name(escaped, marker);
        #[cfg(windows)]
        self.name(&format!("{escaped}\\\\"), &format!("{marker}/"));
    }

    fn normalized(&self, sample: &Value) -> String {
        let to = crate::now_ms() as i64;
        let mut sample = sample.clone();
        mark_times(&mut sample, self.from, to);
        let mut text = serde_json::to_string_pretty(&sample).unwrap();
        // Longest first, so a path is replaced before a prefix of it.
        let mut replacements = self.replacements.clone();
        replacements.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
        for (value, marker) in replacements {
            text = text.replace(&value, &marker);
        }
        format!("{text}\n")
    }
}

/// Server time in `[from, to]`, the window the calls ran in, becomes a marker.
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
        Value::String(text) => {
            *text = regex::Regex::new(r"\b[0-9]{13}\b")
                .unwrap()
                .replace_all(text, |digits: &regex::Captures<'_>| {
                    if digits[0]
                        .parse::<i64>()
                        .is_ok_and(|time| (from..=to).contains(&time))
                    {
                        "<served-at>".to_owned()
                    } else {
                        digits[0].to_owned()
                    }
                })
                .into_owned();
        }
        _ => {}
    }
}

#[tokio::test]
async fn review_snapshot_vectors_cover_history_and_operator_artifact_reads() {
    use subc_client_rs::test_support::ModuleHarness;
    use subc_client_rs::{RouteBindRequest, RouteHandle};
    use subc_protocol::{BindIdentity, FrameType, Principal, RouteTarget};

    let (handler, head_route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head = match state
        .store
        .resolve_live_agent_id_by_session_id(&head_route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(head) => head,
        other => panic!("fixture head did not resolve: {other:?}"),
    };
    let scratch = prefrontal_core_store::ScratchDir::new("review-snapshot-vectors");
    let path = scratch.join("document.bin");
    let first = b"# Reviewed document\r\nExact bytes, including NUL: \0\n";
    std::fs::write(&path, first).unwrap();
    let mut v = Vectors {
        phone: phone(&head_route),
        head_route,
        state: Arc::clone(&state),
        handler: handler.clone(),
        replacements: Vec::new(),
        from: crate::now_ms() as i64,
    };
    v.name(&head, "<head-agent-id>");
    v.name_path(&path, "<document-path>");
    let computer = prefrontal_core_module::reviews::local_computer(&state.store).unwrap();
    v.name(&format!("\"{computer}\""), "\"<computer>\"");
    let sha = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));
    let created = v
        .op(
            "review.create",
            json!({"agent":head, "sendId":"open-snapshot",
        "subject":{"kind":"file", "path":path, "sha256":sha(first)}, "notes":[]}),
        )
        .await;
    let review = created["reply"]["review"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    v.name(&review, "<review-id>");
    let id = created["reply"]["review"]["rounds"][0]["snapshot"]["artifactId"]
        .as_str()
        .unwrap()
        .to_owned();
    v.name(&id, "<snapshot-artifact-1>");
    let unchanged = v
        .op(
            "review.round",
            json!({"review":review,"sendId":"same-version", "version":sha(first),"notes":[]}),
        )
        .await;
    assert_eq!(
        unchanged["reply"]["review"]["rounds"][1]["snapshot"],
        created["reply"]["review"]["rounds"][0]["snapshot"]
    );
    let second = b"# Revised document\nA second reviewed version.\n";
    std::fs::write(&path, second).unwrap();
    let revised = v
        .op(
            "review.round",
            json!({"review":review,"sendId":"revised", "version":sha(second),"notes":[]}),
        )
        .await;
    v.name(
        revised["reply"]["review"]["rounds"][2]["snapshot"]["artifactId"]
            .as_str()
            .unwrap(),
        "<snapshot-artifact-2>",
    );
    let large = vec![0_u8; 20 * 1024 * 1024 + 1];
    std::fs::write(&path, &large).unwrap();
    let oversized = v
        .op(
            "review.round",
            json!({"review":review,"sendId":"oversized", "version":sha(&large),"notes":[]}),
        )
        .await;
    assert_eq!(
        oversized["reply"]["review"]["rounds"][3]["snapshot"],
        json!({"state":"too_large", "sizeBytes":large.len()})
    );
    std::fs::remove_file(&path).unwrap();
    let missing = v.op("review.round", json!({"review":review,"sendId":"missing", "version":sha(b"not available on core"),"notes":[]})).await;
    assert_eq!(
        missing["reply"]["review"]["rounds"][4]["snapshot"],
        json!({"state":"unavailable", "reason":"file_unreadable"})
    );
    let history = v.op("review.get", json!({"review":review})).await;

    // Read the advertised id over an actual bound operator route, not a review
    // helper. The range reply must retain its binary transport flag and bytes.
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(7, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:review-snapshots", "ckios-snapshots"),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;
    let mut samples = vec![("review-get.json", history)];
    for (method, params, name) in [
        (
            "artifact.stat",
            json!({"artifactId":id}),
            "artifact-stat.json",
        ),
        (
            "artifact.read_range",
            json!({"artifactId":id,"offset":0,"length":first.len()}),
            "artifact-read-range.json",
        ),
    ] {
        let request = json!({"method":method,"params":params});
        let corr = module
            .send_request(route, serde_json::to_vec(&request).unwrap())
            .await;
        let frame = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            module.read_reply(route, corr),
        )
        .await
        .unwrap();
        assert_eq!(frame.header.ty, FrameType::Response);
        let mut sample = json!({"request":request, "frame":{"type":"response", "flags":frame.header.flags.0,"binary":frame.header.flags.is_binary()}});
        if method == "artifact.read_range" {
            assert!(frame.header.flags.is_binary());
            assert_eq!(frame.body, first);
            sample["body"] =
                json!({"file":"snapshot.bin", "size":first.len(), "sha256":sha(first)});
        } else {
            assert!(!frame.header.flags.is_binary());
            sample["reply"] = serde_json::from_slice(&frame.body).unwrap();
        }
        samples.push((name, sample));
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/review-snapshots-v1");
    let update = std::env::var_os("UPDATE_REVIEW_SNAPSHOT_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut files: Vec<(String, Vec<u8>)> = samples
        .into_iter()
        .map(|(name, value)| (name.into(), v.normalized(&value).into_bytes()))
        .collect();
    files.push(("snapshot.bin".into(), first.to_vec()));
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let mut sums = String::new();
    for (name, bytes) in files {
        if update {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(std::fs::read(root.join(&name)).unwrap(), bytes, "{name}");
        sums.push_str(&format!("{}  {name}\n", sha(&bytes)));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

/// A repository with two commits, made with fixed names and dates so its
/// commit ids are the same on every run.
pub(crate) fn fixture_repository(root: &Path) -> (String, String) {
    let git = |args: &[&str]| {
        let output = prefrontal_process::Command::new("git")
            .args(args)
            .current_dir(root)
            .env("GIT_AUTHOR_NAME", "Fixture")
            .env("GIT_AUTHOR_EMAIL", "fixture@example.com")
            .env("GIT_COMMITTER_NAME", "Fixture")
            .env("GIT_COMMITTER_EMAIL", "fixture@example.com")
            .env("GIT_AUTHOR_DATE", "2023-11-14T00:00:00Z")
            .env("GIT_COMMITTER_DATE", "2023-11-14T00:00:00Z")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env_remove("GIT_CONFIG_COUNT")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    std::fs::create_dir_all(root).unwrap();
    git(&["init", "-q", "-b", "main"]);
    std::fs::write(root.join("a.rs"), "fn a() {}\n").unwrap();
    std::fs::write(root.join("old.txt"), "one\ntwo\nthree\n").unwrap();
    git(&["add", "--", "a.rs", "old.txt"]);
    git(&["commit", "-q", "-m", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(root.join("a.rs"), "fn a() {\n    b();\n}\n").unwrap();
    std::fs::rename(root.join("old.txt"), root.join("new.txt")).unwrap();
    std::fs::write(root.join("c.md"), "# C\n").unwrap();
    git(&["add", "-A", "--", "a.rs", "old.txt", "new.txt", "c.md"]);
    git(&["commit", "-q", "-m", "head"]);
    let head = git(&["rev-parse", "HEAD"]);
    (base, head)
}

const SHA_1: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_2: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn three_notes() -> Value {
    json!([
        {"clientNoteId": "c1", "kind": "comment", "text": "Good overview."},
        {"clientNoteId": "c2", "kind": "question", "text": "Why three?",
         "anchor": {"exact": "three phases", "prefix": "in ", "suffix": ".", "start": 10, "end": 22,
                    "startLine": 3, "endLine": 5}},
        {"clientNoteId": "c3", "kind": "change", "replacement": "the",
         "anchor": {"exact": "teh", "prefix": "", "suffix": "", "start": 30, "end": 33,
                    "startLine": 7, "endLine": 7}},
    ])
}

#[tokio::test]
async fn review_list_document_vectors_match_operator_replies() {
    use prefrontal_core_module::reviews;
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    state
        .store
        .register_inbox_test_head("documents-agent", "opencode", "documents-session")
        .unwrap();
    let mut v = Vectors {
        state: Arc::clone(&state),
        handler: handler.clone(),
        phone: phone(&route),
        head_route: route,
        replacements: Vec::new(),
        from: i64::MAX,
    };
    let computer = reviews::local_computer(&state.store).unwrap();
    v.name(&computer, "<computer>");
    let at = 1_700_000_000_000_i64;
    let document = prefrontal_test_support::test_absolute_path!("/documents/plan.md");
    v.name_path(Path::new(document), "/documents/plan.md");
    for (id, offset) in [("rv_documents_file", 0), ("rv_documents_newer", 1)] {
        reviews::serve_create_with_id(
            &json!({"agent": "documents-agent", "sendId": id,
            "subject": {"kind": "file", "path": document, "sha256": SHA_1},
            "notes": [{"clientNoteId": "one", "kind": "comment", "text": "Clarify the plan."}]}),
            &state.store,
            at + offset,
            || id.into(),
        )
        .unwrap();
    }
    state
        .store
        .review_agent_reply(
            Some(&prefrontal_core_store::reviews::RespondInput {
                review_id: "rv_documents_file".into(),
                note_id: "n1".into(),
                author: prefrontal_core_store::reviews::ReviewParty::agent("documents-agent"),
                text: "Ready for another look.".into(),
                send: None,
                notify_agent: false,
                now: at + 2,
            }),
            None,
            None,
        )
        .unwrap()
        .unwrap();
    let first = v
        .op(
            "review.list",
            json!({"agent": "documents-agent", "open": true, "limit": 1}),
        )
        .await;
    let cursor = first["reply"]["nextCursor"].clone();
    assert!(cursor.is_string());
    let second = v
        .op(
            "review.list",
            json!({"agent": "documents-agent", "open": true, "limit": 1, "cursor": cursor}),
        )
        .await;
    assert_eq!(second["reply"]["reviews"][0]["id"], "rv_documents_file");
    let refused = v
        .op(
            "review.list",
            json!({"agent": "documents-agent", "open": false, "cursor": cursor}),
        )
        .await;
    assert_eq!(refused["error"]["detail"]["reason"], "filter_mismatch");
    let scratch = prefrontal_core_store::ScratchDir::new("document-list-vectors");
    let repository = scratch.join("repository");
    let (base, head) = fixture_repository(&repository);
    v.name_path(&repository, "<repository>/repository");
    v.name_path(&repository.join("a.rs"), "<repository>/repository/a.rs");
    reviews::serve_create_with_id(
        &json!({"agent": "documents-agent", "sendId": "diff",
        "subject": {"kind": "diff", "repository": repository, "base": base, "head": head,
             "files": [{"path": repository.join("a.rs"), "confidence": "high", "reason": "Small change."}]},
        "notes": [{"clientNoteId": "one", "kind": "comment", "text": "Review the change."}]}),
        &state.store,
        at + 3,
        || "rv_documents_diff".into(),
    )
    .unwrap();
    let diff = v
        .op(
            "review.list",
            json!({"agent": "documents-agent", "subject": {"kind": "diff"}}),
        )
        .await;
    assert_eq!(
        diff["reply"]["reviews"][0]["title"],
        format!("repository {}..{}", &base[..7], &head[..7])
    );
    let file = v
        .op(
            "review.list",
            json!({"agent": "documents-agent", "subject": {"kind": "file", "path": document}}),
        )
        .await;
    let files = [
        ("first-page.json", first),
        ("second-page.json", second),
        ("cursor-filter-refusal.json", refused),
        ("diff-row.json", diff),
        ("file-row.json", file),
    ];
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/review-list-v1");
    let update = std::env::var_os("UPDATE_DOCUMENT_LIST_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, mut sample) in files {
        sample["tags"] = json!(["review.list", name.trim_end_matches(".json")]);
        let bytes = v.normalized(&sample);
        if update {
            std::fs::write(root.join(name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(name)).unwrap_or_default(),
            bytes,
            "served sample drifted: {name}"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
}

#[tokio::test]
async fn review_operations_are_served_only_on_the_operator_route() {
    let (handler, route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    for method in prefrontal_core_module::reviews::OPERATIONS {
        let outcome = outcome_value(
            crate::dispatch_review_op(
                &state,
                crate::operations::Op::from_name(method).unwrap(),
                json!({"review": "rv_x"}),
                Some(&route),
            )
            .await,
        );
        assert_eq!(
            outcome["error"]["code"], "operator_route_required",
            "{method}"
        );
        let outcome = outcome_value(
            crate::dispatch_review_op(
                &state,
                crate::operations::Op::from_name(method).unwrap(),
                json!({}),
                None,
            )
            .await,
        );
        assert_eq!(
            outcome["error"]["code"], "operator_route_required",
            "{method}"
        );
    }
    // Every operation is in the manifest and handled.
    let manifest = crate::served_operations();
    for name in prefrontal_core_module::reviews::OPERATIONS {
        assert_eq!(
            manifest.iter().filter(|op| op.name == name).count(),
            1,
            "{name}"
        );
    }
}

#[tokio::test]
async fn artifact_review_refuses_a_caller_who_cannot_read_the_attachment() {
    let mut v = Vectors::new().await;
    let (artifact, sha) = v.attachment(
        "ask_private_attachment",
        "text/plain",
        b"private text",
        false,
    );
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let machine = v.state.store.ensure_local_machine_binding().unwrap();
    v.state
        .store
        .create_agent_row(&CreateAgentRow {
            name: "attachment outsider".into(),
            tag: "review authority fixture".into(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            created_at_ms: 1,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json:
                    json!({"server": "local", "session": "ses-attachment-outsider", "version": 1})
                        .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
        })
        .unwrap();
    v.phone.session = "ses-attachment-outsider".into();
    v.phone.classified_project_id = None;
    let refused = v
        .op(
            "review.create",
            json!({"agent": v.head(), "sendId": "send-private",
        "subject": {"kind": "artifact", "artifact": artifact, "sha256": sha},
        "notes": [{"kind": "comment", "text": "Must not be written"}]}),
        )
        .await;
    assert_eq!(
        refused["error"]["code"], "artifact_unauthorized",
        "{refused}"
    );
    let explicit = v.op("review.create", json!({"sendId": "send-private-explicit",
        "subject": {"kind": "artifact", "artifact": artifact, "sha256": sha, "ask": "ask_private_attachment"}, "notes": []})).await;
    assert_eq!(explicit["error"], refused["error"]);
    assert!(v
        .state
        .store
        .review_list(&Default::default(), 10)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn artifact_review_list_cursors_bind_artifact_and_ask_filters_and_keep_titles() {
    use base64::Engine;
    let v = Vectors::new().await;
    let (artifact, sha) = v.attachment("ask_paged_artifact", "text/markdown", b"# Design", true);
    for send in ["artifact-page-1", "artifact-page-2"] {
        let created = v.op("review.create", json!({"sendId": send,
            "subject": {"kind": "artifact", "artifact": artifact, "sha256": sha, "ask": "ask_paged_artifact"}, "notes": []})).await;
        assert!(created["error"].is_null(), "{created}");
    }
    let mut params = json!({"subject": {"kind": "artifact", "artifact": artifact, "ask": "ask_paged_artifact"}, "limit": 1});
    let first = v.op("review.list", params.clone()).await;
    assert_eq!(first["reply"]["reviews"][0]["title"], "Design notes.md");
    let cursor = first["reply"]["nextCursor"].as_str().unwrap();
    let decoded: Value = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(cursor)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(decoded["filter"]["artifact"], artifact);
    assert_eq!(decoded["filter"]["artifact_ask"], "ask_paged_artifact");
    params["cursor"] = json!(cursor);
    let second = v.op("review.list", params.clone()).await;
    assert_eq!(second["reply"]["reviews"].as_array().unwrap().len(), 1);
    assert_ne!(
        first["reply"]["reviews"][0]["id"],
        second["reply"]["reviews"][0]["id"]
    );
    assert_eq!(second["reply"]["reviews"][0]["title"], "Design notes.md");
    let (other, _) = v.attachment("ask_other_paged_artifact", "text/plain", b"other", true);
    let mut different_artifact = params.clone();
    different_artifact["subject"]["artifact"] = json!(other);
    let refused = v.op("review.list", different_artifact).await;
    assert_eq!(refused["error"]["detail"]["reason"], "filter_mismatch");
    params["subject"]["ask"] = json!("ask_other_paged_artifact");
    let refused = v.op("review.list", params).await;
    assert_eq!(refused["error"]["detail"]["reason"], "filter_mismatch");
}

#[tokio::test]
async fn artifact_review_requires_an_unambiguous_readable_source_ask() {
    let v = Vectors::new().await;
    let (artifact, sha) = v.attachment("ask_original", "text/plain", b"design", true);
    v.associate("ask_private_also", &artifact, false, 2, None);
    let subject = json!({"kind": "artifact", "artifact": artifact, "sha256": sha});
    let single = v
        .op(
            "review.create",
            json!({"sendId": "single-source", "subject": subject, "notes": []}),
        )
        .await;
    assert_eq!(single["reply"]["review"]["subject"]["ask"], "ask_original");
    let original = single["reply"]["review"]["id"].as_str().unwrap();
    v.state
        .store
        .register_inbox_test_head("other-review-head", "opencode", "ses-other-review-head")
        .unwrap();
    v.associate("ask_newer", &artifact, true, 3, Some("other-review-head"));
    let ambiguous = v
        .op(
            "review.create",
            json!({"sendId": "ambiguous-source", "subject": subject, "notes": []}),
        )
        .await;
    assert_eq!(ambiguous["error"]["code"], "ambiguous_attachment_ask");
    assert_eq!(ambiguous["error"]["message"], "This attachment is on several questions (ask_newer, ask_original); name the one the notes are about with subject.ask.");
    let mut explicit = subject.clone();
    explicit["ask"] = json!("ask_original");
    let selected = v
        .op(
            "review.create",
            json!({"sendId": "explicit-original", "subject": explicit, "notes": []}),
        )
        .await;
    assert_eq!(
        selected["reply"]["review"]["subject"]["ask"],
        "ask_original"
    );
    assert_eq!(selected["reply"]["review"]["agentId"], v.head());
    explicit["ask"] = json!("ask_newer");
    let newer = v
        .op(
            "review.create",
            json!({"sendId": "explicit-newer", "subject": explicit,
        "notes": [{"kind": "comment", "text": "Check this ask's copy."}]}),
        )
        .await;
    assert_eq!(newer["reply"]["review"]["subject"]["ask"], "ask_newer");
    assert_eq!(newer["reply"]["review"]["agentId"], "other-review-head");
    let listed = v
        .op(
            "review.list",
            json!({"subject": {"kind": "artifact", "artifact": artifact, "ask": "ask_newer"}}),
        )
        .await;
    assert_eq!(listed["reply"]["reviews"].as_array().unwrap().len(), 1);
    assert_eq!(listed["reply"]["reviews"][0]["subject"]["ask"], "ask_newer");
    let round = v
        .op(
            "review.round",
            json!({"review": original, "sendId": "original-round", "version": sha,
        "notes": [{"kind": "comment", "text": "Still about the original question."}]}),
        )
        .await;
    assert_eq!(round["reply"]["review"]["subject"]["ask"], "ask_original");
    assert!(v
        .agent_message(&format!("review:{original}:round:2"))
        .contains("from your ask ask_original:"));
    let (different, _) = v.attachment("ask_different", "text/plain", b"other", true);
    explicit["ask"] = json!("ask_different");
    let mismatch = v
        .op(
            "review.create",
            json!({"sendId": "mismatched-ask", "subject": explicit, "notes": []}),
        )
        .await;
    assert_eq!(mismatch["error"]["code"], "invalid_request");
    assert_eq!(
        mismatch["error"]["message"],
        format!("artifact {artifact} failed the ask-association check for ask_different")
    );
    explicit["artifact"] = json!(different);
    explicit["ask"] = json!("ask_missing");
    let missing = v
        .op(
            "review.create",
            json!({"sendId": "missing-ask", "subject": explicit, "notes": []}),
        )
        .await;
    assert_eq!(missing["error"]["code"], "invalid_request");
}

#[tokio::test]
async fn artifact_reviews_use_file_anchors_threads_state_watch_and_source_agent() {
    let v = Vectors::new().await;
    let (artifact, sha) = v.attachment(
        "ask_text_attachment",
        "application/json; charset=utf-8",
        b"{}\n",
        true,
    );
    let subject = json!({"kind": "artifact", "artifact": artifact, "sha256": sha});
    let bad_anchor = v.op("review.create", json!({"sendId": "bad-anchor", "subject": subject,
        "notes": [{"kind": "comment", "text": "Missing quote", "anchor": {"startLine": 1, "endLine": 1}}]})).await;
    assert_eq!(bad_anchor["error"]["code"], "invalid_anchor");
    let bad_sha = v
        .op(
            "review.create",
            json!({"sendId": "bad-sha", "subject": {
        "kind": "artifact", "artifact": artifact, "sha256": "0".repeat(64)}, "notes": []}),
        )
        .await;
    assert_eq!(bad_sha["error"]["code"], "attachment_digest_mismatch");
    let created = v.op("review.create", json!({"agent": "not-the-asker", "sendId": "open-attachment", "subject": subject,
        "notes": [{"kind": "question", "text": "Is this empty?", "anchor": {"exact": "{}", "startLine": 1, "endLine": 1}}]})).await;
    let review = created["reply"]["review"]["id"]
        .as_str()
        .unwrap_or_else(|| panic!("{created}"));
    let record = v.state.store.review_get(review).unwrap().unwrap();
    assert_eq!(record.agent_id, v.head());
    let item = v
        .state
        .store
        .inbox_core_item_by_key("review", &format!("review:{review}:round:1"))
        .unwrap()
        .unwrap();
    assert_eq!(
        item.target,
        prefrontal_core_store::inbox::InboxTarget::Head(v.head())
    );
    assert_eq!(v.agent_message(&format!("review:{review}:round:1")).lines().find(|line| line.starts_with("Review ")).unwrap(),
        format!("Review {review} of the attachment \"Design notes.md\" (version {}, 1 notes), from your ask ask_text_attachment: \"Is the attached design ready to build?\"", &sha[..12]));
    let reply = v.tool(json!({"action": "reply", "review": review, "note": "n1", "text": "Yes.", "state": "done"})).await;
    assert!(reply["error"].is_null(), "{reply}");
    let reopen = v
        .op(
            "review.set_state",
            json!({"review": review, "note": "n1", "state": "open", "sendId": "reopen-attachment"}),
        )
        .await;
    assert!(reopen["error"].is_null(), "{reopen}");
    let respond = v.op("review.respond", json!({"review": review, "note": "n1", "text": "Please add a key.", "sendId": "respond-attachment"})).await;
    assert!(respond["error"].is_null(), "{respond}");
    let tool_state = v
        .tool(json!({"action": "reply", "review": review, "note": "n1", "state": "done"}))
        .await;
    assert!(tool_state["error"].is_null(), "{tool_state}");
    let watched = v.op("review.watch", json!({"review": review})).await;
    assert_eq!(watched["reply"]["events"].as_array().unwrap().len(), 6);
    let got = v.op("review.get", json!({"review": review})).await;
    assert_eq!(got["reply"]["notes"][0]["state"], "done", "{got}");
    assert_eq!(
        got["reply"]["notes"][0]["replies"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let wrong_round = v.op("review.round", json!({"review": review, "version": "0".repeat(64), "sendId": "bad-round", "notes": []})).await;
    assert_eq!(wrong_round["error"]["code"], "attachment_digest_mismatch");
    let agent_round = v
        .tool(json!({"action": "round", "review": review, "version": sha}))
        .await;
    assert!(agent_round["error"].is_null(), "{agent_round}");
    use prefrontal_core_module::artifacts_v2::{self, ArtifactCaller};
    artifacts_v2::seal_artifact(
        json!({"artifact_id": artifact}),
        &v.state.store,
        &ArtifactCaller {
            agent_id: v.head(),
            project_id: None,
        },
    )
    .unwrap();
    let sealed = v
        .op(
            "review.create",
            json!({"sendId": "sealed-artifact", "subject": subject, "notes": []}),
        )
        .await;
    assert!(sealed["error"].is_null(), "{sealed}");
    let sealed_wrong = v.op("review.round", json!({"review": review, "version": "0".repeat(64), "sendId": "sealed-bad-round", "notes": []})).await;
    assert_eq!(sealed_wrong["error"]["code"], "attachment_digest_mismatch");
    let (other, other_sha) = v.attachment("ask_other_attachment", "text/plain", b"other", true);
    let _ = v
        .op(
            "review.create",
            json!({"sendId": "other-artifact", "subject": {
        "kind": "artifact", "artifact": other, "sha256": other_sha}, "notes": []}),
        )
        .await;
    let listed = v
        .op(
            "review.list",
            json!({"subject": {"kind": "artifact", "artifact": artifact}}),
        )
        .await;
    assert_eq!(listed["reply"]["reviews"].as_array().unwrap().len(), 2);
    assert!(listed["reply"]["reviews"]
        .as_array()
        .unwrap()
        .iter()
        .all(|r| r["subject"]["artifact"] == artifact));
}

#[tokio::test]
async fn artifact_reviews_refuse_pdf_and_image_types() {
    let v = Vectors::new().await;
    for (i, mime) in ["application/pdf", "image/jpeg", "application/octet-stream"]
        .iter()
        .enumerate()
    {
        let (artifact, sha) = v.attachment(&format!("ask_non_text_{i}"), mime, b"data", true);
        let refused = v
            .op(
                "review.create",
                json!({"sendId": format!("non-text-{i}"), "subject": {
            "kind": "artifact", "artifact": artifact, "sha256": sha}, "notes": []}),
            )
            .await;
        assert_eq!(refused["error"]["code"], "invalid_subject");
        assert_eq!(refused["error"]["detail"]["mime"], *mime);
        assert!(refused["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Only text documents take notes today"));
    }
}

async fn notes_on_replaced_attachment(v: &mut Vectors) -> Value {
    use prefrontal_core_store::{UpdateUserAskInput, UpdateUserAskResult};
    use subc_client_rs::test_support::ModuleHarness;
    use subc_client_rs::{RouteBindRequest, RouteHandle};
    use subc_protocol::{BindIdentity, FrameType, Principal, RouteTarget};
    let ask = "ask_replaced_attachment";
    let (old, old_sha) = v.attachment(ask, "text/markdown", b"Original design.\n", true);
    let (current, current_sha) = v.attachment(
        "ask_replacement_source",
        "text/markdown",
        b"Corrected design.\n",
        true,
    );
    let (unrelated, unrelated_sha) = v.attachment(
        "ask_unrelated_attachment",
        "text/plain",
        b"Unrelated.\n",
        true,
    );
    v.name(&old, "<old-artifact>");
    v.name(&current, "<current-artifact>");
    v.name(&unrelated, "<unrelated-artifact>");
    let update = UpdateUserAskInput {
        request_id: ask.into(),
        asker_session_id: v.head_route.session.clone(),
        question: "Is the corrected design ready?".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        default_decision: None,
        options: None,
        answer_kind: None,
        urgency: None,
        silence_policy: None,
        attachments: None,
        artifact_ids: Some(vec![current.clone()]),
        at: 2,
    };
    assert!(matches!(
        v.state.store.update_user_ask(&update, 262_144).unwrap(),
        UpdateUserAskResult::Updated(_)
    ));

    // The desktop submits the id it opened, not the ask's newest attachment id.
    let mut replies = Vec::new();
    for (id, sha, revision, question, marker) in [
        (
            &old,
            &old_sha,
            1,
            "Is the attached design ready to build?",
            "<old-artifact-review>",
        ),
        (
            &current,
            &current_sha,
            2,
            "Is the corrected design ready?",
            "<current-artifact-review>",
        ),
    ] {
        let reply = v
            .op(
                "review.create",
                json!({"sendId": format!("notes-revision-{revision}"),
            "subject": {"kind": "artifact", "artifact": id, "sha256": sha, "ask": ask},
            "notes": [{"kind": "comment", "text": "Sample review note on this version."}]}),
            )
            .await;
        assert!(
            reply["error"].is_null(),
            "notes on ask revision {revision}: {reply}"
        );
        let review = reply["reply"]["review"]["id"].as_str().unwrap().to_string();
        v.name(&review, marker);
        let saved = v.state.store.review_get(&review).unwrap().unwrap();
        assert_eq!(saved.subject["artifact"], *id);
        assert_eq!(saved.subject["askRevision"], revision);
        assert_eq!(saved.attachment_source.as_ref().unwrap()["ask"], ask);
        assert_eq!(
            saved.attachment_source.as_ref().unwrap()["revision"],
            revision
        );
        assert_eq!(
            saved.attachment_source.as_ref().unwrap()["question"],
            question
        );
        assert_eq!(saved.notes.len(), 1);
        assert_eq!(saved.rounds[0].version, *sha);
        let message = v.agent_message(&format!("review:{review}:round:1"));
        if revision == 1 {
            assert!(
                message.contains(&format!("These notes were written on an earlier version of the file ({id}, question revision {revision}). The question now carries revision 2 with {current}. Apply the notes to the current version.")),
                "{message}"
            );
        } else {
            assert!(!message.contains("These notes were written"), "{message}");
        }
        replies.push(json!({"create": reply, "agentMessage": message}));
    }
    let refused = v
        .op(
            "review.create",
            json!({"sendId": "notes-never-attached",
        "subject": {"kind": "artifact", "artifact": unrelated, "sha256": unrelated_sha, "ask": ask},
        "notes": [{"kind": "comment", "text": "Sample unrelated file note."}]}),
        )
        .await;
    assert_eq!(refused["error"]["code"], "invalid_request");
    assert_eq!(
        refused["error"]["message"],
        format!("artifact {unrelated} failed the ask-association check for {ask}")
    );
    let pointers = v.state.store.ask_artifact_pointers(ask).unwrap();
    assert_eq!(
        pointers
            .iter()
            .map(|file| file.artifact_id.as_str())
            .collect::<Vec<_>>(),
        vec![current.as_str()]
    );
    assert!(v.state.store.ask_has_artifact(ask, &old).unwrap());
    assert!(!v.state.store.ask_has_artifact(ask, &unrelated).unwrap());
    assert!(v
        .state
        .store
        .asks_for_artifact(&old)
        .unwrap()
        .iter()
        .any(|source| source.request_id == ask));
    assert!(matches!(
        v.state.store.update_user_ask(&update, 262_144).unwrap(),
        UpdateUserAskResult::Unchanged(_)
    ));
    let mut module = ModuleHarness::start(|_| v.handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(7, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:earlier-version", "ckios-earlier-version"),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;
    let mut reads = Vec::new();
    for (method, params, expected_id, expected_bytes) in [
        (
            "artifact.stat",
            json!({"requestID": ask, "index": 0}),
            &current,
            b"Corrected design.\n".as_slice(),
        ),
        (
            "artifact.stat",
            json!({"requestID": ask, "artifactId": old}),
            &old,
            b"Original design.\n".as_slice(),
        ),
        (
            "ask.attachment_content",
            json!({"requestID": ask, "artifactID": old}),
            &old,
            b"Original design.\n".as_slice(),
        ),
        (
            "artifact.get",
            json!({"artifact_id": old}),
            &old,
            b"Original design.\n".as_slice(),
        ),
        (
            "artifact.read_range",
            json!({"requestID": ask, "artifactId": old, "offset": 0, "length": 4096}),
            &old,
            b"Original design.\n".as_slice(),
        ),
    ] {
        let request = json!({"method": method, "params": params});
        let corr = module
            .send_request(route, serde_json::to_vec(&request).unwrap())
            .await;
        let frame = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            module.read_reply(route, corr),
        )
        .await
        .unwrap();
        assert_eq!(
            frame.header.ty,
            FrameType::Response,
            "{method}: {:?}",
            frame.body
        );
        let mut sample = json!({"request": request, "binary": frame.header.flags.is_binary()});
        if method == "artifact.read_range" {
            assert!(frame.header.flags.is_binary());
            assert_eq!(frame.body, expected_bytes);
            sample["bytes"] = json!(String::from_utf8(frame.body).unwrap());
        } else {
            assert!(!frame.header.flags.is_binary());
            let reply: Value = serde_json::from_slice(&frame.body).unwrap();
            let value = reply.get("result").unwrap_or(&reply);
            if method == "artifact.stat" {
                assert_eq!(value["artifactId"], expected_id.as_str());
                assert_eq!(value["size"], expected_bytes.len());
            } else if method == "ask.attachment_content" {
                use base64::Engine;
                assert_eq!(value["artifactId"], expected_id.as_str());
                assert_eq!(
                    base64::engine::general_purpose::STANDARD
                        .decode(value["contentB64"].as_str().unwrap())
                        .unwrap(),
                    expected_bytes
                );
            } else {
                assert_eq!(value["artifact_id"], expected_id.as_str());
            }
            sample["reply"] = reply;
        }
        reads.push(sample);
    }
    module.shutdown().await;
    json!({"earlierVersion": replies[0], "currentVersion": replies[1], "neverAttached": refused, "reads": reads})
}

#[tokio::test]
async fn artifact_review_accepts_notes_on_earlier_ask_revision() {
    notes_on_replaced_attachment(&mut Vectors::new().await).await;
}

/// Freeze the agent on its old computer for a move cut, returning the header
/// and the prepare request a release must match.
fn freeze_for_move(
    v: &Vectors,
    cut: &str,
) -> (prefrontal_core_store::agent_move::MoveHeader, Value) {
    use prefrontal_core_store::agent_move::PrepareSource;

    let agent = v.head();
    let conn =
        rusqlite::Connection::open(v.head_route.route_origin_path.join("store.sqlite")).unwrap();
    let (harness, session): (String, String) = conn
        .query_row(
            "SELECT residence_harness, json_extract(residence_address_json, '$.session') FROM agent_residence WHERE agent_id=?1",
            rusqlite::params![agent],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    conn.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES(?1,'runner',?2,?3,?4,'{}','{}','plan',1,1,1)",
        rusqlite::params![
            agent,
            harness,
            session,
            v.head_route.route_origin_path.to_string_lossy()
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES(?1,'held_here',1,1)",
        rusqlite::params![agent],
    )
    .unwrap();
    drop(conn);

    let refs = json!([{"ref_kind": "agent", "ref": agent}]);
    let request = json!({"cutId": cut, "refs": refs});
    let now = crate::now_ms() as i64;
    let PrepareSource::Frozen(header) = v
        .state
        .store
        .begin_agent_move(&agent, cut, &refs, &request, now)
        .unwrap()
    else {
        panic!("expected the Fonso to freeze for its move");
    };
    (*header, request)
}

/// Move a frozen cut through prepare and export so a release can commit.
fn export_frozen_for_move(
    v: &Vectors,
    header: &prefrontal_core_store::agent_move::MoveHeader,
    request: &Value,
) {
    use prefrontal_core_store::agent_move::MovePrepareCheckpoint;

    let members: Vec<_> = v
        .state
        .store
        .agent_move_snapshot(header)
        .unwrap()
        .unwrap()
        .records
        .into_iter()
        .map(|record| {
            (
                record.table,
                record.key,
                format!("{:x}", Sha256::digest(&record.json)),
            )
        })
        .collect();
    let reply = json!({});
    assert!(v
        .state
        .store
        .save_move_prepare_checkpoint(
            header,
            &MovePrepareCheckpoint {
                spool_name: None,
                len: 0,
                digest: None,
                reply: reply.clone(),
            },
            &members,
        )
        .unwrap());
    assert!(v
        .state
        .store
        .finish_move_prepare(header, request)
        .unwrap()
        .is_some());
    assert!(v
        .state
        .store
        .finish_move_export(
            &header.cut_id,
            request,
            &reply,
            "prefrontal",
            crate::now_ms() as i64,
        )
        .unwrap());
}

/// Release an exported move cut to another computer (by its box id).
fn release_moved_from(
    v: &Vectors,
    header: &prefrontal_core_store::agent_move::MoveHeader,
    holder_box: &str,
) {
    use prefrontal_core_store::agent_move::{MoveRelease, MoveReleaseTarget};

    let release = json!({
        "cutId": header.cut_id,
        "refs": [{"ref_kind": "agent", "ref": header.agent_id}],
        "holder": "other-computer",
        "holderBox": holder_box,
    });
    let reply = json!({"enforced": true});
    // Confirm scope removal as `agent_data.release` does after the daemon's
    // scope owner acknowledges it, so the store's release can commit.
    if let Some(stamp) = v
        .state
        .store
        .unconfirmed_move_scope_removal(&header.cut_id)
        .unwrap()
    {
        v.state
            .store
            .confirm_move_scope_removal(&header.cut_id, &stamp)
            .unwrap();
    }
    assert!(matches!(
        v.state
            .store
            .release_agent_move(
                &header.cut_id,
                MoveReleaseTarget::Holder(Some(holder_box)),
                &release,
                &reply,
                crate::now_ms() as i64,
            )
            .unwrap(),
        MoveRelease::Committed(_)
    ));
}

#[tokio::test]
async fn review_vectors_match_real_replies() {
    let (handler, head_route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head = match state
        .store
        .resolve_live_agent_id_by_session_id(&head_route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("fixture head did not resolve: {other:?}"),
    };
    let root = head_route.route_origin_path.clone();
    let scratch = prefrontal_core_store::ScratchDir::new("review-vectors");
    let mut v = Vectors {
        phone: phone(&head_route),
        head_route,
        state: Arc::clone(&state),
        handler: handler.clone(),
        replacements: Vec::new(),
        from: crate::now_ms() as i64,
    };
    v.name(&head, "<head-agent-id>");
    v.name_path(&root, "<project-root>");
    v.name_path(scratch.path(), "<scratch>");
    let computer = prefrontal_core_module::reviews::local_computer(&state.store).unwrap();
    v.name(&format!("\"{computer}\""), "\"<computer>\"");
    let plan = root.join("plan.md").to_string_lossy().into_owned();
    let mut files: Vec<(&str, Value)> = Vec::new();

    // A review the user opens with one note of each kind, and a repeat send.
    let create = json!({"agent": head, "sendId": "send-open-1",
        "subject": {"kind": "file", "path": plan, "sha256": SHA_1}, "notes": three_notes()});
    let opened = v.op("review.create", create.clone()).await;
    let review = v.newest_review();
    v.name(&review, "<review-1>");
    let repeat = v.op("review.create", create.clone()).await;
    assert_eq!(repeat["reply"]["replayed"], true);
    assert_eq!(repeat["reply"]["review"]["id"], json!(review));
    files.push((
        "open-with-three-notes.json",
        json!({"open": opened, "repeat": repeat,
               "agentMessage": v.agent_message(&format!("review:{review}:round:1"))}),
    ));

    // The agent answers a note; the apps read it on the watch, resuming from
    // the opening round's cursor.
    let reply = v
        .tool(json!({"action": "reply", "review": review, "note": "n2", "text": "Three is the minimum we need."}))
        .await;
    let watch = v
        .op(
            "review.watch",
            json!({"review": review, "cursor": format!("{review}:1")}),
        )
        .await;
    assert_eq!(watch["reply"]["events"][0]["kind"], "reply");
    files.push(("agent-reply.json", json!({"reply": reply, "watch": watch})));

    // A state set and cleared.
    let set = v
        .op(
            "review.set_state",
            json!({"review": review, "note": "n3", "state": "wont_fix",
            "reason": "The spelling is a quoted name.", "sendId": "send-state-1"}),
        )
        .await;
    let cleared = v
        .op(
            "review.set_state",
            json!({"review": review, "note": "n3", "state": "open", "sendId": "send-state-2"}),
        )
        .await;
    let messages: Vec<String> = state
        .store
        .review_events(&review, 0, 100)
        .unwrap()
        .iter()
        .filter(|event| event.kind == "state")
        .map(|event| v.agent_message(&format!("review:{review}:state:{}", event.seq)))
        .collect();
    files.push((
        "state-set-and-cleared.json",
        json!({"set": set, "cleared": cleared, "agentMessages": messages}),
    ));

    // A second round on a new version.
    let second = v
        .op(
            "review.round",
            json!({"review": review, "version": SHA_2, "sendId": "send-round-2",
            "notes": [{"clientNoteId": "c4", "kind": "comment", "text": "Clearer now."}]}),
        )
        .await;
    files.push((
        "second-round.json",
        json!({"round": second, "agentMessage": v.agent_message(&format!("review:{review}:round:2"))}),
    ));

    // List by path across both versions.
    let other = v
        .op("review.create", json!({"agent": head, "sendId": "send-open-2",
            "subject": {"kind": "file", "path": plan, "sha256": SHA_2},
            "notes": [{"clientNoteId": "c1", "kind": "question", "text": "Is this the final version?"}]}))
        .await;
    let review_2 = v.newest_review();
    v.name(&review_2, "<review-2>");
    let listed = v
        .op(
            "review.list",
            json!({"subject": {"kind": "file", "path": plan}}),
        )
        .await;
    files.push((
        "list-by-path.json",
        json!({"secondReview": other, "list": listed}),
    ));

    // A diff review and its first review.diff page.
    let repository = scratch.join("repo");
    let (base, head_commit) = fixture_repository(&repository);
    let repo = repository.to_string_lossy().into_owned();
    let diff = v
        .op("review.create", json!({"agent": head, "sendId": "send-diff-1",
            "subject": {"kind": "diff", "repository": repo, "base": base, "head": head_commit, "files": [
                {"path": format!("{repo}/c.md"), "confidence": "high", "reason": "New page, no code."},
                {"path": format!("{repo}/a.rs"), "confidence": "low", "reason": "Adds a call on the hot path."}]},
            "notes": [{"clientNoteId": "c1", "kind": "question", "text": "Why call b here?",
                "anchor": {"path": "a.rs", "side": "new", "startLine": 2, "endLine": 2, "exact": "    b();"}}]}))
        .await;
    let review_3 = v.newest_review();
    v.name(&review_3, "<review-3>");
    let snapshot = &diff["reply"]["review"]["rounds"][0]["snapshot"];
    v.name(
        snapshot["artifactId"].as_str().unwrap(),
        "<diff-snapshot-artifact>",
    );
    // The serialized diff includes the temporary repository path, so both
    // its digest and byte length vary with that path on each machine.
    v.name(
        &format!("\"sha256\": {}", snapshot["sha256"]),
        "\"sha256\": \"<diff-snapshot-sha256>\"",
    );
    v.name(
        &format!("\"sizeBytes\": {}", snapshot["sizeBytes"]),
        "\"sizeBytes\": \"<diff-snapshot-size>\"",
    );
    let page = v
        .op("review.diff", json!({"review": review_3, "round": 1}))
        .await;
    files.push((
        "diff-review.json",
        json!({"create": diff, "firstPage": page,
               "agentMessage": v.agent_message(&format!("review:{review_3}:round:1"))}),
    ));

    // A review request filed as an ask, answered with notes.
    std::fs::write(
        root.join("design.md"),
        "# Design\n\nWe ship in three phases.\n",
    )
    .unwrap();
    let request = v
        .tool(
            json!({"action": "request", "text": "Is the design ready to build?",
            "subject": {"kind": "file", "path": root.join("design.md")}}),
        )
        .await;
    let review_4 = request["result"]["review"].as_str().unwrap().to_string();
    let ask_id = request["result"]["ask"].as_str().unwrap().to_string();
    v.name(&review_4, "<review-4>");
    let asked =
        crate::dispatch::dispatch("ask.get", json!({"requestID": ask_id}), &state.store, None)
            .unwrap();
    assert_eq!(asked["review"], json!(review_4));
    let mut answer = json!({"requestID": ask_id, "answer": "Request changes",
        "reviewRound": {"notes": [
            {"clientNoteId": "c1", "kind": "change", "replacement": "two",
             "anchor": {"exact": "three", "prefix": "ship in ", "suffix": " phases", "start": 22, "end": 27,
                        "startLine": 3, "endLine": 3}},
            {"clientNoteId": "c2", "kind": "comment", "text": "Otherwise fine."}]}});
    let request_params = answer.clone();
    crate::stamp_ask_answer_caller_identity(&mut answer, Some(&v.phone));
    prefrontal_core_module::reviews::answer_round_notes(&state.store, &answer).unwrap();
    let answered =
        crate::dispatch::dispatch("ask.persist_answer", answer, &state.store, None).unwrap();
    let review_record = state.store.review_get(&review_4).unwrap().unwrap();
    assert_eq!(
        review_record.rounds[0].snapshot,
        review_record.rounds[1].snapshot
    );
    files.push((
        "review-request-answered.json",
        json!({
            "request": request,
            "ask": {"requestID": asked["requestID"], "question": asked["question"],
                    "options": asked["options"], "defaultDecision": asked["defaultDecision"],
                    "review": asked["review"]},
            "answer": {"request": {"method": "ask.persist_answer", "params": request_params},
                       "reply": {"ok": answered["ok"], "alreadyAnswered": answered["alreadyAnswered"],
                                 "answer": answered["request"]["answer"], "review": answered["review"],
                                 "reviewRound": answered["reviewRound"], "clientNoteIds": answered["clientNoteIds"]}},
            "agentAnswer": prefrontal_core_module::reviews::answer_message(&state.store, &review_record, "Request changes"),
        }),
    ));

    // Each refusal.
    let missing = root.join("missing.md");
    let refusals = json!({
        "review_not_found": v.tool(json!({"action": "read", "review": "rv_none"})).await,
        "note_not_found": v.tool(json!({"action": "reply", "review": review, "note": "n99", "text": "?"})).await,
        "reason_required": v.tool(json!({"action": "reply", "review": review, "note": "n1", "state": "wont_fix"})).await,
        "invalid_state": v.tool(json!({"action": "reply", "review": review, "note": "n1", "state": "closed"})).await,
        "too_large": v.tool(json!({"action": "reply", "review": review, "note": "n1", "text": "x".repeat(8193)})).await,
        "invalid_subject": v.tool(json!({"action": "request", "text": "Check", "subject": {"kind": "file", "path": "plan.md"}})).await,
        "file_unreadable": v.tool(json!({"action": "request", "text": "Check", "subject": {"kind": "file", "path": missing}})).await,
        "diff_range_unknown": v.tool(json!({"action": "request", "text": "Check",
            "subject": {"kind": "diff", "base": "no-such-ref", "head": "HEAD", "files": []}})).await,
        "invalid_default": v.tool(json!({"action": "request", "text": "Check", "options": ["Yes", "No"],
            "default_decision": "Maybe", "subject": {"kind": "file", "path": root.join("design.md")}})).await,
        "app_too_large": v.op("review.respond", json!({"review": review, "note": "n1",
            "text": "y".repeat(8193), "sendId": "send-big"})).await,
        "send_id_conflict": v.op("review.respond", json!({"review": review, "note": "n1",
            "text": "Different text.", "sendId": "send-state-1"})).await,
    });
    // The too-large samples carry thousands of filler bytes; keep their
    // shape, not their bulk.
    let mut refusals = refusals;
    for key in ["too_large", "app_too_large"] {
        let sample = refusals[key].as_object_mut().unwrap();
        for pointer in ["/arguments/text", "/request/params/text"] {
            let mut whole = Value::Object(sample.clone());
            if let Some(text) = whole.pointer_mut(pointer) {
                *text = json!("<8193 bytes>");
                *sample = whole.as_object().unwrap().clone();
            }
        }
    }
    let not_party = {
        // A second head that is not party to the review.
        state
            .store
            .register_inbox_test_head("head-outsider", "opencode", "ses-outsider")
            .unwrap();
        let route = RouteContext {
            session: "ses-outsider".into(),
            ..v.head_route.clone()
        };
        let call = ToolCallEnvelope {
            name: "review".into(),
            arguments: json!({"action": "read", "review": review}),
            ..ToolCallEnvelope::default()
        };
        json!({"tool": "review", "arguments": call.arguments,
               "caller": "another head",
               "outcome": tool_value(crate::handle_review_tool_call(&state, &route, &call).await)})
    };
    let mut refusals = refusals;
    refusals["not_party"] = not_party;
    let operator_only = outcome_value(
        crate::dispatch_review_op(
            &state,
            crate::operations::Op::ReviewGet,
            json!({"review": review}),
            Some(&v.head_route),
        )
        .await,
    );
    refusals["operator_route_required"] = json!({"request": {"method": "review.get", "params": {"review": review}},
        "route": "a head's own route", "outcome": operator_only});
    for (code, sample) in refusals.as_object().unwrap() {
        let error = sample
            .get("error")
            .or_else(|| sample.get("outcome").and_then(|o| o.get("error")))
            .unwrap_or_else(|| panic!("{code} was not refused: {sample}"));
        let served = error["code"].as_str().unwrap_or_default();
        let expected = code.strip_prefix("app_").unwrap_or(code);
        assert_eq!(served, expected, "{code}: {sample}");
    }
    files.push(("refusals.json", refusals));

    // Every way `review.watch` refuses a cursor, and the read that is not a
    // refusal. The cursor names its review, so a cursor that names another
    // review, one past the review's last event, a bare number from the earlier
    // format and text that is not a cursor at all are each refused with
    // `invalid_cursor` and their own `reason`; a cursor at the last event is
    // current and reads nothing more. The phone resets its cursor and reads
    // the whole review on any of these refusals.
    let last_event = state.store.review_last_event_seq(&review).unwrap();
    assert!(last_event > 0);
    let other_review_cursor = v.op("review.watch", json!({"review": review_2})).await["reply"]
        ["cursor"]
        .as_str()
        .unwrap()
        .to_string();
    let current_cursor = format!("{review}:{last_event}");
    let malformed = v
        .op(
            "review.watch",
            json!({"review": review, "cursor": "not-a-cursor"}),
        )
        .await;
    let other_review = v
        .op(
            "review.watch",
            json!({"review": review, "cursor": other_review_cursor}),
        )
        .await;
    let ahead = v
        .op(
            "review.watch",
            json!({"review": review, "cursor": format!("{review}:{}", last_event + 1000)}),
        )
        .await;
    let legacy = v
        .op(
            "review.watch",
            json!({"review": review, "cursor": last_event.to_string()}),
        )
        .await;
    let current = v
        .op(
            "review.watch",
            json!({"review": review, "cursor": current_cursor}),
        )
        .await;
    let file = "watch-cursor-refusals.json";
    for (key, sample, reason) in [
        ("ahead", &ahead, "ahead"),
        ("currentCursor", &current, ""),
        ("legacy", &legacy, "legacy"),
        ("malformed", &malformed, "malformed"),
        ("otherReview", &other_review, "other_review"),
    ] {
        let served = sample["error"]["detail"]["reason"]
            .as_str()
            .unwrap_or_default();
        assert_eq!(served, reason, "{file}: {key}: {sample}");
        if reason.is_empty() {
            assert!(sample["error"].is_null(), "{file}: {key}: {sample}");
            assert_eq!(sample["reply"]["events"], json!([]), "{file}: {key}");
        } else {
            assert_eq!(
                sample["error"]["code"], "invalid_cursor",
                "{file}: {key}: {sample}"
            );
        }
    }
    files.push((
        file,
        json!({"ahead": ahead, "currentCursor": current, "legacy": legacy,
                "malformed": malformed, "otherReview": other_review}),
    ));

    let mut document = b"# Design\nFirst phase.\n".to_vec();
    document.resize(
        prefrontal_core_module::attachments::ATTACHMENT_CHUNK_BYTES as usize,
        b' ',
    );
    let (artifact, sha) = v.attachment("ask_attachment_design", "text/markdown", &document, true);
    v.name(&artifact, "<artifact-1>");
    let created = v.op("review.create", json!({"sendId": "send-artifact-1",
        "subject": {"kind": "artifact", "artifact": artifact, "sha256": sha, "ask": "ask_attachment_design"},
        "notes": [{"clientNoteId": "a1", "kind": "question", "text": "How long does the first phase take?",
            "anchor": {"exact": "First phase.", "startLine": 2, "endLine": 2}}]})).await;
    assert!(created["error"].is_null(), "{created}");
    let artifact_review = created["reply"]["review"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    v.name(&artifact_review, "<artifact-review-1>");
    files.push((
        "artifact-create.json",
        json!({"create": created,
        "agentMessage": v.agent_message(&format!("review:{artifact_review}:round:1"))}),
    ));
    v.append(&artifact, document.len() as i64, b"\nSecond phase.\n");
    document.extend_from_slice(b"\nSecond phase.\n");
    let sha2 = format!("{:x}", Sha256::digest(&document));
    let second = v.op("review.round", json!({"review": artifact_review, "version": sha2,
        "sendId": "send-artifact-round-2", "notes": [{"clientNoteId": "a2", "kind": "comment", "text": "The second phase is clear."}]})).await;
    assert_eq!(second["reply"]["round"], 2, "{second}");
    files.push((
        "artifact-second-round.json",
        json!({"round": second,
        "agentMessage": v.agent_message(&format!("review:{artifact_review}:round:2"))}),
    ));
    v.associate("ask_attachment_design_again", &artifact, true, 2, None);
    let ambiguous = v
        .op(
            "review.create",
            json!({"sendId": "send-artifact-ambiguous",
        "subject": {"kind": "artifact", "artifact": artifact, "sha256": sha2}, "notes": []}),
        )
        .await;
    assert_eq!(ambiguous["error"]["code"], "ambiguous_attachment_ask");
    assert_eq!(ambiguous["error"]["message"], "This attachment is on several questions (ask_attachment_design_again, ask_attachment_design); name the one the notes are about with subject.ask.");
    files.push(("artifact-ambiguous-ask-refusal.json", ambiguous));
    let other = v
        .op(
            "review.create",
            json!({"sendId": "send-artifact-2",
                "subject": {"kind": "artifact", "artifact": artifact, "sha256": sha2, "ask": "ask_attachment_design_again"}, "notes": []}),
        )
        .await;
    let other_id = other["reply"]["review"]["id"].as_str().unwrap();
    v.name(other_id, "<artifact-review-2>");
    let list = v
        .op(
            "review.list",
            json!({"subject": {"kind": "artifact", "artifact": artifact}}),
        )
        .await;
    assert_eq!(list["reply"]["reviews"][0]["id"], other_id);
    assert_eq!(list["reply"]["reviews"].as_array().unwrap().len(), 2);
    assert!(list["reply"]["reviews"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["title"] == "Design notes.md"));
    assert_eq!(
        list["reply"]["reviews"][0]["subject"]["ask"],
        "ask_attachment_design_again"
    );
    assert_eq!(
        list["reply"]["reviews"][1]["subject"]["ask"],
        "ask_attachment_design"
    );
    files.push((
        "list-by-artifact.json",
        json!({"secondReview": other, "list": list}),
    ));
    let by_ask = v
        .op(
            "review.list",
            json!({"subject": {"kind": "artifact", "artifact": artifact, "ask": "ask_attachment_design"}}),
        )
        .await;
    let selected = by_ask["reply"]["reviews"].as_array().unwrap();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0]["id"], artifact_review);
    assert_eq!(selected[0]["subject"]["ask"], "ask_attachment_design");
    files.push(("list-by-artifact-ask.json", by_ask));
    files.push((
        "artifact-get.json",
        v.op("review.get", json!({"review": artifact_review})).await,
    ));
    let (image, image_sha) = v.attachment("ask_attachment_image", "image/png", b"png", true);
    v.name(&image, "<artifact-image>");
    let refusal = v
        .op(
            "review.create",
            json!({"sendId": "send-artifact-image",
        "subject": {"kind": "artifact", "artifact": image, "sha256": image_sha}, "notes": []}),
        )
        .await;
    assert_eq!(refusal["error"]["code"], "invalid_subject");
    assert_eq!(refusal["error"]["detail"]["mime"], "image/png");
    files.push(("artifact-non-text-refusal.json", refusal));

    files.push((
        "artifact-earlier-ask-revision.json",
        notes_on_replaced_attachment(&mut v).await,
    ));

    // `review.watch` resuming from the cursor just before a state change and
    // just before a new round, showing each event kind to the apps.
    let state_seq = state.store.review_last_event_seq(&review).unwrap();
    let state_set = v
        .op(
            "review.set_state",
            json!({"review": review, "note": "n1", "state": "done",
                   "sendId": "send-state-watch"}),
        )
        .await;
    let state_watch = v
        .op(
            "review.watch",
            json!({"review": review, "cursor": format!("{review}:{state_seq}")}),
        )
        .await;
    assert!(state_set["error"].is_null(), "{state_set}");
    assert_eq!(
        state_watch["reply"]["events"].as_array().unwrap().len(),
        1,
        "{state_watch}"
    );
    assert_eq!(
        state_watch["reply"]["events"][0]["kind"], "state",
        "{state_watch}"
    );
    files.push((
        "watch-state-event.json",
        json!({"set": state_set, "watch": state_watch}),
    ));

    let round_seq = state.store.review_last_event_seq(&review).unwrap();
    let round_add = v
        .op(
            "review.round",
            json!({"review": review, "version": SHA_2, "sendId": "send-watch-round",
                   "notes": [{"clientNoteId": "cw1", "kind": "comment",
                              "text": "Add a closing note to the checklist."}]}),
        )
        .await;
    let round_watch = v
        .op(
            "review.watch",
            json!({"review": review, "cursor": format!("{review}:{round_seq}")}),
        )
        .await;
    assert!(round_add["error"].is_null(), "{round_add}");
    assert_eq!(
        round_watch["reply"]["events"].as_array().unwrap().len(),
        1,
        "{round_watch}"
    );
    assert_eq!(
        round_watch["reply"]["events"][0]["kind"], "round",
        "{round_watch}"
    );
    files.push((
        "watch-round-event.json",
        json!({"round": round_add, "watch": round_watch}),
    ));

    // A notes-only `review.round` where the second note is over the text cap.
    let too_large_round = v
        .op(
            "review.round",
            json!({"review": review, "version": SHA_2, "sendId": "send-note-too-large",
            "notes": [
                {"clientNoteId": "big1", "kind": "comment", "text": "Keep the checklist short."},
                {"clientNoteId": "big2", "kind": "comment", "text": "x".repeat(8193)}
            ]}),
        )
        .await;
    assert_eq!(too_large_round["error"]["code"], "too_large");
    assert_eq!(
        too_large_round["error"]["detail"],
        json!({"field": "text", "limit": 8192, "part": "notes", "index": 1})
    );
    assert_eq!(
        too_large_round["error"]["message"],
        "text is 8193 bytes; the limit is 8192 bytes. Nothing was saved."
    );
    let mut too_large_round = too_large_round;
    too_large_round["request"]["params"]["notes"][1]["text"] = json!("<8193 bytes>");
    files.push(("note-too-large-refusal.json", too_large_round));

    // `review.round` on the old computer while its agent moves away and after
    // the move has released it. Each fixture is fresh so earlier samples do
    // not affect what release carries away.
    let mv = Vectors::new().await;
    let mhead = mv.head();
    let mroot = mv.head_route.route_origin_path.clone();
    let mopened = mv
        .op(
            "review.create",
            json!({"agent": mhead, "sendId": "move-open",
                   "subject": {"kind": "file", "path": mroot.join("plan.md"), "sha256": SHA_1},
                   "notes": [{"clientNoteId": "mc1", "kind": "comment", "text": "Keep this paragraph short."}]}),
        )
        .await;
    let mreview = mopened["reply"]["review"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    v.name(&mreview, "<review-1>");
    assert_eq!(
        mv.state
            .store
            .review_get(&mreview)
            .unwrap()
            .unwrap()
            .rounds
            .len(),
        1
    );

    let (mheader, mprepare) = freeze_for_move(&mv, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let moving_refusal = mv
        .op(
            "review.round",
            json!({"review": mreview, "version": SHA_1, "sendId": "round-while-moving",
                   "notes": [{"clientNoteId": "mm1", "kind": "comment",
                              "text": "A note sent while the Fonso is moving."}]}),
        )
        .await;
    assert_eq!(
        moving_refusal["error"]["code"], "agent_move_frozen",
        "{moving_refusal}"
    );
    assert_eq!(
        mv.state
            .store
            .review_get(&mreview)
            .unwrap()
            .unwrap()
            .rounds
            .len(),
        1,
        "the frozen round was not saved"
    );
    files.push(("moving-refusal.json", moving_refusal));

    export_frozen_for_move(&mv, &mheader, &mprepare);
    release_moved_from(&mv, &mheader, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    assert!(
        mv.state.store.review_get(&mreview).unwrap().is_none(),
        "a clean move removes the review from the old computer"
    );
    let moved_refusal = mv
        .op(
            "review.round",
            json!({"review": mreview, "version": SHA_1, "sendId": "round-after-move",
                   "notes": [{"clientNoteId": "mm2", "kind": "comment",
                              "text": "A note sent after the Fonso moved."}]}),
        )
        .await;
    assert_eq!(
        moved_refusal["error"]["code"], "review_not_found",
        "{moved_refusal}"
    );
    files.push(("moved-refusal.json", moved_refusal));

    // A second move where a review reply changed after export, so release
    // keeps the review's rows on the old computer.
    let mv_kept = Vectors::new().await;
    let mhead_kept = mv_kept.head();
    let mroot_kept = mv_kept.head_route.route_origin_path.clone();
    let mopened_kept = mv_kept
        .op(
            "review.create",
            json!({"agent": mhead_kept, "sendId": "move-kept-open",
                   "subject": {"kind": "file", "path": mroot_kept.join("plan.md"), "sha256": SHA_1},
                   "notes": [{"clientNoteId": "mk1", "kind": "comment", "text": "Keep this note on the old computer."}]}),
        )
        .await;
    let mreview_kept = mopened_kept["reply"]["review"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(mreview_kept, mreview);
    v.name(&mreview_kept, "<review-1>");
    let replied = mv_kept
        .tool(
            json!({"action": "reply", "review": mreview_kept, "note": "n1",
                   "text": "The agent answered before the move."}),
        )
        .await;
    assert!(replied["error"].is_null(), "{replied}");
    let (kept_header, kept_prepare) = freeze_for_move(&mv_kept, "cccccccccccccccccccccccccccccccc");
    export_frozen_for_move(&mv_kept, &kept_header, &kept_prepare);
    rusqlite::Connection::open(mroot_kept.join("store.sqlite"))
        .unwrap()
        .execute(
            "UPDATE review_reply SET text='Changed on the old computer after export' WHERE review_id=?1 AND reply_id='r1'",
            rusqlite::params![mreview_kept],
        )
        .unwrap();
    release_moved_from(&mv_kept, &kept_header, "dddddddddddddddddddddddddddddddd");
    assert!(
        mv_kept
            .state
            .store
            .review_get(&mreview_kept)
            .unwrap()
            .is_some(),
        "the changed rows kept a copy of the review on the old computer"
    );
    let kept_rounds_before = mv_kept
        .state
        .store
        .review_get(&mreview_kept)
        .unwrap()
        .unwrap()
        .rounds
        .len();
    let kept_refusal = mv_kept
        .op(
            "review.round",
            json!({"review": mreview_kept, "version": SHA_1, "sendId": "round-after-kept",
                   "notes": [{"clientNoteId": "mk2", "kind": "comment",
                              "text": "A note sent to the copy left on the old computer."}]}),
        )
        .await;
    assert_eq!(
        kept_refusal["error"]["code"], "agent_move_released",
        "{kept_refusal}"
    );
    assert_eq!(
        mv_kept
            .state
            .store
            .review_get(&mreview_kept)
            .unwrap()
            .unwrap()
            .rounds
            .len(),
        kept_rounds_before,
        "the released copy was not changed"
    );
    files.push(("moved-kept-refusal.json", kept_refusal));

    check_vectors(&v, &vector_root(), &files);
}

fn check_vectors(v: &Vectors, root_dir: &Path, files: &[(&str, Value)]) {
    let update = std::env::var_os("UPDATE_REVIEW_VECTORS").is_some();
    let mut sums = String::new();
    for (file, sample) in files {
        let bytes = v.normalized(sample);
        if update {
            std::fs::create_dir_all(root_dir).unwrap();
            std::fs::write(root_dir.join(file), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root_dir.join(file)).unwrap_or_default(),
            bytes,
            "served sample drifted: {file}; regenerate with UPDATE_REVIEW_VECTORS=1"
        );
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
    }
    if update {
        std::fs::write(root_dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root_dir.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
}

#[tokio::test]
async fn review_round_send_vectors_match_real_replies() {
    let mut v = Vectors::new().await;
    let head = v.head();
    let root = v.head_route.route_origin_path.clone();
    let computer = prefrontal_core_module::reviews::local_computer(&v.state.store).unwrap();
    v.name(&head, "<head-agent-id>");
    v.name_path(&root, "<project-root>");
    v.name(&format!("\"{computer}\""), "\"<computer>\"");
    let opened = v.op("review.create", json!({
        "agent": head, "sendId": "open",
        "subject": {"kind": "file", "path": root.join("plan.md"), "sha256": SHA_1},
        "notes": [{"clientNoteId": "c1", "kind": "question", "text": "What is the first step?"}],
    })).await;
    let review = opened["reply"]["review"]["id"].as_str().unwrap();
    v.name(review, "<review-id>");

    let notes = v.op("review.round", json!({
        "review": review, "sendId": "notes-only", "version": SHA_2,
        "notes": [{"clientNoteId": "c2", "kind": "comment", "text": "Keep the checklist short."}],
    })).await;
    let replies = v
        .op(
            "review.round",
            json!({
                "review": review, "sendId": "replies-only",
                "replies": [{"note": "n1", "text": "I meant the first step after approval."}],
            }),
        )
        .await;
    let states = v
        .op(
            "review.round",
            json!({
                "review": review, "sendId": "states-only",
                "states": [{"note": "n2", "state": "done"}],
            }),
        )
        .await;
    let thread = v
        .op(
            "review.round",
            json!({
                "review": review, "sendId": "replies-and-states",
                "replies": [{"note": "n2", "text": "The first checklist item needs a link."}],
                "states": [{"note": "n2", "state": "open"}],
            }),
        )
        .await;

    let mixed = json!({
        "review": review, "sendId": "mixed", "version": SHA_2,
        "notes": [{"clientNoteId": "c3", "kind": "comment", "text": "Add a heading above the checklist."}],
        "replies": [{"note": "n1", "text": "Thanks for clarifying."}],
        "states": [{"note": "n1", "state": "done"},
                   {"note": "n2", "state": "wont_fix", "reason": "The link is in the introduction."}],
    });
    let sent = v.op("review.round", mixed.clone()).await;
    let repeat = v.op("review.round", mixed.clone()).await;
    let mut invalid_state = mixed.clone();
    invalid_state["sendId"] = json!("refused-state");
    invalid_state["states"][1]["state"] = json!("closed");
    let refused_state = v.op("review.round", invalid_state).await;
    let mut missing_note = mixed;
    missing_note["sendId"] = json!("refused-reply");
    missing_note["replies"][0]["note"] = json!("n99");
    let refused_reply = v.op("review.round", missing_note).await;

    assert_eq!(notes["reply"]["round"], 2);
    for sample in [&replies, &states, &thread] {
        assert!(sample["reply"].is_object());
        assert_eq!(sample["reply"]["round"], Value::Null);
    }
    assert_eq!(sent["reply"]["round"], 3);
    assert_eq!(repeat["reply"]["replayed"], true);
    assert_eq!(refused_state["error"]["code"], "invalid_state");
    assert_eq!(refused_reply["error"]["code"], "note_not_found");
    let files = [
        ("notes-only.json", notes),
        ("replies-only.json", replies),
        ("states-only.json", states),
        ("replies-and-states.json", thread),
        ("mixed.json", sent),
        ("repeat.json", repeat),
        ("refused-state.json", refused_state),
        ("refused-reply.json", refused_reply),
    ];
    let root = vector_root().with_file_name("reviews-round-send-v1");
    check_vectors(&v, &root, &files);
}

fn review_subject_artifact(v: &Vectors, ask: &str, title: &str, mime: &str) -> (String, Vec<u8>) {
    let pointers = v.state.store.ask_artifact_pointers(ask).unwrap();
    assert_eq!(
        pointers.len(),
        1,
        "the review subject must have an ask_artifact row"
    );
    let id = &pointers[0].artifact_id;
    let record = v.state.store.artifact(id).unwrap().unwrap();
    assert!(record.sealed);
    assert_eq!(record.kind, prefrontal_core_store::ArtifactKind::File);
    assert_eq!(record.title, title);
    assert_eq!(record.mime, mime);
    assert_eq!(v.state.store.ask_attachment_count(ask).unwrap(), 0);
    let request = v.state.store.get(ask).unwrap().unwrap();
    let projection = v.state.store.ask_wire_projection(&request).unwrap();
    let attachments = projection["attachments"].as_array().unwrap();
    assert_eq!(attachments.len(), 1);
    assert_eq!(attachments[0]["artifactId"], id.as_str());
    assert!(attachments[0].get("contentB64").is_none());
    let bytes = prefrontal_core_module::artifacts_v2::read_core_file(&v.state.store, id).unwrap();
    assert_eq!(record.byte_count, Some(bytes.len() as i64));
    (id.clone(), bytes)
}

#[tokio::test]
async fn review_request_and_round_attach_an_unregistered_file() {
    use sha2::Digest;

    let v = Vectors::new().await;
    let external = prefrontal_core_store::ScratchDir::new("unregistered-review-subject");
    let path = external.join("speech-media-module.md");
    assert!(!path.starts_with(&v.head_route.route_origin_path));
    let first = vec![b'a'; 23_367];
    std::fs::write(&path, &first).unwrap();
    let request = v
        .tool(json!({"action": "request", "text": "Ready?",
        "subject": {"kind": "file", "path": path},
        "options": ["Approve the design", "Request changes"],
        "default_decision": "Request changes"}))
        .await;
    let ask = request["result"]["ask"].as_str().unwrap();
    let review = request["result"]["review"].as_str().unwrap();
    let attached = || review_subject_artifact(&v, ask, "speech-media-module.md", "text/markdown").1;
    let first_artifact =
        review_subject_artifact(&v, ask, "speech-media-module.md", "text/markdown").0;
    assert_eq!(
        v.state
            .store
            .artifact(&first_artifact)
            .unwrap()
            .unwrap()
            .source_path
            .as_deref(),
        path.to_str()
    );
    assert_eq!(attached(), first);
    let second = b"# Revised subject\n";
    std::fs::write(&path, second).unwrap();
    let version = format!("{:x}", sha2::Sha256::digest(second));
    let round = v
        .tool(json!({"action": "round", "review": review, "version": version}))
        .await;
    assert_eq!(round["result"]["round"], 2, "{round}");
    assert_eq!(attached(), second);
    let pointer = &v.state.store.ask_artifact_pointers(ask).unwrap()[0];
    assert_eq!(pointer.source_path.as_deref(), path.to_str());
    assert_ne!(
        review_subject_artifact(&v, ask, "speech-media-module.md", "text/markdown").0,
        first_artifact
    );

    for attachment in [
        json!(path),
        json!({"path": path, "title": "speech-media-module.md", "mime": "text/markdown"}),
    ] {
        let refused = crate::dispatch::dispatch(
            "ask.update_user_ask",
            json!({
                "requestID": ask, "askerSessionID": v.head_route.session, "attachments": [attachment]
            }),
            &v.state.store,
            None,
        );
        assert!(
            refused.is_err(),
            "unmaterialized attachment must be refused: {refused:?}"
        );
        assert_eq!(attached(), second);
    }

    let before = v.state.store.review_get(review).unwrap().unwrap();
    let large = vec![b'x'; 262_145];
    std::fs::write(&path, &large).unwrap();
    let version = format!("{:x}", sha2::Sha256::digest(&large));
    let refused = v
        .tool(json!({"action": "round", "review": review, "version": version}))
        .await;
    assert_eq!(
        refused["error"]["code"], "attachment_too_large",
        "{refused}"
    );
    assert_eq!(
        v.state
            .store
            .review_get(review)
            .unwrap()
            .unwrap()
            .rounds
            .len(),
        before.rounds.len()
    );
    assert_eq!(attached(), second);
}

#[tokio::test]
async fn review_request_attaches_a_git_ignored_file() {
    let v = Vectors::new().await;
    let root = &v.head_route.route_origin_path;
    fixture_repository(root);
    std::fs::write(
        root.join(".git/info/exclude"),
        ".cortexkit/internal-docs/\n",
    )
    .unwrap();
    let path = root.join(".cortexkit/internal-docs/designs/user-notices.md");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let bytes = b"# User notices\n\nA question carries its subject.\n";
    std::fs::write(&path, bytes).unwrap();
    let ignored = prefrontal_process::Command::new("git")
        .args(["check-ignore", "--quiet"])
        .arg(&path)
        .current_dir(root)
        .status()
        .unwrap();
    assert!(ignored.success());

    let request = v
        .tool(json!({"action": "request", "text": "Ready?",
        "subject": {"kind": "file", "path": path}}))
        .await;
    let ask = request["result"]["ask"].as_str().unwrap();
    assert_eq!(
        review_subject_artifact(&v, ask, "user-notices.md", "text/markdown").1,
        bytes
    );
}

#[tokio::test]
async fn review_request_file_mime_matches_artifact_inference() {
    let v = Vectors::new().await;
    let root = &v.head_route.route_origin_path;
    for (name, bytes, mime) in [
        ("source.rs", b"fn main() {}".as_slice(), "text/plain"),
        ("changes.patch", b"@@ patch".as_slice(), "text/x-diff"),
        ("notes.unknown", b"notes".as_slice(), "text/plain"),
        (
            "binary.unknown",
            b"\0\xff".as_slice(),
            "application/octet-stream",
        ),
    ] {
        let path = root.join(name);
        std::fs::write(&path, bytes).unwrap();
        let request = v
            .tool(json!({"action": "request", "text": "Ready?",
            "subject": {"kind": "file", "path": path}}))
            .await;
        assert_eq!(
            review_subject_artifact(&v, request["result"]["ask"].as_str().unwrap(), name, mime).1,
            bytes
        );
    }
}

#[tokio::test]
async fn review_request_attaches_only_listed_diff_snapshot_hunks() {
    use prefrontal_core_module::artifacts_v2;

    let v = Vectors::new().await;
    let root = &v.head_route.route_origin_path;
    let (base, head) = fixture_repository(root);
    let request = v
        .tool(json!({"action": "request", "text": "Ready?",
        "subject": {"kind": "diff", "base": base, "head": head,
            "files": [{"path": root.join("a.rs"), "confidence": "high", "reason": ""},
                {"path": root.join("c.md"), "confidence": "high", "reason": ""}]} }))
        .await;
    assert!(request.get("result").is_some(), "{request}");
    let ask = request["result"]["ask"].as_str().unwrap();
    let review = v
        .state
        .store
        .review_get(request["result"]["review"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let snapshot = review.rounds[0].snapshot.as_ref().unwrap();
    let stored =
        artifacts_v2::read_core_file(&v.state.store, snapshot.artifact_id().unwrap()).unwrap();
    let stored: Value = serde_json::from_slice(&stored).unwrap();
    let file = stored["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["path"] == "a.rs")
        .unwrap();
    assert_eq!(
        file["hunks"],
        "@@ -1 +1,3 @@\n-fn a() {}\n+fn a() {\n+    b();\n+}"
    );
    let added = stored["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["path"] == "c.md")
        .unwrap();
    assert_eq!(added["hunks"], "@@ -0,0 +1 @@\n+# C");
    let (_, bytes) =
        review_subject_artifact(&v, ask, &format!("{base}..{head}.diff"), "text/x-diff");
    assert_eq!(
        String::from_utf8(bytes).unwrap(),
        format!(
            "diff --git a/a.rs b/a.rs\n--- a/a.rs\n+++ b/a.rs\n{}\ndiff --git a/c.md b/c.md\n--- /dev/null\n+++ b/c.md\n{}\n",
            file["hunks"].as_str().unwrap(), added["hunks"].as_str().unwrap()
        )
    );
}

#[tokio::test]
async fn review_request_refuses_over_limit_file_and_diff_attachments() {
    let v = Vectors::new().await;
    let root = &v.head_route.route_origin_path;
    let (_, base) = fixture_repository(root);
    let path = root.join("large.txt");
    std::fs::write(&path, "added line\n".repeat(30_000)).unwrap();
    for args in [
        vec!["add", "large.txt"],
        vec![
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.com",
            "commit",
            "-q",
            "-m",
            "large",
        ],
    ] {
        assert!(prefrontal_process::Command::new("git")
            .args(args)
            .current_dir(root)
            .status()
            .unwrap()
            .success());
    }
    for subject in [
        json!({"kind": "file", "path": path}),
        json!({"kind": "diff", "base": base, "head": "HEAD", "files": [
            {"path": path, "confidence": "high", "reason": ""}]}),
    ] {
        let request = v
            .tool(json!({"action": "request", "text": "Ready?", "subject": subject}))
            .await;
        assert_eq!(
            request["error"]["code"], "attachment_too_large",
            "{request}"
        );
        assert!(v
            .state
            .store
            .review_list(&Default::default(), 10)
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn review_request_attachment_failure_discards_the_review() {
    use prefrontal_core_module::reviews::tool::{self, ReviewToolRoute, ToolOutcome};

    let v = Vectors::new().await;
    let root = &v.head_route.route_origin_path;
    let path = root.join("design.md");
    std::fs::write(&path, "# Design\n").unwrap();
    let outcome = tool::call(
        &v.state.store,
        &ReviewToolRoute {
            project_id: v
                .head_route
                .caller_project_from_stamp_or_unstamped_route()
                .project_id,
            session: &v.head_route.session,
            directory: root.to_str().unwrap(),
            worker_route: false,
            call_key: None,
        },
        &json!({"action": "request", "text": "Ready?", "subject": {"kind": "file", "path": path}}),
        crate::now_ms() as i64,
        || "rv_attachment_failure".into(),
    )
    .unwrap();
    let ToolOutcome::Request(mut prepared) = outcome else {
        panic!("not a request")
    };
    prepared.ask_params["attachments"][0]["contentB64"] = json!("not base64");
    let expected = crate::dispatch::record_review_request_ask(
        prepared.ask_params.clone(),
        &v.state.store,
        Some(root),
        prepared
            .review
            .file_path
            .as_deref()
            .map(std::path::Path::new),
        None,
        None,
    )
    .unwrap_err();
    let error = match crate::file_review_request(&v.state.store, root, None, *prepared) {
        Err(error) => error,
        Ok(_) => panic!("invalid attachment was filed"),
    };
    assert_eq!(error.code, expected.code);
    assert_eq!(error.message, expected.message);
    assert!(v
        .state
        .store
        .review_get("rv_attachment_failure")
        .unwrap()
        .is_none());
    assert!(v
        .state
        .store
        .get("ask_rv_attachment_failure")
        .unwrap()
        .is_none());
}

/// The process can end at any point of a request, and then nothing cleans up after it.
#[tokio::test]
async fn a_review_request_cut_off_at_its_question_leaves_no_review() {
    let v = Vectors::new().await;
    let path = v.head_route.route_origin_path.join("design.md");
    std::fs::write(&path, "# Design\n").unwrap();
    let arguments =
        json!({"action": "request", "text": "Ready?", "subject": {"kind": "file", "path": path}});
    let sql = |sql: &str| {
        v.state
            .store
            .with_board_write_for_test(|conn| conn.execute_batch(sql))
            .unwrap()
    };
    let reviews = || {
        let store = &v.state.store;
        store.review_list(&Default::default(), 10).unwrap().len()
    };
    sql("CREATE TRIGGER cut_off BEFORE INSERT ON ask_requests
           BEGIN SELECT RAISE(ABORT, 'cut off'); END;
         CREATE TRIGGER no_cleanup BEFORE DELETE ON review
           BEGIN SELECT RAISE(ABORT, 'cut off'); END;");
    let cut_off = v.keyed_tool(arguments.clone(), Some("call-1")).await;
    assert!(cut_off["error"]["code"].is_string(), "{cut_off}");
    assert_eq!(reviews(), 0);

    sql("DROP TRIGGER cut_off; DROP TRIGGER no_cleanup;");
    let filed = v.keyed_tool(arguments, Some("call-1")).await;
    let ask = filed["result"]["ask"].as_str().unwrap();
    assert!(v.state.store.get(ask).unwrap().is_some(), "{filed}");
    assert_eq!(reviews(), 1);
}

#[tokio::test]
async fn a_repeated_review_request_keeps_one_review_and_one_ask() {
    use prefrontal_core_module::reviews::tool::{self, ReviewToolRoute, ToolOutcome};

    let v = Vectors::new().await;
    let root = &v.head_route.route_origin_path;
    let path = root.join("design.md");
    let bytes = b"# Design\n";
    std::fs::write(&path, bytes).unwrap();
    let arguments =
        json!({"action": "request", "text": "Ready?", "subject": {"kind": "file", "path": path}});
    let reviews = || {
        v.state
            .store
            .review_list(&Default::default(), 10)
            .unwrap()
            .len()
    };

    let first = v.keyed_tool(arguments.clone(), Some("call-1")).await;
    assert!(first["result"]["ask"].is_string(), "{first}");
    // The repeat answers from what was filed, not from the file as it is now.
    std::fs::remove_file(&path).unwrap();
    let again = v.keyed_tool(arguments.clone(), Some("call-1")).await;
    assert_eq!(again["result"], first["result"], "{again}");
    assert_eq!(reviews(), 1);

    // Core stopped after writing the review and before filing its ask.
    std::fs::write(&path, bytes).unwrap();
    let outcome = tool::call(
        &v.state.store,
        &ReviewToolRoute {
            project_id: v
                .head_route
                .caller_project_from_stamp_or_unstamped_route()
                .project_id,
            session: &v.head_route.session,
            directory: root.to_str().unwrap(),
            worker_route: false,
            call_key: Some("call-2"),
        },
        &arguments,
        crate::now_ms() as i64,
        || "rv_half_filed".into(),
    )
    .unwrap();
    let ToolOutcome::Request(prepared) = outcome else {
        panic!("not a request")
    };
    v.state
        .store
        .review_create(&prepared.review)
        .unwrap()
        .unwrap();
    std::fs::write(&path, "# Changed since\n").unwrap();
    let resumed = v.keyed_tool(arguments, Some("call-2")).await;
    assert_eq!(
        resumed["result"],
        json!({"review": "rv_half_filed", "ask": "ask_rv_half_filed"}),
        "{resumed}"
    );
    assert_eq!(
        review_subject_artifact(&v, "ask_rv_half_filed", "design.md", "text/markdown").1,
        bytes
    );
    assert_eq!(reviews(), 2);
}

#[tokio::test]
async fn a_review_round_is_written_with_its_answer_or_not_at_all() {
    let (handler, head_route) = session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let operator = phone(&head_route);
    let root = head_route.route_origin_path.clone();
    std::fs::write(root.join("design.md"), "# Design\n").unwrap();
    let call = ToolCallEnvelope {
        name: "review".into(),
        arguments: json!({"action": "request", "text": "Ready?",
            "subject": {"kind": "file", "path": root.join("design.md")}}),
        ..ToolCallEnvelope::default()
    };
    let filed = tool_value(crate::handle_review_tool_call(&state, &head_route, &call).await);
    let review = filed["result"]["review"].as_str().unwrap().to_string();
    let ask = filed["result"]["ask"].as_str().unwrap().to_string();
    let answer = |text: &str, notes: Value| {
        let mut params = json!({"requestID": ask, "answer": text, "reviewRound": {"notes": notes}});
        crate::stamp_ask_answer_caller_identity(&mut params, Some(&operator));
        params
    };
    // A round from a route that is not the user's device is refused.
    let mut unstamped = answer("Approve", json!([]));
    crate::stamp_ask_answer_caller_identity(&mut unstamped, Some(&head_route));
    assert_eq!(
        prefrontal_core_module::reviews::answer_round_notes(&state.store, &unstamped)
            .unwrap_err()
            .code,
        "operator_route_required"
    );
    let notes = json!([{"clientNoteId": "c1", "kind": "comment", "text": "Looks right."}]);
    let first = crate::dispatch::dispatch(
        "ask.persist_answer",
        answer("Approve", notes.clone()),
        &state.store,
        None,
    )
    .unwrap();
    assert_eq!(first["ok"], true);
    assert_eq!(first["clientNoteIds"], json!({"c1": "n1"}));
    // The same answer again writes no second round and maps the same note.
    let again = crate::dispatch::dispatch(
        "ask.persist_answer",
        answer("Approve", notes),
        &state.store,
        None,
    )
    .unwrap();
    assert_eq!(again["alreadyAnswered"], true);
    assert_eq!(again["clientNoteIds"], json!({"c1": "n1"}));
    let stored = state.store.review_get(&review).unwrap().unwrap();
    assert_eq!(stored.rounds.len(), 2);
    assert_eq!(stored.answer_round, Some(2));
    assert_eq!(
        prefrontal_core_module::reviews::answer_message(&state.store, &stored, "Approve"),
        format!(
            "Verdict: Approve.\n\nReview {review} of [design.md]({}) (version {}, 1 notes)\n\n\
             [n1] Comment on the whole document:\nLooks right.\n\n\
             This session has no review tool yet, so you can't reply to these notes here. Act on them, then tell the user in chat what you changed.",
            root.join("design.md").display(),
            &stored.rounds[0].version[..12],
        )
    );
    // A round sent with the answer to an ask that has no review stores
    // neither the answer nor the round.
    let plain = crate::dispatch::record_review_request_ask(
        json!({"recipientKind": "user", "askerSessionID": head_route.session,
               "question": "Plain question?", "options": [{"label": "Yes"}, {"label": "No"}]}),
        &state.store,
        Some(&root),
        None,
        None,
        None,
    )
    .unwrap();
    let plain_id = plain["request"]["requestID"].as_str().unwrap().to_string();
    let mut params = json!({"requestID": plain_id, "answer": "Yes",
        "reviewRound": {"notes": [{"kind": "comment", "text": "x"}]}});
    crate::stamp_ask_answer_caller_identity(&mut params, Some(&operator));
    let refused =
        crate::dispatch::dispatch("ask.persist_answer", params, &state.store, None).unwrap_err();
    assert_eq!(refused.code, "review_not_found");
    let plain = crate::dispatch::dispatch(
        "ask.get",
        json!({"requestID": plain_id}),
        &state.store,
        None,
    )
    .unwrap();
    assert_eq!(plain["answer"], Value::Null);
}
