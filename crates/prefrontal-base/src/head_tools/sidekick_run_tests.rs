//! A sidekick session's codemode program calls come to core's relay: a tool
//! outside the run's catalog is refused before anything is sent, reads go on
//! under the session's own scope, and what they returned is recorded against
//! the task that ran the program.

use super::*;
use crate::head_tools::{CallFailure, Port};
use crate::BoxFuture;
use prefrontal_core_store::run_scope::NewOwnedRunScope;
use prefrontal_core_store::session_scope::NewSidekickScope;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;

const NOW: i64 = 1_000;

fn git_init(path: &Path) {
    let output = std::process::Command::new("git")
        .current_dir(path)
        .args(["init", "-q"])
        .env_remove("GIT_DIR")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
}

#[derive(Default)]
pub(crate) struct Provider {
    pub(crate) calls: Mutex<Vec<(String, RelayContext, Value)>>,
    pub(crate) answer: Mutex<Option<Value>>,
}

impl Port for Provider {
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.catalog(module, root, request)
    }
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.describe(module, root)
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        Box::pin(async { Ok(Box::new(()) as RouteLease) })
    }
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async { Ok(json!({"tools":[]})) })
    }
    fn call<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(async move {
            let frame: Value = serde_json::from_slice(&frame).unwrap();
            self.calls
                .lock()
                .unwrap()
                .push((module.to_owned(), context.clone(), frame));
            if let Some(answer) = self.answer.lock().unwrap().take() {
                return Ok(answer);
            }
            let reply =
                json!({"content":[{"type":"text","text":"1: alpha\n2: beta\n"}],"isError":false});
            Ok(json!({"outcome":"reply","replyJson":reply.to_string()}))
        })
    }
}

struct Fixture {
    _scratch: ScratchDir,
    checkout: tempfile::TempDir,
    store: Arc<AlfonsoCoreStore>,
    provider: Arc<Provider>,
    tools: Arc<HeadTools>,
    sidekick_ref: String,
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("sidekick-run-relay");
        let path = scratch.path().join("core.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                prefrontal_core::MODULE_ID,
                path.to_str().unwrap(),
            ))
            .unwrap(),
        );
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('m','local','local');
             INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
             VALUES ('agent_head','Head','t','head','project','m','opencode','{\"server\":\"srv\",\"session\":\"ses_head\",\"version\":1}',1,'live',1,1);",
        ).unwrap();
        store.reconcile_session_scopes(NOW, 99_999).unwrap();
        let head = store
            .session_scope_for_agent("agent_head")
            .unwrap()
            .unwrap();
        let checkout = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        std::fs::write(checkout.path().join("a.txt"), "alpha\nbeta\n").unwrap();
        git_init(checkout.path());
        let root = checkout.path().canonicalize().unwrap();
        let sidekick = store
            .register_sidekick_session_scope(
                &NewSidekickScope {
                    session: "sidekick-relay".into(),
                    request_id: "sk_relay".into(),
                    task_position: 2,
                    binding_root: root.to_string_lossy().into_owned(),
                    tools_json: r#"{"read":"aft","grep":"aft"}"#.into(),
                    parent_ref: Some(head.scope_ref.clone()),
                    expires_at_ms: Some(NOW + 600_000),
                },
                NOW,
            )
            .unwrap()
            .unwrap();
        let catalog = json!([
            {"tool":"git_history","module":prefrontal_core::MODULE_ID,"op":"git_history"},
            {"tool":"grep","module":prefrontal_core::MODULE_ID,"op":"grep"},
            {"tool":"read","module":prefrontal_core::MODULE_ID,"op":"read"},
            {"tool":"read_json","module":prefrontal_core::MODULE_ID,"op":"read_json"},
        ]);
        store
            .insert_owned_run_scope(&NewOwnedRunScope {
                run_id: "sidekick-run".into(),
                outer_call_key: None,
                owner: prefrontal_core_store::run_scope::RunScopeOwner::Head("agent_head".into()),
                invoking_ref: sidekick.scope_ref.clone(),
                invoking_epoch: sidekick.scope_epoch,
                expires_at_ms: NOW + 100_000,
                catalog_json: catalog.to_string(),
            })
            .unwrap();
        store.start_run_scope("sidekick-run").unwrap();
        let provider = Arc::new(Provider::default());
        let tools = Arc::new(HeadTools::with_port(
            Arc::clone(&store),
            Arc::clone(&provider) as Arc<dyn Port>,
        ));
        Self {
            _scratch: scratch,
            checkout,
            store,
            provider,
            tools,
            sidekick_ref: sidekick.scope_ref,
        }
    }

    async fn call(&self, name: &str, arguments: Value) -> Result<Value, ErrorBody> {
        self.tools
            .relay_sidekick_run_call("run:sidekick-run", 1, name, &arguments, &Value::Null, NOW)
            .await
    }
}

#[tokio::test]
async fn a_writing_tool_outside_the_run_catalog_is_refused_before_dispatch() {
    let f = Fixture::new();
    assert!(is_sidekick_run(&f.store, "run:sidekick-run"));
    let file = f.checkout.path().join("a.txt");
    for (name, arguments) in [
        (
            "write",
            json!({"filePath": file, "content": "overwritten\n"}),
        ),
        (
            "edit",
            json!({"filePath": file, "oldString": "alpha", "newString": "omega"}),
        ),
        ("bash", json!({"command": "rm a.txt"})),
    ] {
        let error = f.call(name, arguments).await.unwrap_err();
        assert_eq!(error.code, "tool_not_in_run_catalog", "{name}");
        assert!(error.message.contains("nothing was sent"), "{error:?}");
    }
    assert!(f.provider.calls.lock().unwrap().is_empty());
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "alpha\nbeta\n");
    assert!(f
        .store
        .sidekick_relay_reads("sk_relay", 2)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_read_goes_to_its_provider_under_the_session_scope_and_is_recorded_for_the_task() {
    let f = Fixture::new();
    let reply = f.call("read", json!({"filePath":"a.txt"})).await.unwrap();
    assert_eq!(reply["isError"], false);
    let calls = f.provider.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    let (module, context, frame) = &calls[0];
    assert_eq!(module, "aft");
    assert_eq!(context.session, "sidekick-relay");
    assert_eq!(
        context.harness,
        crate::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS
    );
    assert_eq!(
        Path::new(&context.project_root),
        f.checkout.path().canonicalize().unwrap()
    );
    let scope = context.scope.as_ref().unwrap();
    assert_eq!(scope["ref"], f.sidekick_ref.as_str());
    assert_eq!(scope["kind"], "worker");
    assert_eq!(
        frame,
        &json!({"name":"read","arguments":{"filePath":"a.txt"},"preset":"reader"})
    );
    let recorded = f.store.sidekick_relay_reads("sk_relay", 2).unwrap();
    assert_eq!(recorded.len(), 1);
    let reads: Vec<crate::sidekick::lanes::SourceRead> =
        serde_json::from_str(&recorded[0]).unwrap();
    assert_eq!(reads.len(), 1);
    assert_eq!(
        reads[0].path,
        f.checkout.path().canonicalize().unwrap().join("a.txt")
    );
    assert_eq!(reads[0].ranges, vec![(1, 1), (2, 2)]);
    // Another task of the same call has no reads of its own.
    assert!(f
        .store
        .sidekick_relay_reads("sk_relay", 1)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_providers_error_without_a_code_reaches_the_program_as_a_named_error() {
    let f = Fixture::new();
    for (structured, code) in [
        (json!({"code":"url_fetch_failed"}), "url_fetch_failed"),
        (json!({"code":"Not A Code"}), "tool_error"),
        (Value::Null, "tool_error"),
    ] {
        let mut body = json!({"content":[{"type":"text","text":"HTTP 403"}],"isError":true});
        if !structured.is_null() {
            body["structuredContent"] = structured;
        }
        *f.provider.answer.lock().unwrap() =
            Some(json!({"outcome":"reply","replyJson":body.to_string()}));
        let reply = f.call("read", json!({"filePath":"a.txt"})).await.unwrap();
        assert_eq!(reply["errorCode"], code);
        assert_eq!(reply["content"][0]["text"], "HTTP 403");
        let reply: cortexkit_role_tool_provider::result::ToolResult =
            serde_json::from_value(reply).unwrap();
        cortexkit_role_tool_provider::result::validate(&reply).unwrap();
    }
}

#[tokio::test]
async fn program_calls_stop_with_the_sidekick_task() {
    let f = Fixture::new();
    assert!(f
        .store
        .release_sidekick_session_scope("sidekick-relay", NOW + 1)
        .unwrap());
    let error = f
        .call("read", json!({"filePath":"a.txt"}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "run_not_live");
    assert!(f.provider.calls.lock().unwrap().is_empty());
    // A run at another epoch, or that is not a run at all, is never served.
    let f = Fixture::new();
    for (scope, epoch) in [
        ("run:sidekick-run", 2),
        ("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 1),
    ] {
        let error = f
            .tools
            .relay_sidekick_run_call(
                scope,
                epoch,
                "read",
                &json!({"filePath":"a.txt"}),
                &Value::Null,
                NOW,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "run_not_live", "{scope}");
    }
    assert!(!is_sidekick_run(
        &f.store,
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    ));
    assert!(f.provider.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_program_history_call_naming_another_checkout_is_refused_and_reads_nothing() {
    let f = Fixture::new();
    let other = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    std::fs::write(other.path().join("secret.txt"), "other checkout bytes\n").unwrap();
    git_init(other.path());
    let reply = f
        .call(
            "git_history",
            json!({"op":"show", "rev":"WORKTREE", "path": other.path().join("secret.txt")}),
        )
        .await
        .unwrap();
    assert_eq!(reply["isError"], true, "{reply}");
    let text = reply["content"][0]["text"].as_str().unwrap();
    assert!(!text.contains("other checkout bytes"), "{text}");
    assert!(text.contains("outside"), "{text}");
    assert!(f.provider.calls.lock().unwrap().is_empty());
    assert!(f
        .store
        .sidekick_relay_reads("sk_relay", 2)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_program_history_call_checks_the_major_before_reading() {
    use crate::forwarding_provider::local_catalog_tool;
    use cortexkit_role_tool_provider::call::{ToolMajorPin, VersionedSchemaPin};

    let f = Fixture::new();
    let tool = local_catalog_tool("git_history").unwrap();
    let major = tool.version.unwrap().major;
    let arguments = json!({"op":"show", "rev":"WORKTREE", "path":"a.txt"});
    for offered_major in [major, major + 1] {
        let wire =
            VersionedSchemaPin::Tp2(ToolMajorPin::new(&tool.name, "0".repeat(64), offered_major))
                .encode()
                .unwrap();
        let outcome = f
            .tools
            .relay_sidekick_run_call(
                "run:sidekick-run",
                1,
                &tool.name,
                &arguments,
                &json!(wire),
                NOW,
            )
            .await;
        if offered_major == major {
            assert_eq!(outcome.unwrap()["isError"], false);
        } else {
            let error = outcome.unwrap_err();
            assert_eq!(error.code, "tool_major_changed");
            assert_eq!(
                error.detail.unwrap(),
                json!({"tool":tool.name,"expected":wire,"current":tool.schema_pin().encode().unwrap()})
            );
        }
    }
}
