//! Programs of a session whose plan lets modules check its tool calls, and the
//! published samples of their open replies.

use super::applied_plan::RunCatalog;
use super::*;
use crate::fetch_plan::plan::plan_identity;
use crate::fetch_plan::step_transform::STEP_TRANSFORM_PROVIDES;
use crate::head_tools::{CallFailure, HeadTools, RouteLease};
use crate::persona::{revision::SourceRevisionPayload, tool_gate::CODEMODE_CAPABILITY};
use crate::routing_target::ROUTING_MODULE_ID;
use crate::BoxFuture;
use prefrontal_core_store::relay_record::RelayContext;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::{PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite};
use prefrontal_ground::program_step_hooks::CAPABILITY as ASKS_HOOKS;
use std::sync::atomic::AtomicBool;

/// The module that runs programs. In production that is `basal`; the other name
/// here shows that the open handler finds it by its capability.
const EXECUTOR: &str = "kestrel-programs";
/// A worker's grant to run programs is recorded for this module alone.
const WORKER_EXECUTOR: &str = "basal";
/// The module that checks tool calls. It serves a tool itself, too.
const RULES: &str = "kestrel-rules";
const FILES: &str = "kestrel-files";
const OFFERED: &[&str] = &["bash", "edit", "nest_sweep", "read", "write"];

/// Serves the catalogs of an executor, a file module and a rules module, and
/// counts what a program's start asks for.
struct Fleet {
    executor: &'static str,
    executor_asks: bool,
    requests: Mutex<Vec<String>>,
}

fn catalog_tool(name: &str, tags: &[&str], modes: &[&str]) -> Value {
    json!({"name":name,"description":"","capabilities":tags,"modes":modes,
        "input_schema":{"type":"object","properties":{"nest":{"type":"string"}},"required":["nest"]}})
}

impl crate::head_tools::Port for Fleet {
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        self.requests.lock().unwrap().push("modules".into());
        let entry = |id: &str, extra: &[&str]| {
            let mut provides = vec!["tool-provider/v1", "call-modes/v1", "worker-runs/v1"];
            provides.extend(extra);
            json!({"module_id":id,"ready":true,"capabilities":{"provides":provides}})
        };
        let asks: &[&str] = if self.executor_asks {
            &[ASKS_HOOKS]
        } else {
            &[]
        };
        let modules = vec![
            entry(FILES, &[]),
            entry(self.executor, asks),
            // Only the executor's own entry counts.
            json!({"module_id":RULES,"ready":true,"capabilities":{"provides":[
                STEP_TRANSFORM_PROVIDES, "nest-check/v1", ASKS_HOOKS
            ]}}),
        ];
        Box::pin(async { Ok(modules) })
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
        _: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.requests
            .lock()
            .unwrap()
            .push(format!("{module} {request}"));
        let both = &["classic", "codemode"];
        let tools = match module {
            FILES => vec![
                catalog_tool("read", &["code.read/v1"], both),
                catalog_tool("bash", &["shell.exec/v1"], both),
                catalog_tool("write", &["code.edit/v1"], both),
                catalog_tool("edit", &["code.edit/v1"], both),
                catalog_tool("nest_sweep", &["code.edit/v1"], &["codemode"]),
            ],
            EXECUTOR | WORKER_EXECUTOR => vec![catalog_tool(
                "codemode",
                &[CODEMODE_CAPABILITY],
                &["classic"],
            )],
            _ => panic!("unexpected module: {module}"),
        };
        Box::pin(async move { Ok(json!({"tools":tools})) })
    }

    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        _: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.requests
            .lock()
            .unwrap()
            .push(format!("{module} describe"));
        // A provider with removal notices is read by the executor itself, which
        // keeps its catalog out of these replies.
        Box::pin(async {
            Ok(json!({"capabilities":[cortexkit_role_tool_provider::CATALOG_REMOVED]}))
        })
    }

    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        panic!("a program's catalog is read under its invoking scope")
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        panic!("the fleet only serves catalogs")
    }

    fn call<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
        _: Vec<u8>,
        _: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        panic!("the fleet only serves catalogs")
    }
}

fn fleet(f: &Fixture, executor_asks: bool) -> (RunCatalog, Arc<Fleet>) {
    fleet_of(f, EXECUTOR, executor_asks)
}

fn fleet_of(f: &Fixture, executor: &'static str, executor_asks: bool) -> (RunCatalog, Arc<Fleet>) {
    let fleet = Arc::new(Fleet {
        executor,
        executor_asks,
        requests: Mutex::default(),
    });
    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        fleet.clone(),
    )));
    (catalog, fleet)
}

fn session_plan(preset: &str) -> Value {
    plan_of(EXECUTOR, preset)
}

fn plan_of(executor: &str, preset: &str) -> Value {
    json!({
        "tool_items":[
            {"provider":FILES,"preset":preset,"params":{}},
            {"provider":executor,"params":{"capabilities":[CODEMODE_CAPABILITY]}}
        ],
        "composition":{"providers":[
            {"provider":FILES,"tools":[
                {"name":"read"},{"name":"bash"},{"name":"write"},{"name":"edit"}
            ]},
            {"provider":executor,"tools":[
                {"name":"codemode","capabilities":[CODEMODE_CAPABILITY]}
            ]}
        ]}
    })
}

fn with_hooks(mut plan: Value, preset: &str, subscriptions: Value) -> Value {
    plan["step_transform_items"] = json!([{"provider":RULES,"preset":preset,
        "params":{"nests":"guarded"},"subscriptions":subscriptions}]);
    plan
}

fn user_hook() -> Value {
    json!({"hook":"pre_user","ops":["prepend"],"on_unavailable":"pass","budget_ms":500})
}

fn check_of(tools: &[&str]) -> Value {
    json!({"hook":"pre_tool","phase":"validate","tools":tools,"ops":[],
        "on_unavailable":"refuse","budget_ms":800})
}

fn checked_plan() -> Value {
    with_hooks(
        session_plan("head"),
        "head",
        json!([user_hook(), check_of(&["bash", "write", "edit"])]),
    )
}

fn record_head_plan(f: &Fixture, plan: &Value) {
    f.store
        .record_rechecked_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "replaceable-head-runner".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: PROJECT_ROOT.into(),
                model: json!({}),
                plan: plan.clone(),
                plan_identity: plan_identity(plan).unwrap(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
            None,
            None,
        )
        .unwrap();
}

async fn head_open(plan: &Value, executor_asks: bool) -> (Fixture, Value) {
    let f = Fixture::new();
    record_head_plan(&f, plan);
    let (catalog, _) = fleet(&f, executor_asks);
    let reply = f.open_on(&catalog, f.request()).await.unwrap();
    (f, reply)
}

fn offered(reply: &Value) -> Vec<&str> {
    reply["catalog"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["tool"].as_str().unwrap())
        .collect()
}

fn omitted(reply: &Value) -> Vec<(&str, &str)> {
    reply["omitted_tools"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|tool| {
            assert_eq!(tool["module"], FILES);
            (
                tool["tool"].as_str().unwrap(),
                tool["code"].as_str().unwrap(),
            )
        })
        .collect()
}

fn message<'a>(reply: &'a Value, tool: &str) -> &'a str {
    reply["omitted_tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|omitted| omitted["tool"] == tool)
        .unwrap()["message"]
        .as_str()
        .unwrap()
}

/// The modules that the executor may reach with the run's scope.
fn reachable(f: &Fixture) -> Vec<String> {
    let calls = f.port.calls.lock().unwrap();
    let RunScopeChange::Open(record) = calls.last().unwrap() else {
        panic!("expected an open");
    };
    record.carriers[0].targets.clone().unwrap()
}

fn check_sample(name: &str, reply: &Value) {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/codemode-run-scope-step-hooks-v1");
    let bytes = format!("{}\n", serde_json::to_string_pretty(reply).unwrap());
    if let Some(target) = std::env::var_os("CODEMODE_RUN_SCOPE_CAPTURE_DIR") {
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(Path::new(&target).join(name), bytes).unwrap();
        return;
    }
    use sha2::{Digest, Sha256};
    let sum = format!("{:x}  {name}", Sha256::digest(&bytes));
    let sums = std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap();
    assert_eq!(
        std::fs::read_to_string(folder.join(name)).unwrap(),
        bytes,
        "{name}"
    );
    assert!(sums.lines().any(|line| line == sum), "{name}");
}

#[tokio::test]
async fn an_executor_that_asks_the_hooks_gets_them_and_every_tool() {
    let plan = checked_plan();
    let (f, reply) = head_open(&plan, true).await;
    assert_eq!(offered(&reply), OFFERED);
    assert!(reply.get("omitted_tools").is_none());
    assert_eq!(
        reply["step_hooks"],
        json!({
            "plan_id": plan_identity(&plan).unwrap(),
            "items":[{"provider":RULES,"preset":"head","params":{"nests":"guarded"},
                "subscriptions":[check_of(&["bash", "write", "edit"])]}],
            "user_grants":[]
        })
    );
    // The executor can reach the module that checks, and the program gets no
    // tool of it.
    assert_eq!(reachable(&f), ["broca", ROUTING_MODULE_ID, FILES, RULES]);
    assert!(reply["catalog"]
        .as_array()
        .unwrap()
        .iter()
        .all(|tool| tool["module"] == FILES));
    check_sample("open-reply-fonso-checked.json", &reply);
}

#[tokio::test]
async fn an_executor_that_does_not_ask_the_hooks_loses_the_tools_they_protect() {
    let (f, reply) = head_open(&checked_plan(), false).await;
    assert_eq!(offered(&reply), ["nest_sweep", "read"]);
    assert!(reply.get("step_hooks").is_none());
    assert_eq!(
        omitted(&reply),
        ["bash", "edit", "write"].map(|tool| (tool, "step_hook_uncheckable"))
    );
    assert_eq!(message(&reply, "bash"), "bash isn't available in programs: a module checks this tool before each call, and code programs can't ask it yet. Call the tool directly.");
    assert_eq!(reachable(&f), ["broca", ROUTING_MODULE_ID, FILES]);
    check_sample("open-reply-fonso-unchecked.json", &reply);

    // A hook without a tool list covers all of them, also one that this Fonso
    // has only in programs.
    let everything =
        json!([{"hook":"post_tool","ops":[],"on_unavailable":"refuse","budget_ms":800}]);
    let (_, reply) = head_open(&with_hooks(session_plan("head"), "head", everything), false).await;
    assert!(offered(&reply).is_empty());
    assert_eq!(message(&reply, "nest_sweep"), "nest_sweep isn't available in programs: a module checks this tool before each call, and code programs can't ask it yet. This Fonso can't use it until then.");

    // One that may be missing protects nothing in a direct call either.
    let mut optional = check_of(&["bash"]);
    optional["on_unavailable"] = json!("pass");
    let (_, reply) = head_open(
        &with_hooks(session_plan("head"), "head", json!([optional])),
        false,
    )
    .await;
    assert_eq!(offered(&reply), OFFERED);
    assert!(reply.get("omitted_tools").is_none());
}

#[tokio::test]
async fn a_result_hook_comes_with_the_users_grant() {
    let mut plan = with_hooks(
        session_plan("head"),
        "head",
        json!([{"hook":"post_tool","tools":["bash"],"ops":["replace"],
            "on_unavailable":"refuse","budget_ms":900}]),
    );
    plan["user_grants"] = json!([{"module":RULES,"hook":"post_tool","tools":["bash"]}]);
    let (_, reply) = head_open(&plan, true).await;
    assert_eq!(offered(&reply), OFFERED);
    assert_eq!(reply["step_hooks"]["user_grants"], plan["user_grants"]);
    check_sample("open-reply-result-hook-with-grant.json", &reply);
}

#[tokio::test]
async fn hooks_of_several_modules_keep_the_plans_order() {
    let mut plan = session_plan("head");
    let mut mutate = check_of(&["bash"]);
    mutate["phase"] = json!("mutate");
    let items = json!([
        {"provider":RULES,"preset":"head","params":{"nests":"guarded"},
            "subscriptions":[mutate, check_of(&["bash"])]},
        {"provider":"kestrel-mask","preset":"head","params":{},
            "subscriptions":[{"hook":"post_tool","tools":["bash"],"ops":["replace"],
                "on_unavailable":"refuse","budget_ms":900}]}
    ]);
    plan["step_transform_items"] = items.clone();
    plan["user_grants"] = json!([{"module":"kestrel-mask","hook":"post_tool","tools":["bash"]}]);
    let (f, reply) = head_open(&plan, true).await;
    assert_eq!(offered(&reply), OFFERED);
    assert_eq!(reply["step_hooks"]["items"], items);
    assert_eq!(reply["step_hooks"]["user_grants"], plan["user_grants"]);
    assert_eq!(
        reachable(&f),
        ["broca", ROUTING_MODULE_ID, FILES, RULES, "kestrel-mask"]
    );
    check_sample("open-reply-two-providers.json", &reply);
}

#[tokio::test]
async fn a_tool_that_a_person_approves_is_never_offered() {
    let mut approval = check_of(&["bash", "nest_sweep"]);
    approval["phase"] = json!("approve");
    let mut optional = check_of(&["edit"]);
    optional["phase"] = json!("approve");
    optional["on_unavailable"] = json!("pass");
    let plan = with_hooks(
        session_plan("head"),
        "head",
        json!([approval, optional, check_of(&["write"])]),
    );
    let (_, reply) = head_open(&plan, true).await;
    assert_eq!(offered(&reply), ["read", "write"]);
    assert_eq!(
        omitted(&reply),
        ["bash", "edit", "nest_sweep"].map(|tool| (tool, "step_hook_approval"))
    );
    assert_eq!(message(&reply, "bash"), "bash isn't available in programs: a module asks you to approve this tool's calls, and code programs can't wait for that. Call the tool directly.");
    assert_eq!(message(&reply, "nest_sweep"), "nest_sweep isn't available in programs: a module asks you to approve this tool's calls, and code programs can't wait for that. This Fonso can't use it until then.");
    check_sample("open-reply-approval.json", &reply);

    let (_, reply) = head_open(&plan, false).await;
    assert_eq!(
        omitted(&reply),
        ["bash", "nest_sweep", "write"].map(|tool| (tool, "step_hook_uncheckable"))
    );
}

#[tokio::test]
async fn a_workers_programs_follow_the_hooks_of_its_own_plan() {
    let plan = with_hooks(
        plan_of(WORKER_EXECUTOR, "worker"),
        "worker",
        json!([check_of(&["bash", "write", "edit"])]),
    );
    for executor_asks in [true, false] {
        let f = Fixture::new();
        let worker = f.worker_scope("mason-task", "mason");
        f.grant_worker_plan("mason-task", &plan);
        let (catalog, _) = fleet_of(&f, WORKER_EXECUTOR, executor_asks);
        let reply = f
            .open_on(&catalog, f.worker_request(&worker))
            .await
            .unwrap();
        if executor_asks {
            assert_eq!(offered(&reply), ["bash", "edit", "read", "write"]);
            assert_eq!(
                reply["step_hooks"]["plan_id"],
                plan_identity(&plan).unwrap()
            );
            assert_eq!(reply["step_hooks"]["items"][0]["preset"], "worker");
            assert_eq!(reachable(&f), ["broca", ROUTING_MODULE_ID, FILES, RULES]);
            check_sample("open-reply-worker.json", &reply);
        } else {
            assert_eq!(offered(&reply), ["read"]);
            assert_eq!(omitted(&reply).len(), 3);
        }
    }
}

#[tokio::test]
async fn a_plan_without_tool_hooks_changes_nothing() {
    let plain = session_plan("head");
    let (f, reply) = head_open(&plain, true).await;
    assert_eq!(offered(&reply), OFFERED);
    assert!(reply.get("step_hooks").is_none() && reply.get("omitted_tools").is_none());
    assert_eq!(reachable(&f), ["broca", ROUTING_MODULE_ID, FILES]);
    let row = f.store.owned_run_scope("test-run").unwrap().unwrap();
    assert_eq!(row.program_hooks_json, None);
    check_sample("open-reply-no-hooks.json", &reply);

    let elsewhere = with_hooks(plain, "head", json!([user_hook()]));
    for executor_asks in [true, false] {
        let (_, other) = head_open(&elsewhere, executor_asks).await;
        assert_eq!(
            serde_json::to_vec(&other).unwrap(),
            serde_json::to_vec(&reply).unwrap()
        );
    }
}

/// A repeated open must not offer the tools without the hooks that check them,
/// and a new publication of the scope must still reach those modules.
#[tokio::test]
async fn hooks_and_left_out_tools_stay_with_the_run() {
    let mut approval = check_of(&["write"]);
    approval["phase"] = json!("approve");
    let plan = with_hooks(
        session_plan("head"),
        "head",
        json!([check_of(&["bash"]), approval]),
    );
    let (f, first) = head_open(&plan, true).await;
    assert!(first["step_hooks"].is_object() && first["omitted_tools"].is_array());
    record_head_plan(&f, &session_plan("head"));
    let (catalog, _) = fleet(&f, false);
    let again = f.open_on(&catalog, f.request()).await.unwrap();
    assert_eq!(
        serde_json::to_vec(&again).unwrap(),
        serde_json::to_vec(&first).unwrap()
    );
    let row = f.store.owned_run_scope("test-run").unwrap().unwrap();
    let record = f.port.run_record(&row).unwrap();
    assert!(record.carriers[0]
        .targets
        .as_ref()
        .unwrap()
        .iter()
        .any(|module| module == RULES));
    assert!(record.carriers.iter().all(|carrier| carrier.principal
        != Principal::Reserved {
            module_id: RULES.into()
        }));
}

#[tokio::test]
async fn hooks_add_no_request_to_a_start() {
    let mut seen = Vec::new();
    for plan in [session_plan("head"), checked_plan()] {
        let f = Fixture::new();
        record_head_plan(&f, &plan);
        let (catalog, fleet) = fleet(&f, true);
        f.open_on(&catalog, f.request()).await.unwrap();
        let mut requests = std::mem::take(&mut *fleet.requests.lock().unwrap());
        requests.sort();
        assert!(requests.contains(&"modules".to_owned()));
        seen.push(requests);
    }
    assert_eq!(seen[0], seen[1]);
}

fn require(f: &Fixture, capability: &str) {
    let payload = SourceRevisionPayload {
        schema: "persona-source-revision/v1".into(),
        role: "swe-head".into(),
        layers: Vec::new(),
        manifest: json!({"id":"kestrel-persona","capabilities":[
            {"capability":capability,"need":"mandatory","default_delivery":"direct"}
        ]}),
        extends: Vec::new(),
        skills: Vec::new(),
        catalog_pin: None,
    };
    let hash = payload.source_revision_hash();
    f.store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "operator".into(),
            actor_id: "operator".into(),
            selector: "agent:agent_head".into(),
            reason: "kestrel persona".into(),
            created_at: NOW,
            changes: vec![PersonaPointerWrite {
                target: "agent:agent_head".into(),
                role: payload.role.clone(),
                source_revision_hash: hash.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: hash,
                role: payload.role.clone(),
                payload_json: payload.canonical_json(),
                template_bundle_json: "{}".into(),
                created_at: NOW,
            }],
            renders: Vec::new(),
            fail_after_pointer_writes: None,
        })
        .unwrap();
}

#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);
struct Line<'a>(&'a mut String);
impl tracing::field::Visit for Line<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        *self.0 += &format!("{}={value:?} ", field.name());
    }
}
impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = String::new();
        event.record(&mut Line(&mut line));
        if line.contains("codemode_step_hooks_unknown") {
            self.0.lock().unwrap().push(line);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[tokio::test]
async fn an_unreadable_plan_costs_only_a_session_that_requires_checks() {
    let mut damaged = session_plan("head");
    damaged["step_transform_items"] = json!([{"provider":RULES}]);
    for plan in [None, Some(&damaged)] {
        for (capability, protected) in [
            (Some("kestrel-rules:nest_check/v1"), true),
            (Some("code.read/v1"), false),
            (Some("kestrel-rules:something_else/v1"), false),
            (None, false),
        ] {
            let f = Fixture::new();
            if let Some(plan) = plan {
                record_head_plan(&f, plan);
            }
            if let Some(capability) = capability {
                require(&f, capability);
            }
            let warnings = Warnings::default();
            let guard = tracing::subscriber::set_default(warnings.clone());
            // What the executor can do doesn't matter while nobody knows what
            // it would have to ask.
            let (catalog, _) = fleet(&f, true);
            let reply = f.open_on(&catalog, f.request()).await.unwrap();
            drop(guard);
            let warnings = warnings.0.lock().unwrap();
            let label = format!("{capability:?}, plan: {}", plan.is_some());
            assert!(reply.get("step_hooks").is_none(), "{label}");
            if protected {
                assert_eq!(offered(&reply), ["read"], "{label}");
                assert_eq!(
                    omitted(&reply),
                    ["bash", "edit", "nest_sweep", "write"]
                        .map(|tool| (tool, "step_hook_uncheckable")),
                    "{label}"
                );
                let [line] = warnings.as_slice() else {
                    panic!("{label}: {warnings:?}");
                };
                assert!(line.contains("ses_head"), "{line}");
                assert!(line.contains("cause="), "{line}");
                assert!(line.contains("its persona requires"), "{line}");
            } else {
                assert_eq!(offered(&reply), OFFERED, "{label}");
                assert!(reply.get("omitted_tools").is_none(), "{label}");
                assert!(warnings.is_empty(), "{label}: {warnings:?}");
            }
        }
    }
}

#[tokio::test]
async fn a_guide_is_told_which_tools_programs_lack() {
    let f = Fixture::new();
    record_head_plan(&f, &checked_plan());
    for executor_asks in [true, false] {
        let (catalog, _) = fleet(&f, executor_asks);
        let live = live_head_program_definitions(&f.store, &f.config, &catalog, "agent_head")
            .await
            .unwrap();
        let expected: BTreeMap<String, Gap> = if executor_asks {
            BTreeMap::new()
        } else {
            ["bash", "edit", "write"]
                .map(|tool| (tool.to_owned(), Gap::Uncheckable))
                .into()
        };
        assert_eq!(live.left_out, expected);
        assert_eq!(
            live.definitions
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            OFFERED
        );
    }
}
