use crate::fetch_plan::{plan, preflight, production};
use std::path::{Path, PathBuf};

const SAMPLE_AGENT: &str = "agent_0123456789abcdef";
const SAMPLE_NAME: &str = "STRIATUM-SAMPLE";
const SAMPLE_PROJECT: &str = "project_0123456789abcdef";
const SAMPLE_BATCH: &str = "83d9e5367d65f01d44f333a18e355da4cf347dcf";
const SAMPLE_TEST: &str =
    "runtime_tests::others::runner_head::fresh_start::broca::first_send_sample::write_broca_head_first_send_sample";

fn sample_describe() -> Value {
    // Broca 0.4.112's own `role.describe` reply, unchanged, so the sample's
    // plan carries only what a real Broca declares.
    serde_json::from_slice(include_bytes!(
        "../../../../../../test-vectors/broca-role-describe-0.4.112/role-describe-reply.json"
    ))
    .unwrap()
}

type PreflightCalls = Arc<Mutex<Vec<(String, String, Value)>>>;

struct SampleProviders {
    scope: crate::flow_relay::HeadScope,
    calls: PreflightCalls,
}

impl SampleProviders {
    fn port(&self, module: &str, transform: bool) -> production::SubcPreflightPort {
        let mut port = production::SubcPreflightPort::new("unused-sample-connection")
            .with_head_scope(self.scope.clone());
        let module = module.to_owned();
        let scope = self.scope.clone();
        let calls = self.calls.clone();
        port.test_scoped_call = Some(Box::new(move |identity, selector, method, arguments| {
            let selector = selector.expect("head provider preflights must be scoped");
            assert_eq!(selector.scope_ref, scope.scope_ref);
            assert_eq!(selector.scope_epoch, Some(scope.scope_epoch));
            assert_eq!(identity.session, scope.session_id);
            assert_eq!(identity.harness, "runner");
            calls
                .lock()
                .unwrap()
                .push((module.clone(), method.into(), arguments.clone()));
            match (module.as_str(), method) {
                ("magic-context", "role.describe") if transform => json!({
                    "majors":[{"version":"step-transform-provider/v2", "ops":["role.describe", "transform.declare", "transform.hook"], "stability":"alpha"}],
                    "implementation_version":"synthetic-sample"}),
                ("magic-context", "role.describe") => serde_json::from_slice(include_bytes!(
                    "../../../../../prefrontal-core-module/tests/fixtures/role_describe.magic_context.ae7315da25.json"
                ))
                .unwrap(),
                ("aft", "role.describe") => json!({
                    "majors":[{"version":"tool-provider/v1", "ops":["role.describe", "tool.catalog"], "stability":"alpha"}],
                    "implementation_version":"synthetic-sample", "capabilities":[]}),
                ("magic-context", "transform.declare") => {
                    assert_eq!(arguments, &json!({"preset":"head", "params":{}}));
                    // Captured Magic Context head declaration (repository
                    // commit 4ea2c295), also pinned in
                    // fetch_plan/step_transform_tests.rs::head_declaration.
                    json!({"subscriptions":[{"hook":"pre_user", "ops":["prepend", "append"], "on_unavailable":"pass", "budget_ms":1500}]})
                }
                ("aft" | "magic-context", "tool.catalog") => {
                    let compacting = arguments["params"]["compacting"] == true;
                    let tools = if module == "aft" {
                        vec![json!({"name":"read", "capabilities":["code.read/v1"]})]
                    } else {
                        let names = if compacting {
                            vec![
                                "ctx_expand",
                                "ctx_memory",
                                "ctx_note",
                                "ctx_reduce",
                                "ctx_search",
                            ]
                        } else {
                            vec!["ctx_memory", "ctx_note", "ctx_search"]
                        };
                        names
                            .into_iter()
                            .map(|name| json!({"name":name, "capabilities":[]}))
                            .collect()
                    };
                    let mut catalog = json!({"tools":tools, "system_text":"Synthetic provider guidance for the first-send sample."});
                    if arguments.get("preset").is_none() {
                        catalog["presets"] = json!(["head", "worker", "reader"]);
                    }
                    catalog
                }
                _ => panic!("unexpected sample preflight: {module} {method}"),
            }
        }));
        port
    }
}

impl preflight::PreflightPort for SampleProviders {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, preflight::PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move { self.port(module, false).catalog(module, cwd, request).await })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, preflight::PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move { self.port(module, false).describe(module, cwd).await })
    }

    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        preset: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<preflight::StepDeclaration, preflight::PreflightError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.port(module, true)
                .step_declaration(module, cwd, preset)
                .await
        })
    }
}

struct SampleBackend {
    inner: Backend,
    describe: Value,
    calls: PreflightCalls,
}

#[async_trait]
impl RunnerHeadStartBackend for SampleBackend {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let mut target = self.inner.target(request).await?;
        target.describe = self.describe.clone();
        target.runner_capabilities =
            crate::runner_head_runtime::runner_capabilities(&target.describe);
        Ok(target)
    }

    async fn compose(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
    ) -> Result<plan::FetchPlan, ErrorBody> {
        assert!(compaction);
        let preflighter = preflight::Preflighter::new(
            Arc::new(preflight::ManifestCache::new()),
            SampleProviders {
                scope: target.head_scope.clone(),
                calls: self.calls.clone(),
            },
            "machine_sample_0123456789abcdef",
        )
        .with_catalog_model(request.model.plan_model());
        let modules = [
            json!({"module_id":"broca", "capabilities":{"provides":["compaction-runner/v1"]}}),
            json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}}),
            json!({"module_id":"magic-context", "capabilities":{"provides":["tool-provider/v1", "compaction-provider/v2", "step-transform-provider/v2"]}}),
            json!({"module_id":"occipital", "capabilities":{"provides":["app-server/v1"]}}),
        ];
        // Test configuration marks this pair measured; production's Broca gate
        // remains unchanged. The production composer still checks both roles.
        let measured = [("broca", "magic-context")];
        let mut spec = production::compose_session_with_worker_params(
            "broca",
            &preflighter,
            &modules,
            &target.root,
            plan::SessionKind::Head,
            plan::head_persona_item(&request.model.plan_model()),
            target.runner_capabilities,
            false,
            None,
            false,
            Some(production::HeadCompaction {
                runner_module: "broca",
                benchmarked: &measured,
            }),
        )
        .await
        .unwrap();
        let served = crate::forwarding_provider::ServedTools::from_catalog_modules(&modules)
            .with_runner_head_config(json!({}));
        crate::runner_head_tools::use_runner_head_tools(&mut spec, &modules, &served, false)
            .unwrap();
        plan::check_broca_forwarding(&spec).unwrap();
        let mut plan = plan::build_plan(&spec).unwrap();
        select_plan_model(&mut plan, &target.describe, &request.model)?;
        crate::cache_policy::decorate_plan(
            &mut plan,
            crate::cache_policy::config_block(&json!({"keep_warm":"auto"}))
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        Ok(plan)
    }

    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        self.inner.sync_binding().await
    }

    async fn register(&self, binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) {
        self.inner.register(binding).await;
    }
}

struct SampleWire {
    bodies: Mutex<Vec<Vec<u8>>>,
    lose_first_reply: AtomicBool,
}

#[async_trait]
impl RunnerHeadPort for SampleWire {
    fn session_identity(&self) -> Option<(&str, &str)> {
        Some(("broca", "alfonso:head:agent_0123456789abcdef"))
    }

    async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
        assert_eq!(method, OP_SESSION_SEND);
        // Capture at the same serialization boundary as SubcRunnerHeadPort.
        let body = crate::message_marks::wire_body(method, request).unwrap();
        self.bodies.lock().unwrap().push(body);
        if self.lose_first_reply.swap(false, Ordering::SeqCst) {
            Err(ErrorBody::new(
                "runner_head_outcome_unknown",
                "sample reply lost",
            ))
        } else {
            Ok(json!({"state":"active", "run_id":"run_sample_0123456789abcdef"}))
        }
    }
}

fn trim_text(text: &mut Value) {
    let Some(value) = text.as_str() else {
        return;
    };
    let length = value.chars().count();
    if length > 200 {
        *text = json!(format!(
            "{}…[trimmed {} chars]",
            value.chars().take(200).collect::<String>(),
            length - 200
        ));
    }
}

fn trim_system_texts(body: &mut Value) {
    // Fetch plans normally carry provider references, not fetched persona text.
    // Do not shorten identifiers, digests, params, prompts, or any other value.
    if let Some(items) = body
        .get_mut("params")
        .and_then(|params| params.get_mut("plan"))
        .and_then(|plan| plan.get_mut("system_text_items"))
        .and_then(Value::as_array_mut)
    {
        for item in items {
            if let Some(text) = item.get_mut("text") {
                trim_text(text);
            }
        }
    }
}

fn write_body(directory: &Path, filename: &str, bytes: &[u8]) -> Value {
    let mut body: Value = serde_json::from_slice(bytes).unwrap();
    trim_system_texts(&mut body);
    let mut pretty = serde_json::to_string_pretty(&body).unwrap();
    pretty.push('\n');
    std::fs::write(directory.join(filename), pretty).unwrap();
    body
}

#[tokio::test]
#[ignore = "writes Broca reader samples; run explicitly with CORE_BROCA_HEAD_SAMPLE_DIR"]
async fn write_broca_head_first_send_sample() {
    let directory = PathBuf::from(
        std::env::var_os("CORE_BROCA_HEAD_SAMPLE_DIR")
            .expect("set CORE_BROCA_HEAD_SAMPLE_DIR to the shared sample directory"),
    );
    assert!(directory.is_absolute());
    std::fs::create_dir_all(&directory).unwrap();
    let (runtime, inner, mut params, dir) = broca_fixture();
    // Registry creation mints random IDs. Seed only the identity with fixture
    // SQL so the actual start path can create the new Broca residence/session.
    let connection = rusqlite::Connection::open(dir.path().join("store.sqlite")).unwrap();
    connection
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms)
         VALUES (?1,?2,'striatum-sample','head',?3,1,1)",
            rusqlite::params![SAMPLE_AGENT, SAMPLE_NAME, SAMPLE_PROJECT],
        )
        .unwrap();
    drop(connection);
    params["agent_id"] = json!(SAMPLE_AGENT);
    params["model"] = json!({"provider":"openai", "model":"gpt-6.1-sol", "variant":"high", "service_tier":"standard"});
    let backend = SampleBackend {
        inner,
        describe: sample_describe(),
        calls: Default::default(),
    };
    let started = runtime
        .runner_head_start_using(params.clone(), &backend)
        .await
        .unwrap();
    assert_eq!(started["session"], "alfonso:head:agent_0123456789abcdef");
    assert_eq!(started["awaiting_first_send"], true);
    let scope = backend
        .inner
        .store
        .resolve_head_scope(started["session"].as_str().unwrap())
        .unwrap();
    let stamp = subc_protocol::scope::ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: plan::CORE_PROVIDER.into(),
        },
        scope.scope_ref.clone(),
        scope.scope_epoch,
        subc_protocol::scope::ScopeKind::Head,
    )
    .with_attributes(scope.attributes.clone())
    .with_owner_authorized(true);
    let wire = SampleWire {
        bodies: Default::default(),
        lose_first_reply: AtomicBool::new(true),
    };
    let request = crate::inbox::runner_head::send_request(
        "send_sample_first_0123456789abcdef",
        "Start STRIATUM-SAMPLE on the synthetic project.",
        "broca",
        &params["model"],
    );
    assert_eq!(
        runtime
            .runner_head_send_using(SAMPLE_AGENT, request.clone(), &wire, &backend.describe)
            .await
            .unwrap_err()
            .code,
        "runner_head_outcome_unknown"
    );
    runtime
        .runner_head_send_using(SAMPLE_AGENT, request, &wire, &backend.describe)
        .await
        .unwrap();
    runtime
        .runner_head_send_using(
            SAMPLE_AGENT,
            crate::inbox::runner_head::send_request(
                "send_sample_second_0123456789abcdef",
                "Continue the synthetic project.",
                "broca",
                &params["model"],
            ),
            &wire,
            &backend.describe,
        )
        .await
        .unwrap();
    let bodies = wire.bodies.lock().unwrap();
    assert_eq!(bodies.len(), 3);
    assert_eq!(
        bodies[0], bodies[1],
        "unknown-outcome retry must keep the exact first body"
    );
    let first: Value = serde_json::from_slice(&bodies[0]).unwrap();
    let second: Value = serde_json::from_slice(&bodies[2]).unwrap();
    assert_eq!(first["method"], OP_SESSION_SEND);
    assert_eq!(first["params"]["session_class"], "head");
    // Every Broca head send names the class; only the creating send carries the plan.
    assert_eq!(second["params"]["session_class"], "head");
    assert!(second["params"].get("plan").is_none());
    let plan = &first["params"]["plan"];
    assert_eq!(plan["model"], params["model"]);
    assert_eq!(plan["cache"], json!({"keep_warm":"auto"}));
    assert_eq!(
        plan["compaction_item"],
        json!({"provider":"magic-context", "preset":"head", "params":{}})
    );
    assert_eq!(plan["step_transform_items"].as_array().unwrap().len(), 1);
    assert_eq!(plan["step_transform_items"][0]["provider"], "magic-context");
    assert_eq!(plan["step_transform_items"][0]["preset"], "head");
    assert_eq!(
        plan["step_transform_items"][0]["subscriptions"][0]["hook"],
        "pre_user"
    );
    for list in ["tool_items", "system_text_items"] {
        let context = plan[list]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "magic-context")
            .unwrap();
        assert_eq!(context["params"], json!({"compacting":true}));
    }
    for module in ["magic-context", "occipital"] {
        assert!(
            plan["senders"]
                .as_array()
                .unwrap()
                .iter()
                .any(|sender| sender["module"] == module),
            "missing sender {module}"
        );
    }
    // A plan lists a sender entry only for a module whose sends need a runner
    // setting. Prefrontal's own entry would carry `yields`, which a runner accepts
    // only when it declares `notice_yield` (a notice may wait for a running tool
    // call). Broca declares only `call_yield`, so prefrontal adds no entry, the
    // same as live Broca head plans.
    assert!(!plan["senders"]
        .as_array()
        .unwrap()
        .iter()
        .any(|sender| sender["module"] == plan::CORE_PROVIDER));
    assert!(backend
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(module, method, args)| module == "magic-context"
            && method == "tool.catalog"
            && args == &json!({"preset":"head", "params":{"compacting":true}})));
    assert!(!String::from_utf8_lossy(&bodies[0]).contains(dir.path().to_str().unwrap()));
    for (filename, bytes) in [
        ("core-broca-head-first-send-v1.json", &bodies[0]),
        ("core-broca-head-first-send-retry-v1.json", &bodies[1]),
        ("core-broca-head-second-send-v1.json", &bodies[2]),
    ] {
        let written = write_body(&directory, filename, bytes);
        // These plans contain references, so trimming must not change even one
        // value or insert absent members into the continuation sample.
        assert_eq!(written, serde_json::from_slice::<Value>(bytes).unwrap());
    }
    write_readme(&directory, &stamp);
    println!(
        "wrote 3 serialized session.send samples and README to {}",
        directory.display()
    );
}

fn write_readme(directory: &Path, stamp: &subc_protocol::scope::ScopeStamp) {
    let command = format!(
        "CORE_BROCA_HEAD_SAMPLE_DIR=\"{}\" cargo nextest run --locked -p prefrontal-core-module --lib --bins --run-ignored only -E 'test(={SAMPLE_TEST})'",
        directory.display()
    );
    let readme = format!(
        r#"# Core Broca head first-send sample v1

Batch branch: `batch-1109c`; batch commit: `{SAMPLE_BATCH}`.
Ignored test: `{SAMPLE_TEST}`.

Produced from the worktree root with:

```sh
{command}
```

The test runs `runner_head_start_using`, production scoped preflights and
`compose_session_with_worker_params`, `use_runner_head_tools`, `build_plan`,
`select_plan_model`, cache-policy decoration, `runner_head_send_using`, and the
same `message_marks::wire_body` serializer used by `SubcRunnerHeadPort` immediately
before transport. The JSON files are that serialized envelope, pretty-printed;
they are not a hand-assembled request or a live Broca acceptance/step execution.

Identity inputs: agent `{SAMPLE_AGENT}`, name `{SAMPLE_NAME}`, project
`{SAMPLE_PROJECT}`, new session `alfonso:head:{SAMPLE_AGENT}`. The disposable store
and project root are test scratch paths; neither is serialized into these bodies.
Model: `openai/gpt-6.1-sol`, variant `high`, service tier `standard`.

## Every top-level wire and send field

- `method`: `message_marks.rs::wire_body` wraps the port call as `session.send`.
- `params`: `message_marks.rs::wire_body` wraps the projected request, stripping private alternate retry metadata.
- `params.send_id`: `inbox/runner_head.rs::send_request` from the synthetic first/second message ID; start/send journals keep the first ID on retry.
- `params.prompt`: `inbox/runner_head.rs::send_request` from the synthetic message text.
- `params.notice`: `message_marks.rs::project`, called by `runner_head.rs::core_send_request`, marks a core-authored prompt as a notice (not a person's words). A creating first send carries no `notice`, because a notice never creates a session.
- `params.plan`: `runner_head_runtime.rs::runner_head_send_using` installs the start binding's saved plan only for the first send and its replay.
- `params.session_class`: `runner_head_runtime.rs::runner_head_send_using` writes `head` only on the first send when describe advertises it; the saved first request preserves it on retry.

`plan` members come from `fetch_plan/plan.rs::build_plan` (provider items,
composition/digest, senders, readers, compaction and transform items),
`runner_head.rs::select_plan_model` (`model`), and
`cache_policy.rs::decorate_plan` (`cache`). Head persona items are constructed by
`head_persona_item`; they carry provider/preset/model params, not rendered text.
No field has been added to these envelopes to represent transport metadata.

## Captured inputs versus synthetic inputs

- Captured Broca describe: `test-vectors/broca-role-describe-0.4.112/role-describe-reply.json`, Broca 0.4.112's own `role.describe` reply, loaded unchanged (it declares `call_yield` and `cache_policy`, not `notice_yield`).
- Captured Magic Context tool-provider describe: `tests/fixtures/role_describe.magic_context.ae7315da25.json` under the core-module crate (ck-mc 0.49.11, `compacting-preflight/v1`).
- Captured Magic Context head transform declaration: the ck-mc `4ea2c295` declaration pinned in `fetch_plan/step_transform_tests.rs::head_declaration` (`pre_user`, prepend/append, pass when unavailable, 1500 ms).
- Synthetic daemon catalog: Broca `compaction-runner/v1`; AFT `tool-provider/v1`; Magic Context tool/compaction/step-transform roles; Occipital `app-server/v1`.
- Synthetic external-provider replies: AFT describe and minimal read catalog, Magic Context plain/compacting tool catalogs (same tool names as core's compaction tests), and Magic Context step-transform role describe. Core's own tool catalog and plan sender policy run in-process; no live provider, app relay/flow schema, or account is contacted.
- Synthetic measured-pair configuration: `[("broca", "magic-context")]` passed as `HeadCompaction.benchmarked`, through the same gate core uses. **Production's Broca harness benchmark list is empty at this batch commit.** This sample does not claim that production currently enables Broca head compaction by default.
- Synthetic cache config: `{{"keep_warm":"auto"}}`, validated with `cache_policy::config_block` and applied by core's plan decorator. Personal global/workspace config is not loaded.
- Synthetic transport: captures serialized bytes and loses the first reply; retry reuses the same body byte-for-byte, then a successful reply allows the second message. Neither acceptance by a live Broca build nor a Magic Context step/view is asserted here.

## Scope and text boundaries

All provider preflights run through `SubcPreflightPort` under the registered new
head's scope; the test asserts the production selector ref/epoch and runner
identity. The corresponding owner-authorized head stamp is:

```json
{}
```

Core's session route carries the scope selector/stamp, not a JSON `session.send`
member (`outbound_scope.rs::core_scope_selector`,
`runner_head_runtime.rs::SubcRunnerHeadPort::open`). The capture port replaces
the final transport and does not open a daemon route. The scope ref above is a
fresh synthetic test-store ref, so it can change when the generator runs again.

Only inline system-text item `text` values longer than 200 Unicode characters
would be shortened to the first 200 plus `…[trimmed N chars]`, where N counts
omitted characters. None occur in these fetch plans: persona/system text stays
as provider references, so no truncation was needed. Every emitted JSON value
is asserted equal to the decoded serialized wire body. The continuation sample
has neither `plan` nor `session_class`; the retry matches the first sample.
"#,
        serde_json::to_string_pretty(stamp).unwrap()
    );
    std::fs::write(
        directory.join("core-broca-head-first-send-v1.README.md"),
        readme,
    )
    .unwrap();
}
