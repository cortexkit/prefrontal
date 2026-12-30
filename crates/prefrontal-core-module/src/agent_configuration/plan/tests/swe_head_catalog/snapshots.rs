use super::*;
use crate::fetch_plan::preflight::StepDeclaration;
use crate::manager_runtime::head_persona_identity::head_persona_context_inputs;
use crate::runner_head_runtime::{compose_head_spec, HeadPersonaOptions};
use prefrontal_base::agent_hire::persona as hire_persona;
use prefrontal_base::forwarding_provider::system_text::TextModel;
use prefrontal_base::persona::context::{dispatch_context, HeadPersonaAgent};
use prefrontal_base::persona::revision::{
    CatalogBuiltinDigest, CatalogPackageDigest, CatalogRevisionCapabilities, CatalogRevisionPin,
    PreparedSourceRevision, SourceRevisionPayload,
};
use prefrontal_core_store::agent_configuration::ConfigurationItemChange;
use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::local_persona::{digest, LocalPersonaBytes};
use prefrontal_core_store::session_scope::ScopeHarness;
use prefrontal_core_store::{PersonaActivationInput, PersonaPointerWrite};

mod mail;
mod mandatory_capabilities;
mod persona_base_140;
mod provider_restart;

const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/agent_configuration/plan/tests/fixtures/protected-head-plans"
);
const CTO: &str = "@cortexkit/persona-cto";
const CTO_MANIFEST: &[u8] =
    include_bytes!("../fixtures/personas-1215-clevel-release/persona-cto/ck.json");
const CTO_PROMPT: &[u8] =
    include_bytes!("../fixtures/personas-1215-clevel-release/persona-cto/PROMPT.md");
const INBOX: &str = "prefrontal:inbox/v1";

/// The services a head's plan is composed against.
#[derive(Default)]
struct Services {
    /// Not in the daemon's catalog.
    absent: Vec<&'static str>,
    /// Listed as ready, but answering no request in time.
    silent: Vec<&'static str>,
    /// Listed as ready without offering tools any more.
    withdrawn: Vec<&'static str>,
    /// A tool the repository provider added.
    new_repository_tool: Option<&'static str>,
    extra_aft_tools: &'static [(&'static str, &'static [&'static str])],
    accepted: Option<prefrontal_base::runner_head_refresh::AcceptedHead>,
    /// Whose hooks the plan may hold. Everyone's, unless a test says otherwise.
    hook_policy: Option<Arc<crate::fetch_plan::module_hooks::HookPolicy>>,
    ability: Option<ConfigurationDelivery>,
    /// The provider of the ability tool stops answering just before it is asked for it.
    ability_unread: bool,
    rules: Option<Rules>,
    /// The groups the head's runner declares, when its description is known.
    runner_groups: Option<Vec<String>>,
    /// The hooks the head's runner runs.
    step_hooks: prefrontal_base::fetch_plan::plan::StepHooks,
    /// Compose for a new session, which waits for the providers it needs.
    starting: bool,
}

/// A module that has only hooks: `team-rules`, which checks commands.
#[derive(Clone)]
struct Rules {
    declares: Declares,
    /// The groups it needs from the runner.
    needs: Vec<String>,
    asked: Arc<Mutex<usize>>,
}

#[derive(Clone)]
enum Declares {
    Answer(Value),
    Refuses,
    /// Fails at once, without having answered.
    Unavailable,
    /// Never answers.
    Hangs,
}

impl Rules {
    fn new(declares: Declares) -> Self {
        Self {
            declares,
            needs: Vec::new(),
            asked: Default::default(),
        }
    }

    fn module() -> Value {
        json!({"module_id":"team-rules","ready":true,"capabilities":{"provides":[
            prefrontal_base::fetch_plan::step_transform::STEP_TRANSFORM_PROVIDES,
            "command-check/v1",
        ]}})
    }

    async fn declare(&self, module: &str) -> Result<Value, PreflightError> {
        assert_eq!(module, "team-rules");
        *self.asked.lock().unwrap() += 1;
        match &self.declares {
            Declares::Answer(declaration) => Ok(declaration.clone()),
            Declares::Refuses => Err(PreflightError::Refused {
                module: module.into(),
                code: "invalid_params".into(),
                message: "unknown preset".into(),
                temporary: None,
            }),
            Declares::Unavailable => Err(PreflightError::Transport {
                module: module.into(),
                stage: "transform.declare",
                code: "preflight_unavailable".into(),
                message: "route closed".into(),
            }),
            Declares::Hangs => std::future::pending().await,
        }
    }
}

struct SnapshotPort(ProviderPort, Mutex<Vec<&'static str>>, Option<Rules>);

impl SnapshotPort {
    fn check(&self, module: &str, stage: &'static str) -> Result<(), PreflightError> {
        if self.1.lock().unwrap().contains(&module) {
            return Err(PreflightError::Timeout {
                module: module.into(),
                stage,
                elapsed_ms: 3_000,
            });
        }
        Ok(())
    }
}

impl PreflightPort for SnapshotPort {
    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<StepDeclaration, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            let rules = self.2.as_ref().unwrap();
            Ok(StepDeclaration {
                declaration: rules.declare(module).await?,
                runner_groups: rules.needs.clone(),
            })
        })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            self.check(module, "role.describe")?;
            self.0.describe(module, root).await
        })
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        let preset = request["preset"].is_string();
        Box::pin(async move {
            self.check(module, "tool.catalog")?;
            let mut answer = self.0.catalog(module, root, request).await?;
            if preset {
                answer.as_object_mut().unwrap().remove("presets");
            }
            Ok(answer)
        })
    }
}

fn chat_reply_catalog() -> Value {
    let mut catalog = answer(&[(
        "chat_reply",
        &["tool.view/v1", "chat.reply/v1", "wernicke:chat.reply/v1"],
    )]);
    // The real chat handler omits the `modes` member from this tool.
    catalog["tools"][0].as_object_mut().unwrap().remove("modes");
    catalog
}

struct Head {
    runtime: Arc<ManagerRuntime>,
    agent: String,
    chat_reply: bool,
    requests: Arc<Mutex<Vec<(String, Value)>>>,
}

impl Head {
    fn new(role: &str) -> Self {
        Self::new_at(role, 1)
    }

    fn new_at(role: &str, created_at_ms: i64) -> Self {
        let runtime = crate::manager_runtime::tests::runtime();
        let agent = unsaved_builtin_head_at(&runtime, created_at_ms);
        runtime
            .store
            .set_agent_persona_ref(&agent, Some(role), 3)
            .unwrap();
        Self {
            runtime,
            agent,
            chat_reply: false,
            requests: Default::default(),
        }
    }

    fn root(&self) -> &Path {
        self.runtime.data_dir().unwrap()
    }

    /// Publish user settings, as a settings file on the user layer would.
    fn set_user_settings(&self, settings: Value) {
        self.runtime
            .core_config_files()
            .publish(crate::core_config::applied::fixtures::view(
                Some(settings),
                None,
            ));
    }

    fn capture(&self) -> HeadPlanInput {
        self.runtime
            .capture_head_plan_input(&self.agent, self.root())
            .unwrap()
            .unwrap()
    }

    fn activation(&self, revision: PersonaRevisionWrite) -> PersonaActivationInput {
        let target = format!("agent:{}", self.agent);
        PersonaActivationInput {
            actor_subject: "operator".into(),
            actor_id: "fixture".into(),
            selector: target.clone(),
            reason: "Install the stored persona revision".into(),
            created_at: 20,
            changes: vec![PersonaPointerWrite {
                target,
                role: revision.role.clone(),
                source_revision_hash: revision.source_revision_hash.clone(),
            }],
            expected_active: None,
            revisions: vec![revision],
            renders: vec![],
            fail_after_pointer_writes: None,
        }
    }

    fn save(&self, request_key: &str, changes: &[ConfigurationItemChange]) {
        let input = self.capture();
        let current = input.saved.as_ref();
        self.runtime
            .store
            .apply_agent_configuration(ApplyAgentConfiguration {
                agent_id: &self.agent,
                persona_id: &input.configured.persona.id,
                persona_incarnation: current.and_then(|row| row.persona_incarnation.as_deref()),
                expected_revision: current.map_or(0, |row| row.revision),
                updated_at_ms: current.map_or(21, |row| row.updated_at_ms + 1),
                updated_by: ConfigurationActor::Person,
                request_key,
                changes,
            })
            .unwrap();
    }

    async fn compose(
        &self,
        input: &HeadPlanInput,
        legacy_pin: bool,
    ) -> (
        PlanSpec,
        FetchPlan,
        Vec<codemode_scope::CatalogTool>,
        String,
    ) {
        let (spec, plan, modules, model) = self
            .compose_with(input, legacy_pin, Services::default())
            .await;
        let selection = HeadSelection::from_plan(&plan.value).unwrap();
        let programs = codemode_scope::catalog_with_head_plan(
            &modules,
            selection.as_ref(),
            Some(&plan.value),
            &prefrontal_core_store::runner_head_typed::PlanRoutes::Protected(None),
        )
        .unwrap();
        let text = self.render(&spec, model, input, selection.as_ref());
        (spec, plan, programs, text)
    }

    async fn compose_with(
        &self,
        input: &HeadPlanInput,
        legacy_pin: bool,
        services: Services,
    ) -> (PlanSpec, FetchPlan, Vec<Value>, PlanModel) {
        self.try_compose_with(input, legacy_pin, services)
            .await
            .unwrap()
    }

    async fn try_compose_with(
        &self,
        input: &HeadPlanInput,
        legacy_pin: bool,
        services: Services,
    ) -> Result<(PlanSpec, FetchPlan, Vec<Value>, PlanModel), ErrorBody> {
        let mut answers = provider_answers();
        if self.chat_reply {
            answers.insert("wernicke".into(), chat_reply_catalog());
        }
        answers.insert(
            "basal".into(),
            answer(&[
                ("codemode", &["basal:codemode/v1"]),
                ("flow", &["basal:flow.manage/v1"]),
            ]),
        );
        answers.get_mut("basal").unwrap()["presets"] = json!(["head"]);
        if let Some(name) = services.new_repository_tool {
            let mut added = answer(&[(name, &["code.read/v1"])]);
            answers.get_mut("aft").unwrap()["tools"]
                .as_array_mut()
                .unwrap()
                .push(added["tools"][0].take());
        }
        if !services.extra_aft_tools.is_empty() {
            let mut extra = answer(services.extra_aft_tools);
            answers.get_mut("aft").unwrap()["tools"]
                .as_array_mut()
                .unwrap()
                .append(extra["tools"].as_array_mut().unwrap());
        }
        answers.retain(|module, _| !services.absent.contains(&module.as_str()));
        let mut modules: Vec<_> = answers
            .iter()
            .filter(|(module, _)| !(self.chat_reply && module.as_str() == "wernicke"))
            .map(|(module, answer)| {
                let mut provides = vec!["tool-provider/v1", "call-modes/v1"];
                match module.as_str() {
                    "basal" => provides.push(prefrontal_base::flow_approvals::CAPABILITY),
                    "magic-context" => {
                        provides.push(cortexkit_role_compaction::COMPACTION_PROVIDES)
                    }
                    _ => {}
                }
                if services.withdrawn.contains(&module.as_str()) {
                    return json!({"module_id": module, "ready": true});
                }
                json!({
                    "module_id": module,
                    "capabilities": {"provides": provides},
                    "roles": [{"role": "tool_provider", "tools": answer["tools"]}]
                })
            })
            .collect();
        modules.extend(services.rules.as_ref().map(|_| Rules::module()));
        let required = prefrontal_base::fetch_plan::required::RequiredCapabilities {
            tags: input.mandatory_capabilities().map(str::to_owned).collect(),
            wait: services.starting,
            accepted_hooks: services
                .accepted
                .as_ref()
                .map(|accepted| accepted.step_transform_items())
                .unwrap_or_default(),
            hooked: Default::default(),
        };
        let mut preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            SnapshotPort(
                ProviderPort {
                    media_selection: true,
                    requests: Arc::clone(&self.requests),
                    fixture_catalogs: answers,
                    ..Default::default()
                },
                Mutex::new(services.silent),
                services.rules,
            ),
            "test",
        )
        .with_hook_policy(
            services
                .hook_policy
                .unwrap_or_else(crate::fetch_plan::module_hooks::HookPolicy::everyone),
        )
        .with_runner("broca", services.runner_groups)
        .with_required_fetches(services.starting)
        .with_required_capabilities(required)
        .with_accepted_head(services.accepted);
        if legacy_pin {
            // A pin-only catalog revision takes its capability tokens through
            // the older catalog planner, not the current install's manifest lists.
            preflighter = preflighter
                .with_catalog_persona(&self.runtime.store, &self.agent)
                .unwrap();
        }
        let model = crate::runner_head::ModelRef {
            provider: "openai".into(),
            model: "gpt-5.6-sol".into(),
            variant: None,
            service_tier: None,
        };
        let deadline = crate::fetch_plan::production::launch_preflight_deadline();
        let attempt = || {
            self.compose_once(
                input,
                &preflighter,
                modules.clone(),
                &model,
                services.step_hooks,
                services
                    .ability
                    .map(|delivery| (delivery, services.ability_unread)),
                deadline,
            )
        };
        if !services.starting {
            return attempt().await;
        }
        prefrontal_base::fetch_plan::new_session::compose(
            &preflighter,
            &self.agent,
            &modules,
            self.root(),
            false,
            deadline,
            attempt,
        )
        .await
        .map(|(composed, _)| composed)
    }

    /// One attempt at the plan. `ability` is the delivery of the ability tool,
    /// and whether its provider stops answering just before it is asked for it.
    async fn compose_once(
        &self,
        input: &HeadPlanInput,
        preflighter: &Preflighter<SnapshotPort>,
        mut modules: Vec<Value>,
        model: &crate::runner_head::ModelRef,
        step_hooks: prefrontal_base::fetch_plan::plan::StepHooks,
        ability: Option<(ConfigurationDelivery, bool)>,
        deadline: tokio::time::Instant,
    ) -> Result<(PlanSpec, FetchPlan, Vec<Value>, PlanModel), ErrorBody> {
        let mut spec = compose_head_spec(
            preflighter,
            &modules,
            self.root(),
            "thalamus-harness",
            model,
            prefrontal_base::fetch_plan::plan::RunnerCapabilities {
                step_hooks,
                ..Default::default()
            },
            None,
            deadline,
        )
        .await?;
        if self.chat_reply {
            // Wernicke is available to capability selection, but the legacy
            // baseline has not already granted its chat tool.
            modules.push(json!({
                "module_id":"wernicke",
                "capabilities":{"provides":["tool-provider/v1","call-modes/v1"]},
                "roles":[{"role":"tool_provider",
                    "tools":chat_reply_catalog()["tools"]}]
            }));
        }
        let revision = input.guard.persona.as_ref().unwrap();
        let mut options =
            HeadPersonaOptions::resolve(Some(&revision.payload_json), &input.saved_options)
                .unwrap();
        options.select_tool_groups(Some(input), false).unwrap();
        crate::runner_head_runtime::option_delivery::stamp(&mut spec, &options);
        let served = self
            .runtime
            .compose_runner_core_tools(
                &mut spec,
                &modules,
                self.root(),
                &self.agent,
                false,
                false,
                &Value::Null,
                &options,
            )
            .await
            .unwrap();
        let mut core_program_tools =
            forwarding_provider::answer_catalog(&json!({"params":{}}), &served).unwrap()["tools"]
                .take();
        codemode_head::declare_run_modes(&mut core_program_tools);
        modules.push(json!({
            "module_id": prefrontal_core::MODULE_ID,
            "capabilities": {"provides": ["call-modes/v1", codemode_head::CAPABILITY]},
            "roles": [{"role": "tool_provider", "tools": core_program_tools}]
        }));
        let core_item = spec
            .tool_items
            .iter()
            .find(|item| prefrontal_core::is_self(&item.item.provider))
            .unwrap();
        let omitted = core_item
            .item
            .params
            .get(crate::runner_head_tools::OMIT_HEAD_TOOLS_PARAM)
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        let mut cerebellum =
            crate::runner_head_tools::admitted_cerebellum_head_tools(omitted, Ok::<_, ()>(false));
        let mut plexus = crate::runner_head_tools::admitted_plexus_head_search(omitted);
        for names in [&mut cerebellum, &mut plexus] {
            names.retain(|name| input.allows_runner_served_head_tool(name));
        }
        let service = service_entries(&modules);
        crate::fetch_plan::production::add_cerebellum_head_tools(
            preflighter,
            &mut spec,
            &service,
            self.root(),
            &cerebellum,
        )
        .await;
        crate::fetch_plan::production::add_plexus_head_tools(
            preflighter,
            &mut spec,
            &service,
            self.root(),
            &plexus,
        )
        .await;
        if ability.is_some() {
            use prefrontal_base::{
                fetch_plan::provider::ProviderObservation,
                runner_head_tools::{cerebellum_head_observation, ABILITY_USE},
            };
            spec.provider_observations.insert(
                cerebellum_head_observation(ABILITY_USE),
                ProviderObservation::Available,
            );
        }
        self.runtime
            .configure_head_plan_from(input, &mut spec, preflighter, &service, self.root())
            .await?;
        if let Some((delivery, unread)) = ability {
            if unread {
                let silent = &preflighter.port_for_tests().1;
                silent.lock().unwrap().push("cerebellum");
                preflighter.cache.invalidate_all();
            }
            crate::fetch_plan::production::add_ability_head_tool(
                preflighter,
                &mut spec,
                &service,
                self.root(),
                delivery,
            )
            .await
            .unwrap();
        }

        // The initial context and Basal items keep only names and capabilities
        // in PlanSpec. For those items, the runner receives the fixture's
        // original definition; configuration can replace it with a preflighted one.
        for item in &spec.tool_items {
            for tool in &item.tools {
                if spec.tool_definitions.contains_key(&tool.name) {
                    continue;
                }
                assert!(!prefrontal_core::is_self(&item.item.provider));
                let module = modules
                    .iter()
                    .find(|module| module["module_id"] == item.item.provider)
                    .unwrap();
                let definition = module["roles"][0]["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|definition| definition["name"] == tool.name)
                    .unwrap();
                tool_definitions::add(
                    &mut spec.tool_definitions,
                    &item.item.provider,
                    std::slice::from_ref(definition),
                );
            }
        }

        let plan = build_plan(&spec).unwrap();
        Ok((spec, plan, modules, model.plan_model()))
    }

    fn render(
        &self,
        spec: &PlanSpec,
        model: PlanModel,
        input: &HeadPlanInput,
        selection: Option<&HeadSelection>,
    ) -> String {
        let agent = self
            .runtime
            .store
            .get_agent_row(&self.agent)
            .unwrap()
            .unwrap();
        let revision = input.guard.persona.as_ref().unwrap();
        let role = &revision.role;
        let tools: Vec<_> = spec
            .tool_items
            .iter()
            .flat_map(|item| &item.tools)
            .map(|tool| tool.name.as_str())
            .filter(|name| {
                *name == "say" || prefrontal_base::persona::tool_names::is_frozen_tool(name)
            })
            .collect();
        let model = TextModel {
            provider: model.provider,
            id: model.id,
            variant: model.variant,
        };
        let mut context = dispatch_context(head_persona_context_inputs(
            role,
            &model,
            &tools,
            None,
            None,
            ScopeHarness::OpenCode2,
        ));
        context["agent"]["name"] = json!(agent.name);
        context["agent"]["agent_id"] = json!(&self.agent);
        let params = json!({
            "context_version": prefrontal_base::persona::context::v2::PERSONA_CONTEXT_V2,
            "kind": "agent", "target": {"kind": "agent", "role": role, "agent_id": self.agent},
            "context": context, "correlation": {"invocation_id": "protected-head-plan"},
        });
        let material = prefrontal_base::persona::ops::render_candidate_head_material(
            &params,
            &self.runtime.store,
            None,
            HeadPersonaAgent {
                role: AgentRole::Head,
                workspace_name: None,
                purpose: None,
                supervisor_name: None,
            },
            revision,
            Some(&input.saved_options),
        )
        .unwrap();
        let mut text = material["bytes_utf8"].as_str().unwrap().to_owned();
        if let Some(selection) = selection {
            selection.append_pins_with_tools(&mut text, |tool| tools.contains(&tool));
        }
        text
    }
}

fn snapshot(
    spec: &PlanSpec,
    plan: &FetchPlan,
    programs: &[codemode_scope::CatalogTool],
    text: &str,
) -> Value {
    // Neither the wire plan nor its composition digest retains per-provider
    // tool order. Read the ordered lists before build_plan discards that order.
    let order: Vec<_> = spec
        .tool_items
        .iter()
        .map(|item| {
            json!({
                "provider": item.item.provider,
                "tools": item.tools.iter().map(|tool| &tool.name).collect::<Vec<_>>(),
            })
        })
        .collect();
    let definitions: BTreeMap<_, _> = spec
        .tool_items
        .iter()
        .flat_map(|item| &item.tools)
        .map(|tool| (&tool.name, &plan.tool_definitions[&tool.name]))
        .collect();
    json!({
        "system_text": text,
        "plan": plan.value,
        "provider_tools": order,
        "tool_definitions": definitions,
        "program_routes": programs,
    })
}

// Store a single snapshot. Only Sidekick's three absolute-path patterns and
// their digest differ between the Unix and Windows declarations.
fn sidekick_snapshot_platform(snapshot: &mut Value, to_windows: bool) {
    const UNIX: (&str, &str) = (
        "^/",
        "8c7cb0d028c249a7638459bbc3ff1c52fed757fbee35c2312e027a4123a9a360",
    );
    const WINDOWS: (&str, &str) = (
        r"^(?:[A-Za-z]:[/\\]|[/\\]{2}[^/\\]+[/\\][^/\\]+)",
        "8f3869b64c9ade65e7f2e5f6bac18c3fa3c17026c6e96c6ad27b5547171499df",
    );
    let (from, to) = if to_windows {
        (UNIX, WINDOWS)
    } else {
        (WINDOWS, UNIX)
    };
    let tool = &mut snapshot["tool_definitions"]["sidekick"];
    assert_eq!(tool["schema_digest"], from.1);
    let schema = &mut tool["input_schema"];
    let variants = schema["properties"]["tasks"]["items"]["oneOf"]
        .as_array_mut()
        .unwrap();
    assert_eq!(variants.len(), 3);
    for variant in variants {
        let pattern = &mut variant["properties"]["root"]["pattern"];
        assert_eq!(*pattern, from.0);
        *pattern = json!(to.0);
    }
    assert_eq!(
        cortexkit_role_tool_provider::catalog::schema_digest(schema).unwrap(),
        to.1
    );
    tool["schema_digest"] = json!(to.1);
}

#[test]
fn sidekick_snapshot_pins_both_native_root_patterns() {
    let path = Path::new(FIXTURES).join("catalog-swe-head.json");
    let saved: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut other = saved.clone();
    sidekick_snapshot_platform(&mut other, true);
    sidekick_snapshot_platform(&mut other, false);
    assert_eq!(other, saved);
}

fn assert_snapshot(name: &str, actual: &Value) {
    #[cfg(windows)]
    let normalized = {
        let mut plan = actual.clone();
        sidekick_snapshot_platform(&mut plan, false);
        plan
    };
    #[cfg(windows)]
    let actual = &normalized;
    let path = Path::new(FIXTURES).join(format!("{name}.json"));
    if let Some(output) = std::env::var_os("UPDATE_HEAD_PLAN_SNAPSHOTS") {
        let output = Path::new(&output);
        std::fs::create_dir_all(output).unwrap();
        std::fs::write(
            output.join(path.file_name().unwrap()),
            format!("{}\n", serde_json::to_string_pretty(actual).unwrap()),
        )
        .unwrap();
        return;
    }
    let expected: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let changes = differing_snapshot_fields(&expected, actual);
    assert!(
        changes.is_empty(),
        "{name}: fields changed: {changes:?}; oracle: {}",
        path.display()
    );
}

fn differing_snapshot_fields<'a>(expected: &'a Value, actual: &'a Value) -> Vec<&'a str> {
    let expected = expected.as_object().unwrap();
    let actual = actual.as_object().unwrap();
    expected
        .keys()
        .chain(actual.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|field| expected.get(*field) != actual.get(*field))
        .map(String::as_str)
        .collect()
}

async fn capture(head: &Head) -> Value {
    let (spec, plan, programs, text) = head.compose(&head.capture(), false).await;
    snapshot(&spec, &plan, &programs, &text)
}

#[tokio::test]
async fn autonomy_only_revision_preserves_fresh_plan_composition_after_reopen() {
    use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;

    let head = Head::new(DEFAULT_HEAD_PERSONA);
    let root = head.root().to_owned();
    let scratch = head.runtime.store.test_scratch_guard().unwrap();
    let agent = head.agent.clone();
    publish_catalog(&head.runtime, &root, &published_pins(&root)).await;
    let baseline = capture(&head).await;
    let change = ApplyAgentConfiguration {
        agent_id: &agent,
        persona_id: DEFAULT_HEAD_PERSONA,
        persona_incarnation: None,
        expected_revision: 0,
        updated_at_ms: 50,
        updated_by: ConfigurationActor::Person,
        request_key: "pin-autonomy",
        changes: &[],
    };
    head.runtime
        .store
        .apply_agent_autonomy(change, Some(0.0), &|| Ok(()))
        .unwrap();
    drop(head);
    let desc = prefrontal_core_store::dev_descriptor(
        "alfonso-mgr-test",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&desc).unwrap());
    let reopened = Head {
        runtime: Arc::new(
            ManagerRuntime::new_with_sqlite_path(
                store.clone(),
                root.join("conn.json"),
                root.join("store.db"),
                root.clone(),
            )
            .fenced_for_tests(),
        ),
        agent: agent.clone(),
        chat_reply: false,
        requests: Default::default(),
    };
    publish_catalog(&reopened.runtime, &root, &published_pins(&root)).await;
    assert_eq!(store.agent_autonomy_level(&agent).unwrap(), Some(0.0));
    assert!(reopened.capture().saved.is_none());
    assert_eq!(capture(&reopened).await, baseline);

    store
        .apply_agent_autonomy(
            ApplyAgentConfiguration {
                request_key: "clear-autonomy",
                expected_revision: 1,
                ..change
            },
            None,
            &|| Ok(()),
        )
        .unwrap();
    assert_eq!(capture(&reopened).await, baseline);
    store
        .apply_agent_configuration(ApplyAgentConfiguration {
            request_key: "save-persona",
            expected_revision: 2,
            ..change
        })
        .unwrap();
    let saved = reopened.capture().saved.unwrap();
    assert!(!saved.autonomy_only);
    assert_eq!(saved.revision, 3);

    store
        .apply_agent_autonomy(
            ApplyAgentConfiguration {
                request_key: "set-before-persona-switch",
                expected_revision: 3,
                ..change
            },
            Some(0.372),
            &|| Ok(()),
        )
        .unwrap();
    let expected = store.catalog_plan_inputs(&agent).unwrap();
    let (_, projection_version) = store.catalog_projection_version();
    assert!(store
        .switch_agent_persona(
            prefrontal_core_store::catalog_reconcile::SwitchAgentPersona {
                agent_id: &agent,
                expected: &expected,
                fallback_persona: DEFAULT_HEAD_PERSONA,
                persona: "other-persona",
                incarnation: None,
                local_digest: None,
                builtin_ref: Some("other-persona"),
                outgoing_flows: &[],
                incoming_flows: &[],
                projection_version,
                now: 60,
            }
        )
        .unwrap());
    let saved = store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(saved.persona_id, "other-persona");
    assert_eq!(saved.autonomy_level, Some(0.372));
}

fn assert_tool_order_changes_only_provider_tools(
    mut spec: PlanSpec,
    baseline: &Value,
    programs: &[codemode_scope::CatalogTool],
    text: &str,
) {
    let core = spec
        .tool_items
        .iter_mut()
        .find(|item| prefrontal_core::is_self(&item.item.provider))
        .unwrap();
    core.tools.swap(0, 1);
    let swapped = snapshot(&spec, &build_plan(&spec).unwrap(), programs, text);
    assert_eq!(
        baseline["plan"], swapped["plan"],
        "the swap must not change the wire plan"
    );
    assert_eq!(
        differing_snapshot_fields(baseline, &swapped),
        ["provider_tools"]
    );
}

#[tokio::test]
async fn catalog_swe_head() {
    let head = Head::new("swe-head");
    head.set_user_settings(json!({}));
    let consumer = publish_catalog(&head.runtime, head.root(), &published_pins(head.root())).await;
    let installed = consumer.installed_packages();
    let incarnation = installed
        .persona_pin(HEAD)
        .and_then(|pin| pin.incarnation.as_deref())
        .unwrap();
    head.runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &head.agent,
            persona_id: HEAD,
            persona_incarnation: Some(incarnation),
            expected_revision: 0,
            updated_at_ms: 20,
            updated_by: ConfigurationActor::System,
            request_key: "select-catalog-swe-head",
            changes: &[],
        })
        .unwrap();
    let (spec, plan, routes, text) = head.compose(&head.capture(), false).await;
    assert!(routes.iter().any(|route| route.tool == "browser_use"));
    assert!(!spec
        .tool_items
        .iter()
        .flat_map(|item| &item.tools)
        .any(|tool| tool.name == "browser_use"));
    assert!(routes.iter().any(|route| route.tool == "board"));
    assert!(text.contains("\n## Board\n"));
    let actual = snapshot(&spec, &plan, &routes, &text);
    assert_snapshot("catalog-swe-head", &actual);
    assert_tool_order_changes_only_provider_tools(spec, &actual, &routes, &text);
}

#[tokio::test]
async fn catalog_cto() {
    assert_eq!(
        digest(CTO_MANIFEST),
        "594a577c63163605f7e76e90a4c951875b22d7b90b78610a682b06d70488b8fb"
    );
    assert_eq!(
        digest(CTO_PROMPT),
        "59e82a7d7446922e1fe59b0a7bb8945725a9581b18cce957988bfb81384e13a6"
    );
    let head = Head::new("swe-head");
    let mut pins = published_pins(head.root());
    pins.push(package_pin_from_bytes(
        head.root(),
        CTO_MANIFEST,
        CTO_PROMPT,
        true,
    ));
    let consumer = publish_catalog(&head.runtime, head.root(), &pins).await;
    let installed = consumer.installed_packages();
    let incarnation = installed
        .persona_pin(CTO)
        .unwrap()
        .incarnation
        .as_deref()
        .unwrap();
    head.runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &head.agent,
            persona_id: CTO,
            persona_incarnation: Some(incarnation),
            expected_revision: 0,
            updated_at_ms: 20,
            updated_by: ConfigurationActor::System,
            request_key: "select-cto",
            changes: &[],
        })
        .unwrap();
    let input = head.capture();
    let revision: SourceRevisionPayload =
        serde_json::from_str(&input.guard.persona.as_ref().unwrap().payload_json).unwrap();
    let pin = revision.catalog_pin.unwrap();
    assert_eq!(pin.head.name, CTO);
    assert_eq!(pin.chain[0].name, "@cortexkit/persona-base");
    assert_eq!(pin.chain[0].version, "1.3.0");
    assert_snapshot("catalog-cto", &capture(&head).await);
}

#[tokio::test]
async fn catalog_revision_with_embedded_base() {
    let head = Head::new("swe-head");
    publish_catalog(&head.runtime, head.root(), &published_pins(head.root())).await;
    let prepared = prefrontal_base::persona::private::revision(
        &stored_private_package().checked_package().unwrap(),
    )
    .unwrap();
    let mut old = revision_write(&prepared);
    let mut payload = prepared.payload;
    let embedded = payload
        .layers
        .iter()
        .find(|layer| {
            layer.source_kind == Some(prefrontal_base::persona::revision::SourceLayerKind::Embedded)
        })
        .unwrap()
        .clone();
    let pin = CatalogRevisionPin {
        head: CatalogPackageDigest {
            name: "@fixture/persona-legacy".into(),
            version: "1.0.0".into(),
            manifest_sha256: "a".repeat(64),
            archive_sha256: "b".repeat(64),
            content_sha256: None,
        },
        chain: vec![],
        builtin: Some(CatalogBuiltinDigest {
            role: old.role.clone(),
            sha256: embedded.sha256.clone(),
        }),
        skills: vec![],
        flows: vec![],
        capabilities: CatalogRevisionCapabilities::new(
            vec![],
            vec!["cap/repository.read@1".into()],
        ),
        memory_profile: None,
    };
    payload.layers = pin.layer_digests(Some(embedded)).unwrap();
    payload.extends.clear();
    payload.catalog_pin = Some(pin);
    old.source_revision_hash = payload.source_revision_hash();
    old.payload_json = payload.canonical_json();
    head.runtime
        .store
        .commit_persona_activation(&head.activation(old.clone()))
        .unwrap();
    let mut input = head.capture();
    assert_eq!(
        input.guard.inputs.applied_revision.as_ref(),
        Some(&old.source_revision_hash)
    );
    input.guard.persona = Some(old);
    let (spec, plan, routes, text) = head.compose(&input, true).await;
    assert_snapshot(
        "catalog-embedded-base",
        &snapshot(&spec, &plan, &routes, &text),
    );
}

fn stored_private_head() -> Head {
    let head = Head::new("swe-head");
    let version = stored_private_package();
    let package = version.checked_package().unwrap();
    assert_eq!(package.body["extends"], "swe-head");
    assert!(package.closure.get("resolved").is_none());
    commit_private_hire(&head, version);
    head
}

fn commit_private_hire(head: &Head, version: LocalPersonaBytes) {
    let store = &head.runtime.store;
    let project = store
        .get_agent_row(&head.agent)
        .unwrap()
        .unwrap()
        .project_id
        .unwrap();
    let workspace = "fixture-workspace";
    store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "snapshot-fixture".into(),
            last_success_ms: 10,
            lag_ms: 0,
            projects: vec![Placement {
                project_id: project,
                workspace_id: Some(workspace.into()),
                roots: vec![],
                rootless: false,
            }],
        })
        .unwrap();

    let package = version.checked_package().unwrap();
    let resolved = hire_persona::Resolved::Local {
        package: Box::new(package),
        version: version.clone(),
        compose: true,
    };
    let prepared: PreparedSourceRevision = resolved.local_payload().unwrap().unwrap();
    store
        .commit_hire_local_persona(
            &head.activation(revision_write(&prepared)),
            &head.agent,
            &version,
            true,
        )
        .unwrap()
        .unwrap();
    let stored = store.agent_local_persona(&head.agent).unwrap().unwrap();
    assert_eq!(stored.digest, version.digest);
    assert_eq!(stored.package_json, version.package_json);
}

fn stored_private_package() -> LocalPersonaBytes {
    serde_json::from_str(include_str!(
        "../fixtures/protected-head-plans/stored-local-persona.json"
    ))
    .unwrap()
}

fn capability(
    tag: &str,
    checked: bool,
    provider: &str,
    unticked: &[&str],
) -> ConfigurationItemChange {
    ConfigurationItemChange::Set(choice(
        tag,
        checked,
        ConfigurationDelivery::Direct,
        provider,
        unticked,
    ))
}

#[tokio::test]
async fn stored_local_with_checked_inbox() {
    let head = stored_private_head();
    for (name, save) in [
        ("stored-local-unsaved", false),
        ("stored-local-saved-checked", true),
    ] {
        if save {
            head.save(
                "check-inbox",
                &[capability(INBOX, true, prefrontal_core::MODULE_ID, &[])],
            );
        }
        let (spec, plan, routes, text) = head.compose(&head.capture(), false).await;
        let selection = HeadSelection::from_plan(&plan.value).unwrap().unwrap();
        assert!(selection.contains_tool(prefrontal_core::MODULE_ID, "inbox"));
        assert_snapshot(name, &snapshot(&spec, &plan, &routes, &text));
    }
}

#[tokio::test]
async fn stored_local_with_saved_non_defaults() {
    let head = stored_private_head();
    head.save(
        "non-defaults",
        &[
            capability(INBOX, false, prefrontal_core::MODULE_ID, &[]),
            capability("code.read/v1", true, "aft", &["read"]),
        ],
    );
    let (spec, plan, routes, text) = head.compose(&head.capture(), false).await;
    let selection = HeadSelection::from_plan(&plan.value).unwrap().unwrap();
    assert!(!selection.contains_tool(prefrontal_core::MODULE_ID, "inbox"));
    assert!(!spec
        .tool_items
        .iter()
        .flat_map(|item| &item.tools)
        .any(|tool| tool.name == "read"));
    assert!(!routes.iter().any(|route| route.tool == "read"));
    assert_snapshot(
        "stored-local-saved-non-defaults",
        &snapshot(&spec, &plan, &routes, &text),
    );

    head.save(
        "unrelated-row",
        &[capability("code.search/v1", true, "aft", &[])],
    );
    assert_snapshot("stored-local-saved-non-defaults", &capture(&head).await);
}

#[test]
fn unchanged_authoring_edit_returns_old_embedded_closure() {
    use crate::persona_authoring::{dispatch, READ, SAVE};

    let head = stored_private_head();
    let store = &head.runtime.store;
    let current = store.agent_local_persona(&head.agent).unwrap().unwrap();
    let mut older = current.checked_package().unwrap();
    let sources = &mut older.closure["templates"]["sources"];
    let composed = sources["_composed"].as_str().unwrap();
    sources["_composed"] = json!(format!("Older base text.\n{composed}"));
    let older = LocalPersonaBytes::from_package(&older).unwrap();
    assert_ne!(older.digest, current.digest);
    store
        .import_local_persona_pin_for_test("older-embedded-fixture", &older)
        .unwrap();
    store
        .repoint_local_persona_pin_for_test(&head.agent, &older.digest)
        .unwrap();
    let cache =
        prefrontal_base::catalog_blob::BlobCache::for_database(&head.root().join("store.db"));
    let call =
        |method, params| dispatch(store, &Default::default(), &cache, method, params).unwrap();
    let read = call(READ, json!({"digest":older.digest}));
    let edit = call(
        SAVE,
        json!({"request_key":"unchanged-old-embedded", "digest":older.digest,
        "title":read["title"], "summary":read["summary"], "prompt":read["prompt"], "body":read["body"],
        "requires":{"packages":{"base":"9.9.9"}}}),
    );
    assert_eq!(edit["digest"], older.digest);
    assert_eq!(edit["version"], read["version"]);
    assert_eq!(store.private_personas().unwrap().len(), 2);
    assert_eq!(
        store
            .agent_local_persona(&head.agent)
            .unwrap()
            .unwrap()
            .package_json,
        older.package_json
    );
}

/// Removing `init_save`, `hire_head` and `available_models`, and making
/// meetings a persona group that built-in personas don't select, took only
/// those five tools' rows out of the archived built-in program routes.
/// Putting the rows back, in the routes' name order, gives the bytes recorded
/// before.
#[test]
fn removed_tools_changed_only_their_program_route_rows() {
    use sha2::{Digest, Sha256};
    const REMOVED: [&str; 5] = [
        "available_models",
        "hire_head",
        "init_save",
        "meeting",
        "meeting_wait",
    ];
    let row = |tool: &str| {
        format!(
            "    {{\n      \"capabilities\": [\n        \"prefrontal:head_program_tools/v1\"\n      ],\n      \"module\": \"prefrontal\",\n      \"op\": \"{tool}\",\n      \"tool\": \"{tool}\"\n    }},\n"
        )
    };
    for (name, recorded) in [
        (
            "builtin-base",
            "cc95d7c430bd5d88690dda74598722460100d49aa35b6d52c5700bc821ff973a",
        ),
        (
            "builtin-swe-head",
            "84244280b3445a70087685ee833f4fcf50ce71d860df9006d9b8b7f27fac5987",
        ),
    ] {
        let mut text =
            std::fs::read_to_string(Path::new(FIXTURES).join(format!("{name}.json"))).unwrap();
        let routes = text.find("\"program_routes\": [\n").unwrap();
        for tool in REMOVED {
            // Each route row starts with a line of four spaces and `{`; the
            // removed row goes before the first row whose tool sorts after it.
            let mut at = text[routes..].find("\n    {\n").unwrap() + routes + 1;
            loop {
                let end = text[at..].find("\n    }").unwrap() + at;
                let row_tool = text[at..end]
                    .rsplit("\"tool\": \"")
                    .next()
                    .and_then(|rest| rest.split('"').next())
                    .unwrap();
                assert_ne!(row_tool, tool, "{name} still routes {tool}");
                if row_tool > tool {
                    break;
                }
                at = text[end..].find("\n    {\n").unwrap() + end + 1;
            }
            text.insert_str(at, &row(tool));
        }
        assert_eq!(
            format!("{:x}", Sha256::digest(text.as_bytes())),
            recorded,
            "{name}"
        );
    }
}
