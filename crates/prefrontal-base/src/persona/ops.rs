//! Authenticated persona catalog operation dispatch.
//!
//! Every arm requires the transport-derived [`AuthenticatedActor`] before it
//! reads a single param; direct dispatch without a bound session identity is
//! rejected with `unauthenticated`. Failures return the common error envelope
//! as the op's RESULT value (see [`super::wire`]).

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::{collections::BTreeMap, path::Path};

use prefrontal_core::campaign::CampaignStore;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::agent_registry::ResolveSessionAgent;
use prefrontal_core_store::{
    AlfonsoCoreStore, PersonaActivationTarget, PersonaLedgerScope, PersonaRenderRecord,
    PersonaServeCorrelation, PersonaServedMaterialRecord,
};
use serde_json::{json, Value};

use super::authz::{authorize_target, classify_subject, PersonaAction};
use super::catalog::{load_catalog_role, CatalogRootInputs};
use super::revision::{MaterialPayload, StoredTemplateBundle};

/// Resumes a spec campaign's pinned role material, so a campaign's seats keep the
/// prompt revision recorded when the campaign built its work graph. Campaign code
/// implements it, and `prefrontal-core-module` installs it when it builds the runtime.
pub trait CampaignPinResumer: Send + Sync {
    /// The material pinned for `role` in `campaign_id`, checked against the live tool
    /// catalog. `None` means the campaign has no pin for that role.
    fn resume(
        &self,
        store: &dyn CampaignStore,
        campaign_id: &str,
        role: &str,
        tool_catalog: &super::ToolCatalog,
        context: Option<&super::PersonaContext>,
    ) -> Result<Option<super::role::pin::PinnedRoleMaterial>, WireError>;
}

fn require_campaign_pin_resumer(
    resumer: Option<&dyn CampaignPinResumer>,
) -> Result<&dyn CampaignPinResumer, WireError> {
    resumer.ok_or_else(|| {
        WireError::new(
            codes::PERSONA_ROLE_UNRESOLVED,
            "this campaign role can't be served: the campaign pin resumer isn't installed in this build",
        )
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedModelFamily {
    pub family: String,
    pub source: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersonaRuntimeFacts {
    pub model_family: Option<ResolvedModelFamily>,
    pub modules: BTreeMap<String, bool>,
    pub capabilities: Option<BTreeMap<String, Value>>,
}

fn apply_runtime_facts(
    context: &mut super::context::PersonaContext,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    store: &AlfonsoCoreStore,
) -> Result<(), WireError> {
    context.threads = match (
        context.agent.role.as_str(),
        context.agent.agent_id.as_deref(),
    ) {
        ("swe-head", Some(agent_id)) => store
            .runner_head_threads(agent_id)
            .map_err(persona_store_error)?,
        _ => false,
    };
    context.project = match (
        context.agent.role.as_str(),
        context.agent.agent_id.as_deref(),
    ) {
        // Limit the new hash input to probes to preserve real heads' cached prompts.
        // Widen this gate to every head at the next scheduled restart of their
        // hosts, when the head persona text starts using the project root.
        ("swe-head", Some(agent_id))
            if store
                .runner_head_is_probe(agent_id)
                .map_err(persona_store_error)? =>
        {
            head_project_root(store, agent_id)?.map(|root| super::context::ProjectContext { root })
        }
        _ => None,
    };
    let Some(runtime_facts) = runtime_facts else {
        return Ok(());
    };
    context.modules = runtime_facts.modules.clone();
    context.capabilities = runtime_facts.capabilities.clone();
    if let Some(model_family) = &runtime_facts.model_family {
        context.model.family = Some(model_family.family.clone());
    }
    Ok(())
}

fn head_project_root(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<Option<String>, WireError> {
    let agent = store.get_agent_row(agent_id).map_err(persona_store_error)?;
    if let Some(agent) = &agent {
        if let Some(workspace) = crate::head_workspace::for_rootless_head(store, agent)
            .map_err(private_workspace_read_error)?
        {
            return Ok(Some(workspace.path));
        }
    }
    let root = match store
        .runner_head_binding(agent_id)
        .map_err(persona_store_error)?
    {
        Some(binding) => Some(binding.project_root),
        None => {
            let scope = store
                .session_scope_for_agent(agent_id)
                .map_err(persona_store_error)?;
            match (agent, scope) {
                (Some(agent), Some(scope)) => {
                    crate::codemode_scope::project_key(store, &agent, &scope)
                }
                _ => None,
            }
        }
    };
    Ok(root.filter(|root| Path::new(root).is_absolute()))
}

pub(super) fn private_workspace_read_error(error: std::io::Error) -> WireError {
    tracing::warn!(%error, "could not open private head workspace for persona reads");
    WireError::new(codes::PERSONA_STORE_FAILURE, "Could not open this Fonso's private working folder to read its persona files. Try again; if it keeps failing, check the folder's permissions.").retryable()
}

#[cfg(test)]
mod project_context_tests {
    use super::*;

    #[test]
    fn real_head_context_hash_keeps_the_previous_rootless_projection() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };
        let dir = prefrontal_test_support::ScratchDir::new("persona-project-context");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "persona-project-context",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let machine = store.ensure_local_machine_binding().unwrap();
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: "Head".into(),
                tag: "head".into(),
                role: AgentRole::Head,
                project_id: Some("project-1".into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode2,
                    address_json: json!({"session": "ses_head"}).to_string(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        let project_root = prefrontal_test_support::test_absolute_path!("/real/head/project");
        let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: agent.agent_id.clone(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode2".into(),
            native_session: "ses_head".into(),
            project_root: project_root.into(),
            model: json!({"provider": "openai", "model": "gpt-5"}),
            plan: json!({}),
            plan_identity: "plan-head".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store.record_runner_head_plan(&binding, 1).unwrap();
        let previous_projection = json!({
            "agent": {"name": "Head", "agent_id": agent.agent_id, "project": "project-1", "workspace": null, "role": "swe-head"},
            "model": {"provider": "openai", "id": "gpt-5", "variant": "default"},
            "harness": {"id": "opencode", "capabilities": {"steer_native": false, "enqueue_native": false}},
            "tools": {}, "mcp": {}, "modules": {}, "demand": {"iq": 100, "eq": 90},
            "config": {"tools": {"mode": "play"}, "board": {"enabled": false}, "athena": {"enabled": false},
                "status_line": {"gh": true},
                "substrates": {"default": "opencode", "workloads": {}}},
            "env": {"os": "linux", "timezone": "UTC", "locale": "en-US"},
        });
        // Hash the old JSON projection, not the extended struct, so an added
        // serialized field or a widened gate fails the compatibility assertion.
        let previous_hash = prefrontal_core::rfc8785::sha256_hex_utf8(
            &prefrontal_core::rfc8785::canonical_json(&previous_projection).unwrap(),
        );
        let mut context = super::super::context::PersonaContext::parse(
            &previous_projection,
            super::super::context::ContextTargetKind::Agent,
        )
        .unwrap();
        assert_eq!(
            head_project_root(&store, &agent.agent_id)
                .unwrap()
                .as_deref(),
            Some(project_root)
        );
        assert_eq!(head_project_root(&store, "unknown").unwrap(), None);
        apply_runtime_facts(&mut context, None, &store).unwrap();
        assert!(context.project.is_none());
        assert_eq!(context.context_hash(), previous_hash);

        store
            .record_runner_head_plan_mode(&binding, true, 2)
            .unwrap();
        apply_runtime_facts(&mut context, None, &store).unwrap();
        assert_eq!(context.project.as_ref().unwrap().root, binding.project_root);
        assert_ne!(context.context_hash(), previous_hash);

        let mut missing_root = binding.clone();
        for root in ["", "relative/project"] {
            missing_root.project_root = root.into();
            store
                .record_runner_head_plan_mode(&missing_root, true, 3)
                .unwrap();
            apply_runtime_facts(&mut context, None, &store).unwrap();
            assert!(context.project.is_none());
            assert_eq!(context.context_hash(), previous_hash);
        }
    }
}

fn bind_mason_contract_context(
    context: &mut super::context::PersonaContext,
    task: Option<&prefrontal_core::manager::task_record::ManagerTaskRecord>,
) {
    if context.agent.role != "mason" {
        return;
    }
    // Mason's prompt is rendered for the run a send starts, so the flag must say whether
    // that send asked Broca for `submit_result`. Broca adds the tool only to a submit-tool
    // run, and a tool-less run renders the tag contract instead; reading the task's last
    // ended run here told a revived mason it had no tool and then sent it one.
    let submit_tool = task.is_some_and(|task| {
        (task.substrate.as_deref() == Some("broca") && context.harness.id == "broca"
            || task.substrate.as_deref() == Some("thalamus-opencode"))
            && crate::finalization_contract::mason_submit_tool_sent(task) == Some(true)
    });
    context
        .harness
        .capabilities
        .insert("submit_tool".into(), submit_tool);
    // Remote runs are offered only when the worker's frozen plan gives it a shell tool
    // that takes `runon`; core recorded that from the plan's preflight catalog when it
    // prepared the planned send. A task without a planned send has no such tool.
    let remote_runs = task.is_some_and(|task| {
        crate::work_run_state::parse_llm_runner_run_state(task).plan_remote_runs == Some(true)
    });
    context
        .harness
        .capabilities
        .insert("remote_runs".into(), remote_runs);
}

#[cfg(test)]
mod mason_contract_binding_tests {
    use super::*;

    /// The mason inventory context with a Broca harness: what a worker launch sends.
    fn mason_context() -> Value {
        json!({
            "agent": {"name": null, "agent_id": null, "project": null, "workspace": null, "role": "mason"},
            "model": {"provider": "openai", "id": "gpt-5.6-sol", "family": "gpt-5", "variant": "default"},
            "harness": {"id": "broca", "capabilities": {"steer_native": false, "enqueue_native": false}},
            "tools": {"ask": true, "knowhow": true, "sidekick": true},
            "mcp": {},
            "demand": {"iq": 0, "eq": 0},
            "config": {"tools": {"mode": "work"}, "board": {"enabled": false}, "athena": {"enabled": false},
                "status_line": {"gh": true},
                "substrates": {"default": "opencode", "workloads": {}}},
            "env": {"os": "darwin", "timezone": "Europe/Lisbon", "locale": "en-US"},
        })
    }

    fn submit_send() -> Value {
        json!({"prompt": "start", "structured_output": crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()})
    }

    fn legacy_send() -> Value {
        json!({"prompt": "legacy start"})
    }

    /// A revival sends a new first send after the task's last ended run. The flag must
    /// describe that send, because it starts the run the prompt is rendered for.
    #[test]
    fn revived_mason_is_told_about_the_tool_its_new_run_gets() {
        use crate::llm_runner_consumer::RecordedSend;
        // For each case: the sends Broca received after the run that ended, the send that
        // ended it, and whether the prompt now rendered (for the next run) should offer
        // `submit_result`. The last send listed is the newest Broca has.
        let cases = [
            (Vec::new(), submit_send(), true),
            (Vec::new(), legacy_send(), false),
            (vec![submit_send()], legacy_send(), true),
            (vec![legacy_send()], submit_send(), false),
        ];
        for (sends, ended, expected) in cases {
            let mut task = prefrontal_core::manager::task_record::ManagerTaskRecord {
                background_task_id: "bg_mason_contract_binding".into(),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                ..Default::default()
            };
            let mut state = crate::llm_runner_consumer::LlmRunnerRunState::default();
            state.latest_run_id = Some("run-ended".into());
            state.run_sends.insert(
                "run-ended".into(),
                RecordedSend {
                    send_id: "initial".into(),
                    request: ended.clone().into(),
                    project_root: None,
                    scope: None,
                },
            );
            state.last_send = Some(RecordedSend {
                send_id: "initial".into(),
                request: ended.into(),
                project_root: None,
                scope: None,
            });
            for (index, request) in sends.iter().cloned().enumerate() {
                state.last_send = Some(RecordedSend {
                    send_id: format!("send-{index}"),
                    request: request.into(),
                    project_root: None,
                    scope: None,
                });
            }
            task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
            let mut context = super::super::context::PersonaContext::parse(
                &mason_context(),
                super::super::context::ContextTargetKind::Role,
            )
            .unwrap();
            bind_mason_contract_context(&mut context, Some(&task));
            let label = format!("{sends:?}");
            assert_eq!(
                context.harness.capabilities.get("submit_tool"),
                Some(&expected),
                "{label}"
            );
        }
    }

    /// The same flag decides whether the served prompt asks for `submit_result` or the tag
    /// block, so a revival whose send carries the contract is told about the tool.
    #[test]
    fn revived_mason_prompt_asks_for_the_tool_its_new_run_gets() {
        for submit_tool in [true, false] {
            let rendered = render_mason_prompt(submit_tool);
            assert_eq!(
                rendered.contains("Finish by calling `submit_result` once"),
                submit_tool,
                "{rendered}"
            );
            assert_eq!(
                rendered.contains("wrapped in <alfonso_background_result> tags"),
                !submit_tool,
                "{rendered}"
            );
        }
    }

    /// A mason prompt rendered from the task record alone, as the launch renders it.
    fn render_mason_prompt(submit_tool: bool) -> String {
        use crate::llm_runner_consumer::RecordedSend;
        let request = if submit_tool {
            submit_send()
        } else {
            legacy_send()
        };
        let mut task = prefrontal_core::manager::task_record::ManagerTaskRecord {
            background_task_id: "bg_mason_revived_render".into(),
            agent: Some("mason".into()),
            substrate: Some("broca".into()),
            ..Default::default()
        };
        let mut state = crate::llm_runner_consumer::LlmRunnerRunState::default();
        state.last_send = Some(RecordedSend {
            send_id: "revival".into(),
            request: request.into(),
            project_root: None,
            scope: None,
        });
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        let row = super::super::role::inventory::find("mason").unwrap();
        let value: Value = serde_json::from_str(row.fixture.context_json).unwrap();
        let mut context = super::super::context::PersonaContext::parse(
            &value,
            super::super::context::ContextTargetKind::Role,
        )
        .unwrap();
        bind_mason_contract_context(&mut context, Some(&task));
        let mut inputs = super::super::role::RoleRootInputs::from_environment(None);
        inputs.home = std::path::PathBuf::from("/inventory-fixture-home-does-not-exist");
        inputs.workspace_id = None;
        super::super::role::embedded_base::with_test_embedded_role(
            "mason",
            row.fixture.persona_md,
            || {
                resolve_fresh_role(
                    &inputs,
                    "mason",
                    &context,
                    super::super::context::PERSONA_CONTEXT_V1,
                    None,
                )
                .unwrap()
                .2
            },
        )
    }
}

#[cfg(test)]
mod mason_contract_render_tests {
    use super::*;
    use std::path::PathBuf;

    fn render_launch(harness: &str, advertised: bool, context_version: &str) -> String {
        render_launch_with(harness, advertised, context_version, None)
    }

    /// `remote_runs` is the run state's record of whether the frozen plan's shell tool
    /// takes `runon`; `None` is a task with no planned send.
    fn render_launch_with(
        harness: &str,
        advertised: bool,
        context_version: &str,
        remote_runs: Option<bool>,
    ) -> String {
        let mut request = serde_json::json!({"work_class":"mason", "send_id":"initial"});
        if harness == "broca" {
            // `opens_session`: a launch send is the first of a fresh worker session.
            crate::llm_runner_consumer::LlmRunnerConsumer::project_send_capabilities(
                "seat",
                &mut request,
                Some(serde_json::json!({
                    "majors":[{"version":"llm-runner/v1", "ops":["session.send"]}],
                    "capabilities": if advertised { vec!["structured_output"] } else { vec![] },
                })),
                // A launch's first send opens the worker session; a later send of an
                // existing one only inherits the tool occurrences Broca already froze.
                true,
            )
            .unwrap();
        }
        assert_eq!(
            request.get("structured_output").is_some(),
            harness == "broca" && advertised
        );
        let mut task = prefrontal_core::manager::task_record::ManagerTaskRecord {
            background_task_id: "bg_mason_render".into(),
            agent: Some("mason".into()),
            substrate: Some(harness.into()),
            ..Default::default()
        };
        // What Broca adds to a run is decided by the send that starts it, and the run
        // state remembers that decision (see `LlmRunnerRunState::mason_submit_tool`). A
        // negotiation that dropped the contract, or a worker on another harness, starts a
        // run without the tool.
        let mut state = crate::llm_runner_consumer::LlmRunnerRunState::default();
        state.mason_submit_tool = Some(
            harness == "broca"
                && request
                    .get(crate::structured_output::SEND_FIELD)
                    .is_some_and(|contract| {
                        contract["mode"].as_str()
                            == Some(
                                cortexkit_role_llm_runner::structured_output::Mode::SubmitTool
                                    .as_str(),
                            )
                    }),
        );
        state.plan_remote_runs = remote_runs;
        state.journal_mason_run_send(
            Path::new("/work/repo"),
            "seat",
            crate::llm_runner_consumer::RecordedSend {
                send_id: "initial".into(),
                request: request.into(),
                project_root: None,
                scope: None,
            },
            &task,
        );
        task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
        let row = super::super::role::inventory::find("mason").unwrap();
        let mut value: Value = serde_json::from_str(row.fixture.context_json).unwrap();
        value["harness"]["id"] = serde_json::json!(harness);
        let mut context = super::super::context::PersonaContext::parse(
            &value,
            super::super::context::ContextTargetKind::Role,
        )
        .unwrap();
        bind_mason_contract_context(&mut context, Some(&task));
        let mut inputs = super::super::role::RoleRootInputs::from_environment(None);
        inputs.home = PathBuf::from("/inventory-fixture-home-does-not-exist");
        inputs.workspace_id = None;
        super::super::role::embedded_base::with_test_embedded_role(
            "mason",
            row.fixture.persona_md,
            || {
                resolve_fresh_role(&inputs, "mason", &context, context_version, None)
                    .unwrap()
                    .2
            },
        )
    }

    #[test]
    fn mason_submit_launch_renders_only_submit_contract() {
        for version in [
            super::super::context::PERSONA_CONTEXT_V1,
            super::super::context::v2::PERSONA_CONTEXT_V2,
        ] {
            let rendered = render_launch("broca", true, version);
            assert!(rendered.contains("Finish by calling `submit_result` once"));
            assert!(!rendered.contains("Finish by writing exactly one JSON object wrapped in <alfonso_background_result> tags"));
            assert!(!rendered.contains("<alfonso_background_result>"));
            assert!(!rendered.contains("{%"));
        }
    }

    #[test]
    fn mason_text_launch_renders_only_text_contract() {
        for version in [
            super::super::context::PERSONA_CONTEXT_V1,
            super::super::context::v2::PERSONA_CONTEXT_V2,
        ] {
            for harness in ["broca", "opencode", "pi"] {
                let rendered = render_launch(harness, false, version);
                assert!(
                    rendered.contains("Finish by writing exactly one JSON object wrapped in <alfonso_background_result> tags"),
                    "{harness}"
                );
                assert!(
                    rendered.contains("<alfonso_background_result>"),
                    "{harness}"
                );
                assert!(!rendered.contains("submit_result"), "{harness}");
                assert!(!rendered.contains("{%"), "{harness}");
            }
        }
    }

    /// The builds section renders exactly when the task's frozen plan recorded a shell
    /// tool that takes `runon`, whatever the harness.
    #[test]
    fn mason_builds_section_follows_the_recorded_plan_remote_runs() {
        for version in [
            super::super::context::PERSONA_CONTEXT_V1,
            super::super::context::v2::PERSONA_CONTEXT_V2,
        ] {
            for harness in ["broca", "opencode"] {
                for (recorded, expected) in
                    [(None, false), (Some(false), false), (Some(true), true)]
                {
                    let rendered = render_launch_with(harness, false, version, recorded);
                    assert_eq!(
                        rendered.contains("## Builds and tests"),
                        expected,
                        "{harness} {version} {recorded:?}"
                    );
                    assert!(!rendered.contains("{%"), "{harness}");
                }
            }
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}
use super::wire::{
    codes, AuthenticatedActor, CatalogSelector, FlushRequest, PersonaCheckRequest,
    PersonaCorrelation, PersonaMaterialRequest, PersonaRenderRequest, PersonaRenderSelector,
    RollbackRequest, WireError, OP_ACTIVE_REVISION, OP_CHECK, OP_FLUSH, OP_MATERIAL, OP_RENDER,
    OP_ROLLBACK,
};

/// Dispatch one persona wire op. `actor` is the transport-derived
/// authenticated session identity (route bind identity), never a param.
/// Always returns a RESULT value: the success shape or the error envelope.
pub fn dispatch(
    method: &str,
    params: Value,
    actor: Option<AuthenticatedActor>,
    store: &AlfonsoCoreStore,
) -> Value {
    dispatch_with_project(method, params, actor, store, None, None)
}

pub fn dispatch_with_project(
    method: &str,
    params: Value,
    actor: Option<AuthenticatedActor>,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
) -> Value {
    dispatch_with_project_and_facts(
        method,
        params,
        actor,
        store,
        project_root,
        tool_catalog,
        None,
        None,
    )
}

pub fn dispatch_with_project_and_facts(
    method: &str,
    params: Value,
    actor: Option<AuthenticatedActor>,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    campaign_pin_resumer: Option<&dyn CampaignPinResumer>,
) -> Value {
    dispatch_impl(
        method,
        params,
        actor,
        store,
        project_root,
        tool_catalog,
        runtime_facts,
        None,
        campaign_pin_resumer,
        None,
    )
}

/// Production dispatch supplies the runtime's reconciler for every activation.
pub fn dispatch_with_reconciler(
    method: &str,
    params: Value,
    actor: Option<AuthenticatedActor>,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    reconciler: &std::sync::Arc<crate::flow_reconcile::FlowReconciler>,
    campaign_pin_resumer: &dyn CampaignPinResumer,
    catalog: Option<&crate::catalog_consumer::CatalogConsumer>,
) -> Value {
    dispatch_impl(
        method,
        params,
        actor,
        store,
        project_root,
        tool_catalog,
        runtime_facts,
        Some(reconciler),
        Some(campaign_pin_resumer),
        catalog,
    )
}

fn dispatch_impl(
    method: &str,
    params: Value,
    actor: Option<AuthenticatedActor>,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    reconciler: Option<&std::sync::Arc<crate::flow_reconcile::FlowReconciler>>,
    campaign_pin_resumer: Option<&dyn CampaignPinResumer>,
    catalog: Option<&crate::catalog_consumer::CatalogConsumer>,
) -> Value {
    let outcome = match method {
        OP_MATERIAL => persona_material(
            actor.as_ref(),
            &params,
            store,
            project_root,
            tool_catalog,
            runtime_facts,
            reconciler,
            campaign_pin_resumer,
            catalog,
        ),
        OP_RENDER => persona_render(
            actor.as_ref(),
            &params,
            store,
            project_root,
            tool_catalog,
            runtime_facts,
        ),
        OP_CHECK => persona_check(actor.as_ref(), &params, store, project_root, tool_catalog),
        OP_ACTIVE_REVISION => persona_active_revision(actor.as_ref(), &params, store),
        OP_FLUSH => {
            let actor = require_catalog_actor(actor.as_ref(), OP_FLUSH);
            actor.and_then(|actor| {
                FlushRequest::parse(&params).and_then(|request| match reconciler {
                    Some(reconciler) => super::ledger::flush_with_reconciler(
                        actor,
                        request,
                        store,
                        tool_catalog,
                        reconciler,
                    ),
                    None => super::ledger::flush(actor, request, store, tool_catalog),
                })
            })
        }
        OP_ROLLBACK => {
            let actor = require_catalog_actor(actor.as_ref(), OP_ROLLBACK);
            actor.and_then(|actor| {
                RollbackRequest::parse(&params)
                    .and_then(|request| super::ledger::rollback(actor, request, store))
            })
        }
        other => Err(WireError::new(
            codes::INVALID_REQUEST,
            format!("`{other}` is not a persona wire op"),
        )),
    };
    match outcome {
        Ok(value) => value,
        Err(error) => error.envelope(),
    }
}

/// Catalog management ops need an actor before any authority question can be
/// asked. `unauthenticated` means no identity is bound;
/// `persona_unauthorized` means a bound identity lacks authority.
fn require_catalog_actor<'a>(
    actor: Option<&'a AuthenticatedActor>,
    action: &'static str,
) -> Result<&'a AuthenticatedActor, WireError> {
    actor.ok_or_else(|| {
        WireError::new(
            codes::UNAUTHENTICATED,
            format!("persona.{action} requires a transport-derived authenticated session identity"),
        )
    })
}

fn persona_active_revision(
    actor: Option<&AuthenticatedActor>,
    params: &Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, WireError> {
    let actor = require_catalog_actor(actor, OP_ACTIVE_REVISION)?;
    super::ledger::authorize_operator(actor, store, OP_ACTIVE_REVISION)?;
    let invalid = || {
        WireError::new(
            "invalid_params",
            "persona.active_revision takes only {targets: [\"agent:<agent_id>\", ...]}, with 1 to 200 agent targets.",
        )
    };
    let object = params.as_object().ok_or_else(invalid)?;
    if object.len() != 1 {
        return Err(invalid());
    }
    let targets = object
        .get("targets")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    if targets.is_empty() || targets.len() > 200 {
        return Err(invalid());
    }
    let targets = targets
        .iter()
        .map(|target| {
            let target = target.as_str().ok_or_else(invalid)?;
            if !matches!(
                CatalogSelector::parse(target),
                Ok(CatalogSelector::Agent(_))
            ) {
                return Err(invalid());
            }
            Ok(target.to_string())
        })
        .collect::<Result<Vec<_>, WireError>>()?;
    let revisions = store
        .active_persona_revisions(&targets)
        .map_err(persona_store_error)?;
    Ok(json!({ "revisions": revisions }))
}
fn store_error(message: String) -> WireError {
    // Store failures are transient infrastructure conditions, not input or
    // authorization outcomes: mark retryable and keep internals out of details.
    let mut error = WireError::new(codes::STORE_ERROR, message);
    error.retryable = true;
    error
}
// ── op arms ─────────────────────────────────────────────────────────────────

fn record_spawn_context(
    correlation: &PersonaCorrelation,
    context: &super::context::PersonaContext,
) {
    if let PersonaCorrelation::Session { session_id, .. } = correlation {
        super::role::pin::record_spawn_context(session_id, context.clone());
    }
}

fn role_root_inputs_for_route(
    actor: &AuthenticatedActor,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
) -> Result<(super::role::RoleRootInputs, bool), WireError> {
    let route_agent_id = match store
        .resolve_live_agent_id_by_session_id(&actor.session_id)
        .map_err(|error| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()))?
    {
        ResolveSessionAgent::Live(agent_id) => Some(agent_id),
        ResolveSessionAgent::NotFound => None,
        ResolveSessionAgent::Ambiguous => {
            return Err(WireError::new(
                codes::INVALID_REQUEST,
                "route session has an ambiguous agent binding",
            ));
        }
    };
    let target = route_agent_id
        .as_deref()
        .map(|agent_id| store.persona_route_scope(agent_id))
        .transpose()
        .map_err(|error| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()))?
        .flatten();

    let mut inputs = super::role::RoleRootInputs::from_environment(project_root);
    inputs.project_id = target.as_ref().and_then(|target| target.0.clone());
    inputs.workspace_id = target.and_then(|target| target.1);
    Ok((inputs, route_agent_id.is_some()))
}

fn bind_role_context_to_route(
    actor: &AuthenticatedActor,
    request: &mut PersonaMaterialRequest,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
) -> Result<super::role::RoleRootInputs, WireError> {
    bind_role_scope_for_route(actor, &mut request.context, store, project_root)
}

/// Bind a role context's scope identity to the route the same way serving does, so a
/// caller that needs the served context hash ahead of time (campaign pin minting)
/// computes it over the bound context rather than its pre-bind claim.
pub fn bind_role_scope_for_route(
    actor: &AuthenticatedActor,
    context: &mut super::context::PersonaContext,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
) -> Result<super::role::RoleRootInputs, WireError> {
    let (mut inputs, registered) = role_root_inputs_for_route(actor, store, project_root)?;
    // A registered route session is authoritative for its project and workspace: a
    // claim that disagrees is refused. Worker sessions and module-internal dispatch
    // have no registry row, so the route derives nothing; there the caller's claim
    // (the parent task's project, supplied by the module itself) stands, because
    // the override roots already come from the route origin and the claim only
    // names the scope identity.
    for (field, claim, derived) in [
        (
            "project",
            context.agent.project.as_deref(),
            inputs.project_id.as_deref(),
        ),
        (
            "workspace",
            context.agent.workspace.as_deref(),
            inputs.workspace_id.as_deref(),
        ),
    ] {
        if registered && claim.is_some() && claim != derived {
            return Err(WireError::new(
                codes::INVALID_REQUEST,
                format!("context.agent.{field} conflicts with the route-derived binding"),
            ));
        }
    }

    if !registered {
        inputs.project_id = context.agent.project.clone();
    }
    if !registered {
        inputs.workspace_id = context.agent.workspace.clone();
    }
    context.agent.project = inputs.project_id.clone();
    context.agent.workspace = inputs.workspace_id.clone();
    Ok(inputs)
}

/// Wildcard admitting every value of an activation field on a role base.
const ROLE_ACTIVATION_ANY: &str = "any";

pub fn require_role_admissible(
    loaded: &super::role::LoadedRole,
    context: &super::context::PersonaContext,
) -> Result<(), WireError> {
    let model_family = context.model.family.as_deref().unwrap_or_default();
    let harness = context.harness.id.as_str();
    // Roles are worker prompts that must follow the router wherever it sends them, so
    // a role base may list `model_family: any` (and `harness: any`) to admit every
    // route; an explicit family or harness stays an exact match.
    if loaded.manifest.activation.contexts.iter().any(|context| {
        (context.model_family == ROLE_ACTIVATION_ANY || context.model_family == model_family)
            && (context.harness == ROLE_ACTIVATION_ANY || context.harness == harness)
    }) {
        Ok(())
    } else {
        Err(WireError::new(
            codes::PERSONA_CONTEXT_NOT_ADMISSIBLE,
            "persona context is outside the activation allowlist",
        ))
    }
}

fn resolve_fresh_role(
    inputs: &super::role::RoleRootInputs,
    role: &str,
    context: &super::context::PersonaContext,
    context_version: &str,
    tool_catalog: Option<&super::ToolCatalog>,
) -> Result<
    (
        super::role::LoadedRole,
        super::revision::PreparedSourceRevision,
        String,
        String,
    ),
    (WireError, String),
> {
    let derived_contract = super::role::contract::derive_contract(role);
    let contract_text = derived_contract.as_ref().map(|c| c.rendered.as_str());
    let capture = super::role::capture_role_sources(inputs, role).map_err(|failure| {
        let failing_source_hash = super::revision::sha256_hex_bytes(
            format!("{}:{}", failure.code, failure.message).as_bytes(),
        );
        (
            WireError::new(failure.code, failure.message).with_details(failure.details),
            failing_source_hash,
        )
    })?;
    let capture = capture.ok_or_else(|| {
        let message = format!("catalog role `{role}` was not found");
        (
            WireError::new(codes::PERSONA_UNKNOWN_ROLE, &message),
            super::revision::sha256_hex_bytes(message.as_bytes()),
        )
    })?;
    let mut captured_bytes = Vec::new();
    for layer in &capture.layers {
        captured_bytes.extend_from_slice(&layer.persona_md_bytes);
        for (name, bytes) in &layer.fragments {
            captured_bytes.extend_from_slice(name.as_bytes());
            captured_bytes.extend_from_slice(bytes);
        }
    }
    let failing_source_hash = super::revision::sha256_hex_bytes(captured_bytes.as_slice());

    let mut loaded = super::role::compose_role(capture, tool_catalog).map_err(|failure| {
        (
            WireError::new(failure.code, failure.message).with_details(failure.details),
            failing_source_hash.clone(),
        )
    })?;
    require_role_admissible(&loaded, context)
        .map_err(|failure| (failure, failing_source_hash.clone()))?;
    super::role::check::validate_captured_role(&mut loaded, context_version, tool_catalog)
        .map_err(|failure| {
            (
                WireError::new(failure.code, failure.message).with_details(failure.details),
                failing_source_hash.clone(),
            )
        })?;
    let prepared = super::role::prepare_role_revision(inputs, &loaded).map_err(|error| {
        (
            WireError::new(codes::PERSONA_PARSE_FAILURE, error.to_string()),
            failing_source_hash.clone(),
        )
    })?;
    let context_val = super::context::v2::inject_contract(context, contract_text);
    let rendered_bytes = loaded.render_material(&context_val).map_err(|failure| {
        (
            WireError::new(failure.code, failure.message).with_details(failure.details),
            failing_source_hash.clone(),
        )
    })?;

    if context_version == super::context::v2::PERSONA_CONTEXT_V2
        && !super::role::contract::is_frozen_prose_role(role)
        && super::role::waiver::find_contract_frozen_waiver(role).is_none()
    {
        if let Some(contract_text) = contract_text {
            super::role::contract::verifier::verify_verbatim_contiguous_delivery(
                &rendered_bytes,
                contract_text,
            )
            .map_err(|error| {
                (
                    WireError::new(codes::PERSONA_RENDER_FAILURE, error.to_string()),
                    failing_source_hash.clone(),
                )
            })?;
        }
    }

    let material_hash = super::revision::sha256_hex_bytes(rendered_bytes.as_bytes());
    Ok((loaded, prepared, rendered_bytes, material_hash))
}

fn persona_material(
    actor: Option<&AuthenticatedActor>,
    params: &Value,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    reconciler: Option<&std::sync::Arc<crate::flow_reconcile::FlowReconciler>>,
    campaign_pin_resumer: Option<&dyn CampaignPinResumer>,
    catalog: Option<&crate::catalog_consumer::CatalogConsumer>,
) -> Result<Value, WireError> {
    let actor = require_catalog_actor(actor, OP_MATERIAL)?;
    if params.get("delivery").is_some()
        && params
            .get("correlation")
            .and_then(|correlation| correlation.get("session_id"))
            .and_then(Value::as_str)
            != Some(actor.session_id.as_str())
    {
        return Err(WireError::new(
            codes::PERSONA_UNAUTHORIZED,
            "persona delivery correlation must belong to the caller session",
        ));
    }
    let (forwarded, ticket) = crate::persona_render::prepare_material_request(params)
        .map_err(|message| WireError::new(codes::INVALID_REQUEST, message))?;
    let outcome = persona_material_inner(
        Some(actor),
        &forwarded,
        store,
        project_root,
        tool_catalog,
        runtime_facts,
        super::authz::CampaignPinAuthority::ExternalSession,
        crate::sidekick::task_role_pin::CallPinAuthority::ExternalSession {
            session_id: &actor.session_id,
        },
        None,
        reconciler,
        campaign_pin_resumer,
        catalog,
    )
    .map(|mut response| {
        // The workspace section sits after the persona material and before the
        // environment suffix the delivery ticket appends below.
        serve_workspace_prompt(actor, &forwarded, store, project_root, &mut response);
        response
    });
    match (outcome, ticket) {
        (Ok(response), Some(ticket)) => Ok(crate::persona_render::finish_material_response(
            response, &ticket,
        )),
        (Err(error), Some(ticket)) => {
            crate::persona_render::fail_material_request(&ticket);
            Err(error)
        }
        (outcome, None) => outcome,
    }
}

/// Append the workspace prompt of the served project's workspace, pinned per
/// session (or per invocation for correlation-only callers) at first serve.
/// Never fails the serve: every problem degrades to material without the
/// workspace section.
fn serve_workspace_prompt(
    actor: &AuthenticatedActor,
    params: &Value,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    response: &mut Value,
) {
    use super::workspace_prompt::{
        apply_to_response, pinned_document, workspace_root_for_project, WorkspaceAudience,
        WorkspaceRootLookup,
    };
    let Ok(request) = PersonaMaterialRequest::parse(params) else {
        return;
    };
    let Some(audience) = WorkspaceAudience::for_target(&request.target) else {
        return;
    };
    let pin_key = match &request.correlation {
        PersonaCorrelation::Session { session_id, .. } => format!("session:{session_id}"),
        PersonaCorrelation::Invocation { invocation_id } => format!("invocation:{invocation_id}"),
    };
    let lookup = match served_project_id(actor, &request, store, project_root) {
        Some(project_id) => workspace_root_for_project(&project_id),
        None => WorkspaceRootLookup::Known(None),
    };
    let document = pinned_document(&pin_key, lookup);
    let Some(digest) = apply_to_response(response, Some(audience), document.as_deref()) else {
        return;
    };
    if let super::PersonaTarget::Agent { .. } = &request.target {
        let Some(target) = request.target.canonical_id() else {
            return;
        };
        if let Err(error) = store.record_persona_served_workspace_digest(
            &store_correlation(&request.correlation),
            &target,
            &digest,
        ) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: workspace prompt digest was not recorded for {target}: {error}"
            );
        }
    }
}

/// The project whose workspace a serve belongs to. A registered route session
/// answers with its agent's project. A worker session answers with its task's
/// repository project (so a mason in a worktree outside the workspace folder
/// still belongs to it), else its parent agent's project. Otherwise the
/// caller's context claim stands, as it does for role scope binding.
fn served_project_id(
    actor: &AuthenticatedActor,
    request: &PersonaMaterialRequest,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
) -> Option<String> {
    if let Ok((inputs, true)) = role_root_inputs_for_route(actor, store, project_root) {
        return inputs.project_id;
    }
    worker_task_project(store, &actor.session_id).or_else(|| request.context.agent.project.clone())
}

fn worker_task_project(store: &AlfonsoCoreStore, session_id: &str) -> Option<String> {
    use prefrontal_core::manager::ManagerTaskStore;
    let task = store.get_task_by_session(session_id).ok().flatten()?;
    let hint = task
        .worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|meta| {
            meta.get("projectIdHint")
                .and_then(Value::as_str)
                .map(str::to_string)
        });
    if hint.is_some() {
        return hint;
    }
    let parent = task.parent_session_id?;
    match store.resolve_live_agent_id_by_session_id(&parent).ok()? {
        ResolveSessionAgent::Live(agent_id) => store
            .persona_route_scope(&agent_id)
            .ok()
            .flatten()
            .and_then(|scope| scope.0),
        _ => None,
    }
}

/// Private preparation retained with consult completion inputs, never published by capture.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CapturedCampaignRoleMaterial {
    #[serde(flatten)]
    pub pin: prefrontal_core::campaign::CampaignRolePinRecord,
    // Older completion inputs contain only a pin and must remain recoverable.
    #[serde(default)]
    pub good_revision: Option<prefrontal_core::store::role_good_revision::RoleGoodRevisionRecord>,
}

impl std::ops::Deref for CapturedCampaignRoleMaterial {
    type Target = prefrontal_core::campaign::CampaignRolePinRecord;

    fn deref(&self) -> &Self::Target {
        &self.pin
    }
}

/// Resolve fire material without publishing pins or good history. Admission owns publication.
pub fn capture_campaign_role_material(
    actor: &AuthenticatedActor,
    params: &Value,
    store: &AlfonsoCoreStore,
    project_root: &Path,
    tool_catalog: &super::ToolCatalog,
    campaign_id: &str,
) -> Result<CapturedCampaignRoleMaterial, WireError> {
    let mut captured = None;
    campaign_role_material(
        actor,
        params,
        store,
        project_root,
        tool_catalog,
        campaign_id,
        Some(&mut captured),
        None,
    )?;
    captured.ok_or_else(|| {
        WireError::new(
            codes::PERSONA_ROLE_UNRESOLVED,
            "fire material capture produced no role",
        )
    })
}

/// Core-only campaign material entrypoint. External persona routes always use
/// session lineage; an actor here supplies rendering context, not pin authority.
pub fn campaign_role_material(
    actor: &AuthenticatedActor,
    params: &Value,
    store: &AlfonsoCoreStore,
    project_root: &Path,
    tool_catalog: &super::ToolCatalog,
    campaign_id: &str,
    capture: Option<&mut Option<CapturedCampaignRoleMaterial>>,
    campaign_pin_resumer: Option<&dyn CampaignPinResumer>,
) -> Result<Value, WireError> {
    persona_material_inner(
        Some(actor),
        params,
        store,
        Some(project_root),
        Some(tool_catalog),
        None,
        super::authz::CampaignPinAuthority::InternalCapture { campaign_id },
        crate::sidekick::task_role_pin::CallPinAuthority::ExternalSession {
            session_id: &actor.session_id,
        },
        capture.map(|output| (campaign_id, output)),
        None,
        campaign_pin_resumer,
        None,
    )
}

/// Core may resolve and resume role material only for the supplied `call_id`.
/// The external persona route uses the authenticated session instead; request
/// fields cannot grant access to a core-owned call.
pub fn call_role_material(
    actor: &AuthenticatedActor,
    params: &Value,
    store: &AlfonsoCoreStore,
    project_root: &Path,
    tool_catalog: &super::ToolCatalog,
    call_id: &str,
    reconciler: &std::sync::Arc<crate::flow_reconcile::FlowReconciler>,
) -> Result<Value, WireError> {
    persona_material_inner(
        Some(actor),
        params,
        store,
        Some(project_root),
        Some(tool_catalog),
        None,
        super::authz::CampaignPinAuthority::ExternalSession,
        crate::sidekick::task_role_pin::CallPinAuthority::InternalCall { call_id },
        None,
        Some(reconciler),
        None,
        None,
    )
}

/// `persona.material` for a head agent whose identity the caller already
/// proved from a core-owned scope stamp (the `system_text` fetch on core's
/// tool route). The fetch route carries no session the registry resolves to
/// the agent (a Broca head's residence names a lineage, not a session), so the
/// subject is the stamped agent itself instead of a classification of the
/// route session; the target check still refuses any target but that agent.
///
/// The material is rendered exactly as the ordinary agent path renders it
/// (applied revision, admissibility, render), but the serve is recorded under the
/// correlation `correlation_for(material_hash)`. Keying the record on what
/// was served means a fetch that serves the same bytes as an earlier one
/// under the same key writes nothing: the turn-start `digest_only` check of
/// an unchanged persona costs no store write, while a changed persona is
/// recorded once.
pub fn scoped_agent_material(
    agent_id: &str,
    params: &Value,
    store: &AlfonsoCoreStore,
    _tool_catalog: Option<&super::ToolCatalog>,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    _reconciler: &std::sync::Arc<crate::flow_reconcile::FlowReconciler>,
    _catalog: Option<&crate::catalog_consumer::CatalogConsumer>,
    correlation_for: impl FnOnce(&str) -> String,
) -> Result<Value, WireError> {
    scoped_head_material(
        agent_id,
        params,
        store,
        runtime_facts,
        None,
        None,
        correlation_for,
    )
}

pub fn scoped_head_material(
    agent_id: &str,
    params: &Value,
    store: &AlfonsoCoreStore,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    head_identity: Option<super::context::HeadPersonaAgent>,
    plan_options: Option<&prefrontal_core_store::agent_configuration::PersonaOptionValues>,
    correlation_for: impl FnOnce(&str) -> String,
) -> Result<Value, WireError> {
    let mut request = PersonaMaterialRequest::parse(params)?;
    let subject = super::authz::PersonaSubject::AgentSelf {
        agent_id: agent_id.to_owned(),
    };
    authorize_target(&subject, PersonaAction::Material, &request.target)?;
    if !matches!(request.target, super::PersonaTarget::Agent { .. }) {
        return Err(WireError::new(
            codes::INVALID_REQUEST,
            "scoped agent material serves registered agent targets only",
        ));
    }
    let target = request
        .target
        .canonical_id()
        .expect("registered agent material has a durable target");
    let render = render_agent_material(
        &mut request,
        &target,
        store,
        runtime_facts,
        head_identity,
        plan_options,
    )?;
    let correlation = PersonaServeCorrelation::Invocation {
        invocation_id: correlation_for(&render.material_hash),
    };
    let served = record_agent_serve(
        &request,
        &correlation,
        &target,
        render,
        store,
        runtime_facts,
    )?;
    Ok(material_response(&served))
}

/// Fill in a registered head's template context without changing its active
/// revision or adding a render history row. The caller supplies the option values.
pub fn hydrate_head_context(
    context: &mut super::PersonaContext,
    store: &AlfonsoCoreStore,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    head_identity: Option<super::context::HeadPersonaAgent>,
) -> Result<(), WireError> {
    context.user = Some(
        store
            .user_profile_context(context.agent.project.as_deref())
            .map_err(persona_store_error)?,
    );
    apply_runtime_facts(context, runtime_facts, store)?;
    if let Some(head_identity) = head_identity {
        head_identity.apply(&mut context.agent);
    }
    Ok(())
}

/// Render a proposed plan's persona for comparison with the running head's
/// prompt. Neither the active persona revision nor the serve history changes.
pub fn render_candidate_head_material(
    params: &Value,
    store: &AlfonsoCoreStore,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    head_identity: super::context::HeadPersonaAgent,
    revision: &prefrontal_core_store::PersonaRevisionWrite,
    plan_options: Option<&prefrontal_core_store::agent_configuration::PersonaOptionValues>,
) -> Result<Value, WireError> {
    let mut request = PersonaMaterialRequest::parse(params)?;
    hydrate_head_context(&mut request.context, store, runtime_facts, None)?;
    require_admissible(&revision.payload_json, &request)?;
    let declarations = revision_option_declarations(&revision.payload_json)?;
    request.context.options = super::manifest::effective_options(&declarations, plan_options);
    head_identity.apply(&mut request.context.agent);
    let context = request.context.canonical_value();
    let mut context_hash = request.context.context_hash();
    let templates = serde_json::from_str::<StoredTemplateBundle>(&revision.template_bundle_json)
        .map_err(persona_store_error)?;
    let mut bytes = super::TemplateBundle::from(templates)
        .render(&context)
        .map_err(template_wire_error)?;
    if request.context.agent.reports.is_some() {
        let role = include_str!("workspace-head-role.md");
        context_hash = prefrontal_core::rfc8785::canonical_digest(
            &json!({"context": context_hash, "workspace_role": role}),
        )
        .map_err(persona_store_error)?;
        let mut section = super::TemplateBundle::new("workspace-head-role.md");
        section.add_source("workspace-head-role.md", role);
        bytes.push_str("\n\n");
        bytes.push_str(&section.render(&context).map_err(template_wire_error)?);
    }
    Ok(
        json!({"source_revision_hash": revision.source_revision_hash, "context_hash": context_hash, "bytes_utf8": bytes}),
    )
}

/// Render the stored revision the head's applied plan is using.
/// Publication stores the render if necessary and pins it for replay.
fn render_agent_material(
    request: &mut PersonaMaterialRequest,
    target: &str,
    store: &AlfonsoCoreStore,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    head_identity: Option<super::context::HeadPersonaAgent>,
    plan_options: Option<&prefrontal_core_store::agent_configuration::PersonaOptionValues>,
) -> Result<PersonaRenderRecord, WireError> {
    if request.target.agent_id().is_some() {
        request.context.user = Some(
            store
                .user_profile_context(request.context.agent.project.as_deref())
                .map_err(persona_store_error)?,
        );
    }
    apply_runtime_facts(&mut request.context, runtime_facts, store)?;
    let active = match request.target.agent_id() {
        Some(agent) => super::ledger::applied_head_revision(store, agent)?,
        None => store
            .active_persona_revision(target)
            .map_err(persona_store_error)?,
    };
    let source_revision_hash = active.ok_or_else(|| {
        WireError::new(
            "persona_not_ready",
            "This Fonso's persona isn't applied to its plan yet. It's served with the plan once the Fonso starts.",
        )
    })?;
    let revision = store
        .persona_revision(&source_revision_hash)
        .map_err(persona_store_error)?
        .ok_or_else(|| {
            WireError::new(
                codes::PERSONA_UNKNOWN_REVISION,
                "active persona revision was not found",
            )
        })?;
    require_admissible(&revision.payload_json, request)?;
    let declarations = revision_option_declarations(&revision.payload_json)?;
    request.context.options = render_options(
        store,
        request.target.agent_id(),
        &declarations,
        plan_options,
        &source_revision_hash,
    )?;

    // Keep the selected persona role for wire validation and catalog lookup.
    // Templates and their cache key use the registered agent's actual role.
    if let Some(identity) = head_identity {
        identity.apply(&mut request.context.agent);
    }

    let workspace_role = request
        .context
        .agent
        .reports
        .is_some()
        .then_some(include_str!("workspace-head-role.md"));
    let mut context_hash = request.context.context_hash();
    if let Some(role) = workspace_role {
        // A shared seat section is not part of the selected persona revision.
        // Include its source in the cache key so section edits invalidate old renders.
        context_hash = prefrontal_core::rfc8785::canonical_digest(
            &json!({"context": context_hash, "workspace_role": role}),
        )
        .map_err(persona_store_error)?;
    }
    if let Some(render) = store
        .persona_render(&source_revision_hash, &context_hash)
        .map_err(persona_store_error)?
    {
        return Ok(render);
    }
    let templates = serde_json::from_str::<StoredTemplateBundle>(&revision.template_bundle_json)
        .map_err(|error| persona_store_error(error.to_string()))?;
    let context = request.context.canonical_value();
    let mut bytes_utf8 = super::TemplateBundle::from(templates)
        .render(&context)
        .map_err(template_wire_error)?;
    if let Some(role) = workspace_role {
        let mut section = super::TemplateBundle::new("workspace-head-role.md");
        section.add_source("workspace-head-role.md", role);
        bytes_utf8.push_str("\n\n");
        bytes_utf8.push_str(&section.render(&context).map_err(template_wire_error)?);
    }
    let material_hash = MaterialPayload::new(
        source_revision_hash.clone(),
        context_hash.clone(),
        bytes_utf8.clone(),
    )
    .material_hash();
    Ok(PersonaRenderRecord {
        source_revision_hash,
        context_hash,
        material_hash,
        bytes_utf8,
        created_at: now_ms(),
    })
}

fn persona_material_inner(
    actor: Option<&AuthenticatedActor>,
    params: &Value,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
    runtime_facts: Option<&PersonaRuntimeFacts>,
    campaign_authority: super::authz::CampaignPinAuthority<'_>,
    call_authority: crate::sidekick::task_role_pin::CallPinAuthority<'_>,
    capture: Option<(&str, &mut Option<CapturedCampaignRoleMaterial>)>,
    _reconciler: Option<&std::sync::Arc<crate::flow_reconcile::FlowReconciler>>,
    campaign_pin_resumer: Option<&dyn CampaignPinResumer>,
    _catalog: Option<&crate::catalog_consumer::CatalogConsumer>,
) -> Result<Value, WireError> {
    let actor = require_catalog_actor(actor, OP_MATERIAL)?;
    let mut request = PersonaMaterialRequest::parse(params)?;
    if let crate::sidekick::task_role_pin::CallPinAuthority::InternalCall { call_id } =
        call_authority
    {
        if super::role::dispatch_unit_key(&request.correlation) != format!("call:{call_id}") {
            return Err(WireError::new(
                codes::PERSONA_ROLE_PIN_FORBIDDEN,
                "internal call authority belongs to a different dispatch unit",
            ));
        }
    }
    let subject = classify_subject(actor, store)?;
    authorize_target(&subject, PersonaAction::Material, &request.target)?;

    let correlation = store_correlation(&request.correlation);

    if matches!(
        &request.target,
        super::PersonaTarget::UnregisteredAgent { .. }
    ) {
        apply_runtime_facts(&mut request.context, runtime_facts, store)?;
        let response =
            render_unregistered_agent_material(&mut request, project_root, tool_catalog)?;
        record_spawn_context(&request.correlation, &request.context);
        return Ok(response);
    }

    // The role path is selected by the parsed target, not by the optional top-level
    // `kind`: the OpenCode host expresses roles as `target: {kind: "role", role}` with
    // no top-level flag, and keying on the flag sent every such request down the
    // agent path (no active revision, so every worker turn refused).
    if request.kind == Some(super::wire::PersonaKind::Role)
        || matches!(request.target, super::PersonaTarget::Role { .. })
    {
        if matches!(&request.target, super::PersonaTarget::Role { .. }) {
            let role_id = request.target.role().to_string();
            let role = role_id.as_str();
            if role == "mason" {
                let task = match &request.correlation {
                    PersonaCorrelation::Session { session_id, .. } => {
                        store.get_task_by_session(session_id)
                    }
                    PersonaCorrelation::Invocation { invocation_id } => {
                        store.get_task(invocation_id.strip_prefix("lane:").unwrap_or(invocation_id))
                    }
                }
                .map_err(|error| store_error(error.to_string()))?;
                bind_mason_contract_context(&mut request.context, task.as_ref());
            }
            let unit_key = super::role::dispatch_unit_key(&request.correlation);
            let campaign_inputs = if let Some(campaign_id) = unit_key.strip_prefix("campaign:") {
                let inputs = bind_role_context_to_route(actor, &mut request, store, project_root)?;
                super::authz::authorize_campaign_pin(
                    actor,
                    &subject,
                    campaign_authority,
                    store,
                    campaign_id,
                )?;
                Some(inputs)
            } else {
                None
            };
            let unit_lock = super::role::pin::store::dispatch_unit_lock(&unit_key);
            let _unit_guard = unit_lock.lock().unwrap_or_else(|error| error.into_inner());

            if let Some(call_id) = unit_key.strip_prefix("call:") {
                crate::sidekick::task_role_pin::authorize_call_pin(call_authority, call_id)?;
            }

            if capture.is_none() {
                let pinned = if let Some(session_id) = unit_key.strip_prefix("session:") {
                    super::role::pin::get_spawn_pin(session_id, role)
                } else if let Some(bg_task_id) = unit_key.strip_prefix("lane:") {
                    crate::sidekick::task_role_pin::get_lane_pin(bg_task_id, role)
                } else if let Some(call_id) = unit_key.strip_prefix("call:") {
                    crate::sidekick::task_role_pin::get_authorized_call_pin(
                        call_authority,
                        call_id,
                        role,
                    )
                } else {
                    None
                };
                if let Some(pinned) = pinned {
                    pinned.require_admissible(Some(&request.context), tool_catalog)?;
                    let resp = super::role::get_served_dispatch_material(&unit_key, role)
                        .unwrap_or_else(|| pinned.wire_response(now_ms()));
                    super::role::record_served_dispatch_material(&unit_key, role, resp.clone());
                    if unit_key.starts_with("session:") {
                        record_spawn_context(&request.correlation, &request.context);
                    }
                    return Ok(resp);
                }
            }

            // Campaigns resume durable pins against the live tool catalog rather than
            // reusing an in-memory served response.
            if capture.is_none() && unit_key.starts_with("campaign:") {
                let campaign_id = unit_key.strip_prefix("campaign:").unwrap();
                let tool_catalog = tool_catalog.ok_or_else(|| {
                    WireError::new(
                        codes::TOOL_CATALOG_UNAVAILABLE,
                        "campaign role resume requires the authoritative live tool catalog",
                    )
                })?;
                if let Some(pinned) = require_campaign_pin_resumer(campaign_pin_resumer)?.resume(
                    store,
                    campaign_id,
                    role,
                    tool_catalog,
                    Some(&request.context),
                )? {
                    return Ok(pinned.wire_response(now_ms()));
                }
            }

            apply_runtime_facts(&mut request.context, runtime_facts, store)?;
            let inputs = match campaign_inputs {
                Some(inputs) => inputs,
                None => bind_role_context_to_route(actor, &mut request, store, project_root)?,
            };
            let resolution_scope = super::role::derive_resolution_scope(&inputs);

            let derived_contract = super::role::contract::derive_contract(role);
            let contract_hash = derived_contract
                .as_ref()
                .map(|c| c.contract_hash.clone())
                .unwrap_or_default();
            let context_hash = request.context.context_hash();

            let resolution_attempt = resolve_fresh_role(
                &inputs,
                role,
                &request.context,
                &request.context_version,
                tool_catalog,
            );

            let served_at = now_ms();
            let mut prospective_good = None;
            let (
                source_revision_hash,
                top_tier,
                rendered_bytes,
                material_hash,
                source_capture_json,
            ) = match resolution_attempt {
                Ok((loaded, prepared, rendered_bytes, material_hash)) => {
                    let top_tier = prepared
                        .payload
                        .layers
                        .last()
                        .map(|l| l.tier.as_str())
                        .unwrap_or("base")
                        .to_string();
                    let snapshot =
                        super::role::good::ComposedSourceSnapshot::from_capture(&loaded.capture);
                    let tier_hashes: Vec<(String, String)> = prepared
                        .payload
                        .layers
                        .iter()
                        .map(|l| (l.tier.clone(), l.sha256.clone()))
                        .collect();
                    let good_record =
                        prefrontal_core::store::role_good_revision::RoleGoodRevisionRecord {
                            role_id: role.to_string(),
                            resolution_scope: resolution_scope.clone(),
                            source_revision_hash: prepared.source_revision_hash.clone(),
                            tier_hashes,
                            contract_hash: contract_hash.clone(),
                            rendered_digest: material_hash.clone(),
                            composed_source_snapshot: snapshot.to_json(),
                            served_at,
                        };
                    prospective_good = Some(good_record);

                    (
                        prepared.source_revision_hash,
                        top_tier,
                        rendered_bytes,
                        material_hash,
                        snapshot.to_json(),
                    )
                }
                Err((failure, failing_source_hash)) => {
                    // A refused role dispatch is invisible to the operator unless the
                    // fresh failure is logged here: the walk that follows reports only
                    // its own outcome, and the host sees a single refusal code.
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: persona role `{role}` fresh resolution failed: code={} message={} details={} scope={resolution_scope}",
                        failure.code, failure.message, failure.details
                    );
                    if failure.code == codes::PERSONA_CONTEXT_NOT_ADMISSIBLE
                        || failure.code == super::role::contract::sections::ROLE_TEMPLATE_INVALID
                    {
                        return Err(failure);
                    }
                    // A retired catalog role (an older host bundle still asks for it)
                    // is served from its newest good edition in any scope; the walk
                    // below carries that bridge. Every other role needs a retained
                    // edition in this scope to fall back on.
                    let retired_with_history = if failure.code == codes::PERSONA_UNKNOWN_ROLE {
                        match prefrontal_core::store::role_good_revision::RoleGoodRevisionStore::newest_role_good_any_scope(store, role) {
                            Err(error) if error.contains("missing persona source digest") => return Err(persona_store_error(error)),
                            Ok(record) => record.is_some(),
                            Err(_) => false,
                        }
                    } else {
                        false
                    };
                    if !retired_with_history
                        && super::role::good::fetch_good_revisions(
                            Some(store),
                            role,
                            &resolution_scope,
                        )
                        .map_err(persona_store_error)?
                        .is_empty()
                    {
                        return Err(failure);
                    }

                    let error_message = failure.message.clone();
                    let walk_result =
                        super::role::good::history::walk_good_history_and_render_admitted(
                            Some(store),
                            &inputs,
                            role,
                            &resolution_scope,
                            &request.context,
                            &request.context_version,
                            tool_catalog,
                        )
                        .map_err(|error| match error {
                            super::role::good::history::HistoryWalkError::Store(error) => {
                                persona_store_error(error)
                            }
                            super::role::good::history::HistoryWalkError::Resolution(Some(
                                attempted,
                            )) => {
                                super::role::attempted_resolution::to_persona_role_unresolved_error(
                                    &attempted,
                                )
                            }
                            super::role::good::history::HistoryWalkError::Resolution(None) => {
                                WireError::new(
                                    codes::PERSONA_CONTEXT_NOT_ADMISSIBLE,
                                    "no retained role candidate admits the frozen context",
                                )
                            }
                        })?;

                    if capture.is_none() {
                        super::role::good::log_degraded_once(
                            role,
                            &failing_source_hash,
                            &walk_result.source_revision_hash,
                            &error_message,
                        );
                        super::role::good::record_degraded_notice(
                            role,
                            &walk_result.source_revision_hash,
                            &failing_source_hash,
                            &error_message,
                        );
                    }

                    (
                        walk_result.source_revision_hash,
                        walk_result.top_tier,
                        walk_result.bytes_utf8,
                        walk_result.rendered_digest,
                        walk_result.source_capture_json,
                    )
                }
            };

            let mut pinned = super::role::pin::PinnedRoleMaterial::new(
                role,
                &source_revision_hash,
                &top_tier,
                &context_hash,
                &contract_hash,
                &material_hash,
                &rendered_bytes,
                served_at,
            );
            pinned.source_capture_json = Some(source_capture_json.clone());

            if let Some((campaign_id, output)) = capture {
                let mut record = pinned.as_campaign_record(campaign_id);
                record.context_version = Some(request.context_version.clone());
                record.context_json = Some(request.context.canonical_json());
                record.source_capture_json = Some(source_capture_json);
                *output = Some(CapturedCampaignRoleMaterial {
                    pin: record,
                    good_revision: prospective_good,
                });
                return Ok(Value::Null);
            }

            let served_pinned = if unit_key.starts_with("session:") {
                let session_id = unit_key.strip_prefix("session:").unwrap();
                super::role::pin::record_spawn_pin(session_id, role, pinned)
            } else if unit_key.starts_with("lane:") {
                let bg_task_id = unit_key.strip_prefix("lane:").unwrap();
                crate::sidekick::task_role_pin::set_lane_pin(bg_task_id, role, pinned.clone());
                pinned
            } else if unit_key.starts_with("call:") {
                let call_id = unit_key.strip_prefix("call:").unwrap();
                crate::sidekick::task_role_pin::set_call_pin(
                    call_authority,
                    call_id,
                    role,
                    pinned.clone(),
                )?;
                pinned
            } else if unit_key.starts_with("campaign:") {
                let campaign_id = unit_key.strip_prefix("campaign:").unwrap();
                let mut record = pinned.as_campaign_record(campaign_id);
                record.context_version = Some(request.context_version.clone());
                record.context_json = Some(request.context.canonical_json());
                record.source_capture_json = Some(source_capture_json);
                store
                    .persist_campaign_role_pin(&record)
                    .map_err(|e| WireError::new(codes::PERSONA_STORE_FAILURE, e.to_string()))?;
                let tool_catalog = tool_catalog.ok_or_else(|| {
                    WireError::new(
                        codes::TOOL_CATALOG_UNAVAILABLE,
                        "campaign role publication requires the authoritative live tool catalog",
                    )
                })?;
                match require_campaign_pin_resumer(campaign_pin_resumer)?.resume(
                    store,
                    campaign_id,
                    role,
                    tool_catalog,
                    Some(&request.context),
                )? {
                    Some(served) => served,
                    None => {
                        // Publication is write-once. A retired disk pin can
                        // still occupy the row, but dispatch uses current material.
                        let retained_disk_pin = store
                            .get_campaign_role_pin(campaign_id, role)
                            .map_err(|e| {
                                WireError::new(codes::PERSONA_STORE_FAILURE, e.to_string())
                            })?
                            .map(super::role::pin::PinnedRoleMaterial::from)
                            .is_some_and(|pin| pin.has_disk_capture());
                        if !retained_disk_pin {
                            return Err(WireError::new(
                                codes::PERSONA_STORE_FAILURE,
                                "campaign role pin disappeared after insert",
                            ));
                        }
                        pinned
                    }
                }
            } else {
                pinned
            };

            let response = super::role::material_from_inventory(
                role,
                &served_pinned.source_revision_hash,
                &served_pinned.context_hash,
                &served_pinned.contract_hash,
                &super::role::cache_identity::role_material_hash(
                    &served_pinned.source_revision_hash, &served_pinned.context_hash,
                    &served_pinned.contract_hash, &served_pinned.bytes_utf8,
                ),
                &served_pinned.bytes_utf8,
            )
            .map(|material| material.wire_response(served_at))
            .unwrap_or_else(|| {
                json!({
                    "target": request
                        .target
                        .canonical_id()
                        .expect("role material has a durable target"),
                    "source_revision_hash": served_pinned.source_revision_hash,
                    "context_hash": served_pinned.context_hash,
                    "contract_hash": served_pinned.contract_hash,
                    "material_hash": super::role::cache_identity::role_material_hash(&served_pinned.source_revision_hash, &served_pinned.context_hash, &served_pinned.contract_hash, &served_pinned.bytes_utf8),
                    "bytes_utf8": served_pinned.bytes_utf8,
                    "served_at": served_at,
                })
            });
            if let Some(good) = prospective_good {
                super::role::retention::publish_good_revision(store, good);
            }
            if !unit_key.starts_with("campaign:") {
                super::role::record_served_dispatch_material(&unit_key, role, response.clone());
            }
            record_spawn_context(&request.correlation, &request.context);
            return Ok(response);
        }
    }

    let target = request
        .target
        .canonical_id()
        .expect("registered agent material has a durable target");
    if let Some(served) = store
        .persona_served_material(&correlation, &target)
        .map_err(persona_store_error)?
    {
        record_spawn_context(&request.correlation, &request.context);
        return Ok(material_response(&served));
    }
    let render = render_agent_material(&mut request, &target, store, runtime_facts, None, None)?;
    let served = record_agent_serve(
        &request,
        &correlation,
        &target,
        render,
        store,
        runtime_facts,
    )?;
    record_spawn_context(&request.correlation, &request.context);
    Ok(material_response(&served))
}

fn record_agent_serve(
    request: &PersonaMaterialRequest,
    correlation: &PersonaServeCorrelation,
    target: &str,
    render: PersonaRenderRecord,
    store: &AlfonsoCoreStore,
    runtime_facts: Option<&PersonaRuntimeFacts>,
) -> Result<PersonaServedMaterialRecord, WireError> {
    let family_source = runtime_facts
        .and_then(|facts| facts.model_family.as_ref())
        .map(|family| family.source.as_str())
        .unwrap_or("inbound");
    store
        .record_persona_serve_with_family(
            correlation,
            target,
            render,
            request.context.model.family.as_deref(),
            Some(family_source),
            now_ms(),
        )
        .map_err(persona_store_error)
}

fn render_unregistered_agent_material(
    request: &mut PersonaMaterialRequest,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
) -> Result<Value, WireError> {
    if matches!(
        request.target.role(),
        "alfonso"
            | "alfonso-say"
            | "swe-head"
            | "base"
            | "cortexkit.persona-swe-head"
            | "cortexkit.persona-base"
    ) {
        return Err(WireError::new(
            "persona_not_ready",
            "This Fonso's persona isn't applied to its plan yet. It's served with the plan once the Fonso starts.",
        ));
    }
    let mut inputs = CatalogRootInputs::from_environment(project_root);
    inputs.agent_id = None;
    inputs.workspace_id = request.context.agent.workspace.clone();
    let loaded = load_catalog_role(&inputs, request.target.role(), tool_catalog)
        .map_err(|failure| {
            WireError::new(failure.code, failure.message).with_details(failure.details)
        })?
        .ok_or_else(|| WireError::new(codes::PERSONA_UNKNOWN_ROLE, "catalog role was not found"))?;
    let prepared = super::revision::prepare_loaded_revision(&inputs, &loaded)
        .map_err(|error| WireError::new(codes::PERSONA_PARSE_FAILURE, error.to_string()))?;
    require_admissible(&prepared.payload.canonical_json(), request)?;
    request.context.options = super::manifest::effective_options(&loaded.manifest.options, None);
    let context_hash = request.context.context_hash();
    let bytes_utf8 = prepared
        .templates
        .render(&request.context.canonical_value())
        .map_err(template_wire_error)?;
    let material_hash = MaterialPayload::new(
        prepared.source_revision_hash.clone(),
        context_hash.clone(),
        bytes_utf8.clone(),
    )
    .material_hash();
    Ok(json!({
        "bytes_utf8": bytes_utf8,
        "source_revision_hash": prepared.source_revision_hash,
        "context_hash": context_hash,
        "material_hash": material_hash,
    }))
}

fn persona_render(
    actor: Option<&AuthenticatedActor>,
    params: &Value,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
    runtime_facts: Option<&PersonaRuntimeFacts>,
) -> Result<Value, WireError> {
    let actor = require_catalog_actor(actor, OP_RENDER)?;
    let mut request = PersonaRenderRequest::parse(params)?;
    apply_runtime_facts(&mut request.context, runtime_facts, store)?;
    let subject = classify_subject(actor, store)?;
    authorize_target(&subject, PersonaAction::Render, &request.target)?;

    if matches!(request.target, super::PersonaTarget::Role { .. }) {
        if !matches!(request.selector, PersonaRenderSelector::Staged) {
            return Err(WireError::new(
                codes::PERSONA_UNKNOWN_REVISION,
                "role previews require staged sources",
            ));
        }
        let inputs = bind_role_scope_for_route(actor, &mut request.context, store, project_root)?;
        let role = request.target.role();
        let (_, prepared, bytes_utf8, _) = resolve_fresh_role(
            &inputs,
            role,
            &request.context,
            &request.context_version,
            tool_catalog,
        )
        .map_err(|(error, _)| error)?;
        let contract_hash = super::role::contract::derive_contract(role)
            .map(|c| c.contract_hash)
            .unwrap_or_default();
        let context_hash = request.context.context_hash();
        let material_hash = super::role::cache_identity::role_material_hash(
            &prepared.source_revision_hash,
            &context_hash,
            &contract_hash,
            &bytes_utf8,
        );
        return Ok(
            json!({"bytes_utf8": bytes_utf8, "source_revision_hash": prepared.source_revision_hash, "context_hash": context_hash, "contract_hash": contract_hash, "material_hash": material_hash}),
        );
    }

    let (source_revision_hash, templates, declarations) = match &request.selector {
        PersonaRenderSelector::Staged => {
            let inputs = if let Some(agent_id) = request.target.agent_id() {
                let target = store
                    .expand_persona_targets(&prefrontal_core_store::PersonaLedgerScope::Agent(
                        agent_id.to_string(),
                    ))
                    .map_err(persona_store_error)?
                    .into_iter()
                    .next()
                    .ok_or_else(|| {
                        WireError::new(
                            codes::PERSONA_UNKNOWN_ROLE,
                            "registered target was not found",
                        )
                    })?;
                super::ledger::roots_for_target(store, &target)?.ok_or_else(|| {
                    WireError::new(
                        "project_directory_absent",
                        "target project directory is absent",
                    )
                })?
            } else {
                CatalogRootInputs::from_environment(project_root)
            };
            let loaded = load_catalog_role(&inputs, request.target.role(), tool_catalog)
                .map_err(|failure| {
                    WireError::new(failure.code, failure.message).with_details(failure.details)
                })?
                .ok_or_else(|| {
                    WireError::new(codes::PERSONA_UNKNOWN_ROLE, "catalog role was not found")
                })?;
            let prepared = super::revision::prepare_loaded_revision(&inputs, &loaded)
                .map_err(|error| WireError::new(codes::PERSONA_PARSE_FAILURE, error.to_string()))?;
            (
                prepared.source_revision_hash,
                prepared.templates,
                loaded.manifest.options,
            )
        }
        PersonaRenderSelector::SourceRevisionHash(hash) => {
            historical_templates(store, hash, &request.target, &subject)?
        }
        PersonaRenderSelector::ActivationId(activation_id) => {
            let event = store
                .persona_activation_event(activation_id)
                .map_err(persona_store_error)?
                .ok_or_else(|| {
                    WireError::new(
                        codes::PERSONA_UNKNOWN_REVISION,
                        "persona activation was not found",
                    )
                })?;
            let hash = event
                .changes
                .iter()
                .find(|change| {
                    request
                        .target
                        .canonical_id()
                        .as_ref()
                        .is_some_and(|target| change.target == *target)
                })
                .map(|change| change.new_source_revision_hash.as_str())
                .ok_or_else(|| {
                    WireError::new(
                        codes::PERSONA_UNKNOWN_REVISION,
                        "persona activation does not contain the requested target",
                    )
                })?;
            historical_templates(store, hash, &request.target, &subject)?
        }
    };
    request.context.options = render_options(
        store,
        request.target.agent_id(),
        &declarations,
        None,
        &source_revision_hash,
    )?;
    let context_hash = request.context.context_hash();
    let bytes_utf8 = templates
        .render(&request.context.canonical_value())
        .map_err(template_wire_error)?;
    let material_hash = MaterialPayload::new(
        source_revision_hash.clone(),
        context_hash.clone(),
        bytes_utf8.clone(),
    )
    .material_hash();
    Ok(json!({
        "bytes_utf8": bytes_utf8,
        "source_revision_hash": source_revision_hash,
        "context_hash": context_hash,
        "material_hash": material_hash,
    }))
}

fn historical_templates(
    store: &AlfonsoCoreStore,
    source_revision_hash: &str,
    target: &super::PersonaTarget,
    subject: &super::authz::PersonaSubject,
) -> Result<
    (
        String,
        super::TemplateBundle,
        Vec<super::manifest::PersonaOption>,
    ),
    WireError,
> {
    if matches!(subject, super::authz::PersonaSubject::AgentSelf { .. }) {
        super::ledger::require_revision_association(
            store,
            source_revision_hash,
            &target.canonical_id().unwrap_or_default(),
        )?;
    }
    let role = target.role();
    let revision = store
        .persona_revision(source_revision_hash)
        .map_err(persona_store_error)?
        .ok_or_else(|| {
            WireError::new(
                codes::PERSONA_UNKNOWN_REVISION,
                "persona source revision was not found",
            )
        })?;
    if revision.role != role {
        return Err(WireError::new(
            codes::INVALID_REQUEST,
            "persona revision role does not match target role",
        ));
    }
    let stored = serde_json::from_str::<StoredTemplateBundle>(&revision.template_bundle_json)
        .map_err(|error| persona_store_error(error.to_string()))?;
    let declarations = revision_option_declarations(&revision.payload_json)?;
    Ok((revision.source_revision_hash, stored.into(), declarations))
}

fn revision_option_declarations(
    payload_json: &str,
) -> Result<Vec<super::manifest::PersonaOption>, WireError> {
    let payload: Value = serde_json::from_str(payload_json).map_err(persona_store_error)?;
    super::manifest::revision_options(&payload["manifest"]).map_err(persona_store_error)
}

fn render_options(
    store: &AlfonsoCoreStore,
    agent_id: Option<&str>,
    declarations: &[super::manifest::PersonaOption],
    plan_options: Option<&prefrontal_core_store::agent_configuration::PersonaOptionValues>,
    source_revision_hash: &str,
) -> Result<prefrontal_core_store::agent_configuration::PersonaOptionValues, WireError> {
    use crate::forwarding_provider::system_text::{OPTIONS_PARAM, OPTIONS_REVISION_PARAM};

    if declarations.is_empty() {
        return Ok(Default::default());
    }
    if let Some(plan_options) = plan_options {
        return Ok(super::manifest::effective_options(
            declarations,
            Some(plan_options),
        ));
    }
    let binding = agent_id
        .map(|agent_id| store.runner_head_binding(agent_id))
        .transpose()
        .map_err(persona_store_error)?
        .flatten();
    let options_for_revision = |plan: &Value| {
        let params = &plan["system_text_items"].as_array()?.iter().find(|item| {
            item["provider"]
                .as_str()
                .is_some_and(prefrontal_core::is_self)
        })?["params"];
        let stamped = params[OPTIONS_REVISION_PARAM].as_str();
        (stamped == Some(source_revision_hash))
            .then(|| params.get(OPTIONS_PARAM).cloned())
            .flatten()
    };
    let applied = if let Some(binding) = binding {
        // An accepted option-only update is already authoritative for this
        // revision. A different persona's options must wait for its plan.
        if let Some(options) = options_for_revision(&binding.plan) {
            Some(options)
        } else {
            let plan = crate::fetch_plan::head_selection::applied_head_plan(store, &binding)
                .map_err(persona_store_error)?;
            options_for_revision(&plan)
        }
    } else {
        None
    };
    let applied = applied
        .map(serde_json::from_value)
        .transpose()
        .map_err(persona_store_error)?;
    Ok(super::manifest::effective_options(
        declarations,
        applied.as_ref(),
    ))
}

fn require_admissible(
    payload_json: &str,
    request: &PersonaMaterialRequest,
) -> Result<(), WireError> {
    let payload: Value = serde_json::from_str(payload_json)
        .map_err(|error| persona_store_error(error.to_string()))?;
    let contexts = payload
        .pointer("/manifest/activation/contexts")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            WireError::new(
                codes::PERSONA_STORE_FAILURE,
                "persona revision activation allowlist is unavailable",
            )
        })?;
    if activation_allows(
        contexts,
        request.context.model.family.as_deref().unwrap_or_default(),
        &request.context.harness.id,
    ) {
        Ok(())
    } else {
        Err(WireError::new(
            codes::PERSONA_CONTEXT_NOT_ADMISSIBLE,
            "persona context is outside the activation allowlist",
        ))
    }
}

/// Agent-arm admissibility. The same `any` wildcard the role arm honours applies
/// here: the head persona activates on every route (a Pi session on a Qwen
/// route is the same Alfonso), so a stored revision declaring `any` admits it.
fn activation_allows(contexts: &[Value], model_family: &str, harness: &str) -> bool {
    let field_allows = |context: &Value, key: &str, actual: &str| {
        matches!(
            context.get(key).and_then(Value::as_str),
            Some(declared) if declared == ROLE_ACTIVATION_ANY || declared == actual
        )
    };
    contexts.iter().any(|context| {
        field_allows(context, "model_family", model_family)
            && field_allows(context, "harness", harness)
    })
}

#[cfg(test)]
mod activation_allows_tests {
    use super::activation_allows;
    use serde_json::json;

    /// The stored Alfonso base declares `any`/`any`; a Pi session on a Qwen route
    /// (a family no enumeration listed) must be admitted, and an explicit pair
    /// stays an exact match.
    #[test]
    fn any_wildcard_admits_every_family_and_harness_on_the_agent_arm() {
        let wildcard = vec![json!({ "model_family": "any", "harness": "any" })];
        assert!(activation_allows(&wildcard, "qwen", "pi"));
        assert!(activation_allows(&wildcard, "unknown", "opencode"));
        let explicit = vec![json!({ "model_family": "gpt-5", "harness": "opencode" })];
        assert!(activation_allows(&explicit, "gpt-5", "opencode"));
        assert!(!activation_allows(&explicit, "qwen", "pi"));
        let half = vec![json!({ "model_family": "any", "harness": "opencode" })];
        assert!(activation_allows(&half, "qwen", "opencode"));
        assert!(!activation_allows(&half, "qwen", "pi"));
    }
}

fn store_correlation(correlation: &PersonaCorrelation) -> PersonaServeCorrelation {
    match correlation {
        PersonaCorrelation::Session {
            session_id,
            turn_id,
        } => PersonaServeCorrelation::Session {
            session_id: session_id.clone(),
            turn_id: turn_id.clone(),
        },
        PersonaCorrelation::Invocation { invocation_id } => PersonaServeCorrelation::Invocation {
            invocation_id: invocation_id.clone(),
        },
    }
}

fn material_response(served: &PersonaServedMaterialRecord) -> Value {
    json!({
        "bytes_utf8": served.bytes_utf8,
        "source_revision_hash": served.source_revision_hash,
        "context_hash": served.context_hash,
        "material_hash": served.material_hash,
    })
}

fn template_wire_error(error: super::TemplateFailure) -> WireError {
    WireError::new(error.code, error.message).with_details(error.details)
}

fn persona_store_error(error: impl std::fmt::Display) -> WireError {
    let message = error.to_string();
    if message == "persona_correlation_target_mismatch" {
        return WireError::new(
            "persona_correlation_target_mismatch",
            "correlation already belongs to another persona target",
        );
    }
    WireError::new(codes::PERSONA_STORE_FAILURE, message).retryable()
}

#[cfg(test)]
mod catalog_serve_tests {
    use super::*;

    fn null_agent_context() -> Value {
        json!({
            "agent": {
                "name": null,
                "agent_id": null,
                "project": null,
                "workspace": null,
                "role": "swe-head",
            },
            "model": {
                "provider": "openai",
                "id": "gpt-5.6-sol",
                "family": "gpt-5",
                "variant": "default",
            },
            "harness": {
                "id": "opencode",
                "capabilities": { "enqueue_native": false, "steer_native": false },
            },
            "tools": {},
            "mcp": {},
            "demand": { "iq": 100, "eq": 90 },
            "config": {
                "tools": { "mode": "work" },
                "board": { "enabled": false },
                "athena": { "enabled": false },
                "status_line": { "gh": false },
                "substrates": { "default": "opencode", "workloads": {} },
            },
            "env": { "os": "darwin", "timezone": "UTC", "locale": "en-US" },
        })
    }

    #[test]
    fn persona_material_recomputes_a_pruned_render_with_identical_bytes() {
        use prefrontal_core_store::{
            PersonaActivationInput, PersonaPointerWrite, PersonaRetentionConfig,
            PersonaRevisionWrite,
        };

        let scratch = prefrontal_test_support::ScratchDir::new("persona-render-retention");
        let db = scratch.path().join("store.db");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "persona-render-retention",
                db.to_string_lossy(),
            ))
            .unwrap();
        let connection = rusqlite::Connection::open(&db).unwrap();
        connection.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('test-machine','remote','never_paired')", []).unwrap();
        connection.execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES ('agent-one','agent-one','head','head','project-one','test-machine','opencode','{\"session\":\"material-session\"}',1,'live',1,1)", [],
        ).unwrap();
        drop(connection);

        let revision = "a".repeat(64);
        store.commit_persona_activation(&PersonaActivationInput {
            actor_subject: "operator".into(), actor_id: "operator-session".into(),
            selector: "agent:agent-one".into(), reason: "activate test fixture".into(), created_at: 1,
            changes: vec![PersonaPointerWrite { target: "agent:agent-one".into(), role: "mason".into(), source_revision_hash: revision.clone() }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: revision.clone(), role: "mason".into(),
                payload_json: r#"{"manifest":{"activation":{"contexts":[{"model_family":"gpt-5","harness":"opencode"}]}}}"#.into(),
                template_bundle_json: r#"{"entry":"main","sources":{"main":"Material for {{ agent.name }}"},"allowed_includes":[],"allowed_extends":[]}"#.into(),
                created_at: 1,
            }],
            renders: vec![], fail_after_pointer_writes: None,
        }).unwrap();
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "INSERT INTO catalog_plan_applied VALUES (?1,?2)",
                    [
                        "agent-one",
                        &serde_json::to_string(
                            &prefrontal_core_store::catalog_plan::Signature::default(),
                        )
                        .unwrap(),
                    ],
                )
            })
            .unwrap();

        let actor = AuthenticatedActor {
            session_id: "material-session".into(),
        };
        let mut context = null_agent_context();
        context["agent"] = json!({"name":"agent-one", "agent_id":"agent-one", "role":"mason", "project":null, "workspace":null});
        let serve = |turn: &str| {
            let request = json!({
                "context_version":"persona-context/v1", "kind":"agent",
                "target":{"kind":"agent", "role":"mason", "agent_id":"agent-one"},
                "context":context, "correlation":{"session_id":"material-session", "turn_id":turn},
            });
            persona_material(
                Some(&actor),
                &request,
                &store,
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .unwrap()
        };
        let first = serve("first");
        assert_eq!(first["bytes_utf8"], "Material for agent-one");
        let observed_at = now_ms();
        let pruning = store
            .run_persona_retention(
                PersonaRetentionConfig::default(),
                observed_at + 15 * 86_400_000,
            )
            .unwrap();
        assert_eq!(
            (
                pruning.served_material_deleted,
                pruning.render_cache_deleted
            ),
            (1, 1)
        );
        let context_hash = first["context_hash"].as_str().unwrap();
        assert!(store
            .persona_render(&revision, context_hash)
            .unwrap()
            .is_none());

        let second = serve("second");
        assert_eq!(first, second);
        assert!(store
            .persona_render(&revision, context_hash)
            .unwrap()
            .is_some());
    }

    #[test]
    fn unregistered_head_cannot_serve_a_persona_without_an_applied_plan() {
        let _guard = crate::knowhow::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "persona-unregistered-arm-{}-{nonce}",
            std::process::id()
        ));
        let home = root.join("home");
        std::fs::create_dir_all(&home).unwrap();
        let previous_home = std::env::var_os("HOME");
        std::env::set_var("HOME", &home);
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "persona-unregistered-arm",
                root.join("store.db").to_string_lossy(),
            ))
            .unwrap();
        store
            .cache_user_profile(
                "",
                &json!({"token":"profile", "user":{"address_as":"Mira"}}),
            )
            .unwrap();
        let before = store.persona_ledger_counts().unwrap();

        let response = persona_material(
            Some(&AuthenticatedActor {
                session_id: "session-without-registry-row".into(),
            }),
            &json!({
                "context_version": "persona-context/v1",
                "kind": "agent",
                "target": { "kind": "agent", "role": "swe-head" },
                "context": null_agent_context(),
                "correlation": { "session_id": "session-without-registry-row", "turn_id": "turn-1" },
            }),
            &store,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap_err();

        assert_eq!(response.code, "persona_not_ready");
        assert_eq!(store.persona_ledger_counts().unwrap(), before);
        if let Some(previous_home) = previous_home {
            std::env::set_var("HOME", previous_home);
        } else {
            std::env::remove_var("HOME");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn material_context_outside_activation_allowlist_is_refused() {
        let contexts = vec![json!({"model_family": "claude", "harness": "opencode"})];
        assert!(activation_allows(&contexts, "claude", "opencode"));
        assert!(!activation_allows(&contexts, "gpt", "opencode"));
        assert!(!activation_allows(&contexts, "claude", "broca"));
    }
}

fn expanded_check_scope(request: &PersonaCheckRequest) -> Option<PersonaLedgerScope> {
    if request.kind == Some(super::wire::PersonaKind::Role) {
        return None;
    }
    match request.selector.as_ref()? {
        CatalogSelector::Agent(id) => Some(PersonaLedgerScope::Agent(id.clone())),
        CatalogSelector::Project(id) => Some(PersonaLedgerScope::Project(id.clone())),
        CatalogSelector::Workspace(id) => Some(PersonaLedgerScope::Workspace(id.clone())),
        CatalogSelector::Global => Some(PersonaLedgerScope::Global),
        CatalogSelector::Role(_) => None,
    }
}

fn check_agent_catalog_item(
    role: &str,
    inputs: &CatalogRootInputs,
    target: Option<&PersonaActivationTarget>,
    tool_catalog: Option<&super::ToolCatalog>,
    reports: &mut Vec<Value>,
    diagnostics: &mut Vec<Value>,
) {
    match super::catalog::loader::load_catalog_role(inputs, role, tool_catalog) {
        Ok(Some(bundle)) => {
            let mut agent_diagnostics = Vec::new();
            super::catalog::check::check_loaded_role_for_target(
                &bundle,
                target,
                &mut agent_diagnostics,
            );
            let is_valid = agent_diagnostics
                .iter()
                .all(|diagnostic| diagnostic.code == super::catalog::check::PREFLIGHT_DEFERRED);
            let diagnostic_json: Vec<Value> = agent_diagnostics
                .iter()
                .map(|diagnostic| {
                    json!({
                        "level": "error",
                        "code": diagnostic.code,
                        "message": diagnostic.message,
                    })
                })
                .collect();
            reports.push(json!({
                "role": role,
                "target": target.map(|target| target.target.as_str()),
                "agent_id": target.and_then(|target| target.agent_id.as_deref()),
                "project": target.and_then(|target| target.project_id.as_deref()),
                "workspace": target.and_then(|target| target.workspace_id.as_deref()),
                "persona_kind": "agent",
                "status": if is_valid { "valid" } else { "invalid" },
                "diagnostics": diagnostic_json,
            }));
            for diagnostic in agent_diagnostics {
                if diagnostic.code != super::catalog::check::PREFLIGHT_DEFERRED {
                    diagnostics.push(json!({
                        "role": diagnostic.role,
                        "target": target.map(|target| target.target.as_str()),
                        "code": diagnostic.code,
                        "message": diagnostic.message,
                        "details": diagnostic.details,
                    }));
                }
            }
        }
        Ok(None) => diagnostics.push(json!({
            "role": role,
            "target": target.map(|target| target.target.as_str()),
            "code": codes::PERSONA_UNKNOWN_ROLE,
            "message": format!("catalog role `{role}` was not found"),
            "details": {},
        })),
        Err(failure) => {
            let diagnostic = super::catalog::check::from_catalog_failure(role, failure);
            diagnostics.push(json!({
                "role": diagnostic.role,
                "target": target.map(|target| target.target.as_str()),
                "code": diagnostic.code,
                "message": diagnostic.message,
                "details": diagnostic.details,
            }));
        }
    }
}

fn persona_check(
    actor: Option<&AuthenticatedActor>,
    params: &Value,
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&super::ToolCatalog>,
) -> Result<Value, WireError> {
    let actor = require_catalog_actor(actor, OP_CHECK)?;
    let request = PersonaCheckRequest::parse(params)?;
    let subject = super::ledger::authorize_check(actor, request.selector.as_ref(), store)?;
    let scoped_role =
        subject.subject != "operator" && matches!(request.selector, Some(CatalogSelector::Role(_)));
    // The hiree permission covers workspace roles, not role files in an
    // arbitrary route directory. The registry supplies the workspace below.
    let project_root = if scoped_role { None } else { project_root };

    let has_selector =
        request.selector.is_some() && !matches!(request.selector, Some(CatalogSelector::Global));
    let target_id = request
        .selector
        .as_ref()
        .and_then(|selector| match selector {
            CatalogSelector::Role(id) | CatalogSelector::Agent(id) => Some(id.as_str()),
            CatalogSelector::Project(id) | CatalogSelector::Workspace(id) => Some(id.as_str()),
            CatalogSelector::Global => None,
        });
    let discovery_kind = match request.selector.as_ref() {
        Some(CatalogSelector::Role(_)) => Some(super::wire::PersonaKind::Role),
        _ => request.kind,
    };

    let expanded_scope = expanded_check_scope(&request);
    let expanded_targets = expanded_scope
        .as_ref()
        .map(|scope| {
            super::ledger::expand_selected_targets(store, scope).map(|expansion| expansion.targets)
        })
        .transpose()?;
    let discovered = if expanded_targets.is_some()
        && !matches!(request.selector, Some(CatalogSelector::Global))
    {
        Vec::new()
    } else {
        super::discovery::discover_staged_items(
            project_root,
            discovery_kind,
            has_selector,
            target_id,
        )
    };

    let (role_inputs, _) = role_root_inputs_for_route(actor, store, project_root)?;
    let agent_inputs = super::catalog::CatalogRootInputs::from_environment(project_root);
    let mut reports = Vec::new();
    let mut diagnostics = Vec::new();

    if let Some(targets) = expanded_targets {
        if targets.is_empty() && !matches!(request.selector, Some(CatalogSelector::Global)) {
            diagnostics.push(json!({
                "role": target_id,
                "code": codes::PERSONA_UNKNOWN_ROLE,
                "message": "persona selector did not match a registered target",
                "details": {},
            }));
        }
        for target in targets {
            let Some(inputs) = super::ledger::roots_for_target(store, &target)? else {
                reports.push(json!({"target": target.target, "status": "skipped", "code": "project_directory_absent"}));
                continue;
            };
            check_agent_catalog_item(
                &target.role,
                &inputs,
                Some(&target),
                tool_catalog,
                &mut reports,
                &mut diagnostics,
            );
        }
    }

    for item in discovered {
        match item.kind {
            super::wire::PersonaKind::Role => {
                match super::role::check::check_role(&role_inputs, &item.id, tool_catalog) {
                    Ok(success) => {
                        reports.push(json!({
                            "role": item.id,
                            "persona_kind": "role",
                            "status": "valid",
                            "layers": success.layers,
                            "diagnostics": [],
                        }));
                    }
                    Err(failure) => {
                        reports.push(json!({
                            "role": item.id,
                            "persona_kind": "role",
                            "status": failure.status,
                            "diagnostics": [{
                                "level": "error",
                                "code": failure.code,
                                "message": failure.message,
                            }],
                        }));
                        diagnostics.push(json!({
                            "role": item.id,
                            "code": failure.code,
                            "message": failure.message,
                            "details": failure.details,
                        }));
                    }
                }
            }
            super::wire::PersonaKind::Agent => {
                let mut inputs = agent_inputs.clone();
                inputs.agent_id = Some(item.id.clone());
                check_agent_catalog_item(
                    &item.id,
                    &inputs,
                    None,
                    tool_catalog,
                    &mut reports,
                    &mut diagnostics,
                );
            }
        }
    }

    let all_valid = diagnostics
        .iter()
        .all(|diagnostic| diagnostic["code"] == super::catalog::check::PREFLIGHT_DEFERRED)
        && (!has_selector || !reports.is_empty())
        && reports.iter().all(|report| report["status"] == "valid");
    Ok(json!({
        "ok": all_valid,
        "roles": reports,
        "diagnostics": diagnostics,
        "all_valid": all_valid,
    }))
}
