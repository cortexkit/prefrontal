use std::sync::Arc;

use prefrontal_base::flow_relay::{FlowScopeDirectory, HeadScope};
use prefrontal_core_store::AlfonsoCoreStore;

use super::*;
use crate::fetch_plan::plan::FetchPlan;
use crate::runner_head::{
    AdoptRequest, RunnerHeadPort, OP_HOST_START, OP_SESSION_ADOPT, OP_SESSION_SEND,
};
use crate::runner_head_runtime::{movable_session, RunnerHeadPlanTarget};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RunnerReply {
    Accept,
    AcceptWithCatalogPlan,
    AcceptWithConfiguredPlan,
    WithoutHostStart,
    RefuseStart,
    RefuseSend,
    NoteOutcomeUnknown,
    /// A module doesn't answer the runner when the first message goes out.
    NoteWaitsForModule,
    NoteWaitsForSpending(&'static str, i64),
    NoteSpendingWaitExpired(&'static str),
    Busy,
    /// A module that the persona needs doesn't say what it checks.
    CapabilityUnserved,
    /// A module doesn't answer while the plan is composed.
    ProviderLate,
}

pub async fn finish(
    manager: &ManagerRuntime,
    request: HireRequest,
    checks: &dyn HireChecks,
    proposer: Option<&str>,
    reply: RunnerReply,
) -> HireReply {
    let runner = FixtureRunner {
        manager,
        store: Arc::clone(&manager.store),
        reply,
    };
    manager
        .finish_hire_using(request, checks, proposer, &runner, |binding, note| {
            send_note(manager, binding, note, reply)
        })
        .await
}

pub async fn resume_deferred(
    manager: &ManagerRuntime,
    checks: &dyn HireChecks,
    reply: RunnerReply,
    retries: &mut HashMap<String, CatalogHireRetryDeadline>,
    now: i64,
) -> Option<i64> {
    let batch = manager.store.deferred_catalog_hire_starts().unwrap();
    resume_deferred_batch(manager, checks, reply, retries, now, batch).await
}

pub async fn resume_deferred_batch(
    manager: &ManagerRuntime,
    checks: &dyn HireChecks,
    reply: RunnerReply,
    retries: &mut HashMap<String, CatalogHireRetryDeadline>,
    now: i64,
    batch: Vec<DeferredCatalogHire>,
) -> Option<i64> {
    let runner = FixtureRunner {
        manager,
        store: Arc::clone(&manager.store),
        reply,
    };
    manager
        .resume_deferred_catalog_hires_using(
            checks,
            &runner,
            |binding, note| send_note(manager, binding, note, reply),
            retries,
            || now,
            batch,
        )
        .await
}

/// Compose the plan this Fonso's saved choices ask for, and record it as the
/// one it runs. Its tools are Prefrontal's own and one that serves `board/v1`,
/// which the fixture persona requires.
pub async fn run_saved_choices(manager: &ManagerRuntime, agent: &str) -> Result<(), ErrorBody> {
    use crate::fetch_plan::head_selection::PARAM;
    use crate::fetch_plan::plan::{build_plan, PlanItem, PlanSpec};
    use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
    use crate::fetch_plan::production::SubcPreflightPort;
    use crate::forwarding_provider::ServedTools;
    use crate::runner_head_runtime::HeadPersonaOptions;
    use crate::runner_head_tools::use_runner_head_tools_cached_omitting;

    let store = &manager.store;
    let mut binding = store.runner_head_binding(agent).unwrap().unwrap();
    let root = std::path::PathBuf::from(&binding.project_root);
    let row = store.session_scope_for_agent(agent).unwrap().unwrap();
    let scope = HeadScope {
        agent_id: agent.into(),
        session_id: binding.native_session.clone(),
        harness: binding.harness.clone(),
        scope_ref: row.scope_ref,
        scope_epoch: row.scope_epoch,
        attributes: Default::default(),
    };
    let mut input = manager.capture_head_plan_input(agent, &root)?.unwrap();
    // Keep the running plan's record of which persona revision and option values
    // it was built from. Only the pins are composed again.
    let mut params = binding.plan["system_text_items"][0]["params"]
        .as_object()
        .unwrap()
        .clone();
    params.remove(PARAM);
    let mut spec = PlanSpec::default();
    spec.system_text_items.push(PlanItem {
        provider: prefrontal_core::MODULE_ID.into(),
        preset: None,
        params,
        optional: false,
    });
    let options = HeadPersonaOptions::resolve(
        input
            .guard
            .persona
            .as_ref()
            .map(|persona| persona.payload_json.as_str()),
        &input.saved_options,
    )?;
    let served = ServedTools::from_catalog_modules(&[])
        .with_runner_head_config(json!({"board":{"enabled":true}}));
    use_runner_head_tools_cached_omitting(
        &mut spec,
        &[],
        &served,
        false,
        Some(options.message_tool.as_str()),
        None,
        &[],
    )
    .unwrap();
    let mut port = SubcPreflightPort::new("unused");
    port.test_call = Some(Box::new(|_, method, _| {
        use cortexkit_role_tool_provider::{ops::TOOL_CATALOG, CATALOG_DIRECT, CATALOG_TOOLS};
        Ok(if method == TOOL_CATALOG {
            json!({"tools":[{"name":"fixture_board","capabilities":["board/v1"]}]})
        } else {
            json!({"implementation_version":"fixture", "majors":[{"version":"tool-provider/v1",
                "stability":"alpha","ops":["role.describe", TOOL_CATALOG]}],
                "capabilities":[CATALOG_TOOLS, CATALOG_DIRECT]})
        })
    }));
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "samples");
    let modules =
        [json!({"module_id":"fixture-board","capabilities":{"provides":["tool-provider/v1"]}})];
    manager
        .configure_head_plan_from(&input, &mut spec, &preflighter, &modules, &root)
        .await?;
    manager
        .configure_plugin_pins(agent, &mut input, &mut spec, &scope, &root)
        .await?;
    let plan = build_plan(&spec).unwrap();
    binding.plan = plan.value;
    binding.plan_identity = plan.identity;
    store
        .record_rechecked_runner_head_plan_mode(&binding, false, now_ms(), Some(&input.guard), None)
        .unwrap();
    assert!(store
        .mark_runner_head_adopted(agent, &binding.plan_identity, now_ms())
        .unwrap());
    Ok(())
}

async fn send_note(
    manager: &ManagerRuntime,
    binding: RunnerHeadBinding,
    note: Value,
    reply: RunnerReply,
) -> Result<Value, ErrorBody> {
    let port = Port {
        digest: binding.plan_identity.clone(),
        reply,
    };
    manager
        .runner_head_hire_note_using(&binding, note, &port, &describe(&binding.harness, reply))
        .await
}

pub async fn send_after_hire(
    manager: &ManagerRuntime,
    binding: &RunnerHeadBinding,
    send: Value,
) -> Result<Value, ErrorBody> {
    let reply = RunnerReply::Accept;
    manager
        .runner_head_send_using(
            &binding.agent_id,
            send,
            &Port {
                digest: binding.plan_identity.clone(),
                reply,
            },
            &describe(&binding.harness, reply),
        )
        .await
}

struct FixtureRunner<'a> {
    manager: &'a ManagerRuntime,
    store: Arc<AlfonsoCoreStore>,
    reply: RunnerReply,
}

fn describe(harness: &str, reply: RunnerReply) -> Value {
    if harness == "broca" {
        let captured: Value = serde_json::from_slice(include_bytes!(
            "../../../../test-vectors/broca-head-selection-v2/after/role.describe.json"
        ))
        .unwrap();
        return captured["result"].clone();
    }
    use cortexkit_role_llm_runner::describe::{Major, RoleDescribe};
    let mut ops = cortexkit_role_llm_runner::REQUIRED_OPS
        .iter()
        .map(|op| op.to_string())
        .collect::<Vec<_>>();
    for (group, group_ops) in cortexkit_role_llm_runner::capabilities::GROUPS {
        if matches!(*group, "plans" | "adopt") {
            ops.extend(group_ops.iter().map(|op| op.to_string()));
        }
    }
    json!(RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            ops,
            "stable"
        )],
        "fixture"
    )
    .with_capabilities(vec!["plans".into(), "adopt".into()])
    .with_extensions(if reply == RunnerReply::WithoutHostStart {
        vec![]
    } else {
        vec![OP_HOST_START.into()]
    }))
}

#[async_trait::async_trait]
impl RunnerHeadStartBackend for FixtureRunner<'_> {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        let residence = self
            .store
            .get_agent_row(&request.agent_id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        let (harness, session) = movable_session(&request.agent_id, &residence)?;
        self.store.reconcile_session_scopes(2, 60_000).unwrap();
        Ok(RunnerHeadPlanTarget {
            harness,
            head_scope: self.store.resolve_head_scope(&session).unwrap(),
            native_session: session,
            root: request.project_root.clone().into(),
            port: Box::new(Port {
                digest: "hire-app-plan".into(),
                reply: self.reply,
            }),
            describe: describe(harness, self.reply),
            runner_capabilities: Default::default(),
        })
    }

    async fn compose(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        _: bool,
    ) -> Result<FetchPlan, ErrorBody> {
        use crate::fetch_plan::required::{Unserved, UnservedReason};

        match self.reply {
            RunnerReply::CapabilityUnserved => {
                return Err(Unserved::new("team-rules:command_check/v1")
                    .by("team-rules")
                    .because(UnservedReason::NotAnswering)
                    .refusal());
            }
            RunnerReply::ProviderLate => {
                return Err(crate::runner_head::provider_late(
                    "team-rules",
                    "tool.catalog",
                ));
            }
            _ => (),
        }
        let configured = self
            .store
            .agent_configuration(&request.agent_id)
            .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
        let using_default = configured.as_ref().is_some_and(|row| {
            row.persona_id == prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA
        });
        let plan_input = if matches!(
            self.reply,
            RunnerReply::AcceptWithCatalogPlan | RunnerReply::AcceptWithConfiguredPlan
        ) || using_default
        {
            let input = self
                .manager
                .capture_head_plan_input(&request.agent_id, &target.root)?;
            Some(input.expect("catalog hire has configured plan input"))
        } else {
            None
        };
        // Fresh plans always stamp persona options, even when the persona declares none.
        let mut value = json!({"tool_items":[], "system_text_items":[{
            "provider":prefrontal_core::MODULE_ID,
            "params":{(crate::forwarding_provider::system_text::OPTIONS_PARAM):{}}
        }], "readers":["thalamus-harness","occipital"],
            "senders":[{"provider":"occipital", "succeeds":"thalamus-harness"}]});
        if let Some(revision) = plan_input
            .as_ref()
            .and_then(|input| input.guard.persona.as_ref())
        {
            value["system_text_items"][0]["params"]
                [crate::forwarding_provider::system_text::OPTIONS_REVISION_PARAM] =
                json!(revision.source_revision_hash);
        }
        if self.reply == RunnerReply::AcceptWithConfiguredPlan {
            use crate::fetch_plan::plan::{PlanItem, PlanSpec};
            use crate::fetch_plan::preflight::{ManifestCache, Preflighter};
            use crate::fetch_plan::production::SubcPreflightPort;

            let mut spec = PlanSpec::default();
            spec.system_text_items.push(PlanItem {
                provider: prefrontal_core::MODULE_ID.into(),
                preset: None,
                params: value["system_text_items"][0]["params"]
                    .as_object()
                    .unwrap()
                    .clone(),
                optional: false,
            });
            let preflighter = Preflighter::new(
                Arc::new(ManifestCache::new()),
                SubcPreflightPort::new("unused"),
                "samples",
            );
            self.manager
                .configure_head_plan_from(
                    plan_input.as_ref().unwrap(),
                    &mut spec,
                    &preflighter,
                    &[],
                    &target.root,
                )
                .await?;
            value["system_text_items"][0]["params"] = json!(spec.system_text_items[0].params);
        }
        Ok(FetchPlan {
            catalog_guard: plan_input.map(|input| input.guard),
            module_hooks: Default::default(),
            head_route_projection: None,
            app_server_state: crate::fetch_plan::app_server::State::from_plan(&value),
            value,
            identity: "hire-app-plan".into(),
            composition_digest: "composition".into(),
            tool_routes: Default::default(),
            tool_names: vec![],
            provider_observations: Default::default(),
            left_out_providers: None,
            retained_providers: Default::default(),
            unavailable_system_text: Default::default(),
            system_text_preset_required: None,
            provider_fingerprints: Default::default(),
            tool_definitions: Default::default(),
        })
    }

    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        Ok(())
    }
    async fn register(&self, _: &RunnerHeadBinding) {}
}

struct Port {
    digest: String,
    reply: RunnerReply,
}

#[async_trait::async_trait]
impl RunnerHeadPort for Port {
    async fn call(&self, method: &str, _: Value) -> Result<Value, ErrorBody> {
        match method {
            OP_HOST_START if self.reply == RunnerReply::Busy => Err(ErrorBody::new(
                "busy",
                "The runner is busy starting other sessions.",
            )),
            OP_HOST_START if self.reply == RunnerReply::RefuseStart => Err(ErrorBody::new(
                "invalid_params",
                "The runner refused to start this session.",
            )),
            OP_HOST_START => Ok(json!(
                cortexkit_role_llm_runner::host_start::HostStartReply::new(&self.digest)
            )),
            OP_SESSION_ADOPT => Ok(json!(cortexkit_role_llm_runner::adopt::AdoptReply::new(
                &self.digest
            ))),
            OP_SESSION_SEND if self.reply == RunnerReply::RefuseSend => Err(ErrorBody::new(
                "invalid_params",
                "The runner refused this send.",
            )),
            OP_SESSION_SEND if self.reply == RunnerReply::NoteWaitsForModule => {
                let mut late = ErrorBody::new(
                    FETCH_UNAVAILABLE,
                    "provider team-rules gave no answer: timeout",
                );
                late.detail = Some(json!({"provider": "team-rules"}));
                Err(late)
            }
            OP_SESSION_SEND => match self.reply {
                RunnerReply::NoteOutcomeUnknown => Err(serde_json::from_str(
                    crate::llm_runner_consumer::first_send_probe::test_broca::FINAL_UNKNOWN_SEND_ERROR,
                ).unwrap()),
                RunnerReply::NoteWaitsForSpending(reason, deadline_ms) => {
                    Ok(json!({"state":"pending", "send_awaits":{
                    "party":"runner", "reason":reason, "since_ms":123, "deadline_ms":deadline_ms}}))
                }
                RunnerReply::NoteSpendingWaitExpired(code) => {
                    Ok(json!({"state":"not_delivered", "reason":code}))
                }
                _ => Ok(json!({"state":"active", "run_id":"run-hire-note"})),
            },
            _ => panic!("unexpected runner operation {method}"),
        }
    }
}
