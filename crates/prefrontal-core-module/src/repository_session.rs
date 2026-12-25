//! Fetch-plan admission for repository-reading consult sessions. Legacy attempts
//! retain their recorded inline route; newly prepared attempts opt in durably.
use super::*;
use crate::fetch_plan::plan::{build_plan, ComposedTool, PlanItem, PlanSpec, ToolItem};
use crate::fetch_plan::preflight::{Manifest, PreflightPort};
use crate::sidekick_lane_plan::{self as lane_plan, LanePlanFetch};

/// How long one attempt to send waits for a module. The consult drives its seats
/// one after another and tries a held send again by itself, so this stays short.
const MODULE_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

fn frozen_core(attempt: &LlmAttemptRecord, payload: &Value) -> Result<LanePlanFetch, String> {
    let context = context(attempt);
    let versions = &context[KEY]["coreToolVersions"];
    let tools = payload["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|tool| {
            tool["module"].as_str().is_some_and(|module| {
                prefrontal_core::is_self(&module)
                    || Some(module) == std::env::var("SUBC_MODULE_ID").ok().as_deref()
            })
        })
        .map(|tool| {
            let mut tool = lane_plan::catalog_tool(tool, &[])?;
            if let Some(version) = versions.get(&tool.name) {
                tool = tool.with_version(
                    serde_json::from_value(version.clone()).map_err(|error| error.to_string())?,
                );
            } else if has_only_core_tools(&context) {
                let version = crate::forwarding_provider::owned_version(&tool.name);
                tool = tool.with_version(version);
            }
            serde_json::to_value(tool).map_err(|error| error.to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(LanePlanFetch {
        role: attempt.session_id.clone(),
        core_params: serde_json::from_value(json!({"repository_session":attempt.session_id}))
            .expect("object"),
        catalog_tools: tools,
        role_text: payload["system"].as_str().unwrap_or_default().to_owned(),
        role_source: json!({"kind":"frozen_consult_attempt","attempt_id":attempt.attempt_id}),
        program_tools: None,
    })
}

impl ManagerRuntime {
    /// The durable composition gates core tool calls from reader sessions
    /// that have no manager task.
    pub fn repository_session_composition(
        &self,
        session: &str,
    ) -> Option<Result<Value, subc_protocol::ErrorBody>> {
        let attempt = match self.store.get_llm_attempt_by_session(session) {
            Ok(attempt) => attempt?,
            Err(error) => {
                return Some(Err(subc_protocol::ErrorBody::new(
                    "store_error",
                    error.to_string(),
                )))
            }
        };
        if !required(&attempt) {
            return None;
        }
        Some(
            context(&attempt)[KEY]["plan"]["composition"]
                .as_object()
                .cloned()
                .map(Value::Object)
                .ok_or_else(|| {
                    subc_protocol::ErrorBody::new(
                        "repository_session_plan_unavailable",
                        "This repository-reading session has no stored tool plan, so core can't serve its composition.",
                    )
                }),
        )
    }

    /// Serve only core's own frozen tools and role text. Repository tools are
    /// fetched directly from their provider, never copied or relayed by core.
    pub fn repository_session_catalog(
        &self,
        session: &str,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        arguments: &Value,
    ) -> Option<Result<Value, subc_protocol::ErrorBody>> {
        let attempt = self
            .store
            .get_llm_attempt_by_session(session)
            .ok()
            .flatten()?;
        if !required(&attempt) {
            return None;
        }
        let row = self
            .store
            .session_scope_for_attempt_session(session)
            .ok()
            .flatten();
        if !matches!((row.as_ref(), scope), (Some(row), Some(scope)) if row.removed_at.is_none() && row.scope_ref == scope.scope_ref && row.scope_epoch == scope.scope_epoch)
        {
            return Some(Err(crate::tool_provider_errors::invalid_request(
                "scope",
                "Fetch this session's catalog under its live session scope; the scope given is missing, ended or from an older epoch.",
            )));
        }
        let fetch = (|| {
            // The session lookup loads only metadata; fetch the body once the scope is verified.
            let body = self
                .store
                .get_llm_attempt_payload(
                    context(&attempt)[KEY]
                        [prefrontal_campaign::consult::repository_session::PICTURE_SEAT_ORIGIN]
                        .as_str()
                        .unwrap_or(&attempt.attempt_id),
                )
                .map_err(|error| error.to_string())?
                .ok_or("repository_session_attempt_body_missing")?;
            let payload = serde_json::from_str(&body).map_err(|error| error.to_string())?;
            frozen_core(&attempt, &payload)
        })();
        Some(
            fetch
                .map_err(|_| {
                    crate::tool_provider_errors::invalid_request(
                        "session",
                        "Core can't read the stored catalog of its own tools for this session.",
                    )
                })
                .and_then(|fetch| lane_plan::answer_catalog(arguments, &fetch)),
        )
    }

    pub async fn repository_session_payload(
        &self,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        frozen: &str,
    ) -> Result<String, RepositorySessionPayloadError> {
        if !required(attempt) {
            return Ok(frozen.into());
        }
        if context(attempt)[KEY]
            [prefrontal_campaign::consult::repository_session::PICTURE_SEAT_ORIGIN]
            .is_string()
        {
            return Ok(frozen.into());
        }
        consumer
            .require_plans_admission_for_worker()
            .await
            .map_err(|error| match error {
                crate::llm_runner_consumer::PlansAdmissionError::RunnerUnavailable(cause) => {
                    RepositorySessionPayloadError::RunnerUnavailable(cause)
                }
                other => RepositorySessionPayloadError::Failed(format!("{other:?}")),
            })?;
        self.repository_session_payload_after_admission(root, consumer, attempt, frozen)
            .await
    }

    async fn repository_session_payload_after_admission(
        &self,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        frozen: &str,
    ) -> Result<String, RepositorySessionPayloadError> {
        let current = self
            .store
            .get_llm_attempt_lean(&attempt.attempt_id)
            .map_err(|error| error.to_string())?
            .ok_or("repository_session_attempt_missing")?;
        let ctx = context(&current);
        let mut payload: Value = serde_json::from_str(frozen).map_err(|error| error.to_string())?;
        let plan = if let Some(plan) = ctx[KEY].get("plan") {
            plan.clone()
        } else {
            let plan = self
                .compose_repository_session_plan(root, consumer, &current, &payload)
                .await?;
            let saved = self
                .store
                .record_repository_session_plan(&attempt.attempt_id, &plan.to_string())
                .map_err(|error| error.to_string())?;
            serde_json::from_str(&saved).map_err(|error| error.to_string())?
        };
        crate::fetch_plan::admission::attach_plan(&mut payload, &plan)
            .map_err(|error| format!("{error:?}"))?;
        Ok(payload.to_string())
    }

    async fn compose_repository_session_plan(
        &self,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        payload: &Value,
    ) -> Result<Value, RepositorySessionPayloadError> {
        let provider = payload["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|tool| {
                tool["name"]
                    .as_str()
                    .is_some_and(|name| READS.contains(&name))
            })
            .and_then(|tool| tool["module"].as_str());
        let core_only = has_only_core_tools(&context(attempt));
        if core_only
            && payload["tools"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|tool| {
                    tool["module"]
                        .as_str()
                        .is_none_or(|module| !prefrontal_core::is_self(module))
                })
        {
            return Err("this seat must have only Core-owned tool declarations".into());
        }
        let repository = if !core_only {
            let provider = provider.ok_or("repository_provider_unavailable")?;
            let port = self.seat_port(attempt)?;
            Some(repository_item(&port, provider, root).await?)
        } else {
            None
        };
        let core = frozen_core(attempt, payload)?;
        let mut spec = PlanSpec::default();
        spec.non_person = true;
        spec.tool_items.extend(repository);
        if !core.catalog_tools.is_empty() {
            spec.tool_items.push(ToolItem {
                item: PlanItem::new(
                    prefrontal_core::MODULE_ID,
                    "reader",
                    Value::Object(core.core_params),
                ),
                tools: core
                    .catalog_tools
                    .iter()
                    .map(|tool| ComposedTool::new(tool["name"].as_str().unwrap_or_default(), &[]))
                    .collect(),
            });
        }
        // An inline send can go without a system prompt, and core has no text then.
        if !core.role_text.is_empty() || !core_only {
            spec.system_text_items.push(PlanItem::new(
                prefrontal_core::MODULE_ID,
                "reader",
                json!({"role":attempt.session_id}),
            ));
        }
        self.add_seat_hooks(root, consumer, attempt, &mut spec)
            .await?;
        // No facts: the only system-text provider is core, which does not declare system-text-facts/v1.
        let plan = build_plan(&spec).map_err(|error| error.to_string())?;
        Ok(plan.value)
    }

    /// Add the hooks of the modules that the person allowed. They treat a seat
    /// as a worker.
    async fn add_seat_hooks(
        &self,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        spec: &mut PlanSpec,
    ) -> Result<(), RepositorySessionPayloadError> {
        use crate::fetch_plan::{module_hooks, plan::SessionKind, preflight, production};

        let allowed =
            module_hooks::policy::read_allowed(&self.store, &self.core_ctx.connection_file)
                .await
                .map_err(|error| RepositorySessionPayloadError::ModuleNotReady(error.message))?;
        let Some(allowed) = allowed else {
            return Ok(());
        };
        spec.runner_capabilities.step_hooks = consumer.step_hooks_advertised().await;
        spec.runner_capabilities.declares_pre_user_replace = consumer
            .mode3_feature_advertised(module_hooks::PRE_USER_REPLACE)
            .await;
        spec.runner_capabilities.declares_hook_structured = consumer
            .mode3_feature_advertised(module_hooks::HOOK_STRUCTURED)
            .await;
        let machine = self.store.get_local_machine_binding().ok().flatten();
        let preflighter = preflight::Preflighter::new(
            Arc::new(preflight::ManifestCache::new()),
            self.seat_port(attempt)?,
            machine
                .map(|binding| binding.machine_id)
                .unwrap_or_default(),
        )
        .with_hook_policy(allowed.policy)
        .with_runner(&consumer.runner_name(), consumer.declared_groups().await);
        production::add_allowed_modules(
            &preflighter,
            &allowed.modules,
            root,
            SessionKind::Worker,
            spec,
            true,
            tokio::time::Instant::now() + MODULE_WAIT,
        )
        .await
        .map_err(|error| {
            let detail = error.not_started();
            if error.may_start_later() {
                RepositorySessionPayloadError::ModuleNotReady(detail)
            } else {
                RepositorySessionPayloadError::Failed(detail)
            }
        })
    }

    #[cfg(not(any(test, feature = "test-support")))]
    fn seat_port(
        &self,
        attempt: &LlmAttemptRecord,
    ) -> Result<crate::fetch_plan::production::SubcPreflightPort, String> {
        self.scoped_seat_port(attempt)
    }

    /// Tests have no daemon and read a recorded catalog. The built program asks
    /// the providers even in a test build.
    #[cfg(any(test, feature = "test-support"))]
    fn seat_port(&self, attempt: &LlmAttemptRecord) -> Result<Arc<dyn PreflightPort>, String> {
        if prefrontal_base::test_mode::active() {
            return Ok(Arc::new(ReaderFixture(include_str!(
                "../tests/fixtures/repository-reader-catalog.json"
            ))));
        }
        Ok(Arc::new(self.scoped_seat_port(attempt)?))
    }

    /// Asks providers under the attempt's own scope.
    fn scoped_seat_port(
        &self,
        attempt: &LlmAttemptRecord,
    ) -> Result<crate::fetch_plan::production::SubcPreflightPort, String> {
        let row = self
            .store
            .session_scope_for_attempt_session(&attempt.session_id)
            .map_err(|error| error.to_string())?
            .ok_or("repository_session_scope_unavailable")?;
        let port =
            crate::fetch_plan::production::SubcPreflightPort::new(&self.core_ctx.connection_file);
        Ok(port.with_head_scope(crate::flow_relay::HeadScope {
            agent_id: String::new(),
            session_id: attempt.session_id.clone(),
            harness: crate::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS.into(),
            scope_ref: row.scope_ref.clone(),
            scope_epoch: row.scope_epoch,
            attributes: crate::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID)
                .attributes,
        }))
    }
}

#[cfg(any(test, feature = "test-support"))]
struct ReaderFixture(&'static str);

#[cfg(any(test, feature = "test-support"))]
impl PreflightPort for ReaderFixture {
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Value, crate::fetch_plan::preflight::PreflightError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            assert_eq!(request["params"], json!({}));
            if request.get("preset").is_none() {
                return Ok(json!({"presets":["head","worker","reader"]}));
            }
            assert_eq!(request["preset"], "reader");
            let mut answer: Value = serde_json::from_str(self.0).unwrap();
            if request["notice_templates"] != true {
                answer.as_object_mut().unwrap().remove("notice_templates");
            }
            Ok(answer)
        })
    }
    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        _: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        crate::fetch_plan::preflight::StepDeclaration,
                        crate::fetch_plan::preflight::PreflightError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move { crate::module_hook_fixture::declare(module) })
    }
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Value, crate::fetch_plan::preflight::PreflightError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async { unreachable!("reader discovery uses the provider's catalog presets") })
    }
}

/// Use only the provider's advertised reader preset. Provider-owned text and
/// schemas come from that catalog; no fallback can grant editing or shell tools.
pub async fn repository_item(
    port: &impl PreflightPort,
    provider: &str,
    root: &Path,
) -> Result<ToolItem, String> {
    let manifest = repository_catalog(port, provider, root, false).await?;
    Ok(ToolItem {
        item: PlanItem::new(provider, "reader", json!({})),
        tools: manifest.tools,
    })
}

pub(crate) async fn repository_catalog(
    port: &impl PreflightPort,
    provider: &str,
    root: &Path,
    notice_templates: bool,
) -> Result<Manifest, String> {
    let default = port
        .catalog(provider, root, json!({"params":{}}))
        .await
        .map_err(|error| error.to_string())?;
    let presets = crate::fetch_plan::preflight::presets_from_answer(provider, &default, None)
        .map_err(|error| error.to_string())?;
    if !presets.iter().any(|preset| preset == "reader") {
        return Err("repository_reader_preset_unavailable".into());
    }
    let mut request = json!({"preset":"reader","params":{}});
    if notice_templates {
        request["notice_templates"] = json!(true);
    }
    let reply = port
        .catalog(provider, root, request)
        .await
        .map_err(|error| error.to_string())?;
    let manifest = crate::fetch_plan::preflight::manifest_from_answer_with_notice_templates(
        provider,
        &reply,
        Some("reader"),
        notice_templates,
    )
    .map_err(|error| error.to_string())?;
    if manifest.tools.is_empty()
        || manifest.tools.iter().any(|tool| {
            [
                "bash",
                "edit",
                "write",
                "delete",
                "move",
                "apply_patch",
                "patch",
                "ast_replace",
            ]
            .contains(&tool.name.as_str())
                || tool
                    .capabilities
                    .iter()
                    .any(|tag| tag == "code.edit/v1" || tag == "shell.exec/v1")
        })
    {
        return Err("repository_reader_catalog_not_read_only".into());
    }
    Ok(manifest)
}

#[cfg(test)]
#[tokio::test]
async fn sidekick_reader_plan_admits_afts_repeat_call_template() {
    use crate::fetch_plan::plan::RunnerCapabilities;
    use crate::sidekick::lanes::Lane;

    let port = ReaderFixture(include_str!(
        "../../../test-vectors/aft-notice-templates-v1/reader.catalog.json"
    ));
    let modules = [json!({
        "module_id": "aft",
        "nonce_verified": true,
        "capabilities": {"provides": ["tool-provider/v1", "session-notices/v1"]}
    })];
    let manifest = repository_catalog(&port, "aft", Path::new("/repo"), true)
        .await
        .unwrap();
    for lane in [Lane::Map, Lane::Explore] {
        let composed = lane_plan::compose(
            lane,
            "aft",
            manifest.tools.clone(),
            &manifest.notice_templates,
            &modules,
            Vec::new(),
            None,
            RunnerCapabilities {
                declares_delivery_order: true,
                ..Default::default()
            },
            false,
            true,
        )
        .unwrap()
        .build()
        .unwrap();
        let senders = composed.plan.value["senders"].as_array().unwrap();
        let aft = senders
            .iter()
            .find(|sender| sender["module"] == "aft")
            .unwrap();
        assert!(
            aft["templates"].as_array().is_some_and(|templates| {
                templates
                    .iter()
                    .any(|template| template["id"] == "aft.repeat_call.identical")
            }),
            "{lane:?}: {aft}"
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn aft_catalog_tp2_reader_lane_keeps_all_eight_repository_tools() {
    let port = ReaderFixture(include_str!(
        "../../../test-vectors/aft-catalog-tp2-batch24/reader.catalog.json"
    ));
    let item = repository_item(&port, "aft", Path::new("/project"))
        .await
        .unwrap();
    assert_eq!(item.item.provider, "aft");
    assert_eq!(item.item.preset.as_deref(), Some("reader"));
    let names: Vec<_> = item.tools.iter().map(|tool| tool.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "read",
            "grep",
            "glob",
            "search",
            "outline",
            "zoom",
            "inspect",
            "callgraph"
        ]
    );
}

use prefrontal_campaign::consult::repository_session::{
    context, has_only_core_tools, required, KEY, READS,
};
