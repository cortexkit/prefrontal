use super::*;

/// The selection one sidekick session asks routing for: its lane's consumer
/// under `prefrontal-core.sidekick`,
/// the lane's workload and minimum intelligence score (`iq`), on Broca, with
/// the routes the slot already used withheld. Routing's own exclusions apply on top.
/// `request_id` keys the routing task: every session of one sidekick request
/// in this lane counts toward one task's token profile.
/// Whether map and explore sessions run under their own scope. A scope is what
/// lets them offer codemode: core tells one task's program runs apart from
/// another's by that scope. Broca refuses inline tools on a scoped session, so
/// a scoped lane sends a fetch plan instead.
pub(super) fn route_input(
    request_id: &str,
    project_root: &Path,
    lane: Lane,
    exclude_route_keys: Vec<String>,
) -> RouteSelectInput {
    RouteSelectInput {
        cost: None,
        // A worker's sidekick runs in the worker's temporary checkout. Routing
        // reads project and workspace settings (service tiers among them) from
        // the primary checkout, so name that one.
        project_root: Some(
            crate::remote_workspaces::settings_root(project_root)
                .to_string_lossy()
                .into_owned(),
        ),
        tier_consumer: None,
        service_tier: None,
        target_agent: "explore".to_string(),
        consumer: Some(
            match lane {
                Lane::Explore => prefrontal_core::module_name!(".sidekick.explore"),
                Lane::Map => prefrontal_core::module_name!(".sidekick.map"),
                Lane::Review => prefrontal_core::module_name!(".sidekick.review"),
            }
            .to_string(),
        ),
        executor: Some(prefrontal_core::manager::substrate::WorkerSubstrate::Broca),
        workload: Some(lane.workload().to_string()),
        completion: Some(match lane {
            Lane::Explore | Lane::Map => CompletionKind::SubmitTool,
            Lane::Review => CompletionKind::FinalText,
        }),
        pin: None,
        pin_origin: None,
        pin_fallback: None,
        requirements: json!({ "iq": lane.iq(), "eq": 0 }),
        available_models: Vec::new(),
        substrate: Some(prefrontal_core::manager::substrate::WorkerSubstrate::Broca),
        exclude_route_keys,
        required_capabilities: None,
        subscription_keys: Vec::new(),
        // Sessions are multi-turn: a later turn re-sends the whole
        // transcript, so a route that keeps the provider's prompt cache is cheaper.
        prefer_prompt_cache: true,
        task_id: None,
        parent_session_id: None,
        send_id: None,
        // Sidekick sessions are not admitted through manager.launch slots.
        concurrency_slots: None,
        task_ref: Some(request_id.to_string()),
    }
}

impl BrocaLanesBackend {
    pub(super) async fn route(
        &self,
        lane: Lane,
        exclude_route_keys: Vec<String>,
    ) -> Result<RouteChoice, String> {
        let cost = self
            .shared
            .spend
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cost(spend_retry::now());
        self.route_with_cost(lane, exclude_route_keys, cost).await
    }

    pub(super) async fn route_with_cost(
        &self,
        lane: Lane,
        exclude_route_keys: Vec<String>,
        cost: Option<cortexkit_role_routing::cost::Cost>,
    ) -> Result<RouteChoice, String> {
        self.select_lane_route(lane, exclude_route_keys, cost, None)
            .await
    }

    pub(super) async fn select_lane_route(
        &self,
        lane: Lane,
        exclude_route_keys: Vec<String>,
        cost: Option<cortexkit_role_routing::cost::Cost>,
        pin: Option<String>,
    ) -> Result<RouteChoice, String> {
        if is_cancelled(&self.shared.cancellation) {
            return Err("the sidekick call was cancelled".into());
        }
        let workload = lane.workload();
        let recorder = &self.shared.manager.core_ctx.route_cooldown_recorder;
        let mut input = route_input(
            &self.shared.request_id,
            self.routing_root
                .as_deref()
                .unwrap_or(&self.shared.caller_directory),
            lane,
            exclude_route_keys,
        );
        input.cost = cost;
        input.pin = pin.map(Value::String);
        let selected = self
            .shared
            .wait("route_selection_timeout", workload, SETUP_TIMEOUT, async {
                prefrontal_base::routing_wait::retry_selection_outage(
                    tokio::time::Instant::now() + SETUP_TIMEOUT,
                    || recorder.select_route(input.clone()),
                )
                .await
            })
            .await
            .map_err(|error| format!("{}: {}", error.code, error.message))??;
        let Some((provider, model, variant)) =
            super::super::selected_route_model(&selected.selected)
        else {
            let _ = self
                .shared
                .wait("route_report_timeout", workload, CLEANUP_TIMEOUT, async {
                    if crate::routing_report::enqueue_outcome(
                        &self.shared.manager.store,
                        &selected.decision_id,
                        &format!("unstarted:{}", self.shared.request_id),
                        &self.shared.request_id,
                        RouteOutcome::Interrupted,
                        None,
                        None,
                        now_ms(),
                        false,
                    )? {
                        Ok(())
                    } else {
                        recorder
                            .set_decision_outcome(
                                &selected.decision_id,
                                RouteOutcome::Interrupted,
                                Some("sidekick: selection named no model".into()),
                            )
                            .await
                    }
                })
                .await;
            return Err(format!(
                "routing chose {}, which names no model",
                selected.selected.route_key
            ));
        };
        let family = match self
            .shared
            .wait(
                "model_fact_timeout",
                workload,
                SETUP_TIMEOUT,
                recorder.model_fact(&provider, &model),
            )
            .await
        {
            Ok(fact) => fact.ok().and_then(|fact| fact.family),
            Err(error) => {
                let cause = format!("{}: {}", error.code, error.message);
                let _ = self
                    .shared
                    .wait("route_report_timeout", workload, CLEANUP_TIMEOUT, async {
                        if crate::routing_report::enqueue_outcome(
                            &self.shared.manager.store,
                            &selected.decision_id,
                            &format!("unstarted:{}", self.shared.request_id),
                            &self.shared.request_id,
                            RouteOutcome::Interrupted,
                            None,
                            None,
                            now_ms(),
                            false,
                        )? {
                            Ok(())
                        } else {
                            recorder
                                .set_decision_outcome(
                                    &selected.decision_id,
                                    RouteOutcome::Interrupted,
                                    Some(cause.clone()),
                                )
                                .await
                        }
                    })
                    .await;
                return Err(cause);
            }
        };
        let choice = RouteChoice {
            spend: if cost.is_some() {
                crate::sidekick::lanes::SpendMode::Restricted
            } else if selected.selected.prompt_params["pin_outcome"] == "pinned" {
                crate::sidekick::lanes::SpendMode::Pinned
            } else {
                crate::sidekick::lanes::SpendMode::Automatic
            },
            service_tier: selected
                .selected
                .prompt_params
                .get("service_tier_chosen")
                .and_then(Value::as_str)
                .map(str::to_owned),
            model: ResearchModel {
                provider,
                model,
                variant,
            },
            family,
            runner: selected
                .selected
                .prompt_params
                .get("runner")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| {
                    format!("Routing's runner settings for this sidekick didn't decode ({error}). Core and routing likely run different contract versions.")
                })?,
            account_route: selected
                .selected
                .route_key
                .split_once('/')
                .map(|(provider, model)| {
                    cortexkit_role_llm_runner::send::AccountRoute::new(provider, model)
                }),
            decision_id: Some(selected.decision_id),
            decision_expires_at_ms: selected.selected.prompt_params["expires_at_ms"].as_u64(),
        };
        if cost.is_some() && !self.restricted_runner(&choice).await {
            let error = spend_retry::unconfirmed_runner();
            self.settle_route(&choice, RouteSettlement::NotReached(error.clone()));
            return Err(error.code);
        }
        Ok(choice)
    }
}
