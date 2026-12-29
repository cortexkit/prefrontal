//! A recorder of route cooldowns, which also hands out routes.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use prefrontal_base::clock::now_ms;
use prefrontal_base::routing_cooldown::{
    PanelMember, RouteCooldownRecorder, RouteCooldownUpdate, RouteModelFact, RouteModuleCatalog,
    RouteSelectInput, RouteSelectPanelInput, SelectedRoute,
};
use prefrontal_base::routing_wire::RouteOutcome;
use serde_json::{json, Value};

pub fn test_pin_runner(route: &str) -> Value {
    let (provider, model) = route.split_once('/').unwrap();
    if provider == "anthropic-platform" {
        json!({"provider":"anthropic", "model":model, "pool":provider,
                "auth":{"method":"apikey", "account":"paid"}})
    } else {
        json!({"provider":provider, "model":model})
    }
}

#[derive(Clone)]
pub struct FakeRouteCooldownRecorder {
    pub calls: Arc<Mutex<Vec<RouteCooldownUpdate>>>,
    pub select_calls: Arc<Mutex<Vec<RouteSelectInput>>>,
    pub select_result:
        Arc<Mutex<Option<Result<crate::routing_cooldown::RouteSelectResult, String>>>>,
    pub panel_select_calls: Arc<Mutex<Vec<RouteSelectPanelInput>>>,
    pub live_panel_facts: Arc<Mutex<Option<Vec<crate::routing_test_fixtures::ModelFact>>>>,
    /// When set, live panel selections use this class policy instead of the
    /// class's built-in one, standing in for an operator `panels` override.
    pub live_panel_policy: Arc<Mutex<Option<crate::routing_test_fixtures::ClassPanelPolicy>>>,
    /// The routing settings pin used by the chair's independent selection.
    pub live_synthesizer_pin: Arc<Mutex<Option<crate::routing_test_fixtures::PanelSynthesizerPin>>>,
    pub chair_select_calls: Arc<Mutex<Vec<RouteSelectInput>>>,
    pub chair_select_result:
        Arc<Mutex<Option<Result<crate::routing_cooldown::RouteSelectResult, String>>>>,
    /// Every pin-only `route.select` (a synthesizer pin's admission check).
    pub pin_select_calls: Arc<Mutex<Vec<RouteSelectInput>>>,
    /// Decision surface and project id returned for new pin admissions in this fake.
    pub pin_surface: Arc<Mutex<crate::routing_cooldown::DecisionSurface>>,
    pub pin_project: Arc<Mutex<Option<String>>>,
    /// Pinned models the fake's pin admission rejects, mapped to the
    /// rejection cause. Pins not listed here (and not cooled) are admitted.
    pub rejected_pins: Arc<Mutex<BTreeMap<String, String>>>,
    /// Pinned models the fake's pin admission refuses for a timed wall until
    /// a known time, mapped to (cause, until_ms). The refusal names that time
    /// the way routing's `pin_rejected_until_ms` does; once it has passed the
    /// pin is admitted.
    pub timed_pin_rejections: Arc<Mutex<BTreeMap<String, (String, i64)>>>,
    /// The routing config's live `lab_planner` pin. A `route.select` that
    /// asks for the `lab_planner` slot gets this route when it is set and
    /// admissible (not in `rejected_pins`, not cooled); otherwise the fake
    /// selects `select_result` and reports the rejection cause, the way
    /// routing falls back under `pin_fallback: "route"`.
    pub live_lab_planner_pin: Arc<Mutex<Option<String>>>,
    pub panel_select_result:
        Arc<Mutex<Option<Result<crate::routing_cooldown::RouteSelectPanelResult, String>>>>,
    pub panel_replace_calls: Arc<Mutex<Vec<u64>>>,
    /// The panel record each replacement was asked with.
    pub panel_replace_records: Arc<Mutex<Vec<Value>>>,
    /// Routes that successive replacements seat, each with the answer that seated
    /// it. Once they are used up, `panel_replace_result` answers.
    pub panel_replace_routes: Arc<Mutex<VecDeque<String>>>,
    pub panel_replace_result: Arc<Mutex<Option<Result<(Option<PanelMember>, Value), String>>>>,
    pub cooled_routes: Arc<Mutex<BTreeSet<String>>>,
    pub model_fact_calls: Arc<Mutex<Vec<(String, String)>>>,
    /// Per-route catalog facts keyed `provider/model`; a route found here
    /// answers with its own fact instead of `model_fact_result`.
    pub model_facts_by_route: Arc<Mutex<BTreeMap<String, RouteModelFact>>>,
    pub model_fact_result: Arc<Mutex<Result<RouteModelFact, String>>>,
    pub module_catalog_calls: Arc<AtomicUsize>,
    pub module_catalog_result: Arc<Mutex<Result<RouteModuleCatalog, String>>>,
    pub outcome_calls: Arc<Mutex<Vec<(String, RouteOutcome, Option<String>)>>>,
    pub provider_outcome_calls: Arc<Mutex<Vec<(String, crate::routing_wire::ProviderOutcome)>>>,
    pub reports: Arc<Mutex<Option<Vec<Value>>>>,
    /// The seat route each provider-evidence report named, by decision id.
    pub seat_outcome_calls: Arc<Mutex<Vec<(String, crate::routing_cooldown::SeatRoute)>>>,
    /// When set, every `set_decision_outcome` call is refused with this error,
    /// standing in for routing being unreachable or refusing the decision.
    pub outcome_error: Arc<Mutex<Option<String>>>,
    pub account_reset_reading: Arc<Mutex<Option<i64>>>,
    pub account_reset_calls: Arc<Mutex<Vec<(String, String)>>>,
    pub on_restore_decision: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>,
    /// Runs once while the next route selection is being answered.
    pub on_select_route: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>,
}

impl Default for FakeRouteCooldownRecorder {
    fn default() -> Self {
        Self {
            live_panel_facts: Default::default(),
            live_panel_policy: Default::default(),
            live_synthesizer_pin: Default::default(),
            chair_select_calls: Default::default(),
            chair_select_result: Default::default(),
            pin_select_calls: Default::default(),
            pin_surface: Arc::new(Mutex::new(crate::routing_cooldown::DecisionSurface::Legacy)),
            pin_project: Default::default(),
            rejected_pins: Default::default(),
            timed_pin_rejections: Default::default(),
            live_lab_planner_pin: Default::default(),
            calls: Default::default(),
            select_calls: Default::default(),
            select_result: Default::default(),
            panel_select_calls: Default::default(),
            panel_select_result: Default::default(),
            panel_replace_calls: Default::default(),
            panel_replace_records: Default::default(),
            panel_replace_routes: Default::default(),
            panel_replace_result: Default::default(),
            cooled_routes: Default::default(),
            model_fact_calls: Default::default(),
            model_facts_by_route: Default::default(),
            model_fact_result: Arc::new(Mutex::new(Err("route.model_fact unavailable".into()))),
            module_catalog_calls: Default::default(),
            module_catalog_result: Arc::new(Mutex::new(Err("catalog.list unavailable".into()))),
            outcome_calls: Default::default(),
            provider_outcome_calls: Default::default(),
            reports: Default::default(),
            seat_outcome_calls: Default::default(),
            outcome_error: Default::default(),
            account_reset_reading: Default::default(),
            account_reset_calls: Default::default(),
            on_restore_decision: Default::default(),
            on_select_route: Default::default(),
        }
    }
}

impl RouteCooldownRecorder for FakeRouteCooldownRecorder {
    fn restore_decision_project(&self, _decision: &str, _project: Option<&str>) {
        let callback = self.on_restore_decision.lock().unwrap().take();
        if let Some(callback) = callback {
            callback();
        }
    }

    fn report<'a>(
        &'a self,
        body: &'a Value,
    ) -> crate::peer_presence::BoxFuture<'a, Result<(), crate::routing_cooldown::ReportDeliveryError>>
    {
        Box::pin(async move {
            match self.reports.lock().unwrap().as_mut() {
                Some(reports) => {
                    reports.push(body.clone());
                    Ok(())
                }
                None => Err(crate::routing_cooldown::ReportDeliveryError::Retryable(
                    "route.report unavailable".into(),
                )),
            }
        })
    }
    fn replace_panel<'a>(
        &'a self,
        mut record: Value,
        slot: u64,
        _exclude: Vec<String>,
        _cost: Option<cortexkit_role_routing::cost::Cost>,
    ) -> crate::peer_presence::BoxFuture<'a, Result<(Option<PanelMember>, Value), String>> {
        Box::pin(async move {
            self.panel_replace_calls.lock().unwrap().push(slot);
            self.panel_replace_records
                .lock()
                .unwrap()
                .push(record.clone());
            let route = self.panel_replace_routes.lock().unwrap().pop_front();
            if let Some(route) = route {
                let panel = record["answer"]["panel_id"].clone();
                let decision = format!("replacement:{route}");
                let answer = json!({"panel_id":panel, "slot":slot,
                    "seat":{"slot":slot, "answer":{"decision_id":decision}}});
                record["history"]
                    .as_array_mut()
                    .unwrap()
                    .push(answer.clone());
                let member = PanelMember {
                    seat_variant: None,
                    context_window: None,
                    prompt_params: json!({"runner":test_pin_runner(&route),
                        "panel_id":panel, "panel_slot":slot, "decision_id":decision,
                        "panel_replacement":answer}),
                    family: Some(route.clone()),
                    route_key: route,
                    temperature: None,
                    max_output_tokens: None,
                };
                return Ok((Some(member), record));
            }
            self.panel_replace_result
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| Err("route.select_panel replacement unavailable".into()))
        })
    }
    fn set_decision_outcome_with_provider<'a>(
        &'a self,
        decision_id: &'a str,
        outcome: RouteOutcome,
        last_error: Option<String>,
        provider: crate::routing_wire::ProviderOutcome,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        self.provider_outcome_calls
            .lock()
            .unwrap()
            .push((decision_id.to_string(), provider));
        self.set_decision_outcome(decision_id, outcome, last_error)
    }
    fn set_seat_decision_outcome_with_provider<'a>(
        &'a self,
        decision_id: &'a str,
        outcome: RouteOutcome,
        last_error: Option<String>,
        provider: crate::routing_wire::ProviderOutcome,
        seat: crate::routing_cooldown::SeatRoute,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        self.seat_outcome_calls
            .lock()
            .unwrap()
            .push((decision_id.to_string(), seat));
        self.set_decision_outcome_with_provider(decision_id, outcome, last_error, provider)
    }
    fn model_reasoning_variants<'a>(
        &'a self,
        provider: &'a str,
        model: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<String>, String>> + Send + 'a>>
    {
        Box::pin(async move {
            Ok(self
                .live_panel_facts
                .lock()
                .unwrap()
                .as_ref()
                .into_iter()
                .flatten()
                .filter(|fact| fact.provider_id == provider && fact.model_id == model)
                .filter_map(|fact| fact.variant.clone())
                .collect())
        })
    }
    fn account_reset<'a>(
        &'a self,
        provider: &'a str,
        account: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<i64>, String>> + Send + 'a>>
    {
        Box::pin(async move {
            self.account_reset_calls
                .lock()
                .unwrap()
                .push((provider.into(), account.into()));
            Ok(*self.account_reset_reading.lock().unwrap())
        })
    }
    fn record_cooldown<'a>(
        &'a self,
        update: RouteCooldownUpdate,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            self.calls.lock().expect("calls poisoned").push(update);
            Ok(())
        })
    }

    fn set_decision_outcome<'a>(
        &'a self,
        decision_id: &'a str,
        outcome: RouteOutcome,
        last_error: Option<String>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            self.outcome_calls
                .lock()
                .expect("outcome calls poisoned")
                .push((decision_id.to_string(), outcome, last_error));
            match self
                .outcome_error
                .lock()
                .expect("outcome error poisoned")
                .clone()
            {
                Some(error) => Err(error),
                None => Ok(()),
            }
        })
    }

    fn route_is_cooled<'a>(
        &'a self,
        route_key: &'a str,
        _capacity_key: &'a str,
        _now: i64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, String>> + Send + 'a>>
    {
        Box::pin(async move {
            Ok(self
                .cooled_routes
                .lock()
                .expect("cooled routes poisoned")
                .contains(route_key))
        })
    }

    fn model_fact<'a>(
        &'a self,
        provider_id: &'a str,
        model_id: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<RouteModelFact, String>> + Send + 'a>,
    > {
        let calls = Arc::clone(&self.model_fact_calls);
        let result = Arc::clone(&self.model_fact_result);
        let by_route = Arc::clone(&self.model_facts_by_route);
        let provider_id = provider_id.to_string();
        let model_id = model_id.to_string();
        Box::pin(async move {
            let route_key = format!("{provider_id}/{model_id}");
            calls
                .lock()
                .expect("model fact calls poisoned")
                .push((provider_id, model_id));
            if let Some(fact) = by_route
                .lock()
                .expect("model facts poisoned")
                .get(&route_key)
                .cloned()
            {
                return Ok(fact);
            }
            result.lock().expect("model fact result poisoned").clone()
        })
    }

    fn module_catalog<'a>(
        &'a self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<RouteModuleCatalog, String>> + Send + 'a>,
    > {
        let calls = Arc::clone(&self.module_catalog_calls);
        let result = Arc::clone(&self.module_catalog_result);
        Box::pin(async move {
            calls.fetch_add(1, Ordering::Relaxed);
            result
                .lock()
                .expect("module catalog result poisoned")
                .clone()
        })
    }

    fn select_route<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::routing_cooldown::RouteSelectResult, String>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if input.consumer.as_deref()
                == Some(prefrontal_core::module_name!(".athena.synthesizer"))
            {
                let decision_id = format!("chair-selection:{}", input.task_id.as_deref().unwrap());
                self.chair_select_calls.lock().unwrap().push(input);
                if let Some(result) = self.chair_select_result.lock().unwrap().clone() {
                    return result;
                }
                let pin = self.live_synthesizer_pin.lock().unwrap().clone();
                let model = pin
                    .as_ref()
                    .map(|pin| pin.model.as_str())
                    .unwrap_or("mock/chair");
                // Routing never answers a settings pin whose account it already
                // refuses for credit or entitlement; it refuses the select instead.
                if let Some(cause) = self
                    .rejected_pins
                    .lock()
                    .unwrap()
                    .get(model)
                    .filter(|cause| {
                        matches!(
                            cause.as_str(),
                            "credential_billing_exhausted" | "credential_unentitled"
                        )
                    })
                {
                    return Err(format!("pin_unavailable: {model} ({cause})"));
                }
                let variant = pin.as_ref().and_then(|pin| pin.variant.as_deref());
                let mut prompt_params = json!({"runner": test_pin_runner(model)});
                if let Some(variant) = variant {
                    prompt_params["variant"] = json!(variant);
                }
                return Ok(crate::routing_cooldown::RouteSelectResult {
                    selected: SelectedRoute {
                        model: json!(model),
                        route_key: model.into(),
                        capacity_key: model.into(),
                        prompt_params,
                    },
                    decision_id,
                    decision_surface: crate::routing_cooldown::DecisionSurface::V1,
                });
            }
            self.select_calls
                .lock()
                .expect("select calls poisoned")
                .push(input);
            let callback = self.on_select_route.lock().unwrap().take();
            if let Some(callback) = callback {
                callback();
            }
            self.select_result
                .lock()
                .expect("select result poisoned")
                .clone()
                .unwrap_or_else(|| Err("unexpected route.select call".to_string()))
        })
    }

    fn select_pinned_route<'a>(
        &'a self,
        mut input: RouteSelectInput,
        pin: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        crate::routing_cooldown::RouteSelectResult,
                        crate::routing_cooldown::PoolCallError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            input.pin = Some(json!({"model": pin}));
            input.pin_fallback = None;
            match self
                .select_route_pin_only(input)
                .await
                .map_err(crate::routing_cooldown::PoolCallError::Unavailable)?
            {
                crate::routing_cooldown::PinOnlySelection::Admitted(route) => Ok(route),
                crate::routing_cooldown::PinOnlySelection::Rejected(reason)
                    if reason.cause == "concurrency_full" =>
                {
                    Err(crate::routing_cooldown::PoolCallError::Refused {
                        code: "no_route".into(),
                        message: reason.cause,
                        detail: Some(
                            json!({"reason":"concurrency_full","reset_at_ms":reason.until_ms}),
                        ),
                    })
                }
                crate::routing_cooldown::PinOnlySelection::Rejected(reason) => {
                    Err(crate::routing_cooldown::PoolCallError::Refused {
                        code: reason.cause,
                        message: format!("Pin {pin} refused"),
                        detail: None,
                    })
                }
            }
        })
    }

    fn select_route_pin_only<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::routing_cooldown::PinOnlySelection, String>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.pin_select_calls.lock().unwrap().push(input.clone());
            let model = input
                .pin
                .as_ref()
                .and_then(|pin| pin["model"].as_str())
                .unwrap_or_default()
                .to_string();
            if let Some(cause) = self.rejected_pins.lock().unwrap().get(&model).cloned() {
                return Ok(crate::routing_cooldown::PinOnlySelection::Rejected(
                    cause.into(),
                ));
            }
            if let Some((cause, until_ms)) = self
                .timed_pin_rejections
                .lock()
                .unwrap()
                .get(&model)
                .cloned()
            {
                if until_ms > now_ms() {
                    return Ok(crate::routing_cooldown::PinOnlySelection::Rejected(
                        crate::routing_cooldown::PinRejection {
                            cause,
                            until_ms: Some(until_ms),
                        },
                    ));
                }
            }
            if self.cooled_routes.lock().unwrap().contains(&model) {
                return Ok(crate::routing_cooldown::PinOnlySelection::Rejected(
                    "cooldown_active".into(),
                ));
            }
            // The public route may name an alias, not the runner's native
            // provider. Preserve both identities as real selection replies do.
            let (provider, model_id) = model
                .split_once('/')
                .expect("a route pin names provider/model");
            let mut prompt_params = json!({"providerID":provider,"modelID":model_id});
            if let Some(variant) = input.pin.as_ref().and_then(|pin| pin.get("variant")) {
                prompt_params["variant"] = variant.clone();
            }
            prompt_params["runner"] = test_pin_runner(&model);
            if let Some(project) = self.pin_project.lock().unwrap().as_ref() {
                prompt_params["project_id"] = json!(project);
            }
            Ok(crate::routing_cooldown::PinOnlySelection::Admitted(
                crate::routing_cooldown::RouteSelectResult {
                    decision_surface: *self.pin_surface.lock().unwrap(),
                    selected: crate::routing_cooldown::SelectedRoute {
                        model: json!(model),
                        route_key: model.clone(),
                        capacity_key: model.clone(),
                        prompt_params,
                    },
                    decision_id: format!("pin-decision:{model}"),
                },
            ))
        })
    }

    fn select_route_reporting_pin<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        (crate::routing_cooldown::RouteSelectResult, Option<String>),
                        String,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let pin = (input.pin == Some(json!({"slot": "lab_planner"})))
                .then(|| self.live_lab_planner_pin.lock().unwrap().clone())
                .flatten();
            let Some(pin) = pin else {
                return self
                    .select_route(input)
                    .await
                    .map(|selection| (selection, None));
            };
            let rejected = self
                .rejected_pins
                .lock()
                .unwrap()
                .get(&pin)
                .cloned()
                .or_else(|| {
                    self.cooled_routes
                        .lock()
                        .unwrap()
                        .contains(&pin)
                        .then(|| "cooldown_active".to_string())
                });
            if let Some(cause) = rejected {
                return self
                    .select_route(input)
                    .await
                    .map(|selection| (selection, Some(cause)));
            }
            self.select_calls.lock().unwrap().push(input);
            let mut prompt_params = json!({"runner": test_pin_runner(&pin)});
            if let Some(project) = self.pin_project.lock().unwrap().as_ref() {
                prompt_params["project_id"] = json!(project);
            }
            Ok((
                crate::routing_cooldown::RouteSelectResult {
                    decision_surface: *self.pin_surface.lock().unwrap(),
                    selected: crate::routing_cooldown::SelectedRoute {
                        model: json!(pin),
                        route_key: pin.clone(),
                        capacity_key: pin.clone(),
                        prompt_params,
                    },
                    decision_id: format!("lab-planner-decision:{pin}"),
                },
                None,
            ))
        })
    }

    fn catalog_model_keys(
        &self,
    ) -> crate::peer_presence::BoxFuture<'_, Result<Vec<String>, String>> {
        Box::pin(async {
            Ok(self
                .model_facts_by_route
                .lock()
                .unwrap()
                .keys()
                .cloned()
                .collect())
        })
    }

    fn estimate_panel<'a>(
        &'a self,
        input: RouteSelectPanelInput,
    ) -> crate::peer_presence::BoxFuture<
        'a,
        Result<crate::routing_cooldown::RouteSelectPanelResult, String>,
    > {
        self.select_panel(input)
    }

    fn select_panel<'a>(
        &'a self,
        input: RouteSelectPanelInput,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::routing_cooldown::RouteSelectPanelResult, String>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            self.panel_select_calls
                .lock()
                .expect("panel select calls poisoned")
                .push(input.clone());
            if let Some(facts) = self.live_panel_facts.lock().unwrap().clone() {
                let mut panel = crate::routing_test_fixtures::panel(
                    &input,
                    &facts,
                    *self.live_panel_policy.lock().unwrap(),
                    self.live_synthesizer_pin.lock().unwrap().clone(),
                )?;
                // The routing-wire/panels.json fixtures include the synthesizer
                // pin in their lookup keys. Use those keys to find the recorded
                // members, but model current panel replies without a chair pin.
                if let Some(policy) = panel.policy.as_mut().and_then(Value::as_object_mut) {
                    policy.remove("pins");
                }
                return Ok(panel);
            }
            self.panel_select_result
                .lock()
                .expect("panel select result poisoned")
                .clone()
                .unwrap_or_else(|| {
                    if input.task_id == "evidence-intake" {
                        // Admission-only fixtures have no routing service. Model
                        // the conservative default; seating tests supply real facts.
                        Ok(crate::routing_cooldown::RouteSelectPanelResult {
                            members: vec![PanelMember {
                                seat_variant: None,
                                route_key: "mock/member".into(),
                                prompt_params: json!({}),
                                family: None,
                                temperature: None,
                                max_output_tokens: Some(32_000),
                                context_window: Some(128_000),
                            }],
                            runner_up: Vec::new(),
                            shortfall: None,
                            policy: None,
                            decision_id: "intake-default".into(),
                        })
                    } else {
                        Err("unexpected route.select_panel call".to_string())
                    }
                })
        })
    }
}
