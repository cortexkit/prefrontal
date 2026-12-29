//! Public panels retain each seat's decision, capacities and replacement history.
use super::*;
use cortexkit_role_routing::budget::{quote, BudgetSeat};
use cortexkit_role_routing::panel::{
    check_panel_answer, check_panel_estimate_cost, check_panel_replacement,
    parse_select_panel_request_serving, PanelProblem, PanelReplacement, PanelReplacementRequest,
    PanelRequirements, PanelSeat, PanelState, SelectPanelAnswer, SelectPanelEstimate,
    SelectPanelRequest,
};

const PANEL_RULE_VIOLATION: &str = "panel_rule_violation";

/// Where a panel round's selection metadata keeps the panel's record: the request,
/// Routing's answer for all seats, and the replacements so far.
pub const PANEL_RECORD: &str = "routing_v1_panel";
/// Where a replacement member keeps Routing's answer that seated it.
pub const PANEL_REPLACEMENT: &str = "panel_replacement";
/// Where members stored by older versions keep a copy of the panel's whole record.
pub const MEMBER_PANEL_RECORD: &str = "panel_record";

/// Recover a selection refusal that rejects the request, rather than a route's
/// current availability. Unknown codes and capacity refusals can still be retried.
pub fn terminal_select_request_refusal(error: &str) -> Option<Refusal> {
    v1_select_refusal(error).filter(|refusal| match &refusal.code {
        RefusalCode::InvalidRequest
        | RefusalCode::InvalidRequirements
        | RefusalCode::UnknownConsumer
        | RefusalCode::ConsumerNotOwned => true,
        RefusalCode::NoRoute => {
            refusal.wait_until_ms().is_none()
                && matches!(
                    refusal.detail.get("reason").and_then(Value::as_str),
                    Some(
                        "all_inadequate"
                            | "context_too_small"
                            | "missing_capability"
                            | "none_without_extra_cost"
                    )
                )
        }
        RefusalCode::PinUnavailable => refusal.detail["reason"] == "costs_extra",
        code => matches!(
            code.as_str(),
            PANEL_RULE_VIOLATION | COST_RESTRICTION_UNCONFIRMED
        ),
    })
}

fn panel_cost_error(problem: &PanelProblem) -> Option<String> {
    matches!(
        problem,
        PanelProblem::CostEcho
            | PanelProblem::SeatAnswer {
                problem: AnswerProblem::CostEcho,
                ..
            }
    )
    .then(|| cost_restriction_error("echo_mismatch"))
}

fn panel_rule_error(
    problem: PanelProblem,
    request: &SelectPanelRequest,
    seats: &[PanelSeat],
) -> String {
    if let Some(error) = panel_cost_error(&problem) {
        return error;
    }
    let code = RefusalCode::parse(PANEL_RULE_VIOLATION);
    if let PanelProblem::PackageCeiling(slot) = problem {
        if let (Some(package), Some(seat)) = (
            request.package_tokens,
            seats.iter().find(|seat| seat.slot == slot),
        ) {
            // The rule reports a slot, not a token count. Quote the same returned
            // route capacities the validator used, including its unknown-limit fallback.
            let capacity = BudgetSeat::from_select_answer(&seat.answer);
            let ceiling = quote(std::slice::from_ref(&capacity), None)
                .expect("one seat")
                .package;
            let route = capacity.route_key;
            let fallback = if ceiling.context_window_known {
                ""
            } else {
                " (routing's fallback for unknown context)"
            };
            return v1_select_refusal_error(&Refusal::with(
                code,
                format!(
                    "The evidence package is {package} tokens, but seat {slot} ({route}) can take at most {} tokens{fallback}. Include less evidence, or seat a model with a larger context window.",
                    ceiling.tokens
                ),
                &json!({"slot":slot,"route_key":route,"package_tokens":package,"ceiling_tokens":ceiling.tokens}),
            ));
        }
    }
    v1_select_refusal_error(&Refusal::new(
        code,
        format!("Routing returned a panel that breaks a panel rule: {problem:?}."),
    ))
}

pub(super) fn call_error(error: RoutingCallError) -> String {
    match error {
        RoutingCallError::Module {
            code,
            message,
            detail,
        } => v1_select_refusal_error(&Refusal {
            code: RefusalCode::parse(&code),
            message,
            detail: detail
                .and_then(|v| v.as_object().cloned())
                .unwrap_or_default(),
        }),
        RoutingCallError::Transport(error) => v1_select_refusal_error(&Refusal::with(
            RefusalCode::RoutingUnavailable,
            "Prefrontal got no answer from routing while choosing panel models. Retry shortly; routing may be restarting.",
            &json!({"error":error}),
        )),
        RoutingCallError::Outage(error) => error,
    }
}

pub(super) fn request_body(
    input: &RouteSelectPanelInput,
    project: Option<&str>,
    exclude: Vec<String>,
    supports_harness_capabilities: bool,
) -> Value {
    let class = input.panel_spec["class"]
        .as_str()
        .unwrap_or("audit")
        .to_lowercase();
    let mut params = json!({"class":class,"consumer":input.consumer,"settings":{}});
    if let Some(cost) = input.cost {
        params["cost"] = json!(cost);
    }
    if let Some(project) = project {
        params["settings"]["project_id"] = json!(project);
    }
    if !exclude.is_empty() {
        params["exclude"] = json!(exclude);
    }
    let mut requirements = PanelRequirements::new();
    if input
        .required_capabilities
        .as_ref()
        .is_some_and(|caps| caps["vision"] == true)
    {
        requirements.modalities = Some(vec![Modality::Image]);
    }
    if let Some(context) = input
        .required_capabilities
        .as_ref()
        .and_then(|caps| caps["minContext"].as_f64())
        .filter(|context| context.is_finite() && *context > 0.0)
    {
        requirements.context_window = Some(context.ceil() as u64);
    }
    if supports_harness_capabilities {
        requirements.harness_capabilities = Some(CompletionKind::SubmitTool.harness_capabilities());
    }
    if requirements != PanelRequirements::default() {
        params["requirements"] = json!(requirements);
    }
    if let Some(temperatures) = input
        .panel_spec
        .get("temperatureSpread")
        .filter(|v| !v.is_null())
    {
        params["temperatures"] = temperatures.clone();
    }
    if let Some(tokens) = input.package_tokens {
        params["package_tokens"] = json!(tokens);
    }
    if let Some(seed) = &input.seed {
        params["seed"] = json!(seed);
    }
    let correlation = input
        .send_id
        .as_ref()
        .unwrap_or(&input.task_id)
        .chars()
        .take(cortexkit_role_routing::select::CORRELATION_ID_MAX_CHARS)
        .collect::<String>();
    if !correlation.is_empty() {
        params["correlation_id"] = json!(correlation);
    }
    if (1..=128).contains(&input.task_id.len())
        && input
            .task_id
            .bytes()
            .all(|byte| (0x21..=0x7e).contains(&byte))
    {
        params["task_ref"] = json!(input.task_id);
    }
    params
}

fn member(
    request: &SelectPanelRequest,
    panel_id: &str,
    seat: &PanelSeat,
    replaces: bool,
) -> Result<PanelMember, String> {
    let mut seat_request = request.seat_request(&[]);
    if replaces {
        // The replacement inherits the panel restriction without sending or echoing it.
        seat_request.cost = None;
    }
    let selected = route_select_from_v1(&seat_request, seat.answer.clone())?;
    let mut prompt_params = selected.selected.prompt_params;
    prompt_params["decision_id"] = json!(seat.answer.decision_id);
    prompt_params["replacementDecisionID"] = json!(seat.answer.decision_id);
    prompt_params[DecisionSurface::RECORD_KEY] = json!(DecisionSurface::V1);
    prompt_params["routing_answer"] = json!(seat.answer);
    prompt_params["panel_id"] = json!(panel_id);
    prompt_params["panel_slot"] = json!(seat.slot);
    Ok(PanelMember {
        route_key: selected.selected.route_key,
        prompt_params,
        family: seat.family.clone(),
        temperature: seat.temperature,
        max_output_tokens: Some(seat.answer.max_output_tokens),
        context_window: Some(seat.answer.context_window),
        seat_variant: Some(SeatVariant {
            variant: seat.answer.route.variant.clone(),
            source: "routing".into(),
        }),
    })
}

fn estimate_result(
    answer: SelectPanelEstimate,
    exclude_providers: &[String],
) -> RouteSelectPanelResult {
    let members = answer
        .seats
        .iter()
        .filter(|seat| !exclude_providers.contains(&seat.answer.route.provider))
        .map(|seat| PanelMember {
            route_key: seat.answer.route.route_key(),
            prompt_params: json!({}),
            family: seat.family.clone(),
            temperature: seat.temperature,
            max_output_tokens: Some(seat.answer.max_output_tokens),
            context_window: Some(seat.answer.context_window),
            seat_variant: Some(SeatVariant {
                variant: seat.answer.route.variant.clone(),
                source: "routing".into(),
            }),
        })
        .collect::<Vec<_>>();
    let shortfall = if members.len() < answer.policy.size as usize {
        Some(
            answer
                .shortfall
                .as_ref()
                .map(|s| json!(s))
                .unwrap_or_else(|| json!({"code":"pool_exhausted"})),
        )
    } else {
        None
    };
    let mut policy = json!(answer.policy);
    policy["width"] = json!(answer.policy.size);
    policy["topK"] = json!(answer.policy.top);
    policy["extras"] = json!(answer.policy.extra);
    RouteSelectPanelResult {
        members,
        runner_up: Vec::new(),
        shortfall,
        policy: Some(policy),
        // Capacity-only results never carry a reportable decision or panel record.
        decision_id: String::new(),
    }
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn retained_selection(
    member: &PanelMember,
) -> Option<Result<RouteSelectResult, String>> {
    let value = member.prompt_params.get("routing_answer")?;
    Some((|| {
        let answer = serde_json::from_value::<SelectAnswer>(value.clone())
            .map_err(|error| error.to_string())?;
        let request = match member.prompt_params.get(MEMBER_PANEL_RECORD) {
            Some(record) => serde_json::from_value::<SelectPanelRequest>(record["request"].clone())
                .map_err(|error| error.to_string())?,
            None => SelectPanelRequest::new(
                cortexkit_role_routing::panel::PanelClass::Audit,
                prefrontal_core::module_name!(".athena"),
            ),
        };
        let mut selected = route_select_from_v1(&request.seat_request(&[]), answer)
            .map_err(|error| error.to_string())?;
        if let Some(project) = member.prompt_params["project_id"].as_str() {
            selected.selected.prompt_params["project_id"] = json!(project);
        }
        Ok(selected)
    })())
}

impl LazyRoutingCooldownRecorder {
    pub(super) async fn public_panel(
        &self,
        input: RouteSelectPanelInput,
        estimate: bool,
    ) -> Result<RouteSelectPanelResult, String> {
        if input.substrate != WorkerSubstrate::Broca {
            return Err(v1_select_refusal_error(&Refusal::with(
                RefusalCode::RoutingUnavailable,
                "core selects Athena and spec panels only for Broca workers, and this request named another runner",
                &json!({"operation":"route.select_panel"}),
            )));
        }
        let projects = self.projects.lock().unwrap().clone();
        let panel_folder = input.project_root.as_deref().map(Path::new);
        let directory = panel_folder.or(self.project_root.as_deref());
        if let Some(projects) = projects {
            crate::persona::workspace_prompt::refresh_index_until(&projects, || {
                self.spending_project.is_some()
                    || self.bound_project.is_some()
                    || directory.is_none_or(|directory| {
                        crate::persona::workspace_prompt::routing_project(directory).is_some()
                    })
            })
            .await;
        }
        let project = self.spending_project.clone().unwrap_or_else(|| {
            self.bound_project.clone().or_else(|| {
                directory
                    .and_then(crate::persona::workspace_prompt::routing_project)
                    .map(|(id, _)| id)
            })
        });
        let bare = v1_exclude_providers(&input.exclude_route_keys);
        let mut exclude = v1_exclude(&input.exclude_route_keys);
        if !bare.is_empty() {
            let snapshot = self.catalog_snapshot().await.ok_or_else(|| {
                v1_select_refusal_error(&Refusal::with(
                    RefusalCode::RoutingUnavailable,
                    "excluding a whole provider needs Fusiform's model catalog, which core hasn't loaded yet, so no panel was selected. Retry once Fusiform is reachable",
                    &json!({"operation":"route.select_panel"}),
                ))
            })?;
            for key in snapshot.models.keys() {
                if key
                    .split_once('/')
                    .is_some_and(|(provider, _)| bare.iter().any(|p| p == provider))
                {
                    exclude.push(key.clone());
                }
            }
            exclude.sort();
            exclude.dedup();
        }
        let lease = self.lease_project(project.as_deref()).await?;
        let provider = self.v1_provider(&lease).await?;
        if let Err(error) = require_cost_group(input.cost, &provider.description) {
            self.forget_discovery(&lease);
            return Err(error);
        }
        if !provider
            .description
            .capabilities
            .iter()
            .any(|group| group == "select_panel")
        {
            return Err(v1_select_refusal_error(&Refusal::with(
                RefusalCode::RoutingUnavailable,
                "the running routing build doesn't serve panel selection (its describe lists no select_panel group), so no panel was selected",
                &json!({"operation":"route.select_panel"}),
            )));
        }
        let mut params = request_body(
            &input,
            project.as_deref(),
            exclude,
            provider.description.serves(SELECT_HARNESS_CAPABILITIES),
        );
        if estimate
            && provider
                .description
                .capabilities
                .iter()
                .any(|g| g == "select_panel_estimate")
        {
            params["estimate"] = json!(true);
            let request =
                parse_select_panel_request_serving(&params, &provider.description.capabilities)
                    .map_err(|r| v1_select_refusal_error(&r))?;
            match self
                .send_with_timeout(
                    &lease,
                    ROUTE_SELECT_PANEL_OP,
                    params.clone(),
                    ESTIMATE_CALL_TIMEOUT,
                    panel_folder,
                )
                .await
            {
                Ok(bytes) => {
                    let answer =
                        cortexkit_role_routing::wire::read_reply::<SelectPanelEstimate>(&bytes)
                            .map_err(|e| e.to_string())?;
                    check_panel_estimate_cost(&request, &answer)
                        .map_err(|problem| panel_rule_error(problem, &request, &[]))?;
                    return Ok(estimate_result(answer, &bare));
                }
                Err(RoutingCallError::Module { code, detail, .. })
                    if code == "invalid_request"
                        && detail.as_ref().is_some_and(|d| d["field"] == "estimate") => {}
                Err(error) => return Err(call_error(error)),
            }
            params.as_object_mut().unwrap().remove("estimate");
        }
        // Older routers omit the capability or refuse the new field. Only that
        // compatibility path still selects normally and cancels every seat below.
        let request =
            parse_select_panel_request_serving(&params, &provider.description.capabilities)
                .map_err(|r| v1_select_refusal_error(&r))?;
        let bytes = self
            .send_with_timeout(
                &lease,
                ROUTE_SELECT_PANEL_OP,
                params,
                CALL_TIMEOUT,
                panel_folder,
            )
            .await
            .map_err(call_error)?;
        let mut answer = cortexkit_role_routing::wire::read_reply::<SelectPanelAnswer>(&bytes)
            .map_err(|e| e.to_string())?;
        check_panel_answer(&request, &answer)
            .map_err(|problem| panel_rule_error(problem, &request, &answer.seats))?;
        self.restore_decision_project(&answer.panel_id, project.as_deref());
        let original = answer.clone();
        let mut state = PanelState::new(request.clone(), answer.clone());
        let mut history = Vec::new();
        for seat in &mut answer.seats {
            while bare.contains(&seat.answer.route.provider) {
                let mut replace = PanelReplacementRequest::new(&answer.panel_id, seat.slot);
                replace.exclude = Some(vec![seat.answer.route.route_key()]);
                let bytes = self
                    .send_with_timeout(
                        &lease,
                        ROUTE_SELECT_PANEL_OP,
                        json!(replace),
                        CALL_TIMEOUT,
                        panel_folder,
                    )
                    .await
                    .map_err(call_error)?;
                let replacement =
                    cortexkit_role_routing::wire::read_reply::<PanelReplacement>(&bytes)
                        .map_err(|e| e.to_string())?;
                check_panel_replacement(&state, &replace, &replacement).map_err(|problem| {
                    panel_rule_error(problem, &request, replacement.seat.as_slice())
                })?;
                self.restore_decision_project(&seat.answer.decision_id, project.as_deref());
                self.cancel_selection(&seat.answer.decision_id).await?;
                state.apply(&replacement);
                history.push(replacement.clone());
                match replacement.seat {
                    Some(next) => *seat = next,
                    None => break,
                }
            }
        }
        answer
            .seats
            .retain(|seat| !bare.contains(&seat.answer.route.provider));
        let mut members = Vec::new();
        for seat in &answer.seats {
            self.restore_decision_project(&seat.answer.decision_id, project.as_deref());
            let store = self.report_store.lock().unwrap().clone();
            if let Some(store) = store {
                store
                    .routing_report_register_decision(
                        &seat.answer.decision_id,
                        project.as_deref(),
                        crate::clock::now_ms(),
                    )
                    .map_err(|e| e.to_string())?;
            }
            let replaces = history.iter().any(|replacement| {
                replacement
                    .seat
                    .as_ref()
                    .is_some_and(|next| next.answer.decision_id == seat.answer.decision_id)
            });
            let mut member = member(&request, &answer.panel_id, seat, replaces)?;
            if let Some(project) = project.as_deref() {
                member.prompt_params["project_id"] = json!(project);
            }
            members.push(member);
        }
        let mut policy = json!(answer.policy);
        policy["size"] = json!(answer.policy.size);
        policy["topK"] = json!(answer.policy.top);
        policy["extras"] = json!(answer.policy.extra);
        policy[PANEL_RECORD] = json!({"request":request,"answer":original,"history":history,"project_id":project,"exclude_providers":bare});
        let shortfall = if answer.seats.len() < answer.policy.size as usize {
            Some(
                answer
                    .shortfall
                    .as_ref()
                    .map(|s| json!(s))
                    .unwrap_or_else(|| json!({"code":"pool_exhausted"})),
            )
        } else {
            None
        };
        let result = RouteSelectPanelResult {
            members,
            runner_up: Vec::new(),
            shortfall,
            policy: Some(policy),
            decision_id: answer.panel_id,
        };
        if estimate {
            for seat in &answer.seats {
                self.cancel_selection(&seat.answer.decision_id).await?;
            }
        }
        Ok(result)
    }

    pub(super) async fn public_replacement(
        &self,
        record: Value,
        slot: u64,
        exclude: Vec<String>,
        cost: Option<Cost>,
    ) -> Result<(Option<PanelMember>, Value), String> {
        let request: SelectPanelRequest =
            serde_json::from_value(record["request"].clone()).map_err(|e| e.to_string())?;
        let answer: SelectPanelAnswer =
            serde_json::from_value(record["answer"].clone()).map_err(|e| e.to_string())?;
        if cost.is_some() && cost != request.cost {
            return Err(cost_restriction_error("panel_not_restricted"));
        }
        if request.cost.is_some() {
            check_panel_answer(&request, &answer)
                .map_err(|problem| panel_rule_error(problem, &request, &answer.seats))?;
        }
        let mut state = PanelState::new(request.clone(), answer.clone());
        let mut history: Vec<PanelReplacement> =
            serde_json::from_value(record["history"].clone()).map_err(|e| e.to_string())?;
        for old in &history {
            state.apply(old);
        }
        self.restore_decision_project(&answer.panel_id, record["project_id"].as_str());
        let lease = self.lease_project(record["project_id"].as_str()).await?;
        let provider = self.v1_provider(&lease).await?;
        if let Err(error) = require_cost_group(request.cost, &provider.description) {
            self.forget_discovery(&lease);
            return Err(error);
        }
        if !provider
            .description
            .capabilities
            .iter()
            .any(|g| g == "select_panel")
        {
            return Err(v1_select_refusal_error(&Refusal::with(
                RefusalCode::RoutingUnavailable,
                "the running routing build doesn't serve panel selection (its describe lists no select_panel group), so no replacement seat was selected",
                &json!({"operation":"route.select_panel"}),
            )));
        }
        let mut replace = PanelReplacementRequest::new(&answer.panel_id, slot);
        if !exclude.is_empty() {
            replace.exclude = Some(exclude);
        }
        let bare: Vec<String> =
            serde_json::from_value(record["exclude_providers"].clone()).unwrap_or_default();
        let mut dropped = false;
        let mut result_member;
        loop {
            let bytes = self
                .send(&lease, ROUTE_SELECT_PANEL_OP, json!(replace))
                .await
                .map_err(call_error)?;
            let replacement = cortexkit_role_routing::wire::read_reply::<PanelReplacement>(&bytes)
                .map_err(|e| e.to_string())?;
            check_panel_replacement(&state, &replace, &replacement).map_err(|problem| {
                panel_cost_error(&problem).unwrap_or_else(|| problem.to_string())
            })?;
            state.apply(&replacement);
            history.push(replacement.clone());
            if let Some(seat) = replacement.seat.as_ref() {
                self.restore_decision_project(
                    &seat.answer.decision_id,
                    record["project_id"].as_str(),
                );
                if bare.contains(&seat.answer.route.provider) {
                    dropped = true;
                    self.cancel_selection(&seat.answer.decision_id).await?;
                    replace
                        .exclude
                        .get_or_insert_with(Vec::new)
                        .push(seat.answer.route.route_key());
                    continue;
                }
                let store = self.report_store.lock().unwrap().clone();
                if let Some(store) = store {
                    store
                        .routing_report_register_decision(
                            &seat.answer.decision_id,
                            record["project_id"].as_str(),
                            crate::clock::now_ms(),
                        )
                        .map_err(|e| e.to_string())?;
                }
                let mut seated = member(&request, &answer.panel_id, seat, true)?;
                // Models of excluded providers that Routing offered first never held
                // the seat, so the member keeps only the answer that seated it.
                seated.prompt_params[PANEL_REPLACEMENT] = json!(replacement);
                result_member = Some(seated);
            } else {
                result_member = None;
            }
            break;
        }
        let mut record = record;
        record["history"] = json!(history);
        record["dropped"] = json!(dropped && result_member.is_none());
        if let Some(member) = &mut result_member {
            if let Some(project) = record["project_id"].as_str() {
                member.prompt_params["project_id"] = json!(project);
            }
        }
        Ok((result_member, record))
    }
}
