use super::*;
use prefrontal_base::llm_runner_consumer::spend_limit::{
    may_switch_for_spend_limit, OnSpendLimit, SpendLimitEvidence, SpendRestriction,
    ON_SPEND_LIMIT_FIELD, SPEND_LIMIT_DECLINED,
};
use prefrontal_base::routing_cooldown::{DecisionSurface, RouteSelectInput, SelectedRoute};
use prefrontal_base::routing_cooldown::{MEMBER_PANEL_RECORD, PANEL_RECORD};
use serde::{Deserialize, Serialize};

mod timed_retry;

pub(crate) const RESTRICTED_SEAT: &str = "restrictedSpendSeat";
pub(crate) const REFUSE_SPEND: &str = "refuseSpendLimit";
pub(super) const SPEND_REFUSAL: &str = "consultSpendLimit";
pub(super) const NO_RUNNER_WITHOUT_EXTRA_COST: &str =
    "A spending limit is reached, and the program for this model can't promise that it uses only models without extra cost.";

/// A selection is committed for the whole refused group, before any seat starts.
/// A restart reuses the saved decisions and prepares only the missing attempts.
#[derive(Debug, Deserialize, Serialize)]
struct PanelSpendRecovery {
    restriction: SpendRestriction,
    #[serde(default)]
    successors: BTreeMap<String, Option<PanelMember>>,
    #[serde(default)]
    spares: Vec<PanelMember>,
    #[serde(default)]
    singles: BTreeMap<String, Option<SingleSpendSeat>>,
    #[serde(default)]
    retry_times: BTreeMap<String, u64>,
    #[serde(default)]
    pending_cancel: BTreeMap<String, String>,
    #[serde(default)]
    lifted: bool,
}

#[derive(Debug, Deserialize, Serialize)]
struct SingleSpendSeat {
    selected: SelectedRoute,
    decision_id: String,
    decision_surface: DecisionSurface,
}

impl PanelSpendRecovery {
    fn read(consult: &ConsultRecord) -> Option<Self> {
        let config: Value = serde_json::from_str(consult.effective_config_json.as_deref()?).ok()?;
        serde_json::from_value(config.get("spendRecovery")?.clone()).ok()
    }

    fn for_refusal(consult: &ConsultRecord, evidence: &Value, now: u64) -> Option<Self> {
        let SpendLimitEvidence::MaySwitch(evidence) = SpendLimitEvidence::from_refusal(
            cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED,
            evidence.get("detail"),
        ) else {
            return None;
        };
        Some(
            Self::read(consult)
                .filter(|saved| saved.cost_at(now).is_some())
                .unwrap_or_else(|| PanelSpendRecovery {
                    restriction: SpendRestriction::new(&evidence.limit, now),
                    successors: BTreeMap::new(),
                    spares: Vec::new(),
                    singles: BTreeMap::new(),
                    retry_times: BTreeMap::new(),
                    pending_cancel: BTreeMap::new(),
                    lifted: false,
                }),
        )
    }

    fn assign(
        &mut self,
        attempt_id: &str,
        temperature: Option<f64>,
        used: &mut BTreeSet<String>,
        families: &mut BTreeSet<String>,
    ) {
        let candidate = self
            .spares
            .iter()
            .position(|member| seating::spare_may_fill_seat(member, used, families));
        let replacement = candidate.map(|index| {
            let mut member = self.spares.remove(index);
            used.insert(member.route_key.clone());
            used.extend(capacity_from_route_key(&member.route_key));
            families.extend(member.family.clone());
            member.temperature = temperature;
            member
        });
        self.successors.insert(attempt_id.to_owned(), replacement);
    }

    fn save(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<bool, ManagerOpError> {
        let journal = serde_json::to_value(self)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        ports
            .store()
            .record_consult_spend_recovery(consult, Some(&journal))
            .map_err(ManagerOpError::store)
    }

    fn cost_at(&self, now: u64) -> Option<cortexkit_role_routing::cost::Cost> {
        (!self.lifted)
            .then(|| self.restriction.cost_at(now))
            .flatten()
    }
}

pub(crate) fn cost(
    consult: &ConsultRecord,
    now: i64,
) -> Option<cortexkit_role_routing::cost::Cost> {
    PanelSpendRecovery::read(consult)?.cost_at(now.try_into().unwrap_or_default())
}

/// Only an attempt that actually opted in can authorize a replacement.
pub(crate) fn opted_in(ports: &dyn CampaignPorts, attempt: &LlmAttemptRecord) -> bool {
    ports
        .store()
        .get_llm_attempt_payload(&attempt.attempt_id)
        .ok()
        .flatten()
        .and_then(|body| serde_json::from_str::<Value>(&body).ok())
        .is_some_and(|body| body[ON_SPEND_LIMIT_FIELD] == "refuse")
}

pub(crate) fn spend_error(detail: Option<&Value>, delivered: bool) -> Option<Value> {
    use cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED;
    match SpendLimitEvidence::from_refusal(SPEND_LIMIT_REACHED, detail) {
        SpendLimitEvidence::MaySwitch(_) | SpendLimitEvidence::CannotSwitch(_) => Some(json!({
            "code": SPEND_LIMIT_REACHED,
            (SPEND_REFUSAL): {"detail": detail, "delivered": delivered},
        })),
        SpendLimitEvidence::Declined { .. } => Some(json!({
            "code": SPEND_LIMIT_DECLINED,
            "detail": detail,
            "delivered": delivered,
        })),
        SpendLimitEvidence::NoLimit => None,
    }
}

pub(crate) fn spending_declined(attempt: &LlmAttemptRecord) -> bool {
    crate::consult::query_items::attempt_error_code(attempt).as_deref()
        == Some(SPEND_LIMIT_DECLINED)
}

fn refusal(attempt: &LlmAttemptRecord) -> Option<Value> {
    let error = serde_json::from_str::<Value>(attempt.error_json.as_deref()?).ok()?;
    error.get(SPEND_REFUSAL).cloned()
}

fn may_switch(evidence: &Value) -> bool {
    matches!(
        SpendLimitEvidence::from_refusal(
            cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED,
            evidence.get("detail"),
        ),
        SpendLimitEvidence::MaySwitch(_)
    )
}

fn timed_refusal(error: &str, now: u64) -> Option<u64> {
    prefrontal_base::routing_cooldown::v1_select_refusal(error)?
        .detail
        .get("reset_at_ms")?
        .as_u64()
        .filter(|reset| *reset > now)
}

pub(crate) fn was_refused(attempt: &LlmAttemptRecord) -> bool {
    refusal(attempt).is_some()
}

fn may_recover(attempt: &LlmAttemptRecord) -> bool {
    matches!(
        attempt.state,
        LlmAttemptState::Failed | LlmAttemptState::Dead
    ) && was_refused(attempt)
}

pub(super) fn delivered_before_refusal(attempt: &LlmAttemptRecord) -> bool {
    refusal(attempt).is_some_and(|error| error["delivered"] == true)
}

impl CampaignService {
    pub(crate) async fn recover_panel_spend(
        &self,
        ports: Arc<dyn CampaignPorts>,
        preparation: &mut seating::SeatPreparation<'_>,
        members: &[Option<PanelMember>],
        leaves: &[Option<&LlmAttemptRecord>],
    ) -> Result<bool, ManagerOpError> {
        let mut refused = leaves
            .iter()
            .flatten()
            .copied()
            .filter(|attempt| may_recover(attempt))
            .collect::<Vec<_>>();
        let snapshot = preparation.snapshot;
        let mut waiting = false;
        for attempt in &refused {
            if refusal(attempt).is_some_and(|evidence| !may_switch(&evidence)) {
                self.prepare_spend_wait_successor(ports.as_ref(), &snapshot.consult, attempt)?;
                waiting = true;
            }
        }
        refused.retain(|attempt| refusal(attempt).is_some_and(|evidence| may_switch(&evidence)));
        let Some(first) = refused.first().and_then(|attempt| refusal(attempt)) else {
            return Ok(waiting);
        };
        let now = ports.recovery_clock().now_ms();
        let now_ms = now.try_into().unwrap_or_default();
        let Some(mut recovery) = PanelSpendRecovery::for_refusal(&snapshot.consult, &first, now_ms)
        else {
            return Ok(false);
        };
        let need_plan = refused
            .iter()
            .any(|attempt| !recovery.successors.contains_key(&attempt.attempt_id));
        if need_plan {
            // Wait for these prepared sends to receive their first outcomes
            // so refusals from the group share one selection.
            if leaves
                .iter()
                .flatten()
                .any(|attempt| attempt.state == LlmAttemptState::Prepared)
            {
                return Ok(true);
            }
            let mut used = seating::consult_used_routes(snapshot, preparation.panel_rounds);
            let mut families = BTreeSet::new();
            let mut family_by_attempt = BTreeMap::new();
            for (member, attempt) in members.iter().zip(leaves) {
                let context = attempt
                    .and_then(|attempt| attempt.registry_context_json.as_deref())
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
                let family = context
                    .as_ref()
                    .and_then(|ctx| ctx["member"]["family"].as_str())
                    .or_else(|| member.as_ref()?.family.as_deref());
                if let Some(family) = family {
                    families.insert(family.to_owned());
                    if let Some(attempt) = attempt {
                        family_by_attempt.insert(attempt.attempt_id.as_str(), family.to_owned());
                    }
                }
            }
            if recovery.restriction.switch_attempts == 0 {
                let (spares, retry) = self
                    .select_spend_panel(ports.as_ref(), snapshot, &used, now_ms)
                    .await?;
                recovery.spares.extend(spares);
                recovery.restriction.next_try_at_ms = retry;
                recovery.restriction.switch_attempts = 1;
            }
            for attempt in &refused {
                if !recovery.successors.contains_key(&attempt.attempt_id) {
                    // This seat takes its original family's place again if no spare fits.
                    let original_family = family_by_attempt.get(attempt.attempt_id.as_str());
                    if let Some(family) = original_family {
                        families.remove(family);
                    }
                    let temperature = member_slot(&attempt.subject_key)
                        .and_then(|slot| members.get(slot))
                        .and_then(Option::as_ref)
                        .and_then(|member| member.temperature);
                    recovery.assign(&attempt.attempt_id, temperature, &mut used, &mut families);
                    if recovery.successors[&attempt.attempt_id].is_none() {
                        families.extend(original_family.cloned());
                        if let Some(retry) = recovery.restriction.next_try_at_ms {
                            recovery
                                .retry_times
                                .insert(attempt.attempt_id.clone(), retry);
                        }
                    }
                }
            }
            if !recovery.save(ports.as_ref(), &snapshot.consult)? {
                return Ok(true);
            }
        }
        for attempt in refused {
            if let Some(member) = recovery
                .successors
                .get(&attempt.attempt_id)
                .and_then(Option::as_ref)
            {
                let Some(slot) = member_slot(&attempt.subject_key) else {
                    continue;
                };
                let submit_tool = self.panel_runner_supports_submit(member).await;
                self.prepare_member_attempt_in_visit(
                    ports.clone(),
                    preparation,
                    slot,
                    member,
                    Some(&attempt.subject_key),
                    1,
                    submit_tool,
                )
                .await?;
            } else {
                self.prepare_spend_wait_successor(ports.as_ref(), &snapshot.consult, attempt)?;
            }
        }
        Ok(true)
    }

    pub(in crate::consult::runtime) fn restricted_spare(
        &self,
        consult: &ConsultRecord,
        used: &BTreeSet<String>,
        families: &BTreeSet<String>,
    ) -> Option<PanelMember> {
        PanelSpendRecovery::read(consult)?
            .spares
            .into_iter()
            .find(|member| seating::spare_may_fill_seat(member, used, families))
    }

    fn prepare_spend_wait_successor(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        predecessor: &LlmAttemptRecord,
    ) -> Result<(), ManagerOpError> {
        let body = ports
            .store()
            .get_llm_attempt_payload(&predecessor.attempt_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt("spend-limit predecessor has no saved payload")
            })?;
        let mut body: Value = serde_json::from_str(&body)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        if let Some(body) = body.as_object_mut() {
            body.remove(ON_SPEND_LIMIT_FIELD);
        }
        self.create_consult_successor_with_payload(
            ports,
            consult,
            predecessor,
            &body.to_string(),
            None,
        )?;
        self.kick_consult(ports, predecessor.consult_id.clone());
        Ok(())
    }

    async fn select_spend_panel(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        used: &BTreeSet<String>,
        now: u64,
    ) -> Result<(Vec<PanelMember>, Option<u64>), ManagerOpError> {
        let (mut input, _) = self.round_zero_select_input(snapshot, &executed_plan(snapshot)?)?;
        input.cost = Some(cortexkit_role_routing::cost::Cost::NothingExtra);
        input.package_tokens = Some(self.consult_seating_package_tokens(ports, snapshot).await?);
        input.exclude_route_keys.extend(used.iter().cloned());
        let mut panel = match self.ctx.route_cooldown_recorder.select_panel(input).await {
            Ok(panel) => panel,
            Err(error) => return Ok((Vec::new(), timed_refusal(&error, now))),
        };
        panel.adopt_routed_seat_variants();
        let retry = panel
            .shortfall
            .as_ref()
            .and_then(|shortfall| shortfall["detail"]["causes"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|cause| cause["reset_at_ms"].as_u64())
            .filter(|reset| *reset > now)
            .min();
        let record = panel
            .policy
            .as_ref()
            .and_then(|policy| policy.get(PANEL_RECORD));
        let Some(record) = record.filter(|record| record["request"]["cost"] == "nothing_extra")
        else {
            return Ok((Vec::new(), None));
        };
        let mut spares = Vec::new();
        for mut member in panel.members {
            if !self.runner_honors_cost(&member.prompt_params).await {
                if let Some(decision) = member.prompt_params["replacementDecisionID"].as_str() {
                    self.ctx
                        .route_cooldown_recorder
                        .cancel_route_decision(decision)
                        .await
                        .map_err(ManagerOpError::executor)?;
                }
                continue;
            }
            member.prompt_params[MEMBER_PANEL_RECORD] = record.clone();
            member.prompt_params[RESTRICTED_SEAT] = json!(true);
            spares.push(member);
        }
        Ok((spares, retry))
    }

    async fn select_spend_single(
        &self,
        mut input: RouteSelectInput,
        now: u64,
    ) -> Result<(Option<SingleSpendSeat>, Option<u64>), ManagerOpError> {
        input.cost = Some(cortexkit_role_routing::cost::Cost::NothingExtra);
        match self.ctx.route_cooldown_recorder.select_route(input).await {
            Ok(mut result)
                if self
                    .runner_honors_cost(&result.selected.prompt_params)
                    .await =>
            {
                result.selected.prompt_params[RESTRICTED_SEAT] = json!(true);
                Ok((
                    Some(SingleSpendSeat {
                        selected: result.selected,
                        decision_id: result.decision_id,
                        decision_surface: result.decision_surface,
                    }),
                    None,
                ))
            }
            Ok(result) => {
                self.ctx
                    .route_cooldown_recorder
                    .cancel_route_decision(&result.decision_id)
                    .await
                    .map_err(ManagerOpError::executor)?;
                Ok((None, None))
            }
            Err(error) => Ok((None, timed_refusal(&error, now))),
        }
    }

    /// Retry a single-seat phase with the same demand it used the first time.
    pub(crate) async fn recover_single_consult_spend(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        attempt: &LlmAttemptRecord,
        input: impl FnOnce() -> Result<RouteSelectInput, ManagerOpError>,
    ) -> Result<bool, ManagerOpError> {
        let Some(evidence) = refusal(attempt).filter(|_| may_recover(attempt)) else {
            return Ok(false);
        };
        let now = ports
            .recovery_clock()
            .now_ms()
            .try_into()
            .unwrap_or_default();
        let Some(mut recovery) = PanelSpendRecovery::for_refusal(consult, &evidence, now) else {
            self.prepare_spend_wait_successor(ports, consult, attempt)?;
            return Ok(true);
        };
        if !recovery.singles.contains_key(&attempt.attempt_id) {
            let mut selected = None;
            if recovery.restriction.switch_attempts == 0 {
                let (candidate, retry) = self.select_spend_single(input()?, now).await?;
                selected = candidate;
                recovery.restriction.next_try_at_ms = retry;
                if let (None, Some(retry)) = (&selected, retry) {
                    recovery
                        .retry_times
                        .insert(attempt.attempt_id.clone(), retry);
                }
                recovery.restriction.switch_attempts = 1;
            }
            recovery
                .singles
                .insert(attempt.attempt_id.clone(), selected);
            if !recovery.save(ports, consult)? {
                return Ok(true);
            }
        }
        let selected = recovery
            .singles
            .get(&attempt.attempt_id)
            .and_then(Option::as_ref);
        if let Some(selected) = selected {
            self.create_consult_successor_on_route(
                ports,
                consult,
                attempt,
                Some(SelectedSuccessorRoute {
                    route_key: &selected.selected.route_key,
                    prompt_params: &selected.selected.prompt_params,
                    capacity_key: Some(&selected.selected.capacity_key),
                    decision_id: &selected.decision_id,
                    decision_surface: selected.decision_surface,
                }),
            )?;
            self.kick_consult(ports, attempt.consult_id.clone());
        } else {
            self.prepare_spend_wait_successor(ports, consult, attempt)?;
        }
        Ok(true)
    }

    pub(crate) fn settle_consult_spend_refusal(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        let refusal = ports
            .store()
            .attempt_broca_refusal(&attempt.session_id, &attempt.send_id)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
        let Some(refusal) = refusal
            .filter(|row| row["code"] == cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED)
        else {
            return false;
        };
        let Some(error) = spend_error(refusal.get("detail"), false)
            .filter(|error| error["code"] == SPEND_LIMIT_DECLINED || opted_in(ports, attempt))
        else {
            return false;
        };
        let result = if attempt.state == LlmAttemptState::Prepared {
            ports
                .store()
                .fail_llm_attempt_send(&attempt.attempt_id, &error.to_string(), now)
        } else {
            ports.store().reject_llm_attempt_reply(
                &attempt.attempt_id,
                &error.to_string(),
                None,
                now,
            )
        };
        if attempt_write_applied(
            &attempt.attempt_id,
            "record refused spending admission",
            result,
        ) {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
        true
    }

    pub(crate) async fn consult_spend_option(
        &self,
        pinned: bool,
        params: &Value,
    ) -> Option<OnSpendLimit> {
        if pinned || params[RESTRICTED_SEAT] == true {
            return None;
        }
        let groups = self
            .ctx
            .route_cooldown_recorder
            .routing_capability_groups()
            .await
            .ok()?;
        if !groups.iter().any(|group| group == "cost_nothing_extra") {
            return None;
        }
        let placement = prefrontal_core::manager::substrate::WorkerPlacement::from_model(params)
            .unwrap_or_default();
        let consumer = self
            .work
            .llm_runner_consumer_for_placement(&placement)
            .await
            .ok()?;
        let description = consumer
            .role_description(consumer.connection_epoch())
            .await?;
        may_switch_for_spend_limit(false, &groups, Some(&description))
            .then_some(OnSpendLimit::Refuse)
    }

    pub(crate) async fn mark_chair_spend_option(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        round_zero: Option<&PanelRoundRecord>,
        params: &mut Value,
    ) {
        if cost(consult, ports.recovery_clock().now_ms()).is_none()
            && self
                .consult_spend_option(
                    seating::synthesizer_pinned_by_person(consult, round_zero),
                    params,
                )
                .await
                .is_some()
        {
            params[REFUSE_SPEND] = json!(true);
        }
    }

    pub(crate) async fn recover_chair_spend(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        attempt: &LlmAttemptRecord,
        completion: CompletionKind,
    ) -> Result<bool, ManagerOpError> {
        self.recover_single_consult_spend(ports, &snapshot.consult, attempt, || {
            super::chair_credit::synthesizer_route_input(&snapshot.consult, completion, None, &[])
        })
        .await
    }

    pub(crate) async fn runner_honors_cost(&self, params: &Value) -> bool {
        let placement = prefrontal_core::manager::substrate::WorkerPlacement::from_model(params)
            .unwrap_or_default();
        match self
            .work
            .llm_runner_consumer_for_placement(&placement)
            .await
        {
            Ok(runner) => {
                runner
                    .mode3_feature_advertised(
                        cortexkit_role_llm_runner::capabilities::DECISION_ACCOUNTS_ONLY,
                    )
                    .await
            }
            Err(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spend_detail() -> Value {
        let vectors = cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json").unwrap();
        let vectors: Value = serde_json::from_str(vectors).unwrap();
        vectors["refusal"]["detail"].clone()
    }

    fn spare(route: &str, family: &str) -> PanelMember {
        serde_json::from_value(json!({
            "routeKey": route,
            "family": family,
            "temperature": 1.0,
            "promptParams": {"panel_id":"new-panel", "replacementDecisionID":route},
        }))
        .unwrap()
    }

    #[test]
    fn review_spend_batch_preserves_working_families_and_replays_shortfall() {
        let SpendLimitEvidence::MaySwitch(evidence) = SpendLimitEvidence::from_refusal(
            cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED,
            Some(&spend_detail()),
        ) else {
            panic!("expected a spend refusal that permits a switch");
        };
        let mut recovery = PanelSpendRecovery {
            restriction: SpendRestriction::new(&evidence.limit, 0),
            successors: BTreeMap::new(),
            spares: vec![
                spare("provider/used", "other"),
                spare("provider/duplicate", "standing"),
                spare("provider/free", "extra"),
            ],
            singles: BTreeMap::new(),
            retry_times: BTreeMap::new(),
            pending_cancel: BTreeMap::new(),
            lifted: false,
        };
        let mut used = BTreeSet::from(["provider/used".to_owned()]);
        let mut families = BTreeSet::from(["standing".to_owned()]);
        recovery.assign("first", Some(0.2), &mut used, &mut families);
        recovery.assign("second", None, &mut used, &mut families);
        let saved = serde_json::to_string(&recovery).unwrap();
        let restarted: PanelSpendRecovery = serde_json::from_str(&saved).unwrap();
        let seat = restarted.successors["first"].as_ref().unwrap();
        assert_eq!(seat.route_key, "provider/free");
        assert_eq!(seat.prompt_params["panel_id"], "new-panel");
        assert_eq!(seat.temperature, Some(0.2));
        assert!(restarted.successors["second"].is_none());
        assert!(!restarted.successors.contains_key("working"));
    }

    #[test]
    fn review_spend_without_exhausted_sign_in_keys_keeps_the_first_model() {
        let mut detail = spend_detail();
        detail.as_object_mut().unwrap().remove("keys_exhausted");
        let refusal = spend_error(Some(&detail), false).unwrap();
        assert!(!may_switch(&refusal[SPEND_REFUSAL]));
        assert_eq!(refusal[SPEND_REFUSAL]["delivered"], false);
    }
}
