use super::*;
pub(super) use crate::llm_runner_consumer::spend_limit::SpendLimitEvidence;
use crate::llm_runner_consumer::spend_limit::{
    may_switch_for_spend_limit, OnSpendLimit, SpendRestriction, ON_SPEND_LIMIT_FIELD,
};
use crate::llm_runner_consumer::{
    mode3_capability_advertised, LlmRunnerCancelOutcome, LlmRunnerConsumerError,
};
use crate::sidekick::lanes::SpendMode;
use cortexkit_role_llm_runner::capabilities::{DECISION_ACCOUNTS_ONLY, RUN_CANCEL};
use cortexkit_role_routing::cost::Cost;
use serde::{Deserialize, Serialize};

pub(super) fn now() -> u64 {
    now_ms().max(0) as u64
}

/// A lookup's latest restriction can be recorded by any lane. Its revision
/// orders changes independently of the order in which the sessions opened.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Snapshot {
    revision: u64,
    owner: String,
    restriction: Option<SpendRestriction>,
    #[serde(default)]
    selection_exclusions: Vec<String>,
}

impl Snapshot {
    pub(super) fn recover(recovery: Option<&lane_resume::Recovery>) -> Self {
        recovery
            .into_iter()
            .flat_map(|recovery| &recovery.journals)
            .flat_map(|(_, journal)| &journal.turns)
            .filter_map(|turn| turn.spend.as_ref()?.snapshot.as_ref())
            .max_by_key(|snapshot| snapshot.revision)
            .cloned()
            .unwrap_or_default()
    }

    pub(super) fn cost(&self, at: u64) -> Option<Cost> {
        self.restriction.as_ref()?.cost_at(at)
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct TurnState {
    snapshot: Option<Snapshot>,
    selecting: bool,
    #[serde(default)]
    fallback: bool,
    #[serde(default)]
    fallback_at_ms: Option<i64>,
    pub(super) replacement: Option<RouteChoice>,
    #[serde(default)]
    paused: bool,
    #[serde(default)]
    timed_route: Option<RouteChoice>,
    #[serde(default)]
    cancelling: bool,
}

impl TurnState {
    pub(super) fn is_selecting(&self) -> bool {
        self.selecting || self.fallback
    }
}

fn record_replacement(turn: &mut lane_resume::Turn, choice: RouteChoice) -> StageError {
    let spend = turn.spend.get_or_insert_with(TurnState::default);
    spend.selecting = false;
    spend.fallback = false;
    spend.replacement = Some(choice);
    let error = retrying_limit();
    turn.reply = Some(Err(error.clone()));
    error
}

pub(super) fn refusal_evidence(error: &LlmRunnerConsumerError) -> SpendLimitEvidence {
    match error {
        LlmRunnerConsumerError::Module {
            method,
            code,
            detail,
            ..
        } if method == cortexkit_role_llm_runner::ops::SESSION_SEND => {
            SpendLimitEvidence::from_refusal(code, detail.as_ref())
        }
        _ => SpendLimitEvidence::NoLimit,
    }
}

fn retrying_limit() -> StageError {
    spend_error(
        "spend_limit_retry",
        "A spending limit is reached. The lookup goes on with another model.",
    )
}

pub(super) fn unconfirmed_runner() -> StageError {
    spend_error(
        "spend_limit_decision_accounts_unconfirmed",
        "Nothing was sent, because the model program can't promise that it uses only models without extra cost.",
    )
}

fn first_model_gone(original: &RouteChoice, refusal: Option<&str>) -> StageError {
    let why = refusal.map_or_else(String::new, |refusal| {
        format!(
            " {}",
            crate::routing_cooldown::routing_refusal_summary(refusal)
        )
    });
    spend_error(
        crate::sidekick::lanes::SPEND_LIMIT_NO_MODEL,
        &format!(
            "A spending limit is reached, no model without extra cost can do this lookup, and {} can't be used any more.{why}",
            original.model.route_key()
        ),
    )
}

fn spend_error(code: &str, message: &str) -> StageError {
    StageError {
        code: code.into(),
        message: message.into(),
        detail: None,
        transient: None,
    }
}

fn decision_accounts(description: &Value) -> bool {
    mode3_capability_advertised(description, DECISION_ACCOUNTS_ONLY)
}

fn send_option(
    mode: SpendMode,
    groups: &[String],
    description: Option<&Value>,
) -> Option<OnSpendLimit> {
    (mode == SpendMode::Automatic && may_switch_for_spend_limit(false, groups, description))
        .then_some(OnSpendLimit::Refuse)
}

impl BrocaLanesBackend {
    pub(super) async fn resolve_spend_selection(
        &self,
        slot: Slot,
        session: &str,
        journal: &mut lane_resume::Journal,
        index: usize,
    ) -> Result<(), StageError> {
        let spend = journal.turns[index]
            .spend
            .as_ref()
            .expect("the refused turn has spend state");
        if !spend.fallback {
            let revision = spend.snapshot.as_ref().map(|s| s.revision);
            let exclusions = spend
                .snapshot
                .as_ref()
                .map(|s| s.selection_exclusions.clone())
                .unwrap_or_default();
            match self
                .route_with_cost(slot.lane, exclusions, Some(Cost::NothingExtra))
                .await
            {
                Ok(choice) => {
                    record_replacement(&mut journal.turns[index], choice);
                    return journal.save(&self.shared, session, true);
                }
                Err(error) => {
                    let retry_at = crate::routing_cooldown::v1_select_refusal(&error)
                        .and_then(|refusal| refusal.wait_until_ms())
                        .filter(|at| *at > now());
                    self.save_wait_after_refusal(journal, session, index, revision, retry_at)?;
                }
            }
        }
        let choice = self.original_wait_route(slot, &journal.route);
        let choice = if choice
            .decision_expires_at_ms
            .is_some_and(|expires| expires <= now())
        {
            self.refresh_wait_route(slot, session, journal, index, choice)
                .await?
        } else {
            choice
        };
        record_replacement(&mut journal.turns[index], choice);
        journal.save(&self.shared, session, true)
    }

    fn save_wait_after_refusal(
        &self,
        journal: &mut lane_resume::Journal,
        session: &str,
        index: usize,
        revision: Option<u64>,
        retry_at: Option<u64>,
    ) -> Result<(), StageError> {
        let spend = journal.turns[index]
            .spend
            .as_mut()
            .expect("the refused turn has spend state");
        spend.selecting = false;
        spend.fallback = true;
        let mut current = self.shared.spend.lock().unwrap_or_else(|e| e.into_inner());
        if Some(current.revision) == revision {
            let mut updated = current.clone();
            if let Some(restriction) = updated.restriction.as_mut() {
                restriction.next_try_at_ms = retry_at;
            }
            updated.revision += 1;
            spend.snapshot = Some(updated.clone());
            journal.save(&self.shared, session, false)?;
            *current = updated;
            Ok(())
        } else {
            journal.save(&self.shared, session, false)
        }
    }

    fn original_wait_route(&self, slot: Slot, current: &RouteChoice) -> RouteChoice {
        let mut route = self
            .shared
            .original_routes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&slot.label())
            .cloned()
            .unwrap_or_else(|| current.clone());
        route.spend = if route.spend == SpendMode::Restricted {
            SpendMode::WaitRestricted
        } else {
            SpendMode::Wait
        };
        route
    }

    async fn refresh_wait_route(
        &self,
        slot: Slot,
        session: &str,
        journal: &mut lane_resume::Journal,
        index: usize,
        original: RouteChoice,
    ) -> Result<RouteChoice, StageError> {
        let pin = first_model_pin(&original);
        let cost = (original.spend == SpendMode::WaitRestricted).then_some(Cost::NothingExtra);
        let mut cancellation = self.shared.cancellation.clone();
        let mut probes = 0;
        loop {
            let spend = journal.turns[index]
                .spend
                .as_mut()
                .expect("the refused turn has spend state");
            if let Some(at) = spend.fallback_at_ms {
                let delay = Duration::from_millis(at.saturating_sub(now_ms()).max(0) as u64);
                tokio::select! {
                    () = tokio::time::sleep(delay) => {},
                    () = until_cancelled(&mut cancellation) => return Err(cancelled_error()),
                }
            }
            let result = self
                .select_lane_route(slot.lane, Vec::new(), cost, Some(pin.clone()))
                .await;
            let error = match result {
                Ok(mut route) if route.model == original.model => {
                    route.spend = original.spend;
                    return Ok(route);
                }
                Ok(route) => {
                    self.settle_route(&route, RouteSettlement::NotReached(retrying_limit()));
                    return Err(first_model_gone(&original, None));
                }
                Err(error) => error,
            };
            let Some(wait) =
                crate::routing_wait::RoutingWait::select_after(&error, now_ms(), i64::MAX, probes)
            else {
                // Without a time there is nothing to wait for, and no other paid model may take over.
                return Err(first_model_gone(&original, Some(&error)));
            };
            probes = wait.refused_probes;
            spend.fallback_at_ms = Some(wait.retry_at);
            journal.save(&self.shared, session, false)?;
        }
    }

    pub(super) async fn restricted_runner(&self, route: &RouteChoice) -> bool {
        if route.decision_id.is_none() {
            return false;
        }
        let placement = route
            .runner
            .as_ref()
            .map(|runner| runner.placement())
            .unwrap_or_default();
        self.shared
            .wait(
                "spend_limit_runner_timeout",
                &route.model.route_key(),
                SETUP_TIMEOUT,
                async {
                    let Ok(consumer) = self
                        .shared
                        .manager
                        .work
                        .llm_runner_consumer_for_placement(&placement)
                        .await
                    else {
                        return false;
                    };
                    consumer
                        .role_description(consumer.connection_epoch())
                        .await
                        .as_deref()
                        .is_some_and(decision_accounts)
                },
            )
            .await
            .unwrap_or(false)
    }
}

impl BrocaSession {
    pub(super) async fn spend_send_option(&self) -> Result<Option<OnSpendLimit>, StageError> {
        let mode = self.journal.route.spend;
        if matches!(mode, SpendMode::Restricted | SpendMode::WaitRestricted) {
            let description = self
                .consumer
                .role_description(self.consumer.connection_epoch())
                .await;
            if !description.as_deref().is_some_and(decision_accounts) {
                return Err(unconfirmed_runner());
            }
        }
        if mode != SpendMode::Automatic || self.decision_id.is_none() {
            return Ok(None);
        }
        let recorder = &self.shared.manager.core_ctx.route_cooldown_recorder;
        let groups = recorder
            .routing_capability_groups()
            .await
            .unwrap_or_default();
        let description = self
            .consumer
            .role_description(self.consumer.connection_epoch())
            .await;
        Ok(send_option(mode, &groups, description.as_deref()))
    }

    pub(super) fn handles_spend_limit(&self, index: usize) -> bool {
        matches!(self.journal.route.spend, SpendMode::Restricted)
            || self.journal.turns[index]
                .latest_request()
                .is_some_and(|send| send.recorded.request[ON_SPEND_LIMIT_FIELD] == "refuse")
    }

    pub(super) fn note_first_route(&self) {
        self.shared
            .original_routes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(self.slot.label())
            .or_insert_with(|| self.journal.route.clone());
    }

    pub(super) fn answered_while_waiting(&mut self, index: usize) -> Result<(), StageError> {
        if !matches!(
            self.journal.route.spend,
            SpendMode::Wait | SpendMode::WaitRestricted
        ) {
            return Ok(());
        }
        let snapshot = self
            .shared
            .spend
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if snapshot.owner == self.slot.label() && snapshot.restriction.is_some() {
            self.update_wait_restriction(index, &snapshot, |restriction| *restriction = None)?;
        }
        Ok(())
    }

    fn spend_backend(&self) -> BrocaLanesBackend {
        BrocaLanesBackend {
            shared: self.shared.clone(),
            routing_root: self.routing_root.clone(),
        }
    }

    fn spend_turn(&mut self, index: usize) -> &mut TurnState {
        self.journal.turns[index]
            .spend
            .get_or_insert_with(TurnState::default)
    }

    fn save_spend_snapshot(&mut self, index: usize, snapshot: Snapshot) -> Result<(), StageError> {
        self.spend_turn(index).snapshot = Some(snapshot);
        self.save_journal(false)
    }

    pub(super) fn has_pending_spend_selection(&self, index: usize) -> bool {
        self.journal
            .turns
            .get(index)
            .and_then(|turn| turn.spend.as_ref())
            .is_some_and(TurnState::is_selecting)
    }

    pub(super) async fn resume_spend_selection(
        &mut self,
        index: usize,
    ) -> Result<String, StageError> {
        self.spend_backend()
            .resolve_spend_selection(self.slot, &self.session_id, &mut self.journal, index)
            .await?;
        Err(retrying_limit())
    }

    pub(super) async fn spend_limit_ended(
        &mut self,
        index: usize,
        evidence: SpendLimitEvidence,
        abandon: &mut AbandonedSendGuard,
    ) -> Option<Result<String, StageError>> {
        if matches!(evidence, SpendLimitEvidence::NoLimit) {
            return None;
        }
        if let SpendLimitEvidence::Declined { .. } = evidence {
            abandon.disarm();
            return Some(Err(spend_error(
                crate::llm_runner_consumer::spend_limit::SPEND_LIMIT_DECLINED,
                "The person didn't allow what this lookup costs, so it ended without an answer. Don't send the same question again on your own.",
            )));
        }
        if !self.handles_spend_limit(index) {
            return None;
        }
        // A refused send, terminal delivery status, or run end leaves no original run to stop.
        abandon.disarm();
        if self.has_submitted() {
            return None;
        }
        let detail = match evidence {
            SpendLimitEvidence::NoLimit | SpendLimitEvidence::Declined { .. } => return None,
            SpendLimitEvidence::MaySwitch(detail) => detail,
            SpendLimitEvidence::CannotSwitch(_) => {
                return Some(self.start_spend_fallback(index).await);
            }
        };
        if let Err(error) = self.claim_spend_limit(index, &detail.limit) {
            return Some(Err(error));
        }
        Some(if self.has_pending_spend_selection(index) {
            self.resume_spend_selection(index).await
        } else {
            self.start_spend_fallback(index).await
        })
    }

    async fn start_spend_fallback(&mut self, index: usize) -> Result<String, StageError> {
        self.spend_turn(index).fallback = true;
        self.save_journal(false)?;
        self.resume_spend_selection(index).await
    }

    fn claim_spend_limit(
        &mut self,
        index: usize,
        limit: &cortexkit_role_budget::SpendLimit,
    ) -> Result<(), StageError> {
        let shared = self.shared.clone();
        let mut current = shared.spend.lock().unwrap_or_else(|e| e.into_inner());
        let at = now();
        if current.cost(at).is_none() {
            let mut restriction = SpendRestriction::new(limit, at);
            restriction.switch_attempts = 1;
            let snapshot = Snapshot {
                revision: current.revision + 1,
                owner: self.slot.label(),
                restriction: Some(restriction),
                selection_exclusions: self.route_exclusions.clone(),
            };
            self.spend_turn(index).selecting = self.journal.route.spend == SpendMode::Automatic;
            self.spend_turn(index).fallback = !self.spend_turn(index).selecting;
            self.save_spend_snapshot(index, snapshot.clone())?;
            *current = snapshot;
        }
        Ok(())
    }

    pub(super) fn save_spend_replacement(
        &mut self,
        index: usize,
        next: RouteChoice,
    ) -> Result<String, StageError> {
        let error = record_replacement(&mut self.journal.turns[index], next);
        self.save_journal(true)?;
        Err(error)
    }

    pub(super) async fn observe_spend_wait(
        &mut self,
        index: usize,
        run: &str,
        status: &LlmRunnerStatusSnapshot,
        check_now: &mut bool,
    ) -> Result<Option<RouteChoice>, StageError> {
        if !matches!(
            self.journal.route.spend,
            SpendMode::Wait | SpendMode::WaitRestricted
        ) || status.run_id.as_deref() != Some(run)
        {
            return Ok(None);
        }
        let shared = self.shared.clone();
        let snapshot = shared
            .spend
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if snapshot.owner != self.slot.label() || snapshot.restriction.is_none() {
            return Ok(None);
        }
        let at_limit = pause_matches(status, &snapshot);
        if at_limit && !self.spend_turn(index).paused {
            self.spend_turn(index).paused = true;
            self.save_journal(false)?;
        }
        if let Some(choice) = self.spend_turn(index).timed_route.clone() {
            let result = self.finish_timed_spend(index, run, choice, status).await?;
            *check_now = self.spend_turn(index).timed_route.is_none();
            return Ok(result);
        }
        if !at_limit {
            if status.state == Some(LlmRunnerLineageRunState::Completed)
                || (self.spend_turn(index).paused
                    && status.state == Some(LlmRunnerLineageRunState::Active))
            {
                self.update_wait_restriction(index, &snapshot, |restriction| *restriction = None)?;
            }
            return Ok(None);
        }
        let now = now();
        if snapshot.cost(now).is_none()
            || !snapshot
                .restriction
                .as_ref()
                .and_then(|r| r.next_try_at_ms)
                .is_some_and(|at| at <= now)
            || self.has_submitted()
        {
            return Ok(None);
        }
        if !self.can_end_wait().await {
            self.set_timed_try(index, &snapshot, None)?;
            return Ok(None);
        }
        let backend = self.spend_backend();
        let choice = match backend
            .route_with_cost(
                self.slot.lane,
                snapshot.selection_exclusions.clone(),
                Some(Cost::NothingExtra),
            )
            .await
        {
            Ok(choice) => choice,
            Err(error) => {
                let retry = crate::routing_cooldown::v1_select_refusal(&error)
                    .and_then(|refusal| refusal.wait_until_ms())
                    .filter(|at| *at > spend_retry::now());
                self.set_timed_try(index, &snapshot, retry)?;
                return Ok(None);
            }
        };
        // Keep the reservation before sending a cancel so recovery can use it
        // if the old run is already terminal by the time the lookup restarts.
        self.spend_turn(index).timed_route = Some(choice.clone());
        self.set_timed_try(index, &snapshot, None)?;
        let result = self.finish_timed_spend(index, run, choice, status).await?;
        *check_now = self.spend_turn(index).timed_route.is_none();
        Ok(result)
    }

    pub(super) fn spend_retry_deadline(&self, index: usize) -> Option<tokio::time::Instant> {
        let turn = self.journal.turns.get(index)?.spend.as_ref()?;
        if turn.cancelling {
            return Some(tokio::time::Instant::now() + Duration::from_millis(250));
        }
        if !turn.paused {
            return None;
        }
        let current = self.shared.spend.lock().unwrap_or_else(|e| e.into_inner());
        let now = now();
        current.cost(now)?;
        let next = current.restriction.as_ref()?.next_try_at_ms?;
        let delay = next
            .checked_sub(now)
            .filter(|delay| *delay > 0)
            .unwrap_or(100);
        Some(tokio::time::Instant::now() + Duration::from_millis(delay))
    }

    async fn can_end_wait(&self) -> bool {
        self.consumer
            .role_description(self.consumer.connection_epoch())
            .await
            .as_deref()
            .is_some_and(|d| {
                mode3_capability_advertised(d, RUN_CANCEL)
                    && crate::llm_runner_consumer::spend_limit::may_end_run_waiting_at_limit(Some(
                        d,
                    ))
            })
    }

    fn set_timed_try(
        &mut self,
        index: usize,
        expected: &Snapshot,
        next: Option<u64>,
    ) -> Result<(), StageError> {
        self.update_wait_restriction(index, expected, |restriction| {
            if let Some(restriction) = restriction {
                restriction.next_try_at_ms = next;
                restriction.switch_attempts += 1;
            }
        })
    }

    fn update_wait_restriction(
        &mut self,
        index: usize,
        expected: &Snapshot,
        update: impl FnOnce(&mut Option<SpendRestriction>),
    ) -> Result<(), StageError> {
        let shared = self.shared.clone();
        let mut current = shared.spend.lock().unwrap_or_else(|e| e.into_inner());
        if current.revision == expected.revision {
            let mut updated = current.clone();
            updated.revision += 1;
            update(&mut updated.restriction);
            self.save_spend_snapshot(index, updated.clone())?;
            *current = updated;
        }
        Ok(())
    }

    async fn finish_timed_spend(
        &mut self,
        index: usize,
        run: &str,
        choice: RouteChoice,
        observed: &LlmRunnerStatusSnapshot,
    ) -> Result<Option<RouteChoice>, StageError> {
        let shared = self.shared.clone();
        let snapshot = shared
            .spend
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let consumer = self.consumer.clone();
        let (root, session) = (self.root.clone(), self.session_id.clone());
        let scope = self.scope.as_ref().map(|scope| scope.selector.clone());
        let previously_cancelling = self.spend_turn(index).cancelling;
        let cancelled = if observed.state == Some(LlmRunnerLineageRunState::Cancelled)
            && previously_cancelling
        {
            true
        } else if self.can_end_wait().await && !self.has_submitted() {
            let status = shared
                .wait(
                    "spend_retry_status_timeout",
                    &session,
                    CLEANUP_TIMEOUT,
                    consumer.status_snapshot_in(&root, &session, Some(run), scope.as_ref()),
                )
                .await;
            if matches!(status, Ok(Ok(ref status)) if status.run_id.as_deref() == Some(run) && pause_matches(status, &snapshot))
            {
                self.spend_turn(index).cancelling = true;
                self.save_journal(false)?;
                // Approval can still race the cancel: the runner has no conditional cancel for a pause.
                let result = shared
                    .wait(
                        "spend_retry_cancel_timeout",
                        &session,
                        CLEANUP_TIMEOUT,
                        consumer.cancel_in(&root, &session, run, scope.as_ref()),
                    )
                    .await;
                match result {
                    Ok(Ok(LlmRunnerCancelOutcome::Stopped)) => match shared
                        .wait(
                            "spend_retry_result_timeout",
                            &session,
                            CLEANUP_TIMEOUT,
                            async {
                                loop {
                                    let result = consumer
                                        .run_result_in(&root, &session, run, scope.as_ref())
                                        .await?;
                                    if result.run_id == run
                                        && run_state_has_ended(Some(result.state))
                                    {
                                        break Ok::<_, LlmRunnerConsumerError>(
                                            result.state == LlmRunnerLineageRunState::Cancelled,
                                        );
                                    }
                                    tokio::time::sleep(Duration::from_millis(100)).await;
                                }
                            },
                        )
                        .await
                    {
                        Ok(Ok(cancelled)) => cancelled,
                        _ => return Ok(None),
                    },
                    Ok(Ok(LlmRunnerCancelOutcome::AlreadyEnded {
                        state: Some(LlmRunnerLineageRunState::Cancelled),
                    })) => previously_cancelling,
                    Ok(Ok(_)) => false,
                    _ => return Ok(None),
                }
            } else {
                false
            }
        } else {
            false
        };
        if cancelled && !self.has_submitted() {
            self.spend_turn(index).timed_route = None;
            return Ok(Some(choice));
        }
        self.spend_turn(index).timed_route = None;
        self.spend_turn(index).cancelling = false;
        self.save_journal(false)?;
        self.spend_backend()
            .settle_route(&choice, RouteSettlement::NotReached(retrying_limit()));
        Ok(None)
    }
}

fn first_model_pin(route: &RouteChoice) -> String {
    let (provider, model) = route.account_route.as_ref().map_or_else(
        || (route.model.provider.as_str(), route.model.model.as_str()),
        |account| (account.provider.as_str(), account.model.as_str()),
    );
    match &route.model.variant {
        Some(variant) => format!("{provider}/{model}:{variant}"),
        None => format!("{provider}/{model}"),
    }
}

fn pause_matches(status: &LlmRunnerStatusSnapshot, snapshot: &Snapshot) -> bool {
    status.is_spend_limit_pause()
        && snapshot.restriction.as_ref().is_some_and(|restriction| {
            status.spend_limit.as_ref().is_some_and(|spent| {
                spent.limit.id == restriction.limit_id && spent.limit.scope == restriction.scope
            })
        })
}
