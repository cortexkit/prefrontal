//! Seats held while the runner's model catalog is withdrawn.
//!
//! A refused send and a stopped turn both leave a hold in the attempt's registry context.
//! The due driver asks the catalog's trust record on the hold's own clock and, once it is
//! verified, puts out one send: the refused input again, or a short message that
//! continues the stopped turn. The attempt keeps its first request and receipt; every
//! later request is stored beside them before it goes out.

use super::*;
use prefrontal_base::llm_runner_consumer::catalog_policy::{
    CatalogBlock, CatalogHold, CatalogHoldKind, CatalogHoldState, CatalogPolicy, CatalogProof,
    CatalogSend, CatalogSurface,
};
use prefrontal_base::llm_runner_consumer::service_items::mint_uuid_like;
use prefrontal_base::llm_runner_consumer::{
    AdmissionSend, BrocaUsage, LlmRunnerDeliveredAs, LlmRunnerSendFollow, LlmRunnerSendReply,
    LlmRunnerSendResponse, RecordedScope, RecordedSend,
};
use prefrontal_core::consult::AttemptTrigger;
use prefrontal_core_store::catalog_hold::{
    SeatCatalogClaim, SeatCatalogWrite, CATALOG_SEND_KEY, CATALOG_TURN_KEY,
};

/// How long a hold that can't move, such as one with no trust reader, sleeps between looks.
const IDLE_CHECK_MS: i64 = 60_000;
const SEND_WAIT: Duration = Duration::from_secs(10);

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SeatCatalog {
    attempt_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hold: Option<CatalogHold>,
    /// The number in the newest send ID made here. It only grows for one attempt.
    #[serde(default)]
    ordinal: u32,
    /// Sends that ended in the withdrawal and were replaced, oldest first, with the proof
    /// that allowed each replacement.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    replaced_sends: Vec<ReplacedSend>,
    /// Turns the withdrawal stopped, with what each spent before it stopped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    stopped_runs: Vec<StoppedRun>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplacedSend {
    send: CatalogSend,
    proof: CatalogProof,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoppedRun {
    run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    usage: Option<BrocaUsage>,
}

/// What a terminal run means for its seat once the withdrawal is considered.
pub(crate) enum CatalogStop {
    /// The withdrawal did not stop a turn this seat can continue.
    Other,
    /// Held, or waiting for a read that would prove it. Nothing else may act on the run.
    Waits,
    /// Newly held. The run is over and its successor reports for itself.
    Held,
}

fn context_of(attempt: &LlmAttemptRecord) -> Value {
    attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default()
}

fn catalog_send(attempt: &LlmAttemptRecord) -> CatalogSend {
    CatalogSend {
        session_id: attempt.session_id.clone(),
        send_id: crate::consult::send_stop::turn_identity(attempt).1,
        submission_id: None,
        run_id: None,
    }
}

impl SeatCatalog {
    fn of(attempt: &LlmAttemptRecord) -> Self {
        serde_json::from_value::<Self>(context_of(attempt)[CATALOG_TURN_KEY].take())
            .ok()
            // A successor attempt inherits this context, but not its predecessor's hold.
            .filter(|catalog| catalog.attempt_id == attempt.attempt_id)
            .unwrap_or_else(|| Self {
                attempt_id: attempt.attempt_id.clone(),
                ..Self::default()
            })
    }

    /// The hold that still blocks `send`. A later turn of the attempt, such as the one a
    /// resumed pause starts, leaves an older hold behind.
    fn pending(&self, send: &CatalogSend) -> Option<&CatalogHold> {
        self.hold.as_ref().filter(|hold| {
            hold.state() != CatalogHoldState::Episode && held_send(hold).send_id == send.send_id
        })
    }

    fn knows_run(&self, run: &str) -> bool {
        let named = |send: &CatalogSend, proof: &CatalogProof| {
            send.run_id.as_deref() == Some(run)
                || matches!(proof, CatalogProof::Queued { receipt, .. }
                    if receipt.run_id.as_deref() == Some(run))
        };
        self.stopped_runs
            .iter()
            .any(|stopped| stopped.run_id == run)
            || self
                .replaced_sends
                .iter()
                .any(|replaced| named(&replaced.send, &replaced.proof))
            || self
                .hold
                .as_ref()
                .is_some_and(|hold| named(hold.block().send(), hold.block().proof()))
    }
}

fn held_send(hold: &CatalogHold) -> &CatalogSend {
    hold.active_send().unwrap_or_else(|| hold.block().send())
}

/// Whether the attempt waits for the catalog, or for the outcome of its one release.
pub(crate) fn seat_waits_for_catalog(attempt: &LlmAttemptRecord) -> bool {
    has_catalog_record(attempt)
        && SeatCatalog::of(attempt)
            .pending(&catalog_send(attempt))
            .is_some()
}

/// Whether nothing of this attempt is at the runner because of a hold.
pub(crate) fn seat_is_parked(attempt: &LlmAttemptRecord) -> bool {
    has_catalog_record(attempt)
        && SeatCatalog::of(attempt)
            .pending(&catalog_send(attempt))
            .is_some_and(|hold| hold.active_send().is_none())
}

/// The reason the runner gave for the refused send of a parked seat.
fn parked_refusal(attempt: &LlmAttemptRecord) -> Option<String> {
    let catalog = SeatCatalog::of(attempt);
    let hold = catalog
        .pending(&catalog_send(attempt))
        .filter(|hold| hold.active_send().is_none())?;
    match hold.block().proof() {
        CatalogProof::Direct { code, .. } => Some(code.clone()),
        CatalogProof::Queued { reason, .. } => Some(reason.clone()),
        CatalogProof::StartedTurn { .. } => None,
    }
}

fn has_catalog_record(attempt: &LlmAttemptRecord) -> bool {
    attempt
        .registry_context_json
        .as_deref()
        .is_some_and(|raw| raw.contains(CATALOG_TURN_KEY))
}

/// Whether the attempt's current send continues a turn the withdrawal stopped.
pub(crate) fn continues_stopped_turn(attempt: &LlmAttemptRecord) -> bool {
    consult_active_turn_marker(attempt)
        .is_some_and(|(key, marker)| key == CATALOG_SEND_KEY && marker["kind"] == "continuation")
}

/// What the turns stopped by the withdrawal spent. The attempt's usage is written once, when
/// it ends, so these are added to its last run's.
pub(crate) fn stopped_turn_usage(attempt: &LlmAttemptRecord) -> Vec<BrocaUsage> {
    if !has_catalog_record(attempt) {
        return Vec::new();
    }
    SeatCatalog::of(attempt)
        .stopped_runs
        .into_iter()
        .filter_map(|stopped| stopped.usage)
        .collect()
}

/// Whether the current send may only be read, never repeated, by the ordinary follow. A
/// held send belongs to its hold until its receipt is saved, and after an `unknown` receipt
/// the runner may still find out where the send went.
pub(super) fn follows_by_status_only(attempt: &LlmAttemptRecord) -> bool {
    seat_waits_for_catalog(attempt)
        || consult_active_turn_marker(attempt).is_some_and(|(key, marker)| {
            key == CATALOG_SEND_KEY && marker["receipt"]["state"] == "unknown"
        })
}

impl CampaignService {
    /// Hold seats through a catalog withdrawal. Call once, at composition: a second policy
    /// is ignored.
    pub fn set_catalog_policy(&self, policy: Arc<CatalogPolicy>) {
        let _ = self.catalog_policy.set(policy);
    }

    /// Let waiting seats ask again after the catalog's trust may have changed.
    pub fn wake_catalog_seats(&self, store: &AlfonsoCoreStore) {
        if let Err(error) = store.wake_waiting_catalog_seats(now_ms()) {
            tracing::warn!(%error, "waiting review seats could not be woken for a catalog trust change");
        }
    }

    pub(crate) fn observes_catalog_code(&self, code: Option<&str>) -> bool {
        self.catalog_policy
            .get()
            .is_some_and(|policy| policy.observes_run_code(code))
    }

    /// Whether a send's outcome names the withdrawal. The send's own status, or its
    /// recorded refusal, still has to prove it.
    pub(crate) fn names_catalog_refusal(&self, response: &LlmRunnerSendResponse) -> bool {
        matches!(response, LlmRunnerSendResponse::NotDelivered { reason }
            if self.observes_catalog_code(Some(reason)))
    }

    fn seat_surface(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
    ) -> CatalogSurface {
        let kind = match ports.store().get_consult(&attempt.consult_id) {
            Ok(Some(consult)) => consult.kind,
            _ => return CatalogSurface::Seat,
        };
        match consult_send_purpose(kind, attempt.phase, &attempt.subject_key) {
            "sidekick.gather" => CatalogSurface::Gather,
            "athena.synthesizer" => CatalogSurface::Summary,
            _ => CatalogSurface::Seat,
        }
    }

    /// Write `next` over the hold recorded in `current`, if both still match the store.
    fn save_seat_catalog(
        &self,
        ports: &dyn CampaignPorts,
        current: &LlmAttemptRecord,
        next: &SeatCatalog,
        next_action_at: i64,
        claim: Option<&SeatCatalogClaim<'_>>,
    ) -> bool {
        let before = SeatCatalog::of(current);
        let record = serde_json::to_value(next).expect("a seat's catalog record serializes");
        let send = catalog_send(current);
        let write = SeatCatalogWrite {
            attempt_id: &current.attempt_id,
            state: current.state,
            active_send: &send.send_id,
            hold: before
                .hold
                .as_ref()
                .map(|hold| (hold.id.as_str(), hold.revision())),
            record: &record,
            next_action_at,
        };
        let written = match claim {
            Some(claim) => ports.store().claim_seat_catalog_send(&write, claim),
            None => ports.store().write_seat_catalog(&write),
        };
        match written {
            Ok(true) => true,
            Ok(false) => {
                tracing::debug!(attempt = %current.attempt_id, "a seat's catalog hold changed before this write");
                false
            }
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not record the catalog hold of consult attempt {}: {error}", current.attempt_id);
                false
            }
        }
    }

    /// Hold the attempt for `block`, or return its released hold to waiting. False when an
    /// existing hold isn't waiting for that answer.
    fn hold_seat(
        &self,
        ports: &dyn CampaignPorts,
        policy: &CatalogPolicy,
        current: &LlmAttemptRecord,
        block: CatalogBlock,
        stopped: Option<StoppedRun>,
    ) -> bool {
        let mut catalog = SeatCatalog::of(current);
        let now = policy.now_ms();
        let id = format!("seat-hold-{}", mint_uuid_like());
        match &mut catalog.hold {
            Some(hold) if held_send(hold).send_id == block.send().send_id => {
                if !hold.reblock(block, id, now) {
                    return false;
                }
            }
            hold => *hold = Some(CatalogHold::new(id, block, now)),
        }
        if let Some(stopped) = stopped {
            if !catalog
                .stopped_runs
                .iter()
                .any(|known| known.run_id == stopped.run_id)
            {
                catalog.stopped_runs.push(stopped);
            }
        }
        let due = catalog
            .hold
            .as_ref()
            .and_then(CatalogHold::next_check_at_ms)
            .unwrap_or(now);
        let held = self.save_seat_catalog(ports, current, &catalog, due, None);
        if held {
            tracing::info!(attempt = %current.attempt_id, next_check_at_ms = due, "consult attempt held: the runner's model catalog is withdrawn");
        }
        held
    }

    /// The stored attempt, if it still waits on the turn `attempt` was read with.
    fn held_candidate(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
    ) -> Option<LlmAttemptRecord> {
        use crate::consult::send_stop::turn_identity;
        ports
            .store()
            .get_llm_attempt_lean(&attempt.attempt_id)
            .ok()
            .flatten()
            .filter(|current| {
                matches!(
                    current.state,
                    LlmAttemptState::Prepared | LlmAttemptState::Sent
                ) && current.state == attempt.state
                    && turn_identity(current) == turn_identity(attempt)
            })
    }

    /// Hold an attempt whose `session.send` call the runner itself refused. `error` has to
    /// come from the call that sent the attempt's current send.
    pub(crate) fn hold_refused_seat_send(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        error: &LlmRunnerConsumerError,
    ) -> bool {
        let Some(policy) = self.catalog_policy.get() else {
            return false;
        };
        let Some(current) = self.held_candidate(ports, attempt) else {
            return false;
        };
        let Some(block) = policy.direct_send_refusal(&catalog_send(&current), error) else {
            return false;
        };
        self.hold_seat(ports, policy, &current, block, None);
        true
    }

    /// Hold an attempt whose first send was refused, when core stopped after saving the
    /// refusal and before saving the hold.
    fn hold_recorded_refusal(&self, ports: &dyn CampaignPorts, current: &LlmAttemptRecord) -> bool {
        let Some(policy) = self.catalog_policy.get() else {
            return false;
        };
        let context = context_of(current);
        let send = &context["brocaSend"];
        if consult_active_turn_marker(current).is_some() || send["sendId"] != current.send_id {
            return false;
        }
        let refusal = &send["refusal"];
        let Some(code) = refusal["code"].as_str() else {
            return false;
        };
        // The runner's own answer to this attempt's `session.send`, as the call saved it.
        let error = LlmRunnerConsumerError::Module {
            method: prefrontal_base::llm_runner_consumer::OP_SESSION_SEND.to_owned(),
            code: code.to_owned(),
            message: refusal["message"].as_str().unwrap_or_default().to_owned(),
            detail: Some(refusal["detail"].clone()).filter(|detail| !detail.is_null()),
        };
        let Some(block) = policy.direct_send_refusal(&catalog_send(current), &error) else {
            return false;
        };
        // A lost write means the attempt moved on, so this pass must not send either.
        self.hold_seat(ports, policy, current, block, None);
        true
    }

    /// Hold an attempt whose accepted send ended without delivery. The follow only named
    /// the reason; the send's status supplies the proof. True when nothing else may act
    /// on the send in this pass.
    pub(crate) async fn hold_undelivered_seat_send(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        let Some(policy) = self.catalog_policy.get() else {
            return false;
        };
        let Some(current) = self.held_candidate(ports, attempt) else {
            return false;
        };
        if self.hold_recorded_refusal(ports, &current) {
            return true;
        }
        let sent = catalog_send(&current);
        let block = match self
            .read_seat_send(ports, root, consumer, &current, &sent)
            .await
        {
            Ok(Some(LlmRunnerSendFollow::Reply(reply))) => {
                policy.queued_refusal(&sent, &sent, &reply)
            }
            Err(_) => {
                self.end_unknown_seat(ports, &current, now);
                return true;
            }
            _ => None,
        };
        if !block.is_some_and(|block| self.hold_seat(ports, policy, &current, block, None)) {
            self.ask_seat_later(ports, &current, now);
        }
        true
    }

    /// Classify a run that ended in an error, before cooldown, account or retry handling
    /// reads it. The caller has already looked for an accepted submission.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn hold_stopped_seat_turn(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        run: &str,
        usage: Option<&BrocaUsage>,
        now: i64,
    ) -> CatalogStop {
        let Some(policy) = self.catalog_policy.get() else {
            return CatalogStop::Other;
        };
        let Some(current) = self.held_candidate(ports, attempt) else {
            return CatalogStop::Waits;
        };
        let scope = repository_session::stored_selector(ports.store(), &current.session_id)
            .ok()
            .flatten();
        let full = tokio::time::timeout(
            SEND_WAIT,
            policy.read_full_run_status(consumer, root, &current.session_id, scope.as_ref(), run),
        )
        .await;
        let Ok(Ok(Some(full))) = full else {
            self.ask_seat_later(ports, &current, now);
            return CatalogStop::Waits;
        };
        if full.withdrawal_cause().is_none() {
            return CatalogStop::Other;
        }
        let sent = CatalogSend {
            run_id: Some(run.to_owned()),
            ..catalog_send(&current)
        };
        let reply = match self
            .read_seat_send(ports, root, consumer, &current, &sent)
            .await
        {
            Ok(Some(LlmRunnerSendFollow::Reply(reply))) => reply,
            Err(_) => {
                self.end_unknown_seat(ports, &current, now);
                return CatalogStop::Waits;
            }
            _ => {
                self.ask_seat_later(ports, &current, now);
                return CatalogStop::Waits;
            }
        };
        if let Some(block) = policy.queued_refusal(&sent, &sent, &reply) {
            if !self.hold_seat(ports, policy, &current, block, None) {
                self.ask_seat_later(ports, &current, now);
            }
            return CatalogStop::Waits;
        }
        if let Some(block) = policy.stopped_turn(&sent, &sent, &reply, &full) {
            let stopped = StoppedRun {
                run_id: run.to_owned(),
                usage: usage.cloned(),
            };
            if self.hold_seat(ports, policy, &current, block, Some(stopped)) {
                return CatalogStop::Held;
            }
        } else if policy.status_matches(&sent, &sent, &reply) {
            if reply.response == LlmRunnerSendResponse::Unknown {
                self.settle_unknown_seat_send(ports, root, consumer, &current, now)
                    .await;
                return CatalogStop::Waits;
            }
            if reply.delivered == Some(LlmRunnerDeliveredAs::Step) {
                // The words joined a turn that another send started. They were delivered,
                // and that turn isn't this seat's to continue.
                return CatalogStop::Other;
            }
        }
        self.ask_seat_later(ports, &current, now);
        CatalogStop::Waits
    }

    /// Drive an attempt the withdrawal holds. True when the pass must leave the attempt
    /// alone: it is held, was just released, or its release isn't resolved yet.
    pub(super) async fn drive_seat_catalog_hold(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        let ports = ports.as_ref();
        let Some(current) = self.held_candidate(ports, attempt) else {
            // A held attempt that was canceled or moved on since this pass read it belongs
            // to whoever moved it.
            return seat_waits_for_catalog(attempt);
        };
        if !seat_waits_for_catalog(&current) {
            return self.hold_recorded_refusal(ports, &current);
        }
        let Some(policy) = self.catalog_policy.get() else {
            // Nothing can release the hold until a reader is composed again.
            let catalog = SeatCatalog::of(&current);
            let later = now.saturating_add(IDLE_CHECK_MS);
            self.save_seat_catalog(ports, &current, &catalog, later, None);
            return true;
        };
        let catalog = SeatCatalog::of(&current);
        let hold = catalog.hold.as_ref().expect("a waiting seat has a hold");
        if hold.active_send().is_none() && self.retire_expired_seat(ports, policy, &current, now) {
            return true;
        }
        if hold.state() == CatalogHoldState::Waiting
            && !self
                .check_seat_hold(ports, policy, &current, &catalog)
                .await
        {
            return true;
        }
        // The check above may have rewritten the hold.
        if let Some(current) = self.held_candidate(ports, &current) {
            Box::pin(self.release_seat(ports, policy, &current, now)).await;
        }
        true
    }

    /// Ask the trust record when the hold is due. True once the hold is released.
    async fn check_seat_hold(
        &self,
        ports: &dyn CampaignPorts,
        policy: &CatalogPolicy,
        current: &LlmAttemptRecord,
        catalog: &SeatCatalog,
    ) -> bool {
        let mut next = catalog.clone();
        let hold = next.hold.as_mut().expect("a waiting seat has a hold");
        let hint = *policy.subscribe_hints().borrow();
        if let Some(check) = policy.check_batch(&[&*hold], hint).await {
            policy.apply_check(hold, &check, self.seat_surface(ports, current));
        }
        let released = hold.state() == CatalogHoldState::Released;
        let due = hold.next_check_at_ms().unwrap_or_else(|| policy.now_ms());
        self.save_seat_catalog(ports, current, &next, due, None) && released
    }

    /// End an attempt whose request expired while it was held. The expiry is about the
    /// request's content, so waiting never extends it.
    fn retire_expired_seat(
        &self,
        ports: &dyn CampaignPorts,
        policy: &CatalogPolicy,
        current: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        let expired = self
            .seat_request(ports, current)
            .and_then(|request| request["request"]["expires_at_ms"].as_i64())
            .is_some_and(|at| policy.now_ms() >= at);
        if expired {
            let error = json!({"code":"expired", "send_outcome":"not_started",
                "detail":"The request expired while the runner's model catalog was withdrawn."});
            self.end_held_seat(ports, current, &error, now);
        }
        expired
    }

    fn end_held_seat(
        &self,
        ports: &dyn CampaignPorts,
        current: &LlmAttemptRecord,
        error: &Value,
        now: i64,
    ) {
        let error = error.to_string();
        let ended = if current.state == LlmAttemptState::Prepared {
            ports
                .store()
                .fail_llm_attempt_send(&current.attempt_id, &error, now)
        } else {
            ports
                .store()
                .reject_llm_attempt_reply(&current.attempt_id, &error, None, now)
        };
        if attempt_write_applied(&current.attempt_id, "end held seat", ended) {
            self.kick_consult(ports, current.consult_id.clone());
        }
    }

    pub(crate) fn end_unknown_seat(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) {
        if attempt_write_applied(
            &attempt.attempt_id,
            "end uncertain send",
            ports
                .store()
                .settle_final_unknown_consult_send(&attempt.attempt_id, now),
        ) {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
    }

    /// The recorded wire request of the attempt's current send.
    fn seat_request(&self, ports: &dyn CampaignPorts, current: &LlmAttemptRecord) -> Option<Value> {
        if let Some((_, marker)) = consult_active_turn_marker(current) {
            return Some(marker["request"].clone()).filter(Value::is_object);
        }
        ports
            .store()
            .pending_attempt_broca_request(&current.session_id, &current.send_id)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok())
    }

    /// Put out the one send of a released hold, or find out where it went.
    async fn release_seat(
        &self,
        ports: &dyn CampaignPorts,
        policy: &CatalogPolicy,
        current: &LlmAttemptRecord,
        now: i64,
    ) {
        let catalog = SeatCatalog::of(current);
        let Some(hold) = catalog
            .hold
            .as_ref()
            .filter(|hold| hold.state() == CatalogHoldState::Released)
        else {
            return;
        };
        let consumer = match self
            .work
            .llm_runner_consumer_for_placement(&Self::consult_worker_placement(current))
            .await
        {
            Ok(consumer) => consumer,
            Err(error) => {
                tracing::debug!(attempt = %current.attempt_id, error = %error.message, "a released seat has no runner connection");
                return self.ask_seat_later(ports, current, now);
            }
        };
        let root = self.seat_root(ports, current);
        if hold.active_send().is_some() {
            return self
                .resolve_seat_release(ports, policy, &root, &consumer, current, true, now)
                .await;
        }
        if !policy.can_dispatch(hold, self.seat_surface(ports, current)) {
            let later = now.saturating_add(IDLE_CHECK_MS);
            self.save_seat_catalog(ports, current, &catalog, later, None);
            return;
        }
        if let CatalogHoldKind::Continuation { stopped_run_id } = hold.kind() {
            if !self
                .stopped_turn_is_open(
                    ports,
                    &root,
                    &consumer,
                    current,
                    &catalog,
                    stopped_run_id,
                    now,
                )
                .await
            {
                return;
            }
        }
        if let Some(claimed) = self
            .claim_seat_release(ports, policy, &root, &consumer, current, catalog, now)
            .await
        {
            self.send_seat_release(ports, policy, &root, &consumer, &claimed, now)
                .await;
        }
    }

    fn seat_root(&self, ports: &dyn CampaignPorts, attempt: &LlmAttemptRecord) -> PathBuf {
        let directory = ports
            .store()
            .get_consult(&attempt.consult_id)
            .ok()
            .flatten()
            .map(|consult| consult.caller_directory)
            .unwrap_or_else(|| self.ctx.project_root.to_string_lossy().into_owned());
        consult_attempt_session_bind(attempt, &directory)
    }

    /// Whether the stopped turn still needs its continuation. An answer that arrived late
    /// goes back to the harvest, and a run nobody here started takes the session over.
    #[allow(clippy::too_many_arguments)]
    async fn stopped_turn_is_open(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        current: &LlmAttemptRecord,
        catalog: &SeatCatalog,
        stopped_run: &str,
        now: i64,
    ) -> bool {
        let scope = repository_session::stored_selector(ports.store(), &current.session_id)
            .ok()
            .flatten();
        let status = self
            .consult_attempt_run_status(
                ports,
                root,
                Some(consumer),
                None,
                &current.session_id,
                Some(stopped_run),
            )
            .await;
        let history = tokio::time::timeout(
            SEND_WAIT,
            consumer.read_snapshot_in(root, &current.session_id, scope.as_ref()),
        )
        .await;
        let (status, history) = match (status, history) {
            (Err(error), _) | (_, Ok(Err(error)))
                if run_status_error_shows_session_gone(&error) =>
            {
                let error = json!({"code":"runner_session_gone", "detail":error.to_string()});
                self.end_held_seat(ports, current, &error, now);
                return false;
            }
            (Ok(status), Ok(Ok(history))) => (status, history),
            _ => {
                self.ask_seat_later(ports, current, now);
                return false;
            }
        };
        let submitted = status
            .structured_output
            .as_ref()
            .is_some_and(|report| report.submitted_reply().is_some());
        if submitted {
            self.return_to_stopped_turn(ports, current, catalog, stopped_run, now);
            return false;
        }
        if let Some(newer) = history
            .lineage_state
            .last_run_id
            .filter(|run| run != stopped_run && !catalog.knows_run(run))
        {
            let error = json!({"code":"catalog_withdrawn", "detail":format!(
                "The turn stopped when the runner's model catalog was withdrawn, and run {newer} has started in its session since.")});
            self.end_held_seat(ports, current, &error, now);
            return false;
        }
        true
    }

    /// Drop the hold and let the harvest read the stopped run again, now that its answer is
    /// in. A refused continuation may have become the attempt's current send since then; in
    /// that case the stopped turn becomes current again, with the delivery already proven.
    fn return_to_stopped_turn(
        &self,
        ports: &dyn CampaignPorts,
        current: &LlmAttemptRecord,
        catalog: &SeatCatalog,
        stopped_run: &str,
        now: i64,
    ) {
        let mut next = SeatCatalog {
            hold: None,
            ..catalog.clone()
        };
        // The harvest counts what this run spent as the attempt's last run.
        next.stopped_runs
            .retain(|stopped| stopped.run_id != stopped_run);
        let current_send = catalog_send(current).send_id;
        let turn = catalog.replaced_sends.iter().rev().find(|replaced| {
            matches!(&replaced.proof, CatalogProof::StartedTurn { delivered_ref, .. }
                if delivered_ref == stopped_run)
                && replaced.send.send_id != current_send
        });
        let marker = turn.map(|turn| {
            let seq = consult_active_turn_marker(current).map_or(0, |(_, marker)| {
                marker["continuationSeq"].as_u64().unwrap_or(0)
            });
            json!({
                "attemptId": current.attempt_id, "sendId": turn.send.send_id,
                "claimedAt": now, "continuationSeq": seq + 1,
                "receipt": LlmRunnerSendResponse::Finished {
                    run_id: stopped_run.to_owned(),
                    reason: "error".to_owned(),
                },
            })
        });
        let claim = SeatCatalogClaim {
            send: marker.as_ref(),
            stopped_run: Some(stopped_run),
        };
        self.save_seat_catalog(ports, current, &next, now, Some(&claim));
    }

    /// Record what the release sends, and bind the hold to it, before anything goes out.
    /// Returns the claimed attempt.
    #[allow(clippy::too_many_arguments)]
    async fn claim_seat_release(
        &self,
        ports: &dyn CampaignPorts,
        policy: &CatalogPolicy,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        current: &LlmAttemptRecord,
        mut catalog: SeatCatalog,
        now: i64,
    ) -> Option<LlmAttemptRecord> {
        let hold = catalog.hold.as_ref()?;
        let block = hold.block().clone();
        let stopped_run = match hold.kind() {
            CatalogHoldKind::Continuation { stopped_run_id } => Some(stopped_run_id.clone()),
            CatalogHoldKind::Input => None,
        };
        let mut send = block.send().clone();
        send.submission_id = None;
        send.run_id = None;
        let mut marker = None;
        if block.proof().spends_send_id() {
            if current.state == LlmAttemptState::Prepared {
                // The runner accepted the first send before it refused to deliver it.
                // Only a sent attempt follows a later send of its own.
                attempt_write_applied(
                    &current.attempt_id,
                    "accepted seat send",
                    ports.store().transition_llm_attempt(
                        &current.attempt_id,
                        AttemptTrigger::SendAcknowledged,
                        now,
                    ),
                );
                return None;
            }
            catalog.ordinal += 1;
            let kind = if stopped_run.is_some() {
                "continuation"
            } else {
                "input"
            };
            send.send_id = format!("{}-catalog-{kind}-{}", current.send_id, catalog.ordinal);
            let request = if matches!(block.proof(), CatalogProof::StartedTurn { .. }) {
                self.seat_continuation_request(ports, policy, root, consumer, current, &send)
                    .await
            } else {
                self.seat_request(ports, current)
                    .map(|mut request| {
                        request["send_id"] = json!(send.send_id);
                        request["request"]["send_id"] = json!(send.send_id);
                        request
                    })
                    .ok_or_else(|| "the refused request is no longer recorded".to_owned())
            };
            let request = match request {
                Ok(request) => request,
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: held consult attempt {} can't be sent yet: {error}", current.attempt_id);
                    self.ask_seat_later(ports, current, now);
                    return None;
                }
            };
            let previous = consult_active_turn_marker(current).map(|(_, marker)| marker);
            catalog.replaced_sends.push(ReplacedSend {
                send: block.send().clone(),
                proof: block.proof().clone(),
                digest: previous
                    .as_ref()
                    .and_then(|marker| marker["digest"].as_str().map(str::to_owned)),
            });
            marker = Some(json!({
                "attemptId": current.attempt_id, "sendId": send.send_id, "kind": kind,
                "claimedAt": now,
                "continuationSeq": previous
                    .map_or(0, |marker| marker["continuationSeq"].as_u64().unwrap_or(0)) + 1,
                "stoppedRunId": stopped_run,
                "digest": payload_digest(&request["request"].to_string()).ok(),
                "request": request,
            }));
        }
        if !catalog.hold.as_mut()?.bind_release_send(send) {
            return None;
        }
        let claim = SeatCatalogClaim {
            send: marker.as_ref(),
            stopped_run: stopped_run.as_deref(),
        };
        if !self.save_seat_catalog(ports, current, &catalog, now, Some(&claim)) {
            return None;
        }
        ports
            .store()
            .get_llm_attempt_lean(&current.attempt_id)
            .ok()
            .flatten()
    }

    /// The message that continues a stopped turn, under the attempt's frozen send policy.
    async fn seat_continuation_request(
        &self,
        ports: &dyn CampaignPorts,
        policy: &CatalogPolicy,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        current: &LlmAttemptRecord,
        send: &CatalogSend,
    ) -> Result<Value, String> {
        let text = policy
            .continuation_text(self.seat_surface(ports, current))
            .ok_or("the continuation has no text")?;
        let frozen = ports
            .store()
            .get_llm_attempt_payload(&current.attempt_id)
            .map_err(|error| error.to_string())?
            .ok_or("the frozen request is missing")?;
        let request = prefrontal_base::llm_runner_consumer::inherited_send_request(
            &current.session_id,
            &send.send_id,
            crate::consult::harvest::same_session_payload(&frozen, text)?,
        )
        .map_err(|error| error.to_string())?;
        let scope = self
            .consult_attempt_scope_ready(ports, root, current)
            .await
            .map_err(|error| error.to_string())?;
        let request: AdmissionSend = consumer
            .prepare_admission_send_in(root, &current.session_id, scope.as_ref(), request)
            .await
            .map_err(|error| error.to_string())?;
        serde_json::to_value(request).map_err(|error| error.to_string())
    }

    /// Dispatch the claimed request. The hold stays bound to it until its status answers.
    async fn send_seat_release(
        &self,
        ports: &dyn CampaignPorts,
        policy: &CatalogPolicy,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        claimed: &LlmAttemptRecord,
        now: i64,
    ) {
        let recorded = self
            .seat_request(ports, claimed)
            .and_then(|request| serde_json::from_value::<RecordedSend>(request).ok());
        let Some(mut recorded) = recorded else {
            let error = json!({"code":"catalog_withdrawn",
                "detail":"The runner refused the send and its request is no longer recorded, so it can't be sent again."});
            return self.end_held_seat(ports, claimed, &error, now);
        };
        // The session scope's lease belongs to the call, so a long hold gets a fresh one.
        match self.consult_attempt_scope_ready(ports, root, claimed).await {
            Ok(Some(scope)) => recorded.scope = Some(RecordedScope::capture(&scope)),
            Ok(None) => {}
            Err(_) => return self.ask_seat_later(ports, claimed, now),
        }
        let sent = tokio::time::timeout(
            SEND_WAIT,
            prefrontal_base::bus::broca_run_events::read_as(
                "consult_send",
                consumer.send_recorded(root, &claimed.session_id, &recorded),
            ),
        )
        .await;
        match sent {
            Ok(Err(error)) if error.is_final_send_unknown() => {
                self.end_unknown_seat(ports, claimed, now)
            }
            Ok(Err(error)) => {
                if let Some(block) = policy.direct_send_refusal(&catalog_send(claimed), &error) {
                    self.hold_seat(ports, policy, claimed, block, None);
                } else {
                    self.settle_refused_release(ports, claimed, &error, now);
                }
            }
            Ok(Ok(_)) => {
                Box::pin(
                    self.resolve_seat_release(ports, policy, root, consumer, claimed, false, now),
                )
                .await
            }
            Err(_) => self.ask_seat_later(ports, claimed, now),
        }
    }

    /// A refusal for any other reason takes the attempt's usual handling. One that can
    /// clear leaves the release in place: the same request goes out again under its ID.
    fn settle_refused_release(
        &self,
        ports: &dyn CampaignPorts,
        claimed: &LlmAttemptRecord,
        error: &LlmRunnerConsumerError,
        now: i64,
    ) {
        if !prefrontal_base::llm_runner_consumer::is_permanent_send_refusal(error) {
            if claimed.state == LlmAttemptState::Prepared
                || !self.settle_continuation_account_refusal(ports, claimed, error, now)
            {
                self.ask_seat_later(ports, claimed, now);
            }
            return;
        }
        let mut evidence = json!({"code":"deterministic_send_rejection",
            "detail":error.to_string()});
        if let LlmRunnerConsumerError::Module { code, .. } = error {
            evidence["broca_code"] = json!(code);
        }
        if let Some(account) = review_reseat::account_send_refusal(error) {
            evidence["provider"] = account;
        }
        if let Some(code) = prefrontal_base::llm_runner_consumer::permanent_open_refusal_code(error)
        {
            evidence["permanent_open_refusal"] = json!(code);
        }
        self.end_held_seat(ports, claimed, &evidence, now);
    }

    /// Read a send's status once. This never sends, also when the runner doesn't advertise
    /// the status call. Only a final unknown outcome is returned as an error.
    async fn read_seat_send(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        send: &CatalogSend,
    ) -> Result<Option<LlmRunnerSendFollow>, LlmRunnerConsumerError> {
        let Ok(scope) = repository_session::stored_selector(ports.store(), &attempt.session_id)
        else {
            return Ok(None);
        };
        let scope = scope.as_ref().map(RecordedScope::capture);
        let read = tokio::time::timeout(
            SEND_WAIT,
            prefrontal_base::bus::broca_run_events::read_as(
                "consult_send",
                consumer.read_send_status_once(
                    root,
                    &attempt.session_id,
                    scope.as_ref(),
                    &send.send_id,
                ),
            ),
        )
        .await;
        match read {
            Ok(Ok(follow)) => Ok(follow),
            Ok(Err(error)) if error.is_final_send_unknown() => Err(error),
            Ok(Err(error)) => {
                tracing::debug!(attempt = %attempt.attempt_id, %error, "a held seat's send status is unreadable");
                Ok(None)
            }
            Err(_) => Ok(None),
        }
    }

    /// The ordinary follow of a send that may only be read. A refused send that waits for
    /// its release has nothing at the runner to read.
    pub(super) async fn follow_seat_by_status(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        if let Some(reason) = parked_refusal(attempt) {
            return Ok(LlmRunnerSendResponse::NotDelivered { reason });
        }
        let send = catalog_send(attempt);
        Ok(
            match self
                .read_seat_send(ports, root, consumer, attempt, &send)
                .await?
            {
                Some(LlmRunnerSendFollow::Reply(reply)) => reply.response,
                _ => LlmRunnerSendResponse::Unknown,
            },
        )
    }

    /// Record where a released send went. With `repeat`, a runner that has no record of the
    /// request gets the same one again, unless it had accepted it before.
    #[allow(clippy::too_many_arguments)]
    async fn resolve_seat_release(
        &self,
        ports: &dyn CampaignPorts,
        policy: &CatalogPolicy,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        current: &LlmAttemptRecord,
        repeat: bool,
        now: i64,
    ) {
        let sent = catalog_send(current);
        let reply = match self
            .read_seat_send(ports, root, consumer, current, &sent)
            .await
        {
            Ok(Some(LlmRunnerSendFollow::Reply(reply)))
                if policy.status_matches(&sent, &sent, &reply) =>
            {
                reply
            }
            Ok(Some(LlmRunnerSendFollow::UnknownSend))
                if repeat && !release_was_accepted(current) =>
            {
                return self
                    .send_seat_release(ports, policy, root, consumer, current, now)
                    .await;
            }
            Err(_) => return self.end_unknown_seat(ports, current, now),
            _ => return self.ask_seat_later(ports, current, now),
        };
        if let Some(block) = policy
            .queued_refusal(&sent, &sent, &reply)
            .filter(|_| policy.takes_holds())
        {
            self.hold_seat(ports, policy, current, block, None);
            return;
        }
        match &reply.response {
            LlmRunnerSendResponse::Unknown => {
                self.settle_unknown_seat_send(ports, root, consumer, current, now)
                    .await
            }
            LlmRunnerSendResponse::Pending { .. } => {
                self.record_seat_receipt(ports, root, consumer, current, &reply.response)
                    .await;
                self.ask_seat_later(ports, current, now);
            }
            LlmRunnerSendResponse::NotDelivered { .. } => {
                self.settle_seat_release(ports, root, consumer, current, &reply, None, now)
                    .await
            }
            _ => match reply.delivered {
                Some(LlmRunnerDeliveredAs::Turn) => {
                    let mut hold = SeatCatalog::of(current).hold;
                    if hold
                        .as_mut()
                        .is_some_and(|hold| hold.record_delivered_turn(&sent, &reply))
                    {
                        self.settle_seat_release(ports, root, consumer, current, &reply, hold, now)
                            .await;
                    } else {
                        self.ask_seat_later(ports, current, now);
                    }
                }
                Some(LlmRunnerDeliveredAs::Step) => {
                    self.settle_seat_release(ports, root, consumer, current, &reply, None, now)
                        .await
                }
                // A run ID without a delivery receipt doesn't say that the send started it.
                None => self.ask_seat_later(ports, current, now),
            },
        }
    }

    /// Save a release's final receipt, then stop blocking the attempt. The receipt comes
    /// first, so a crash between the writes only reads the same status again.
    #[allow(clippy::too_many_arguments)]
    async fn settle_seat_release(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        current: &LlmAttemptRecord,
        reply: &LlmRunnerSendReply,
        hold: Option<CatalogHold>,
        now: i64,
    ) {
        if !self
            .record_seat_receipt(ports, root, consumer, current, &reply.response)
            .await
        {
            return self.ask_seat_later(ports, current, now);
        }
        self.free_seat(ports, current, hold, now);
    }

    /// An `unknown` receipt may already have run. Keep reading the send's status, and never
    /// send, hold or continue it.
    async fn settle_unknown_seat_send(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        current: &LlmAttemptRecord,
        now: i64,
    ) {
        let unknown = LlmRunnerSendResponse::Unknown;
        if !self
            .record_seat_receipt(ports, root, consumer, current, &unknown)
            .await
            || !attempt_write_applied(
                &current.attempt_id,
                "unknown send outcome",
                ports
                    .store()
                    .record_attempt_unknown_send(&current.attempt_id),
            )
        {
            return self.ask_seat_later(ports, current, now);
        }
        self.free_seat(ports, current, None, now.saturating_add(1_000));
    }

    /// Replace the hold and let the ordinary drive take the attempt up at `next_action_at`.
    fn free_seat(
        &self,
        ports: &dyn CampaignPorts,
        current: &LlmAttemptRecord,
        hold: Option<CatalogHold>,
        next_action_at: i64,
    ) {
        let mut current = current.clone();
        if current.state == LlmAttemptState::Prepared {
            match ports.store().transition_llm_attempt(
                &current.attempt_id,
                AttemptTrigger::SendAcknowledged,
                next_action_at,
            ) {
                Ok(FenceOutcome::Applied(sent)) => current = sent,
                _ => return,
            }
        }
        let next = SeatCatalog {
            hold,
            ..SeatCatalog::of(&current)
        };
        self.save_seat_catalog(ports, &current, &next, next_action_at, None);
    }

    async fn record_seat_receipt(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        current: &LlmAttemptRecord,
        response: &LlmRunnerSendResponse,
    ) -> bool {
        let saved = match consult_active_turn_marker(current) {
            Some((key, marker)) => ports
                .store()
                .record_spec_merge_continuation_receipt(
                    &current.attempt_id,
                    key,
                    marker["sendId"].as_str().unwrap_or_default(),
                    &serde_json::to_string(response).expect("send receipt serializes"),
                )
                .map_err(|error| error.to_string()),
            None => self
                .record_consult_send_receipt(ports, root, consumer, current, response)
                .await
                .map(|()| true)
                .map_err(|error| error.to_string()),
        };
        attempt_write_applied(&current.attempt_id, "held seat receipt", saved.clone())
            && saved == Ok(true)
    }

    fn ask_seat_later(&self, ports: &dyn CampaignPorts, attempt: &LlmAttemptRecord, now: i64) {
        let delay = 1_000_i64.saturating_mul(1_i64 << attempt.probe_attempts.clamp(0, 6));
        attempt_write_applied(
            &attempt.attempt_id,
            "read held seat again",
            ports.store().reschedule_llm_attempt(
                &attempt.attempt_id,
                now.saturating_add(delay),
                now,
            ),
        );
    }
}

/// Whether a saved receipt shows that the runner accepted the current send.
fn release_was_accepted(attempt: &LlmAttemptRecord) -> bool {
    match consult_active_turn_marker(attempt) {
        Some((_, marker)) => !marker["receipt"].is_null(),
        None => !context_of(attempt)["brocaSend"]["receipt"].is_null(),
    }
}
