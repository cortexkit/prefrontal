//! The inbox scheduler: decides when a target gets a delivery and drives one
//! claimed attempt from rendering to the wire.
//!
//! The scheduler owns policy readiness and claim issuance. The store owns
//! every state transition (claim, bytes commit, `sending`, abandonment); the
//! delivery adapter owns the wire request and the wire call. A pass:
//! 1. reads the target's persisted residence and the module's observation of
//!    its activity;
//! 2. classifies each pending item as wake-ready, ride-only or not ready, using
//!    the family's readiness hook and the source's wake policy (quiet hours,
//!    cooldown, urgency);
//! 3. issues a claim only when the delivery-modes table gives a wire mode for
//!    the target's adapter, activity and trigger, passing only policy-ready ids;
//! 4. renders the claimed rows, picks the kept set and commits the bytes,
//!    re-rendering after `membership_changed`;
//! 5. moves the attempt to `sending` and hands it to the adapter.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::address_value_session;
use prefrontal_core_store::awaited_work::delivery::{
    is_terminal_result_notice, IDLE_RESULT_TURN_MODE,
};
use prefrontal_core_store::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, ClaimedInbox,
    InboxAttempt, InboxClaim, InboxItem, InboxResidence, InboxTarget, RenderedMember,
};
use prefrontal_core_store::wake_policy::{UrgencyAction, WakeSourceKind};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::manifest::runner_delivery::{carries_person_words, claimed_group, Group};
use super::render::{self, RenderMode, TemplateCatalog};
use super::runner_head::TOOL_RESULT_PROMPT_MAX_BYTES;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InboxError(pub String);

impl std::fmt::Display for InboxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "inbox scheduler: {}", self.0)
    }
}

impl std::error::Error for InboxError {}

impl From<prefrontal_core_store::CoreStoreError> for InboxError {
    fn from(error: prefrontal_core_store::CoreStoreError) -> Self {
        Self(error.to_string())
    }
}

impl From<prefrontal_core_store::agent_registry::AgentRegistryError> for InboxError {
    fn from(error: prefrontal_core_store::agent_registry::AgentRegistryError) -> Self {
        Self(error.to_string())
    }
}

/// What the module last saw of a target's activity. `sequence` orders idle
/// transitions within one module boot; the store uses it with `boot_id` to
/// clear a busy block.
#[derive(Clone, Debug, PartialEq)]
pub struct TargetActivity {
    pub idle: bool,
    pub boot_id: String,
    pub sequence: i64,
    /// For a Broca worker, the delivery capabilities its runner advertises
    /// (`steer`, `delivery_order`). Empty for heads.
    pub capabilities: Value,
}

/// The module's view of target activity. `None` means the module has not
/// observed the target since it started. Notices wait for an observation;
/// OpenCode user messages can be queued without one.
pub trait InboxObserver: Send + Sync {
    fn observe(&self, target: &InboxTarget, residence: &InboxResidence) -> Option<TargetActivity>;
}

/// One delivery adapter (Broca workers, or heads on the host-effect path).
pub trait InboxAdapter: Send + Sync {
    /// The exact wire request for `bytes`. The store keeps it with the bytes,
    /// so a recovery or resend presents the same request.
    fn wire_request(&self, attempt: &InboxAttempt, bytes: &[u8]) -> Value;
    /// Item metadata for adapters that preserve user attachment parts. The
    /// scheduler passes only the kept set, including after a membership change.
    fn wire_request_for_items(
        &self,
        attempt: &InboxAttempt,
        bytes: &[u8],
        _items: &[InboxItem],
    ) -> Value {
        self.wire_request(attempt, bytes)
    }
    /// Called once the store has moved the attempt to `sending`. The adapter
    /// makes the wire call and records its receipt; it must not block the pass.
    fn send(&self, attempt: &InboxAttempt);
}

/// Whether the target is a head or a worker task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TargetKind {
    Head,
    Worker,
}

impl TargetKind {
    pub fn of(target: &InboxTarget) -> Self {
        match target {
            InboxTarget::Head(_) => Self::Head,
            InboxTarget::Worker(_) => Self::Worker,
        }
    }
}

/// Policy readiness of one pending item. Readiness is not currentness: an
/// item that is not ready stays `pending` and untouched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    /// Not passed to any claim (room cadence, a low-urgency peer message
    /// waiting for the recipient to be quiet).
    NotReady,
    /// The family hold expires without any new input event.
    NotReadyUntil(i64),
    /// May ride on a delivery that starts for another reason, or anchor a
    /// steer into a running turn, but never starts a turn itself (quiet hours,
    /// cooldown).
    RideOnly,
    /// May ride, but an indefinite policy hold forbids activity polling.
    RideOnlyHeld,
    /// May ride now; it may start a turn after this policy hold expires.
    RideOnlyUntil(i64),
    Ready,
}

impl Readiness {
    pub fn is_not_ready(self) -> bool {
        matches!(self, Self::NotReady | Self::NotReadyUntil(_))
    }

    pub fn is_ride_only(self) -> bool {
        matches!(
            self,
            Self::RideOnly | Self::RideOnlyHeld | Self::RideOnlyUntil(_)
        )
    }

    pub fn next_due_ms(self) -> Option<i64> {
        match self {
            Self::NotReadyUntil(at) | Self::RideOnlyUntil(at) => Some(at),
            _ => None,
        }
    }

    fn combine(self, other: Self) -> Self {
        let deadline = self
            .next_due_ms()
            .into_iter()
            .chain(other.next_due_ms())
            .min();
        if self.is_not_ready() || other.is_not_ready() {
            deadline.map_or(Self::NotReady, Self::NotReadyUntil)
        } else if self.is_ride_only() || other.is_ride_only() {
            let indefinite =
                matches!(self, Self::RideOnlyHeld) || matches!(other, Self::RideOnlyHeld);
            deadline.map_or(
                if indefinite {
                    Self::RideOnlyHeld
                } else {
                    Self::RideOnly
                },
                Self::RideOnlyUntil,
            )
        } else {
            Self::Ready
        }
    }
}

/// Family-specific readiness that the generic wake policy cannot express.
/// Producer families supply theirs when they move to the inbox.
pub trait FamilyReadiness: Send + Sync {
    fn readiness(&self, item: &InboxItem, now_ms: i64) -> Readiness;

    /// Explain a family hold without changing the item's delivery policy.
    fn not_ready_reason(&self, _item: &InboxItem, _now_ms: i64) -> String {
        "family_not_ready".into()
    }
}

/// Readiness before any family has registered a rule.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoFamilyRules;

impl FamilyReadiness for NoFamilyRules {
    fn readiness(&self, _: &InboxItem, _: i64) -> Readiness {
        Readiness::Ready
    }
}

/// The wire mode the delivery-modes table gives, or `None` for "not sent":
/// no claim, no attempt and no state change. `follow_up` and `release` have
/// their own claimants and are not issued by this generic pass.
pub fn wire_mode(
    kind: TargetKind,
    harness: &str,
    activity: &TargetActivity,
    trigger: ClaimTrigger,
) -> Option<&'static str> {
    use ClaimTrigger::{FollowUp, Release, Ride, UserInput, Wake};
    match (kind, harness, activity.idle, trigger) {
        (_, _, _, FollowUp | Release) => None,
        // Pi delivers `now` to an idle registration and steers a running turn.
        (TargetKind::Head, "pi", true, Wake) => Some("now"),
        (TargetKind::Head, "pi", false, Wake | Ride | UserInput) => Some("steer"),
        // Ordinary OpenCode wakes wait for idle; item-specific busy admissions
        // are handled by the claimant. Rides wait for an idle-start or release.
        (TargetKind::Head, "opencode", true, Wake) => Some("prompt"),
        // Runner queues can start a turn after a busy observation goes stale.
        // Ride-only work therefore waits in core for a wake-anchored bundle.
        (TargetKind::Head, super::runner_head::RUNNER_HEAD_ADAPTER, _, Wake | UserInput) => {
            Some(super::runner_head::RUNNER_HEAD_QUEUE)
        }
        // A running Broca worker is steered only when its runner advertises it;
        // otherwise its items wait for the next idle-start (follow-up) send.
        (TargetKind::Worker, "broca", false, Wake | Ride) => {
            let caps = &activity.capabilities;
            let advertised = |name: &str| caps.get(name).and_then(Value::as_bool) == Some(true);
            (advertised("steer") || advertised("delivery_order")).then_some("steer_idle_start")
        }
        (TargetKind::Worker, "broca", true, Wake) => Some(IDLE_RESULT_TURN_MODE),
        // Heads resident on Broca have no delivery driver; workers bound to any
        // other residence cannot receive pushes. Idle targets with only ride or
        // silent items wait for an anchored delivery.
        _ => None,
    }
}

/// Whether `item` may justify a delivery with `trigger`, with ride-only wake
/// items treated as ride. Mirrors the store's anchor rule, which receives the
/// same ride-only ids.
fn justifies(item: &InboxItem, trigger: ClaimTrigger, dnd: bool, ride_only: &[String]) -> bool {
    let attention = if item.notice.attention == Attention::Wake && ride_only.contains(&item.item_id)
    {
        Attention::Ride
    } else {
        item.notice.attention
    };
    match trigger {
        ClaimTrigger::Wake | ClaimTrigger::FollowUp => attention == Attention::Wake,
        ClaimTrigger::Ride => attention != Attention::Silent,
        ClaimTrigger::UserInput if dnd => item.passes_dnd(),
        ClaimTrigger::UserInput => attention != Attention::Silent,
        ClaimTrigger::Release => true,
    }
}

/// A claimed attempt waiting to be rendered, with the ride-only ids its claim
/// was issued with.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingDelivery {
    pub claimed: ClaimedInbox,
    pub ride_only_ids: Vec<String>,
}

/// Why a pass made no claim for a target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoClaim {
    /// No live residence: a head that is not live, or a paused, terminal or
    /// unbound worker.
    NoResidence,
    /// A head resident on Broca, or a worker bound to a non-Broca residence.
    NoDeliveryDriver,
    /// No adapter is registered for the residence.
    NoAdapter,
    /// The module has not observed the target's activity yet.
    ActivityUnknown,
    /// No pending item is due and policy-ready for any trigger.
    NothingReady,
    /// The delivery-modes table gives no wire mode for this case.
    NotSent,
    /// The store's revalidation left nothing to claim.
    NothingClaimable,
    /// An idle Runner head is waiting briefly so ordinary notices can share a turn.
    CoalescingUntil(i64),
    EpochMismatch,
    Unavailable,
}

/// How one claimed attempt ended in this process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// The attempt reached `sending` and was handed to the adapter.
    Sent { attempt_id: String },
    /// No anchor remained; the store abandoned the attempt with no wire call.
    Abandoned,
    /// The attempt was abandoned elsewhere (sweep, recovery, a stale landing)
    /// before this renderer committed; no wire call was made.
    Refused,
}

/// Counts from one scheduler pass, for the recovery loop's telemetry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PassReport {
    pub swept: usize,
    pub failures: usize,
    pub claimed: usize,
    pub sent: usize,
    /// When to next check policy holds, host activity or notices waiting to
    /// share a turn on an idle head. `None` when a coalesced pass did not
    /// compute a deadline; the caller then asks
    /// [`InboxScheduler::next_actions_with_activity`].
    pub next_due: Option<Result<Option<i64>, String>>,
}

/// A process-scoped module boot id. Busy claim blocks compare it with the
/// boot that recorded them, so a restart clears them at the first idle reading.
pub fn module_boot_id() -> &'static str {
    static BOOT: OnceLock<String> = OnceLock::new();
    BOOT.get_or_init(|| {
        let started = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        format!("inbox-boot-{}-{started}", std::process::id())
    })
}

/// Production observer: a target's bound session as the session-activity
/// tracker last saw it. The transition time orders idle readings within this
/// boot. A session the tracker has not seen since start is unknown. Runner
/// capabilities are left empty; the Broca adapter supplies its own.
pub struct SessionActivityObserver {
    tracker: Arc<crate::session_activity::SessionActivityTracker>,
}

impl SessionActivityObserver {
    pub fn new(tracker: Arc<crate::session_activity::SessionActivityTracker>) -> Self {
        Self { tracker }
    }
}

impl InboxObserver for SessionActivityObserver {
    fn observe(&self, _: &InboxTarget, residence: &InboxResidence) -> Option<TargetActivity> {
        // The activity tracker is keyed by session; the address was resolved
        // when the target was created. Liveness is enforced by the claim
        // layer, not this observation.
        let session = address_value_session(&residence.address)?;
        let (activity, changed_at_ms) = self.tracker.get(session.as_str())?;
        Some(TargetActivity {
            idle: activity == crate::session_activity::SessionActivity::Idle,
            boot_id: module_boot_id().to_owned(),
            sequence: changed_at_ms,
            capabilities: Value::Object(Default::default()),
        })
    }
}

pub struct InboxScheduler {
    store: Arc<AlfonsoCoreStore>,
    observer: Arc<dyn InboxObserver>,
    templates: Arc<dyn TemplateCatalog>,
    families: Arc<dyn FamilyReadiness>,
    adapters: HashMap<(TargetKind, String), Arc<dyn InboxAdapter>>,
    head_catalog: Option<Arc<crate::llm_runner_consumer::catalog_policy::CatalogPolicy>>,
    hold_logs: HoldLogs,
    #[cfg(any(test, feature = "test-support"))]
    pub claim_target_calls: Arc<std::sync::atomic::AtomicUsize>,
}

struct PendingHold {
    item: InboxItem,
    reason: Option<String>,
    clock_sensitive: bool,
    due_at_ms: u64,
}

#[derive(Default)]
struct PassTiming {
    clock_sensitive: bool,
    runner_deadline: Option<i64>,
}

pub(super) struct CompletedPass {
    incarnation: String,
    revision: u64,
    activity: u64,
    now_ms: i64,
    finished: std::time::Instant,
}

const COALESCE_MS: i64 = 2_000;

/// Per target and pass, how long room-fact backfill may keep the store
/// writer busy in short steps before the rest waits for a later pass.
const ROOM_BACKFILL_BUDGET_MS: u64 = 250;

/// Kept across scheduler passes, but not across core boots.
pub(super) struct HoldLogs {
    targets: std::sync::Mutex<HashMap<String, String>>,
    items: std::sync::Mutex<HashMap<String, std::collections::HashSet<String>>>,
}

impl Default for HoldLogs {
    fn default() -> Self {
        Self {
            targets: Default::default(),
            items: Default::default(),
        }
    }
}

impl HoldLogs {
    pub(super) fn log(&self, target: &InboxTarget, reason: &str) -> bool {
        let mut targets = self.targets.lock().expect("inbox hold logs poisoned");
        let key = format!("{target:?}");
        if targets.get(&key).is_some_and(|previous| previous == reason) {
            return false;
        }
        targets.insert(key, reason.to_owned());
        tracing::warn!(?target, %reason, "inbox scheduler holding target items");
        true
    }

    fn log_item(&self, item: &InboxItem, reason: &str) -> bool {
        let mut items = self.items.lock().expect("inbox hold logs poisoned");
        if !items
            .entry(item.item_id.clone())
            .or_default()
            .insert(reason.to_owned())
        {
            return false;
        }
        // Most holds are normal: an item waiting until its target goes idle, or a
        // claim that lost a race with another pass and will be retried. Missing
        // delivery support, unreadable target activity and failed send attempts
        // won't clear by waiting, so they log as warnings.
        if matches!(
            reason,
            "NoDeliveryDriver"
                | "NoAdapter"
                | "ActivityUnknown"
                | "attempt_abandoned"
                | "attempt_refused"
        ) || reason.starts_with("target_error:")
        {
            tracing::warn!(target = ?item.target, item_id = %item.item_id, family = %item.family,
                %reason, "inbox scheduler holding pending item");
        } else {
            tracing::debug!(target = ?item.target, item_id = %item.item_id, family = %item.family,
                %reason, "inbox scheduler holding pending item");
        }
        true
    }

    fn retain_pending(&self, targets: &[InboxTarget], items: &std::collections::HashSet<String>) {
        self.targets
            .lock()
            .expect("inbox hold logs poisoned")
            .retain(|key, _| targets.iter().any(|target| key == &format!("{target:?}")));
        self.items
            .lock()
            .expect("inbox hold logs poisoned")
            .retain(|key, _| items.contains(key));
    }
}

impl InboxScheduler {
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        observer: Arc<dyn InboxObserver>,
        templates: Arc<dyn TemplateCatalog>,
        families: Arc<dyn FamilyReadiness>,
    ) -> Self {
        Self {
            store,
            observer,
            templates,
            families,
            adapters: HashMap::new(),
            head_catalog: None,
            hold_logs: HoldLogs::default(),
            #[cfg(any(test, feature = "test-support"))]
            claim_target_calls: Arc::default(),
        }
    }

    /// Register the adapter that delivers to `kind` targets resident on `harness`.
    pub fn with_adapter(
        mut self,
        kind: TargetKind,
        harness: &str,
        adapter: Arc<dyn InboxAdapter>,
    ) -> Self {
        self.adapters.insert((kind, harness.to_owned()), adapter);
        self
    }

    pub fn with_head_catalog(
        mut self,
        policy: Option<Arc<crate::llm_runner_consumer::catalog_policy::CatalogPolicy>>,
    ) -> Self {
        self.head_catalog = policy;
        self
    }

    fn adapter(&self, kind: TargetKind, harness: &str) -> Option<&Arc<dyn InboxAdapter>> {
        self.adapters.get(&(kind, harness.to_owned()))
    }

    /// Generic wake policy for a head item whose trusted source names a wake
    /// source (`source.wake_policy = {source_kind, source_key}`). Quiet hours
    /// and cooldown never hold the item: they stop it from starting a turn,
    /// and it may still ride. Cooldown runs from the last landed item of the
    /// same sender to the same target.
    fn policy_readiness(&self, item: &InboxItem, now_ms: i64) -> Result<Readiness, InboxError> {
        let InboxTarget::Head(agent_id) = &item.target else {
            return Ok(Readiness::Ready);
        };
        let Some(source) = item.source.get("wake_policy") else {
            return Ok(Readiness::Ready);
        };
        let Some(kind) = source
            .get("source_kind")
            .and_then(Value::as_str)
            .and_then(WakeSourceKind::parse)
        else {
            return Ok(Readiness::Ready);
        };
        let key = source
            .get("source_key")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let Some(agent) = self.store.inbox_readiness_agent(agent_id)? else {
            return Ok(Readiness::Ready);
        };
        let policy = crate::wake_external_events::effective_policy_for_readiness_agent(
            &self.store,
            &agent,
            kind,
            key,
        )?;
        // Only urgent channel posts bypass quiet hours and pacing for a room fold.
        // For other families the effective wake policy still decides.
        let fold = item.source.get("room_fold");
        let is_breakthrough = fold.is_none();
        let is_urgent = fold
            .and_then(|fold| fold.get("urgent"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let last_landed = self.store.inbox_last_landed_ms(
            &item.target,
            &item.principal,
            &item.delegated_source,
        )?;
        let decision = crate::wake_external_events::evaluate_delivery_policy(
            &policy,
            now_ms,
            last_landed,
            None,
            is_breakthrough,
            is_urgent,
        );
        let deadline = if policy.urgency_action.value.unwrap_or(UrgencyAction::Wake)
            == UrgencyAction::Wake
            && !(policy.break_through.value.unwrap_or(false) && is_breakthrough)
            && !is_urgent
        {
            decision
                .held_until_ms
                .into_iter()
                .chain(
                    policy
                        .min_interval_ms
                        .value
                        .zip(last_landed)
                        .map(|(floor, last)| last.saturating_add(floor)),
                )
                .filter(|at| *at > now_ms)
                .max()
        } else {
            None
        };
        Ok(match decision.action {
            UrgencyAction::Wake => Readiness::Ready,
            UrgencyAction::Piggyback | UrgencyAction::Silent => deadline.map_or(
                if decision.quiet
                    && policy.urgency_action.value.unwrap_or(UrgencyAction::Wake)
                        == UrgencyAction::Wake
                {
                    Readiness::RideOnlyHeld
                } else {
                    Readiness::RideOnly
                },
                Readiness::RideOnlyUntil,
            ),
        })
    }

    fn readiness(&self, item: &InboxItem, now_ms: i64) -> Result<Readiness, InboxError> {
        let family = self.families.readiness(item, now_ms);
        if family.is_not_ready() {
            return Ok(family);
        }
        Ok(family.combine(self.policy_readiness(item, now_ms)?))
    }

    /// A probe is useful only when fresh activity could permit this item.
    /// Quiet/cooldown, DND and refusal clocks are owned by delivery admission;
    /// they must not leave a separate activity-poll timer running underneath.
    #[cfg(test)]
    pub fn activity_readiness(&self, item: &InboxItem, now: i64) -> Result<Readiness, InboxError> {
        let readiness = self.readiness(item, now)?;
        self.activity_readiness_from(item, now, readiness)
    }

    fn activity_readiness_from(
        &self,
        item: &InboxItem,
        now: i64,
        readiness: Readiness,
    ) -> Result<Readiness, InboxError> {
        let wait = if item.family == prefrontal_core_store::inbox::account_continuation::FAMILY {
            let evidence =
                self.account_continuations(&item.target, std::slice::from_ref(item), None)?;
            if evidence
                .as_ref()
                .and_then(|current| current.pending_claimable())
                != Some(item.item_id.as_str())
            {
                return Ok(Readiness::NotReady);
            }
            self.store.inbox_account_wait(&item.target)?
        } else {
            None
        };
        if readiness.is_not_ready()
            || matches!(
                readiness,
                Readiness::RideOnlyUntil(_) | Readiness::RideOnlyHeld
            )
        {
            return Ok(readiness
                .next_due_ms()
                .map_or(Readiness::NotReady, Readiness::NotReadyUntil));
        }
        if item.notice.attention == Attention::Silent
            || item
                .notice
                .expires_at_ms
                .is_some_and(|at| i128::from(at) <= i128::from(now))
        {
            return Ok(Readiness::NotReady);
        }
        let at = prefrontal_core_store::inbox::account_gate::delivery_due_at(item, wait.as_ref());
        if i128::from(at) > i128::from(now) {
            return Ok(Readiness::NotReadyUntil(
                i64::try_from(at).unwrap_or(i64::MAX),
            ));
        }
        if let InboxTarget::Head(head) = &item.target {
            let mut until = None;
            for layer in self.store.inbox_dnd_layers_for(head)? {
                use prefrontal_core_store::inbox::DndLayerKey;
                if !item.passes_dnd() || matches!(layer.key, DndLayerKey::MoveHold(_)) {
                    let Some(deadline) = layer.until_ms else {
                        return Ok(Readiness::NotReady);
                    };
                    until = until.max(Some(deadline));
                }
            }
            if let Some(until) = until {
                return Ok(Readiness::NotReadyUntil(until.max(now)));
            }
        }
        let Some(residence) = self.store.inbox_target_residence(&item.target)? else {
            return Ok(Readiness::NotReady);
        };
        // Selection refuses a target with no registered adapter for its
        // harness, so a host read could never let this item go out.
        if self
            .adapter(TargetKind::of(&item.target), &residence.harness)
            .is_none()
        {
            return Ok(Readiness::NotReady);
        }
        Ok(
            match self
                .store
                .inbox_probe_admission(&item.item_id, residence.epoch, now)?
            {
                prefrontal_core_store::inbox::InboxProbeAdmission::Ready => Readiness::Ready,
                prefrontal_core_store::inbox::InboxProbeAdmission::NotReadyUntil(at) => {
                    Readiness::NotReadyUntil(at)
                }
                prefrontal_core_store::inbox::InboxProbeAdmission::NotReady => Readiness::NotReady,
            },
        )
    }

    /// Policy and activity clocks inspect the same pending items without an
    /// intervening await. Share decoded rows and readiness results; activity
    /// recovery still checks its own probe deadlines for each target.
    pub fn next_actions_with_activity(
        &self,
        recovery: &super::activity::ActivityRecovery,
        tracker: &crate::session_activity::SessionActivityTracker,
        now_ms: i64,
    ) -> [Result<Option<i64>, InboxError>; 2] {
        prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads(&self.store, || {
            self.next_actions_with_readiness(recovery, tracker, now_ms, &mut HashMap::new())
        })
    }

    /// `readiness` holds results already computed at `now_ms` under the current
    /// inputs; missing items are computed and added.
    fn next_actions_with_readiness(
        &self,
        recovery: &super::activity::ActivityRecovery,
        tracker: &crate::session_activity::SessionActivityTracker,
        now_ms: i64,
        readiness: &mut HashMap<String, Readiness>,
    ) -> [Result<Option<i64>, InboxError>; 2] {
        let revision = self.store.inbox_pass_read_revision();
        let activity = *tracker.subscribe_changes().borrow();
        let policy = self.next_action_at_with_readiness(now_ms, &mut |item| {
            if let Some(known) = readiness.get(&item.item_id) {
                return Ok(*known);
            }
            let known = self.readiness(item, now_ms)?;
            readiness.insert(item.item_id.clone(), known);
            Ok(known)
        });
        if revision.is_none()
            || self.store.inbox_pass_read_revision() != revision
            || *tracker.subscribe_changes().borrow() != activity
        {
            readiness.clear();
            prefrontal_core_store::inbox::read_cache::invalidate_inbox_pass_context();
        }
        let activity = recovery.next_action_at(&self.store, tracker, now_ms, &|item, now| {
            let known = match readiness.get(&item.item_id) {
                Some(known) => *known,
                None => self.readiness(item, now)?,
            };
            self.activity_readiness_from(item, now, known)
        });
        [policy, activity]
    }

    /// Include each pending item's delivery, expiration, and readiness deadlines.
    /// Event-only holds intentionally contribute no deadline.
    #[cfg(test)]
    pub fn next_action_at(&self, now_ms: i64) -> Result<Option<i64>, InboxError> {
        self.next_action_at_with_readiness(now_ms, &mut |item| self.readiness(item, now_ms))
    }

    fn next_action_at_with_readiness(
        &self,
        now_ms: i64,
        readiness: &mut impl FnMut(&InboxItem) -> Result<Readiness, InboxError>,
    ) -> Result<Option<i64>, InboxError> {
        let mut next = None;
        for target in self.store.inbox_scheduler_targets()? {
            let items = self.store.inbox_pending_items_shared(&target)?;
            let wait = self.store.inbox_account_wait(&target)?;
            let evidence = self.account_continuations(&target, &items, None)?;
            let current = evidence
                .as_ref()
                .and_then(|current| current.pending_claimable());
            for item in items.iter().filter(|item| Self::schedulable(item, current)) {
                let times =
                    std::iter::once(prefrontal_core_store::inbox::account_gate::delivery_due_at(
                        item,
                        wait.as_ref(),
                    ))
                    .chain(item.notice.expires_at_ms)
                    .map(|at| i64::try_from(at).unwrap_or(i64::MAX))
                    .chain(readiness(item)?.next_due_ms());
                next = next
                    .into_iter()
                    .chain(times.filter(|at| *at > now_ms))
                    .min();
            }
        }
        Ok(next)
    }

    fn account_continuations(
        &self,
        target: &InboxTarget,
        items: &[InboxItem],
        evaluate_at: Option<i64>,
    ) -> Result<
        Option<prefrontal_core_store::inbox::account_continuation::AccountContinuations>,
        InboxError,
    > {
        use prefrontal_core_store::inbox::account_continuation::FAMILY;
        let InboxTarget::Head(agent) = target else {
            return Ok(None);
        };
        if !items.iter().any(|item| item.family == FAMILY) {
            return Ok(None);
        }
        Ok(Some(match evaluate_at {
            Some(now) => self
                .store
                .inbox_evaluate_account_continuations(agent, now)?,
            None => self.store.inbox_account_continuations(agent)?,
        }))
    }

    fn schedulable(item: &InboxItem, current_continuation: Option<&str>) -> bool {
        item.family != prefrontal_core_store::inbox::account_continuation::FAMILY
            || current_continuation == Some(item.item_id.as_str())
    }

    /// Claim for one target if a trigger has a wire mode. `user_input` is set
    /// when the module observed a user-started turn on the target. Queued
    /// OpenCode user messages also use this trigger for their own prompt.
    pub fn claim_target(
        &self,
        target: &InboxTarget,
        user_input: bool,
        now_ms: i64,
    ) -> Result<Result<PendingDelivery, NoClaim>, InboxError> {
        #[cfg(any(test, feature = "test-support"))]
        self.claim_target_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.claim_target_with_holds(target, user_input, now_ms, &mut Vec::new(), None, None)
    }

    pub(super) fn claim_after_account_check(
        &self,
        target: &InboxTarget,
        now_ms: i64,
        checked: &prefrontal_core_store::inbox::account_gate::AccountCheckSnapshot,
    ) -> Result<Result<PendingDelivery, NoClaim>, InboxError> {
        self.claim_target_with_holds(target, false, now_ms, &mut Vec::new(), None, Some(checked))
    }

    fn claim_target_with_holds(
        &self,
        target: &InboxTarget,
        user_input: bool,
        now_ms: i64,
        holds: &mut Vec<PendingHold>,
        readiness: Option<&HashMap<String, Readiness>>,
        checked: Option<&prefrontal_core_store::inbox::account_gate::AccountCheckSnapshot>,
    ) -> Result<Result<PendingDelivery, NoClaim>, InboxError> {
        let request = match self
            .plan_target_with_holds(target, user_input, now_ms, holds, true, readiness)?
        {
            Ok(request) => request,
            Err(reason) => return Ok(Err(reason)),
        };
        let ride_only = request.ride_only_ids.clone();
        let reply = if self.head_catalog.is_some() {
            self.store
                .inbox_claim_with_head_catalog(&request, checked)?
        } else {
            self.store
                .inbox_claim_with_account_check(&request, checked)?
        };
        Ok(match reply {
            ClaimReply::Claimed(claimed) => Ok(PendingDelivery {
                claimed,
                ride_only_ids: ride_only,
            }),
            ClaimReply::NothingClaimable => Err(NoClaim::NothingClaimable),
            ClaimReply::CoalescingUntil(at) => Err(NoClaim::CoalescingUntil(at)),
            ClaimReply::EpochMismatch => Err(NoClaim::EpochMismatch),
            ClaimReply::Unavailable => Err(NoClaim::Unavailable),
        })
    }

    /// Use the scheduler's admission rules without claiming, retiring items or
    /// recording activity holds. Outage discovery must stay on read connections.
    pub fn preview_target(
        &self,
        target: &InboxTarget,
        now_ms: i64,
    ) -> Result<Result<InboxClaim, NoClaim>, InboxError> {
        self.plan_target_with_holds(target, false, now_ms, &mut Vec::new(), false, None)
    }

    pub fn has_claimable_target(
        &self,
        target: &InboxTarget,
        now_ms: i64,
    ) -> Result<bool, InboxError> {
        let Ok(request) = self.preview_target(target, now_ms)? else {
            return Ok(false);
        };
        Ok(if self.head_catalog.is_some() {
            self.store
                .inbox_claim_would_select_with_head_catalog(&request)?
        } else {
            self.store.inbox_claim_would_select(&request)?
        })
    }

    /// Whether the planned claim could go out once Routing allows it. A
    /// catalog hold answers here, so Routing isn't asked about held input.
    pub(super) fn preview_account_check(
        &self,
        plan: &InboxClaim,
        snapshot: &prefrontal_core_store::inbox::account_gate::AccountCheckSnapshot,
    ) -> Result<Result<(), ClaimReply>, InboxError> {
        Ok(self
            .store
            .inbox_preview_account_check(plan, snapshot, self.head_catalog.is_some())?)
    }

    fn plan_target_with_holds(
        &self,
        target: &InboxTarget,
        user_input: bool,
        now_ms: i64,
        holds: &mut Vec<PendingHold>,
        record_holds: bool,
        readiness: Option<&HashMap<String, Readiness>>,
    ) -> Result<Result<InboxClaim, NoClaim>, InboxError> {
        if record_holds {
            self.store.inbox_backfill_room_facts_for_pass(
                target,
                std::time::Duration::from_millis(ROOM_BACKFILL_BUDGET_MS),
            )?;
            if self.store.inbox_move_hold_active(target)? {
                // Expiry can change the pending items' deadlines before planning.
                self.store.inbox_dnd_commit_expiries(now_ms)?;
            }
        }
        let items = self.store.inbox_pending_items(target)?;
        let evidence =
            self.account_continuations(target, &items, record_holds.then_some(now_ms))?;
        let wait = self.store.inbox_account_wait(target)?;
        let due_at = |item: &InboxItem| {
            prefrontal_core_store::inbox::account_gate::delivery_due_at(item, wait.as_ref())
        };
        let current = evidence
            .as_ref()
            .and_then(|current| current.pending_claimable());
        *holds = items
            .into_iter()
            .filter(|item| Self::schedulable(item, current))
            .map(|item| {
                let due_at_ms = due_at(&item);
                let reason = (i128::from(due_at_ms) > i128::from(now_ms))
                    .then(|| "deliver_after".to_owned());
                PendingHold {
                    item,
                    reason,
                    clock_sensitive: true,
                    due_at_ms,
                }
            })
            .collect();
        if self.store.inbox_move_hold_active(target)? {
            for hold in holds.iter_mut().filter(|hold| hold.reason.is_none()) {
                hold.reason = Some("head_dnd".into());
            }
            return Ok(Err(NoClaim::NothingReady));
        }
        let Some(residence) = self.store.inbox_target_residence(target)? else {
            return Ok(Err(NoClaim::NoResidence));
        };
        let kind = TargetKind::of(target);
        let has_driver = match kind {
            TargetKind::Head => residence.harness != "broca",
            TargetKind::Worker => residence.harness == "broca",
        };
        if !has_driver {
            return Ok(Err(NoClaim::NoDeliveryDriver));
        }
        if record_holds && self.adapter(kind, &residence.harness).is_none() {
            if kind == TargetKind::Head {
                let waiting: Vec<String> =
                    holds.iter().map(|hold| hold.item.item_id.clone()).collect();
                self.store
                    .inbox_note_head_no_adapter(target, residence.epoch, &waiting, now_ms)?;
            }
            return Ok(Err(NoClaim::NoAdapter));
        }
        // Runner heads use queue mode in either state. The claim transaction
        // reads their durable activity and open attempts to bound queueing.
        // Ride-only work stays in core even during a known running turn.
        let runner_head = kind == TargetKind::Head
            && residence.harness == super::runner_head::RUNNER_HEAD_ADAPTER;
        let activity = if runner_head {
            match target {
                InboxTarget::Head(head) => self
                    .store
                    .runner_head_observation(head)
                    .ok()
                    .filter(|reading| reading.busy == Some(true))
                    .map(|reading| TargetActivity {
                        idle: false,
                        boot_id: module_boot_id().to_owned(),
                        sequence: reading.observed_at_ms.unwrap_or(0),
                        capabilities: Value::Object(Default::default()),
                    }),
                InboxTarget::Worker(_) => None,
            }
        } else {
            self.observer.observe(target, &residence)
        };
        let dnd = self.store.inbox_dnd_active(target)?;
        let mut candidates = Vec::new();
        let mut ride_only = Vec::new();
        let mut wake_ready = false;
        let mut ride_ready = false;
        for hold in holds.iter_mut() {
            let item = &hold.item;
            // An item not yet due is never passed. DND holds every head item
            // that doesn't pass it; the claim transaction enforces both again.
            if i128::from(hold.due_at_ms) > i128::from(now_ms) {
                hold.clock_sensitive = false;
                continue;
            }
            if dnd && !item.passes_dnd() {
                hold.reason = Some("head_dnd".into());
                continue;
            }
            let readiness = match readiness
                .and_then(|known| known.get(&item.item_id))
                .copied()
            {
                Some(known) => known,
                None => self.readiness(&item, now_ms)?,
            };
            hold.clock_sensitive =
                readiness != Readiness::Ready || item.source.get("wake_policy").is_some();
            if readiness.is_not_ready() {
                hold.reason = Some(self.families.not_ready_reason(item, now_ms));
                continue;
            }
            if readiness.is_ride_only() && item.notice.attention == Attention::Wake {
                hold.reason = Some("wake_policy_or_family_ride_only".into());
            }
            let unexpired = item
                .notice
                .expires_at_ms
                .is_none_or(|at| i128::from(at) > i128::from(now_ms));
            if unexpired {
                match item.notice.attention {
                    Attention::Wake if readiness == Readiness::Ready => wake_ready = true,
                    Attention::Wake | Attention::Ride => ride_ready = true,
                    Attention::Silent => {}
                }
            }
            if item.notice.attention == Attention::Wake && readiness.is_ride_only() {
                ride_only.push(item.item_id.clone());
            }
            candidates.push(item.clone());
        }
        if runner_head && !wake_ready {
            return Ok(Err(NoClaim::NothingReady));
        }
        let mut activity = activity;
        if kind == TargetKind::Worker {
            use prefrontal_core::manager::ManagerTaskStore;
            let InboxTarget::Worker(task_id) = target else {
                unreachable!()
            };
            let since = if candidates.iter().any(is_terminal_result_notice) {
                self.store
                    .get_task(task_id)
                    .map_err(|error| InboxError(error.to_string()))?
                    .as_ref()
                    .and_then(crate::awaited_work_state::idle_result_turn_since)
            } else {
                None
            };
            if let Some(since) = since {
                let reading = activity.get_or_insert_with(|| TargetActivity {
                    idle: true,
                    boot_id: module_boot_id().to_owned(),
                    sequence: since,
                    capabilities: Value::Object(Default::default()),
                });
                reading.idle = true;
                reading.sequence = reading.sequence.max(since);
            }
            if activity.as_ref().is_some_and(|reading| reading.idle) {
                if since.is_none() {
                    return Ok(Err(NoClaim::NotSent));
                }
                candidates.retain(is_terminal_result_notice);
                wake_ready = candidates
                    .iter()
                    .any(|item| justifies(item, ClaimTrigger::Wake, dnd, &ride_only));
                if !wake_ready {
                    return Ok(Err(NoClaim::NothingReady));
                }
            }
        }
        if user_input && dnd {
            candidates.retain(|item| item.passes_dnd());
        }
        // OpenCode queues user prompts even during a turn. Only the user's own
        // messages bypass activity; notices must not ride on this admission.
        let queued_user_turn = kind == TargetKind::Head
            && residence.harness == "opencode"
            && candidates.iter().any(InboxItem::is_user_turn);
        if queued_user_turn {
            candidates.retain(InboxItem::is_user_turn);
        }
        // An urgent user mention queues the room notice itself on OpenCode's
        // normal prompt transport. It must not carry unrelated notices past idle.
        let mut urgent_room_turn = false;
        if !queued_user_turn
            && kind == TargetKind::Head
            && residence.harness == "opencode"
            && activity.as_ref().is_some_and(|activity| !activity.idle)
        {
            let mut urgent = Vec::new();
            for item in &candidates {
                if self.store.inbox_room_post_interrupts_busy(item)? {
                    urgent.push(item.clone());
                }
            }
            urgent_room_turn = urgent.iter().any(|item| {
                item.notice.attention == Attention::Wake && !ride_only.contains(&item.item_id)
            });
            if urgent_room_turn {
                candidates = urgent;
            }
        }
        let activity = match activity {
            Some(activity) => activity,
            None if queued_user_turn => TargetActivity {
                idle: false,
                boot_id: module_boot_id().to_owned(),
                sequence: 0,
                capabilities: Value::Object(Default::default()),
            },
            // Core forgets every head's activity when it restarts, and a Pi
            // head that was idle then reports nothing until its next turn.
            // Core has no Pi status read, so send a ready wake as a steer:
            // Pi queues a steer into a running turn and starts a turn with it
            // when the session is idle, so neither state gets a mid-turn
            // prompt. Ride-only work still waits, because on an idle head a
            // steer would start a turn the ride items do not justify.
            None if kind == TargetKind::Head
                && residence.harness == "pi"
                && wake_ready
                && !user_input =>
            {
                TargetActivity {
                    idle: false,
                    boot_id: module_boot_id().to_owned(),
                    sequence: 0,
                    capabilities: Value::Object(Default::default()),
                }
            }
            None if runner_head && (wake_ready || user_input) => TargetActivity {
                idle: false,
                boot_id: module_boot_id().to_owned(),
                sequence: 0,
                capabilities: Value::Object(Default::default()),
            },
            None => {
                if record_holds && kind == TargetKind::Head {
                    let waiting: Vec<String> =
                        candidates.iter().map(|item| item.item_id.clone()).collect();
                    self.store.inbox_note_head_activity_unknown(
                        target,
                        residence.epoch,
                        &waiting,
                        now_ms,
                    )?;
                }
                return Ok(Err(NoClaim::ActivityUnknown));
            }
        };
        if record_holds && kind == TargetKind::Head {
            self.store
                .inbox_clear_head_activity_unknown(target, residence.epoch)?;
        }
        let trigger = if user_input || queued_user_turn {
            ClaimTrigger::UserInput
        } else if wake_ready {
            ClaimTrigger::Wake
        } else if ride_ready {
            ClaimTrigger::Ride
        } else {
            return Ok(Err(NoClaim::NothingReady));
        };
        if !queued_user_turn
            && !urgent_room_turn
            && wire_mode(kind, &residence.harness, &activity, trigger).is_none()
        {
            // A head in a turn has no wire mode: the items wait without a
            // claim, so without a block the wait is invisible and
            // self-diagnosis reports it as stranded. Leave a busy block
            // carrying the head's busy-start clock; the stranded check reads
            // it instead of waking anyone. The block is marked with the
            // residence epoch, so the claim gate can tell this note apart
            // from a refusal and drop it at the first idle reading.
            if record_holds && kind == TargetKind::Head && !activity.idle {
                let waiting: Vec<String> =
                    candidates.iter().map(|item| item.item_id.clone()).collect();
                self.store.inbox_note_head_busy(
                    target,
                    &activity.boot_id,
                    activity.sequence,
                    residence.epoch,
                    &waiting,
                    now_ms,
                )?;
            }
            return Ok(Err(NoClaim::NotSent));
        }
        if !candidates
            .iter()
            .any(|item| justifies(item, trigger, dnd, &ride_only))
        {
            return Ok(Err(NoClaim::NothingReady));
        }
        let request = InboxClaim {
            target: target.clone(),
            candidate_ids: candidates.iter().map(|item| item.item_id.clone()).collect(),
            trigger,
            expected_residence_epoch: residence.epoch,
            observation: ActivityObservation {
                boot_id: activity.boot_id.clone(),
                sequence: activity.sequence,
                idle: activity.idle,
                capabilities: activity.capabilities.clone(),
            },
            ride_only_ids: ride_only.clone(),
            now_ms,
        };
        Ok(Ok(request))
    }

    /// Render a claimed attempt, commit its bytes and hand it to its adapter.
    /// Bodies and names are prepared once from the claimed rows and snapshot;
    /// after `membership_changed`, selection and grouping use what remains.
    pub fn deliver(
        &self,
        pending: PendingDelivery,
        now_ms: i64,
    ) -> Result<DeliveryOutcome, InboxError> {
        self.deliver_with_holds(pending, now_ms, &mut Vec::new())
    }

    fn deliver_with_holds(
        &self,
        pending: PendingDelivery,
        now_ms: i64,
        holds: &mut Vec<PendingHold>,
    ) -> Result<DeliveryOutcome, InboxError> {
        let PendingDelivery {
            claimed,
            ride_only_ids,
        } = pending;
        let attempt = claimed.attempt;
        let required = claimed.required_account_continuation.as_deref();
        let kind = TargetKind::of(&attempt.target);
        let Some(adapter) = self.adapter(kind, &attempt.adapter).cloned() else {
            return Ok(if self.store.inbox_abandon(&attempt.attempt_id, now_ms)? {
                DeliveryOutcome::Abandoned
            } else {
                DeliveryOutcome::Refused
            });
        };
        let mode = RenderMode::for_delivery_mode(&attempt.delivery_mode);
        let runner_head = attempt.adapter == prefrontal_core_store::inbox::RUNNER_HEAD_ADAPTER;
        let force_plain = claimed.force_plain_runner_queue || (runner_head && required.is_some());
        let dnd = self.store.inbox_dnd_active(&attempt.target)?;
        // A user-started turn during DND carries no notice line.
        let notice = if attempt.trigger == ClaimTrigger::UserInput && dnd {
            None
        } else {
            render::notice_line(
                &self
                    .store
                    .inbox_unnamed_unconfirmed(&attempt.target, render::NOTICE_LINE_MAX_NAMES)?,
                &attempt.target,
            )
        };
        let rendered = render::prepare_items(
            &self.store,
            &claimed.items,
            &claimed.folds,
            mode,
            self.templates.as_ref(),
        )?;
        let mut members = claimed.items;
        loop {
            let sizes = members
                .iter()
                .map(|item| {
                    rendered[&item.item_id]
                        .as_ref()
                        .map(render::PreparedItem::body_len)
                })
                .collect::<Vec<_>>();
            let justifies_at = |index: usize| {
                let item = &members[index];
                sizes[index].is_some() && justifies(item, attempt.trigger, dnd, &ride_only_ids)
            };
            let anchor = (0..members.len()).find(|&index| {
                required.is_none_or(|id| members[index].item_id == id) && justifies_at(index)
            });
            // Reserve space by attention class, not by arrival across classes:
            // an earlier silent notice must not displace a ride notice. Keep
            // the claimed member order for rendering after membership is chosen.
            let mut selection_order = (0..members.len()).collect::<Vec<_>>();
            selection_order.sort_by_key(|index| {
                let item = &members[*index];
                (
                    required != Some(item.item_id.as_str()),
                    match item.notice.attention {
                        Attention::Wake => 0,
                        Attention::Ride => 1,
                        Attention::Silent => 2,
                    },
                    item.notice.deliver_after_ms.unwrap_or(0),
                    item.insert_seq,
                )
            });
            // Keep the person's words in their own runner send, so retention
            // never pins unrelated items. User turns are also separate on
            // non-runner adapters.
            let separate = |item: &InboxItem| {
                render::is_user_turn(item) || (runner_head && carries_person_words(&item.family))
            };
            let alone = anchor.is_some_and(|anchor| separate(&members[anchor]));
            // A result the worker waited on landed after its turn ended. Its
            // earlier submit_result stands unless the result changes its work.
            let prefix = (attempt.delivery_mode == IDLE_RESULT_TURN_MODE).then_some(
                "A result you were waiting on arrived after your last turn ended; it is below. Continue your task with it. If you already called submit_result, call it again only if this result changes your work or your report. Otherwise end your turn: your earlier report stands.",
            );
            let compose = |kept: &[usize], notice: Option<&str>| {
                let parts = kept
                    .iter()
                    .filter_map(|index| rendered[&members[*index].item_id].as_ref())
                    .collect::<Vec<_>>();
                render::assemble_delivery(&parts, mode, self.templates.as_ref(), notice, prefix)
            };
            let mut kept = match anchor {
                Some(anchor) if alone => vec![anchor],
                Some(anchor) => render::select_kept_in_order_with(
                    &sizes,
                    anchor,
                    selection_order,
                    render::BATCH_BOUND_BYTES,
                    |kept| {
                        compose(
                            &kept
                                .iter()
                                .copied()
                                .filter(|index| !separate(&members[*index]))
                                .collect::<Vec<_>>(),
                            notice.as_ref().map(|line| line.text.as_str()),
                        )
                        .len()
                    },
                )
                .into_iter()
                .filter(|index| !separate(&members[*index]))
                .collect(),
                None => Vec::new(),
            };
            // No notice line rides in the user's own words.
            let notice = if alone { None } else { notice.clone() };
            // With no anchor the store retires render failures and abandons
            // the attempt; these bytes are never stored.
            let notice_text = notice.as_ref().map(|line| line.text.as_str());
            let mut bytes = compose(&kept, notice_text);
            if runner_head && !force_plain && !alone && !kept.is_empty() {
                let mut candidates = (0..members.len())
                    .filter(|&index| sizes[index].is_some() && !separate(&members[index]))
                    .map(|index| (index, claimed_group(&members[index], attempt.created_at_ms)))
                    .collect::<Vec<_>>();
                let byte_limit = match candidates.iter().filter_map(|&(_, group)| group).max() {
                    Some(Group::ToolResult) => Some(TOOL_RESULT_PROMPT_MAX_BYTES),
                    Some(Group::NextStep) => Some(render::BATCH_BOUND_BYTES),
                    _ => None,
                };
                if let Some(byte_limit) = byte_limit.filter(|&limit| {
                    candidates.len() > 1 && (kept.len() < candidates.len() || bytes.len() > limit)
                }) {
                    // Give NextStep and ToolResult items room first. A plain
                    // queue send of Quiet items could hold later tool-result
                    // sends until the turn ends.
                    candidates.sort_by_key(|&(_, group)| std::cmp::Reverse(group));
                    let order = candidates.into_iter().map(|(index, _)| index);
                    if let Some(anchor) = order.clone().find(|&index| justifies_at(index)) {
                        kept = render::select_kept_in_order_with(
                            &sizes,
                            anchor,
                            order,
                            byte_limit,
                            |kept| compose(kept, notice_text).len(),
                        );
                        bytes = compose(&kept, notice_text);
                    }
                }
            }
            let mut wire_request = adapter.wire_request_for_items(
                &attempt,
                &bytes,
                &kept
                    .iter()
                    .map(|index| members[*index].clone())
                    .collect::<Vec<_>>(),
            );
            if runner_head {
                let parts = kept
                    .iter()
                    .filter_map(|index| rendered[&members[*index].item_id].as_ref())
                    .collect::<Vec<_>>();
                render::mark_runner_delivery(&mut wire_request, &parts, notice.is_some());
                if required.is_some() {
                    super::runner_head::mark_account_continuation_delivery(&mut wire_request);
                } else if force_plain {
                    // This wake got past an overdue plain send. Keep it ordered
                    // behind that send and reserve the next ordinary slot.
                    wire_request["_core_inbox_delivery"] =
                        Value::String(Group::Quiet.marker().into());
                }
            }
            let request = BytesCommit {
                attempt_id: attempt.attempt_id.clone(),
                members: members
                    .iter()
                    .enumerate()
                    .map(|(index, item)| RenderedMember {
                        item_id: item.item_id.clone(),
                        kept: kept.contains(&index),
                        render_failed: sizes[index].is_none(),
                        counted_only: false,
                    })
                    .collect(),
                bytes_hash: format!("{:x}", Sha256::digest(&bytes)),
                wire_request,
                bytes,
                named_unconfirmed: notice
                    .as_ref()
                    .map(|line| line.named.clone())
                    .unwrap_or_default(),
                ride_only_ids: ride_only_ids.clone(),
                now_ms,
            };
            let wake = super::wake::freeze(
                &self.store,
                &attempt,
                &request,
                &members,
                &rendered,
                &claimed.folds,
            );
            match self
                .store
                .inbox_commit_bytes_requiring(&request, wake.as_deref(), required)?
            {
                BytesReply::Ready => {
                    // Bytes-commit returns unkept members to pending. Kept or
                    // failed members are no longer holds, even in a partial batch.
                    holds.retain(|hold| {
                        !request.members.iter().any(|member| {
                            member.item_id == hold.item.item_id
                                && (member.kept || member.render_failed)
                        })
                    });
                    break;
                }
                BytesReply::MembershipChanged(remaining) => {
                    holds.retain(|hold| {
                        !members.iter().any(|item| item.item_id == hold.item.item_id)
                            || remaining.contains(&hold.item.item_id)
                    });
                    members.retain(|item| remaining.contains(&item.item_id));
                }
                BytesReply::Abandoned => {
                    holds.retain(|hold| {
                        !request.members.iter().any(|member| {
                            member.item_id == hold.item.item_id && member.render_failed
                        })
                    });
                    return Ok(DeliveryOutcome::Abandoned);
                }
                BytesReply::Refused => return Ok(DeliveryOutcome::Refused),
            }
        }
        if !self.store.inbox_mark_sending_with_account_check(
            &attempt.attempt_id,
            now_ms,
            claimed.checked_account_wait.as_ref(),
        )? {
            return Ok(DeliveryOutcome::Refused);
        }
        let Some(sending) = self.store.inbox_attempt(&attempt.attempt_id)? else {
            return Err(InboxError(format!(
                "attempt {} vanished after sending",
                attempt.attempt_id
            )));
        };
        adapter.send(&sending);
        Ok(DeliveryOutcome::Sent {
            attempt_id: sending.attempt_id,
        })
    }

    /// One pass over every target with pending items: abandon attempts left
    /// claimed or ready for 60 seconds, then claim and deliver what is ready.
    pub async fn run_pass_restoring_activity(
        &self,
        recovery: &super::activity::ActivityRecovery,
        tracker: &crate::session_activity::SessionActivityTracker,
        reader: &dyn super::activity::HeadActivityReader,
        now_ms: i64,
    ) -> Result<PassReport, InboxError> {
        prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads_async(
            &self.store,
            self.run_pass_restoring_activity_with_reads(recovery, tracker, reader, now_ms),
        )
        .await
    }

    async fn run_pass_restoring_activity_with_reads(
        &self,
        recovery: &super::activity::ActivityRecovery,
        tracker: &crate::session_activity::SessionActivityTracker,
        reader: &dyn super::activity::HeadActivityReader,
        now_ms: i64,
    ) -> Result<PassReport, InboxError> {
        // Runtime builds a fresh scheduler for each invocation, so the gate
        // belongs to its shared recovery state. Waiters recheck all inputs:
        // an arrival or receipt during the preceding pass must not be swallowed.
        let mut completed = recovery.scheduler_pass.lock().await;
        let completed_revision = self.store.inbox_scheduler_revision()?;
        prefrontal_core_store::inbox::read_cache::refresh_inbox_readiness_inputs(&self.store)?;
        let revision = self.store.inbox_pass_read_revision();
        let activity = *tracker.subscribe_changes().borrow();
        let incarnation = self.store.change_feed().incarnation();
        if completed.as_ref().is_some_and(|last| {
            last.incarnation == incarnation
                && last.revision == completed_revision
                && last.activity == activity
                && now_ms >= last.now_ms
                && now_ms.saturating_sub(last.now_ms) < COALESCE_MS
                && last.finished.elapsed() < std::time::Duration::from_millis(COALESCE_MS as u64)
        }) {
            return Ok(PassReport::default());
        }
        // Clear before awaiting so cancellation or failure cannot cache a pass
        // that never reached selection and the durable sweeps.
        *completed = None;
        let readiness = std::sync::Mutex::new(HashMap::<String, Readiness>::new());
        let activity_failed = if let Err(error) = recovery
            .refresh_admitted(&self.store, tracker, reader, now_ms, &|item, now| {
                let known = readiness
                    .lock()
                    .expect("inbox readiness poisoned")
                    .get(&item.item_id)
                    .copied();
                let known = match known {
                    Some(known) => known,
                    None => {
                        let known = self.readiness(item, now)?;
                        readiness
                            .lock()
                            .expect("inbox readiness poisoned")
                            .insert(item.item_id.clone(), known);
                        known
                    }
                };
                self.activity_readiness_from(item, now, known)
            })
            .await
        {
            // Runs on every pass; a lasting failure is written once per window.
            if let Some(held_back) =
                crate::log_throttle::admit("inbox.activity_recovery", &error.to_string())
            {
                tracing::error!(%error, held_back, "inbox activity recovery failed");
            }
            true
        } else {
            false
        };
        let mut readiness = readiness.into_inner().expect("inbox readiness poisoned");
        prefrontal_core_store::inbox::read_cache::refresh_inbox_readiness_inputs(&self.store)?;
        // Selection can reuse probe admission only if neither a host reading
        // nor a committed input changed while the probe was awaited.
        if revision.is_none()
            || self.store.inbox_pass_read_revision() != revision
            || *tracker.subscribe_changes().borrow() != activity
        {
            readiness.clear();
            prefrontal_core_store::inbox::read_cache::invalidate_inbox_pass_context();
        }
        let (mut report, timing) =
            self.run_pass_with_logs(now_ms, &recovery.hold_logs, Some(&readiness))?;
        report.failures += usize::from(activity_failed);
        // The deadline walk can reuse a target's pending rows until a commit
        // changes those rows, even if selection claimed work for another target.
        // Admission decisions also depend on inputs besides the pending rows.
        if revision.is_none()
            || self.store.inbox_pass_read_revision() != revision
            || *tracker.subscribe_changes().borrow() != activity
        {
            readiness.clear();
            prefrontal_core_store::inbox::read_cache::invalidate_inbox_pass_context();
        }
        let deadlines = self.next_actions_with_readiness(recovery, tracker, now_ms, &mut readiness);
        report.next_due = Some(deadlines.into_iter().try_fold(
            timing.runner_deadline,
            |next, at| {
                at.map(|at| next.into_iter().chain(at).min())
                    .map_err(|error| error.to_string())
            },
        ));
        // Only the claim transaction knows whether the eligible notices were
        // held for batching. Run it again so a second caller can arm the
        // deadline, and so a pass at that deadline can claim the notices.
        if timing.runner_deadline.is_none()
            && !timing.clock_sensitive
            && !recovery.has_timed_probe(now_ms, now_ms.saturating_add(COALESCE_MS))
            && !self
                .store
                .inbox_scheduler_has_timed_work(now_ms, now_ms.saturating_add(COALESCE_MS))?
        {
            // Retain the revision from BEFORE the pass. Self-writes can cause
            // an extra pass, but an external write during selection cannot be
            // mistaken for work that this pass already considered.
            *completed = Some(CompletedPass {
                incarnation: incarnation.to_owned(),
                revision: completed_revision,
                activity,
                now_ms,
                finished: std::time::Instant::now(),
            });
        }
        Ok(report)
    }

    /// Claim and deliver using the activity already observed by core.
    pub fn run_pass(&self, now_ms: i64) -> Result<PassReport, InboxError> {
        self.run_pass_with_logs(now_ms, &self.hold_logs, None)
            .map(|(report, _)| report)
    }

    fn run_pass_with_logs(
        &self,
        now_ms: i64,
        hold_logs: &HoldLogs,
        readiness: Option<&HashMap<String, Readiness>>,
    ) -> Result<(PassReport, PassTiming), InboxError> {
        prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads(&self.store, || {
            self.run_pass_with_reads(now_ms, hold_logs, readiness)
        })
    }

    fn run_pass_with_reads(
        &self,
        now_ms: i64,
        hold_logs: &HoldLogs,
        readiness: Option<&HashMap<String, Readiness>>,
    ) -> Result<(PassReport, PassTiming), InboxError> {
        // Items no claim will reach (for a finished worker, already expired,
        // or room folds already acknowledged by a room read)
        // retire here with the reason a claim would have given them. Then every
        // `unconfirmed` item whose delivery record now proves an outcome, or that
        // has stayed unproven past the bound, gets its end.
        let mut report = PassReport {
            swept: self.store.inbox_sweep_attempts(now_ms)?
                + self.store.inbox_sweep_stranded(now_ms)?.total()
                + self.store.inbox_reconcile_unconfirmed(now_ms)?.total(),
            ..PassReport::default()
        };
        let targets = self.store.inbox_scheduler_targets()?;
        let mut pending_ids = std::collections::HashSet::new();
        let mut timing = PassTiming::default();
        for target in &targets {
            // One target's failure (an unreadable agent row, a store error)
            // must not stop delivery to the others.
            let mut holds = Vec::new();
            let outcome = self
                .claim_target_with_holds(target, false, now_ms, &mut holds, readiness, None)
                .and_then(|claim| match claim {
                    Ok(pending) => self.deliver_with_holds(pending, now_ms, &mut holds).map(Ok),
                    Err(reason) => Ok(Err(reason)),
                });
            let pending_reason = match outcome {
                Ok(Err(NoClaim::CoalescingUntil(at))) => {
                    timing.runner_deadline =
                        timing.runner_deadline.into_iter().chain(Some(at)).min();
                    "runner_idle_coalescing: waiting briefly so notices for an idle head share one turn".to_owned()
                }
                Ok(Err(reason)) => {
                    let reason = if reason == NoClaim::NotSent {
                        "no_wire_mode: busy head or notices without a turn-starting wake".to_owned()
                    } else {
                        format!("{reason:?}")
                    };
                    reason
                }
                Ok(Ok(outcome)) => {
                    report.claimed += 1;
                    report.sent += usize::from(matches!(outcome, DeliveryOutcome::Sent { .. }));
                    match outcome {
                        DeliveryOutcome::Sent { .. } => "delivery_batch_deferred",
                        DeliveryOutcome::Abandoned => "attempt_abandoned",
                        DeliveryOutcome::Refused => "attempt_refused",
                    }
                    .to_owned()
                }
                Err(error) => {
                    // The same target fails again on every pass until its cause is
                    // fixed; write that once per window.
                    report.failures += 1;
                    if let Some(held_back) = crate::log_throttle::admit(
                        "inbox.scheduler_target",
                        &format!("{target:?} {error}"),
                    ) {
                        tracing::error!(?target, %error, held_back, "inbox scheduler pass failed for target");
                    }
                    format!("target_error: {error}")
                }
            };
            // Selection already determined each policy hold. Delivery removes
            // committed members, leaving batch-deferred items without another scan.
            if holds
                .iter()
                .any(|hold| !Self::schedulable(&hold.item, None))
            {
                // A newer run can replace the continuation while its bytes
                // are being rendered. Do not log or time a hold on that row.
                let evidence = match target {
                    InboxTarget::Head(agent) => self.store.inbox_account_continuations(agent).ok(),
                    InboxTarget::Worker(_) => None,
                };
                let current = evidence
                    .as_ref()
                    .and_then(|current| current.pending_claimable());
                holds.retain(|hold| Self::schedulable(&hold.item, current));
            }
            for hold in holds {
                let through = i128::from(now_ms.saturating_add(COALESCE_MS));
                let due = i128::from(hold.due_at_ms);
                timing.clock_sensitive |= hold.clock_sensitive
                    || (due > i128::from(now_ms) && due <= through)
                    || hold
                        .item
                        .notice
                        .expires_at_ms
                        .is_some_and(|at| i128::from(at) <= through);
                pending_ids.insert(hold.item.item_id.clone());
                hold_logs.log_item(
                    &hold.item,
                    hold.reason.as_deref().unwrap_or(&pending_reason),
                );
            }
        }
        hold_logs.retain_pending(&targets, &pending_ids);
        Ok((report, timing))
    }

    /// A user-started turn on a head: deliver what may join it now. During
    /// DND only exempt items are taken.
    pub fn on_user_input(
        &self,
        head: &InboxTarget,
        now_ms: i64,
    ) -> Result<Option<DeliveryOutcome>, InboxError> {
        match self.claim_target(head, true, now_ms)? {
            Ok(pending) => Ok(Some(self.deliver(pending, now_ms)?)),
            Err(_) => Ok(None),
        }
    }
}

#[cfg(test)]
mod busy_note_tests {
    struct CountingActivityReader(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl crate::inbox::activity::HeadActivityReader for CountingActivityReader {
        async fn read(
            &self,
            _: &prefrontal_core_store::inbox::InboxResidence,
        ) -> Result<crate::inbox::activity::HeadActivityReading, String> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(crate::inbox::activity::HeadActivityReading::Busy)
        }
    }

    #[tokio::test]
    async fn refusal_backoff_arms_no_activity_probe_until_its_deadline() {
        use prefrontal_core_store::inbox::{ReceiptOutcome, ReturnCause};
        let (store, scheduler) = perf_fixture(Arc::new(NoFamilyRules));
        let item = post(&store, "probe-backoff", "backoff", 1);
        assert_eq!(scheduler.run_pass(10).unwrap().sent, 1);
        let attempt = store.inbox_get(&item).unwrap().unwrap().attempt_id.unwrap();
        store
            .inbox_receipt(&attempt, &ReceiptOutcome::Unsent(ReturnCause::Backoff), 11)
            .unwrap();
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let reader = CountingActivityReader(Default::default());
        let admission = |item: &InboxItem, now| scheduler.activity_readiness(item, now);
        for now in [12, 1_000, 5_010] {
            recovery
                .refresh_admitted(&store, &tracker, &reader, now, &admission)
                .await
                .unwrap();
            assert_eq!(
                recovery
                    .next_action_at(&store, &tracker, now, &admission)
                    .unwrap(),
                None
            );
        }
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        recovery
            .refresh_admitted(&store, &tracker, &reader, 5_011, &admission)
            .await
            .unwrap();
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn a_head_without_an_adapter_is_held_with_a_named_reason() {
        let (store, with_adapter) = perf_fixture(Arc::new(NoFamilyRules));
        let without_adapter = InboxScheduler::new(
            store.clone(),
            Arc::new(IdleObserver),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        );
        let item = post(&store, "fixture", "no-adapter", 1);
        let kind = || {
            store
                .diagnostics_stranded_inbox(900_000, 900_000)
                .unwrap()
                .into_iter()
                .find(|row| row.item_id == item)
                .and_then(|row| row.claim_block_kind)
        };
        without_adapter.run_pass(10).unwrap();
        assert_eq!(kind().as_deref(), Some("no_adapter"));
        let writers = store.writer_access_call_count();
        without_adapter.run_pass(11).unwrap();
        assert_eq!(
            store.writer_access_call_count(),
            writers,
            "an unchanged hold writes nothing"
        );
        assert_eq!(with_adapter.run_pass(12).unwrap().sent, 1);
        assert_ne!(
            kind().as_deref(),
            Some("no_adapter"),
            "the claim ends the hold"
        );
    }

    #[tokio::test]
    async fn a_target_without_an_adapter_arms_no_activity_probe() {
        use std::sync::atomic::Ordering::SeqCst;
        let (store, _) = perf_fixture(Arc::new(NoFamilyRules));
        // No adapter is registered for the head's OpenCode residence.
        let scheduler = InboxScheduler::new(
            store.clone(),
            Arc::new(IdleObserver),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        );
        post(&store, "fixture", "no-adapter", 1);
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let reader = CountingActivityReader(Default::default());
        let admission = |item: &InboxItem, now| scheduler.activity_readiness(item, now);
        for now in [10, 6_000] {
            recovery
                .refresh_admitted(&store, &tracker, &reader, now, &admission)
                .await
                .unwrap();
            assert_eq!(
                recovery
                    .next_action_at(&store, &tracker, now, &admission)
                    .unwrap(),
                None
            );
        }
        assert_eq!(
            reader.0.load(SeqCst),
            0,
            "no host read for undeliverable work"
        );
    }

    #[tokio::test]
    async fn a_waiting_user_prompt_leaves_no_elapsed_probe_clock() {
        use std::sync::atomic::Ordering::SeqCst;
        let (store, scheduler) = perf_fixture(Arc::new(NoFamilyRules));
        post(&store, "fixture", "wake", 1);
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let reader = CountingActivityReader(Default::default());
        let admission = |item: &InboxItem, now| scheduler.activity_readiness(item, now);
        recovery
            .refresh_admitted(&store, &tracker, &reader, 10, &admission)
            .await
            .unwrap();
        assert_eq!(reader.0.load(SeqCst), 1);
        store
            .inbox_insert(
                &InboxContext::namespaced("user", "user_message", "user", Attention::Wake, false),
                &InboxTarget::Head("head".into()),
                &Notice::new("prompt", Content::text("prompt"), Attention::Wake),
                &[],
                20,
            )
            .unwrap()
            .unwrap();
        // The queued prompt skips the probe; its old clock must not read as due.
        for now in [6_000, 7_000] {
            recovery
                .refresh_admitted(&store, &tracker, &reader, now, &admission)
                .await
                .unwrap();
            let next = recovery
                .next_action_at(&store, &tracker, now, &admission)
                .unwrap();
            assert!(next.is_none_or(|at| at > now), "{next:?} at {now}");
        }
    }

    #[tokio::test]
    async fn dnd_held_work_arms_no_activity_probe_until_the_hold_ends() {
        use prefrontal_core_store::inbox::DndLayerKey;
        let (store, scheduler) = perf_fixture(Arc::new(NoFamilyRules));
        post(&store, "held-probe", "dnd", 1);
        store
            .inbox_dnd_set(&DndLayerKey::UserAgent("head".into()), 60_000, 2)
            .unwrap()
            .unwrap();
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let reader = CountingActivityReader(Default::default());
        let admission = |item: &InboxItem, now| scheduler.activity_readiness(item, now);
        for now in [10, 5_010, 30_000, 59_999] {
            recovery
                .refresh_admitted(&store, &tracker, &reader, now, &admission)
                .await
                .unwrap();
            assert_eq!(
                recovery
                    .next_action_at(&store, &tracker, now, &admission)
                    .unwrap(),
                None
            );
        }
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 0);
        store.inbox_dnd_commit_expiries(60_000).unwrap();
        recovery
            .refresh_admitted(&store, &tracker, &reader, 60_000, &admission)
            .await
            .unwrap();
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn quiet_policy_disarms_an_existing_probe_until_the_policy_hold_ends() {
        use prefrontal_core_store::wake_policy::{
            UpsertWakePolicyInput, WakeScopeKind, WakeSourceKind,
        };
        let (store, scheduler) = perf_fixture(Arc::new(NoFamilyRules));
        store.inbox_insert(
            &InboxContext::core("probe-policy", Attention::Wake).with_source(serde_json::json!({"wake_policy":{"source_kind":"external_event","source_key":"probe-quiet"}}), false),
            &InboxTarget::Head("head".into()), &Notice::new("probe-policy", Content::text("quiet"), Attention::Wake), &[], 1,
        ).unwrap().unwrap();
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let reader = CountingActivityReader(Default::default());
        let admission = |item: &InboxItem, now| scheduler.activity_readiness(item, now);
        recovery
            .refresh_admitted(&store, &tracker, &reader, 10, &admission)
            .await
            .unwrap();
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Global,
                scope_key: String::new(),
                source_kind: WakeSourceKind::ExternalEvent,
                source_key: "probe-quiet".into(),
                urgency_action: None,
                min_interval_ms: None,
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: Some("00:00".into()),
                quiet_end_local: Some("00:01".into()),
                quiet_zone: Some("UTC".into()),
                break_through: None,
                created_by: "test".into(),
                now: 11,
            })
            .unwrap();
        for now in [12, 5_010, 30_000, 59_999] {
            recovery
                .refresh_admitted(&store, &tracker, &reader, now, &admission)
                .await
                .unwrap();
            assert_eq!(
                recovery
                    .next_action_at(&store, &tracker, now, &admission)
                    .unwrap(),
                None
            );
        }
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        recovery
            .refresh_admitted(&store, &tracker, &reader, 60_000, &admission)
            .await
            .unwrap();
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn deliverable_work_keeps_its_five_second_activity_probe_clock() {
        let (store, scheduler) = perf_fixture(Arc::new(NoFamilyRules));
        post(&store, "probe-clock", "ready", 1);
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let reader = CountingActivityReader(Default::default());
        let admission = |item: &InboxItem, now| scheduler.activity_readiness(item, now);
        recovery
            .refresh_admitted(&store, &tracker, &reader, 10, &admission)
            .await
            .unwrap();
        assert_eq!(
            recovery
                .next_action_at(&store, &tracker, 10, &admission)
                .unwrap(),
            Some(5_010)
        );
        recovery
            .refresh_admitted(&store, &tracker, &reader, 5_009, &admission)
            .await
            .unwrap();
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        recovery
            .refresh_admitted(&store, &tracker, &reader, 5_010, &admission)
            .await
            .unwrap();
        assert_eq!(reader.0.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(
            recovery
                .next_action_at(&store, &tracker, 5_010, &admission)
                .unwrap(),
            Some(10_010)
        );
    }

    #[tokio::test]
    async fn committed_inbox_input_wakes_the_owner_without_a_timer_tick() {
        use prefrontal_core_store::background_pass::PassOwner;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (store, _) = perf_fixture(Arc::new(NoFamilyRules));
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let (completed, mut completions) = tokio::sync::mpsc::unbounded_channel();
        let task_store = Arc::clone(&store);
        let task = tokio::spawn(crate::background_owner::serve(
            task_store,
            PassOwner::Inbox,
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                completed.send(()).unwrap();
                async { Ok(None) }
            },
        ));
        completions.recv().await.unwrap();
        post(&store, "wake-owner", "changed", 1);
        completions.recv().await.unwrap();
        tokio::task::yield_now().await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "boot plus the committed input, not a timer scan"
        );
        task.abort();
        let _ = task.await;
    }

    async fn scheduled_pass(
        owner: &mut crate::background_owner::OwnerLoop,
        store: &AlfonsoCoreStore,
        scheduler: &InboxScheduler,
        now: i64,
        calls: &std::sync::atomic::AtomicUsize,
    ) {
        owner
            .run_if_due(store, now, || async {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                scheduler.run_pass(now).map_err(|e| e.to_string())?;
                let policy = scheduler.next_action_at(now).map_err(|e| e.to_string())?;
                let durable = store
                    .inbox_scheduler_next_action_at(now)
                    .map_err(|e| e.to_string())?;
                Ok(policy.into_iter().chain(durable).min())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn quiet_window_end_delivers_without_revision_change_or_safety_sweep() {
        use prefrontal_core_store::background_pass::PassOwner;
        use prefrontal_core_store::wake_policy::{
            UpsertWakePolicyInput, WakeScopeKind, WakeSourceKind,
        };
        let (store, scheduler) = perf_fixture(Arc::new(NoFamilyRules));
        store
            .upsert_wake_policy(&UpsertWakePolicyInput {
                scope_kind: WakeScopeKind::Global,
                scope_key: String::new(),
                source_kind: WakeSourceKind::ExternalEvent,
                source_key: "timed-quiet".into(),
                urgency_action: None,
                min_interval_ms: None,
                coalesce_window_ms: None,
                debounce_ms: None,
                debounce_cap_ms: None,
                quiet_start_local: Some("00:00".into()),
                quiet_end_local: Some("00:01".into()),
                quiet_zone: Some("UTC".into()),
                break_through: None,
                created_by: "test".into(),
                now: 1,
            })
            .unwrap();
        let item = store.inbox_insert(
            &InboxContext::core("timed-quiet", Attention::Wake).with_source(serde_json::json!({"wake_policy":{"source_kind":"external_event","source_key":"timed-quiet"}}), false),
            &InboxTarget::Head("head".into()), &Notice::new("timed-quiet", Content::text("quiet"), Attention::Wake), &[], 1,
        ).unwrap().unwrap().item_id.unwrap();
        let mut owner = crate::background_owner::OwnerLoop::new(PassOwner::Inbox);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        scheduled_pass(&mut owner, &store, &scheduler, 10, &calls).await;
        let before = store.background_pass_checkpoint(PassOwner::Inbox).unwrap();
        assert_eq!(before.next_due_ms, Some(60_000));
        assert_eq!(before.revision, before.processed_revision);
        for now in [1_000, 30_000, 59_999] {
            scheduled_pass(&mut owner, &store, &scheduler, now, &calls).await;
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            store
                .background_pass_checkpoint(PassOwner::Inbox)
                .unwrap()
                .revision,
            before.revision
        );
        scheduled_pass(&mut owner, &store, &scheduler, 60_000, &calls).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(
            store.inbox_get(&item).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::InFlight
        );
    }

    #[tokio::test]
    async fn refusal_backoff_delivers_without_revision_change_or_safety_sweep() {
        use prefrontal_core_store::{
            background_pass::PassOwner,
            inbox::{ReceiptOutcome, ReturnCause},
        };
        let (store, scheduler) = perf_fixture(Arc::new(NoFamilyRules));
        let item = post(&store, "retry", "backoff", 1);
        assert_eq!(scheduler.run_pass(10).unwrap().sent, 1);
        let attempt = store.inbox_get(&item).unwrap().unwrap().attempt_id.unwrap();
        store
            .inbox_receipt(&attempt, &ReceiptOutcome::Unsent(ReturnCause::Backoff), 11)
            .unwrap();
        let mut owner = crate::background_owner::OwnerLoop::new(PassOwner::Inbox);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        scheduled_pass(&mut owner, &store, &scheduler, 12, &calls).await;
        let before = store.background_pass_checkpoint(PassOwner::Inbox).unwrap();
        assert_eq!(before.next_due_ms, Some(5_011));
        assert_eq!(before.revision, before.processed_revision);
        scheduled_pass(&mut owner, &store, &scheduler, 5_010, &calls).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            store
                .background_pass_checkpoint(PassOwner::Inbox)
                .unwrap()
                .revision,
            before.revision
        );
        scheduled_pass(&mut owner, &store, &scheduler, 5_011, &calls).await;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(
            store.inbox_get(&item).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::InFlight
        );
    }

    struct TimedReadiness(i64);
    impl FamilyReadiness for TimedReadiness {
        fn readiness(&self, _: &InboxItem, now: i64) -> Readiness {
            if now < self.0 {
                Readiness::NotReadyUntil(self.0)
            } else {
                Readiness::Ready
            }
        }
    }

    #[tokio::test]
    async fn timed_family_hold_delivers_at_deadline_without_an_input_change_or_sweep() {
        use prefrontal_core_store::background_pass::PassOwner;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (store, scheduler) = perf_fixture(Arc::new(TimedReadiness(100_000)));
        let item = post(&store, "timed", "held", 1);
        let mut owner = crate::background_owner::OwnerLoop::new(PassOwner::Inbox);
        let calls = AtomicUsize::new(0);
        for now in [10, 30_000, 60_000, 99_999] {
            owner
                .run_if_due(&store, now, || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    scheduler.run_pass(now).map_err(|e| e.to_string())?;
                    scheduler.next_action_at(now).map_err(|e| e.to_string())
                })
                .await
                .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let captured = store.background_pass_checkpoint(PassOwner::Inbox).unwrap();
        assert_eq!(captured.next_due_ms, Some(100_000));
        assert_eq!(captured.revision, captured.processed_revision);
        assert_eq!(
            store.inbox_get(&item).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::Pending
        );
        owner
            .run_if_due(&store, 100_000, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    store
                        .background_pass_checkpoint(PassOwner::Inbox)
                        .unwrap()
                        .revision,
                    captured.revision
                );
                assert_eq!(
                    scheduler.run_pass(100_000).map_err(|e| e.to_string())?.sent,
                    1
                );
                scheduler.next_action_at(100_000).map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            store.inbox_get(&item).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::InFlight
        );
    }

    struct CountingReadiness {
        calls: std::sync::atomic::AtomicUsize,
        held: std::sync::atomic::AtomicBool,
    }

    #[tokio::test]
    async fn deadline_walks_decode_and_admit_each_pending_item_once() {
        use prefrontal_core_store::inbox::read_metrics::measure_inbox_reads;
        use std::sync::atomic::Ordering::SeqCst;

        let readiness = Arc::new(CountingReadiness {
            calls: Default::default(),
            held: false.into(),
        });
        let (store, scheduler) = perf_fixture(readiness.clone());
        for i in 0..16 {
            let key = format!("deadline-{i}");
            store.inbox_insert(
                &InboxContext::core("ready", Attention::Wake).with_source(
                    serde_json::json!({"wake_policy":{"source_kind":"external_event","source_key":"deadline"}}),
                    false,
                ),
                &InboxTarget::Head("head".into()),
                &Notice::new(&key, Content::text(&key), Attention::Wake), &[], 1,
            ).unwrap().unwrap();
        }
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let reader = CountingActivityReader(Default::default());
        recovery
            .refresh_admitted(&store, &tracker, &reader, 10, &|item, now| {
                scheduler.activity_readiness(item, now)
            })
            .await
            .unwrap();
        readiness.calls.store(0, SeqCst);
        let (deadlines, reads) =
            measure_inbox_reads(|| scheduler.next_actions_with_activity(&recovery, &tracker, 10));
        let [policy, activity] = deadlines.map(Result::unwrap);
        assert_eq!(policy, None);
        assert_eq!(activity, Some(5_010));
        assert_eq!(readiness.calls.load(SeqCst), 16);
        for operation in ["pending_items", "residence_decode", "agent_row"] {
            assert_eq!(
                reads[&("head:head".into(), operation)].calls,
                1,
                "{operation} must be shared by both clock walks"
            );
        }

        post(&store, "ready", "new-deadline-item", 11);
        readiness.calls.store(0, SeqCst);
        let [policy, activity] = scheduler
            .next_actions_with_activity(&recovery, &tracker, 11)
            .map(Result::unwrap);
        assert_eq!((policy, activity), (None, Some(5_010)));
        assert_eq!(readiness.calls.load(SeqCst), 17);
    }

    #[test]
    fn deadline_walks_recheck_readiness_after_an_activity_change() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        struct ChangingReadiness {
            calls: AtomicUsize,
            tracker: Arc<crate::session_activity::SessionActivityTracker>,
        }
        impl FamilyReadiness for ChangingReadiness {
            fn readiness(&self, _: &InboxItem, _: i64) -> Readiness {
                if self.calls.fetch_add(1, SeqCst) == 0 {
                    let event = serde_json::from_value(serde_json::json!({
                        "type":"session_status", "sessionID":"session", "status":{"state":"active"}
                    }))
                    .unwrap();
                    self.tracker.observe(&event, 10);
                }
                Readiness::Ready
            }
        }
        let tracker = Arc::new(crate::session_activity::SessionActivityTracker::default());
        let readiness = Arc::new(ChangingReadiness {
            calls: AtomicUsize::new(0),
            tracker: tracker.clone(),
        });
        let (store, scheduler) = perf_fixture(readiness.clone());
        post(&store, "ready", "activity-change", 1);
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let deadlines = scheduler.next_actions_with_activity(&recovery, &tracker, 10);
        assert_eq!(deadlines.map(Result::unwrap), [None, None]);
        assert_eq!(
            readiness.calls.load(SeqCst),
            2,
            "a host activity event invalidates policy admission before the activity walk"
        );
    }

    impl FamilyReadiness for CountingReadiness {
        fn readiness(&self, item: &InboxItem, _: i64) -> Readiness {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if item.family == "held" && self.held.load(std::sync::atomic::Ordering::SeqCst) {
                Readiness::NotReady
            } else {
                Readiness::Ready
            }
        }
    }

    fn perf_fixture(families: Arc<dyn FamilyReadiness>) -> (Arc<AlfonsoCoreStore>, InboxScheduler) {
        let dir = ScratchDir::new("scheduler-pass-cost");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "scheduler-pass-cost",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap()
            .with_test_scratch(dir),
        );
        store
            .register_inbox_test_head("head", "opencode", "session")
            .unwrap();
        let scheduler = InboxScheduler::new(
            Arc::clone(&store),
            Arc::new(IdleObserver),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            families,
        )
        .with_adapter(TargetKind::Head, "opencode", Arc::new(StubAdapter));
        (store, scheduler)
    }

    fn post(store: &AlfonsoCoreStore, family: &str, key: &str, at: i64) -> String {
        store
            .inbox_insert(
                &InboxContext::core(family, Attention::Wake),
                &InboxTarget::Head("head".into()),
                &Notice::new(key, Content::text(key), Attention::Wake),
                &[],
                at,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    struct GatedObserver {
        recovery: Arc<crate::inbox::activity::ActivityRecovery>,
        tracker: Arc<crate::session_activity::SessionActivityTracker>,
    }

    impl InboxObserver for GatedObserver {
        fn observe(
            &self,
            target: &InboxTarget,
            residence: &InboxResidence,
        ) -> Option<TargetActivity> {
            assert!(
                self.recovery.scheduler_pass.try_lock().is_err(),
                "selection must stay inside the shared pass gate"
            );
            SessionActivityObserver::new(self.tracker.clone()).observe(target, residence)
        }
    }

    struct FailedReader;

    #[async_trait::async_trait]
    impl crate::inbox::activity::HeadActivityReader for FailedReader {
        async fn read(
            &self,
            _: &InboxResidence,
        ) -> Result<crate::inbox::activity::HeadActivityReading, String> {
            Err("test host unavailable".into())
        }
    }

    #[tokio::test]
    async fn shared_pass_gate_coalesces_only_unchanged_inputs_and_keeps_delivery() {
        use std::sync::atomic::Ordering::SeqCst;
        let readiness = Arc::new(CountingReadiness {
            calls: Default::default(),
            held: false.into(),
        });
        let (store, mut scheduler) = perf_fixture(readiness.clone());
        let recovery = Arc::new(crate::inbox::activity::ActivityRecovery::default());
        let tracker = Arc::new(crate::session_activity::SessionActivityTracker::default());
        scheduler.observer = Arc::new(GatedObserver {
            recovery: recovery.clone(),
            tracker: tracker.clone(),
        });
        let other_scheduler = InboxScheduler::new(
            store.clone(),
            scheduler.observer.clone(),
            scheduler.templates.clone(),
            scheduler.families.clone(),
        )
        .with_adapter(TargetKind::Head, "opencode", Arc::new(StubAdapter));
        let first = post(&store, "ready", "first", 1);
        for now in [10, 11] {
            scheduler
                .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, now)
                .await
                .unwrap();
        }
        // A pass also walks its deadlines; a commit of its own during the
        // pass makes that walk evaluate readiness again, so counts are
        // compared between passes rather than fixed.
        let warm = readiness.calls.load(SeqCst);
        assert!(warm >= 2, "{warm}");
        other_scheduler
            .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 12)
            .await
            .unwrap();
        assert_eq!(
            readiness.calls.load(SeqCst),
            warm,
            "fresh scheduler instances must share the completed pass"
        );
        let second = post(&store, "ready", "second", 12);
        scheduler
            .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 13)
            .await
            .unwrap();
        assert!(
            readiness.calls.load(SeqCst) >= warm + 2,
            "an arrival invalidates the idle pass"
        );
        scheduler
            .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 14)
            .await
            .unwrap();
        let before = readiness.calls.load(SeqCst);
        other_scheduler
            .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 15)
            .await
            .unwrap();
        assert_eq!(readiness.calls.load(SeqCst), before);
        tracker.observe(
            &serde_json::from_value(serde_json::json!({
                "type":"session_status", "sessionID":"session", "status":{"state":"idle"}
            }))
            .unwrap(),
            16,
        );
        assert_eq!(
            scheduler
                .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 16)
                .await
                .unwrap()
                .sent,
            1
        );
        let attempt = store
            .inbox_get(&first)
            .unwrap()
            .unwrap()
            .attempt_id
            .unwrap();
        let revision = store.inbox_scheduler_revision().unwrap();
        store
            .inbox_receipt(
                &attempt,
                &prefrontal_core_store::inbox::ReceiptOutcome::Landed,
                17,
            )
            .unwrap();
        assert!(
            store.inbox_scheduler_revision().unwrap() > revision,
            "receipts invalidate pass inputs"
        );
        for id in [first, second] {
            assert_eq!(
                store.inbox_get(&id).unwrap().unwrap().state,
                cortexkit_role_agent_inbox::read::ItemState::Landed
            );
        }
    }

    #[tokio::test]
    async fn pass_coalescing_never_skips_a_delivery_deadline_or_family_clock() {
        use std::sync::atomic::Ordering::SeqCst;
        let readiness = Arc::new(CountingReadiness {
            calls: Default::default(),
            held: true.into(),
        });
        let (store, scheduler) = perf_fixture(readiness.clone());
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let held = post(&store, "held", "held", 1);
        scheduler
            .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 10)
            .await
            .unwrap();
        scheduler
            .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 11)
            .await
            .unwrap();
        assert_eq!(
            readiness.calls.load(SeqCst),
            2,
            "family readiness can change with the clock alone"
        );
        readiness.held.store(false, SeqCst);
        assert_eq!(
            scheduler
                .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 12)
                .await
                .unwrap()
                .sent,
            1
        );
        let attempt = store.inbox_get(&held).unwrap().unwrap().attempt_id.unwrap();
        store
            .inbox_receipt(
                &attempt,
                &prefrontal_core_store::inbox::ReceiptOutcome::Landed,
                13,
            )
            .unwrap();
        let mut notice = Notice::new("delayed", Content::text("delayed"), Attention::Wake);
        notice.deliver_after_ms = Some(100);
        let delayed = store
            .inbox_insert(
                &InboxContext::core("ready", Attention::Wake),
                &InboxTarget::Head("head".into()),
                &notice,
                &[],
                14,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        scheduler
            .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 99)
            .await
            .unwrap();
        assert_eq!(
            scheduler
                .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 100)
                .await
                .unwrap()
                .sent,
            1
        );
        assert_eq!(
            store.inbox_get(&delayed).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::InFlight
        );
    }

    struct BlockingReader {
        entered: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl crate::inbox::activity::HeadActivityReader for BlockingReader {
        async fn read(
            &self,
            _: &InboxResidence,
        ) -> Result<crate::inbox::activity::HeadActivityReading, String> {
            self.entered.notify_one();
            self.resume.notified().await;
            Err("test host unavailable".into())
        }
    }

    #[tokio::test]
    async fn concurrent_pass_keeps_items_arriving_during_activity_recovery() {
        let (store, mut scheduler) = perf_fixture(Arc::new(NoFamilyRules));
        let recovery = Arc::new(crate::inbox::activity::ActivityRecovery::default());
        let tracker = Arc::new(crate::session_activity::SessionActivityTracker::default());
        scheduler.observer = Arc::new(GatedObserver {
            recovery: recovery.clone(),
            tracker: tracker.clone(),
        });
        let first = post(&store, "ready", "first", 1);
        let reader = BlockingReader {
            entered: Default::default(),
            resume: Default::default(),
        };
        let first_pass = scheduler.run_pass_restoring_activity(&recovery, &tracker, &reader, 10);
        let second_pass = async {
            reader.entered.notified().await;
            let second = post(&store, "ready", "during-probe", 11);
            reader.resume.notify_one();
            scheduler
                .run_pass_restoring_activity(&recovery, &tracker, &reader, 11)
                .await
                .unwrap();
            second
        };
        let (first_report, second) = tokio::join!(first_pass, second_pass);
        assert_eq!(first_report.unwrap().sent, 0);
        tracker.observe(
            &serde_json::from_value(serde_json::json!({
                "type":"session_status", "sessionID":"session", "status":{"state":"idle"}
            }))
            .unwrap(),
            12,
        );
        assert_eq!(
            scheduler
                .run_pass_restoring_activity(&recovery, &tracker, &FailedReader, 12)
                .await
                .unwrap()
                .sent,
            1
        );
        for id in [first, second] {
            assert_eq!(
                store.inbox_get(&id).unwrap().unwrap().state,
                cortexkit_role_agent_inbox::read::ItemState::InFlight
            );
        }
    }

    #[test]
    fn pass_reuses_selection_readiness_and_logs_only_changed_item_holds() {
        use std::sync::atomic::Ordering::SeqCst;
        let readiness = Arc::new(CountingReadiness {
            calls: Default::default(),
            held: true.into(),
        });
        let (store, scheduler) = perf_fixture(readiness.clone());
        let held = post(&store, "held", "held", 1);
        let ready = post(&store, "ready", "ready", 1);
        assert_eq!(scheduler.run_pass(10).unwrap().sent, 1);
        assert_eq!(
            readiness.calls.load(SeqCst),
            2,
            "logging must not reevaluate readiness"
        );
        assert_eq!(
            store.inbox_get(&held).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::Pending
        );
        assert_eq!(
            store.inbox_get(&ready).unwrap().unwrap().state,
            cortexkit_role_agent_inbox::read::ItemState::InFlight
        );
        let attempt_id = store
            .inbox_get(&ready)
            .unwrap()
            .unwrap()
            .attempt_id
            .unwrap();
        store
            .inbox_receipt(
                &attempt_id,
                &prefrontal_core_store::inbox::ReceiptOutcome::Landed,
                10,
            )
            .unwrap();
        let item = store.inbox_get(&held).unwrap().unwrap();
        assert!(!scheduler.hold_logs.log_item(&item, "family_not_ready"));
        assert!(scheduler.hold_logs.log_item(&item, "head_dnd"));
        assert!(!scheduler.hold_logs.log_item(&item, "head_dnd"));
        assert!(!scheduler.hold_logs.log_item(&item, "family_not_ready"));
        let next = post(&store, "held", "new-item", 11);
        assert_eq!(scheduler.run_pass(11).unwrap().sent, 0);
        assert!(scheduler
            .hold_logs
            .items
            .lock()
            .unwrap()
            .contains_key(&next));
        readiness.held.store(false, SeqCst);
        assert_eq!(scheduler.run_pass(12).unwrap().sent, 1);
        assert!(
            scheduler.hold_logs.items.lock().unwrap().is_empty(),
            "delivered holds must be forgotten"
        );
    }

    #[test]
    fn hold_logs_follow_reason_changes_not_passes() {
        let logs = super::HoldLogs::default();
        let head = prefrontal_core_store::inbox::InboxTarget::Head("head".into());
        assert!(logs.log(&head, "activity_unknown: host read failed"));
        assert!(!logs.log(&head, "activity_unknown: host read failed"));
        assert!(logs.log(&head, "NotSent"));
        assert!(!logs.log(&head, "NotSent"));
        assert!(logs.log(&head, "activity_unknown: host read failed"));
        assert!(logs.log(
            &prefrontal_core_store::inbox::InboxTarget::Head("other".into()),
            "NoResidence"
        ));
        assert!(super::HoldLogs::default().log(&head, "activity_unknown: host read failed"));
    }

    #[test]
    fn pending_item_hold_logs_once_per_item_and_reason() {
        let captured = crate::log_capture::LogCapture::default();
        let _subscriber = tracing::subscriber::set_default(captured.clone());
        let (store, _) = perf_fixture(Arc::new(super::NoFamilyRules));
        let id = post(&store, "flow_digest", "held", 1);
        let item = store.inbox_get(&id).unwrap().unwrap();
        let logs = super::HoldLogs::default();
        for reason in [
            "NothingReady",
            "NothingReady",
            "NoAdapter",
            "NoAdapter",
            "NothingReady",
        ] {
            logs.log_item(&item, reason);
        }
        let entries: Vec<_> = captured
            .entries()
            .into_iter()
            .filter(|(_, line)| line.contains("inbox scheduler holding pending item"))
            .collect();
        assert_eq!(entries.len(), 2, "{entries:?}");
        assert_eq!(entries[0].0, tracing::Level::DEBUG);
        assert!(entries[0].1.contains("NothingReady"));
        assert_eq!(entries[1].0, tracing::Level::WARN);
        assert!(entries[1].1.contains("NoAdapter"));
    }

    use super::*;
    use cortexkit_role_agent_inbox::post::{Content, Notice};
    use prefrontal_core_store::inbox::InboxContext;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    struct BusyObserver {
        boot: String,
        seq: i64,
    }

    #[test]
    fn outage_preview_uses_busy_admission_without_recording_a_claim_or_hold() {
        let (store, _) = perf_fixture(Arc::new(NoFamilyRules));
        let item = post(&store, "fixture", "old", 0);
        let scheduler = InboxScheduler::new(
            store.clone(),
            Arc::new(BusyObserver {
                boot: "fixture".into(),
                seq: 1,
            }),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        );
        assert!(matches!(
            scheduler
                .preview_target(&InboxTarget::Head("head".into()), 900000)
                .unwrap(),
            Err(NoClaim::NotSent)
        ));
        let row = store
            .diagnostics_stranded_inbox(900000, 900000)
            .unwrap()
            .into_iter()
            .find(|row| row.item_id == item)
            .unwrap();
        assert_eq!(row.claim_block_kind, None);
        assert_eq!(
            store
                .inbox_pending_items(&InboxTarget::Head("head".into()))
                .unwrap()
                .len(),
            1
        );
    }

    impl InboxObserver for BusyObserver {
        fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
            Some(TargetActivity {
                idle: false,
                boot_id: self.boot.clone(),
                sequence: self.seq,
                capabilities: Value::Object(Default::default()),
            })
        }
    }

    struct StubAdapter;

    /// Store connections one idle owner step takes: a steady scheduler pass
    /// over N pending wake items on a busy head, plus the deadline walk.
    async fn idle_step_store_calls(items: usize) -> usize {
        let (store, _) = perf_fixture(Arc::new(NoFamilyRules));
        let scheduler = InboxScheduler::new(
            store.clone(),
            Arc::new(BusyObserver {
                boot: "fixture".into(),
                seq: 1,
            }),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, "opencode", Arc::new(StubAdapter));
        for index in 0..items {
            post(&store, "fixture", &format!("idle-{index}"), 1);
        }
        let recovery = crate::inbox::activity::ActivityRecovery::default();
        let tracker = crate::session_activity::SessionActivityTracker::default();
        let reader = CountingActivityReader(Default::default());
        let step = |now| {
            let scheduler = &scheduler;
            let recovery = &recovery;
            let tracker = &tracker;
            let reader = &reader;
            async move {
                let report = scheduler
                    .run_pass_restoring_activity(recovery, tracker, reader, now)
                    .await
                    .unwrap();
                // Like the inbox owner, walk the deadlines again only when the pass did not.
                if report.next_due.is_none() {
                    for deadline in scheduler.next_actions_with_activity(recovery, tracker, now) {
                        deadline.unwrap();
                    }
                }
            }
        };
        // The first pass learns the head is busy and writes the claim blocks
        // that mark its items as waiting for that turn; later passes only read.
        step(10).await;
        let before = store.connection_access_call_count();
        step(2_600).await;
        store.connection_access_call_count() - before
    }

    /// Before per-target DND reads, per-pass probe memos and the in-pass
    /// deadline walk, each pending item cost five store connections per step.
    #[tokio::test]
    async fn idle_pass_store_calls_grow_by_at_most_two_per_item() {
        let few = idle_step_store_calls(10).await;
        let many = idle_step_store_calls(40).await;
        println!("items=10 store_calls={few} items=40 store_calls={many}");
        assert!(many - few <= 2 * 30, "10 items: {few}, 40 items: {many}");
    }

    impl InboxAdapter for StubAdapter {
        fn wire_request(&self, _: &InboxAttempt, _: &[u8]) -> Value {
            Value::Null
        }

        fn send(&self, _: &InboxAttempt) {}
    }

    #[test]
    fn inert_account_rows_do_not_wake_arm_deadlines_or_report_holds() {
        use cortexkit_role_agent_inbox::read::ItemState;
        use prefrontal_core_store::inbox::account_continuation::FAMILY;
        let (store, _) = perf_fixture(Arc::new(NoFamilyRules));
        let target = InboxTarget::Head("head".into());
        store
            .register_inbox_test_head("head", "pi", "session")
            .unwrap();
        let scheduler = InboxScheduler::new(
            store.clone(),
            Arc::new(BusyObserver {
                boot: "fixture".into(),
                seq: 1,
            }),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, "pi", Arc::new(StubAdapter));

        let mut future = Notice::new(
            "account-wait:session:future",
            Content::text("Future"),
            Attention::Wake,
        );
        future.deliver_after_ms = Some(5_000);
        let mut expired = Notice::new(
            "account-wait:session:expired",
            Content::text("Expired"),
            Attention::Wake,
        );
        expired.expires_at_ms = Some(15);
        let mut stale = Vec::new();
        for notice in [
            future,
            expired,
            Notice::new(
                "account-wait:session:due",
                Content::text("Due"),
                Attention::Wake,
            ),
        ] {
            stale.push(
                store
                    .inbox_insert(
                        &InboxContext::core(FAMILY, Attention::Wake),
                        &target,
                        &notice,
                        &[],
                        10,
                    )
                    .unwrap()
                    .unwrap()
                    .item_id
                    .unwrap(),
            );
        }
        assert_eq!(scheduler.next_action_at(12).unwrap(), None);
        assert_eq!(
            store.inbox_head_wake_sequences("head").unwrap(),
            (None, None)
        );
        let report = scheduler.run_pass(20).unwrap();
        assert_eq!((report.claimed, report.sent, report.swept), (0, 0, 0));
        assert!(scheduler.hold_logs.items.lock().unwrap().is_empty());

        let peer = post(&store, "fixture", "real-peer", 20);
        let Some(DeliveryOutcome::Sent { .. }) = scheduler.on_user_input(&target, 21).unwrap()
        else {
            panic!("the ordinary peer must still deliver on UserInput");
        };
        assert_eq!(
            store.inbox_get(&peer).unwrap().unwrap().state,
            ItemState::InFlight
        );
        for id in stale {
            let item = store.inbox_get(&id).unwrap().unwrap();
            assert_eq!(item.state, ItemState::Pending);
            assert!(item.attempt_id.is_none());
        }
    }

    #[test]
    fn move_hold_stops_scheduler_wake_ride_and_user_input_then_delivers_after_clear() {
        use cortexkit_role_agent_inbox::read::ItemState;
        use prefrontal_core_store::inbox::{DndLayerKey, ReceiptOutcome};
        for (attention, user_input, trigger) in [
            (Attention::Wake, false, ClaimTrigger::Wake),
            (Attention::Ride, false, ClaimTrigger::Ride),
            (Attention::Wake, true, ClaimTrigger::UserInput),
        ] {
            let dir = ScratchDir::new("scheduler-move-hold");
            let store = Arc::new(
                open_migrated_for_tests(&dev_descriptor(
                    "scheduler-move-hold",
                    dir.join("store.db").to_string_lossy(),
                ))
                .unwrap(),
            );
            store
                .register_inbox_test_head("head", "pi", "session")
                .unwrap();
            let target = InboxTarget::Head("head".into());
            let mut ids = Vec::new();
            for family in [
                "worker_completion",
                "sidekick_answer",
                "ask_wake",
                "move_exempt",
            ] {
                ids.push(
                    store
                        .inbox_insert(
                            &InboxContext::core(family, Attention::Wake)
                                .with_source(serde_json::json!({}), family == "move_exempt"),
                            &target,
                            &Notice::new(family, Content::text(family), attention),
                            &[],
                            100,
                        )
                        .unwrap()
                        .unwrap()
                        .item_id
                        .unwrap(),
                );
            }
            crate::inbox::phone::dispatch(
                "dnd.set",
                serde_json::json!({
                    "scope":{"kind":"agent_move", "agent_id":"head"}, "until_ms":1_000,
                }),
                &store,
                true,
                101,
            )
            .unwrap();
            let scheduler = InboxScheduler::new(
                Arc::clone(&store),
                Arc::new(BusyObserver {
                    boot: "boot".into(),
                    seq: 1,
                }),
                Arc::new(crate::inbox::render::EmptyTemplateCatalog),
                Arc::new(NoFamilyRules),
            )
            .with_adapter(TargetKind::Head, "pi", Arc::new(StubAdapter));
            assert_eq!(
                scheduler.claim_target(&target, user_input, 200).unwrap(),
                Err(NoClaim::NothingReady)
            );
            assert_eq!(scheduler.run_pass(200).unwrap().sent, 0);
            assert!(store
                .diagnostics_stranded_inbox(200, 200)
                .unwrap()
                .is_empty());
            for id in &ids {
                assert_eq!(
                    store.inbox_get(id).unwrap().unwrap().state,
                    ItemState::Pending
                );
            }
            store
                .inbox_dnd_clear(&DndLayerKey::MoveHold("head".into()), 201)
                .unwrap();
            let pending = scheduler
                .claim_target(&target, user_input, 202)
                .unwrap()
                .unwrap();
            assert_eq!(pending.claimed.attempt.trigger, trigger);
            assert_eq!(pending.claimed.items.len(), 4);
            let DeliveryOutcome::Sent { attempt_id } = scheduler.deliver(pending, 202).unwrap()
            else {
                panic!("cleared items must reach the adapter");
            };
            store
                .inbox_receipt(&attempt_id, &ReceiptOutcome::Landed, 203)
                .unwrap();
            for id in &ids {
                assert_eq!(
                    store.inbox_get(id).unwrap().unwrap().state,
                    ItemState::Landed
                );
            }
        }
    }

    #[test]
    fn move_hold_scheduler_commits_expiry_at_the_deadline() {
        use prefrontal_core_store::inbox::DndLayerKey;
        let dir = ScratchDir::new("scheduler-move-expiry");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "scheduler-move-expiry",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        store
            .register_inbox_test_head("head", "opencode", "session")
            .unwrap();
        let target = InboxTarget::Head("head".into());
        store
            .inbox_insert(
                &InboxContext::core("sidekick_answer", Attention::Wake),
                &target,
                &Notice::new("answer", Content::text("answer"), Attention::Wake),
                &[],
                100,
            )
            .unwrap()
            .unwrap();
        store
            .inbox_dnd_set(&DndLayerKey::MoveHold("head".into()), 1_000, 101)
            .unwrap()
            .unwrap();
        let scheduler = InboxScheduler::new(
            Arc::clone(&store),
            Arc::new(IdleObserver),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, "opencode", Arc::new(StubAdapter));
        assert_eq!(
            scheduler.claim_target(&target, false, 999).unwrap(),
            Err(NoClaim::NothingReady)
        );
        let expired = scheduler.claim_target(&target, false, 1_000).unwrap();
        assert!(expired.is_ok(), "{expired:?}");
        assert!(store.inbox_dnd_layers().unwrap().is_empty());
    }

    /// A head in a turn leaves a busy block behind, so the stranded check can
    /// tell the wait from a strand instead of waking anyone.
    #[test]
    fn a_busy_head_leaves_a_busy_block_instead_of_a_strand() {
        let dir = ScratchDir::new("scheduler-busy-note");
        let descriptor = dev_descriptor(
            "scheduler-busy-note",
            dir.join("store.db").to_string_lossy(),
        );
        let store = Arc::new(
            open_migrated_for_tests(&descriptor)
                .expect("open a migrated store")
                .with_test_scratch(dir),
        );
        store
            .register_inbox_test_head("agent_busy", "opencode", "ses_busy")
            .unwrap();
        let now = 20_000_000;
        let busy_since = now - 60_000;
        let item_id = store
            .inbox_insert(
                &InboxContext::core("busy_test", Attention::Wake),
                &InboxTarget::Head("agent_busy".into()),
                &Notice::new(
                    "busy-key",
                    Content::text("held by the turn"),
                    Attention::Wake,
                ),
                &[],
                now - 30_000,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        let scheduler = InboxScheduler::new(
            Arc::clone(&store),
            Arc::new(BusyObserver {
                boot: "boot-1".into(),
                seq: busy_since,
            }),
            Arc::new(crate::inbox::render::EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, "opencode", Arc::new(StubAdapter));
        let outcome = scheduler
            .claim_target(&InboxTarget::Head("agent_busy".into()), false, now)
            .unwrap();
        assert_eq!(outcome, Err(NoClaim::NotSent));
        let rows = store.diagnostics_stranded_inbox(now, now).unwrap();
        let row = rows
            .iter()
            .find(|row| row.item_id == item_id)
            .expect("the waiting item reads back");
        assert_eq!(row.claim_block_kind.as_deref(), Some("busy"));
        assert_eq!(row.claim_block_activity_seq, Some(busy_since));
    }

    struct IdleObserver;

    impl InboxObserver for IdleObserver {
        fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
            Some(TargetActivity {
                idle: true,
                boot_id: "boot-1".into(),
                sequence: 2,
                capabilities: Value::Object(Default::default()),
            })
        }
    }

    /// A busy-noted owner notice claims at the first idle reading: the idle
    /// reading ends the busy wait instead of stranding a real producer item
    /// behind a turn that already ended.
    #[test]
    fn busy_noted_owner_notice_claims_at_the_first_idle_reading() {
        let dir = ScratchDir::new("scheduler-busy-owner");
        let descriptor = dev_descriptor(
            "scheduler-busy-owner",
            dir.join("store.db").to_string_lossy(),
        );
        let store = Arc::new(
            open_migrated_for_tests(&descriptor)
                .expect("open a migrated store")
                .with_test_scratch(dir),
        );
        store
            .register_inbox_test_head("agent_cond", "opencode", "ses_cond")
            .unwrap();
        let now = 20_000_000;
        let item_id = match store
            .insert_owner_direct_notice_for_session(
                "ses_cond",
                "owner-1".into(),
                "Watch installed.".into(),
                "flow watch".into(),
                serde_json::json!({}),
                now - 30_000,
            )
            .unwrap()
        {
            prefrontal_core_store::inbox::CoreNoticeOutcome::Inserted { item_id, .. } => item_id,
            other => panic!("a new owner notice files: {other:?}"),
        };
        let adapters = |observer: Arc<dyn InboxObserver>| {
            InboxScheduler::new(
                Arc::clone(&store),
                observer,
                Arc::new(crate::inbox::render::EmptyTemplateCatalog),
                Arc::new(NoFamilyRules),
            )
            .with_adapter(TargetKind::Head, "opencode", Arc::new(StubAdapter))
        };
        let busy = adapters(Arc::new(BusyObserver {
            boot: "boot-1".into(),
            seq: now - 60_000,
        }));
        assert_eq!(
            busy.claim_target(&InboxTarget::Head("agent_cond".into()), false, now)
                .unwrap(),
            Err(NoClaim::NotSent)
        );
        let waiting = store.inbox_get(&item_id).unwrap().expect("item filed");
        assert_eq!(
            waiting.state,
            cortexkit_role_agent_inbox::read::ItemState::Pending
        );
        assert_eq!(waiting.attempt_id, None);
        let idle = adapters(Arc::new(IdleObserver));
        let outcome = idle
            .claim_target(&InboxTarget::Head("agent_cond".into()), false, now + 1)
            .unwrap();
        assert!(outcome.is_ok(), "idle reading ends the busy wait");
        let claimed = store.inbox_get(&item_id).unwrap().expect("item filed");
        assert_eq!(
            claimed.state,
            cortexkit_role_agent_inbox::read::ItemState::InFlight
        );
        assert!(claimed.attempt_id.is_some(), "exactly one attempt takes it");
    }
}
