//! The release driver: after a head's do-not-disturb episode ends, delivers
//! what the episode held back as one release turn.
//!
//! The store creates the release record at the episode end (see the store's
//! `inbox::release`). A pass of this driver:
//! 1. commits the DND expiry writes that are due, so an episode that ends by
//!    expiry gets its record even when nothing else touches the head;
//! 2. for each open record, reads the head's residence and the module's
//!    reading of its activity, and holds the release during quiet hours, as
//!    any turn start is held;
//! 3. issues the release claim, which the store grants only with every layer
//!    inactive, the record unblocked and the head idle (or using a runner's
//!    queue, which also accepts work during a turn);
//! 4. renders the release within [`RELEASE_CAP_BYTES`], commits the bytes
//!    (re-rendering after `membership_changed`, so counts always match the
//!    committed members) and hands the attempt to the head's adapter.
//!
//! The release replaces the 16 KiB kept-set rule with its own layout. Every
//! member that renders is kept. `wake` members are tried in full in delivery
//! order; one that does not fit is only counted, and later ones are still
//! tried. Every rendered member not shown in full is counted (a member whose
//! rendering fails is neither shown nor counted), grouped by attested principal and
//! delegated source, in at most [`RELEASE_COUNT_LINES`] lines plus one line
//! for the remaining sources. The attempt stores each member's classification,
//! so a landing makes full members `landed` and counted ones
//! `landed(summary)`.

use std::collections::HashMap;
use std::sync::Arc;

use cortexkit_role_agent_inbox::neutralize;
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimedInbox, InboxAttempt, InboxItem,
    InboxRelease, InboxTarget, ReleaseClaim, ReleaseClaimReply, RenderedMember,
};
use prefrontal_core_store::wake_policy::WakeSourceKind;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::render::{self, PreparedItem, RenderMode, TemplateCatalog};
use super::runner_head::{self, RUNNER_HEAD_ADAPTER};
use super::scheduler::{
    module_boot_id, DeliveryOutcome, InboxAdapter, InboxError, InboxObserver, TargetActivity,
};

/// The whole release payload, wrapper included, never exceeds this.
pub const RELEASE_CAP_BYTES: usize = 8 * 1024;
/// Count lines naming one source each; further sources share one line.
pub const RELEASE_COUNT_LINES: usize = 16;
/// A source name in a count line is cut to this many bytes, so the count
/// block stays far below the cap whatever the senders are called.
pub const SOURCE_LABEL_MAX_BYTES: usize = 96;
/// The inbox-read pointer is cut to this many bytes.
pub const READ_POINTER_MAX_BYTES: usize = 256;

/// Cut `text` to at most `max` bytes on a character boundary, marking the cut.
fn cut(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let ellipsis = "…";
    let mut end = max.saturating_sub(ellipsis.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{ellipsis}", &text[..end])
}

/// The attested source a count line names: principal and delegated source,
/// both sender-supplied, so both neutralized. A flow is named as in its digests.
fn source_label(item: &InboxItem) -> String {
    if let Some(flow) = render::flow_label(item) {
        return cut(&flow, SOURCE_LABEL_MAX_BYTES);
    }
    cut(
        &format!(
            "{} via {}",
            neutralize(render::principal_label(&item.principal)),
            neutralize(&item.delegated_source)
        ),
        SOURCE_LABEL_MAX_BYTES,
    )
}

/// A counted member receives its existing count line, not an invented content summary.
pub(super) fn counted_excerpt<'a>(payload: &'a str, item: &InboxItem) -> Option<&'a str> {
    let suffix = format!(" from {}", source_label(item));
    payload
        .lines()
        .find(|line| line.starts_with("- ") && line.ends_with(&suffix))
        .or_else(|| {
            payload.lines().find(|line| {
                line.starts_with("- ")
                    && (line.ends_with(" other source") || line.ends_with(" other sources"))
            })
        })
}

fn plural(count: usize, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

/// A rendered release and the classification of its members.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReleaseRender {
    pub bytes: Vec<u8>,
    /// Members rendered in full, in delivery order.
    pub full: Vec<String>,
    /// Members only counted, in delivery order.
    pub counted: Vec<String>,
}

/// The release header: what arrived, the count lines for every member not
/// rendered in full, and the pointer to where those can be read.
fn header(
    queued_before: usize,
    arrived_during: usize,
    full: usize,
    counted: &[&InboxItem],
    pointer: Option<&str>,
    move_hold_only: bool,
) -> String {
    let count = plural(arrived_during, "message", "messages");
    let mut lines = vec![if queued_before != 0 {
        let waiting = plural(queued_before, "message was", "messages were");
        let arrived = match (arrived_during, move_hold_only) {
            (0, _) => String::new(),
            (_, true) => format!("; {count} arrived meanwhile"),
            (_, false) => format!("; {count} arrived while it was on"),
        };
        if move_hold_only {
            format!("Delivery was on hold. {waiting} already waiting before it began{arrived}.")
        } else {
            format!("Do-not-disturb has ended. {waiting} already waiting when it began{arrived}.")
        }
    } else if move_hold_only {
        format!("Delivery was on hold. {count} arrived meanwhile.")
    } else {
        format!("Do-not-disturb has ended. {count} arrived while it was on.")
    }];
    if !counted.is_empty() {
        lines.push(if full == 0 {
            "Not shown in full:".to_owned()
        } else {
            format!("{full} shown in full below. Not shown in full:")
        });
        let mut groups: Vec<((&str, &str), &InboxItem, usize)> = Vec::new();
        for item in counted {
            let key = (item.principal.as_str(), item.delegated_source.as_str());
            match groups.iter_mut().find(|(k, _, _)| *k == key) {
                Some(group) => group.2 += 1,
                None => groups.push((key, item, 1)),
            }
        }
        for (_, item, count) in groups.iter().take(RELEASE_COUNT_LINES) {
            lines.push(format!(
                "- {} from {}",
                plural(*count, "message", "messages"),
                source_label(item)
            ));
        }
        if groups.len() > RELEASE_COUNT_LINES {
            let rest = &groups[RELEASE_COUNT_LINES..];
            let messages = rest.iter().map(|(_, _, count)| count).sum::<usize>();
            lines.push(format!(
                "- {} from {}",
                plural(messages, "message", "messages"),
                plural(rest.len(), "other source", "other sources")
            ));
        }
        if let Some(pointer) = pointer {
            lines.push(cut(pointer, READ_POINTER_MAX_BYTES));
        }
    }
    lines.join("\n")
}

/// Lay out a release. `members` are the committed members in delivery order;
/// `bodies` holds each member's full rendering, or `None` when it failed to
/// render (such a member is neither shown nor counted; the bytes commit
/// retires it as `undeliverable`, or as `obsolete` if it is no longer current).
/// The count lines and the unconfirmed `notice` line are always part of the
/// payload, and a supplied read `pointer` is added under the count lines when
/// any member is counted. Each `wake` member is added in full only if the whole
/// payload, all of these included, still fits in [`RELEASE_CAP_BYTES`].
pub fn render_release(
    members: &[InboxItem],
    bodies: &HashMap<String, Option<PreparedItem>>,
    notice: Option<&str>,
    pointer: Option<&str>,
    templates: &dyn TemplateCatalog,
) -> ReleaseRender {
    render_release_for_episode(members, bodies, notice, pointer, templates, None)
}

fn render_release_for_episode(
    members: &[InboxItem],
    bodies: &HashMap<String, Option<PreparedItem>>,
    notice: Option<&str>,
    pointer: Option<&str>,
    templates: &dyn TemplateCatalog,
    release: Option<&InboxRelease>,
) -> ReleaseRender {
    let rendered = members
        .iter()
        .filter_map(|item| {
            bodies
                .get(&item.item_id)
                .and_then(Option::as_ref)
                .map(|body| (item, body))
        })
        .collect::<Vec<_>>();
    let queued_before = release.map_or(0, |record| {
        rendered
            .iter()
            .filter(|(item, _)| item.created_at_ms < record.episode_start_ms)
            .count()
    });
    let compose = |full: &[usize]| -> Vec<u8> {
        let counted = rendered
            .iter()
            .enumerate()
            .filter(|(index, _)| !full.contains(index))
            .map(|(_, (item, _))| *item)
            .collect::<Vec<_>>();
        let prefix = header(
            queued_before,
            rendered.len() - queued_before,
            full.len(),
            &counted,
            pointer,
            release.is_some_and(|record| record.move_hold_only),
        );
        let parts = full
            .iter()
            .map(|index| rendered[*index].1)
            .collect::<Vec<_>>();
        let all = rendered.iter().map(|(_, body)| *body).collect::<Vec<_>>();
        render::assemble_delivery_with_summary(
            &parts,
            &all,
            RenderMode::Idle,
            templates,
            notice,
            Some(&prefix),
        )
    };
    let mut full = Vec::new();
    for (index, (item, _)) in rendered.iter().enumerate() {
        if item.notice.attention != Attention::Wake {
            continue;
        }
        let mut trial = full.clone();
        trial.push(index);
        if compose(&trial).len() <= RELEASE_CAP_BYTES {
            full = trial;
        }
    }
    let text = compose(&full);
    let (shown, counted): (Vec<_>, Vec<_>) = rendered
        .iter()
        .enumerate()
        .partition(|(index, _)| full.contains(index));
    ReleaseRender {
        bytes: text,
        full: shown
            .into_iter()
            .map(|(_, (item, _))| item.item_id.clone())
            .collect(),
        counted: counted
            .into_iter()
            .map(|(_, (item, _))| item.item_id.clone())
            .collect(),
    }
}

/// Quiet hours for a release, which starts a turn like any idle start.
pub trait ReleaseQuietHours: Send + Sync {
    /// Whether quiet hours hold the release of `members` to `head` now.
    fn readiness(
        &self,
        head: &str,
        members: &[InboxItem],
        now_ms: i64,
    ) -> Result<super::scheduler::Readiness, InboxError>;
}

/// No quiet hours: the release goes out as soon as the store grants it.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoQuietHours;

impl ReleaseQuietHours for NoQuietHours {
    fn readiness(
        &self,
        _: &str,
        _: &[InboxItem],
        _: i64,
    ) -> Result<super::scheduler::Readiness, InboxError> {
        Ok(super::scheduler::Readiness::Ready)
    }
}

/// Quiet hours from the head's wake policy: the release waits while the
/// quiet window of any member's wake source is open, unless that source's
/// policy breaks through. Members without a wake source impose none.
pub struct WakePolicyQuietHours {
    store: Arc<AlfonsoCoreStore>,
}

impl WakePolicyQuietHours {
    pub fn new(store: Arc<AlfonsoCoreStore>) -> Self {
        Self { store }
    }
}

impl ReleaseQuietHours for WakePolicyQuietHours {
    fn readiness(
        &self,
        head: &str,
        members: &[InboxItem],
        now_ms: i64,
    ) -> Result<super::scheduler::Readiness, InboxError> {
        use super::scheduler::Readiness;
        let Some(agent) = self.store.get_agent_row(head)? else {
            return Ok(Readiness::Ready);
        };
        let mut windows = Vec::new();
        for item in members {
            let Some(source) = item.source.get("wake_policy") else {
                continue;
            };
            let Some(kind) = source
                .get("source_kind")
                .and_then(Value::as_str)
                .and_then(WakeSourceKind::parse)
            else {
                continue;
            };
            let key = source
                .get("source_key")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let policy = crate::wake_external_events::effective_policy_for_agent(
                &self.store,
                &agent,
                kind,
                key,
            )?;
            if !policy.break_through.value.unwrap_or(false) {
                windows.extend(policy.quiet.value);
            }
        }
        let at = crate::wake_external_events::first_permitted_quiet_instant(&windows, now_ms);
        Ok(if at == now_ms {
            Readiness::Ready
        } else if at == i64::MAX {
            Readiness::NotReady
        } else {
            Readiness::NotReadyUntil(at)
        })
    }
}

/// Why a pass made no release claim for a record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoRelease {
    /// The head is not live.
    NoResidence,
    /// No head adapter is registered for the residence (a head resident on
    /// Broca has no release driver).
    NoAdapter,
    /// The module has not observed the head since it started.
    ActivityUnknown,
    QuietHours,
    QuietHoursUntil(i64),
    /// No member was left to deliver; the store closed the record.
    Closed,
    NotOpen,
    DndActive,
    /// The record's own block from an unsent release has not cleared.
    Blocked,
    /// The head is not idle.
    Busy,
    CoalescingUntil(i64),
    EpochMismatch,
    Unavailable,
}

/// Counts from one [`ReleaseDriver::run_pass`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReleasePassReport {
    pub claimed: usize,
    pub closed: usize,
    pub sent: usize,
    pub next_due_ms: Option<i64>,
    pub failures: usize,
}

pub struct ReleaseDriver {
    store: Arc<AlfonsoCoreStore>,
    observer: Arc<dyn InboxObserver>,
    templates: Arc<dyn TemplateCatalog>,
    quiet: Arc<dyn ReleaseQuietHours>,
    adapters: HashMap<String, Arc<dyn InboxAdapter>>,
    head_catalog: Option<Arc<crate::llm_runner_consumer::catalog_policy::CatalogPolicy>>,
    read_pointer: Option<String>,
}

impl ReleaseDriver {
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        observer: Arc<dyn InboxObserver>,
        templates: Arc<dyn TemplateCatalog>,
        quiet: Arc<dyn ReleaseQuietHours>,
    ) -> Self {
        Self {
            store,
            observer,
            templates,
            quiet,
            adapters: HashMap::new(),
            head_catalog: None,
            read_pointer: None,
        }
    }

    /// Register the head adapter for residences on `harness`.
    pub fn with_adapter(mut self, harness: &str, adapter: Arc<dyn InboxAdapter>) -> Self {
        self.adapters.insert(harness.to_owned(), adapter);
        self
    }

    pub fn with_head_catalog(
        mut self,
        policy: Option<Arc<crate::llm_runner_consumer::catalog_policy::CatalogPolicy>>,
    ) -> Self {
        self.head_catalog = policy;
        self
    }

    /// One pass: commit due expiry writes, then claim and deliver every open
    /// record the store grants. One record's failure does not stop the others.
    pub fn run_pass(&self, now_ms: i64) -> Result<ReleasePassReport, InboxError> {
        self.run_pass_evaluating_account_waits(now_ms)
            .map(|(report, _)| report)
    }

    pub fn run_pass_evaluating_account_waits(
        &self,
        now_ms: i64,
    ) -> Result<(ReleasePassReport, Vec<InboxRelease>), InboxError> {
        self.run_pass_evaluating_account_waits_where(now_ms, |_| true)
    }

    pub fn run_pass_evaluating_account_waits_where(
        &self,
        now_ms: i64,
        include: impl Fn(&str) -> bool,
    ) -> Result<(ReleasePassReport, Vec<InboxRelease>), InboxError> {
        self.store.inbox_dnd_commit_expiries(now_ms)?;
        let mut report = ReleasePassReport::default();
        let mut waiting = Vec::new();
        for record in self.store.inbox_open_releases()? {
            if !include(&record.agent_id) {
                continue;
            }
            let result: Result<Result<DeliveryOutcome, NoRelease>, InboxError> = (|| {
                let (request, wake) = match self.plan(&record, now_ms)? {
                    Ok(plan) => plan,
                    Err(reason) => return Ok(Err(reason)),
                };
                let target = InboxTarget::Head(record.agent_id.clone());
                if wake && self.store.inbox_account_wait(&target)?.is_some() {
                    if let Some(at) = record
                        .block
                        .as_ref()
                        .and_then(|block| block.retry_at_ms)
                        .filter(|at| *at > now_ms)
                    {
                        return Ok(Err(NoRelease::CoalescingUntil(at)));
                    }
                    if request.passes_block(&record) {
                        waiting.push(record.clone());
                    }
                    return Ok(Err(NoRelease::Blocked));
                }
                match self.claim_prepared(&request, None)? {
                    Ok(claimed) => self.deliver(claimed, now_ms).map(Ok),
                    Err(reason) => Ok(Err(reason)),
                }
            })();
            match result {
                Ok(Ok(outcome)) => {
                    report.claimed += 1;
                    report.sent += usize::from(matches!(outcome, DeliveryOutcome::Sent { .. }));
                }
                Ok(Err(NoRelease::Closed)) => report.closed += 1,
                Ok(Err(NoRelease::QuietHoursUntil(at) | NoRelease::CoalescingUntil(at))) => {
                    report.next_due_ms = report.next_due_ms.into_iter().chain(Some(at)).min();
                }
                Ok(Err(_)) => {}
                Err(error) => {
                    // An open release is retried on every pass until its cause is
                    // fixed; write that once per window.
                    report.failures += 1;
                    if let Some(held_back) = crate::log_throttle::admit(
                        "inbox.release",
                        &format!("{} {error}", record.release_id),
                    ) {
                        tracing::error!(release_id = %record.release_id, %error, held_back, "inbox release failed");
                    }
                }
            }
        }
        Ok((report, waiting))
    }

    /// Ask the store for the release claim of one open record.
    pub fn claim(
        &self,
        record: &InboxRelease,
        now_ms: i64,
    ) -> Result<Result<ClaimedInbox, NoRelease>, InboxError> {
        self.claim_with_check(record, now_ms, None)
    }

    pub(super) fn claim_with_check(
        &self,
        record: &InboxRelease,
        now_ms: i64,
        checked: Option<&prefrontal_core_store::inbox::account_gate::AccountCheckSnapshot>,
    ) -> Result<Result<ClaimedInbox, NoRelease>, InboxError> {
        match self.plan(record, now_ms)? {
            Ok((request, _)) => self.claim_prepared(&request, checked),
            Err(reason) => Ok(Err(reason)),
        }
    }

    fn plan(
        &self,
        record: &InboxRelease,
        now_ms: i64,
    ) -> Result<Result<(ReleaseClaim, bool), NoRelease>, InboxError> {
        let Some(members) = self.store.inbox_release_preflight(record, now_ms)? else {
            return Ok(Err(NoRelease::Closed));
        };
        let target = InboxTarget::Head(record.agent_id.clone());
        let Some(residence) = self.store.inbox_target_residence(&target)? else {
            return Ok(Err(NoRelease::NoResidence));
        };
        if !self.adapters.contains_key(&residence.harness) {
            return Ok(Err(NoRelease::NoAdapter));
        }
        // Runner heads have no local activity observation. Their queue is safe
        // during a turn, and the release record justifies starting an idle head.
        let activity = if residence.harness == RUNNER_HEAD_ADAPTER {
            Some(TargetActivity {
                idle: false,
                boot_id: module_boot_id().to_owned(),
                sequence: 0,
                capabilities: Value::Object(Default::default()),
            })
        } else {
            self.observer.observe(&target, &residence)
        };
        let Some(activity) = activity else {
            return Ok(Err(NoRelease::ActivityUnknown));
        };
        match self.quiet.readiness(&record.agent_id, &members, now_ms)? {
            super::scheduler::Readiness::NotReadyUntil(at) => {
                return Ok(Err(NoRelease::QuietHoursUntil(at)))
            }
            state if state.is_not_ready() => return Ok(Err(NoRelease::QuietHours)),
            _ => {}
        }
        let request = ReleaseClaim {
            release_id: record.release_id.clone(),
            expected_residence_epoch: residence.epoch,
            observation: ActivityObservation {
                boot_id: activity.boot_id,
                sequence: activity.sequence,
                idle: activity.idle,
                capabilities: activity.capabilities,
            },
            now_ms,
        };
        let wake = members.iter().any(|item| {
            item.state == cortexkit_role_agent_inbox::read::ItemState::Pending
                && item.notice.attention == Attention::Wake
                && item
                    .notice
                    .expires_at_ms
                    .is_none_or(|at| i128::from(at) > i128::from(now_ms))
        });
        Ok(Ok((request, wake)))
    }

    fn claim_prepared(
        &self,
        request: &ReleaseClaim,
        checked: Option<&prefrontal_core_store::inbox::account_gate::AccountCheckSnapshot>,
    ) -> Result<Result<ClaimedInbox, NoRelease>, InboxError> {
        let reply = if self.head_catalog.is_some() {
            self.store
                .inbox_release_claim_with_head_catalog(request, checked)?
        } else {
            self.store
                .inbox_release_claim_with_account_check(request, checked)?
        };
        Ok(match reply {
            ReleaseClaimReply::Claimed(claimed) => Ok(claimed),
            ReleaseClaimReply::Closed => Err(NoRelease::Closed),
            ReleaseClaimReply::NotOpen => Err(NoRelease::NotOpen),
            ReleaseClaimReply::DndActive => Err(NoRelease::DndActive),
            ReleaseClaimReply::Blocked => Err(NoRelease::Blocked),
            ReleaseClaimReply::Busy => Err(NoRelease::Busy),
            ReleaseClaimReply::CoalescingUntil(at) => Err(NoRelease::CoalescingUntil(at)),
            ReleaseClaimReply::EpochMismatch => Err(NoRelease::EpochMismatch),
            ReleaseClaimReply::Unavailable => Err(NoRelease::Unavailable),
        })
    }

    /// Re-evaluate the release lane after an awaited check, in its normal
    /// traversal order. The returned plan still needs a single atomic claim.
    pub(super) fn account_release_plan(
        &self,
        head: &str,
        required_release: Option<&str>,
        continuation_pending: bool,
        now: i64,
    ) -> Result<Option<ReleaseClaim>, InboxError> {
        if continuation_pending && required_release.is_none() {
            return Ok(None);
        }
        for record in self.store.inbox_open_releases_for(head)? {
            if required_release.is_some_and(|id| id != record.release_id) {
                continue;
            }
            if let Ok((plan, true)) = self.plan(&record, now)? {
                if plan.passes_block(&record) {
                    return Ok(Some(plan));
                }
            }
        }
        Ok(None)
    }

    pub(super) fn claim_account_release(
        &self,
        plan: &ReleaseClaim,
        snapshot: &prefrontal_core_store::inbox::account_gate::AccountCheckSnapshot,
    ) -> Result<Result<ClaimedInbox, NoRelease>, InboxError> {
        self.claim_prepared(plan, Some(snapshot))
    }

    /// Render the claimed release and commit its bytes. Returns the attempt,
    /// now `ready`, or how it ended without bytes: abandoned when no member
    /// remained, refused when the attempt was abandoned elsewhere first.
    pub fn commit(
        &self,
        claimed: ClaimedInbox,
        now_ms: i64,
    ) -> Result<Result<InboxAttempt, DeliveryOutcome>, InboxError> {
        let attempt = claimed.attempt;
        let required = claimed.required_account_continuation.as_deref();
        let Some(adapter) = self.adapters.get(&attempt.adapter).cloned() else {
            return Ok(Err(
                if self.store.inbox_abandon(&attempt.attempt_id, now_ms)? {
                    DeliveryOutcome::Abandoned
                } else {
                    DeliveryOutcome::Refused
                },
            ));
        };
        let notice = render::notice_line(
            &self
                .store
                .inbox_unnamed_unconfirmed(&attempt.target, render::NOTICE_LINE_MAX_NAMES)?,
            &attempt.target,
        );
        let bodies = render::prepare_items(
            &self.store,
            &claimed.items,
            &claimed.folds,
            RenderMode::Idle,
            self.templates.as_ref(),
        )?;
        let mut members = claimed.items;
        let release = self
            .store
            .inbox_release_of_attempt(&attempt.attempt_id)?
            .map(|id| self.store.inbox_release(&id))
            .transpose()?
            .flatten();
        loop {
            let layout = render_release_for_episode(
                &members,
                &bodies,
                notice.as_ref().map(|line| line.text.as_str()),
                self.read_pointer.as_deref(),
                self.templates.as_ref(),
                release.as_ref(),
            );
            let layout = if required.is_some() && !layout.counted.is_empty() {
                let kept = members
                    .iter()
                    .filter(|item| layout.full.contains(&item.item_id))
                    .cloned()
                    .collect::<Vec<_>>();
                render_release_for_episode(
                    &kept,
                    &bodies,
                    notice.as_ref().map(|line| line.text.as_str()),
                    self.read_pointer.as_deref(),
                    self.templates.as_ref(),
                    release.as_ref(),
                )
            } else {
                layout
            };
            let mut wire_request = adapter.wire_request(&attempt, &layout.bytes);
            if attempt.adapter == RUNNER_HEAD_ADAPTER {
                runner_head::mark_inbox_delivery(
                    &mut wire_request,
                    members
                        .iter()
                        .filter(|item| bodies[&item.item_id].is_some()),
                    layout.counted.is_empty(),
                    attempt.created_at_ms,
                );
                if required.is_some() {
                    runner_head::mark_account_continuation_delivery(&mut wire_request);
                }
            }
            let request = BytesCommit {
                attempt_id: attempt.attempt_id.clone(),
                members: members
                    .iter()
                    .map(|item| {
                        let failed = bodies[&item.item_id].is_none();
                        RenderedMember {
                            item_id: item.item_id.clone(),
                            kept: !failed
                                && (required.is_none() || layout.full.contains(&item.item_id)),
                            render_failed: failed,
                            counted_only: layout.counted.contains(&item.item_id),
                        }
                    })
                    .collect(),
                bytes_hash: format!("{:x}", Sha256::digest(&layout.bytes)),
                wire_request,
                bytes: layout.bytes,
                named_unconfirmed: notice
                    .as_ref()
                    .map(|line| line.named.clone())
                    .unwrap_or_default(),
                ride_only_ids: Vec::new(),
                now_ms,
            };
            let wake = super::wake::freeze(
                &self.store,
                &attempt,
                &request,
                &members,
                &bodies,
                &claimed.folds,
            );
            match self
                .store
                .inbox_commit_bytes_requiring(&request, wake.as_deref(), required)?
            {
                BytesReply::Ready => break,
                BytesReply::MembershipChanged(remaining) => {
                    members.retain(|item| remaining.contains(&item.item_id));
                }
                BytesReply::Abandoned => return Ok(Err(DeliveryOutcome::Abandoned)),
                BytesReply::Refused => return Ok(Err(DeliveryOutcome::Refused)),
            }
        }
        let Some(ready) = self.store.inbox_attempt(&attempt.attempt_id)? else {
            return Err(InboxError(format!(
                "attempt {} vanished after its bytes commit",
                attempt.attempt_id
            )));
        };
        Ok(Ok(ready))
    }

    /// Move a `ready` release attempt to `sending` and hand it to its adapter.
    /// An attempt abandoned in the meantime (a layer set, the sweep, recovery)
    /// fails the compare-and-set and makes no wire call.
    pub fn send(&self, attempt_id: &str, now_ms: i64) -> Result<DeliveryOutcome, InboxError> {
        self.send_with_check(attempt_id, now_ms, None)
    }

    fn send_with_check(
        &self,
        attempt_id: &str,
        now_ms: i64,
        checked: Option<&prefrontal_core_store::inbox::account_gate::AccountCheckSnapshot>,
    ) -> Result<DeliveryOutcome, InboxError> {
        let adapter = self
            .store
            .inbox_attempt(attempt_id)?
            .and_then(|attempt| self.adapters.get(&attempt.adapter).cloned());
        let Some(adapter) = adapter else {
            return Ok(if self.store.inbox_abandon(attempt_id, now_ms)? {
                DeliveryOutcome::Abandoned
            } else {
                DeliveryOutcome::Refused
            });
        };
        if !self
            .store
            .inbox_mark_sending_with_account_check(attempt_id, now_ms, checked)?
        {
            return Ok(DeliveryOutcome::Refused);
        }
        let Some(sending) = self.store.inbox_attempt(attempt_id)? else {
            return Err(InboxError(format!(
                "attempt {attempt_id} vanished after sending"
            )));
        };
        adapter.send(&sending);
        Ok(DeliveryOutcome::Sent {
            attempt_id: sending.attempt_id,
        })
    }

    /// Commit the release's bytes and send it.
    pub fn deliver(
        &self,
        claimed: ClaimedInbox,
        now_ms: i64,
    ) -> Result<DeliveryOutcome, InboxError> {
        let checked = claimed.checked_account_wait.clone();
        match self.commit(claimed, now_ms)? {
            Ok(ready) => self.send_with_check(&ready.attempt_id, now_ms, checked.as_ref()),
            Err(outcome) => Ok(outcome),
        }
    }
}
