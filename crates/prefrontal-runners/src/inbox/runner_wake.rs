//! Event-driven runner delivery. The periodic inbox pass remains the recovery
//! backstop; writes and runner boundaries need not wait for that cadence.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use prefrontal_core_store::change_feed::ChangeSubscription;
use prefrontal_core_store::inbox::{DndHold, InboxTarget};
use prefrontal_core_store::AlfonsoCoreStore;
use tokio::sync::Notify;

use super::scheduler::{DeliveryOutcome, InboxError, InboxScheduler, PassReport};

pub fn is_tool_boundary(kind: Option<&str>) -> bool {
    matches!(kind, Some("tool_started" | "tool_finished"))
}

/// A set, rather than a queue, keeps repeated tool/run events for one head in
/// one batch. The same notification also receives the store's committed writes.
#[derive(Default)]
pub struct RunnerInboxWakes {
    notify: Arc<Notify>,
    heads: Mutex<BTreeSet<String>>,
}

impl RunnerInboxWakes {
    pub fn kick(&self, head: &str) {
        self.heads
            .lock()
            .expect("runner inbox wakes poisoned")
            .insert(head.into());
        self.notify.notify_one();
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn kicked(&self) -> BTreeSet<String> {
        self.heads
            .lock()
            .expect("runner inbox wakes poisoned")
            .clone()
    }
}

pub struct RunnerInboxListener {
    store: Arc<AlfonsoCoreStore>,
    wakes: Arc<RunnerInboxWakes>,
    subscription: ChangeSubscription,
    attempted: Mutex<HashMap<String, PendingSnapshot>>,
}

#[derive(PartialEq, Eq)]
struct PendingSnapshot {
    newest_item: i64,
    newest_next_step: Option<i64>,
    activity: (Option<bool>, Option<i64>),
    residence_epoch: i64,
    move_held: bool,
    dnd: DndHold,
    plain_queue_held: bool,
}

impl RunnerInboxListener {
    pub fn new(store: Arc<AlfonsoCoreStore>, wakes: Arc<RunnerInboxWakes>) -> Self {
        let subscription = store.change_feed().subscribe(Some(&["inbox_item"]));
        let notify = Arc::clone(&wakes.notify);
        subscription.set_waker(Arc::new(move || notify.notify_one()));
        Self {
            store,
            wakes,
            subscription,
            attempted: Mutex::new(HashMap::new()),
        }
    }

    pub async fn next_targets(&self) -> Result<Vec<InboxTarget>, InboxError> {
        loop {
            self.wakes.notify.notified().await;
            // Let producers finishing in the same executor turn share a batch.
            // No timer is armed, so an idle inbox consumes no recurring work.
            tokio::task::yield_now().await;
            let explicit = std::mem::take(
                &mut *self
                    .wakes
                    .heads
                    .lock()
                    .expect("runner inbox wakes poisoned"),
            );
            // One read scope per resolution: each head's residence comes from
            // the store's revision-checked cache instead of a fresh query.
            let resolved = prefrontal_core_store::inbox::read_cache::with_inbox_pass_reads(
                &self.store,
                || self.resolve(&explicit),
            );
            let targets = match resolved {
                Ok(targets) => targets,
                Err(error) => {
                    // Keep the kicks for the next wake: a failed read must not
                    // turn a head's run or tool boundary into no delivery. No
                    // notify here, so a lasting store fault cannot spin.
                    self.wakes
                        .heads
                        .lock()
                        .expect("runner inbox wakes poisoned")
                        .extend(explicit);
                    return Err(error);
                }
            };
            if !targets.is_empty() {
                return Ok(targets);
            }
        }
    }

    /// The heads to drive now. Snapshots are remembered only once every head
    /// was read, so a read error part-way leaves no head marked as attempted.
    fn resolve(&self, explicit: &BTreeSet<String>) -> Result<Vec<InboxTarget>, InboxError> {
        let mut heads = explicit.clone();
        if self.subscription.take().is_some() {
            // The feed reports whole tables. Seek just the heads eligible to wake
            // without a boundary; explicit kicks still check their own head.
            heads.extend(self.store.inbox_pending_next_step_heads()?);
            self.attempted
                .lock()
                .expect("runner inbox attempts poisoned")
                .retain(|head, _| heads.contains(head));
        }
        let mut targets = Vec::new();
        let mut snapshots = Vec::new();
        let now = crate::clock::now_ms();
        for head in heads {
            let target = InboxTarget::Head(head.clone());
            let Some(residence) = self.store.inbox_target_residence(&target)? else {
                continue;
            };
            if residence.harness != super::runner_head::RUNNER_HEAD_ADAPTER {
                continue;
            }
            // This read is after residence just as it is for explicit kicks:
            // an urgent item might have left since feed-only discovery.
            let (newest_item, newest_next_step) = self.store.inbox_head_wake_sequences(&head)?;
            let Some(newest_item) = newest_item else {
                self.attempted
                    .lock()
                    .expect("runner inbox attempts poisoned")
                    .remove(&head);
                continue;
            };
            // Ordinary items wait for a boundary or recovery so a burst
            // doesn't start several runs before the first start event arrives.
            if !explicit.contains(&head) && newest_next_step.is_none() {
                continue;
            }
            let activity = self.store.runner_head_observation(&head).ok();
            let snapshot = PendingSnapshot {
                newest_item,
                newest_next_step,
                activity: (
                    activity.as_ref().and_then(|a| a.busy),
                    activity.and_then(|a| a.observed_at_ms),
                ),
                residence_epoch: residence.epoch,
                move_held: self.store.inbox_move_hold_active(&target)?,
                dnd: self.store.inbox_dnd_hold(&target)?,
                plain_queue_held: self.store.inbox_runner_head_queue_held(
                    &target,
                    residence.epoch,
                    now,
                )?,
            };
            if !explicit.contains(&head)
                && self
                    .attempted
                    .lock()
                    .expect("runner inbox attempts poisoned")
                    .get(&head)
                    == Some(&snapshot)
            {
                continue;
            }
            snapshots.push((head, snapshot));
            targets.push(target);
        }
        // Remember the inputs before driving. Claim/receipt writes can
        // trigger another wake check without changing these heads' eligibility.
        self.attempted
            .lock()
            .expect("runner inbox attempts poisoned")
            .extend(snapshots);
        Ok(targets)
    }

    #[cfg(feature = "test-support")]
    pub fn resolve_for_test(&self, head: &str) -> Result<Vec<InboxTarget>, InboxError> {
        self.resolve(&BTreeSet::from([head.into()]))
    }
}

/// Use the normal claimant and renderer, including safety holds and plain-queue
/// bundling, without unrelated worker setup, receipt RPCs or host activity probes
/// ahead of a runner claim. Those remain on the periodic recovery pass.
pub fn drive_targets(
    scheduler: &InboxScheduler,
    targets: &[InboxTarget],
    now_ms: i64,
) -> PassReport {
    let mut report = PassReport::default();
    for target in targets {
        let result = (|| {
            if !scheduler.has_claimable_target(target, now_ms)? {
                return Ok(());
            }
            let Ok(pending) = scheduler.claim_target(target, false, now_ms)? else {
                return Ok(());
            };
            report.claimed += 1;
            if matches!(
                scheduler.deliver(pending, now_ms)?,
                DeliveryOutcome::Sent { .. }
            ) {
                report.sent += 1;
            }
            Ok::<_, InboxError>(())
        })();
        if let Err(error) = result {
            tracing::warn!(?target, %error, "runner inbox event delivery failed");
        }
    }
    report
}

#[cfg(test)]
mod tests {
    #[test]
    fn tool_boundaries_wake_delivery_but_streamed_text_does_not() {
        for kind in ["tool_started", "tool_finished"] {
            assert!(super::is_tool_boundary(Some(kind)));
        }
        for kind in [
            "text_delta",
            "reasoning_delta",
            "message_started",
            "tool_output_delta",
        ] {
            assert!(!super::is_tool_boundary(Some(kind)));
        }
        assert!(!super::is_tool_boundary(None));
    }
}
