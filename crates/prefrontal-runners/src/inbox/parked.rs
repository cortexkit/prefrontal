use std::collections::{HashMap, HashSet};
use std::sync::{atomic::Ordering, Mutex};

use prefrontal_core_store::{change_feed::InboxMarks, inbox::InboxTarget, AlfonsoCoreStore};
use tokio::sync::MutexGuard;

use super::scheduler::{CompletedPass, HoldLogs, SchedulerState};
use crate::session_activity::{SessionActivity, SessionActivityTracker};

const MAX_PARKED_MS: i64 = 60_000;

#[derive(Clone, Copy)]
pub(super) enum VisitReason {
    NeverParked,
    Named,
    Everybody,
    Deadline,
    SafetyNet,
}

pub(super) enum Reconsider<'a> {
    Parked(&'a Parked),
    Visit(VisitReason),
}

#[derive(Default, Debug)]
pub struct InboxParkingMetrics {
    pub passes: u64,
    pub pending: u64,
    pub never_parked: u64,
    pub named: u64,
    pub everybody: u64,
    pub deadline: u64,
    pub safety_net: u64,
    pub missed_wakes: u64,
}

impl InboxParkingMetrics {
    pub fn visited(&self) -> u64 {
        self.never_parked + self.named + self.everybody + self.deadline + self.safety_net
    }

    fn add(&mut self, pass: Self) {
        self.passes += pass.passes;
        self.pending += pass.pending;
        self.never_parked += pass.never_parked;
        self.named += pass.named;
        self.everybody += pass.everybody;
        self.deadline += pass.deadline;
        self.safety_net += pass.safety_net;
        self.missed_wakes += pass.missed_wakes;
    }
}

pub(super) struct Parked {
    due: Option<i64>,
    pub dnd_expiry: Option<i64>,
    parked_at: i64,
    session: String,
    activity: Option<(SessionActivity, i64)>,
    pub items: HashSet<String>,
    pub clock_sensitive: bool,
}

impl Parked {
    pub fn new(session: &str, tracker: &SessionActivityTracker, now: i64) -> Self {
        Self {
            due: None,
            dnd_expiry: None,
            parked_at: now,
            session: session.to_owned(),
            activity: tracker.get(session),
            items: HashSet::new(),
            clock_sensitive: false,
        }
    }

    pub fn clock_sensitive(&self, through: i64) -> bool {
        self.clock_sensitive
            || self
                .due
                .into_iter()
                .chain(self.dnd_expiry)
                .any(|at| at <= through)
            || self.parked_at.saturating_add(MAX_PARKED_MS) <= through
    }
}

#[derive(Default)]
pub(super) struct Parking {
    incarnation: String,
    heads: HashMap<String, Parked>,
    // A target is not safe to retain until its deadline walk succeeds.
    needs_deadline: HashSet<String>,
    invalidated: HashMap<String, VisitReason>,
    pub counts: InboxParkingMetrics,
    #[cfg(test)]
    disabled: bool,
}

impl Parking {
    pub fn enabled(&self) -> bool {
        #[cfg(test)]
        return !self.disabled;
        #[cfg(not(test))]
        true
    }

    #[cfg(test)]
    pub fn disable(&mut self) {
        self.disabled = true;
        self.heads.clear();
    }

    fn begin(&mut self, incarnation: &str, marks: InboxMarks) {
        debug_assert!(self.needs_deadline.is_empty());
        self.invalidated.clear();
        self.counts.passes = 1;
        if self.incarnation != incarnation || marks.everybody {
            self.invalidate_all();
            self.incarnation = incarnation.to_owned();
        } else {
            for name in marks.targets {
                if let Some(head) = name
                    .strip_prefix("head:")
                    .filter(|head| self.heads.remove(*head).is_some())
                {
                    self.invalidated.insert(head.to_owned(), VisitReason::Named);
                }
            }
        }
    }

    pub fn invalidate_all(&mut self) {
        self.invalidated.extend(
            self.heads
                .drain()
                .map(|(head, _)| (head, VisitReason::Everybody)),
        );
        self.needs_deadline.clear();
    }

    pub fn reconsider(
        &mut self,
        target: &InboxTarget,
        tracker: &SessionActivityTracker,
        now: i64,
    ) -> Reconsider<'_> {
        self.counts.pending += 1;
        let reason = match target {
            InboxTarget::Head(head) => {
                if let Some(parked) = self.heads.get(head) {
                    let reason = if tracker.get(&parked.session) != parked.activity {
                        VisitReason::Named
                    } else if now < parked.parked_at
                        || parked
                            .due
                            .into_iter()
                            .chain(parked.dnd_expiry)
                            .any(|at| at <= now)
                    {
                        VisitReason::Deadline
                    } else if now.saturating_sub(parked.parked_at) >= MAX_PARKED_MS {
                        VisitReason::SafetyNet
                    } else {
                        return Reconsider::Parked(&self.heads[head]);
                    };
                    self.heads.remove(head);
                    reason
                } else {
                    self.invalidated
                        .remove(head)
                        .unwrap_or(VisitReason::NeverParked)
                }
            }
            InboxTarget::Worker(_) => VisitReason::NeverParked,
        };
        *match reason {
            VisitReason::NeverParked => &mut self.counts.never_parked,
            VisitReason::Named => &mut self.counts.named,
            VisitReason::Everybody => &mut self.counts.everybody,
            VisitReason::Deadline => &mut self.counts.deadline,
            VisitReason::SafetyNet => &mut self.counts.safety_net,
        } += 1;
        Reconsider::Visit(reason)
    }

    pub fn park(&mut self, target: &InboxTarget, parked: Parked) {
        let InboxTarget::Head(head) = target else {
            return;
        };
        self.needs_deadline.insert(head.clone());
        self.heads.insert(head.clone(), parked);
    }

    pub fn deadline(&self, target: &InboxTarget, now: i64) -> Option<Option<i64>> {
        let InboxTarget::Head(head) = target else {
            return None;
        };
        let parked = self.heads.get(head)?;
        (!self.needs_deadline.contains(head) && parked.due.is_none_or(|at| at > now))
            .then_some(parked.due)
    }

    pub fn remember_deadline(&mut self, target: &InboxTarget, at: Option<i64>) {
        let InboxTarget::Head(head) = target else {
            return;
        };
        if self.needs_deadline.remove(head) {
            self.heads.get_mut(head).expect("newly parked head").due = at;
        }
    }

    pub fn retain(&mut self, targets: &[InboxTarget]) {
        let pending: HashSet<&str> = targets
            .iter()
            .filter_map(|target| match target {
                InboxTarget::Head(head) => Some(head.as_str()),
                InboxTarget::Worker(_) => None,
            })
            .collect();
        self.heads.retain(|head, _| pending.contains(head.as_str()));
        self.needs_deadline
            .retain(|head| self.heads.contains_key(head));
    }
}

#[derive(Default)]
pub(super) struct PassState {
    pub completed: Option<CompletedPass>,
    pub parking: Parking,
}

/// Keeps selection and its deadline calculation under one gate. A slow
/// runner receipt must wait outside it so another pass can deliver new work.
pub struct SharedSchedulerPass<'a> {
    pub(super) state: MutexGuard<'a, PassState>,
    pub(super) hold_logs: &'a HoldLogs,
    pub(super) has_marks: bool,
    metrics: &'a Mutex<InboxParkingMetrics>,
    successful: bool,
}

impl SchedulerState {
    pub async fn begin_pass(&self, store: &AlfonsoCoreStore) -> SharedSchedulerPass<'_> {
        let mut state = self.scheduler_pass.lock().await;
        if self.parking_invalidated.swap(false, Ordering::AcqRel) {
            *state = PassState::default();
        }
        let feed = store.change_feed();
        let marks = feed.take_inbox_marks();
        let has_marks = marks.everybody || !marks.targets.is_empty();
        state.parking.begin(feed.incarnation(), marks);
        SharedSchedulerPass {
            state,
            hold_logs: &self.hold_logs,
            has_marks,
            metrics: &self.parking_metrics,
            successful: false,
        }
    }

    pub fn take_parking_metrics(&self) -> InboxParkingMetrics {
        std::mem::take(
            &mut *self
                .parking_metrics
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        )
    }

    /// Outer recovery work may fail outside the selection lock. Invalidate the
    /// retained decisions even if that failure unwinds the surrounding pass.
    pub fn invalidate_parking(&self) {
        self.parking_invalidated.store(true, Ordering::Release);
        if let Ok(mut state) = self.scheduler_pass.try_lock() {
            *state = PassState::default();
        }
    }
}

impl SharedSchedulerPass<'_> {
    pub fn finish(mut self) {
        self.successful = self.state.parking.needs_deadline.is_empty();
    }
}

impl Drop for SharedSchedulerPass<'_> {
    fn drop(&mut self) {
        self.metrics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .add(std::mem::take(&mut self.state.parking.counts));
        if !self.successful {
            *self.state = PassState::default();
        }
    }
}

pub(super) struct Visit<'a> {
    pub tracker: &'a SessionActivityTracker,
    pub parked: Option<Parked>,
    pub reason: VisitReason,
    pub missed_wakes: &'a mut u64,
}

impl Visit<'_> {
    pub fn ready<'a>(&mut self, target: &InboxTarget, families: impl Iterator<Item = &'a str>) {
        if matches!(self.reason, VisitReason::SafetyNet) {
            let families: std::collections::BTreeSet<_> = families.collect();
            *self.missed_wakes += 1;
            tracing::warn!(
                ?target,
                ?families,
                "parked inbox target became ready without a wake"
            );
            #[cfg(test)]
            panic!("parked inbox target became ready without a wake: {target:?} {families:?}");
        }
    }
}
