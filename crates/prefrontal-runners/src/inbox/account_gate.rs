//! The inbox owner reads Routing without holding its pass lock, then competes
//! for the existing claim once using the wait that justified the read.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
};

use prefrontal_core_store::{
    inbox::{
        account_gate::{AccountCheckSnapshot, AccountWaitSnapshot, CheckedAttempt},
        ClaimReply, InboxRelease, InboxTarget, REFUSAL_RETRY_MS,
    },
    AlfonsoCoreStore,
};

use super::{
    account_check::{AccountPoolReader, PoolCheck},
    release::{NoRelease, ReleaseDriver},
    scheduler::{InboxError, InboxScheduler, NoClaim, SchedulerState},
};
use crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS;

/// Before the account's own reset, a block has to be gone for this long before a turn starts.
const BLOCK_GONE_CONFIRM_MS: i64 = 60_000;

pub type AccountGateClock = Arc<dyn Fn() -> i64 + Send + Sync>;
type Route = Option<(String, String)>;

pub struct AccountGate {
    reader: Arc<dyn AccountPoolReader>,
    clock: AccountGateClock,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    flights: HashSet<String>,
    history: HashMap<String, History>,
}

struct Candidate {
    head: String,
    snapshot: AccountCheckSnapshot,
}

#[derive(Clone)]
struct History {
    snapshot: AccountWaitSnapshot,
    unavailable: u32,
    /// Routing has reported a block for this wait.
    previous_blocked: bool,
    /// The last answer after that block was `NoProof`.
    block_gone: bool,
    /// Routing said that its supply changed, and has reported no block since.
    supply_changed: bool,
    at: i64,
    returned_at: i64,
    attempt: Option<String>,
}

impl History {
    fn new(snapshot: AccountWaitSnapshot, returned_at: i64) -> Self {
        Self {
            supply_changed: snapshot.supply_changed(),
            snapshot,
            unavailable: 0,
            previous_blocked: false,
            block_gone: false,
            at: returned_at,
            returned_at,
            attempt: None,
        }
    }

    fn negative(&mut self, answer: &PoolCheck, returned_at: i64) {
        let delay = match answer {
            PoolCheck::Unavailable => {
                let factor = 1_i64 << self.unavailable.min(30);
                self.unavailable = self.unavailable.saturating_add(1);
                REFUSAL_RETRY_MS
                    .saturating_mul(factor)
                    .min(ACCOUNT_WAIT_RECHECK_MS)
            }
            PoolCheck::Blocked { retry_after_secs } => {
                self.unavailable = 0;
                self.previous_blocked = true;
                self.block_gone = false;
                self.supply_changed = false;
                retry_after_secs.map_or(ACCOUNT_WAIT_RECHECK_MS, |secs| {
                    i64::try_from(secs.get().saturating_mul(1_000))
                        .unwrap_or(i64::MAX)
                        .min(ACCOUNT_WAIT_RECHECK_MS)
                })
            }
            PoolCheck::NoProof => unreachable!("NoProof is handled by hold_until_reset or a claim"),
        };
        self.returned_at = returned_at;
        self.at = returned_at
            .saturating_add(delay)
            .max(self.snapshot.due_at());
    }

    /// Whether `NoProof` leaves the head waiting before the account resets at `reset`. Routing also
    /// gives this answer for a login it doesn't manage and while it renews its readings, so it
    /// means that the account is free only after a block that Routing had proof of. It has to say
    /// so twice, unless it answers right after its own notice that the supply changed.
    fn hold_until_reset(&mut self, reset: i64, returned_at: i64) -> bool {
        if self.block_gone || (self.previous_blocked && self.supply_changed) {
            return false;
        }
        self.unavailable = 0;
        self.block_gone = self.previous_blocked;
        let delay = if self.block_gone {
            BLOCK_GONE_CONFIRM_MS
        } else {
            ACCOUNT_WAIT_RECHECK_MS
        };
        self.returned_at = returned_at;
        self.at = returned_at
            .saturating_add(delay)
            .min(reset)
            .max(self.snapshot.due_at());
        true
    }
}

/// Even a cancelled or panicking read must leave its heads eligible again.
struct Flight {
    gate: Arc<AccountGate>,
    store: Arc<AlfonsoCoreStore>,
    heads: Vec<String>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        let mut state = self
            .gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for head in &self.heads {
            state.flights.remove(head);
        }
        drop(state);
        for head in &self.heads {
            self.store
                .inbox_changed_for(&InboxTarget::Head(head.clone()));
        }
    }
}

impl SchedulerState {
    pub fn configure_account_gate(
        &self,
        store: &AlfonsoCoreStore,
        reader: Option<Arc<dyn AccountPoolReader>>,
        clock: AccountGateClock,
    ) {
        if let Some(reader) = reader {
            assert!(
                self.account_gate
                    .set(Arc::new(AccountGate {
                        reader,
                        clock,
                        state: Mutex::default(),
                    }))
                    .is_ok(),
                "inbox account reader can only be composed once"
            );
            store.enable_inbox_account_gate();
        }
    }

    pub fn schedule_account_checks(
        &self,
        store: &Arc<AlfonsoCoreStore>,
        scheduler: &Arc<InboxScheduler>,
        releases: &Arc<ReleaseDriver>,
        release_candidates: &[InboxRelease],
        now: i64,
    ) -> Result<Option<i64>, InboxError> {
        let Some(gate) = self.account_gate.get() else {
            return Ok(None);
        };
        let (groups, next) = gate.collect(store, scheduler, release_candidates, now)?;
        for (route, candidates) in groups {
            let flight = Flight {
                gate: Arc::clone(gate),
                store: Arc::clone(store),
                heads: candidates
                    .iter()
                    .map(|candidate| candidate.head.clone())
                    .collect(),
            };
            let scheduler = Arc::clone(scheduler);
            let releases = Arc::clone(releases);
            let pass_lock = Arc::clone(&self.scheduler_pass);
            tokio::spawn(async move {
                let result = if let Some((provider, model)) = route {
                    flight.gate.reader.check(&provider, &model).await
                } else {
                    PoolCheck::Unavailable
                };
                let returned_at = (flight.gate.clock)();
                // This lock is never held while Routing is awaited. Only the
                // permitted claim must compete with the scheduler pass.
                let _guard = if result == PoolCheck::NoProof {
                    Some(pass_lock.lock().await)
                } else {
                    None
                };
                for candidate in candidates {
                    if let Err(error) = flight.gate.complete(
                        &flight.store,
                        &scheduler,
                        &releases,
                        candidate,
                        &result,
                        returned_at,
                    ) {
                        tracing::warn!(%error, "inbox account check could not revalidate its claim");
                    }
                }
            });
        }
        Ok(next)
    }
}

impl AccountGate {
    fn collect(
        &self,
        store: &AlfonsoCoreStore,
        scheduler: &InboxScheduler,
        releases: &[InboxRelease],
        now: i64,
    ) -> Result<(HashMap<Route, Vec<Candidate>>, Option<i64>), InboxError> {
        let mut groups = HashMap::<Route, Vec<Candidate>>::new();
        let mut next = None;
        let heads = store
            .inbox_scheduler_targets()?
            .into_iter()
            .filter_map(|target| match target {
                InboxTarget::Head(head) => Some(head),
                InboxTarget::Worker(_) => None,
            })
            .chain(releases.iter().map(|record| record.agent_id.clone()))
            .collect::<BTreeSet<_>>();
        for head in heads {
            let target = InboxTarget::Head(head.clone());
            let Some(wait) = store.inbox_account_wait(&target)? else {
                let attempt = self
                    .state
                    .lock()
                    .unwrap()
                    .history
                    .get(&head)
                    .and_then(|history| history.attempt.clone());
                let outstanding = attempt
                    .as_deref()
                    .map(|id| store.inbox_checked_account_attempt(id))
                    .transpose()?
                    .is_some_and(|status| matches!(status, CheckedAttempt::Outstanding));
                if !outstanding {
                    let mut state = self.state.lock().unwrap();
                    if !state.flights.contains(&head) {
                        state.history.remove(&head);
                    }
                }
                continue;
            };
            let mut at = wait.snapshot.due_at();
            if wait.moving || wait.hard_refused || wait.unposted || wait.outstanding {
                continue;
            }
            let history = {
                let state = self.state.lock().unwrap();
                if state.flights.contains(&head) {
                    continue;
                }
                state.history.get(&head).cloned()
            };
            let history = Self::revalidate_history(store, &wait.snapshot, history)?;
            let first_check = history.is_none();
            if let Some(history) = &history {
                if history.attempt.is_some() {
                    continue;
                }
                at = at.max(history.at);
            }
            let mut state = self.state.lock().unwrap();
            if state.flights.contains(&head) {
                continue;
            }
            if let Some(history) = history {
                state.history.insert(head.clone(), history);
            } else {
                state.history.remove(&head);
            }
            drop(state);
            let release = releases.iter().find(|record| {
                !wait.asleep
                    && record.agent_id == head
                    && (wait.pending.is_none()
                        || wait.release.as_deref() == Some(&record.release_id))
            });
            if !wait.asleep && wait.release.is_some() && release.is_none() {
                continue;
            }
            let plan = if wait.asleep || (at <= now && release.is_none()) {
                let Ok(plan) = scheduler.preview_target(&target, now)? else {
                    continue;
                };
                Some(plan)
            } else {
                None
            };
            if at > now {
                next = next.into_iter().chain(Some(at)).min();
                continue;
            }
            let snapshot = wait.check_snapshot();
            if let Some(plan) = plan {
                match scheduler.preview_account_check(&plan, &snapshot)? {
                    Ok(()) => {}
                    Err(ClaimReply::CoalescingUntil(_)) if first_check => {}
                    Err(ClaimReply::CoalescingUntil(at)) => {
                        next = next.into_iter().chain(Some(at)).min();
                        continue;
                    }
                    Err(_) => continue,
                }
            }
            let route = wait
                .snapshot
                .route()
                .map(|(provider, model)| (provider.to_owned(), model.to_owned()));
            groups.entry(route).or_default().push(Candidate {
                head: head.clone(),
                snapshot,
            });
        }
        let mut state = self.state.lock().unwrap();
        for group in groups.values_mut() {
            group.retain(|candidate| state.flights.insert(candidate.head.clone()));
        }
        groups.retain(|_, group| !group.is_empty());
        Ok((groups, next))
    }

    fn revalidate_history(
        store: &AlfonsoCoreStore,
        fresh: &AccountWaitSnapshot,
        history: Option<History>,
    ) -> Result<Option<History>, InboxError> {
        let Some(mut history) = history else {
            return Ok(None);
        };
        if let Some(attempt) = &history.attempt {
            match store.inbox_checked_account_attempt(attempt)? {
                CheckedAttempt::Outstanding => return Ok(Some(history)),
                CheckedAttempt::NotDelivered => {
                    if &history.snapshot != fresh
                        && !fresh.refreshed_refusal_from(&history.snapshot)
                    {
                        return Ok(None);
                    }
                    if &history.snapshot != fresh {
                        // The runner refused the account again, so the block isn't gone.
                        history.block_gone = false;
                        history.supply_changed = false;
                    }
                    history.snapshot = fresh.clone();
                    history.at = history
                        .returned_at
                        .saturating_add(REFUSAL_RETRY_MS)
                        .max(fresh.due_at());
                }
                CheckedAttempt::MayHaveDelivered if &history.snapshot == fresh => {
                    history.at = history
                        .returned_at
                        .saturating_add(ACCOUNT_WAIT_RECHECK_MS)
                        .max(fresh.due_at());
                }
                CheckedAttempt::MayHaveDelivered => return Ok(None),
            }
            history.attempt = None;
        }
        Ok((&history.snapshot == fresh).then_some(history))
    }

    fn complete(
        &self,
        store: &AlfonsoCoreStore,
        scheduler: &InboxScheduler,
        releases: &ReleaseDriver,
        candidate: Candidate,
        result: &PoolCheck,
        returned_at: i64,
    ) -> Result<(), InboxError> {
        let target = InboxTarget::Head(candidate.head.clone());
        let now = (self.clock)();
        let Some(wait) = store.inbox_account_wait(&target)? else {
            return Ok(());
        };
        if wait.snapshot != candidate.snapshot.wait || !wait.can_check(now) {
            return Ok(());
        }
        if matches!(result, PoolCheck::Blocked { .. })
            && !wait.block_seen
            && wait.snapshot.reset_ahead(now).is_some()
        {
            // The process remembers the block as well, so a failed write only costs the memory
            // of it after a restart, and the next blocked answer writes it again.
            if let Err(error) = store.inbox_note_account_block(&candidate.head, &wait.snapshot) {
                tracing::warn!(%error, "inbox account block could not be recorded");
            }
        }
        let previous = {
            let mut state = self.state.lock().unwrap();
            let mut history = state
                .history
                .get(&candidate.head)
                .cloned()
                .filter(|old| old.snapshot == wait.snapshot)
                .unwrap_or_else(|| History::new(wait.snapshot.clone(), returned_at));
            history.previous_blocked |= wait.block_seen;
            let held = if *result == PoolCheck::NoProof {
                wait.snapshot
                    .reset_ahead(now)
                    .is_some_and(|reset| history.hold_until_reset(reset, returned_at))
            } else {
                history.negative(result, returned_at);
                true
            };
            if held {
                state.history.insert(candidate.head, history);
                return Ok(());
            }
            history
        };

        // Record only the outcome clock and the existing attempt ID, never the
        // Routing reply. Even if no items are claimed, wait before asking Routing again.
        let matches_check = wait.matches_check(&candidate.snapshot);
        let mut history = History::new(wait.snapshot, returned_at);
        // A claim that delivers nothing leaves the block as gone as it was.
        history.previous_blocked = previous.previous_blocked;
        history.block_gone = previous.block_gone;
        history.supply_changed = previous.supply_changed;
        history.at = returned_at
            .saturating_add(REFUSAL_RETRY_MS)
            .max(history.snapshot.due_at());
        let expected = &candidate.snapshot;
        let release = if matches_check && !wait.asleep {
            releases.account_release_plan(
                &candidate.head,
                wait.release.as_deref(),
                wait.pending.is_some(),
                now,
            )?
        } else {
            None
        };
        let result = if !matches_check {
            Ok(())
        } else if let Some(release) = release {
            match releases.claim_account_release(&release, expected)? {
                Ok(claimed) => {
                    history.attempt = Some(claimed.attempt.attempt_id.clone());
                    releases.deliver(claimed, now).map(|_| ())
                }
                Err(NoRelease::QuietHoursUntil(at) | NoRelease::CoalescingUntil(at)) => {
                    history.at = history.at.max(at);
                    Ok(())
                }
                Err(_) => Ok(()),
            }
        } else if !wait.asleep && wait.release.is_some() {
            Ok(())
        } else {
            match scheduler.claim_after_account_check(&target, now, expected)? {
                Ok(pending) => {
                    history.attempt = Some(pending.claimed.attempt.attempt_id.clone());
                    scheduler.deliver(pending, now).map(|_| ())
                }
                Err(NoClaim::CoalescingUntil(at)) => {
                    history.at = history.at.max(at);
                    Ok(())
                }
                Err(_) => Ok(()),
            }
        };
        self.state
            .lock()
            .unwrap()
            .history
            .insert(candidate.head, history);
        result
    }
}
