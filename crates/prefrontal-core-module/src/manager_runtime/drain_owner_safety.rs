//! An independent backstop for the drains that normally run on owner wakes.

use super::{now_ms, ManagerRuntime};
use futures_util::{stream::FuturesUnordered, StreamExt};
use prefrontal_core_store::background_pass::{
    PassCheckpoint, PassLifecycle, PassOwner, SAFETY_SWEEP_MS,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::Notify;

const OWNERS: [PassOwner; 2] = [PassOwner::Inbox, PassOwner::RoomFanout];
const MAX_OWNER_LAG_MS: i64 = 60_000;

fn repair_at(state: PassCheckpoint, now: i64) -> Option<(i64, &'static str)> {
    let input_at = (state.revision != state.processed_revision).then_some(now);
    let due = input_at.into_iter().chain(state.next_due_ms).min();
    match state.lifecycle {
        PassLifecycle::NotStarted => None,
        PassLifecycle::Running { started_ms } => {
            let last_finished = state.last_finished_ms.unwrap_or(started_ms).max(started_ms);
            let changed_at = input_at.map(|_| state.input_pending_since_ms.unwrap_or(started_ms));
            // A quiet owner may not have had anything to do for hours. Give
            // it a minute to respond to an input or deadline. A completed
            // pass that did not acknowledge a raced input must not reset its clock.
            changed_at
                .into_iter()
                .chain(state.next_due_ms.map(|at| at.max(last_finished)))
                .min()
                .map(|at| (at.saturating_add(MAX_OWNER_LAG_MS), "owner_behind"))
        }
        PassLifecycle::Exited { completed_passes } if completed_passes == state.completions => {
            Some((now, "owner_exited"))
        }
        // After the first repair, retain the input, deadline and slow repair
        // behavior until the normal owner comes back.
        PassLifecycle::Exited { .. } => state
            .last_finished_ms
            .map(|at| at.saturating_add(SAFETY_SWEEP_MS))
            .into_iter()
            .chain(due)
            .min()
            .map(|at| (at, "owner_exited")),
    }
}

impl ManagerRuntime {
    pub(super) async fn serve_drain_owner_safety(self: Arc<Self>) {
        let wake = Arc::new(Notify::new());
        for owner in OWNERS {
            let wake = Arc::clone(&wake);
            self.store
                .background_pass_set_safety_waker(owner, Arc::new(move || wake.notify_one()));
        }
        let mut running = FuturesUnordered::new();
        let mut busy = [false; OWNERS.len()];
        let mut retry_at = [i64::MIN; OWNERS.len()];
        loop {
            let now = now_ms();
            let mut first_due = None;
            for (index, owner) in OWNERS.into_iter().enumerate() {
                if busy[index] {
                    continue;
                }
                let Ok(state) = self.store.background_pass_checkpoint(owner) else {
                    continue;
                };
                let Some((at, _)) = repair_at(state, now) else {
                    continue;
                };
                let at = at.max(retry_at[index]);
                if at > now {
                    first_due = Some(first_due.map_or(at, |prior: i64| prior.min(at)));
                    continue;
                }
                busy[index] = true;
                let runtime = &self;
                running.push(async move {
                    // The owner could have finished between arming this repair
                    // and its first poll. Do not log or repeat that pass.
                    let repair = async {
                        let state = runtime.store.background_pass_checkpoint(owner).ok()?;
                        let now = now_ms();
                        let (at, reason) = repair_at(state, now)?;
                        if at > now {
                            return None;
                        }
                        tracing::warn!(
                            owner = owner.name(),
                            reason,
                            "drains safety net took over a background pass"
                        );
                        Some((state, runtime.run_drain_owner_repair(owner).await))
                    };
                    (index, owner, repair.await)
                });
            }
            tokio::select! {
                _ = wake.notified() => {},
                _ = async {
                    match first_due {
                        Some(at) => tokio::time::sleep(Duration::from_millis(at.saturating_sub(now).max(0) as u64)).await,
                        None => std::future::pending().await,
                    }
                } => {},
                Some((index, owner, repair)) = running.next(), if !running.is_empty() => {
                    busy[index] = false;
                    let Some((captured, result)) = repair else { continue };
                    let now = now_ms();
                    match result {
                        Ok(next) => {
                            let _ = self.store.background_pass_finished(owner, captured, next, now);
                            retry_at[index] = i64::MIN;
                        }
                        Err(error) => {
                            tracing::warn!(owner = owner.name(), %error, "drains safety pass failed; will retry");
                            retry_at[index] = now.saturating_add(crate::background_owner::PASS_ERROR_RETRY_MS);
                        }
                    }
                }
            }
        }
    }

    async fn run_drain_owner_repair(
        self: &Arc<Self>,
        owner: PassOwner,
    ) -> Result<Option<i64>, String> {
        match owner {
            PassOwner::Inbox => self.run_inbox_owner_pass().await,
            PassOwner::RoomFanout => self
                .run_cadence_pass(
                    "room_post_fanout",
                    prefrontal_base::bus::room_hub::run_fanout_pass(Arc::clone(&self.store)),
                )
                .await
                .unwrap_or_else(|| Err("room fanout pass panicked".into())),
            _ => unreachable!("only delivery owners are covered by the drains safety net"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn random(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    #[test]
    fn drain_owner_safety_generated_delivery_histories() {
        const OLD_TICK_MS: i64 = 30_000;
        for history in 1..=256 {
            let mut seed = history;
            let mut at = 0;
            let mut state = PassCheckpoint {
                revision: 0,
                processed_revision: 0,
                last_finished_ms: Some(0),
                next_due_ms: None,
                input_pending_since_ms: None,
                lifecycle: PassLifecycle::Running { started_ms: 0 },
                completions: 1,
            };
            for delivery in 0..16 {
                at += (random(&mut seed) % 120_000 + 1) as i64;
                let ready_at = at;
                let old_delivery_at = ((ready_at + OLD_TICK_MS - 1) / OLD_TICK_MS) * OLD_TICK_MS;
                let via_deadline = random(&mut seed) % 2 == 0;
                let normal_wake_lost = random(&mut seed) % 4 == 0;
                let owner_exits = random(&mut seed) % 8 == 0;
                if via_deadline {
                    state.next_due_ms = Some(ready_at);
                } else {
                    state.revision += 1;
                    state.input_pending_since_ms = Some(ready_at);
                }
                if owner_exits {
                    state.lifecycle = PassLifecycle::Exited {
                        completed_passes: state.completions,
                    };
                }
                let (safety_at, _) = repair_at(state, ready_at).unwrap();
                let actual = if owner_exits || normal_wake_lost {
                    safety_at
                } else {
                    let owner_delivery = ready_at + (random(&mut seed) % 2_000) as i64;
                    assert!(
                        safety_at > owner_delivery,
                        "healthy owner duplicated: {history}/{delivery}"
                    );
                    owner_delivery
                };
                assert!(
                    actual >= ready_at,
                    "delivery before eligibility: {history}/{delivery}"
                );
                assert!(
                    actual <= ready_at + 60_000,
                    "lost wake took too long: {history}/{delivery}"
                );
                assert!(actual <= old_delivery_at + 60_000);

                state.processed_revision = state.revision;
                state.last_finished_ms = Some(actual);
                state.next_due_ms = None;
                state.input_pending_since_ms = None;
                state.completions += 1;
                if !owner_exits {
                    assert_eq!(repair_at(state, actual + 5 * 60_000), None);
                } else {
                    assert_eq!(
                        repair_at(state, actual),
                        Some((actual + SAFETY_SWEEP_MS, "owner_exited"))
                    );
                    state.lifecycle = PassLifecycle::Running { started_ms: actual };
                }
                at = actual;
            }
        }
    }

    #[test]
    fn drain_owner_safety_does_not_delay_a_raced_input_when_an_old_pass_finishes() {
        let state = PassCheckpoint {
            revision: 2,
            processed_revision: 1,
            input_pending_since_ms: Some(5_000),
            last_finished_ms: Some(59_000),
            lifecycle: PassLifecycle::Running { started_ms: 0 },
            next_due_ms: None,
            completions: 1,
        };
        assert_eq!(repair_at(state, 59_000), Some((65_000, "owner_behind")));
    }
}
