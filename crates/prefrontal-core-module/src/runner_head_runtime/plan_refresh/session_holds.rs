use super::{catalog::Snapshot, schedule::Retries, Arc, ManagerRuntime, Notify, HEADS_AT_ONCE};
use crate::clock::now_ms;
use futures_util::{stream::FuturesUnordered, StreamExt};
use prefrontal_core_store::runner_head_session_hold::{Evidence, Wanted};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::pending,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

/// The longest pause between two tries to lift a hold that the runner still
/// has. The person pressed Wake and sees a Fonso that is awake but does
/// nothing. A runner that was listed as ready while it couldn't answer yet
/// gives no signal when it can.
const LIFT_RETRY_MAX: Duration = Duration::from_secs(30);
const ROSTER_RETRY: Duration = Duration::from_secs(1);

fn lift_may_wait(evidence: Option<&Evidence>) -> bool {
    // A confirmed lift is only conclusive if no later write could have put
    // the runner back to sleep. An unreadable record is not proof of a lift.
    evidence.is_none_or(|value| !super::super::session_hold::matches_wanted(value, false))
}

pub(super) async fn watch(
    manager: &ManagerRuntime,
    mut catalog: watch::Receiver<Option<Arc<Snapshot>>>,
) {
    let feed = manager.store.change_feed().subscribe(Some(&[
        "inbox_move_hold_claim",
        "runner_head_binding",
        "agent_identity_replica_agent",
        "agent_residence",
        "agent_runtime",
        "agent_move_freeze",
        "agent_move_tombstone",
        "entorhinal_residence",
    ]));
    let changed = Arc::new(Notify::new());
    let signal = changed.clone();
    feed.set_waker(Arc::new(move || signal.notify_one()));

    let mut roster: HashMap<String, Wanted> = HashMap::new();
    let mut deadlines = BTreeMap::<(i64, String), ()>::new();
    let mut retries = Retries::default();
    let mut previous_catalog = None::<Arc<Snapshot>>;
    let mut due = HashSet::<String>::new();
    let mut expired = HashSet::<String>::new();
    let mut active = HashSet::new();
    let mut attempts = FuturesUnordered::new();
    let mut roster_retry = None;
    changed.notify_one();
    loop {
        // Keep listening while a runner is away. An expiry doesn't have to
        // wait for the rest of the startup or runner-return batch to finish.
        while attempts.len() < HEADS_AT_ONCE {
            let next = expired
                .iter()
                .chain(&due)
                .find(|agent| !active.contains(*agent))
                .cloned();
            let Some(agent) = next else {
                break;
            };
            expired.remove(&agent);
            due.remove(&agent);
            active.insert(agent.clone());
            attempts.push(async move {
                let result = manager.reconcile_session_hold(&agent).await;
                (agent, result)
            });
        }
        let next = deadlines.first_key_value().map(|(&(ms, _), _)| {
            Instant::now() + Duration::from_millis(ms.saturating_sub(now_ms()).max(0) as u64)
        });
        tokio::select! {
            _ = async {
                tokio::select! {
                    _ = changed.notified() => {},
                    _ = sleep_until(roster_retry) => {},
                }
            } => {
                feed.take();
                match manager.store.runner_head_wanted_holds() {
                    Ok(current) => {
                        roster_retry = None;
                        let at = now_ms();
                        take_expired(&mut deadlines, at, &mut expired);
                        let mut next = HashMap::new();
                        deadlines.clear();
                        for head in current {
                            let agent = &head.chat.agent_id;
                            if roster.get(agent) != Some(&head) {
                                due.insert(agent.clone());
                            }
                            if let Some(Some(end)) = head.person_claim {
                                if end > at {
                                    deadlines.insert((end, agent.clone()), ());
                                }
                            }
                            next.insert(agent.clone(), head);
                        }
                        roster.retain(|agent, _| {
                            if next.contains_key(agent) { true } else { retries.settled(agent); false }
                        });
                        roster = next;
                    }
                    Err(error) => {
                        tracing::warn!(%error, "Reading wanted runner session holds failed");
                        roster_retry = Some(Instant::now() + ROSTER_RETRY);
                    }
                }
            }
            result = catalog.changed() => {
                if result.is_err() { return; }
                let current = catalog.borrow_and_update().clone();
                if let Some(snapshot) = &current {
                    let returned: HashSet<_> = snapshot.list.modules.iter().filter(|entry| {
                        entry.ready && !previous_catalog.as_ref().is_some_and(|previous| previous.list.modules.contains(entry))
                    }).map(|entry| entry.module_id.as_str()).collect();
                    due.extend(roster.values().filter(|head| returned.contains(head.chat.runner.as_str())).map(|head| head.chat.agent_id.clone()));
                }
                previous_catalog = current;
            }
            _ = sleep_until(next) => {
                take_expired(&mut deadlines, now_ms(), &mut expired);
            }
            _ = sleep_until(retries.next()) => {
                due.extend(retries.take_due(Instant::now()));
            }
            Some((agent, result)) = attempts.next(), if !attempts.is_empty() => {
                active.remove(&agent);
                match result {
                    Ok(()) => retries.settled(&agent),
                    Err(error) => {
                        tracing::debug!(agent, %error, "Reconciling the runner session hold failed");
                        let lift_waits = roster.get(&agent).is_some_and(|head| {
                            !head.on_at(now_ms())
                                && lift_may_wait(manager.store.runner_head_hold_evidence(&head.chat).ok().as_ref())
                        });
                        if lift_waits {
                            retries.failed_with_pause_up_to(&agent, Instant::now(), LIFT_RETRY_MAX);
                        } else {
                            retries.failed(&agent, Instant::now());
                        }
                    }
                }
            }
        }
    }
}

fn take_expired(deadlines: &mut BTreeMap<(i64, String), ()>, at: i64, due: &mut HashSet<String>) {
    while deadlines
        .first_key_value()
        .is_some_and(|((ms, _), _)| *ms <= at)
    {
        if let Some(((_, agent), ())) = deadlines.pop_first() {
            due.insert(agent);
        }
    }
}

async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_possible_lift_retries_as_quickly_as_a_confirmed_lift() {
        for evidence in [
            Some(Evidence {
                confirmed: Some((true, 5)),
                sent_rev: Some(5),
            }),
            Some(Evidence {
                confirmed: Some((false, 5)),
                sent_rev: Some(6),
            }),
            Some(Evidence {
                confirmed: None,
                sent_rev: Some(6),
            }),
            None,
        ] {
            assert!(lift_may_wait(evidence.as_ref()));
        }
        assert!(!lift_may_wait(Some(&Evidence {
            confirmed: Some((false, 6)),
            sent_rev: Some(6),
        })));
    }
}
