use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Mutex,
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};

const BACKSTOP: Duration = Duration::from_secs(60 * 60);
pub(super) const RECONCILE: Duration = Duration::from_secs(10 * 60);
const RETRY_FIRST: Duration = Duration::from_secs(15);
const RETRY_MAX: Duration = Duration::from_secs(5 * 60);

/// Heads whose last automatic pass failed because their runner, or the
/// daemon's route to it, could not be reached. Such a pass still counts as
/// the head's hourly backstop pass, so without a retry the head would keep
/// its old plan for up to two hours after the runner came back. Each head is
/// tried again after a delay that doubles with every such failure, up to
/// [`RETRY_MAX`], until a pass ends any other way.
#[derive(Default)]
pub(super) struct Retries(BTreeMap<String, Retry>);

struct Retry {
    due: Instant,
    delay: Duration,
}

impl Retries {
    pub(super) fn failed(&mut self, head: &str, now: Instant) {
        self.failed_with_pause_up_to(head, now, RETRY_MAX);
    }

    pub(super) fn failed_with_pause_up_to(&mut self, head: &str, now: Instant, max: Duration) {
        let delay = self
            .0
            .get(head)
            .map_or(RETRY_FIRST, |retry| (retry.delay * 2).min(max));
        self.0.insert(
            head.to_owned(),
            Retry {
                due: now + delay,
                delay,
            },
        );
    }

    pub(super) fn settled(&mut self, head: &str) {
        self.0.remove(head);
    }

    pub(super) fn next(&self) -> Option<Instant> {
        self.0.values().map(|retry| retry.due).min()
    }

    /// The heads due now. Each stays due again one delay later, in case its
    /// pass never reports back (for example, because the pass panicked).
    pub(super) fn take_due(&mut self, now: Instant) -> Vec<String> {
        let mut due = Vec::new();
        for (head, retry) in &mut self.0 {
            if retry.due <= now {
                retry.due = now + retry.delay;
                due.push(head.clone());
            }
        }
        due
    }
}

/// Modules that came back, by id. Each return can put the module into the plan
/// of every Fonso that lacks it, but one that restarts in a loop must not have
/// them all composed again every time. The first return counts at once. Those
/// after it count together, when a delay has passed that doubles like that of
/// [`Retries`], from [`RETRY_FIRST`] up to [`RETRY_MAX`].
#[derive(Default)]
pub(crate) struct Returns(BTreeMap<String, Return>);

struct Return {
    /// The next return counts from here on.
    next: Instant,
    delay: Duration,
    last: Instant,
    /// A return that didn't count yet.
    waits: bool,
}

impl Returns {
    /// The modules whose return counts now. `returned` came back since the last
    /// call. A module that stayed for [`RETRY_MAX`] starts over.
    pub(crate) fn due(
        &mut self,
        returned: impl IntoIterator<Item = String>,
        now: Instant,
    ) -> BTreeSet<String> {
        self.0
            .retain(|_, module| module.waits || now < module.last + RETRY_MAX);
        for module in returned {
            let module = self.0.entry(module).or_insert(Return {
                next: now,
                delay: RETRY_FIRST,
                last: now,
                waits: true,
            });
            module.last = now;
            module.waits = true;
        }
        let mut due = BTreeSet::new();
        for (id, module) in &mut self.0 {
            if module.waits && module.next <= now {
                module.waits = false;
                module.next = now + module.delay;
                module.delay = (module.delay * 2).min(RETRY_MAX);
                due.insert(id.clone());
            }
        }
        due
    }
}

#[derive(Default)]
pub(super) struct Schedule(BTreeMap<String, Instant>);

impl Schedule {
    pub(super) fn roster(&mut self, heads: impl IntoIterator<Item = String>, now: Instant) {
        let mut heads: Vec<_> = heads.into_iter().collect();
        heads.sort_unstable();
        heads.dedup();
        self.0.retain(|head, _| heads.binary_search(head).is_ok());
        if self.0.is_empty() {
            let count = heads.len().max(1) as u32;
            for (slot, head) in heads.into_iter().enumerate() {
                self.0.insert(head, now + BACKSTOP / count * slot as u32);
            }
        } else {
            for head in heads {
                if !self.0.contains_key(&head) {
                    // Insert in the largest free gap without moving the clocks
                    // of existing heads on every head creation or exit.
                    let mut phases: Vec<_> = self.0.values().map(|due| phase(*due, now)).collect();
                    phases.sort_unstable();
                    let wrap = phases[0] + BACKSTOP;
                    let (left, gap) = phases
                        .iter()
                        .copied()
                        .zip(phases.iter().skip(1).copied().chain([wrap]))
                        .map(|(left, right)| (left, right - left))
                        .max_by_key(|(_, gap)| *gap)
                        .expect("nonempty schedule");
                    let middle = left + gap / 2;
                    self.0.insert(
                        head,
                        now + if middle >= BACKSTOP {
                            middle - BACKSTOP
                        } else {
                            middle
                        },
                    );
                }
            }
        }
    }

    pub(super) fn next(&self) -> Option<(&str, Instant)> {
        self.0
            .iter()
            .min_by_key(|(_, due)| *due)
            .map(|(agent, due)| (agent.as_str(), *due))
    }

    pub(super) fn postpone(&mut self, head: &str, now: Instant) {
        if let Some(due) = self.0.get_mut(head) {
            // Keep each head's phase even when every head changes at once.
            if *due > now + BACKSTOP {
                return;
            }
            *due += BACKSTOP;
            if *due <= now {
                *due = now + phase(*due, now);
                if *due == now {
                    *due += BACKSTOP;
                }
            }
        }
    }
}

fn phase(due: Instant, now: Instant) -> Duration {
    let ms = BACKSTOP.as_millis() as u64;
    let delta = if due >= now {
        ((due - now).as_millis() % u128::from(ms)) as u64
    } else {
        let elapsed = ((now - due).as_millis() % u128::from(ms)) as u64;
        (ms - elapsed) % ms
    };
    Duration::from_millis(delta)
}

tokio::task_local! { static AUTOMATIC: (); }
static EXPLICIT: Mutex<BTreeMap<String, Instant>> = Mutex::new(BTreeMap::new());
pub(super) static EXPLICIT_REFRESHED: Notify = Notify::const_new();

pub(super) async fn automatic<T>(refresh: impl Future<Output = T>) -> T {
    AUTOMATIC.scope((), refresh).await
}

pub(in crate::runner_head_runtime) fn refreshed_explicitly(agent: &str) {
    if AUTOMATIC.try_with(|_| ()).is_err() {
        EXPLICIT
            .lock()
            .unwrap()
            .insert(agent.into(), Instant::now());
        EXPLICIT_REFRESHED.notify_one();
    }
}

pub(super) fn take_explicit() -> BTreeMap<String, Instant> {
    std::mem::take(&mut *EXPLICIT.lock().unwrap())
}

#[cfg(test)]
mod tests;
