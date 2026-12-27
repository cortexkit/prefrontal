use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Poll, Waker};

use prefrontal_core::held_memory::{TryHold, LOCK_WAIT};

use super::*;

/// App-visible row fields. Call checkpoints need not wake the desktop or queue
/// a copy of the owner's potentially large plan or history reply.
#[derive(Debug, Clone, PartialEq)]
pub struct ImportRowSnapshot {
    pub row_id: String,
    pub project_id: String,
    pub role: Option<ImportRole>,
    pub chat: Option<ImportChat>,
    pub step: ImportStep,
    pub uses_prepare: bool,
    pub state: ImportRowState,
    pub agent_id: Option<String>,
    pub supervisor_agent_id: Option<String>,
    pub waiting_on: Option<String>,
    pub failure: Option<ImportFailure>,
    /// The runner bound to a stopped row, for attributing its refusal.
    pub failed_runner_module: Option<String>,
    pub name_override: Option<String>,
    pub tag_override: Option<String>,
    /// Only for a finished project row.
    pub brought: Option<Brought>,
    /// Last stored `prepare` conversion snapshot, shown while preparing.
    pub converting: Option<ImportConverting>,
}

/// How many of a project's memories and notes are here after its import. An
/// import of the same project again counts those that were here already, too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Brought {
    pub memories: u64,
    pub notes: u64,
}

impl Brought {
    fn of(row: &ImportRow) -> Option<Self> {
        if row.role.is_some() || row.state != ImportRowState::Done {
            return None;
        }
        let done = row.calls.get("knowledge")?.reply.as_ref()?.get("done")?;
        let count = |kind: &str| {
            let copied = done.get(kind)?.as_u64()?;
            let present = done.get("already_present")?.get(kind)?.as_u64()?;
            copied.checked_add(present)
        };
        Some(Self {
            memories: count("memories")?,
            notes: count("notes")?,
        })
    }
}

impl From<&ImportRow> for ImportRowSnapshot {
    fn from(row: &ImportRow) -> Self {
        Self {
            row_id: row.row_id.clone(),
            project_id: row.project_id.clone(),
            role: row.role,
            chat: row.chat.clone(),
            step: row.step,
            uses_prepare: row.uses_prepare(),
            state: row.state,
            agent_id: row.agent_id.clone(),
            supervisor_agent_id: row.supervisor_agent_id.clone(),
            waiting_on: row.waiting_on.clone(),
            failure: row.failure.clone(),
            failed_runner_module: row
                .failure
                .as_ref()
                .and(row.binding.as_ref())
                .map(|binding| binding.runner_module.clone()),
            name_override: row.name_override.clone(),
            tag_override: row.tag_override.clone(),
            brought: Brought::of(row),
            converting: row.converting,
        }
    }
}

pub enum ImportChange {
    Row(ImportRowSnapshot),
    Run(ImportRun),
}

// Well above a run's ordinary transitions without retries. A stalled client
// must reopen if it exhausts its queue rather than backpressure the writer or
// silently skip row transitions.
const MAX_QUEUED: usize = 1024;

#[derive(Default)]
struct Queue {
    events: VecDeque<Arc<ImportChange>>,
    lagged: bool,
    waker: Option<Waker>,
}

pub struct ImportWatch(Arc<Mutex<Queue>>);

impl ImportWatch {
    /// `None` means the consumer fell behind and must reopen for a resync.
    pub async fn recv(&mut self) -> Option<Arc<ImportChange>> {
        poll_fn(|cx| {
            let mut queue = self.0.lock().unwrap();
            if queue.lagged {
                Poll::Ready(None)
            } else if let Some(event) = queue.events.pop_front() {
                Poll::Ready(Some(event))
            } else {
                queue.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}

type Subscription = (String, Weak<Mutex<Queue>>);

#[derive(Default)]
pub(crate) struct ImportFeed(Mutex<Vec<Subscription>>);

impl ImportFeed {
    /// The changes queued for open import watches. A change is counted in full
    /// for its own size only: its text is a handful of names.
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.nested(
            "store.import_watches",
            &self.0,
            |subscriptions, _| {
                let queues: Vec<_> = subscriptions
                    .iter()
                    .filter_map(|(_, queue)| queue.upgrade())
                    .collect();
                (0, queues)
            },
            |queue, _| {
                queue
                    .try_hold(LOCK_WAIT, |queue| {
                        queue.events.len() * std::mem::size_of::<ImportChange>()
                    })
                    .unwrap_or(0)
            },
        );
    }

    fn subscribe(&self, id: &str) -> ImportWatch {
        let queue = Arc::new(Mutex::new(Queue::default()));
        let mut subscriptions = self.0.lock().unwrap();
        subscriptions.retain(|(_, subscriber)| subscriber.strong_count() > 0);
        subscriptions.push((id.into(), Arc::downgrade(&queue)));
        ImportWatch(queue)
    }

    pub(super) fn has_subscribers(&self, id: &str) -> bool {
        self.0
            .lock()
            .unwrap()
            .iter()
            .any(|(key, subscriber)| key == id && subscriber.strong_count() > 0)
    }

    pub(super) fn publish(&self, id: &str, change: ImportChange) {
        let change = Arc::new(change);
        let mut subscriptions = self.0.lock().unwrap();
        subscriptions.retain(|(key, subscriber)| {
            let Some(queue) = subscriber.upgrade() else {
                return false;
            };
            if key != id {
                return true;
            }
            let mut queue = queue.lock().unwrap();
            if queue.events.len() == MAX_QUEUED {
                queue.events.clear();
                queue.lagged = true;
            } else {
                queue.events.push_back(Arc::clone(&change));
            }
            let waker = queue.waker.take();
            let keep = !queue.lagged;
            drop(queue);
            if let Some(waker) = waker {
                waker.wake();
            }
            keep
        });
    }
}

impl AlfonsoCoreStore {
    /// Read and register under the same writer gate that orders publication, so
    /// no commit can appear in both the initial snapshot and the live stream.
    pub fn watch_import_run(
        &self,
        id: &str,
    ) -> Result<Option<(ImportRun, ImportWatch)>, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(load_run(conn, id)?.map(|run| (run, self.import_feed.subscribe(id))))
        })
    }
}
