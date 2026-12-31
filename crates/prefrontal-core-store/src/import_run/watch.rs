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
    /// The selection of a stopped chat that has a binding but isn't adopted.
    pub failed_unadopted_model: Option<Value>,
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
        Self::from_done(done)
    }

    fn from_done(done: &Value) -> Option<Self> {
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
            failed_unadopted_model: row
                .failure
                .as_ref()
                .and(row.binding.as_ref())
                .filter(|binding| binding.adopted_at_ms.is_none())
                .map(|binding| binding.model.clone()),
            name_override: row.name_override.clone(),
            tag_override: row.tag_override.clone(),
            brought: Brought::of(row),
            converting: row.converting,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImportRunSnapshot {
    pub import_id: String,
    pub projects: Vec<FrozenProject>,
    pub state: ImportRunState,
    pub started_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub rows: Vec<ImportRowSnapshot>,
}

impl From<ImportRun> for ImportRunSnapshot {
    fn from(run: ImportRun) -> Self {
        Self {
            import_id: run.import_id,
            projects: run.projects,
            state: run.state,
            started_at_ms: run.started_at_ms,
            ended_at_ms: run.ended_at_ms,
            rows: run.rows.iter().map(ImportRowSnapshot::from).collect(),
        }
    }
}

pub enum ImportChange {
    Row(ImportRowSnapshot),
    Run(ImportRunSnapshot),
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

fn read_run_snapshot(row: &Row<'_>) -> rusqlite::Result<ImportRunSnapshot> {
    Ok(ImportRunSnapshot {
        import_id: row.get("import_id")?,
        projects: read_json(row, "frozen_projects_json")?,
        state: row.get("state")?,
        started_at_ms: row.get("started_at_ms")?,
        ended_at_ms: row.get("ended_at_ms")?,
        rows: Vec::new(),
    })
}

/// An import that keeps a Fonso's chat from starting: it stopped before the chat was
/// taken over, or it is trying the start again.
#[derive(Debug, Clone, PartialEq)]
pub struct ImportedStart {
    pub import_id: String,
    pub row: ImportRowSnapshot,
}

/// The fleet reads this on every pass, so it seeks by agent and leaves the owners'
/// large replies in `calls_json` alone.
pub(crate) const IMPORTED_STARTS: &str = "SELECT r.import_id, r.row_id, r.project_id, r.role, r.chat_harness, r.chat_session,
           r.step, r.state, r.agent_id, r.supervisor_agent_id, r.waiting_on, r.failure_json,
           r.name_override, r.tag_override, NULL AS converting_json, 0 AS uses_prepare,
           json_extract(r.binding_json,'$.runner_module') AS failed_runner,
           CASE WHEN r.failure_json IS NOT NULL THEN r.binding_json -> '$.model' END AS failed_unadopted_model,
           NULL AS brought
      FROM json_each(?1) listed CROSS JOIN import_run_row r ON r.agent_id=listed.value
     WHERE (r.state='failed' OR (r.state IN ('pending','running') AND r.step='adopt' AND r.attempt>0))
       AND json_extract(r.binding_json,'$.adopted_at_ms') IS NULL
       AND NOT EXISTS(SELECT 1 FROM runner_head_binding b WHERE b.agent_id=r.agent_id AND b.adopted_at_ms IS NOT NULL)";

pub(crate) fn imported_starts(
    c: &Connection,
    agents: &[&str],
) -> rusqlite::Result<BTreeMap<String, ImportedStart>> {
    let mut statement = c.prepare_cached(IMPORTED_STARTS)?;
    let mut rows = statement.query([encode_json(&agents)?])?;
    let mut starts = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let start = ImportedStart {
            import_id: row.get("import_id")?,
            row: read_row_snapshot(row)?,
        };
        starts.insert(row.get("agent_id")?, start);
    }
    Ok(starts)
}

pub(super) const APP_ROWS: &str = "SELECT r.import_id, r.row_id, r.project_id, r.role, r.chat_harness, r.chat_session,
           r.step, r.state, r.agent_id, r.supervisor_agent_id, r.waiting_on, r.failure_json,
           r.name_override, r.tag_override, r.converting_json,
           CASE WHEN r.step='prepare' OR (r.step='check' AND r.agent_id IS NULL) THEN 1
                WHEN r.role IS NULL THEN 0 ELSE json_type(r.calls_json,'$.prepare') IS NOT NULL END AS uses_prepare,
           CASE WHEN r.failure_json IS NOT NULL THEN json_extract(r.binding_json,'$.runner_module') END AS failed_runner,
           CASE WHEN r.failure_json IS NOT NULL AND json_extract(r.binding_json,'$.adopted_at_ms') IS NULL
                 AND NOT EXISTS(SELECT 1 FROM runner_head_binding b WHERE b.agent_id=r.agent_id AND b.adopted_at_ms IS NOT NULL)
                THEN r.binding_json -> '$.model' END AS failed_unadopted_model,
           CASE WHEN r.role IS NULL AND r.state='done' THEN r.calls_json -> '$.knowledge.reply.done' END AS brought
      FROM json_each(?1) ids CROSS JOIN import_run_row r ON r.import_id=ids.value
     ORDER BY r.import_id,r.ordinal";

fn read_row_snapshot(row: &Row<'_>) -> rusqlite::Result<ImportRowSnapshot> {
    let role: Option<ImportRole> = row.get("role")?;
    Ok(ImportRowSnapshot {
        row_id: row.get("row_id")?,
        project_id: row.get("project_id")?,
        role,
        chat: if role.is_some() {
            Some(ImportChat {
                harness: row.get("chat_harness")?,
                session: row.get("chat_session")?,
            })
        } else {
            None
        },
        step: row.get("step")?,
        uses_prepare: row.get("uses_prepare")?,
        state: row.get("state")?,
        agent_id: row.get("agent_id")?,
        supervisor_agent_id: row.get("supervisor_agent_id")?,
        waiting_on: row.get("waiting_on")?,
        failure: read_optional_json(row, "failure_json")?,
        failed_runner_module: row.get("failed_runner")?,
        failed_unadopted_model: read_optional_json(row, "failed_unadopted_model")?,
        name_override: row.get("name_override")?,
        tag_override: row.get("tag_override")?,
        brought: read_optional_json::<Value>(row, "brought")?
            .as_ref()
            .and_then(Brought::from_done),
        converting: read_optional_json(row, "converting_json")?,
    })
}

fn app_rows(c: &Connection, runs: &mut [ImportRunSnapshot]) -> rusqlite::Result<()> {
    if runs.is_empty() {
        return Ok(());
    }
    let indices: BTreeMap<_, _> = runs
        .iter()
        .enumerate()
        .map(|(i, r)| (r.import_id.clone(), i))
        .collect();
    let ids = encode_json(&indices.keys().collect::<Vec<_>>())?;
    let mut statement = c.prepare_cached(APP_ROWS)?;
    let mut rows = statement.query([ids])?;
    while let Some(row) = rows.next()? {
        let id: String = row.get("import_id")?;
        runs[indices[&id]].rows.push(read_row_snapshot(row)?);
    }
    Ok(())
}

pub(super) fn load_snapshot(
    c: &Connection,
    id: &str,
) -> rusqlite::Result<Option<ImportRunSnapshot>> {
    let mut run = c.query_row(
        "SELECT import_id, frozen_projects_json, state, started_at_ms, ended_at_ms FROM import_run WHERE import_id=?1",
        [id], read_run_snapshot,
    ).optional()?;
    if let Some(run) = &mut run {
        app_rows(c, std::slice::from_mut(run))?;
    }
    Ok(run)
}

impl AlfonsoCoreStore {
    pub fn import_snapshot(&self, id: &str) -> Result<Option<ImportRunSnapshot>, CoreStoreError> {
        self.with_read(|conn| load_snapshot(conn, id))
    }

    /// Return the running import first, then at most ten terminal imports.
    pub fn list_import_runs(&self) -> Result<Vec<ImportRunSnapshot>, CoreStoreError> {
        self.with_read(|conn| {
            let mut list = conn.prepare_cached(
                "SELECT import_id, frozen_projects_json, state, started_at_ms, ended_at_ms FROM import_run
                 ORDER BY (state='running') DESC, ended_at_ms DESC, started_at_ms DESC, import_id DESC
                 LIMIT (10 + (SELECT count(*) FROM import_run WHERE state='running'))",
            )?;
            let mut runs = list.query_map([], read_run_snapshot)?.collect::<rusqlite::Result<Vec<_>>>()?;
            app_rows(conn, &mut runs)?;
            Ok(runs)
        })
    }

    /// Read and register under the same writer gate that orders publication, so
    /// no commit can appear in both the initial snapshot and the live stream.
    pub fn watch_import_run(
        &self,
        id: &str,
    ) -> Result<Option<(ImportRunSnapshot, ImportWatch)>, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(load_snapshot(conn, id)?.map(|run| (run, self.import_feed.subscribe(id))))
        })
    }
}
