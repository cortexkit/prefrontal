//! Immutable job lifecycle and session and run ownership, independent of source-record retention.
use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

#[path = "attribution_jobs.rs"]
pub(crate) mod jobs;
#[path = "attribution_retention.rs"]
mod retention;
pub(crate) use retention::RetentionWalk;
#[cfg(test)]
#[path = "attribution_retention_tests.rs"]
mod retention_tests;

const BROCA_SESSION_PREFIX: &str = "alfonso:";
/// The start of the own name of a head's session that core created on a runner.
/// It isn't a wrapped name, although it begins with the same prefix.
const HEAD_SESSION_PREFIX: &str = "alfonso:head:";

/// Recover core's bare session id from the session Broca echoes on tool routes.
/// The store keeps worker sessions bare: mason tasks (`manager_task`), Athena
/// and spec seat attempts (`llm_attempt`) and sidekick reader sessions all
/// record `bg_…` or `sidekick-…`, while Broca knows them as `alfonso:<id>`.
/// A head that core created is stored as `alfonso:head:<agent>`, exactly as Broca
/// echoes it, and stays whole; without its prefix it fits none of its records.
pub fn unwrap_broca_session(session: &str) -> &str {
    if session.starts_with(HEAD_SESSION_PREFIX) {
        return session;
    }
    session
        .strip_prefix(BROCA_SESSION_PREFIX)
        .unwrap_or(session)
}

/// The session identity bound on Broca's session.send, without doubling its prefix.
pub fn wrap_broca_session(session: &str) -> String {
    if session.starts_with(BROCA_SESSION_PREFIX) {
        session.to_owned()
    } else {
        format!("{BROCA_SESSION_PREFIX}{session}")
    }
}
/// Reuse the store handle's random change-feed incarnation. A backup copies
/// durable rows, not this connection function, so reopening it cannot reuse ids
/// issued after the backup even when its numeric sequence starts over.
pub(crate) fn install_open_id(conn: &Connection, open_id: &str) -> rusqlite::Result<()> {
    let open_id = open_id.to_owned();
    conn.create_scalar_function(
        "attribution_open_id",
        0,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8
            | rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
        move |_| Ok(open_id.clone()),
    )
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Subject {
    Session {
        runner: String,
        harness: String,
        session: String,
    },
    Run {
        harness: String,
        run_id: String,
    },
    Job {
        job_kind: JobKind,
        id: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    Worker,
    Seat,
    Sidekick,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub kind: JobKind,
    pub id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Succeeded,
    Failed,
    Stopped,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fact {
    pub fact_id: String,
    pub seq: i64,
    pub supersedes: Option<String>,
    pub subject: Subject,
    pub alfonso: Option<String>,
    pub parent: Option<Subject>,
    pub workload: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    pub project_id: Option<String>,
    pub effective_from_ms: i64,
    pub recorded_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job: Option<Job>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<JobStatus>,
}

impl Fact {
    fn with_job(mut self, kind: JobKind, id: &str) -> Self {
        self.job = Some(Job {
            kind,
            id: id.into(),
        });
        self
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Page {
    pub facts: Vec<Fact>,
    pub next: String,
    pub through: i64,
}

fn json_error(error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn key(subject: &Subject) -> rusqlite::Result<String> {
    serde_jcs::to_string(subject).map_err(json_error)
}

pub(crate) fn current(conn: &Connection, subject: &Subject) -> rusqlite::Result<Option<Fact>> {
    current_by_key(conn, &key(subject)?)
}

fn current_by_key(conn: &Connection, subject_key: &str) -> rusqlite::Result<Option<Fact>> {
    let body: Option<String> = conn
        .query_row(
            "SELECT body_json FROM attribution_fact WHERE subject_key=?1 ORDER BY seq DESC LIMIT 1",
            [subject_key],
            |row| row.get(0),
        )
        .optional()?;
    body.map(|body| serde_json::from_str(&body).map_err(json_error))
        .transpose()
}

/// The caller holds the recording transaction. The Spending Tracker asks for facts above the
/// number it read last. A store that was put back from a backup doesn't know the numbers it gave
/// out since, so the recording time is the least that a new one can be.
pub(crate) fn insert(conn: &Connection, mut fact: Fact) -> rusqlite::Result<bool> {
    if fact.workload.is_empty()
        || fact.workload.len() > 64
        || !fact
            .workload
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        || fact.task.as_ref().is_some_and(|task| task.len() > 128)
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    fact.seq = conn.query_row(
        "SELECT MAX(COALESCE(MAX(seq),0)+1,?1) FROM attribution_fact",
        [fact.recorded_at_ms],
        |row| row.get(0),
    )?;
    let open_id: String = conn.query_row("SELECT attribution_open_id()", [], |row| row.get(0))?;
    fact.fact_id = format!("attr:{open_id}:{}", fact.seq);
    let mut body = serde_jcs::to_string(&fact).map_err(json_error)?;
    if body.len() >= 4096 && fact.title.take().is_some() {
        body = serde_jcs::to_string(&fact).map_err(json_error)?;
    }
    if body.len() >= 4096 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let subject_key = key(&fact.subject)?;
    if let Some(previous) = &fact.supersedes {
        retention::validate_supersedes(conn, &subject_key, previous)?;
    }
    let changed = conn.execute(
        "INSERT INTO attribution_fact(seq,fact_id,subject_key,supersedes,body_json) VALUES (?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
        params![fact.seq, fact.fact_id, subject_key, fact.supersedes, body],
    )?;
    if changed == 1 {
        retention::record_activity(conn, &subject_key, &fact)?;
        index_run_parent(conn, &fact, &subject_key)?;
        crate::bus_outbox::write_outbox(
            conn,
            &crate::bus_outbox::OutboxRow {
                outbox_seq: 0,
                msg_id: fact.fact_id.clone(),
                family: "attribution".into(),
                subject: None,
                object_kind: "attribution_fact".into(),
                object_key: fact.fact_id,
                object_key2: None,
                context_json: None,
                payload_json: Some(body),
                created_at: fact.recorded_at_ms,
                published_at: None,
                stream_seq: None,
                attempts: 0,
                last_error: None,
            },
        )?;
    }
    Ok(changed == 1)
}

fn index_run_parent(conn: &Connection, fact: &Fact, subject_key: &str) -> rusqlite::Result<()> {
    if let (Subject::Run { .. }, Some(parent @ Subject::Session { .. })) =
        (&fact.subject, &fact.parent)
    {
        conn.execute(
            "INSERT OR IGNORE INTO attribution_run_session(session_key,run_key) VALUES (?1,?2)",
            params![key(parent)?, subject_key],
        )?;
    }
    Ok(())
}

fn session_run_keys(conn: &Connection, session: &Subject) -> rusqlite::Result<Vec<String>> {
    conn.prepare(
        "SELECT run_key FROM attribution_run_session WHERE session_key=?1 ORDER BY run_key",
    )?
    .query_map([key(session)?], |r| r.get(0))?
    .collect()
}

pub(crate) fn session_subject(runner: &str, harness: &str, session: &str) -> Subject {
    Subject::Session {
        runner: runner.into(),
        harness: harness.into(),
        session: session.into(),
    }
}

pub(crate) fn session_fact(
    subject: Subject,
    alfonso: Option<String>,
    parent: Option<Subject>,
    workload: &str,
    task: Option<String>,
    project_id: Option<String>,
    effective_from_ms: i64,
    now: i64,
) -> Fact {
    Fact {
        fact_id: String::new(),
        seq: 0,
        supersedes: None,
        subject,
        alfonso,
        parent,
        workload: workload.into(),
        task,
        project_id,
        effective_from_ms,
        recorded_at_ms: now,
        job: None,
        title: None,
        started_at_ms: None,
        ended_at_ms: None,
        status: None,
    }
}

pub(crate) fn head_session(conn: &Connection, agent: &str) -> rusqlite::Result<Option<Subject>> {
    conn.prepare_cached(
        "SELECT runner_module,harness,native_session FROM runner_head_binding WHERE agent_id=?1 AND runner_module IN ('broca','thalamus-harness')",
    )?.query_row(
        [agent], |row| Ok(session_subject(&row.get::<_,String>(0)?, &row.get::<_,String>(1)?, &row.get::<_,String>(2)?)),
    ).optional()
}

#[cfg(test)]
thread_local! {
    pub(crate) static OWNER_FALLBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static TASK_FACT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static TASK_FACT_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn owner_for_session(conn: &Connection, session: &str) -> rusqlite::Result<Option<String>> {
    #[cfg(test)]
    OWNER_FALLBACKS.with(|count| count.set(count.get() + 1));
    let mut session = Some(session.to_owned());
    for _ in 0..16 {
        let Some(bound) = session else {
            return Ok(None);
        };
        // The unary plus keeps the plan reusable when the bindings are cleared.
        let agent: Option<String> = conn.prepare_cached(
            "SELECT agent_id FROM runner_head_binding WHERE native_session=+?1
             UNION SELECT agent_id FROM agent WHERE json_extract(residence_address_json,'$.session')=+?1 OR json_extract(residence_address_json,'$.lineage')=+?1",
        )?.query_row(
            [&bound],|r|r.get(0),
        ).optional()?;
        if agent.is_some() {
            return Ok(agent);
        }
        let task: Option<(Option<String>,Option<String>)> = conn.prepare_cached(
            "SELECT o.agent_id,t.parent_session_id FROM manager_task t LEFT JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id WHERE t.session_id=+?1",
        )?.query_row(
            [&bound],|r|Ok((r.get(0)?,r.get(1)?)),
        ).optional()?;
        match task {
            Some((Some(owner), _)) => return Ok(Some(owner)),
            Some((None, parent)) => session = parent,
            None => return Ok(None),
        }
    }
    Ok(None)
}

fn resolve_worker_owner(
    conn: &Connection,
    owner: Option<String>,
    parent_session: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    owner
        .map(|owner| Ok(Some(owner)))
        .or_else(|| parent_session.map(|parent| owner_for_session(conn, parent)))
        .transpose()
        .map(Option::flatten)
}

fn worker_fact(
    conn: &Connection,
    subject: Subject,
    owner: Option<String>,
    workload: &str,
    task: Option<String>,
    project: Option<String>,
    effective: i64,
    now: i64,
) -> rusqlite::Result<Fact> {
    let parent = owner
        .as_deref()
        .map(|owner| head_session(conn, owner))
        .transpose()?
        .flatten();
    Ok(session_fact(
        subject, owner, parent, workload, task, project, effective, now,
    ))
}

fn worker_subject(placement: &WorkerPlacement, session: &str) -> Subject {
    session_subject(
        &placement.module,
        &placement.harness,
        &wrap_broca_session(session),
    )
}

fn model_placement(raw: Option<&str>) -> Option<WorkerPlacement> {
    let model = serde_json::from_str(raw?).ok()?;
    WorkerPlacement::from_model(&model)
}

pub(crate) fn task_fact(conn: &Connection, task: &str, now: i64) -> rusqlite::Result<Option<Fact>> {
    let Some((fields, effective)) = read_task_fact_fields(conn, task)? else {
        return Ok(None);
    };
    fields.build_fact(conn, task, effective, now)
}

#[derive(PartialEq)]
struct TaskFactFields {
    session: String,
    substrate: Option<String>,
    model: Option<String>,
    parent_session: Option<String>,
    owner: Option<String>,
    project: Option<String>,
    consumer: Option<String>,
}

fn read_task_fact_fields(
    conn: &Connection,
    task: &str,
) -> rusqlite::Result<Option<(TaskFactFields, i64)>> {
    #[cfg(test)]
    TASK_FACT_READS.with(|count| count.set(count.get() + 1));
    // Keep the bound key from expiring the cached join plan.
    conn.prepare_cached(
        "SELECT t.session_id,t.substrate,t.model_json,t.parent_session_id,o.agent_id,
            CASE WHEN json_valid(t.worktree_json) AND json_extract(t.worktree_json,'$.projectId') IS NOT NULL
                THEN CASE WHEN json_extract(t.worktree_json,'$.projectIdProvisional')=0 THEN json_extract(t.worktree_json,'$.projectId') END
                WHEN t.parent_project_id_provisional=0 THEN t.parent_project_id END,
            COALESCE(t.started_at,t.time_updated),CASE WHEN json_valid(t.routing_json) THEN json_extract(t.routing_json,'$.consumer') END
         FROM manager_task t LEFT JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id
         WHERE t.background_task_id=+?1 AND t.session_id IS NOT NULL AND t.session_id!=''",
    )?.query_row([task], |r| {
        Ok((TaskFactFields {
            session: r.get(0)?, substrate: r.get(1)?, model: r.get(2)?, parent_session: r.get(3)?,
            owner: r.get(4)?, project: r.get(5)?, consumer: r.get(7)?,
        }, r.get(6)?))
    }).optional()
}

impl TaskFactFields {
    fn owner(&self, conn: &Connection) -> rusqlite::Result<Option<String>> {
        resolve_worker_owner(conn, self.owner.clone(), self.parent_session.as_deref())
    }

    fn build_fact(
        &self,
        conn: &Connection,
        task: &str,
        effective: i64,
        now: i64,
    ) -> rusqlite::Result<Option<Fact>> {
        #[cfg(test)]
        TASK_FACT_BUILDS.with(|count| count.set(count.get() + 1));
        let subject = if let Some(placement) =
            WorkerPlacement::stored_for_task(self.model.as_deref(), self.substrate.as_deref())
        {
            worker_subject(&placement, &self.session)
        } else if self.substrate.as_deref() == Some("thalamus-harness") {
            session_subject("thalamus-harness", "opencode", &self.session)
        } else {
            return Ok(None);
        };
        worker_fact(
            conn,
            subject,
            self.owner(conn)?,
            "mason",
            self.consumer.clone(),
            self.project.clone(),
            effective,
            now,
        )
        .map(|fact| Some(fact.with_job(JobKind::Worker, task)))
    }
}

fn task_session_facts(fact: &Fact, raw: Option<&str>) -> Vec<(Fact, Vec<String>)> {
    let value = raw.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
    task_session_facts_value(fact, value.as_ref())
}

fn task_session_facts_value(
    fact: &Fact,
    value: Option<&serde_json::Value>,
) -> Vec<(Fact, Vec<String>)> {
    let Subject::Session {
        runner,
        harness,
        session,
    } = &fact.subject
    else {
        unreachable!("task facts describe sessions");
    };
    crate::agent_details::task_session_executions_value(unwrap_broca_session(session), value)
        .into_iter()
        .map(|execution| {
            let mut execution_fact = fact.clone();
            if execution.raw_session != unwrap_broca_session(session) {
                execution_fact.subject =
                    session_subject(runner, harness, &wrap_broca_session(&execution.raw_session));
            }
            (execution_fact, execution.run_ids)
        })
        .collect()
}

fn warn_missing_task_project(task: &str) {
    use std::{
        collections::HashSet,
        sync::{LazyLock, Mutex},
    };

    // Repeated writes and new sessions for the same task should not repeat the warning.
    static WARNED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| {
        prefrontal_core::held_memory::lazy("store.projectless_task_warnings", &WARNED)
    });
    if WARNED
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .insert(task.into())
    {
        tracing::warn!(
            task_id = task,
            "worker task has no confirmed project, so its cost facts are recorded without one and count under no project"
        );
    }
}

pub(crate) fn record_task(
    conn: &Connection,
    task: &str,
    raw: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(fact) = task_fact(conn, task, now)? else {
        return Ok(());
    };
    let value = raw.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
    insert(conn, fact.clone())?;
    for (session_fact, runs) in task_session_facts_value(&fact, value.as_ref()) {
        for run in runs {
            record_run(conn, session_fact.clone(), &run, now)?;
        }
    }
    if fact.project_id.is_none() {
        warn_missing_task_project(task);
    }
    Ok(())
}

/// Whether `subject` already has a fact that an insert of a new unsuperseded
/// fact for it would conflict with, which makes that insert a no-op.
fn has_current_fact(conn: &Connection, subject: &Subject) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM attribution_fact WHERE subject_key=?1 AND supersedes IS NULL)",
    )?
    .query_row([key(subject)?], |row| row.get(0))
}

/// A reader snapshot of the task fields and the facts still missing when a run
/// document is written. Each run is attributed by the first write naming it.
pub(crate) struct TaskFactsToRecord {
    fields: Option<TaskFactFields>,
    missing: Option<MissingTaskFacts>,
}

struct MissingTaskFacts {
    fact: Fact,
    /// The task's session fact has no recorded fact yet.
    session: bool,
    /// Each run without a fact, or whose session has none, with the session
    /// fact it is recorded under.
    runs: Vec<(Fact, String)>,
}

pub(crate) fn task_facts_to_record(
    conn: &Connection,
    task: &str,
    value: Option<&serde_json::Value>,
    now: i64,
) -> rusqlite::Result<TaskFactsToRecord> {
    let Some((fields, effective)) = read_task_fact_fields(conn, task)? else {
        return Ok(TaskFactsToRecord {
            fields: None,
            missing: None,
        });
    };
    let Some(fact) = fields.build_fact(conn, task, effective, now)? else {
        return Ok(TaskFactsToRecord {
            fields: Some(fields),
            missing: None,
        });
    };
    let session = !has_current_fact(conn, &fact.subject)?;
    let mut runs = Vec::new();
    for (session_fact, ids) in task_session_facts_value(&fact, value) {
        let session_recorded = if session_fact.subject == fact.subject {
            !session
        } else {
            has_current_fact(conn, &session_fact.subject)?
        };
        for run in ids {
            if !session_recorded
                || !has_current_fact(conn, &run_subject(&session_fact.subject, &run))?
            {
                runs.push((session_fact.clone(), run));
            }
        }
    }
    Ok(TaskFactsToRecord {
        fields: Some(fields),
        missing: Some(MissingTaskFacts {
            fact,
            session,
            runs,
        }),
    })
}

impl TaskFactsToRecord {
    /// Record the prepared facts, or return false so the caller rolls back and
    /// retries on a reader. Compare the source fields without rebuilding the
    /// facts. Inserts another writer made since the read stay no-ops.
    pub(crate) fn record(&self, conn: &Connection, task: &str, now: i64) -> rusqlite::Result<bool> {
        let current = read_task_fact_fields(conn, task)?;
        if current.as_ref().map(|(fields, _)| fields) != self.fields.as_ref() {
            return Ok(false);
        }
        if let (Some((fields, effective)), Some(missing)) = (current, &self.missing) {
            if missing.session || !missing.runs.is_empty() {
                let owner = fields.owner(conn)?;
                let parent = owner
                    .as_deref()
                    .map(|owner| head_session(conn, owner))
                    .transpose()?
                    .flatten();
                if owner != missing.fact.alfonso || parent != missing.fact.parent {
                    return Ok(false);
                }
                // A structural or active-run write can advance time_updated
                // in this transaction. Use that time if started_at is absent.
                if missing.session {
                    let mut fact = missing.fact.clone();
                    fact.effective_from_ms = effective;
                    insert(conn, fact)?;
                }
                for (session_fact, run) in &missing.runs {
                    let mut fact = session_fact.clone();
                    fact.effective_from_ms = effective;
                    record_run(conn, fact, run, now)?;
                }
            }
            if missing.fact.project_id.is_none() {
                warn_missing_task_project(task);
            }
        }
        Ok(true)
    }
}

pub(crate) fn attempt_fact(
    conn: &Connection,
    attempt: &str,
    now: i64,
) -> rusqlite::Result<Option<Fact>> {
    attempt_fact_with_legacy_fallback(conn, attempt, now, true)
}

pub(crate) fn attempt_launch_fact(
    conn: &Connection,
    attempt: &str,
    now: i64,
) -> rusqlite::Result<Option<Fact>> {
    // A consult can save an attempt before routing picks a runner. Don't claim a session on the default runner yet.
    attempt_fact_with_legacy_fallback(conn, attempt, now, false)
}

fn attempt_fact_with_legacy_fallback(
    conn: &Connection,
    attempt: &str,
    now: i64,
    use_legacy_fallback: bool,
) -> rusqlite::Result<Option<Fact>> {
    let source: Option<(String,Option<String>,Option<String>,Option<String>,String,Option<String>,i64,Option<String>)> = conn.prepare_cached(
        "SELECT a.session_id,COALESCE(o.agent_id,po.agent_id),COALESCE(c.caller_session,p.caller_session),
          CASE WHEN c.caller_project_id_provisional=0 THEN c.caller_project_id END,a.consult_kind,
          COALESCE(CASE WHEN json_valid(a.registry_context_json) THEN
            COALESCE(json_extract(a.registry_context_json,'$.member.promptParams.panel_record.request.consumer'),json_extract(a.registry_context_json,'$.consumer')) END,
              CASE a.phase WHEN 'classify' THEN ?2 WHEN 'gather' THEN ?3 END),a.created_at,
           CASE WHEN json_valid(a.registry_context_json) THEN json_extract(a.registry_context_json,'$.workerPlacement') END
         FROM llm_attempt a JOIN consult c ON c.consult_id=a.consult_id
         LEFT JOIN consult p ON c.consult_role='partition_child' AND p.consult_id=c.parent_consult_id
         LEFT JOIN work_owner o ON o.kind='consult' AND o.id=c.consult_id
          LEFT JOIN work_owner po ON po.kind='consult' AND po.id=p.consult_id WHERE a.attempt_id=+?1",
    )?.query_row(
         [attempt, prefrontal_core::module_name!(".athena.classifier"), prefrontal_core::module_name!(".athena.gather")],
          |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?)),
    ).optional()?;
    let Some((session, owner, caller, project, kind, consumer, effective, placement)) = source
    else {
        return Ok(None);
    };
    let placement = placement
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .or_else(|| use_legacy_fallback.then(WorkerPlacement::default));
    let Some(placement) = placement else {
        return Ok(None);
    };
    let owner = resolve_worker_owner(conn, owner, caller.as_deref())?;
    worker_fact(
        conn,
        worker_subject(&placement, &session),
        owner,
        if kind == "spec" || kind == "campaign" {
            "spec_seat"
        } else {
            "athena_seat"
        },
        consumer,
        project,
        effective,
        now,
    )
    .map(|fact| Some(fact.with_job(JobKind::Seat, attempt)))
}

struct SidekickSource {
    agent: Option<String>,
    agent_project: Option<String>,
    started: i64,
    task: Option<String>,
    model: Option<String>,
    route: Option<String>,
    module: Option<String>,
    caller_session: Option<String>,
    caller_runner: Option<String>,
    caller_harness: Option<String>,
    caller_project: Option<String>,
}

pub(crate) fn sidekick_fact(
    conn: &Connection,
    request: &str,
    session: &str,
    now: i64,
) -> rusqlite::Result<Option<Fact>> {
    let source = conn.query_row(
        "SELECT w.agent_id,a.project_id,w.started_at_ms,
           CASE WHEN json_valid(w.request) AND json_type(w.request)='array' THEN
                CASE WHEN json_type(w.request,'$['||(s.task_position-1)||'].explore') IS NOT NULL THEN ?3
                     WHEN json_type(w.request,'$['||(s.task_position-1)||'].map') IS NOT NULL THEN ?4
                      WHEN json_type(w.request,'$['||(s.task_position-1)||'].review') IS NOT NULL THEN ?5 END END,
            COALESCE(s.model_json,CASE WHEN w.session_id=?2 THEN w.model_json END),
            CASE WHEN json_valid(s.resume_json) THEN json_extract(s.resume_json,'$.route') END,
            w.module_id,w.caller_session,w.caller_runner,w.caller_harness,w.caller_project_id
         FROM agent_sidekick_work w LEFT JOIN agent a ON a.agent_id=w.agent_id
         LEFT JOIN agent_sidekick_task_session s ON s.request_id=w.request_id AND s.session_id=?2 WHERE w.request_id=?1",
         [request, session, prefrontal_core::module_name!(".sidekick.explore"), prefrontal_core::module_name!(".sidekick.map"), prefrontal_core::module_name!(".sidekick.review")],
          |r| Ok(SidekickSource {
              agent:r.get(0)?, agent_project:r.get(1)?, started:r.get(2)?, task:r.get(3)?,
              model:r.get(4)?, route:r.get(5)?, module:r.get(6)?, caller_session:r.get(7)?,
              caller_runner:r.get(8)?, caller_harness:r.get(9)?, caller_project:r.get(10)?,
          }),
    ).optional()?;
    let Some(source) = source else {
        return worker_fact(
            conn,
            worker_subject(&WorkerPlacement::default(), session),
            None,
            "sidekick",
            None,
            None,
            now,
            now,
        )
        .map(|fact| Some(fact.with_job(JobKind::Sidekick, request)));
    };
    let placement = model_placement(source.model.as_deref())
        .or_else(|| model_placement(source.route.as_deref()))
        .unwrap_or_default();
    let subject = worker_subject(&placement, session);
    if let Some(agent) = source.agent {
        return worker_fact(
            conn,
            subject,
            Some(agent),
            "sidekick",
            source.task,
            source.agent_project,
            source.started,
            now,
        )
        .map(|fact| Some(fact.with_job(JobKind::Sidekick, request)));
    }
    let (Some(module), Some(caller_session)) = (source.module, source.caller_session) else {
        return Ok(None);
    };
    let (runner, harness) = match (
        source.caller_runner.as_deref(),
        source.caller_harness.as_deref(),
    ) {
        (Some(runner), Some(harness)) => (runner, harness),
        // Magic Context's sessions used Broca before calls stored their placement.
        (None, None) if module == "magic-context" => ("broca", "broca"),
        _ => return Ok(None),
    };
    Ok(Some(
        session_fact(
            subject,
            None,
            Some(session_subject(runner, harness, &caller_session)),
            "sidekick",
            Some(format!("{module}.sidekick")),
            source.caller_project,
            source.started,
            now,
        )
        .with_job(JobKind::Sidekick, request),
    ))
}

pub(crate) fn record_head_runs(
    conn: &Connection,
    agent: &str,
    runs: impl IntoIterator<Item = String>,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(fact) = head_fact(conn, agent, now)?
        .filter(|fact| matches!(&fact.subject,Subject::Session {runner,..} if runner=="broca"))
    {
        for run in runs {
            record_run(conn, fact.clone(), &run, now)?;
        }
    }
    Ok(())
}

fn head_fact(conn: &Connection, agent: &str, now: i64) -> rusqlite::Result<Option<Fact>> {
    let source: Option<(String,String,String,Option<String>,i64)> = conn.query_row(
        "SELECT b.runner_module,b.harness,b.native_session,a.project_id,COALESCE(b.adopted_at_ms,?2)
         FROM runner_head_binding b LEFT JOIN agent a ON a.agent_id=b.agent_id
         WHERE b.agent_id=?1 AND b.adopted_at_ms IS NOT NULL AND b.runner_module IN ('broca','thalamus-harness')",
        params![agent,now], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
    ).optional()?;
    Ok(
        source.map(|(runner, harness, session, project, effective)| {
            session_fact(
                session_subject(&runner, &harness, &session),
                Some(agent.into()),
                None,
                "head",
                None,
                project,
                effective,
                now,
            )
        }),
    )
}

pub(crate) fn record_head(conn: &Connection, agent: &str, now: i64) -> rusqlite::Result<bool> {
    if let Some(fact) = head_fact(conn, agent, now)? {
        return insert(conn, fact);
    }
    Ok(false)
}

// A hired Alfonso uses the same runner binding as a project head. The repair
// includes hirees, even though they are not project or workspace heads.
const LIVE_HEAD_FACT_BINDINGS_SQL: &str = "
    SELECT b.agent_id, b.runner_module, b.harness, b.native_session
    FROM runner_head_binding b INDEXED BY runner_head_binding_narrow
    JOIN agent a ON a.agent_id=b.agent_id
    WHERE b.adopted_at_ms IS NOT NULL AND b.native_session<>''
      AND b.runner_module IN ('broca','thalamus-harness')
      AND a.terminal_reason IS NULL AND a.residence_state='live'
      AND a.residence_harness=b.harness
      AND json_extract(a.residence_address_json,'$.session')=+b.native_session
      AND NOT EXISTS (SELECT 1 FROM entorhinal_residence er WHERE er.agent_id=b.agent_id AND er.status IN ('held_elsewhere','archived'))
      AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=b.agent_id)
      AND NOT EXISTS (SELECT 1 FROM agent other WHERE other.agent_id<>b.agent_id
        AND other.terminal_reason IS NULL AND other.residence_harness=b.harness
        AND json_extract(other.residence_address_json,'$.session')=+b.native_session)";

fn run_subject(session: &Subject, run: &str) -> Subject {
    let Subject::Session { harness, .. } = session else {
        unreachable!("a run's parent is a session");
    };
    Subject::Run {
        harness: harness.clone(),
        run_id: run.into(),
    }
}

pub(crate) const RECORDED_RUN_KEYS_SQL: &str =
    "SELECT subject_key FROM attribution_fact INDEXED BY attribution_fact_subject
    WHERE supersedes IS NULL AND subject_key IN (SELECT value FROM json_each(?1))";

/// A saved journal may predate attribution. Check durable run facts rather than
/// assuming that every turn in the previous journal was recorded.
pub(crate) fn record_unattributed_runs<'a>(
    conn: &Connection,
    session: Fact,
    runs: impl IntoIterator<Item = &'a str>,
) -> rusqlite::Result<()> {
    let runs = runs
        .into_iter()
        .map(|run| Ok((run, key(&run_subject(&session.subject, run))?)))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if runs.is_empty() {
        return Ok(());
    }
    let keys = serde_json::to_string(&runs.iter().map(|(_, key)| key).collect::<Vec<_>>())
        .map_err(json_error)?;
    let mut recorded = conn
        .prepare_cached(RECORDED_RUN_KEYS_SQL)?
        .query_map([keys], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<std::collections::HashSet<_>>>()?;
    for (run, key) in runs {
        if recorded.insert(key) {
            record_run(conn, session.clone(), run, crate::now_ms())?;
        }
    }
    Ok(())
}

fn oneshot_fact(conn: &Connection, session: &str, now: i64) -> rusqlite::Result<Option<Fact>> {
    let source: Option<(i64, Option<String>, Option<String>)> = conn.query_row(
        "SELECT started_at_ms,CASE WHEN json_valid(detail_json) THEN json_extract(detail_json,'$.workerPlacement') END,caller_project_id
         FROM observe_runs WHERE kind='oneshot' AND session_id=?1",
        [session], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).optional()?;
    Ok(source.map(|(effective, placement, project)| {
        let placement: WorkerPlacement = placement
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default();
        session_fact(
            session_subject(&placement.module, &placement.harness, session),
            None,
            None,
            "oneshot",
            None,
            project,
            effective,
            now,
        )
    }))
}

/// Runs inherit the session's current ownership, not mutable launch metadata.
pub(crate) fn record_run(
    conn: &Connection,
    session: Fact,
    run: &str,
    now: i64,
) -> rusqlite::Result<()> {
    record_run_at(conn, session, run, now, now)
}

fn record_run_at(
    conn: &Connection,
    session: Fact,
    run: &str,
    effective: i64,
    now: i64,
) -> rusqlite::Result<()> {
    insert(conn, session.clone())?;
    let current = current(conn, &session.subject)?.expect("session fact was inserted");
    // A seat can continue a previous attempt's session. Its receipt still
    // belongs to the attempt that sent it, even if a newer seat now owns the session.
    let mut fact = if session.job.is_some() && session.job != current.job {
        session.clone()
    } else {
        current
    };
    // Module sidekick runs link directly to the calling session.
    if fact.workload != "sidekick" || fact.alfonso.is_some() || fact.parent.is_none() {
        fact.parent = Some(fact.subject.clone());
    }
    fact.subject = run_subject(&session.subject, run);
    fact.supersedes = None;
    fact.effective_from_ms = effective;
    fact.recorded_at_ms = now;
    insert(conn, fact)?;
    Ok(())
}

pub(crate) fn resolve_project(
    conn: &Connection,
    session: Fact,
    project: &str,
    now: i64,
) -> rusqlite::Result<()> {
    insert(conn, session.clone())?;
    let fact = current(conn, &session.subject)?.expect("session fact was inserted");
    supersede_project(conn, fact, project, now)?;
    Ok(())
}

fn supersede_project(
    conn: &Connection,
    mut fact: Fact,
    project: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    if fact.project_id.is_none() {
        fact.supersedes = Some(fact.fact_id.clone());
        fact.project_id = Some(project.into());
        fact.recorded_at_ms = now;
        return insert(conn, fact);
    }
    Ok(false)
}

pub(crate) fn resolve_head_project(
    conn: &Connection,
    agent: &str,
    project: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    let (Some(project), Some(mut fact)) = (project, head_fact(conn, agent, now)?) else {
        return Ok(());
    };
    fact.project_id = None;
    resolve_project(conn, fact, project, now)?;
    Ok(())
}

fn confirm_task_project(conn: &Connection, task: &str, now: i64) -> rusqlite::Result<()> {
    let Some(mut primary) = task_fact(conn, task, now)? else {
        return Ok(());
    };
    let Some(project) = primary.project_id.take() else {
        return Ok(());
    };
    resolve_project(conn, primary.clone(), &project, now)?;
    let task = conn.query_row(
        "SELECT * FROM manager_task WHERE background_task_id=?1",
        [task],
        |row| crate::payload_archive::full_task(conn, row),
    )?;
    let task = crate::payload_archive::hydrate(conn, task)?;
    for (session, _) in task_session_facts(&primary, task.substrate_run_json.as_deref()) {
        if session.subject != primary.subject {
            if let Some(fact) = current(conn, &session.subject)? {
                supersede_project(conn, fact, &project, now)?;
            }
        }
        for run in session_run_keys(conn, &session.subject)? {
            if let Some(fact) = current_by_key(conn, &run)? {
                if fact.parent.as_ref() == Some(&session.subject) && fact.workload == "mason" {
                    supersede_project(conn, fact, &project, now)?;
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn confirm_project(
    conn: &Connection,
    role: crate::ProvisionalIdentityRole,
    record: &str,
    project: &str,
    now: i64,
) -> rusqlite::Result<()> {
    use crate::ProvisionalIdentityRole;
    let mut sessions = Vec::new();
    match role {
        ProvisionalIdentityRole::ManagerTaskParent | ProvisionalIdentityRole::TaskWorktree => {
            return confirm_task_project(conn, record, now);
        }
        ProvisionalIdentityRole::ConsultCaller => {
            let attempts=conn.prepare("SELECT attempt_id FROM llm_attempt WHERE consult_id=?1 ORDER BY created_at,attempt_id")?
                .query_map([record],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            for attempt in attempts {
                if let Some(fact) = attempt_fact(conn, &attempt, now)? {
                    sessions.push(fact);
                }
            }
        }
        _ => {}
    }
    for mut fact in sessions {
        fact.project_id = None;
        resolve_project(conn, fact, project, now)?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Catch up only missing session subjects; the fact log also serves as the
    /// durable record that the publication was queued in the outbox.
    pub fn repair_live_head_attribution(&self, now: i64) -> Result<usize, CoreStoreError> {
        let missing = self.with_read(|conn| {
            let mut query = conn.prepare_cached(LIVE_HEAD_FACT_BINDINGS_SQL)?;
            let mut rows = query.query([])?;
            let mut missing = Vec::new();
            while let Some(row) = rows.next()? {
                let runner: String = row.get(1)?;
                let harness: String = row.get(2)?;
                let session: String = row.get(3)?;
                if !has_current_fact(conn, &session_subject(&runner, &harness, &session))? {
                    missing.push((row.get::<_, String>(0)?, runner, harness, session));
                }
            }
            Ok(missing)
        })?;
        let still_live = format!(
            "SELECT EXISTS(SELECT 1 FROM ({LIVE_HEAD_FACT_BINDINGS_SQL})
             WHERE agent_id=?1 AND runner_module=?2 AND harness=?3 AND native_session=?4)"
        );
        let mut inserted = 0;
        for (agent, runner, harness, session) in missing {
            inserted += usize::from(self.with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                // Recheck because the agent may have moved or retired since the read.
                let matches: bool = tx
                    .prepare_cached(&still_live)?
                    .query_row(params![agent, runner, harness, session], |row| row.get(0))?;
                let changed = matches && record_head(&tx, &agent, now)?;
                tx.commit()?;
                Ok(changed)
            })?);
        }
        Ok(inserted)
    }

    pub fn record_attribution_run_for_session(
        &self,
        session: &str,
        run: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let fact = match oneshot_fact(&tx, session, now)? {
                Some(fact) => Some(current(&tx, &fact.subject)?.unwrap_or(fact)),
                None => current(&tx, &session_subject("broca", "broca", session))?,
            };
            if let Some(fact) = fact {
                record_run(&tx, fact, run, now)?;
            }
            tx.commit()
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }
    pub fn attribution_read(&self, after: i64, limit: usize) -> Result<Page, CoreStoreError> {
        self.attribution_read_with_job_facts(after, limit, false)
    }

    pub fn attribution_read_with_job_facts(
        &self,
        after: i64,
        limit: usize,
        job_facts: bool,
    ) -> Result<Page, CoreStoreError> {
        // with_read pins one snapshot for both the high watermark and the page.
        self.with_read(|conn| {
            let through = conn.query_row(
                "SELECT COALESCE(MAX(seq),0) FROM attribution_fact",
                [],
                |row| row.get(0),
            )?;
            let mut stmt = conn.prepare(
                "SELECT body_json FROM attribution_fact WHERE seq>?1 ORDER BY seq LIMIT ?2",
            )?;
            let mut facts = stmt
                .query_map(
                    params![after, crate::sql_int::bind(limit.clamp(1, 1000))?],
                    |row| {
                        let body: String = row.get(0)?;
                        serde_json::from_str::<Fact>(&body).map_err(json_error)
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next = facts
                .last()
                .map(|fact| fact.seq)
                .unwrap_or(after)
                .to_string();
            if !job_facts {
                // Count every scanned sequence so a page containing only jobs
                // still advances a reader that has not opted into job subjects.
                facts.retain(|fact| !matches!(fact.subject, Subject::Job { .. }));
            }
            Ok(Page {
                facts,
                next,
                through,
            })
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_created_heads_session_keeps_its_own_name() {
        use super::{unwrap_broca_session, wrap_broca_session};
        for own in [
            "alfonso:head:agent_1",
            "alfonso:head:agent_1:7",
            "ses_imported",
            "bg_1",
            "sidekick-1",
        ] {
            assert_eq!(unwrap_broca_session(own), own);
            assert_eq!(unwrap_broca_session(&wrap_broca_session(own)), own);
        }
    }

    use super::*;

    fn store(label: &str) -> AlfonsoCoreStore {
        let dir = crate::ScratchDir::new(label);
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            label,
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(dir)
    }

    #[test]
    fn live_head_attribution_catch_up_records_missing_session_once() {
        let store = store("live-head-attribution-catch-up");
        let head = "repair-head";
        let session = "alfonso:head:repair-head";
        let machine = store.ensure_local_machine_binding().unwrap();
        store
            .register_inbox_test_head("pending-head", "broca", "alfonso:head:pending-head")
            .unwrap();
        store
            .register_inbox_test_head("old-head", "broca", "alfonso:head:replacement")
            .unwrap();
        store.with_board_write_for_test(|conn| {
            conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,
                residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,
                created_at_ms,updated_at_ms) VALUES(?1,?1,'fixture','hiree','project-repair-head',
                ?2,'broca',json_object('session',?3),1,'live',1,1)",
                params![head, machine.machine_id, session])?;
            conn.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
                model_json,plan_json,plan_identity,created_at_ms,updated_at_ms,adopted_at_ms) VALUES
                (?1,'broca','broca',?2,'/private','{}','{}','plan',1,1,1),
                ('pending-head','broca','broca','alfonso:head:pending-head','/private','{}','{}','plan',1,1,NULL),
                ('old-head','broca','broca','alfonso:head:old-head','/private','{}','{}','plan',1,1,1)",
                params![head, session])?;
            Ok(())
        }).unwrap();
        assert!(store.attribution_read(0, 100).unwrap().facts.is_empty());

        assert_eq!(store.repair_live_head_attribution(10).unwrap(), 1);
        let first = store.attribution_read(0, 100).unwrap();
        let [fact] = first.facts.as_slice() else {
            panic!("expected one fact: {:?}", first.facts)
        };
        assert_eq!(fact.subject, session_subject("broca", "broca", session));
        assert_eq!(fact.alfonso.as_deref(), Some(head));
        assert_eq!(fact.workload, "head");
        assert_eq!(fact.project_id.as_deref(), Some("project-repair-head"));
        assert_eq!(fact.effective_from_ms, 1);
        assert_eq!(fact.recorded_at_ms, 10);

        assert_eq!(store.repair_live_head_attribution(20).unwrap(), 0);
        assert_eq!(store.attribution_read(0, 100).unwrap().facts, first.facts);
        let outbox_count: i64 = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM bus_outbox WHERE family='attribution' AND object_key=?1",
                    [&fact.fact_id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(outbox_count, 1);
    }

    #[test]
    fn attribution_worker_session_and_run_use_recorded_placement() {
        use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

        let store = store("attribution-worker-placement");
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_placed".into(),
                    substrate: Some("broca".into()),
                    model_json: Some(
                        r#"{"runner":{"module":"thalamus-harness","harness":"opencode2"}}"#.into(),
                    ),
                    task_state: Some("starting".into()),
                    status_snapshot: "starting".into(),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        store
            .set_task_session("bg_placed", "bg_placed", task.row_version, 20)
            .unwrap();
        store
            .set_task_substrate_run_json(
                "bg_placed",
                Some(r#"{"mason_initial_run_id":"run-placed"}"#),
                30,
            )
            .unwrap();

        let facts = store.attribution_read(0, 500).unwrap().facts;
        let session = session_subject("thalamus-harness", "opencode2", "alfonso:bg_placed");
        assert_eq!(facts.len(), 2);
        assert_eq!(facts[0].subject, session);
        assert_eq!(facts[1].parent.as_ref(), Some(&session));
        for fact in &facts {
            assert_eq!(
                serde_json::to_value(fact).unwrap()["job"],
                serde_json::json!({"kind":"worker", "id":"bg_placed"}),
                "the session and its run must carry the same job"
            );
        }
        assert_eq!(
            facts[1].subject,
            Subject::Run {
                harness: "opencode2".into(),
                run_id: "run-placed".into(),
            }
        );
    }

    #[test]
    fn attribution_recording_hooks_are_atomic_idempotent_and_copy_bound_session_ids() {
        use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
        let store = store("attribution-hooks");
        let head = "ses_0000006789abcdef0123456789abcdef";
        store.with_conn(|conn|conn.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms) VALUES('head','thalamus-harness','claude-code',?1,'/private/root','{}','{}','plan',1,1)",[head])).unwrap();
        assert!(store.mark_runner_head_adopted("head", "plan", 10).unwrap());
        assert!(store.mark_runner_head_adopted("head", "plan", 11).unwrap());
        assert_eq!(store.attribution_read(0, 500).unwrap().facts.len(), 1);
        store
            .bind_agent_sidekick_work("missing-request", "not-a-bound-session", "{}")
            .unwrap();
        assert_eq!(store.attribution_read(0, 500).unwrap().facts.len(), 1);
        let input = RecordTaskInput {
            background_task_id: "mason-task".into(),
            substrate: Some("broca".into()),
            parent_session_id: Some(head.into()),
            parent_directory: Some("/private/root".into()),
            status_snapshot: "starting".into(),
            task_state: Some("starting".into()),
            routing_json: Some(
                serde_json::json!({"consumer": prefrontal_core::module_name!(".mason")})
                    .to_string(),
            ),
            ..Default::default()
        };
        let identity =
            crate::ProjectIdentitySnapshot::new("/private/root", "project", true, Some(1)).unwrap();
        let task = store
            .record_task_with_parent_identity(&input, Some(&identity), 12)
            .unwrap();
        store.with_conn(|conn|conn.execute_batch("CREATE TEMP TRIGGER attribution_injected_failure BEFORE INSERT ON attribution_fact BEGIN SELECT RAISE(ABORT,'injected'); END;")).unwrap();
        assert!(store
            .set_task_session("mason-task", "worker", task.row_version, 20)
            .is_err());
        assert!(store
            .get_task("mason-task")
            .unwrap()
            .unwrap()
            .session_id
            .is_none());
        store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER attribution_injected_failure;"))
            .unwrap();
        store
            .set_task_session("mason-task", "worker", task.row_version, 20)
            .unwrap();
        store
            .set_task_substrate_run_json(
                "mason-task",
                Some(r#"{"mason_initial_run_id":"run-mason"}"#),
                30,
            )
            .unwrap();
        store
            .set_task_substrate_run_json(
                "mason-task",
                Some(r#"{"mason_initial_run_id":"run-mason"}"#),
                31,
            )
            .unwrap();
        assert!(store
            .clear_provisional_project_id(
                crate::ProvisionalIdentityRole::ManagerTaskParent,
                "mason-task",
                "project",
                1
            )
            .unwrap());
        assert!(!store
            .clear_provisional_project_id(
                crate::ProvisionalIdentityRole::ManagerTaskParent,
                "mason-task",
                "project",
                1
            )
            .unwrap());
        store
            .record_agent_sidekick_request(
                "sidekick",
                "head",
                "private name",
                None,
                r#"[{"explore":"private prompt"}]"#,
                40,
            )
            .unwrap();
        store
            .bind_agent_sidekick_task_session("sidekick", 1, "lane", "{}")
            .unwrap();
        store
            .bind_agent_sidekick_task_session("sidekick", 1, "lane", "{}")
            .unwrap();
        store
            .save_sidekick_lane_journal(
                "sidekick",
                "lane",
                r#"{"turns":[{"send_id":"send","run_id":"run-lane"}]}"#,
                false,
            )
            .unwrap();
        store
            .start_observe_run_with_attribution(
                "oneshot",
                "one",
                "wire-one",
                "/private/root",
                "model",
                50,
                Some("project"),
                None,
            )
            .unwrap();
        store
            .start_observe_run_with_attribution(
                "oneshot",
                "one",
                "wire-one",
                "/private/root",
                "model",
                51,
                Some("project"),
                None,
            )
            .unwrap();
        store
            .record_attribution_run_for_session("wire-one", "run-one", 60)
            .unwrap();
        store
            .record_attribution_run_for_session("wire-one", "run-one", 61)
            .unwrap();
        let page = store.attribution_read(0, 500).unwrap();
        assert_eq!(page.facts.len(), 9);
        assert_eq!(
            page.facts[1].parent,
            Some(session_subject("thalamus-harness", "claude-code", head))
        );
        assert_eq!(page.facts[1].project_id, None);
        assert_eq!(
            page.facts[1].task.as_deref(),
            Some(prefrontal_core::module_name!(".mason"))
        );
        assert_eq!(
            page.facts[2].parent,
            Some(session_subject("broca", "broca", "alfonso:worker"))
        );
        assert_eq!(page.facts[2].workload, "mason");
        assert_eq!(
            page.facts[3].supersedes.as_ref(),
            Some(&page.facts[1].fact_id)
        );
        assert_eq!(page.facts[3].project_id.as_deref(), Some("project"));
        assert_eq!(
            page.facts[4].supersedes.as_ref(),
            Some(&page.facts[2].fact_id)
        );
        assert_eq!(page.facts[4].project_id.as_deref(), Some("project"));
        let lane = session_subject("broca", "broca", "alfonso:lane");
        assert_eq!(page.facts[5].subject, lane);
        assert_eq!(
            page.facts[5].parent,
            Some(session_subject("thalamus-harness", "claude-code", head))
        );
        assert_eq!(page.facts[6].subject, run_subject(&lane, "run-lane"));
        assert_eq!(page.facts[6].parent, Some(lane));
        for fact in &page.facts[5..=6] {
            assert_eq!(fact.alfonso.as_deref(), Some("head"));
            assert_eq!(fact.workload, "sidekick");
            assert_eq!(
                fact.task.as_deref(),
                Some(prefrontal_core::module_name!(".sidekick.explore"))
            );
        }
        assert_eq!(page.facts[7].parent, None);
        let body = serde_jcs::to_string(&page.facts).unwrap();
        for forbidden in ["/private/root", "private name", "private prompt", "model"] {
            assert!(!body.contains(forbidden));
        }
    }

    #[test]
    fn attribution_ids_differ_across_stores_copies_and_reopens() {
        let source = store("attribution-id-source");
        let other = store("attribution-id-other");
        for store in [&source, &other] {
            store
                .with_conn(|conn| insert(conn, session("first")))
                .unwrap();
        }
        let first = source.attribution_read(0, 1).unwrap().facts.remove(0);
        let other_first = other.attribution_read(0, 1).unwrap().facts.remove(0);
        assert_eq!(first.seq, other_first.seq);
        assert_ne!(first.fact_id, other_first.fact_id);
        assert_eq!(
            first.fact_id,
            format!("attr:{}:20", source.change_feed().incarnation())
        );
        assert!(first.fact_id.len() <= 128);

        let dir = crate::ScratchDir::new("attribution-id-copy");
        let path = dir.join("copy.db");
        source
            .with_conn(|conn| {
                conn.execute("VACUUM main INTO ?1", [path.to_string_lossy().as_ref()])
            })
            .unwrap();
        source
            .with_conn(|conn| insert(conn, session("after-backup")))
            .unwrap();
        let after_backup = source.attribution_read(20, 1).unwrap().facts.remove(0);
        assert_eq!(
            after_backup.fact_id,
            format!("attr:{}:21", source.change_feed().incarnation())
        );
        let descriptor = crate::dev_descriptor("attribution-id-source", path.to_string_lossy());
        let copied = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert_eq!(
            copied.attribution_read(0, 1).unwrap().facts,
            [first.clone()]
        );
        copied
            .with_conn(|conn| insert(conn, session("after-restore")))
            .unwrap();
        // The clock stands still here, so only the ids tell these two apart.
        let after_restore = copied.attribution_read(20, 1).unwrap().facts.remove(0);
        assert_eq!(after_restore.seq, after_backup.seq);
        assert_ne!(after_restore.fact_id, after_backup.fact_id);
        assert_eq!(
            after_restore.fact_id,
            format!("attr:{}:21", copied.change_feed().incarnation())
        );
        let open_id = copied.change_feed().incarnation().to_owned();
        drop(copied);
        let reopened = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert_ne!(reopened.change_feed().incarnation(), open_id);
        assert_eq!(
            reopened.attribution_read(20, 1).unwrap().facts,
            [after_restore]
        );
        // The source gave out more numbers than the copy knows. A later fact is still found by a
        // reader that has read all of them.
        source
            .with_conn(|conn| insert(conn, session("second-after-backup")))
            .unwrap();
        let read_through = source.attribution_read(0, 100).unwrap().through;
        let mut later = session("after-reopen");
        later.recorded_at_ms = 100;
        reopened.with_conn(|conn| insert(conn, later)).unwrap();
        assert_eq!(
            reopened.attribution_read(read_through, 1).unwrap().facts[0].fact_id,
            format!("attr:{}:100", reopened.change_feed().incarnation())
        );
    }

    // A timing measurement for the one-time rebuild on a live-sized table, not a
    // behaviour check (the small migration test covers that). Run it by name when
    // the migration or the table's shape changes.
    #[test]
    fn attribution_legacy_sources_write_two_facts_on_run_or_project_confirmation() {
        use prefrontal_core::manager::task_record::RecordTaskInput;
        let store = store("attribution-legacy");
        let input = RecordTaskInput {
            background_task_id: "legacy-task".into(),
            substrate: Some("broca".into()),
            parent_directory: Some("/private/root".into()),
            status_snapshot: "starting".into(),
            task_state: Some("starting".into()),
            ..Default::default()
        };
        let identity =
            crate::ProjectIdentitySnapshot::new("/private/root", "project", true, Some(1)).unwrap();
        store
            .record_task_with_parent_identity(&input, Some(&identity), 10)
            .unwrap();
        store.with_conn(|conn| {
            conn.execute("UPDATE manager_task SET session_id='legacy-session' WHERE background_task_id='legacy-task'",[])?;
            conn.execute("INSERT INTO observe_runs(kind,run_key,session_id,project_root,model,started_at_ms,state,detail_json) VALUES('oneshot','legacy-one','legacy-one','/private/root','model',1,'running','{}')",[])?;
            Ok(())
        }).unwrap();
        assert!(store
            .clear_provisional_project_id(
                crate::ProvisionalIdentityRole::ManagerTaskParent,
                "legacy-task",
                "project",
                1
            )
            .unwrap());
        store
            .record_attribution_run_for_session("legacy-one", "legacy-run", 30)
            .unwrap();
        let page = store.attribution_read(0, 500).unwrap();
        assert_eq!(page.facts.len(), 4);
        assert_eq!(page.facts[0].project_id, None);
        assert_eq!(
            page.facts[1].supersedes.as_ref(),
            Some(&page.facts[0].fact_id)
        );
        assert_eq!(page.facts[2].workload, "oneshot");
        assert_eq!(page.facts[3].parent, Some(page.facts[2].subject.clone()));
    }

    #[test]
    fn attribution_confirming_provisional_mason_corrects_session_and_existing_runs() {
        use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
        let store = store("attribution-provisional-run");
        let input = RecordTaskInput {
            background_task_id: "mason".into(),
            substrate: Some("broca".into()),
            status_snapshot: "starting".into(),
            worktree_json: Some(r#"{"repoRoot":"/repo","projectIdHint":"not-authority","projectId":"project","projectIdProvisional":true,"projectIdProvisionalSince":1}"#.into()),
            ..Default::default()
        };
        let task = store
            .record_task_with_parent_identity(&input, None, 10)
            .unwrap();
        store
            .set_task_session("mason", "worker", task.row_version, 20)
            .unwrap();
        store
            .set_task_substrate_run_json("mason", Some(r#"{"mason_initial_run_id":"run"}"#), 30)
            .unwrap();
        let original = store.attribution_read(0, 20).unwrap();
        assert_eq!(original.facts.len(), 2);
        assert!(original.facts.iter().all(|fact| fact.project_id.is_none()));
        assert!(store
            .clear_provisional_project_id(
                crate::ProvisionalIdentityRole::TaskWorktree,
                "mason",
                "project",
                1
            )
            .unwrap());

        let corrected = store.attribution_read(original.through, 20).unwrap();
        for fact in original.facts {
            let correction = corrected
                .facts
                .iter()
                .find(|candidate| candidate.subject == fact.subject)
                .expect("each provisional subject is superseded");
            assert_eq!(correction.project_id.as_deref(), Some("project"));
            assert_eq!(
                correction.supersedes.as_deref(),
                Some(fact.fact_id.as_str())
            );
            assert_eq!(correction.effective_from_ms, fact.effective_from_ms);
        }
    }

    fn session(id: &str) -> Fact {
        session_fact(
            session_subject("broca", "claude-code", id),
            Some("agent".into()),
            Some(session_subject("thalamus-harness", "opencode", "parent")),
            "mason",
            Some(prefrontal_core::module_name!(".mason").into()),
            None,
            10,
            20,
        )
    }

    #[test]
    fn attribution_log_counts_on_from_the_recording_time_and_replays_do_not_allocate() {
        let dir = crate::ScratchDir::new("attribution-outbox-atomic");
        let _store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "attribution-outbox-atomic",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let conn = Connection::open(dir.join("store.db")).unwrap();
        install_open_id(&conn, _store.change_feed().incarnation()).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        assert!(insert(&tx, session("ses_0000006789abcdef0123456789abcdef")).unwrap());
        assert!(!insert(&tx, session("ses_0000006789abcdef0123456789abcdef")).unwrap());
        assert!(insert(&tx, session("other")).unwrap());
        tx.commit().unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        insert(&tx, session("rolled-back")).unwrap();
        tx.rollback().unwrap();
        insert(&conn, session("third")).unwrap();
        let seqs: Vec<i64> = conn
            .prepare("SELECT seq FROM attribution_fact ORDER BY seq")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(seqs, vec![20, 21, 22]);
        let rows: Vec<(String, String)> = conn.prepare("SELECT msg_id,payload_json FROM bus_outbox WHERE family='attribution' ORDER BY outbox_seq").unwrap()
            .query_map([], |r| Ok((r.get(0)?,r.get(1)?))).unwrap().collect::<Result<_,_>>().unwrap();
        assert_eq!(rows.len(), 3);
        for (index, (id, body)) in rows.iter().enumerate() {
            assert_eq!(
                id,
                &format!("attr:{}:{}", _store.change_feed().incarnation(), index + 20)
            );
            let stored: String = conn
                .query_row(
                    "SELECT body_json FROM attribution_fact WHERE fact_id=?1",
                    [id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(body, &stored);
        }
        conn.execute_batch("CREATE TEMP TRIGGER fail_attribution_outbox BEFORE INSERT ON bus_outbox WHEN NEW.family='attribution' BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        assert!(insert(&tx, session("outbox-rollback")).is_err());
        tx.rollback().unwrap();
        assert!(current(&conn, &session("outbox-rollback").subject)
            .unwrap()
            .is_none());
        assert!(conn
            .execute(
                "UPDATE attribution_fact SET body_json='{}' WHERE seq=20",
                []
            )
            .is_err());
        let fact = current(
            &conn,
            &session("ses_0000006789abcdef0123456789abcdef").subject,
        )
        .unwrap()
        .unwrap();
        let body = serde_jcs::to_string(&fact).unwrap();
        assert!(body.len() < 4096);
        let value = serde_json::to_value(fact).unwrap();
        assert_eq!(
            value["subject"],
            serde_json::json!({"kind":"session","runner":"broca","harness":"claude-code","session":"ses_0000006789abcdef0123456789abcdef"})
        );
        assert_eq!(value["parent"]["runner"], "thalamus-harness");
        assert!(value.get("path").is_none());
        assert!(value.get("name").is_none());
        assert!(value.get("text").is_none());
    }

    #[test]
    fn attribution_run_and_correction_first_record_missing_session_and_keep_linear_chain() {
        let dir = crate::ScratchDir::new("attribution-outbox-chain");
        let _store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "attribution-outbox-chain",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let conn = Connection::open(dir.join("store.db")).unwrap();
        install_open_id(&conn, _store.change_feed().incarnation()).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        record_run(&tx, session("run-session"), "run", 30).unwrap();
        record_run(&tx, session("run-session"), "run", 40).unwrap();
        assert_eq!(
            tx.query_row("SELECT COUNT(*) FROM attribution_fact", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            2
        );
        let run = current(
            &tx,
            &Subject::Run {
                harness: "claude-code".into(),
                run_id: "run".into(),
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(run.parent, Some(session("run-session").subject));
        assert_eq!(run.workload, "mason");
        assert_eq!(run.effective_from_ms, 30);
        resolve_project(&tx, session("correction-session"), "project", 50).unwrap();
        resolve_project(&tx, session("correction-session"), "project", 60).unwrap();
        assert_eq!(
            tx.query_row("SELECT COUNT(*) FROM attribution_fact", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            4
        );
        let correction = current(&tx, &session("correction-session").subject)
            .unwrap()
            .unwrap();
        assert_eq!(
            correction.supersedes,
            Some(format!("attr:{}:31", _store.change_feed().incarnation()))
        );
        assert_eq!(correction.project_id.as_deref(), Some("project"));
        assert_eq!(correction.effective_from_ms, 10);
        let mut fork = correction.clone();
        fork.project_id = Some("different".into());
        assert!(!insert(&tx, fork).unwrap());
        assert_eq!(
            tx.query_row(
                "SELECT COUNT(*) FROM bus_outbox WHERE family='attribution'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            4
        );
        tx.commit().unwrap();
    }

    #[test]
    fn attribution_read_pages_3000_facts_across_transactions_and_concurrent_appends() {
        let dir = crate::ScratchDir::new("attribution-paging");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "attribution-paging",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(dir);
        let empty = store.attribution_read(0, 500).unwrap();
        assert!(empty.facts.is_empty());
        assert_eq!((empty.next.as_str(), empty.through), ("0", 0));
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                for i in 1..=498 {
                    insert(&tx, session(&format!("session-{i}")))?;
                }
                tx.commit()?;
                let tx = conn.unchecked_transaction()?;
                for i in 499..=503 {
                    insert(&tx, session(&format!("session-{i}")))?;
                }
                tx.commit()?;
                let tx = conn.unchecked_transaction()?;
                for i in 504..=3000 {
                    insert(&tx, session(&format!("session-{i}")))?;
                }
                tx.commit()
            })
            .unwrap();
        let first = store.attribution_read(0, 500).unwrap();
        // The first fact is numbered from its recording time, 20.
        assert_eq!(first.through, 3019);
        assert_eq!(first.next, "519");
        assert_eq!(first.facts.last().unwrap().seq, 519);
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                insert(&tx, session("appended-during-paging"))?;
                tx.commit()
            })
            .unwrap();
        let mut seen: Vec<_> = first.facts.iter().map(|f| f.seq).collect();
        let mut after = 519;
        loop {
            let page = store.attribution_read(after, 500).unwrap();
            assert_eq!(page.through, 3020);
            if page.facts.is_empty() {
                assert_eq!(page.next, after.to_string());
                break;
            }
            seen.extend(page.facts.iter().map(|f| f.seq));
            after = page.next.parse().unwrap();
        }
        assert_eq!(seen, (20..=3020).collect::<Vec<_>>());
        assert_eq!(store.attribution_read(0, 0).unwrap().facts.len(), 1);
        assert_eq!(
            store.attribution_read(0, usize::MAX).unwrap().facts.len(),
            1000
        );
        store
            .with_read(|conn| {
                assert!(
                    conn.query_row(
                        "SELECT MAX(length(CAST(body_json AS BLOB))) FROM attribution_fact",
                        [],
                        |r| r.get::<_, i64>(0)
                    )? < 4096
                );
                Ok(())
            })
            .unwrap();
    }
}
