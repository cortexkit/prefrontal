use super::{attempt_fact, current, head_session, insert, session_fact, sidekick_fact};
use super::{Fact, JobKind, JobStatus, Subject};
use rusqlite::{functions::FunctionFlags, Connection, OptionalExtension};

#[cfg(test)]
#[path = "attribution_jobs_tests.rs"]
mod tests;

fn status(state: &str, reason: Option<&str>) -> Option<JobStatus> {
    match state {
        "completed" | "settled" | "replied" | "answered" | "done" => Some(JobStatus::Succeeded),
        "error" | "failed" | "dead" | "lost" | "timed_out" | "timeout" => Some(JobStatus::Failed),
        "cancelled" | "canceled" | "superseded" | "owner_stop" | "session_ended" => {
            Some(JobStatus::Stopped)
        }
        "interrupt" => Some(match reason {
            Some("owner_pause" | "owner_stop" | "owner_abort" | "cancelled" | "canceled") => {
                JobStatus::Stopped
            }
            _ => JobStatus::Failed,
        }),
        _ => None,
    }
}

fn subject(kind: JobKind, id: &str) -> Subject {
    Subject::Job {
        job_kind: kind,
        id: id.into(),
    }
}

fn start(
    conn: &Connection,
    mut fact: Fact,
    title: Option<String>,
    now: i64,
) -> rusqlite::Result<()> {
    fact.job = None;
    fact.title = title.filter(|title| !title.trim().is_empty());
    fact.started_at_ms = Some(now);
    fact.effective_from_ms = now;
    insert(conn, fact)?;
    Ok(())
}

pub(crate) fn start_worker(conn: &Connection, id: &str, now: i64) -> rusqlite::Result<()> {
    let subject = subject(JobKind::Worker, id);
    if current(conn, &subject)?.is_some() {
        return Ok(());
    }
    let (owner, parent, task, project, title): (Option<String>, Option<String>, Option<String>, Option<String>, Option<String>) = conn.prepare_cached(
        "SELECT o.agent_id,t.parent_session_id,
          CASE WHEN json_valid(t.routing_json) THEN json_extract(t.routing_json,'$.consumer') END,
          CASE WHEN json_valid(t.worktree_json) AND json_extract(t.worktree_json,'$.projectId') IS NOT NULL
                 THEN CASE WHEN json_extract(t.worktree_json,'$.projectIdProvisional')=0 THEN json_extract(t.worktree_json,'$.projectId') END
               WHEN t.parent_project_id_provisional=0 THEN t.parent_project_id END,
          (SELECT wi.title FROM work_item_executions x JOIN work_items wi ON wi.id=x.work_item_id
           WHERE x.background_task_id=t.background_task_id AND x.adoption_state IS NULL)
         FROM manager_task t LEFT JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id
         WHERE t.background_task_id=?1",
    )?.query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))?;
    let owner = super::resolve_worker_owner(conn, owner, parent.as_deref())?;
    let parent = owner
        .as_deref()
        .map(|id| head_session(conn, id))
        .transpose()?
        .flatten();
    start(
        conn,
        session_fact(subject, owner, parent, "mason", task, project, now, now),
        title,
        now,
    )
}

pub(crate) fn start_seat(conn: &Connection, id: &str, now: i64) -> rusqlite::Result<()> {
    let subject = subject(JobKind::Seat, id);
    if current(conn, &subject)?.is_some() {
        return Ok(());
    }
    let Some(mut fact) = attempt_fact(conn, id, now)? else {
        return Ok(());
    };
    let title: Option<String> = conn
        .prepare_cached(
            "SELECT CASE WHEN json_valid(c.prompt_json) THEN
            COALESCE(NULLIF(trim(json_extract(c.prompt_json,'$.title')),''),
                     NULLIF(trim(json_extract(c.prompt_json,'$.draftTitle')),'')) END
         FROM llm_attempt a JOIN consult c USING(consult_id) WHERE a.attempt_id=?1",
        )?
        .query_row([id], |r| r.get(0))?;
    let session = fact.subject.clone();
    let mut launch = fact.clone();
    launch.subject = subject;
    start(conn, launch, title, now)?;
    // Successive seats may send into the same retained runner session.
    if let Some(previous) = current(conn, &session)? {
        if previous.job == fact.job {
            return Ok(());
        }
        fact.supersedes = Some(previous.fact_id);
    }
    fact.effective_from_ms = now;
    insert(conn, fact)?;
    Ok(())
}

pub(crate) fn start_sidekick(conn: &Connection, id: &str, now: i64) -> rusqlite::Result<()> {
    let Some(mut fact) = sidekick_fact(conn, id, "", now)? else {
        return Ok(());
    };
    let title = conn
        .query_row(
            "SELECT title FROM agent_sidekick_work WHERE request_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?;
    fact.subject = subject(JobKind::Sidekick, id);
    start(conn, fact, title, now)
}

fn edge(
    conn: &Connection,
    kind: JobKind,
    id: &str,
    outcome: Option<JobStatus>,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(mut fact) = current(conn, &subject(kind, id))? else {
        // A task that never reached dispatch (or predates job facts) has no start to supersede.
        return Ok(());
    };
    if fact.ended_at_ms.is_some() == outcome.is_some() {
        return Ok(());
    }
    fact.supersedes = Some(fact.fact_id.clone());
    fact.ended_at_ms = outcome.map(|_| now);
    fact.status = outcome;
    fact.effective_from_ms = now;
    fact.recorded_at_ms = now;
    insert(conn, fact)?;
    Ok(())
}

pub(crate) fn install(conn: &Connection) -> rusqlite::Result<()> {
    conn.create_scalar_function(
        "attribution_job_status",
        2,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let state: Option<String> = ctx.get(0)?;
            let reason: Option<String> = ctx.get(1)?;
            Ok(state
                .as_deref()
                .and_then(|state| status(state, reason.as_deref()))
                .map(|outcome| match outcome {
                    JobStatus::Succeeded => 1_i64,
                    JobStatus::Failed => 2,
                    JobStatus::Stopped => 3,
                }))
        },
    )?;
    conn.create_scalar_function(
        "attribution_job_edge",
        4,
        FunctionFlags::SQLITE_UTF8,
        |ctx| {
            let kind = match ctx.get::<i64>(0)? {
                1 => JobKind::Worker,
                2 => JobKind::Seat,
                3 => JobKind::Sidekick,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            let outcome = match ctx.get::<Option<i64>>(2)? {
                None => None,
                Some(1) => Some(JobStatus::Succeeded),
                Some(2) => Some(JobStatus::Failed),
                Some(3) => Some(JobStatus::Stopped),
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            // SAFETY: the writer executes this trigger synchronously. Its borrowed
            // connection stays on this thread and never escapes the callback.
            let conn = unsafe { ctx.get_connection()? };
            edge(&conn, kind, &ctx.get::<String>(1)?, outcome, ctx.get(3)?)?;
            Ok(rusqlite::types::Null)
        },
    )?;
    conn.execute_batch(include_str!("attribution_jobs.sql"))
}

pub(crate) fn owner_stop(
    conn: &Connection,
    kind: JobKind,
    id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    edge(conn, kind, id, status("owner_stop", None), now)
}

pub(crate) fn owner_resume(
    conn: &Connection,
    kind: JobKind,
    id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    edge(conn, kind, id, None, now)
}
