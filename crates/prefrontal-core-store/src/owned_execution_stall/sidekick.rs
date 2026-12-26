use super::*;
use crate::awaited_work::sidekick::task_questions;
use crate::sidekick_progress::{
    describe_sidekick_pauses, describe_sidekick_sessions, movement_order, quoted, sidekick_pauses,
    SidekickSessionIdentity,
};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub(super) struct Task {
    position: usize,
    question: Option<String>,
    answered: bool,
    movement: Movement,
    sessions: Vec<SidekickSessionIdentity>,
    pub(super) deadline: Option<Stall>,
}

#[derive(Default)]
struct Sessions {
    identities: Vec<SidekickSessionIdentity>,
    observed: Option<Movement>,
    answered: bool,
    finished: bool,
}

impl Sessions {
    fn note(&mut self, movement: Movement) {
        if self
            .observed
            .as_ref()
            .is_none_or(|old| movement_order(&movement) >= movement_order(old))
        {
            self.observed = Some(movement);
        }
    }
}

pub(super) fn task_facts(
    conn: &Connection,
    request: &mut OwnedExecution,
    legacy_session: Option<String>,
    created: i64,
    reset_at: Option<i64>,
) -> rusqlite::Result<()> {
    let id = &request.execution_id;
    let raw: Option<String> = conn.query_row(
        "SELECT COALESCE(w.request_json, s.request) FROM agent_sidekick_work s
         LEFT JOIN awaited_work w ON w.work_key=s.request_id AND w.module_id='prefrontal'
         WHERE s.request_id=?1",
        [id],
        |r| r.get(0),
    )?;
    let questions = task_questions(raw.as_deref());
    let mut tasks: BTreeMap<_, Sessions> = (1..=questions.len())
        .map(|task| (task, Sessions::default()))
        .collect();
    let mut statement = conn.prepare_cached(
        "SELECT s.task_position, s.session_id, o.answered,
                CASE WHEN p.request_id IS NULL THEN s.progress_json ELSE p.progress_json END,
                s.model_json
         FROM agent_sidekick_task_session s
         LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)
         LEFT JOIN agent_sidekick_session_outcome o USING (request_id, session_id)
         WHERE s.request_id=?1 ORDER BY s.task_position,s.session_order",
    )?;
    let mut rows = statement.query([id])?;
    let mut legacy_bound = false;
    while let Some(row) = rows.next()? {
        let task = tasks.entry(row.get::<_, u32>(0)? as usize).or_default();
        let session = row.get::<_, String>(1)?;
        legacy_bound |= Some(&session) == legacy_session.as_ref();
        task.identities.push(SidekickSessionIdentity::new(
            session,
            &row.get::<_, String>(4)?,
        ));
        if let Some(answered) = row.get::<_, Option<bool>>(2)? {
            task.finished = true;
            task.answered |= answered;
        }
        if let Some(progress) = row.get::<_, Option<String>>(3)?.and_then(|raw| {
            serde_json::from_str::<crate::sidekick_progress::SidekickSessionProgress>(&raw).ok()
        }) {
            // Existing lanes already carry tool timestamps even before they
            // record the rest of the transcript's movement.
            if let Some(at_ms) = progress.last_tool_at_ms {
                task.note(Movement {
                    at_ms,
                    kind: "tool_call".into(),
                });
            }
            if let Some(movement) = progress.last_movement {
                task.note(movement);
            }
        }
    }
    if let Some(session) = legacy_session.filter(|_| !legacy_bound) {
        tasks
            .entry(1)
            .or_default()
            .identities
            .push(SidekickSessionIdentity::new(session, ""));
    }
    if tasks.is_empty() {
        tasks.insert(1, Sessions::default());
    }

    let mut latest_deadline = None;
    let base = request.clone();
    let single_task = tasks.len() == 1;
    for (position, task) in tasks {
        let mut lane = base.clone();
        // Request-level evidence doesn't describe any particular task of a
        // multi-task request. Keep it as a fallback for an older single task.
        if !single_task {
            lane.movement = Movement {
                at_ms: created,
                kind: "created".into(),
            };
        }
        ordered_session_facts(
            conn,
            &mut lane,
            task.identities
                .iter()
                .map(|session| session.session_id.clone())
                .collect(),
        )?;
        if let Some(observed) = task
            .observed
            .filter(|m| movement_order(m) >= movement_order(&lane.movement))
        {
            lane.movement = observed;
        }
        if let Some(at) = reset_at {
            lane.resume_at(at, "wait_ended");
        }
        if movement_order(&lane.movement) >= movement_order(&request.movement) {
            request.movement = lane.movement.clone();
        }
        let deadline = (!task.finished).then(|| lane.wait_deadline()).flatten();
        if let Some(at) = deadline
            .as_ref()
            .map(|d| d.since_ms)
            .filter(|at| latest_deadline.is_none_or(|old| *at >= old))
        {
            latest_deadline = Some(at);
            request.runner_state = lane.runner_state;
            request.runner_ended_at_ms = lane.runner_ended_at_ms;
            request.tool_in_flight_since_ms = lane.tool_in_flight_since_ms;
            request.queued_unadmitted = lane.queued_unadmitted;
            request.queued_at_ms = lane.queued_at_ms;
        }
        request.sidekick_tasks.push(Task {
            position,
            question: questions.get(position.saturating_sub(1)).cloned().flatten(),
            answered: task.answered,
            movement: lane.movement,
            sessions: task.identities,
            deadline,
        });
    }
    Ok(())
}

pub(super) fn next_step(id: &str, asker: &str) -> String {
    match asker {
        "head" | "" => format!(
            "Read it with work(action=\"show\", id=\"{id}\"). You can stop the stalled tasks with work(action=\"cancel\", id=\"{id}\"); answered tasks keep their answers. Or keep waiting with work(action=\"wait\", id=\"{id}\")."
        ),
        worker => format!(
            "Read it with work(action=\"show\", id=\"{id}\"). Worker {worker} can't stop it itself. You can stop the stalled tasks with work(action=\"cancel\", id=\"{id}\"); answered tasks keep their answers. If you leave it, the worker keeps waiting for it."
        ),
    }
}

/// One clause naming why a single task counts as stalled, for its line in the
/// notice. The codes are the ones `wait_deadline` records; the request-level
/// notice words the same codes as whole sentences.
fn task_stall_reason(reason: &str) -> &'static str {
    match reason {
        "queued_send_not_admitted" => {
            "a message to it has waited over 5 minutes without being admitted"
        }
        "runner_ended_without_new_run" => {
            "its last run was cut off and no new run has started for 5 minutes"
        }
        "tool_call_running_long" => "one tool call has been running for over 35 minutes",
        "idle_without_declaration" => "its turn ended and it has not answered for 60 minutes",
        _ => "no model output, tool call or result has arrived for 15 minutes",
    }
}

pub(super) fn render(
    conn: &Connection,
    execution: &OwnedExecution,
    stall: &Stall,
    asker: &str,
    question: Option<&str>,
    closing: &str,
    facts: &mut Value,
) -> rusqlite::Result<String> {
    let id = &execution.execution_id;
    let mut lines = vec![format!(
        "Your sidekick request {id} has tasks that look stalled since {}. {}",
        utc(stall.since_ms),
        crate::sidekick_progress::describe_sidekick_request(asker, None),
    )];
    let mut stalled = Vec::new();
    let mut answered = Vec::new();
    for task in &execution.sidekick_tasks {
        if task.answered {
            answered.push(task.position);
        }
        if let Some(deadline) = &task.deadline {
            let position = task.position;
            let question = task.question.as_deref();
            let last = &task.movement;
            let sessions = json!(task.sessions);
            let mut line = format!(
                "Task {position} ({}): {}. Its last movement was {} at {}.",
                question
                    .map(quoted)
                    .as_deref()
                    .unwrap_or("its question wasn't recorded"),
                task_stall_reason(&deadline.reason),
                movement_label(&last.kind),
                utc(last.at_ms),
            );
            let placement = describe_sidekick_sessions(&sessions);
            if !placement.is_empty() {
                line.push(' ');
                line.push_str(&placement);
            }
            lines.push(line);
            stalled.push(
                json!({"task":position,"question":question,"last_movement":last,
                "reason":deadline.reason,"stalled_since_ms":deadline.since_ms,"sessions":sessions}),
            );
        }
    }
    if !answered.is_empty() {
        let positions = answered
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let noun = if answered.len() == 1 { "task" } else { "tasks" };
        lines.push(format!("Already answered: {noun} {positions}."));
    }
    let pauses = sidekick_pauses(conn, id)?;
    if !pauses.is_empty() {
        lines.push(describe_sidekick_pauses(&pauses));
        facts["pauses"] = json!(pauses);
    }
    facts["asker"] = json!(asker);
    facts["question"] = json!(question);
    facts["stalled_tasks"] = json!(stalled);
    facts["answered_tasks"] = json!(answered);
    lines.push(closing.into());
    Ok(lines.join("\n"))
}
