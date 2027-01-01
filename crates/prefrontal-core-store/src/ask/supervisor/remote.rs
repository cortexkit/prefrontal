use super::{
    escalate as escalate_local, locally_live, open, refusal, valid_note, NOT_ADDRESSEE, NOT_ROUTED,
};
use crate::{
    ask::{
        answer as ask_answer, ask_artifacts_conn, ask_extras_conn, forms, get_ask_conn, json_err,
    },
    fed_handoff::{
        self, Frame, SendOutcome, SupervisorDecision, SupervisorPayload, SupervisorQuestion,
    },
    inbox::{adopt_b::insert_notice, CoreNoticeOutcome, InboxTarget},
    AlfonsoCoreStore,
};
use prefrontal_core::ask::{
    form::{effective_answers, AskForm, FormRound},
    types::{AskRecipientKind, AskRequest},
};
use rusqlite::{named_params, params, Connection, OptionalExtension};
use serde_json::{json, Value};

impl AlfonsoCoreStore {
    pub(crate) fn send_supervisor_v2(&self) -> bool {
        #[cfg(feature = "test-support")]
        if self
            .send_supervisor_v2_for_tests
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return true;
        }
        fed_handoff::SEND_PEER_V2
    }

    #[cfg(feature = "test-support")]
    pub fn enable_supervisor_handoff_for_tests(&self) {
        self.send_supervisor_v2_for_tests
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

pub(super) fn held_elsewhere(
    conn: &Connection,
    hire: &str,
) -> rusqlite::Result<Option<super::Recipient>> {
    // Do not forward to the holder while the supervisor still has a live residence here.
    let live_local = super::LIVE_LOCAL_RESIDENCE;
    conn.prepare_cached(&format!("SELECT supervisor.agent_id, claim.holder_box, claim.epoch
        FROM agent_identity_replica_agent hire
        JOIN agent_identity_replica_agent supervisor ON supervisor.agent_id=hire.supervisor_agent_id
        JOIN entorhinal_residence claim ON claim.agent_id=supervisor.agent_id
        WHERE hire.agent_id=?1 AND hire.terminal_reason IS NULL AND supervisor.terminal_reason IS NULL
          AND claim.status='held_elsewhere' AND claim.epoch>0 AND claim.holder_box IS NOT NULL
          AND NOT EXISTS ({live_local})"))?
        .query_row([hire], |r| Ok((r.get(0)?, r.get::<_, String>(1)?, r.get(2)?)))
        .optional()
        .map(|r| r.filter(|(_, holder, _)| fed_handoff::valid_box(holder)).map(|(id, holder, gen)| {
            super::Recipient { id, remote: Some((holder, gen)) }
        }))
}

pub(super) fn file(
    conn: &Connection,
    ask: &AskRequest,
    hire: &str,
    supervisor: &str,
    holder: &str,
    gen: i64,
) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO fed_supervisor_route (ask_id,hire_agent_id,supervisor_agent_id,holder_box,claim_epoch,filed_at_ms)
        VALUES(?1,?2,?3,?4,?5,?6)", params![ask.request_id,hire,supervisor,holder,gen,ask.asked_at])?;
    Ok(())
}

pub(super) fn has_route(conn: &Connection, ask_id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM fed_supervisor_route WHERE ask_id=?1)",
        [ask_id],
        |r| r.get(0),
    )
}

struct Route {
    ask_id: String,
    hire: String,
    supervisor: String,
    holder: String,
    gen: i64,
    account: Option<String>,
    sent_revision: Option<i64>,
    filed_at: i64,
    custody: bool,
}

fn read_route(r: &rusqlite::Row<'_>) -> rusqlite::Result<Route> {
    Ok(Route {
        ask_id: r.get(0)?,
        hire: r.get(1)?,
        supervisor: r.get(2)?,
        holder: r.get(3)?,
        gen: r.get(4)?,
        account: r.get(5)?,
        sent_revision: r.get(6)?,
        filed_at: r.get(7)?,
        custody: r.get(8)?,
    })
}

const ROUTE_COLUMNS: &str = "q.ask_id,q.hire_agent_id,q.supervisor_agent_id,q.holder_box,q.claim_epoch,q.account,q.sent_revision,q.filed_at_ms,q.custody";

// A question that its holder has accepted normally waits for that computer until the cutoff: a
// store that was put back from a backup can have lost an answer that never comes again. Once the
// supervisor lives on another one, the first may be gone for good, and the supervisor can't see
// the question where it is now.
pub(crate) const ROUTES_DUE_SQL: &str = "FROM fed_supervisor_route q
    LEFT JOIN ask_requests a ON a.request_id=q.ask_id
    LEFT JOIN entorhinal_residence e ON e.agent_id=q.supervisor_agent_id
    WHERE a.request_id IS NULL OR a.recipient_kind<>'supervisor' OR a.answered_at IS NOT NULL
       OR a.canceled_at IS NOT NULL OR a.auto_proceeded_at IS NOT NULL OR a.consumed_at IS NOT NULL
       OR q.filed_at_ms<=:cutoff OR (q.custody=0 AND (q.holder_box=:local_box OR
           (e.epoch>q.claim_epoch AND e.status IN ('unclaimed','archived'))))
       OR (e.epoch>q.claim_epoch AND (e.status='held_here'
           OR (e.status='held_elsewhere' AND e.holder_box<>q.holder_box)))
       OR q.sent_revision IS NOT a.revision";

pub(crate) fn reconcile(
    conn: &Connection,
    account: &str,
    cutoff: i64,
    now: i64,
) -> rusqlite::Result<()> {
    let local_box = account.strip_prefix("box_").unwrap_or_default();
    let rows = conn
        .prepare_cached(&format!(
            "SELECT {ROUTE_COLUMNS}, a.revision,
          q.filed_at_ms<=:cutoff OR (q.custody=0 AND (q.holder_box=:local_box OR
           COALESCE(e.epoch>q.claim_epoch AND e.status IN ('unclaimed','archived'),0)))
          OR COALESCE(e.epoch>q.claim_epoch AND (e.status='held_here'
              OR (e.status='held_elsewhere' AND e.holder_box<>q.holder_box)),0)
          {ROUTES_DUE_SQL} ORDER BY q.filed_at_ms LIMIT 64"
        ))?
        .query_map(
            named_params! {":cutoff":cutoff, ":local_box":local_box},
            |r| {
                Ok((
                    read_route(r)?,
                    r.get::<_, Option<i64>>(9)?,
                    r.get::<_, bool>(10)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (route, revision, expired_or_moved) in rows {
        let ask = get_ask_conn(conn, &route.ask_id)?
            .filter(|ask| ask.recipient_kind == AskRecipientKind::Supervisor && open(ask));
        match (ask, revision) {
            (Some(ask), Some(_)) if expired_or_moved => {
                // The question may be frozen because its own Fonso is leaving. It then
                // finds its new recipient where it arrives, and other handoffs go on.
                if crate::agent_move::ask_write(conn, &route.ask_id).is_ok() {
                    escalate_local(conn, &ask, None, now)?;
                }
            }
            (Some(ask), Some(revision)) if route.sent_revision != Some(revision) => {
                send_question(conn, account, &route, &ask, revision, now)?;
            }
            (None, _) => close_route(conn, &route.ask_id, now)?,
            _ => {}
        }
    }
    Ok(())
}

fn send_question(
    conn: &Connection,
    account: &str,
    route: &Route,
    ask: &AskRequest,
    revision: i64,
    now: i64,
) -> rusqlite::Result<()> {
    let extras = ask_extras_conn(conn, &route.ask_id)?.unwrap_or_default();
    let attachment_names = extras
        .attachments
        .iter()
        .map(|a| a.title.clone())
        .chain(
            ask_artifacts_conn(conn, &route.ask_id)?
                .into_iter()
                .map(|a| a.title),
        )
        .collect();
    let form = forms::get_form_conn(conn, &route.ask_id)?
        .and_then(|mut form| form.rounds.pop())
        .map(|r| r.questions);
    let question = SupervisorQuestion {
        hire_agent_id: route.hire.clone(),
        question: ask.question.clone(),
        context: ask.context.clone(),
        options: ask.options.clone(),
        form,
        attachment_names,
        removed_option_labels: extras.removed_option_labels(ask.options.as_deref()),
        deliver_by_ms: (!route.custody)
            .then(|| route.filed_at.saturating_add(fed_handoff::RETENTION_MS)),
    };
    fed_handoff::stop_supervisor_questions(conn, &route.ask_id, now)?;
    match fed_handoff::send_supervisor(
        conn,
        account,
        &route.holder,
        &route.ask_id,
        &route.supervisor,
        route.gen,
        SupervisorPayload::Question {
            ask_id: route.ask_id.clone(),
            revision,
            question,
        },
        now,
    )? {
        SendOutcome::Sent => {
            conn.execute(
                "UPDATE fed_supervisor_route SET account=?2,sent_revision=?3 WHERE ask_id=?1",
                params![route.ask_id, account, revision],
            )?;
        }
        SendOutcome::TooLarge => {
            // A question that cannot travel waits for the same fallback as an undelivered wake.
            conn.execute(
                "UPDATE fed_supervisor_route SET sent_revision=?2 WHERE ask_id=?1",
                params![route.ask_id, revision],
            )?;
            if route.account.is_some() {
                escalate_local(conn, ask, None, now)?;
            }
        }
        SendOutcome::Changed => unreachable!("supervisor send does not depend on an inbox item"),
    }
    Ok(())
}

pub(crate) fn close_route(conn: &Connection, ask_id: &str, at: i64) -> rusqlite::Result<()> {
    let route = conn
        .prepare_cached(&format!(
            "SELECT {ROUTE_COLUMNS} FROM fed_supervisor_route q WHERE q.ask_id=?1"
        ))?
        .query_row([ask_id], read_route)
        .optional()?;
    let Some(route) = route else {
        return Ok(());
    };
    fed_handoff::stop_supervisor_questions(conn, ask_id, at)?;
    if let (Some(account), Some(revision)) = (route.account, route.sent_revision) {
        if fed_handoff::send_supervisor(
            conn,
            &account,
            &route.holder,
            ask_id,
            &route.supervisor,
            route.gen,
            SupervisorPayload::Retract {
                ask_id: ask_id.into(),
                revision,
                hire_agent_id: route.hire,
            },
            at,
        )? != SendOutcome::Sent
        {
            return Err(rusqlite::Error::InvalidQuery);
        }
    }
    conn.execute("DELETE FROM fed_supervisor_route WHERE ask_id=?1", [ask_id])?;
    Ok(())
}

const MIRROR_COLUMNS: &str = "origin_box,ask_id,hire_agent_id,supervisor_agent_id,account,claim_epoch,revision,state,question_json";

struct Mirror {
    origin: String,
    ask_id: String,
    hire: String,
    supervisor: String,
    account: String,
    gen: i64,
    revision: i64,
    state: String,
    question: Option<SupervisorQuestion>,
}

fn read_mirror(r: &rusqlite::Row<'_>) -> rusqlite::Result<Mirror> {
    Ok(Mirror {
        origin: r.get(0)?,
        ask_id: r.get(1)?,
        hire: r.get(2)?,
        supervisor: r.get(3)?,
        account: r.get(4)?,
        gen: r.get(5)?,
        revision: r.get(6)?,
        state: r.get(7)?,
        question: r
            .get::<_, Option<String>>(8)?
            .map(|s| serde_json::from_str(&s).map_err(json_err))
            .transpose()?,
    })
}

pub(crate) fn receive_question(
    conn: &Connection,
    account: &str,
    origin: &str,
    frame: &Frame,
    ask_id: &str,
    revision: i64,
    question: &SupervisorQuestion,
    now: i64,
) -> rusqlite::Result<bool> {
    if !locally_live(conn, &frame.agent_id)? {
        return Ok(false);
    }
    if question.deliver_by_ms.is_some_and(|at| now >= at)
        && !conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM fed_supervisor_mirror WHERE origin_box=?1 AND ask_id=?2
           AND supervisor_agent_id=?3 AND hire_agent_id=?4)",
            params![origin, ask_id, frame.agent_id, question.hire_agent_id],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Ok(false);
    }
    let updated = conn.execute("INSERT INTO fed_supervisor_mirror
        (origin_box,ask_id,hire_agent_id,supervisor_agent_id,account,claim_epoch,revision,state,question_json)
        VALUES(?1,?2,?3,?4,?5,?6,?7,'open',?8)
        ON CONFLICT(origin_box,ask_id) DO UPDATE SET revision=excluded.revision,state='open',question_json=excluded.question_json
        WHERE revision<excluded.revision AND state IN ('open','answered')
          AND hire_agent_id=excluded.hire_agent_id AND supervisor_agent_id=excluded.supervisor_agent_id",
        params![origin,ask_id,question.hire_agent_id,frame.agent_id,account,frame.gen,revision,
            serde_json::to_string(question).map_err(json_err)?])?;
    if updated != 0 {
        retire_wake(conn, origin, ask_id, now)?;
        let hire = conn
            .query_row(
                "SELECT name FROM agent_identity_replica_agent WHERE agent_id=?1",
                [&question.hire_agent_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .unwrap_or_else(|| question.hire_agent_id.clone());
        let options = match &question.form {
            Some(form) => serde_json::to_string(form).map_err(json_err)?,
            None => serde_json::to_string(&question.options).map_err(json_err)?,
        };
        let attachments = if question.attachment_names.is_empty() {
            String::new()
        } else {
            format!(
                "\nAttached on its computer (not readable here): {}",
                question.attachment_names.join(", ")
            )
        };
        let body = format!(
            "{hire}, a Fonso that reports to you and runs on another computer, asks you (ask {ask_id}):\n{}\n{}\nOptions: {options}{attachments}\nAnswer it with ask(action:\"answer\", id:\"{ask_id}\") when you can decide. When only the user can, escalate it with ask(action:\"escalate\", id:\"{ask_id}\", note) to pass it on with your note. Your reply goes back to its computer.",
            question.question,
            question.context.as_deref().unwrap_or_default(),
        );
        let notice = insert_notice(
            conn,
            "ask_wake",
            format!("fed-supervisor:{origin}:{ask_id}:{revision}"),
            &InboxTarget::Head(frame.agent_id.clone()),
            body,
            json!({"supervisor_question":true,"currentness":{"kind":"remote_supervisor_ask",
                "origin":origin,"ask_id":ask_id,"revision":revision}}),
            Some(format!("fed-supervisor:{origin}:{ask_id}")),
            now,
        )?;
        if !matches!(notice, CoreNoticeOutcome::Inserted { .. }) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn retire_wake(conn: &Connection, origin: &str, ask_id: &str, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?3
        WHERE family='ask_wake' AND state='pending' AND replace_key=?1
          AND json_extract(source_json,'$.currentness.ask_id')=?2",
        params![format!("fed-supervisor:{origin}:{ask_id}"), ask_id, now],
    )?;
    Ok(())
}

pub(crate) fn receive_control(
    conn: &Connection,
    account: &str,
    origin: &str,
    frame: &Frame,
    now: i64,
) -> rusqlite::Result<()> {
    match &frame.supervisor_ask {
        Some(SupervisorPayload::Decision {
            ask_id,
            revision,
            supervisor_agent_id,
            decision,
        }) => apply_decision(
            conn,
            origin,
            &frame.agent_id,
            frame.gen,
            ask_id,
            *revision,
            supervisor_agent_id,
            decision,
            now,
        ),
        Some(SupervisorPayload::Retract {
            ask_id,
            revision,
            hire_agent_id,
        }) => {
            // A retraction can be delivered before the question that it closes.
            let changed = conn.execute("INSERT INTO fed_supervisor_mirror
                (origin_box,ask_id,hire_agent_id,supervisor_agent_id,account,claim_epoch,revision,state)
                VALUES(?1,?2,?3,?4,?5,?6,?7,'retracted') ON CONFLICT(origin_box,ask_id) DO UPDATE
                SET state='retracted',question_json=NULL
                WHERE hire_agent_id=excluded.hire_agent_id AND supervisor_agent_id=excluded.supervisor_agent_id
                  AND state<>'retracted'",
                params![origin,ask_id,hire_agent_id,frame.agent_id,account,frame.gen,revision])?;
            if changed != 0 {
                retire_wake(conn, origin, ask_id, now)?;
            }
            Ok(())
        }
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

fn require_mirror(conn: &Connection, id: &str, caller: Option<&str>) -> rusqlite::Result<Mirror> {
    let caller = caller.ok_or_else(|| refusal(NOT_ADDRESSEE))?;
    let mirrors = conn
        .prepare_cached(&format!(
            "SELECT {MIRROR_COLUMNS} FROM fed_supervisor_mirror
          WHERE supervisor_agent_id=?1 AND ask_id=?2 LIMIT 2"
        ))?
        .query_map(params![caller, id], read_mirror)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let [mirror] = mirrors.as_slice() else {
        return Err(refusal(NOT_ROUTED));
    };
    if !locally_live(conn, caller)? || crate::agent_move::frozen(conn, caller)? {
        return Err(remote_refusal(NOT_ADDRESSEE));
    }
    if mirror.state != "open" {
        return Err(remote_refusal("ask_not_open"));
    }
    Ok(mirrors.into_iter().next().unwrap())
}

fn remote_refusal(code: &'static str) -> rusqlite::Error {
    let message = match code {
        "ask_not_open" => {
            "This question is already settled or was withdrawn by the Fonso that asked."
        }
        NOT_ADDRESSEE => {
            "This question was sent to another Fonso, or you are moving or not running here."
        }
        _ => "This question can't be answered from here.",
    };
    crate::ask::refuse(crate::ask::AskRefusal::new(code, message))
}

pub(super) fn answer(
    conn: &Connection,
    id: &str,
    caller: Option<&str>,
    text: Option<&str>,
    answers: Option<&Value>,
    now: i64,
) -> rusqlite::Result<Value> {
    let mirror = require_mirror(conn, id, caller)?;
    let question = mirror
        .question
        .as_ref()
        .ok_or(rusqlite::Error::InvalidQuery)?;
    let decision = match (&question.form, text, answers) {
        (None, Some(answer), None) if !answer.trim().is_empty() => {
            if question
                .removed_option_labels
                .iter()
                .any(|label| label == answer.trim())
            {
                return Err(remote_refusal("option_removed"));
            }
            SupervisorDecision::Answer {
                answer: answer.into(),
            }
        }
        (Some(questions), None, Some(Value::Object(answers))) => {
            let form = AskForm {
                title: question.question.clone(),
                revision: mirror.revision,
                round: 1,
                rounds: vec![FormRound {
                    round: 1,
                    questions: questions.clone(),
                    answers: None,
                }],
            };
            effective_answers(&form, answers).map_err(|errors| {
                let mut refusal = crate::ask::AskRefusal::new(
                    "invalid_answers",
                    "Some answers don't fit the form: see answer_errors.",
                );
                refusal.answer_errors = errors;
                crate::ask::refuse(refusal)
            })?;
            SupervisorDecision::FormAnswer {
                answers: answers.clone(),
            }
        }
        _ => return Err(remote_refusal("invalid_answer")),
    };
    queue_decision(conn, &mirror, decision, "answered", now)
}

pub(super) fn escalate(
    conn: &Connection,
    id: &str,
    caller: Option<&str>,
    note: &str,
    now: i64,
) -> rusqlite::Result<Value> {
    let mirror = require_mirror(conn, id, caller)?;
    if !valid_note(note) {
        return Err(remote_refusal("invalid_escalation_note"));
    }
    queue_decision(
        conn,
        &mirror,
        SupervisorDecision::Escalate {
            note: Some(note.into()),
        },
        "escalated",
        now,
    )
}

fn queue_decision(
    conn: &Connection,
    mirror: &Mirror,
    decision: SupervisorDecision,
    state: &str,
    now: i64,
) -> rusqlite::Result<Value> {
    if fed_handoff::send_supervisor(
        conn,
        &mirror.account,
        &mirror.origin,
        &mirror.ask_id,
        &mirror.hire,
        mirror.gen,
        SupervisorPayload::Decision {
            ask_id: mirror.ask_id.clone(),
            revision: mirror.revision,
            supervisor_agent_id: mirror.supervisor.clone(),
            decision,
        },
        now,
    )? == SendOutcome::TooLarge
    {
        return Err(remote_refusal("invalid_answer"));
    }
    conn.execute("UPDATE fed_supervisor_mirror SET state=?3,question_json=NULL WHERE origin_box=?1 AND ask_id=?2",
        params![mirror.origin,mirror.ask_id,state])?;
    retire_wake(conn, &mirror.origin, &mirror.ask_id, now)?;
    Ok(json!({"requestID":mirror.ask_id,"revision":mirror.revision,"remotePending":true}))
}

pub(super) fn retire_supervisor(
    conn: &Connection,
    supervisor: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let mirrors = conn
        .prepare_cached(&format!(
            "SELECT {MIRROR_COLUMNS} FROM fed_supervisor_mirror
        WHERE supervisor_agent_id=?1 AND state IN ('open','answered')"
        ))?
        .query_map([supervisor], read_mirror)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for mirror in mirrors {
        let answered = mirror.state == "answered";
        queue_decision(
            conn,
            &mirror,
            SupervisorDecision::Retired { answered },
            "escalated",
            now,
        )?;
    }
    Ok(())
}

fn apply_decision(
    conn: &Connection,
    origin: &str,
    hire: &str,
    gen: i64,
    ask_id: &str,
    revision: i64,
    supervisor: &str,
    decision: &SupervisorDecision,
    now: i64,
) -> rusqlite::Result<()> {
    let authorized = conn.query_row("SELECT EXISTS(SELECT 1 FROM fed_supervisor_route
        WHERE ask_id=?1 AND holder_box=?2 AND hire_agent_id=?3 AND supervisor_agent_id=?4 AND sent_revision>=?5 AND claim_epoch=?6)",
        params![ask_id,origin,hire,supervisor,revision,gen], |r| r.get::<_,bool>(0))?;
    let Some(ask) = get_ask_conn(conn, ask_id)?.filter(|ask| {
        authorized && ask.recipient_kind == AskRecipientKind::Supervisor && open(ask)
    }) else {
        return Ok(());
    };
    // The box can act before its custody receipt arrives. A decision proves it received the wake.
    conn.execute(
        "UPDATE fed_supervisor_route SET custody=1 WHERE ask_id=?1",
        [ask_id],
    )?;
    if let SupervisorDecision::Escalate { note } = decision {
        if note.as_deref().is_none_or(valid_note) {
            crate::agent_move::ask_write(conn, ask_id)?;
            escalate_local(conn, &ask, note.as_deref(), now)?;
        }
        return Ok(());
    }
    let current_revision: i64 = conn.query_row(
        "SELECT revision FROM ask_requests WHERE request_id=?1",
        [ask_id],
        |r| r.get(0),
    )?;
    if let SupervisorDecision::Retired { answered } = decision {
        // A decision queued before retirement remains authoritative for that revision.
        if !answered || current_revision > revision {
            crate::agent_move::ask_write(conn, ask_id)?;
            escalate_local(conn, &ask, None, now)?;
        }
        return Ok(());
    }
    if current_revision != revision {
        return Ok(());
    }
    crate::agent_move::ask_write(conn, ask_id)?;
    let result = match decision {
        SupervisorDecision::Answer { answer }
            if !answer.trim().is_empty() && forms::get_form_conn(conn, ask_id)?.is_none() =>
        {
            ask_answer::persist_answer_by_conn(conn, ask_id, answer, now, Some(supervisor))?
        }
        SupervisorDecision::FormAnswer { answers }
            if forms::get_form_conn(conn, ask_id)?.is_some() =>
        {
            forms::persist_form_answers_conn(
                conn,
                ask_id,
                &Value::Object(answers.clone()),
                now,
                Some(supervisor),
                Some(revision),
            )?
        }
        _ => return Ok(()),
    };
    if matches!(
        result,
        prefrontal_core::ask::types::PersistAnswerResult::Ok { .. }
    ) {
        close_route(conn, ask_id, now)?;
    }
    Ok(())
}
