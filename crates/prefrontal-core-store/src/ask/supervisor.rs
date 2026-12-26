use super::{
    answer, ask_wire_projection_in, forms, get_ask_conn, json_err, parse_json, refuse, to_json,
    AskRefusal, AskWriteError,
};
use crate::inbox::{adopt_b::insert_notice, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::ask::types::{
    AskRecipientKind, AskRequest, AskSilencePolicy, PersistAnswerResult, RecordAskInput,
    SilencePolicyMode,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

pub(crate) mod remote;

const NOT_ADDRESSEE: &str = "ask_not_supervisor";
const NOT_ROUTED: &str = "ask_not_routed";
/// Heads the supervisor's note in the context the user reads after an escalation.
pub(crate) const ESCALATION_NOTE: &str = "Note from the Fonso it reports to:";

const LIVE_LOCAL_RESIDENCE: &str = "SELECT 1 FROM agent_residence residence
    JOIN machine_binding machine ON machine.machine_id=residence.residence_machine_id
    WHERE residence.agent_id=supervisor.agent_id AND residence.residence_state='live'
      AND machine.binding_kind='local'";

fn live_local_sql(filter: &str) -> String {
    // An away or archived claim rules out local delivery, even if the local
    // residence is still live.
    format!("SELECT supervisor.agent_id FROM agent_identity_replica_agent supervisor
        WHERE supervisor.terminal_reason IS NULL AND EXISTS ({LIVE_LOCAL_RESIDENCE})
          AND NOT EXISTS (SELECT 1 FROM entorhinal_residence claim
              WHERE claim.agent_id=supervisor.agent_id AND claim.status IN ('held_elsewhere','archived'))
          AND {filter}")
}

pub(super) fn routed_input(
    conn: &Connection,
    input: &RecordAskInput,
    head: Option<&str>,
    send_remote: bool,
) -> rusqlite::Result<Option<(Recipient, RecordAskInput)>> {
    let Some(head) = head.filter(|_| input.recipient_kind == AskRecipientKind::User) else {
        return Ok(None);
    };
    let local = local_supervisor(conn, head)?;
    let recipient = if let Some(id) = local {
        Some(Recipient { id, remote: None })
    } else if send_remote && has_identity_replica(conn)? {
        remote::held_elsewhere(conn, head)?
    } else {
        None
    };
    Ok(recipient.map(|recipient| {
        let mut routed = input.clone();
        routed.recipient_kind = AskRecipientKind::Supervisor;
        routed.silence_policy = None;
        (recipient, routed)
    }))
}

pub(super) struct Recipient {
    id: String,
    remote: Option<(String, i64)>,
}

fn local_supervisor(conn: &Connection, head: &str) -> rusqlite::Result<Option<String>> {
    if !has_identity_replica(conn)? {
        return Ok(None);
    }
    conn.prepare_cached(&live_local_sql(
        "supervisor.agent_id=(SELECT supervisor_agent_id
            FROM agent_identity_replica_agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
    ))?
    .query_row([head], |row| row.get(0))
    .optional()
}

fn has_identity_replica(conn: &Connection) -> rusqlite::Result<bool> {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='agent_identity_replica_agent')")?
        .query_row([], |row| row.get(0))
}

pub(super) fn paused_policy(
    policy: Option<AskSilencePolicy>,
    from: i64,
) -> Option<AskSilencePolicy> {
    policy.map(|mut policy| {
        policy.wait_until = policy.wait_until.map(|at| at.saturating_sub(from).max(0));
        policy
    })
}

pub(super) fn read_paused_policy(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<AskSilencePolicy>> {
    conn.query_row(
        "SELECT silence_policy_json FROM ask_requests WHERE request_id=?1",
        [id],
        |row| Ok(parse_json(row.get(0)?)),
    )
}

pub(super) fn finish_filing(
    conn: &Connection,
    ask: &AskRequest,
    head: &str,
    supervisor: &Recipient,
    policy: Option<AskSilencePolicy>,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE ask_requests SET supervisor_agent_id=?2,head_agent_id=?3,silence_policy_json=?4
         WHERE request_id=?1",
        params![
            ask.request_id,
            supervisor.id,
            head,
            to_json(&paused_policy(policy, ask.asked_at))?
        ],
    )?;
    if let Some((holder, gen)) = &supervisor.remote {
        remote::file(conn, ask, head, &supervisor.id, holder, *gen)
    } else {
        notify_question(conn, ask, ask.asked_at)
    }
}

pub(super) fn notify_question(
    conn: &Connection,
    ask: &AskRequest,
    at: i64,
) -> rusqlite::Result<()> {
    if remote::has_route(conn, &ask.request_id)? {
        return Ok(());
    }
    notify_question_with_suffix(conn, ask, at, "")
}

fn notify_question_with_suffix(
    conn: &Connection,
    ask: &AskRequest,
    at: i64,
    suffix: &str,
) -> rusqlite::Result<()> {
    let (supervisor, hire, revision): (String, String, i64) = conn.query_row(
        "SELECT q.supervisor_agent_id, COALESCE(a.name,q.asker_agent_id,q.asker_session_id), q.revision
         FROM ask_requests q LEFT JOIN agent_identity_replica_agent a ON a.agent_id=q.asker_agent_id
         WHERE q.request_id=?1",
        [&ask.request_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let options = if let Some(form) = forms::get_form_conn(conn, &ask.request_id)? {
        serde_json::to_string(&form.rounds.last().map(|round| &round.questions))
            .map_err(json_err)?
    } else {
        serde_json::to_string(&ask.options).map_err(json_err)?
    };
    insert_notice(
        conn,
        "ask_wake",
        format!("supervisor-ask:{}:{revision}{suffix}", ask.request_id),
        &InboxTarget::Head(supervisor),
        format!(
            "{hire}, a Fonso that reports to you, asks you (ask {id}):\n{}\n{}\nOptions: {options}\nAnswer it with ask(action:\"answer\", id:\"{id}\") when you can decide. When only the user can, escalate it with ask(action:\"escalate\", id:\"{id}\", note) to pass it on with your note.",
            ask.question,
            ask.context.as_deref().unwrap_or_default(),
            id = ask.request_id,
        ),
        json!({"key":ask.request_id,"revision":revision,"supervisor_question":true,
            "currentness":{"kind":"ask","request_id":ask.request_id,"revision":revision,"answered":false}}),
        Some(format!("supervisor-ask:{}", ask.request_id)),
        at,
    )?;
    Ok(())
}

fn refusal(code: &'static str) -> rusqlite::Error {
    let message = match code {
        NOT_ADDRESSEE => "Only the Fonso this ask was routed to can answer or escalate it.",
        NOT_ROUTED => "This ask isn't routed to a Fonso: it waits for the user or its parent.",
        "ask_not_open" => "This ask is already answered, escalated or closed.",
        "option_removed" => "That option was removed when the ask was updated; answer with one of its current options.",
        "invalid_answer" => "Give answer for a question, or answers by question id for a form.",
        "invalid_escalation_note" => "note is required to escalate: what the user should know from you, at most 600 characters.",
        _ => "This ask can't take that action.",
    };
    refuse(AskRefusal::new(code, message))
}

fn open(ask: &AskRequest) -> bool {
    ask.answered_at.is_none()
        && ask.canceled_at.is_none()
        && ask.auto_proceeded_at.is_none()
        && ask.consumed_at.is_none()
}

fn require_recipient(
    conn: &Connection,
    id: &str,
    caller: Option<&str>,
) -> rusqlite::Result<AskRequest> {
    let caller = caller.ok_or_else(|| refusal(NOT_ADDRESSEE))?;
    let ask = get_ask_conn(conn, id)?.ok_or_else(|| refusal(NOT_ROUTED))?;
    if ask.recipient_kind != AskRecipientKind::Supervisor {
        return Err(refusal(NOT_ROUTED));
    }
    let is_recipient = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND supervisor_agent_id=?2)",
        params![id, caller],
        |row| row.get::<_, bool>(0),
    )?;
    if !is_recipient || remote::has_route(conn, id)? || !locally_live(conn, caller)? {
        return Err(refusal(NOT_ADDRESSEE));
    }
    if !open(&ask) {
        return Err(refusal("ask_not_open"));
    }
    Ok(ask)
}

fn locally_live(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    if !has_identity_replica(conn)? {
        return Ok(false);
    }
    Ok(conn
        .prepare_cached(&live_local_sql("supervisor.agent_id=?1"))?
        .query_row([id], |_| Ok(()))
        .optional()?
        .is_some())
}

impl AlfonsoCoreStore {
    pub fn ask_supervisor_name(&self, agent_id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT name FROM agent_identity_replica_agent WHERE agent_id=?1",
                [agent_id],
                |row| row.get(0),
            )
            .optional()
        })
    }

    pub fn answer_supervisor_ask(
        &self,
        id: &str,
        caller: Option<&str>,
        answer_text: Option<&str>,
        answers: Option<&Value>,
        at: i64,
    ) -> Result<Value, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if get_ask_conn(&tx, id)?.is_none() {
                let result = remote::answer(&tx, id, caller, answer_text, answers, at)?;
                tx.commit()?;
                return Ok(result);
            }
            require_recipient(&tx, id, caller)?;
            crate::agent_move::ask_write(&tx, id)?;
            let form_revision = forms::get_form_conn(&tx, id)?.map(|form| form.revision);
            let result = match (form_revision, answer_text, answers) {
                (Some(revision), None, Some(answers)) => {
                    forms::persist_form_answers_conn(&tx, id, answers, at, caller, Some(revision))?
                }
                (None, Some(text), None) => {
                    answer::persist_answer_by_conn(&tx, id, text, at, caller)?
                }
                _ => return Err(refusal("invalid_answer")),
            };
            let PersistAnswerResult::Ok { request, .. } = result else {
                let code = if matches!(result, PersistAnswerResult::OptionRemoved { .. }) {
                    "option_removed"
                } else {
                    "ask_not_open"
                };
                return Err(refusal(code));
            };
            let request = ask_wire_projection_in(&tx, &request, false)?;
            tx.commit()?;
            Ok(request)
        })
    }

    pub fn escalate_supervisor_ask(
        &self,
        id: &str,
        caller: Option<&str>,
        note: &str,
        at: i64,
    ) -> Result<Value, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if get_ask_conn(&tx, id)?.is_none() {
                let result = remote::escalate(&tx, id, caller, note, at)?;
                tx.commit()?;
                return Ok(result);
            }
            let ask = require_recipient(&tx, id, caller)?;
            crate::agent_move::ask_write(&tx, id)?;
            if !valid_note(note) {
                return Err(refusal("invalid_escalation_note"));
            }
            let ask = escalate(&tx, &ask, Some(note), at)?;
            let request = ask_wire_projection_in(&tx, &ask, false)?;
            tx.commit()?;
            Ok(request)
        })
    }
}

fn valid_note(note: &str) -> bool {
    (1..=600).contains(&note.chars().count()) && !note.trim().is_empty()
}

fn escalate(
    conn: &Connection,
    ask: &AskRequest,
    note: Option<&str>,
    at: i64,
) -> rusqlite::Result<AskRequest> {
    remote::close_route(conn, &ask.request_id, at)?;
    let policy = read_paused_policy(conn, &ask.request_id)?.map(|mut policy| {
        policy.wait_until = policy
            .wait_until
            .map(|duration| at.saturating_add(duration));
        policy
    });
    let auto_proceeded = policy
        .filter(|p| p.mode == SilencePolicyMode::Fyi)
        .map(|_| at);
    let context = match (ask.context.as_deref(), note) {
        (Some(context), Some(note)) => Some(format!("{context}\n\n{ESCALATION_NOTE}\n{note}")),
        (None, Some(note)) => Some(format!("{ESCALATION_NOTE}\n{note}")),
        (_, None) => ask.context.clone(),
    };
    // Keep the original question and filing time. Count the person's silence
    // and any missed first phone notification from when they received the ask.
    conn.execute(
        "UPDATE ask_requests SET recipient_kind='user',escalated_at=?2,updated_at=?2,
           context=?3,silence_policy_json=?4,auto_proceeded_at=?5,resolution_at=?5,
           owner_seen_at_ms=NULL WHERE request_id=?1",
        params![
            ask.request_id,
            at,
            context,
            to_json(&policy)?,
            auto_proceeded
        ],
    )?;
    crate::effects::retire_ask_reminders_for_resolved_ask_conn(conn, &ask.request_id, at)?;
    let mut answer = None;
    if auto_proceeded.is_some() {
        if let Some(mut form) = forms::get_form_conn(conn, &ask.request_id)? {
            answer = Some(forms::resolve_recommended_conn(
                conn,
                &ask.request_id,
                &mut form,
            )?);
        }
    }
    let request =
        get_ask_conn(conn, &ask.request_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if auto_proceeded.is_some() {
        crate::inbox::record_ask_resolution_conn(conn, &request, "proceed", answer.as_deref(), at)?;
    }
    Ok(request)
}

pub(crate) fn escalate_all(conn: &Connection, supervisor: &str, at: i64) -> rusqlite::Result<()> {
    let asks = super::collect_asks(conn,
        "SELECT * FROM ask_requests WHERE recipient_kind='supervisor' AND supervisor_agent_id=?1
           AND answered_at IS NULL AND canceled_at IS NULL AND consumed_at IS NULL AND auto_proceeded_at IS NULL",
        [supervisor],
    )?;
    for ask in asks {
        escalate(conn, &ask, None, at)?;
    }
    remote::retire_supervisor(conn, supervisor, at)
}

pub(crate) fn reroute_carried_ask(
    conn: &Connection,
    asker: &str,
    request_id: &str,
    at: i64,
) -> rusqlite::Result<()> {
    let Some(ask) = get_ask_conn(conn, request_id)?
        .filter(|ask| ask.recipient_kind == AskRecipientKind::Supervisor && open(ask))
    else {
        return Ok(());
    };
    match local_supervisor(conn, asker)? {
        Some(recipient) => {
            conn.execute(
                "UPDATE ask_requests SET supervisor_agent_id=?2 WHERE request_id=?1",
                params![request_id, recipient],
            )?;
            notify_question_with_suffix(conn, &ask, at, &format!(":installed:{at}"))?;
        }
        None => {
            escalate(conn, &ask, None, at)?;
        }
    }
    Ok(())
}

pub(crate) fn notify_escalated_answer(
    conn: &Connection,
    ask: &AskRequest,
    at: i64,
) -> rusqlite::Result<()> {
    let supervisor: Option<String> = conn.query_row(
        "SELECT supervisor_agent_id FROM ask_requests WHERE request_id=?1 AND escalated_at IS NOT NULL",
        [&ask.request_id], |row| row.get(0),
    ).optional()?.flatten();
    let Some(supervisor) = supervisor else {
        return Ok(());
    };
    if locally_live(conn, &supervisor)? {
        // Delivering this copy must not mark the hire's own answer notice as delivered.
        insert_notice(
            conn,
            "user_answer",
            format!("supervisor-escalated-answer:{}", ask.request_id),
            &InboxTarget::Head(supervisor),
            format!(
                "The user answered ask {}, which you escalated:\n{}\nAnswer: {}",
                ask.request_id,
                ask.question,
                ask.answer.as_deref().unwrap_or_default()
            ),
            json!({"supervisor_answer_for":ask.request_id}),
            None,
            at,
        )?;
    }
    Ok(())
}
