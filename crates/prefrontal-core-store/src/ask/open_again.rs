use std::collections::{BTreeMap, HashMap};

use prefrontal_core::ask::form::{FormAnswer, FormRound};
use prefrontal_core::wakes::render::sanitize_wake_value;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{keep_for_later::UNSETTLED_SQL, *};
use crate::inbox::{adopt_b, InboxTarget};

pub const FAMILY: &str = "ask_opened_again";

pub(crate) const REOPENED_SQL: &str = "EXISTS (
     SELECT 1 FROM json_each(CASE WHEN json_valid(a.revisions_json) THEN a.revisions_json ELSE '[]' END) r
     WHERE r.type='object' AND json_type(r.value,'$.previous')='object')";

pub(super) fn block_policy(policy: Option<AskSilencePolicy>) -> AskSilencePolicy {
    AskSilencePolicy {
        mode: SilencePolicyMode::Block,
        wait_until: None,
        effective_autonomy: policy.map_or(0.0, |policy| policy.effective_autonomy),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ReopenedBy {
    Person,
    Asker,
}

impl ReopenedBy {
    fn from_asker(by_asker: bool) -> Self {
        if by_asker {
            Self::Asker
        } else {
            Self::Person
        }
    }

    fn as_str(&self) -> &'static str {
        match self {
            Self::Person => "person",
            Self::Asker => "asker",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreviousOutcome {
    outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    answer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    answers: Option<BTreeMap<String, FormAnswer>>,
    at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    reopened_by: ReopenedBy,
    reopened_at_ms: i64,
}

impl PreviousOutcome {
    /// How the question was closed and what the user says now, for the Fonso that asked it.
    pub(super) fn told(&self) -> String {
        let answer = self
            .answers
            .as_ref()
            .map(|answers| json!(answers).to_string())
            .or_else(|| self.answer.clone());
        let mut text = match (self.outcome.as_str(), answer) {
            ("answered", Some(answer)) => {
                format!(
                    "The answer \"{}\" no longer counts.",
                    sanitize_wake_value(&answer)
                )
            }
            ("default", Some(answer)) => format!(
                "Its default \"{}\", which silence had settled, no longer counts.",
                sanitize_wake_value(&answer)
            ),
            ("dismissed", _) => "It had been dismissed.".to_owned(),
            _ => "What closed it before no longer counts.".to_owned(),
        };
        if let Some(note) = &self.note {
            text.push_str(&format!("\nTheir note: {}", sanitize_wake_value(note)));
        }
        text
    }
}

#[derive(Debug, Serialize)]
pub struct ReopenedAsk {
    pub id: String,
    pub revision: i64,
    pub previous: PreviousOutcome,
}

pub(super) fn check_revision(current: i64, expected: Option<i64>) -> rusqlite::Result<()> {
    if expected.is_some_and(|expected| expected != current) {
        let mut refusal = AskRefusal::new(
            "ask_revised",
            "This question has changed since you read it. Read it again, then decide.",
        );
        refusal.detail = Some(json!({"revision": current}));
        return Err(refuse(refusal));
    }
    Ok(())
}

struct Eligibility {
    blocked: Option<&'static str>,
    head: Option<String>,
    worker: Option<String>,
}

fn eligible_asks(conn: &Connection, ids: &str) -> rusqlite::Result<HashMap<String, Eligibility>> {
    let head_role = crate::inbox::HEAD_ROLE_SQL;
    let sql = format!(
        include_str!("open_again/eligible.sql"),
        head_role = head_role,
        open = UNSETTLED_SQL
    );
    conn.prepare_cached(&sql)?
        .query_map([ids], |row| {
            let id: String = row.get("request_id")?;
            let purpose: String = row.get("purpose")?;
            let review: bool = row.get("is_review")?;
            let head: Option<String> = row.get("head")?;
            let worker: Option<String> = row.get("worker")?;
            let blocked = match purpose.as_str() {
                _ if crate::runner_head::follow_newest::is_choice_id(&id) => {
                    Some("newest_chat_choice")
                }
                "hire_decision" => Some("hire"),
                "campaign_approval" => Some("campaign"),
                "tool_permission" => Some("permission"),
                "provider_consent" => Some("consent"),
                _ if review => Some("review"),
                _ if head.is_none() && worker.is_none() => Some("asker_gone"),
                _ => None,
            };
            Ok((
                id,
                Eligibility {
                    blocked,
                    head,
                    worker,
                },
            ))
        })?
        .collect()
}

pub(crate) fn reopen_blocks_in(
    conn: &Connection,
    ids: &str,
) -> rusqlite::Result<HashMap<String, Option<&'static str>>> {
    Ok(eligible_asks(conn, ids)?
        .into_iter()
        .map(|(id, eligibility)| (id, eligibility.blocked))
        .collect())
}

impl AlfonsoCoreStore {
    pub fn reopen_ask_by_asker(
        &self,
        id: &str,
        session: &str,
        agent: Option<&str>,
        note: Option<&str>,
        at: i64,
    ) -> Result<ReopenedAsk, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let owns_session = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND asker_session_id=?2)",
                params![id, session],
                |row| row.get::<_, bool>(0),
            )?;
            if !owns_session && !head_owns_user_ask_in(&tx, id, agent)? {
                return Err(refuse(AskRefusal::not_found(id)));
            }
            crate::agent_move::ask_write(&tx, id)?;
            let (reopened, _) = reopen_in(&tx, id, None, note, at, true)?;
            tx.commit()?;
            Ok(reopened)
        })
    }

    pub fn reopen_user_ask(
        &self,
        id: &str,
        revision: i64,
        note: Option<&str>,
        at: i64,
    ) -> Result<ReopenedAsk, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            crate::agent_move::ask_write(&tx, id)?;
            let (reopened, target) = reopen_in(&tx, id, Some(revision), note, at, false)?;
            let previous = &reopened.previous;
            let question = get_ask_conn(&tx, id)?.map(|ask| ask.question).unwrap_or_default();
            let text = format!(
                "The user opened your question {id} again: {question}\n{}\nIt waits for a new answer, and silence never settles it. If you already acted on the old outcome, undo what can still be undone, and append to the ask what can't.",
                previous.told()
            );
            adopt_b::insert_notice(
                &tx,
                FAMILY,
                format!("{FAMILY}:{id}:r{}", reopened.revision),
                &target,
                text,
                json!({"key":id,"revision":reopened.revision,"previous":previous}),
                None,
                at,
            )?;
            tx.commit()?;
            Ok(reopened)
        })
    }
}

/// Open the next revision in the caller's transaction so it can also park it.
pub(super) fn reopen_in(
    conn: &Connection,
    id: &str,
    revision: Option<i64>,
    note: Option<&str>,
    at: i64,
    by_asker: bool,
) -> rusqlite::Result<(ReopenedAsk, InboxTarget)> {
    let existing = get_ask_conn(conn, id)?.ok_or_else(|| refuse(AskRefusal::not_found(id)))?;
    if existing.recipient_kind != AskRecipientKind::User {
        return Err(refuse(AskRefusal::new(
            ASK_NOT_USER_ASK,
            "Only a question to the person can be opened again.",
        )));
    }
    let extras = ask_extras_for_mutation_conn(conn, id)?.unwrap_or_default();
    check_revision(extras.revision, revision)?;
    let mut eligible = eligible_asks(conn, &json!([id]).to_string())?;
    let Some(Eligibility {
        blocked,
        head,
        worker,
    }) = eligible.remove(id)
    else {
        return Err(refuse(AskRefusal::new(
            "ask_not_closed",
            "This question is open already.",
        )));
    };
    if let Some(reason) = blocked {
        let mut refusal = AskRefusal::new(
            "ask_not_reopenable",
            "This question can't be opened again, because something has already happened on its answer or nobody is there any more who asked it.",
        );
        refusal.detail = Some(json!({"reason": reason}));
        return Err(refuse(refusal));
    }
    if by_asker
        && !matches!(
            closed::ask_closed_state_conn(conn, &existing)?,
            Some(AskClosedState::Dismissed {
                by_person: false,
                ..
            })
        )
    {
        return Err(refuse(AskRefusal::new(ASK_NOT_OPEN, "This question is closed. You can park a closed question only if you dismissed it yourself.")));
    }
    let target = match (head.as_ref(), worker) {
        (Some(head), _) => InboxTarget::Head(head.clone()),
        (None, Some(worker)) => InboxTarget::Worker(worker),
        _ => return Err(rusqlite::Error::QueryReturnedNoRows),
    };

    reopen_row(conn, existing, extras, head, note, at, by_asker).map(|row| (row, target))
}

fn reopen_row(
    conn: &Connection,
    ask: AskRequest,
    extras: AskExtras,
    head: Option<String>,
    note: Option<&str>,
    at: i64,
    by_asker: bool,
) -> rusqlite::Result<ReopenedAsk> {
    let id = ask.request_id;
    let mut form = forms::get_form_conn(conn, &id)?;
    let last_round = form.as_ref().and_then(|form| form.rounds.last());
    let (outcome, answer, at_ms) = if let Some(at) = ask.answered_at {
        ("answered", ask.answer, at)
    } else if let Some(at) = ask.canceled_at {
        ("dismissed", ask.answer, at)
    } else if let Some(at) = ask.auto_proceeded_at {
        ("default", ask.default_decision.clone(), at)
    } else {
        (
            "dismissed",
            ask.answer,
            extras.resolution_at.unwrap_or(ask.asked_at),
        )
    };
    let previous = PreviousOutcome {
        outcome: outcome.into(),
        answer: answer.filter(|_| form.is_none()),
        answers: last_round.and_then(|round| round.answers.clone()),
        at_ms,
        note: note.map(str::to_owned),
        reopened_by: ReopenedBy::from_asker(by_asker),
        reopened_at_ms: at,
    };
    let mut revisions = extras.revisions;
    revisions.push(AskRevision {
        revision: extras.revision,
        question: ask.question,
        options: ask.options,
        default_decision: ask.default_decision,
        superseded_at_ms: at,
        title: form.as_ref().map(|form| form.title.clone()),
        questions: last_round.map(|round| round.questions.clone()),
        previous: Some(previous.clone()),
    });
    let policy = stored_policy::reopened(block_policy(ask.silence_policy), extras.thread.len())?;
    let revision = extras.revision + 1;
    conn.execute(
        "UPDATE ask_requests SET revision=?2, updated_at=?3, revisions_json=?4,
            silence_policy_json=?5, head_agent_id=COALESCE(head_agent_id,?6),
            revision_deliver_revision=?2, revision_deliver='none', owner_seen_at_ms=NULL,
            answer=NULL, answer_artifact_ids_json=NULL, answered_at=NULL, answered_by=NULL,
            answered_revision=NULL, answer_channel=NULL, answer_source=NULL, chat_answer_message_key=NULL,
            auto_proceeded_at=NULL, canceled_at=NULL, operator_dismissed=0, resolution_at=NULL, resolution=NULL,
            consumed_at=NULL, consumed_by=NULL, claimed_at=NULL, claimed_by=NULL, delivered_at=NULL, parent_delivered_at=NULL,
            inbox_answer_retired_reason=NULL, inbox_answer_retired_at_ms=NULL,
            inbox_resolution_retired_reason=NULL, inbox_resolution_retired_at_ms=NULL,
            reminder_count=0, last_reminded_at=NULL, renudge_attempts=0, last_renudged_at=NULL
         WHERE request_id=?1",
        params![id, revision, at, serde_json::to_string(&revisions).map_err(json_err)?,
                policy, head],
    )?;
    conn.execute(
        "DELETE FROM ask_frozen_countdown WHERE request_id=?1",
        [&id],
    )?;
    if let Some(form) = form.as_mut() {
        let questions = form
            .rounds
            .last()
            .ok_or_else(|| json_err("form has no rounds"))?
            .questions
            .clone();
        form.round += 1;
        form.revision = revision;
        form.rounds.push(FormRound {
            round: form.round,
            questions,
            answers: None,
        });
        forms::write_form_conn(conn, &id, form)?;
    }
    let stored_answer = if let Some(answers) = &previous.answers {
        Some(serde_json::to_string(answers).map_err(json_err)?)
    } else {
        previous.answer.clone()
    };
    conn.execute(
        "INSERT INTO ask_previous_outcome(request_id,outcome,answer,at_ms,note,revision,reopened_by,reopened_at_ms)
          VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![id, previous.outcome, stored_answer, previous.at_ms, previous.note, revision,
                previous.reopened_by.as_str(), previous.reopened_at_ms],
    )?;
    Ok(ReopenedAsk {
        id,
        revision,
        previous,
    })
}

#[cfg(test)]
mod tests;

pub(super) fn add_to_projections_in(
    conn: &Connection,
    ids: &str,
    projections: &mut [Value],
) -> rusqlite::Result<()> {
    let mut previous = conn
        .prepare_cached(
            "SELECT p.request_id,p.outcome,p.answer,p.at_ms,p.note,a.form_round IS NOT NULL,
                    p.reopened_by='asker',p.reopened_at_ms
         FROM ask_previous_outcome p JOIN ask_requests a USING(request_id)
         WHERE p.request_id IN (SELECT value FROM json_each(?1))",
        )?
        .query_map([ids], |row| {
            let is_form: bool = row.get(5)?;
            let answer: Option<String> = row.get(2)?;
            let (answer, answers) = if is_form {
                (
                    None,
                    answer
                        .as_deref()
                        .map(serde_json::from_str)
                        .transpose()
                        .map_err(json_err)?,
                )
            } else {
                (answer, None)
            };
            Ok((
                row.get::<_, String>(0)?,
                PreviousOutcome {
                    outcome: row.get(1)?,
                    answer,
                    answers,
                    at_ms: row.get(3)?,
                    note: row.get(4)?,
                    reopened_by: ReopenedBy::from_asker(row.get(6)?),
                    reopened_at_ms: row.get(7)?,
                },
            ))
        })?
        .collect::<rusqlite::Result<HashMap<_, _>>>()?;
    let mut closed = reopen_blocks_in(conn, ids)?;
    for projection in projections {
        let Some(id) = projection["requestID"].as_str() else {
            continue;
        };
        if let Some(previous) = previous.remove(id) {
            projection["previous"] = serde_json::to_value(previous).map_err(json_err)?;
        } else if let Some(blocked) = closed.remove(id) {
            if let Some(reason) = blocked {
                projection["reopen_blocked"] = json!(reason);
            } else {
                projection["reopenable"] = json!(true);
            }
            if projection.get("revision").is_none() {
                projection["revision"] = json!(1);
            }
        }
    }
    Ok(())
}
