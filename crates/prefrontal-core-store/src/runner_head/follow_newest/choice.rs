use super::*;
use crate::ask::{refuse, AskRefusal};
use prefrontal_core::ask::types::{
    AskOption, AskRecipientKind, AskSilencePolicy, RecordAskInput, SilencePolicyMode,
};

const ASK_PREFIX: &str = "newest_chat_choice";
const NEWER: &str = "Go on in the newer chat";
const STAY: &str = "Stay in the current chat";

pub struct Chat<'a> {
    pub harness: &'a str,
    pub runner: &'a str,
    pub session: &'a str,
    pub updated_at: Option<u64>,
}

impl Chat<'_> {
    fn description(&self) -> String {
        let program = prefrontal_core::harness::harness_title(self.harness);
        let last = self
            .updated_at
            .and_then(|at| i64::try_from(at).ok())
            .and_then(chrono::DateTime::from_timestamp_millis);
        match last {
            Some(time) => format!(
                "In {program}, last used {}",
                time.with_timezone(&chrono::Local)
                    .format("%-d %B %Y, %H:%M")
            ),
            None => format!("In {program}"),
        }
    }
}

impl AlfonsoCoreStore {
    pub fn ask_follow_newest_choice(
        &self,
        agent: &str,
        expected: &Attempt,
        old_updated_at: Option<u64>,
        newer: Chat<'_>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let asked = self
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction_with_behavior(
                    conn,
                    TransactionBehavior::Immediate,
                )?;
                if expected.phase != Phase::CheckRollback || !current(&tx, agent, expected)? {
                    return Ok(false);
                }
                let ask = crate::mint_id(&tx, ASK_PREFIX)?;
                let name = crate::user_notice::system::agent_name(&tx, agent)?;
                let old = Chat {
                    harness: &expected.harness,
                    runner: &expected.runner,
                    session: &expected.session,
                    updated_at: old_updated_at,
                };
                let option = |label: &str, chat: &Chat<'_>| AskOption {
                    label: label.into(),
                    description: Some(chat.description()),
                    tradeoff: None,
                    recommended: None,
                };
                crate::ask::record_ask_conn(
                    &tx,
                    &RecordAskInput {
                        request_id: Some(ask.clone()),
                        recipient_kind: AskRecipientKind::User,
                        asker_session_id: expected.session.clone(),
                        task_id: None,
                        parent_session_id: None,
                        owner_instance_id: None,
                        question: format!("In which chat should {name} go on?"),
                        context: Some(format!("CortexKit went back to an older state, and since then {name} has two chats. The newer one is from before that. In the current one, {name} has worked since. Each has messages that the other lacks.")),
                        why_it_matters: Some(format!("{name} knows only what is in the chat you choose. The other one is kept. Until you answer, {name} works on in the current chat.")),
                        reversibility: None,
                        scope: None,
                        material_damage: None,
                        refs: None,
                        default_decision: None,
                        silence_policy: Some(AskSilencePolicy {
                            mode: SilencePolicyMode::Block,
                            wait_until: None,
                            effective_autonomy: 0.0,
                        }),
                        options: Some(vec![option(NEWER, &newer), option(STAY, &old)]),
                        answer_kind: None,
                        urgency: None,
                        blocking: Some(false),
                        asked_at: Some(now),
                    },
                )?;
                tx.execute(
                    "UPDATE ask_requests SET head_agent_id=?2 WHERE request_id=?1",
                    params![ask, agent],
                )?;
                let next = Attempt {
                    phase: Phase::AwaitChoice,
                    retry_at_ms: i64::MAX,
                    choice: Some(Choice {
                        ask,
                        newer_harness: newer.harness.into(),
                        newer_runner: newer.runner.into(),
                        newer_session: newer.session.into(),
                    }),
                    ..expected.clone()
                };
                save(&tx, agent, Some(&next))?;
                switch_harness::clear_hold(&tx, agent, now)?;
                tx.commit_at(now)?;
                Ok(true)
            })
            .map_err(store_error)?;
        if asked {
            self.inbox_changed_for(&crate::inbox::InboxTarget::Head(agent.into()));
        }
        Ok(())
    }
}

pub(crate) fn open_choice_for_ask(
    conn: &Connection,
    ask: &str,
) -> rusqlite::Result<Option<(String, Attempt)>> {
    // Ordinary answers need no read of runner observations.
    if !is_choice_id(ask) {
        return Ok(None);
    }
    let Some(agent) = conn
        .query_row(
            "SELECT head_agent_id FROM ask_requests WHERE request_id=?1",
            [ask],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten()
    else {
        return Ok(None);
    };
    Ok(load(conn, &agent)?
        .filter(|attempt| {
            attempt.phase == Phase::AwaitChoice
                && attempt
                    .choice
                    .as_ref()
                    .is_some_and(|choice| choice.ask == ask)
        })
        .map(|attempt| (agent, attempt)))
}

pub(crate) fn is_choice_id(id: &str) -> bool {
    id.strip_prefix(ASK_PREFIX)
        .is_some_and(|tail| tail.starts_with('_'))
}

fn choice_changed() -> rusqlite::Error {
    refuse(AskRefusal::new(
        "newest_chat_choice_changed",
        "The Fonso has changed its chat since this question was asked, so there's nothing to choose any more.",
    ))
}

/// Apply the choice in the answer or dismissal transaction, before recording its inbox notice.
pub(crate) fn apply_follow_newest_answer(
    conn: &Connection,
    ask: &str,
    answer: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    let Some((agent, attempt)) = open_choice_for_ask(conn, ask)? else {
        // A switch removes the old binding's observations, not the question in the ledger.
        return if answer.is_some() && is_choice_id(ask) {
            Err(choice_changed())
        } else {
            Ok(())
        };
    };
    let newer = match answer.map(str::trim) {
        Some(NEWER) => true,
        Some(STAY) | None => false,
        _ => {
            return Err(refuse(AskRefusal::new(
                "invalid_answer",
                "Choose one of the two chats.",
            )))
        }
    };
    if !current(conn, &agent, &attempt)? {
        if answer.is_some() {
            return Err(choice_changed());
        }
        crate::entorhinal_head_registration::forget_registration_change(conn, &agent)?;
        return save(conn, &agent, None);
    }
    if newer {
        let next = Attempt {
            phase: Phase::UseNewer,
            retry_at_ms: now,
            retries: 0,
            started_at_ms: now,
            ..attempt
        };
        crate::inbox::establish_agent_move_hold(conn, &agent, now)?;
        save(conn, &agent, Some(&next))
    } else {
        crate::entorhinal_head_registration::keep_registered_head(conn, &agent)?;
        // Keep a record that this session was registered so retirement can end it. Clear only
        // the success timestamp, so sync registers the same binding again.
        conn.execute(
            "UPDATE entorhinal_head_registration SET registered_at_ms=NULL,retry_due_at_ms=NULL
             WHERE agent_id=?1 AND harness=?2 AND runner=?3 AND native_session=?4 AND residence_epoch=?5",
            params![agent, attempt.harness, attempt.runner, attempt.session, attempt.residence_epoch],
        )?;
        save(conn, &agent, None)
    }
}
