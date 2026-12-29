//! The messages a head sent to a worker after its brief, kept so that a retry
//! of the work item can pass them on.

use rusqlite::params;

use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) const NAMESPACE: &str = "worker_prompt";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerPrompt {
    /// The id of the send that carried the text.
    pub message_key: String,
    pub sent_at_ms: i64,
    pub body: String,
    /// The state of that send. `None` for a message that has no send of its
    /// own: it still waits in the task, or an owner's resume carried it.
    pub send_status: Option<String>,
    /// The worker is paused and hasn't got the message yet.
    pub waits_for_resume: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerAnswer {
    pub answered_at_ms: i64,
    pub question: String,
    pub answer: String,
}

/// Counts a drafted prompt as sent. Whoever records the send under `message_key`, or
/// queues it in the task or for a paused worker, calls this in the same transaction, so the text and
/// the send exist together or not at all.
pub(crate) fn accept_draft(
    conn: &rusqlite::Connection,
    task_id: &str,
    message_key: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE worker_prompt SET sent_at_ms = -sent_at_ms
         WHERE background_task_id = ?1 AND message_key = ?2 AND sent_at_ms < 0",
        params![task_id, message_key],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Keep a prompt's text before it is sent. It is a draft, stored with a negative
    /// time, until its send is on record: the checks before a send can go on after the
    /// head got its reply, and still refuse it. A repeated call with the same key keeps
    /// the first text.
    pub fn draft_worker_prompt(
        &self,
        task_id: &str,
        message_key: &str,
        body: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO worker_prompt(background_task_id, message_key, sent_at_ms, body)
                 SELECT background_task_id, ?2, ?3, ?4 FROM manager_task WHERE background_task_id = ?1",
                params![task_id, message_key, -now.max(1), body],
            )?;
            Ok(())
        })
    }

    /// A prompt whose send went on record at `sent_at_ms`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn record_worker_prompt(
        &self,
        task_id: &str,
        message_key: &str,
        body: &str,
        sent_at_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.draft_worker_prompt(task_id, message_key, body, sent_at_ms)?;
        self.with_conn(|conn| accept_draft(conn, task_id, message_key))
    }

    /// The prompts sent to a worker, oldest first, with what became of them. Drafts
    /// whose send never went on record are left out.
    pub fn worker_prompts(&self, task_id: &str) -> Result<Vec<WorkerPrompt>, CoreStoreError> {
        let mut prompts = Vec::new();
        self.visit_worker_prompts(task_id, |prompt, _| prompts.push(prompt))?;
        Ok(prompts)
    }

    /// Visit prompt bodies one at a time; the flag identifies the newest prompt.
    pub fn visit_worker_prompts(
        &self,
        task_id: &str,
        mut visit: impl FnMut(WorkerPrompt, bool),
    ) -> Result<(), CoreStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT p.message_key, p.sent_at_ms, p.body, COALESCE(e.status, t.status),
                   EXISTS (
                     SELECT 1 FROM manager_task_pause_message m
                     JOIN manager_task_pause q USING (background_task_id)
                     WHERE m.background_task_id = p.background_task_id
                       AND m.message_key = p.message_key AND q.resumed_at IS NULL)
                 FROM worker_prompt p
                 LEFT JOIN effect_intent e ON e.effect_id = p.message_key
                 LEFT JOIN effect_intent_tombstone t ON t.effect_id = p.message_key
                 WHERE p.background_task_id = ?1 AND p.sent_at_ms > 0
                 ORDER BY p.sent_at_ms, p.message_key",
            )?;
            let mut rows = statement
                .query_map([task_id], |row| {
                    Ok(WorkerPrompt {
                        message_key: row.get(0)?,
                        sent_at_ms: row.get(1)?,
                        body: row.get(2)?,
                        send_status: row.get(3)?,
                        waits_for_resume: row.get(4)?,
                    })
                })?
                .peekable();
            while let Some(prompt) = rows.next() {
                visit(prompt?, rows.peek().is_none());
            }
            Ok(())
        })
    }

    /// The answers to a worker's questions, oldest first, also those that came too late
    /// for it: its end cancels a question whose answer it hasn't read yet. Permission
    /// decisions held for the asking worker only, so they are left out.
    pub fn worker_answers(&self, task_id: &str) -> Result<Vec<WorkerAnswer>, CoreStoreError> {
        let mut answers = Vec::new();
        self.visit_worker_answers(task_id, |answer| answers.push(answer))?;
        Ok(answers)
    }

    pub fn visit_worker_answers(
        &self,
        task_id: &str,
        mut visit: impl FnMut(WorkerAnswer),
    ) -> Result<(), CoreStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT answered_at, question, answer FROM ask_requests
                     WHERE task_id = ?1 AND answered_at IS NOT NULL AND purpose = 'general'
                     ORDER BY answered_at, request_id",
            )?;
            let mut rows = statement.query([task_id])?;
            while let Some(row) = rows.next()? {
                if let Some(answer) = row
                    .get::<_, Option<String>>(2)?
                    .filter(|answer| !answer.trim().is_empty())
                {
                    visit(WorkerAnswer {
                        answered_at_ms: row.get(0)?,
                        question: row.get(1)?,
                        answer,
                    });
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
#[path = "worker_prompt_tests.rs"]
mod tests;
