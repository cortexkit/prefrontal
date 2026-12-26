//! Changes of a session's model. The plan with the new model is described before
//! it goes to the runner. That description stays open until the runner is known
//! to have the plan or not, so a restart can still ask about it.

use super::*;

/// A change of the model of which nobody knows yet whether the runner has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenModelChange {
    pub session_id: String,
    pub plan_id: String,
    /// The number the runner got with the plan. The description is recorded at
    /// this time, because the changes are numbered by time.
    pub generation: i64,
}

/// The runner can have taken the same plan earlier. Then it's open again when it
/// was recorded once more since.
const OPEN: &str = "replaced_at_ms IS NULL AND ended_at_ms IS NULL
                    AND (applied_at_ms IS NULL OR applied_at_ms<recorded_at_ms)";

impl AlfonsoCoreStore {
    /// The open change of the session `id`, or those of all sessions.
    pub fn open_quick_session_changes(
        &self,
        id: Option<&str>,
    ) -> Result<Vec<OpenModelChange>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(&format!(
                "SELECT s.id,d.plan_id,d.recorded_at_ms
                   FROM quick_sessions s JOIN session_description d ON d.scope_ref=s.scope
                  WHERE s.opened=1 AND s.delete_step=0 AND (?1 IS NULL OR s.id=?1) AND {OPEN}"
            ))?
            .query_map([id], |row| {
                Ok(OpenModelChange {
                    session_id: row.get(0)?,
                    plan_id: row.get(1)?,
                    generation: row.get(2)?,
                })
            })?
            .collect()
        })
    }

    /// The sessions whose newest plan replaced another one and reached the runner.
    /// An earlier version saved the new model in a write of its own after that, so
    /// a stop in between left the old model in the row.
    pub fn quick_sessions_with_taken_change(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT s.id
                   FROM quick_sessions s JOIN session_description d ON d.scope_ref=s.scope
                  WHERE s.opened=1 AND s.delete_step=0
                    AND d.replaced_at_ms IS NULL AND d.ended_at_ms IS NULL
                    AND d.applied_at_ms>=d.recorded_at_ms
                    AND EXISTS (SELECT 1 FROM session_description other
                                 WHERE other.scope_ref=d.scope_ref AND other.plan_id<>d.plan_id)",
            )?
            .query_map([], |row| row.get(0))?
            .collect()
        })
    }

    /// The runner took the plan `plan_id` of the session `row`. With
    /// `new_model`, save the model that `row` names now. The version is for the
    /// notice of `session.watch`; `None` when no model was saved.
    pub fn finish_quick_session_change(
        &self,
        row: &StoredSession,
        new_model: bool,
        plan_id: Option<&str>,
        now: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            if let Some(plan_id) = plan_id {
                crate::session_description::mark_applied(&tx, &row.scope, plan_id, now)?;
            }
            let saved = new_model
                && tx.execute(
                    "UPDATE quick_sessions SET model_provider=?2, model_id=?3, model_variant=?4,
                         model_service_tier=?5
                     WHERE id=?1 AND opened=1 AND delete_step=0",
                    params![
                        row.id,
                        row.model_provider,
                        row.model_id,
                        row.model_variant,
                        row.model_service_tier,
                    ],
                )? == 1;
            let version = saved.then(|| next_version(&tx)).transpose()?;
            tx.commit()?;
            Ok(version)
        })
    }

    /// The runner doesn't have the plan `plan_id`. A plan that it had before
    /// keeps its description, because a run can still go by it.
    pub fn forget_quick_session_change(
        &self,
        scope: &str,
        plan_id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            tx.execute(
                "DELETE FROM session_description
                  WHERE scope_ref=?1 AND plan_id=?2 AND applied_at_ms IS NULL",
                [scope, plan_id],
            )?;
            tx.execute(
                "UPDATE session_description SET replaced_at_ms=?3
                  WHERE scope_ref=?1 AND plan_id=?2 AND replaced_at_ms IS NULL",
                params![scope, plan_id, now],
            )?;
            tx.commit()
        })
    }
}
