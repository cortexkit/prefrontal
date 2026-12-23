use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::params;

use super::RunnerHeadBinding;
use crate::agent_registry::{AgentRegistryError, AgentResidence};
use crate::runner_session_release::{insert_placed_release_intent, reason};
use crate::{AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    pub fn is_fresh_probe_session(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_fresh_probe_session
                     WHERE agent_id=?1 AND runner=?2 AND harness=?3 AND session_id=?4)",
                params![
                    binding.agent_id,
                    binding.runner_module,
                    binding.harness,
                    binding.native_session
                ],
                |row| row.get(0),
            )
        })
    }

    pub fn clear_fresh_probe_session(
        &self,
        agent: &str,
        runner: &str,
        harness: &str,
        session: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM runner_head_fresh_probe_session
                     WHERE agent_id=?1 AND runner=?2 AND harness=?3 AND session_id=?4",
                params![agent, runner, harness, session],
            )?;
            Ok(())
        })
    }

    pub fn probe_release_recorded(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_session_release
                     WHERE runner=?1 AND harness=?2 AND session_id=?3 AND reason=?4)",
                params![runner, harness, session, reason::PROBE_REPLACED],
                |row| row.get(0),
            )
        })
    }

    /// Swap the probe's residence and journal the old session's release together.
    /// Mark fresh destinations, and remove that marker on explicit adoption.
    pub fn switch_probe_session(
        &self,
        agent: &str,
        expected: Option<&AgentResidence>,
        destination: &AgentResidence,
        target: (&str, &str, bool),
        release: Option<&RunnerHeadBinding>,
        now: i64,
    ) -> Result<Result<(), AgentRegistryError>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let result = self.set_runner_head_residence_tx(
                &tx,
                agent,
                expected,
                destination,
                now,
                false,
                false,
            )?;
            if result.is_ok() {
                if let Some(old) = release {
                    insert_placed_release_intent(
                        &tx,
                        &old.project_root,
                        &old.native_session,
                        reason::PROBE_REPLACED,
                        now,
                        &WorkerPlacement::new(&old.runner_module, Some(&old.harness)),
                    )?;
                }
                let (runner, session, fresh) = target;
                let harness = destination.harness.as_str();
                if fresh {
                    tx.execute(
                        "INSERT OR IGNORE INTO runner_head_fresh_probe_session
                             (agent_id, runner, harness, session_id) VALUES (?1,?2,?3,?4)",
                        params![agent, runner, harness, session],
                    )?;
                } else {
                    tx.execute(
                        "DELETE FROM runner_head_fresh_probe_session
                             WHERE agent_id=?1 AND runner=?2 AND harness=?3 AND session_id=?4",
                        params![agent, runner, harness, session],
                    )?;
                }
                tx.commit_at(now)?;
            }
            Ok(result)
        })
    }
}
