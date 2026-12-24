use crate::agent_registry::LocalMachineIdSource;
use crate::{AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    /// Count only on a daemon-attested machine, not an offline store's generated id.
    pub fn live_residences_held_here(&self) -> Result<Option<u64>, CoreStoreError> {
        let LocalMachineIdSource::Daemon(machine_id) = self.local_machine_id_source() else {
            return Ok(None);
        };
        self.with_read(|connection| {
            connection.query_row(
                "SELECT count(*) FROM agent_residence
                 WHERE residence_state='live' AND residence_machine_id=?1",
                [&machine_id],
                |row| crate::sql_int::get(row, 0),
            )
        })
        .map(Some)
        .map_err(super::store_error)
    }

    /// Select the dedicated canary plan before asking a runner to start a session.
    /// Never change the role of a head with an existing or recoverable plan.
    pub fn mark_new_runner_head_canary(
        &self,
        agent_id: &str,
        runner: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            connection.execute(
                "INSERT OR IGNORE INTO runner_head_canary (agent_id, runner_module) SELECT ?1, ?2
                 WHERE NOT EXISTS (SELECT 1 FROM runner_head_binding WHERE agent_id=?1)
                   AND NOT EXISTS (SELECT 1 FROM runner_head_probe_retry WHERE agent_id=?1)",
                [agent_id, runner],
            )?;
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_canary WHERE agent_id=?1 AND runner_module=?2)",
                [agent_id, runner],
                |row| row.get(0),
            )
        })
        .map_err(super::store_error)
    }

    pub fn runner_head_is_canary(&self, agent_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_canary WHERE agent_id=?1)",
                [agent_id],
                |row| row.get(0),
            )
        })
        .map_err(super::store_error)
    }

    /// Whether `runner` has a canary that nobody deleted, adopted or not.
    pub fn runner_has_canary(&self, runner: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_canary c JOIN agent a USING(agent_id)
                               WHERE c.runner_module=?1 AND a.terminal_reason IS NULL)",
                [runner],
                |row| row.get(0),
            )
        })
        .map_err(super::store_error)
    }

    pub fn record_canary_read_plan_refused(
        &self,
        agent_id: &str,
        refused: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|connection| connection.execute(
            "UPDATE runner_head_canary SET read_plan_refused=?2 WHERE agent_id=?1 AND read_plan_refused<>?2",
            rusqlite::params![agent_id, refused],
        )).map(|_| ()).map_err(super::store_error)
    }

    pub fn canary_read_plan_refused(&self, runner: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_head_canary c JOIN agent a USING(agent_id)
                           WHERE c.runner_module=?1 AND c.read_plan_refused=1 AND a.terminal_reason IS NULL)",
            [runner], |row| row.get(0),
        )).map_err(super::store_error)
    }
}
