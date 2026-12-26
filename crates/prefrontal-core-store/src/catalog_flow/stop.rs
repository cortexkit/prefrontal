//! Removals that Basal couldn't take yet. Such a refusal says nothing about the copy, which
//! may still run and wake its Fonso, so the removal stays due until Basal confirms it.

use super::*;

/// Refusals after which the same removal can succeed later: Basal is starting, stopping,
/// overloaded or can't use its store, or the Fonso is on its way to another computer.
const NOT_NOW: [&str; 9] = [
    "agent_moving",
    "core_unavailable",
    "module_reloading",
    "module_timeout",
    "module_warming",
    "route_busy",
    "storage_unavailable",
    "store_failure",
    "target_unavailable",
];

pub fn says_not_now(code: &str) -> bool {
    NOT_NOW.contains(&code)
}

impl AlfonsoCoreStore {
    /// Write down why Basal couldn't take the removal `send` yet. The row stays unanswered,
    /// so the same removal is sent again.
    pub fn note_unconfirmed_catalog_flow_stop(
        &self,
        send: &Send,
        code: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            // Every write here wakes the sender, so only a new reason is written.
            c.execute(
                "UPDATE agent_catalog_flow_desired SET last_error_code=?5
                 WHERE agent_id=?1 AND package=?2 AND generation=?3 AND attempt=?4
                   AND desired='off' AND answered=0 AND last_error_code IS NOT ?5",
                params![
                    send.agent_id,
                    send.package,
                    send.generation,
                    send.attempt,
                    code
                ],
            )?;
            Ok(())
        })
    }

    /// Make the removals due again that earlier versions counted as done after a refusal of
    /// this kind. New ones aren't settled that way, so this finds each row only once. A row
    /// without an attempt has no copy to stop: it was settled without asking Basal, and a
    /// removal could cancel an approval that still waits there.
    pub fn reopen_unconfirmed_catalog_flow_stops(&self) -> Result<usize, CoreStoreError> {
        let codes = serde_json::to_string(&NOT_NOW).expect("codes are plain strings");
        self.with_conn(|c| {
            c.execute(
                "UPDATE agent_catalog_flow_desired SET answered=0
                 WHERE desired='off' AND answered=1 AND attempt>0
                   AND last_error_code IN (SELECT value FROM json_each(?1))",
                [codes],
            )
        })
    }
}
