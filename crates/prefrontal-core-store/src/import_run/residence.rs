use rusqlite::TransactionBehavior;

use super::*;
use crate::agent_registry::SessionResidence;

/// What [`AlfonsoCoreStore::repair_imported_head_residences`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ImportResidenceRepair {
    /// Agents whose residence now names their imported runner session.
    pub repaired: Vec<String>,
    /// Agents whose residence was left as it was, with the reason, for the
    /// caller to log: the residence is on another harness or names another
    /// session, or the registry refused the write.
    pub left_alone: Vec<(String, String)>,
}

impl AlfonsoCoreStore {
    /// Imports finished before the record step named the imported session in
    /// the head's residence left a residence that names only the folder, so
    /// apps find no chat for that head. Until 0.1.16 that was so for every
    /// chat of Pi. For each import row whose recorded binding is still the
    /// agent's live binding, also when a later step failed, write the same
    /// residence the record step now writes. A residence that already names
    /// the binding's session is left alone silently; one on another harness
    /// or naming another session is left alone and reported. Running it again
    /// writes nothing new.
    pub fn repair_imported_head_residences(
        &self,
        now_ms: i64,
    ) -> Result<ImportResidenceRepair, CoreStoreError> {
        let candidates: Vec<[String; 5]> = self.with_read(|c| {
            c.prepare(
                "SELECT DISTINCT r.agent_id, b.runner_module, b.harness, b.native_session, b.project_root
                   FROM import_run_row r
                   JOIN agent a ON a.agent_id=r.agent_id AND a.terminal_reason IS NULL
                   JOIN runner_head_binding b ON b.agent_id=r.agent_id
                    AND b.harness=json_extract(r.binding_json,'$.harness')
                    AND b.native_session=json_extract(r.binding_json,'$.native_session')
                  WHERE r.recorded_plan_identity IS NOT NULL
                  ORDER BY r.agent_id",
            )?
            .query_map([], |row| {
                Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?])
            })?
            .collect()
        })?;
        let mut repair = ImportResidenceRepair::default();
        for [agent, module, harness, session, root] in candidates {
            let outcome = self.with_conn(|c| {
                let tx = crate::board_generations::transaction_with_behavior(
                    c,
                    TransactionBehavior::Immediate,
                )?;
                let outcome = self.name_runner_session_in_residence_tx(
                    &tx, &agent, &module, &harness, &session, &root, false, now_ms,
                )?;
                if matches!(outcome, Ok(SessionResidence::Written)) {
                    tx.commit_at(now_ms)?;
                }
                Ok(outcome)
            })?;
            match outcome {
                Ok(SessionResidence::Written) => repair.repaired.push(agent),
                Ok(SessionResidence::AlreadyNamed | SessionResidence::NoRunnerAddress) => {}
                Ok(SessionResidence::LeftAlone) => repair.left_alone.push((
                    agent,
                    "residence is on another harness or names another session".into(),
                )),
                Err(error) => repair.left_alone.push((agent, format!("{error:?}"))),
            }
        }
        Ok(repair)
    }
}
