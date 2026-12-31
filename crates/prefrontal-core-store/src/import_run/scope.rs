use super::*;

pub(super) fn chat_adopted(c: &Connection, agent_id: Option<&str>) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1 AND adopted_at_ms IS NOT NULL)",
        [agent_id],
        |r| r.get(0),
    )
}

impl AlfonsoCoreStore {
    pub fn stopped_import_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Option<(String, ImportRowSnapshot)>, CoreStoreError> {
        self.with_read(|c| {
            let row = c
                .query_row(
                    "SELECT * FROM import_run_row WHERE agent_id=?1 AND state='failed'",
                    [agent_id],
                    read_row,
                )
                .optional()?;
            let Some(row) = row else { return Ok(None) };
            if row
                .binding
                .as_ref()
                .is_some_and(|b| b.adopted_at_ms.is_some())
                || chat_adopted(c, Some(agent_id))?
            {
                return Ok(None);
            }
            Ok(Some((row.import_id.clone(), (&row).into())))
        })
    }
}

pub(super) fn staged_address(row: &ImportRow) -> Option<(&str, &str)> {
    if row.record_committed || row.failure.as_ref().is_some_and(|f| !f.retryable) {
        return None;
    }
    row.binding
        .as_ref()
        .and_then(|b| Some((b.harness.as_str(), b.native_session.as_deref()?)))
}

/// A chat installed on a runner by an import that hasn't committed its record
/// yet. Until record commits, the runner's binding and the agent's residence
/// session aren't written for it, so only the row's binding names it.
pub(crate) struct StagedImportChat {
    pub runner: String,
    pub harness: String,
    pub session: String,
    pub project_root: String,
}

pub(crate) fn staged_import_chat(
    c: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<StagedImportChat>> {
    let row = c
        .prepare_cached("SELECT * FROM import_run_row WHERE agent_id=?1")?
        .query_row([agent_id], read_row)
        .optional()?;
    Ok(row.and_then(|row| {
        // A failure that ended the import leaves the copy on the runner, too.
        let binding = row.binding.filter(|_| !row.record_committed)?;
        Some(StagedImportChat {
            runner: binding.runner_module,
            harness: binding.harness,
            session: binding.native_session?,
            project_root: binding.project_root,
        })
    }))
}

/// Before record commits, the import's staged session is the head's scope.
/// After it, the live runner binding supplies the scope only while the head's
/// residence names no session; the record step names the binding's session
/// in the residence, and from then on the scope follows the residence as for
/// any head. The record step doesn't write a Pi residence, whose address
/// needs a plugin registration, so a Pi import keeps its binding as the scope.
pub(crate) fn import_scope(
    c: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    c.query_row(
        "SELECT harness, native_session FROM (
            SELECT CASE WHEN r.recorded_plan_identity IS NULL THEN json_extract(r.binding_json,'$.harness') ELSE b.harness END AS harness,
                   CASE WHEN r.recorded_plan_identity IS NULL THEN json_extract(r.binding_json,'$.native_session') ELSE b.native_session END AS native_session
              FROM import_run_row r JOIN agent a USING (agent_id)
              LEFT JOIN runner_head_binding b ON b.agent_id=r.agent_id AND b.harness=a.residence_harness
             WHERE r.agent_id=?1 AND a.residence_state='live'
               AND (r.recorded_plan_identity IS NULL
                    OR COALESCE(json_extract(a.residence_address_json,'$.session'),
                                json_extract(a.residence_address_json,'$.lineage')) IS NULL)
               AND (r.recorded_plan_identity IS NOT NULL
                    OR NOT COALESCE(r.state='failed' AND json_extract(r.failure_json,'$.retryable')=0, 0))
          ) WHERE native_session IS NOT NULL",
        [agent_id],
        |r| {
            let harness: String = r.get(0)?;
            let session: String = r.get(1)?;
            Ok((harness.clone(), format!("{harness}:{session}")))
        },
    ).optional()
}
