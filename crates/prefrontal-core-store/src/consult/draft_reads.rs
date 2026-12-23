use super::{
    err, get_consult_conn, invariant, AlfonsoCoreStore, ConsultRecord, ConsultStoreResult,
    CreateConsultInput, SpecDraftSnapshot,
};
use prefrontal_core::directory_key;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

const SPEC_DRAFT_SNAPSHOT_EXISTS: &str =
    "SELECT EXISTS(SELECT 1 FROM spec_draft_snapshot WHERE consult_id=?1)";

impl AlfonsoCoreStore {
    /// Check the primary-key index without loading the draft body.
    pub fn has_spec_draft_snapshot(&self, consult_id: &str) -> ConsultStoreResult<bool> {
        self.with_read(|conn| {
            conn.query_row(SPEC_DRAFT_SNAPSHOT_EXISTS, [consult_id], |row| row.get(0))
        })
        .map_err(err)
    }

    pub fn get_spec_draft_snapshot(
        &self,
        consult_id: &str,
    ) -> ConsultStoreResult<Option<SpecDraftSnapshot>> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT draft_path,draft_digest,draft_bytes FROM spec_draft_snapshot WHERE consult_id=?1",
                params![consult_id],
                |row| {
                    Ok(SpecDraftSnapshot {
                        draft_path: row.get(0)?,
                        draft_digest: row.get(1)?,
                        draft_bytes: row.get(2)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }
}

pub(super) fn find_consult_fire_conn(
    conn: &Connection,
    input: &CreateConsultInput,
    identity: Option<&Value>,
) -> rusqlite::Result<Option<ConsultRecord>> {
    let Some(draft) = &input.spec_draft_snapshot else {
        return Ok(None);
    };
    let existing: Option<String> = conn
        .query_row(
            "SELECT c.consult_id FROM consult c JOIN spec_draft_snapshot d USING (consult_id)
         WHERE c.caller_session IS ?1 AND d.draft_path=?2 AND d.draft_digest=?3
           AND c.caller_directory=?4 AND c.phase NOT IN ('done','failed','superseded')
         ORDER BY c.created_at,c.consult_id LIMIT 1",
            params![
                input.caller_session,
                draft.draft_path,
                draft.draft_digest,
                directory_key(&input.caller_directory)
            ],
            |row| row.get(0),
        )
        .optional()?;
    let Some(id) = existing else {
        return Ok(None);
    };
    if let Some(identity) = identity {
        let stored: Option<String> = conn.query_row(
            "SELECT fire_identity_json FROM consult WHERE consult_id=?1",
            [&id],
            |row| row.get(0),
        )?;
        let stored: Value = stored
            .as_deref()
            .and_then(|text| serde_json::from_str(text).ok())
            .unwrap_or(Value::Null);
        let differences = identity
            .as_object()
            .into_iter()
            .flat_map(|fields| fields.iter())
            .filter(|(field, value)| stored.get(*field) != Some(*value))
            .map(|(field, _)| field.as_str())
            .collect::<Vec<_>>();
        if !differences.is_empty() {
            return Err(invariant(format!(
                "spec_fire_conflict: differing fields: {}",
                differences.join(", ")
            )));
        }
    }
    get_consult_conn(conn, &id)
}

#[cfg(test)]
mod tests {
    use super::SPEC_DRAFT_SNAPSHOT_EXISTS;
    use crate::consult::tests::TestDb;

    #[test]
    fn spec_draft_presence_uses_only_the_primary_key_index() {
        let db = TestDb::new("spec-draft-presence-plan");
        let store = db.open();
        store
            .with_read(|conn| {
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {SPEC_DRAFT_SNAPSHOT_EXISTS}"))?
                    .query_map(["ct_probe"], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter().any(|step| {
                        step.starts_with("SEARCH spec_draft_snapshot USING COVERING INDEX")
                            && step.ends_with("(consult_id=?)")
                    }),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
    }
}
