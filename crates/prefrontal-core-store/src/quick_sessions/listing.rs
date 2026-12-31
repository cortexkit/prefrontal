//! Narrow reads of quick sessions. A stored session also carries its frozen
//! persona, which can be large and which neither a list nor a scope needs.

use super::*;
use std::borrow::Cow;

/// What an app sees of a quick session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedSession {
    pub id: String,
    pub project_id: Option<String>,
    pub folder: String,
    pub own_folder: bool,
    pub persona: String,
    pub persona_version: String,
    pub persona_incarnation: String,
    pub title: Option<String>,
    pub person_title: Option<String>,
    pub model_provider: String,
    pub model_id: String,
    pub model_variant: Option<String>,
    pub model_service_tier: Option<String>,
    pub runner: String,
    pub harness: String,
    pub session: String,
    pub created_at_ms: i64,
    pub open_request_key: String,
    pub last_activity_at_ms: Option<i64>,
    pub last_turn_failed: Option<FleetLastTurnFailure>,
}

/// What the published scope of a quick session is made of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveScope {
    pub scope: String,
    pub scope_epoch: u64,
    pub project_id: Option<String>,
    pub folder: String,
    pub runner: String,
}

const LISTED: &str = "SELECT id,project_id,folder,own_folder,persona,persona_version,persona_incarnation,title,
                             model_provider,model_id,model_variant,model_service_tier,runner,harness,session,
                             created_at_ms,open_request_key,last_activity_at_ms,last_turn_failure_json,person_title
                      FROM quick_sessions WHERE opened=1 AND delete_step=0";

/// Read-only startup skips migrations, so columns added later may be absent.
fn listed_sql(conn: &Connection, read_only: bool) -> rusqlite::Result<Cow<'static, str>> {
    let mut sql = Cow::Borrowed(LISTED);
    if read_only {
        for column in ["last_turn_failure_json", "person_title"] {
            if !crate::older_schema::schema_has(conn, "quick_sessions", Some(column))? {
                sql = sql.replace(column, "NULL").into();
            }
        }
    }
    Ok(sql)
}

fn decode_listed(row: &Row<'_>) -> rusqlite::Result<ListedSession> {
    Ok(ListedSession {
        id: row.get(0)?,
        project_id: row.get(1)?,
        folder: row.get(2)?,
        own_folder: row.get(3)?,
        persona: row.get(4)?,
        persona_version: row.get(5)?,
        persona_incarnation: row.get(6)?,
        title: row.get(7)?,
        model_provider: row.get(8)?,
        model_id: row.get(9)?,
        model_variant: row.get(10)?,
        model_service_tier: row.get(11)?,
        runner: row.get(12)?,
        harness: row.get(13)?,
        session: row.get(14)?,
        created_at_ms: row.get(15)?,
        open_request_key: row.get(16)?,
        last_activity_at_ms: row.get(17)?,
        last_turn_failed: turn_failures::read_failure(row, 18)?.map(|record| record.failure),
        person_title: row.get(19)?,
    })
}

#[derive(Debug)]
pub enum RenameResult {
    Listed(Box<ListedSession>),
    Deleting,
    Unknown,
}

impl AlfonsoCoreStore {
    /// Keep the request receipt in the commit that changes the row and its watch version.
    pub fn rename_quick_session(
        &self,
        key: &str,
        id: &str,
        title: Option<&str>,
        receipt: &str,
    ) -> Result<(RenameResult, Option<i64>), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let state: Option<(bool, bool)> = tx
                .query_row(
                    "SELECT opened,delete_request_key IS NOT NULL FROM quick_sessions WHERE id=?1",
                    [id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let mut version = None;
            let row = match state {
                Some((_, true)) => RenameResult::Deleting,
                Some((true, false)) => {
                    let written = tx.execute(
                        "UPDATE quick_sessions SET person_title=?2 WHERE id=?1 AND person_title IS NOT ?2",
                        params![id, title],
                    )?;
                    if written != 0 {
                        version = Some(next_version(&tx)?);
                    }
                    let row = tx.query_row(&format!("{LISTED} AND id=?1"), [id], decode_listed)?;
                    requests::save_reply(&tx, key, receipt)?;
                    RenameResult::Listed(Box::new(row))
                }
                _ => RenameResult::Unknown,
            };
            tx.commit()?;
            Ok((row, version))
        })
    }

    pub fn list_quick_sessions(
        &self,
        project: Option<&str>,
        before: Option<(i64, &str)>,
        limit: u32,
    ) -> Result<Vec<ListedSession>, CoreStoreError> {
        let project_filter = if project.is_some() {
            "AND project_id=?1"
        } else {
            "AND ?1 IS NULL"
        };
        let page_filter = if before.is_some() {
            "AND (created_at_ms,id)<(?2,?3)"
        } else {
            "AND ?2 IS NULL AND ?3 IS NULL"
        };
        let (before_ms, before_id) = before.unzip();
        let read_only = self.is_read_only();
        self.with_read(|conn| {
            let listed = listed_sql(conn, read_only)?;
            conn.prepare_cached(&format!(
                "{listed} {project_filter} {page_filter}
             ORDER BY created_at_ms DESC, id DESC LIMIT ?4",
            ))?
            .query_map(params![project, before_ms, before_id, limit], decode_listed)?
            .collect()
        })
    }

    /// The session `id` as a list shows it. `None` if no list shows it.
    pub fn listed_quick_session(&self, id: &str) -> Result<Option<ListedSession>, CoreStoreError> {
        let read_only = self.is_read_only();
        self.with_read(|conn| {
            let listed = listed_sql(conn, read_only)?;
            conn.query_row(&format!("{listed} AND id=?1"), [id], decode_listed)
                .optional()
        })
    }

    pub fn live_quick_session_scopes(&self) -> Result<Vec<LiveScope>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT scope,project_id,folder,runner,scope_epoch FROM quick_sessions
                 WHERE scope_live=1 AND restore_folder IS NULL ORDER BY scope",
            )?
            .query_map([], |row| {
                Ok(LiveScope {
                    scope: row.get(0)?,
                    project_id: row.get(1)?,
                    folder: row.get(2)?,
                    runner: row.get(3)?,
                    scope_epoch: crate::sql_int::get(row, 4)?,
                })
            })?
            .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_and_scopes_leave_the_frozen_persona_unread() {
        let (_scratch, store) = super::super::tests::fixture();
        let row = super::super::tests::session("qs_one", "runner-name", 1);
        store.reserve_quick_session(&row, &row.session).unwrap();
        store
            .finish_quick_session_open("open-1", &row, "{}", 1)
            .unwrap();
        // Reading a blob as text fails, so each read that succeeds left these out.
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE quick_sessions SET persona_revision_json=x'00', persona_templates_json=x'00'",
                    [],
                )
            })
            .unwrap();
        assert!(store.quick_session(&row.id).is_err());

        let listed = store.list_quick_sessions(None, None, 2).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, row.id);
        assert_eq!(listed[0].model_id, row.model_id);
        assert_eq!(
            store.listed_quick_session(&row.id).unwrap().as_ref(),
            Some(&listed[0])
        );
        assert_eq!(
            store.live_quick_session_scopes().unwrap(),
            [LiveScope {
                scope: row.scope,
                scope_epoch: row.scope_epoch,
                project_id: row.project_id,
                folder: row.folder,
                runner: row.runner,
            }]
        );

        // After a failed update the store is read as the older version left it.
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "ALTER TABLE quick_sessions DROP COLUMN last_turn_failure_json;
                     ALTER TABLE quick_sessions DROP COLUMN person_title;",
                )
            })
            .unwrap();
        store.enter_read_only().unwrap();
        assert_eq!(store.list_quick_sessions(None, None, 2).unwrap(), listed);
        assert_eq!(
            store.listed_quick_session(&row.id).unwrap().as_ref(),
            Some(&listed[0])
        );
    }
}
