use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};

use crate::fleet_status::FleetLastTurnFailure;
use crate::local_persona::{private_persona_by_digest, LocalPersonaRow};
use crate::{attribution, AlfonsoCoreStore, CoreStoreError};

mod requests;
mod runs;
#[cfg(test)]
mod tests;
mod turn_failures;
pub use requests::{DeleteStep, RequestState};
pub use runs::{RecordedRun, RunPosition};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredSession {
    pub id: String,
    pub project_id: Option<String>,
    pub folder: String,
    pub own_folder: bool,
    pub persona: String,
    pub persona_version: String,
    pub persona_incarnation: String,
    pub persona_revision_json: String,
    pub persona_templates_json: String,
    pub title: Option<String>,
    pub model_provider: String,
    pub model_id: String,
    pub model_variant: Option<String>,
    pub model_service_tier: Option<String>,
    pub runner: String,
    pub harness: String,
    pub session: String,
    pub scope: String,
    pub created_at_ms: i64,
    pub open_request_key: String,
    pub context_provider: Option<String>,
    /// When a run of the session last started or ended, as its runner's events
    /// told it. `None` until the first such event.
    pub last_activity_at_ms: Option<i64>,
    pub last_turn_failed: Option<FleetLastTurnFailure>,
}

#[derive(Debug, Clone)]
pub struct SessionChange {
    pub version: i64,
    pub id: String,
    pub deleted: bool,
}

pub(crate) const SELECT: &str = "SELECT id,project_id,folder,persona,title,model_provider,model_id,model_variant,
                             model_service_tier,runner,harness,session,
                             scope,created_at_ms,open_request_key,context_provider,
                             persona_version,persona_incarnation,persona_revision_json,persona_templates_json,own_folder,
                             last_activity_at_ms,last_turn_failure_json
                      FROM quick_sessions";

pub(crate) fn decode(row: &Row<'_>) -> rusqlite::Result<StoredSession> {
    Ok(StoredSession {
        id: row.get(0)?,
        project_id: row.get(1)?,
        folder: row.get(2)?,
        persona: row.get(3)?,
        title: row.get(4)?,
        model_provider: row.get(5)?,
        model_id: row.get(6)?,
        model_variant: row.get(7)?,
        model_service_tier: row.get(8)?,
        runner: row.get(9)?,
        harness: row.get(10)?,
        session: row.get(11)?,
        scope: row.get(12)?,
        created_at_ms: row.get(13)?,
        open_request_key: row.get(14)?,
        context_provider: row.get(15)?,
        persona_version: row.get(16)?,
        persona_incarnation: row.get(17)?,
        persona_revision_json: row.get(18)?,
        persona_templates_json: row.get(19)?,
        own_folder: row.get(20)?,
        last_activity_at_ms: row.get(21)?,
        last_turn_failed: turn_failures::read_failure(row, 22)?.map(|record| record.failure),
    })
}

pub(crate) fn transaction(conn: &Connection) -> rusqlite::Result<Transaction<'_>> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
}

pub(crate) fn next_version(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "UPDATE quick_session_version SET version=version+1 RETURNING version",
        [],
        |r| r.get(0),
    )
}

/// A private slot names an exact version rather than following the latest one.
pub fn private_slot(persona: &str) -> Option<(&str, Option<&str>)> {
    persona.strip_prefix("local:persona-")?;
    Some(match persona.split_once('@') {
        Some((name, digest)) => (name, Some(digest)),
        None => (persona, None),
    })
}

fn write_personas(conn: &Connection, personas: [&str; 3]) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO quick_session_personas VALUES (1,?1,?2,?3)
         ON CONFLICT(singleton) DO UPDATE SET persona_0=excluded.persona_0,
             persona_1=excluded.persona_1, persona_2=excluded.persona_2",
        personas,
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn quick_session_personas(&self) -> Result<Option<[String; 3]>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT persona_0, persona_1, persona_2 FROM quick_session_personas WHERE singleton=1",
                [],
                |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?]),
            ).optional()
        })
    }

    /// Validate and write under the same writer lock used by private persona deletion.
    /// The validator must not access the store and must reject unresolved private selectors.
    pub fn set_checked_quick_session_personas<T, E>(
        &self,
        personas: [&str; 3],
        mut validate: impl FnMut(usize, &str, Option<LocalPersonaRow>) -> Result<T, E>,
    ) -> Result<Result<Vec<T>, E>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let mut slots = Vec::with_capacity(personas.len());
            for (index, persona) in personas.into_iter().enumerate() {
                let private = match private_slot(persona) {
                    Some((name, Some(digest))) => {
                        private_persona_by_digest(&tx, digest)?.filter(|row| row.name == name)
                    }
                    _ => None,
                };
                match validate(index, persona, private) {
                    Ok(slot) => slots.push(slot),
                    Err(error) => return Ok(Err(error)),
                }
            }
            write_personas(&tx, personas)?;
            tx.commit()?;
            Ok(Ok(slots))
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_quick_session_personas(&self, personas: [&str; 3]) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| write_personas(conn, personas))
    }

    /// Pending opens and sessions still being deleted also need their frozen persona.
    pub fn quick_session_catalog_pins(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare(
                "SELECT DISTINCT json_extract(persona_revision_json,'$.catalog_pin') FROM quick_sessions
                 WHERE json_extract(persona_revision_json,'$.catalog_pin') IS NOT NULL",
            )?;
            let pins = query.query_map([], |row| row.get(0))?.collect();
            pins
        })
    }

    /// Reserve both identities before registering the scope or calling a runner.
    /// `runner_ref` is the session reference the runner's run events will carry.
    pub fn reserve_quick_session(
        &self,
        row: &StoredSession,
        runner_ref: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            if tx.execute(
                "INSERT INTO quick_session_names(session,id) VALUES (?1,?2) ON CONFLICT DO NOTHING",
                params![row.session, row.id],
            )? == 0
            {
                return Ok(false);
            }
            tx.execute(
                "INSERT INTO quick_sessions(id,project_id,folder,persona,title,model_provider,model_id,
                    model_variant,model_service_tier,runner,harness,session,scope,created_at_ms,open_request_key,
                     persona_version,persona_incarnation,persona_revision_json,persona_templates_json,own_folder,
                     runner_ref)
                  VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)",
                params![
                    row.id,
                    row.project_id,
                    row.folder,
                    row.persona,
                    row.title,
                    row.model_provider,
                    row.model_id,
                    row.model_variant,
                    row.model_service_tier,
                    row.runner,
                    row.harness,
                    row.session,
                    row.scope,
                    row.created_at_ms,
                    row.open_request_key,
                    row.persona_version,
                    row.persona_incarnation,
                    row.persona_revision_json,
                    row.persona_templates_json,
                    row.own_folder,
                    runner_ref,
                ],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    /// Whether another quick session, or an agent's project, uses the folder of the session
    /// `id` or a folder inside it. A person can pick it for either.
    pub fn quick_session_folder_shared(
        &self,
        id: &str,
        folder: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "WITH used(path) AS (
                    SELECT folder FROM quick_sessions WHERE id<>?1
                    UNION ALL SELECT r.value FROM agent_placement p, json_each(p.roots_json) r
                    UNION ALL SELECT project_root FROM runner_head_binding)
                 SELECT EXISTS(SELECT 1 FROM used
                    WHERE path=?2 OR substr(path,1,length(?2)+1) IN (?2||'/',?2||char(92)))",
                params![id, folder],
                |row| row.get(0),
            )
        })
    }

    pub fn pending_quick_session_open(
        &self,
        key: &str,
    ) -> Result<Option<StoredSession>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("{SELECT} WHERE open_request_key=?1 AND opened=0"),
                [key],
                decode,
            )
            .optional()
        })
    }

    /// Freeze the plan-bearing send before dispatch, so a replay uses the same
    /// client message, selected model and plan even after a restart.
    pub fn quick_session_first_send(
        &self,
        id: &str,
        prepare: &str,
    ) -> Result<String, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "UPDATE quick_sessions SET first_send_json=coalesce(first_send_json,?2)
             WHERE id=?1 AND opened=0 RETURNING first_send_json",
                params![id, prepare],
                |r| r.get(0),
            )
        })
    }

    pub fn saved_quick_session_first_send(
        &self,
        id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT first_send_json FROM quick_sessions WHERE id=?1 AND opened=0",
                [id],
                |r| r.get(0),
            )
            .optional()
        })
        .map(Option::flatten)
    }

    pub fn replace_quick_session_first_send(
        &self,
        id: &str,
        retry: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            if conn.execute(
                "UPDATE quick_sessions SET first_send_json=?2 WHERE id=?1 AND opened=0 AND first_send_json IS NOT NULL",
                params![id, retry],
            )? == 1
            {
                Ok(())
            } else {
                Err(rusqlite::Error::QueryReturnedNoRows)
            }
        })
    }

    pub fn finish_quick_session_open(
        &self,
        key: &str,
        row: &StoredSession,
        reply_json: &str,
        now: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let version = if tx.execute(
                "UPDATE quick_sessions SET opened=1, first_send_json=NULL, context_provider=?2 WHERE id=?1 AND opened=0",
                params![row.id, row.context_provider],
            )? != 0
            {
                attribution::insert(
                    &tx,
                    attribution::session_fact(
                        attribution::session_subject(&row.runner, &row.harness, &row.session),
                        None,
                        None,
                        "session",
                         Some(format!("prefrontal.session.{}", row.persona)),
                        row.project_id.clone(),
                        row.created_at_ms,
                        now,
                    ),
                )?;
                Some(next_version(&tx)?)
            } else {
                None
            };
            requests::save_reply(&tx, key, reply_json)?;
            tx.commit()?;
            Ok(version)
        })
    }

    pub fn abandon_quick_session_open(
        &self,
        key: &str,
        reply_json: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            tx.execute(
                "DELETE FROM quick_sessions WHERE open_request_key=?1 AND opened=0",
                [key],
            )?;
            requests::save_reply(&tx, key, reply_json)?;
            tx.commit()
        })
    }

    pub fn quick_session(&self, id: &str) -> Result<Option<StoredSession>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(&format!("{SELECT} WHERE id=?1 AND opened=1"), [id], decode)
                .optional()
        })
    }

    /// Save the model that `row` names now. The version is for the notice of
    /// `session.watch`; `None` when the session is gone.
    pub fn set_quick_session_model(
        &self,
        row: &StoredSession,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let saved = tx.execute(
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
            )?;
            let version = (saved == 1).then(|| next_version(&tx)).transpose()?;
            tx.commit()?;
            Ok(version)
        })
    }

    pub fn list_quick_sessions(
        &self,
        project: Option<&str>,
        before: Option<(i64, &str)>,
        limit: u32,
    ) -> Result<Vec<StoredSession>, CoreStoreError> {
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
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "{SELECT} WHERE opened=1 AND delete_step=0 {project_filter} {page_filter}
             ORDER BY created_at_ms DESC, id DESC LIMIT ?4",
            ))?
            .query_map(params![project, before_ms, before_id, limit], decode)?
            .collect()
        })
    }

    pub fn quick_session_version(&self) -> Result<i64, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT version FROM quick_session_version WHERE singleton=1",
                [],
                |r| r.get(0),
            )
        })
    }

    pub fn live_quick_session_scopes(&self) -> Result<Vec<StoredSession>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(&format!("{SELECT} WHERE scope_live=1 ORDER BY scope"))?
                .query_map([], decode)?
                .collect()
        })
    }

    pub fn quick_session_for_scope(
        &self,
        scope: &str,
    ) -> Result<Option<StoredSession>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("{SELECT} WHERE scope=?1 AND scope_live=1"),
                [scope],
                decode,
            )
            .optional()
        })
    }

    pub fn retire_quick_session_scope(&self, id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE quick_sessions SET scope_live=0 WHERE id=?1 AND scope_live=1",
                [id],
            )?;
            Ok(())
        })
    }
}
