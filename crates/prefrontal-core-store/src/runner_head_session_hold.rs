use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

const FIRST_HOLD_UPGRADE: &str = "runner_head_session_hold.first_upgrade_program_version";

pub(crate) fn mark_first_hold_upgrade(
    conn: &Connection,
    program_version: Option<&str>,
) -> rusqlite::Result<()> {
    // Write before the schema step: an interrupted open must not leave the step
    // applied without the marker. Upgrade undo restores the old store copy,
    // so the marker does not need separate rollback cleanup.
    conn.execute(
        "INSERT INTO module_config (key, value_json, updated_at)
         SELECT ?1, json_quote(?2), ?3 WHERE NOT EXISTS (
             SELECT 1 FROM cortexkit_schema_version WHERE namespace='runner_head_session_hold'
         )
         ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at",
        params![FIRST_HOLD_UPGRADE, program_version, crate::now_ms()],
    )?;
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Chat {
    pub agent_id: String,
    pub runner: String,
    pub harness: String,
    pub session: String,
    pub project_root: String,
}

impl From<&crate::runner_head::RunnerHeadBinding> for Chat {
    fn from(binding: &crate::runner_head::RunnerHeadBinding) -> Self {
        Self {
            agent_id: binding.agent_id.clone(),
            runner: binding.runner_module.clone(),
            harness: binding.harness.clone(),
            session: binding.native_session.clone(),
            project_root: binding.project_root.clone(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Wanted {
    pub chat: Chat,
    // The outer option distinguishes no claim from a claim without an end time.
    pub person_claim: Option<Option<i64>>,
    pub moving_from_here: bool,
}

impl Wanted {
    pub fn on_at(&self, now: i64) -> bool {
        !self.moving_from_here
            && self
                .person_claim
                .is_some_and(|until| until.is_none_or(|at| at > now))
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Evidence {
    pub confirmed: Option<(bool, u64)>,
    // A write can reach the runner even when core never gets the reply. A
    // later write must outrank that request, even if a read has not seen it.
    pub sent_rev: Option<u64>,
}

fn read_wanted(row: &rusqlite::Row<'_>) -> rusqlite::Result<Wanted> {
    Ok(Wanted {
        chat: Chat {
            agent_id: row.get(0)?,
            runner: row.get(1)?,
            harness: row.get(2)?,
            session: row.get(3)?,
            project_root: row.get(4)?,
        },
        person_claim: if row.get::<_, bool>(5)? {
            Some(row.get(6)?)
        } else {
            None
        },
        moving_from_here: row.get(7)?,
    })
}

pub(crate) fn forget(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_head_session_hold WHERE agent_id=?1",
        [agent],
    )?;
    Ok(())
}

/// A claim or an arrival can require a later Wake even if no runner has answered yet.
pub(crate) fn remember_unread_chat(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO runner_head_session_hold(agent_id,runner_module,harness,native_session)
         SELECT agent_id,runner_module,harness,native_session FROM runner_head_binding WHERE agent_id=?1
         ON CONFLICT(agent_id) DO NOTHING",
        [agent],
    )?;
    Ok(())
}

const STAGED_CHAT: &str = "agent_id=?1 AND origin='app' AND phase='open' AND scope_staged=1
    AND json_extract(destination_binding_json,'$.runner_module')=?2
    AND json_extract(destination_binding_json,'$.harness')=?3
    AND json_extract(destination_binding_json,'$.native_session')=?4";

fn staged_evidence(conn: &Connection, chat: &Chat) -> rusqlite::Result<Option<Evidence>> {
    let body: Option<String> = conn
        .query_row(
            &format!(
                "SELECT json_extract(progress_json,'$._session_hold')
            FROM runner_head_harness_switch WHERE {STAGED_CHAT}"
            ),
            params![chat.agent_id, chat.runner, chat.harness, chat.session],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    body.as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(crate::agent_move::json_error)
}

pub(crate) fn adopt_staged_evidence(conn: &Connection, chat: &Chat) -> rusqlite::Result<()> {
    if let Some(evidence) = staged_evidence(conn, chat)? {
        conn.execute(
            "INSERT INTO runner_head_session_hold
            (agent_id,runner_module,harness,native_session,confirmed_on,confirmed_rev,sent_rev)
            VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![
                chat.agent_id,
                chat.runner,
                chat.harness,
                chat.session,
                evidence.confirmed.map(|(on, _)| on),
                evidence.confirmed.map(|(_, rev)| rev.to_string()),
                evidence.sent_rev.map(|rev| rev.to_string())
            ],
        )?;
    }
    Ok(())
}

pub(crate) fn mark_live_holds_unknown(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        &format!(
            "INSERT INTO runner_head_session_hold(agent_id,runner_module,harness,native_session)
                SELECT agent_id,runner_module,harness,native_session FROM ({}) WHERE true
                ON CONFLICT(agent_id) DO UPDATE SET confirmed_on=NULL, confirmed_rev=NULL",
            crate::runner_head::LIVE_RUNNER_HEAD_SUMMARY_SQL
        ),
        [],
    )
    .map(|_| ())
}

impl AlfonsoCoreStore {
    pub fn first_runner_hold_upgrade(&self) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT value_json FROM module_config WHERE key=?1",
                [FIRST_HOLD_UPGRADE],
                |row| {
                    serde_json::from_str(&row.get::<_, String>(0)?)
                        .map_err(crate::agent_move::json_error)
                },
            )
            .optional()
        })
    }

    pub fn mark_live_runner_head_holds_unknown(&self) -> Result<(), CoreStoreError> {
        self.with_conn(mark_live_holds_unknown)
    }

    pub fn runner_head_wanted_holds(&self) -> Result<Vec<Wanted>, CoreStoreError> {
        self.with_read(|conn| {
            let sql = roster_sql();
            let mut query = conn.prepare_cached(&sql)?;
            let rows = query.query_map([], read_wanted)?;
            rows.collect()
        })
    }

    pub fn runner_head_wanted_hold(&self, agent: &str) -> Result<Option<Wanted>, CoreStoreError> {
        self.with_read(|conn| {
            let sql = wanted_sql(
                "",
                "b.agent_id=?1 AND (c.agent_id IS NOT NULL OR f.agent_id IS NOT NULL
                 OR EXISTS (SELECT 1 FROM runner_head_session_hold s WHERE s.agent_id=b.agent_id))",
            );
            conn.prepare_cached(&sql)?
                .query_row([agent], read_wanted)
                .optional()
        })
    }

    pub fn runner_head_person_sleep(&self, agent: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_move_hold_claim
             WHERE agent_id=?1 AND claim='person' AND (until_ms IS NULL OR until_ms>?2))",
                params![agent, now],
                |row| row.get(0),
            )
        })
    }

    pub fn runner_head_hold_evidence(&self, chat: &Chat) -> Result<Evidence, CoreStoreError> {
        self.with_read(|conn| {
            Ok(conn
                .query_row(
                    "SELECT confirmed_on, confirmed_rev, sent_rev FROM runner_head_session_hold
                 WHERE agent_id=?1 AND runner_module=?2 AND harness=?3 AND native_session=?4",
                    params![chat.agent_id, chat.runner, chat.harness, chat.session],
                    |row| {
                        let rev = |col| -> rusqlite::Result<Option<u64>> {
                            row.get::<_, Option<String>>(col)?
                                .map(|s| {
                                    s.parse().map_err(|error| {
                                        rusqlite::Error::FromSqlConversionFailure(
                                            col,
                                            rusqlite::types::Type::Text,
                                            Box::new(error),
                                        )
                                    })
                                })
                                .transpose()
                        };
                        Ok(Evidence {
                            confirmed: row.get::<_, Option<bool>>(0)?.zip(rev(1)?),
                            sent_rev: rev(2)?,
                        })
                    },
                )
                .optional()?
                .unwrap_or_default())
        })
    }

    pub fn record_runner_head_hold(
        &self,
        chat: &Chat,
        evidence: &Evidence,
    ) -> Result<bool, CoreStoreError> {
        // A release or harness switch during the call must not restore the old row.
        self.with_conn(|conn| Ok(conn.execute(
            &format!("INSERT INTO runner_head_session_hold
             (agent_id,runner_module,harness,native_session,confirmed_on,confirmed_rev,sent_rev)
             SELECT agent_id,runner_module,harness,native_session,?5,?6,?7
             FROM ({}) WHERE agent_id=?1 AND runner_module=?2 AND harness=?3 AND native_session=?4
             ON CONFLICT(agent_id) DO UPDATE SET runner_module=excluded.runner_module,
               harness=excluded.harness,native_session=excluded.native_session,
               confirmed_on=excluded.confirmed_on,confirmed_rev=excluded.confirmed_rev,sent_rev=excluded.sent_rev",
                crate::runner_head::LIVE_RUNNER_HEAD_SUMMARY_SQL),
            params![chat.agent_id, chat.runner, chat.harness, chat.session,
                evidence.confirmed.map(|(on, _)| on), evidence.confirmed.map(|(_, rev)| rev.to_string()),
                evidence.sent_rev.map(|rev| rev.to_string())],
        )? != 0))
    }

    pub fn staged_runner_head_hold_evidence(
        &self,
        chat: &Chat,
    ) -> Result<Option<Evidence>, CoreStoreError> {
        self.with_read(|conn| staged_evidence(conn, chat))
    }

    pub fn record_staged_runner_head_hold(
        &self,
        chat: &Chat,
        evidence: &Evidence,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| Ok(conn.execute(
            &format!("UPDATE runner_head_harness_switch SET progress_json=json_set(
                    coalesce(progress_json,'{{}}'),'$._session_hold',json(?5)) WHERE {STAGED_CHAT} AND state='running'"),
            params![chat.agent_id,chat.runner,chat.harness,chat.session,serde_json::to_string(evidence).map_err(crate::agent_move::json_error)?],
        )? != 0))
    }
}

fn roster_sql() -> String {
    // Keep agents with a saved runner hold in the roster after the person's claim is removed,
    // so the watcher can still tell the runner to lift the hold.
    // CROSS JOIN makes SQLite resolve bindings by candidate instead of scanning the fleet.
    format!(
        "WITH candidate AS (
             SELECT agent_id FROM inbox_move_hold_claim WHERE claim='person'
             UNION SELECT agent_id FROM runner_head_session_hold
         ) {}",
        wanted_sql("candidate CROSS JOIN ", "b.agent_id=candidate.agent_id")
    )
}

fn wanted_sql(source: &str, predicate: &str) -> String {
    format!("SELECT b.agent_id,b.runner_module,b.harness,b.native_session,b.project_root,
                    c.agent_id IS NOT NULL,c.until_ms,f.agent_id IS NOT NULL
              FROM {source}({}) b LEFT JOIN inbox_move_hold_claim c ON c.agent_id=b.agent_id AND c.claim='person'
              LEFT JOIN agent_move_freeze f ON f.agent_id=b.agent_id
              WHERE {predicate}", crate::runner_head::LIVE_RUNNER_HEAD_SUMMARY_SQL)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_hold_roster_does_not_visit_unrelated_bindings() {
        let dir = crate::ScratchDir::new("session-hold-roster");
        let descriptor = crate::dev_descriptor(
            "session-hold-roster",
            dir.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store.with_conn(|conn| conn.execute_batch(
            "WITH RECURSIVE seq(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id<512)
             INSERT INTO runner_head_binding (agent_id,runner_module,harness,native_session,project_root,
                 model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
             SELECT 'head-'||id,'thalamus-harness','opencode2','ses-'||id,'/fixture','{}','{}','plan',1,2,1,2 FROM seq;
             INSERT INTO inbox_move_hold_claim(agent_id,claim,until_ms,created_at_ms)
             SELECT agent_id,'restart',30,3 FROM runner_head_binding;",
        )).unwrap();
        store
            .with_read(|conn| {
                let sql = roster_sql();
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map([], |row| row.get::<_, String>(3))?
                    .collect::<Result<Vec<_>, _>>()?;
                let mut statement = conn.prepare(&sql)?;
                assert!(statement.query([])?.next()?.is_none());
                let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
                eprintln!("Sleep roster: {steps} VM steps; {}", plan.join("; "));
                assert!(steps < 100, "untouched fleet took {steps} steps: {plan:?}");
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn session_hold_migration_rehearses_existing_chat_and_claims() {
        use crate::inbox::{DndLayerKey, MoveHoldOwner};
        let dir = crate::ScratchDir::new("session-hold-migration");
        let descriptor = crate::dev_descriptor(
            "session-hold-migration",
            dir.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .register_inbox_test_head("head", "opencode2", "ses_fixture")
            .unwrap();
        store.with_conn(|conn| conn.execute(
            "INSERT INTO runner_head_binding (agent_id,runner_module,harness,native_session,project_root,
                 model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
             VALUES ('head','thalamus-harness','opencode2','ses_fixture','/fixture','{}','{}','plan',1,2,1,2)", []
        )).unwrap();
        let hold = DndLayerKey::MoveHold("head".into());
        store
            .inbox_dnd_set_for(&hold, Some(20), 3, MoveHoldOwner::Person)
            .unwrap()
            .unwrap();
        store
            .inbox_dnd_set_for(&hold, Some(30), 4, MoveHoldOwner::Restart)
            .unwrap()
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "DROP TRIGGER runner_head_session_hold_forget_replaced_chat;
             DROP TRIGGER runner_head_session_hold_forget_aborted_switch;
             DROP TABLE runner_head_session_hold;
             DELETE FROM cortexkit_schema_version WHERE namespace='runner_head_session_hold';",
                )
            })
            .unwrap();
        drop(store);

        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let wanted = store.runner_head_wanted_hold("head").unwrap().unwrap();
        assert!(wanted.on_at(19));
        assert!(!wanted.on_at(20), "the restart claim must not extend Sleep");
        assert!(store
            .runner_head_hold_evidence(&wanted.chat)
            .unwrap()
            .confirmed
            .is_none());
        let evidence = Evidence {
            confirmed: Some((true, u64::MAX - 1)),
            sent_rev: None,
        };
        assert!(store
            .record_runner_head_hold(&wanted.chat, &evidence)
            .unwrap());
        assert_eq!(
            store.runner_head_wanted_holds().unwrap(),
            vec![wanted.clone()]
        );
        store
            .inbox_dnd_clear_for(&hold, 5, MoveHoldOwner::Person)
            .unwrap();
        assert_eq!(
            store.runner_head_wanted_holds().unwrap(),
            vec![Wanted {
                chat: wanted.chat.clone(),
                person_claim: None,
                moving_from_here: false,
            }],
        );
        assert_eq!(
            store
                .runner_head_hold_evidence(&wanted.chat)
                .unwrap()
                .confirmed,
            evidence.confirmed
        );
        store.with_conn(|conn| conn.execute("UPDATE runner_head_binding SET native_session='ses_changed' WHERE agent_id='head'", [])).unwrap();
        assert!(store
            .runner_head_hold_evidence(&wanted.chat)
            .unwrap()
            .confirmed
            .is_none());
        store
            .with_conn(|conn| {
                conn.execute("DELETE FROM runner_head_binding WHERE agent_id='head'", [])
            })
            .unwrap();
        assert!(!store
            .record_runner_head_hold(&wanted.chat, &evidence)
            .unwrap());
        assert!(store
            .runner_head_hold_evidence(&wanted.chat)
            .unwrap()
            .confirmed
            .is_none());
    }
}
