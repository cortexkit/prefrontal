use super::*;
use std::collections::BTreeMap;

const SEEDED: &str = "follow_newest.rollback_seeded_from";
const DEFERRED: &str = "follow_newest.rollback_deferred";
const LOCAL_HEADS: &str = "
    FROM runner_head_binding b JOIN agent a USING(agent_id)
    JOIN machine_binding m ON m.machine_id=a.residence_machine_id AND m.binding_kind='local'
    WHERE a.residence_state='live' AND a.terminal_reason IS NULL AND b.probe=0
       AND a.residence_harness=b.harness
       AND COALESCE(json_extract(a.residence_address_json,'$.session'),
           json_extract(a.residence_address_json,'$.lineage'))=b.native_session";

fn deferred_candidates(conn: &Connection) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT value_json FROM module_config WHERE key=?1",
        [DEFERRED],
        |r| r.get(0),
    )
    .optional()
}

fn save_deferred(
    conn: &Connection,
    candidates: &BTreeMap<String, Attempt>,
    now: i64,
) -> rusqlite::Result<()> {
    if candidates.is_empty() {
        conn.execute("DELETE FROM module_config WHERE key=?1", [DEFERRED])?;
    } else {
        conn.execute(
            "INSERT INTO module_config (key,value_json,updated_at) VALUES (?1,?2,?3)
             ON CONFLICT(key) DO UPDATE SET value_json=?2, updated_at=?3",
            params![
                DEFERRED,
                serde_json::to_string(candidates).map_err(json_error)?,
                now
            ],
        )?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Stage the checks and their holds before starting delivery or registry sync.
    /// The store clock may report the same rollback again if startup was interrupted.
    pub fn stage_follow_newest_rollback(&self, from: i64, now: i64) -> Result<(), CoreStoreError> {
        let staged = self
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction_with_behavior(
                    conn,
                    TransactionBehavior::Immediate,
                )?;
                let seeded = tx
                    .query_row(
                        "SELECT value_json FROM module_config WHERE key=?1",
                        [SEEDED],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?;
                let from = from.to_string();
                if seeded.as_deref() == Some(from.as_str()) {
                    return Ok(false);
                }
                let mut query = tx.prepare(&format!(
                "SELECT b.agent_id, b.harness, b.runner_module, b.native_session, a.residence_epoch,
                        EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=b.agent_id)
                 {LOCAL_HEADS}"
            ))?;
                let heads = query
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            Attempt {
                                harness: row.get(1)?,
                                runner: row.get(2)?,
                                session: row.get(3)?,
                                residence_epoch: row.get(4)?,
                                phase: Phase::CheckRollback,
                                retry_at_ms: now,
                                retries: 0,
                                started_at_ms: now,
                                choice: None,
                            },
                            row.get::<_, bool>(5)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                drop(query);
                let mut deferred: BTreeMap<String, Attempt> = deferred_candidates(&tx)?
                    .map(|body| serde_json::from_str(&body).map_err(json_error))
                    .transpose()?
                    .unwrap_or_default();
                for (agent, attempt, frozen) in heads {
                    if frozen {
                        deferred.insert(agent, attempt);
                        continue;
                    }
                    deferred.remove(&agent);
                    if switch_harness::switch_is_open(&tx, &agent)?
                        || crate::agent_move::reserved(&tx, &agent)?
                        || load(&tx, &agent)?.is_some()
                    {
                        continue;
                    }
                    save(&tx, &agent, Some(&attempt))?;
                    crate::inbox::establish_agent_move_hold(&tx, &agent, now)?;
                }
                save_deferred(&tx, &deferred, now)?;
                tx.execute(
                    "INSERT INTO module_config (key,value_json,updated_at) VALUES (?1,?2,?3)
                 ON CONFLICT(key) DO UPDATE SET value_json=?2, updated_at=?3",
                    params![SEEDED, from, now],
                )?;
                tx.commit_at(now)?;
                Ok(true)
            })
            .map_err(store_error)?;
        if staged {
            self.follows_newest.changed();
        }
        Ok(())
    }

    /// Only reconsider bindings that were frozen when the rollback's newest-chat checks were staged.
    pub fn stage_thawed_follow_newest_checks(&self, now: i64) -> Result<(), CoreStoreError> {
        if self
            .with_read(deferred_candidates)
            .map_err(store_error)?
            .is_none()
        {
            return Ok(());
        }
        let staged = self
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction_with_behavior(
                    conn,
                    TransactionBehavior::Immediate,
                )?;
                let Some(body) = deferred_candidates(&tx)? else {
                    return Ok(false);
                };
                let candidates: BTreeMap<String, Attempt> =
                    serde_json::from_str(&body).map_err(json_error)?;
                let mut waiting = BTreeMap::new();
                let mut staged = false;
                let mut local = tx.prepare(&format!(
                    "SELECT EXISTS(SELECT 1 {LOCAL_HEADS}
                AND b.agent_id=?1 AND b.harness=?2 AND b.runner_module=?3
                AND b.native_session=?4 AND a.residence_epoch=?5)"
                ))?;
                let count = candidates.len();
                for (agent, mut attempt) in candidates {
                    if !local.query_row(
                        params![
                            agent,
                            attempt.harness,
                            attempt.runner,
                            attempt.session,
                            attempt.residence_epoch
                        ],
                        |row| row.get::<_, bool>(0),
                    )? || load(&tx, &agent)?.is_some()
                    {
                        continue;
                    }
                    if crate::agent_move::frozen(&tx, &agent)?
                        || crate::agent_move::reserved(&tx, &agent)?
                        || switch_harness::switch_is_open(&tx, &agent)?
                    {
                        waiting.insert(agent, attempt);
                        continue;
                    }
                    attempt.started_at_ms = now;
                    attempt.retry_at_ms = now;
                    save(&tx, &agent, Some(&attempt))?;
                    crate::inbox::establish_agent_move_hold(&tx, &agent, now)?;
                    staged = true;
                }
                drop(local);
                if waiting.len() != count {
                    save_deferred(&tx, &waiting, now)?;
                    tx.commit_at(now)?;
                }
                Ok(staged)
            })
            .map_err(store_error)?;
        if staged {
            self.follows_newest.changed();
        }
        Ok(())
    }

    pub fn complete_follow_newest_check(
        &self,
        agent: &str,
        expected: &Attempt,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let changed = self
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction_with_behavior(
                    conn,
                    TransactionBehavior::Immediate,
                )?;
                if !matches!(expected.phase, Phase::CheckRollback | Phase::UseNewer)
                    || !current(&tx, agent, expected)?
                {
                    return Ok(false);
                }
                save(&tx, agent, None)?;
                crate::entorhinal_head_registration::keep_registered_head(&tx, agent)?;
                switch_harness::clear_hold(&tx, agent, now)?;
                if expected.phase == Phase::UseNewer {
                    notice(&tx, agent, expected, Told::NewerGone, now)?;
                }
                tx.commit_at(now)?;
                Ok(true)
            })
            .map_err(store_error)?;
        if changed {
            self.inbox_changed_for(&crate::inbox::InboxTarget::Head(agent.into()));
        }
        Ok(())
    }

    pub fn follow_newest_source_missing(
        &self,
        agent: &str,
        expected: &Attempt,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            if expected.phase != Phase::CheckRollback || !current(&tx, agent, expected)? {
                return Ok(());
            }
            let next = Attempt {
                phase: Phase::Find,
                retry_at_ms: now,
                retries: 0,
                ..expected.clone()
            };
            save(&tx, agent, Some(&next))?;
            tx.commit_at(now)
        })
        .map_err(store_error)
    }
}
