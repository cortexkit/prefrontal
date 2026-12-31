use super::*;

const SEEDED: &str = "follow_newest.rollback_seeded_from";

impl AlfonsoCoreStore {
    /// Stage the checks and their holds before starting delivery or registry sync.
    /// The store clock may report the same rollback again if startup was interrupted.
    pub fn stage_follow_newest_rollback(&self, from: i64, now: i64) -> Result<(), CoreStoreError> {
        let staged = self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let seeded = tx.query_row(
                "SELECT value_json FROM module_config WHERE key=?1",
                [SEEDED],
                |row| row.get::<_, String>(0),
            ).optional()?;
            let from = from.to_string();
            if seeded.as_deref() == Some(from.as_str()) {
                return Ok(false);
            }
            let mut query = tx.prepare(
                "SELECT b.agent_id, b.harness, b.runner_module, b.native_session, a.residence_epoch
                 FROM runner_head_binding b JOIN agent a USING(agent_id)
                 JOIN machine_binding m ON m.machine_id=a.residence_machine_id AND m.binding_kind='local'
                 WHERE a.residence_state='live' AND a.terminal_reason IS NULL AND b.probe=0
                   AND a.residence_harness=b.harness
                   AND COALESCE(json_extract(a.residence_address_json,'$.session'),
                       json_extract(a.residence_address_json,'$.lineage'))=b.native_session",
            )?;
            let heads = query.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, Attempt {
                    harness: row.get(1)?, runner: row.get(2)?, session: row.get(3)?,
                    residence_epoch: row.get(4)?, phase: Phase::CheckRollback, retry_at_ms: now,
                    retries: 0, started_at_ms: now, choice: None,
                }))
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            drop(query);
            for (agent, attempt) in heads {
                if switch_harness::switch_is_open(&tx, &agent)?
                    || crate::agent_move::reserved(&tx, &agent)?
                    || load(&tx, &agent)?.is_some()
                {
                    continue;
                }
                save(&tx, &agent, Some(&attempt))?;
                crate::inbox::establish_agent_move_hold(&tx, &agent, now)?;
            }
            tx.execute(
                "INSERT INTO module_config (key,value_json,updated_at) VALUES (?1,?2,?3)
                 ON CONFLICT(key) DO UPDATE SET value_json=?2, updated_at=?3",
                params![SEEDED, from, now],
            )?;
            tx.commit_at(now)?;
            Ok(true)
        }).map_err(store_error)?;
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
