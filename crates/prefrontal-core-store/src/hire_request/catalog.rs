use super::*;
use crate::catalog_reconcile;

pub struct CatalogHireMarker<'a> {
    pub request_key: &'a str,
    pub agent_id: &'a str,
    pub version: &'a str,
    pub configuration: &'a InitialAgentConfiguration,
}

pub struct DeferredCatalogHire {
    pub request: HireRequest,
    pub package: String,
    pub proposer: Option<String>,
    pub failed_attempts: u32,
}

fn deferred_persona(
    c: &Connection,
    key: &str,
    agent: &str,
) -> rusqlite::Result<Option<(String, bool)>> {
    c.query_row(
        "SELECT d.package,
                NOT EXISTS (SELECT 1 FROM agent_configuration a WHERE a.agent_id=d.agent_id AND a.persona_id=d.package)
                AND NOT EXISTS (SELECT 1 FROM runner_head_binding b WHERE b.agent_id=d.agent_id
                                AND (b.host_started_at_ms IS NOT NULL OR b.adopted_at_ms IS NOT NULL))
           FROM catalog_hire_deferred_start d WHERE d.request_key=?1 AND d.agent_id=?2 AND d.state='waiting'",
        params![key, agent],
        |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()
}

pub(super) fn encode<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

pub(crate) fn freeze_marker(
    c: &Connection,
    marker: &CatalogHireMarker<'_>,
) -> rusqlite::Result<()> {
    let changed = c.execute(
        "INSERT INTO catalog_hire_unfinished (request_key,agent_id,package,version,configuration_json)
         SELECT ?1,?2,?3,?4,?5 FROM hire_requests WHERE request_key=?1
           AND last_completed_step='a' AND state IN ('pending','failed')
         ON CONFLICT(request_key) DO UPDATE SET agent_id=excluded.agent_id,
          version=excluded.version,configuration_json=excluded.configuration_json
         WHERE catalog_hire_unfinished.configuration_json IS NULL",
        params![marker.request_key, marker.agent_id, marker.configuration.persona_id,
            marker.version, encode(marker.configuration)?],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

pub(super) fn cancel(c: &Connection, key: &str) -> rusqlite::Result<()> {
    for sql in [
        "DELETE FROM catalog_hire_unfinished WHERE request_key=?1",
        "DELETE FROM agent_catalog_hire_fence WHERE request_key=?1",
        "DELETE FROM catalog_hire_read_due WHERE request_key=?1",
    ] {
        c.execute(sql, [key])?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn prepare_deferred_catalog_hire_start(
        &self,
        key: &str,
        agent: &str,
        package: Option<&str>,
        proposer: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            if let Some(package) = package {
                tx.execute("INSERT OR IGNORE INTO catalog_hire_deferred_start(request_key,agent_id,package,proposer)
                    VALUES (?1,?2,?3,?4)", params![key,agent,package,proposer])?;
            }
            let notifying = tx.query_row("SELECT EXISTS(SELECT 1 FROM catalog_hire_deferred_start WHERE request_key=?1 AND state='notifying')", [key], |r| r.get(0))?;
            tx.commit()?;
            Ok(notifying)
        })
    }

    pub fn defer_catalog_hire_start(
        &self,
        key: &str,
        agent: &str,
        now: i64,
    ) -> Result<HireReply, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let reply = HireReply::Started { agent_id: agent.to_owned() };
            update_reply_at(&tx, key, &reply, now, Some(HireStep::C))?;
            if tx.execute("UPDATE catalog_hire_deferred_start SET state='waiting' WHERE request_key=?1 AND state='notifying'", [key])? != 1 {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
            tx.commit()?;
            Ok(reply)
        })
    }

    pub fn deferred_catalog_hire_starts(&self) -> Result<Vec<DeferredCatalogHire>, CoreStoreError> {
        self.with_read(|c| {
            let mut s = c.prepare(&format!("SELECT request_key,package,proposer,failed_attempts FROM catalog_hire_deferred_start WHERE {}", start_status::DEFERRED_START_RESUMES))?;
            let rows = s.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
            rows.map(|row| {
                let (key, package, proposer, failed_attempts) = row?;
                Ok(DeferredCatalogHire {
                    request: load(c, &key)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?,
                    package,
                    proposer,
                    failed_attempts,
                })
            }).collect()
        })
    }

    pub fn finish_deferred_catalog_hire(
        &self,
        key: &str,
        retracted: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute("UPDATE catalog_hire_deferred_start SET state=?2,last_error=NULL,last_error_detail=NULL WHERE request_key=?1 AND state='waiting'",
                params![key, if retracted {"persona_retracted"} else {"started"}])?;
            Ok(())
        })
    }

    pub fn catalog_hire_waiting_for_persona(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| c.query_row("SELECT EXISTS(SELECT 1 FROM catalog_hire_deferred_start WHERE agent_id=?1 AND state='waiting')", [agent], |r| r.get(0)))
    }

    /// The current package and whether it was replaced before the chat started.
    pub fn deferred_catalog_hire_persona(
        &self,
        key: &str,
        agent: &str,
    ) -> Result<Option<(String, bool)>, CoreStoreError> {
        self.with_read(|c| deferred_persona(c, key, agent))
    }

    pub fn record_deferred_catalog_hire_failure(
        &self,
        key: &str,
        agent: &str,
        step: HireStep,
        failure: &HireFailure,
        terminal: bool,
        retracted_package: Option<&str>,
        now: i64,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            // The person can choose a replacement while the starter is checking
            // the runner. Only settle the retraction the starter actually saw.
            if let Some(expected) = retracted_package {
                if !deferred_persona(&tx, key, agent)?.is_some_and(|(package, retracted)| retracted && package == expected) {
                    return Err(rusqlite::Error::QueryReturnedNoRows);
                }
            }
            if tx.execute(
                "UPDATE catalog_hire_deferred_start SET state=?2,failed_attempts=failed_attempts+1,last_error=?3,last_error_detail=?5
                 WHERE request_key=?1 AND agent_id=?4 AND state='waiting'",
                params![key, if terminal { "failed" } else { "waiting" }, failure.code, agent, failure.detail],
            )? == 0 {
                return Ok(None);
            }
            let proposer = if terminal {
                // Deferral marks the request Started before the runner starts. Only the deferred starter may replace that reply.
                let reply = HireReply::failed(step, failure.clone(), Some(agent.to_owned()));
                if tx.execute(
                    "UPDATE hire_requests SET state='failed',reply_json=?2,updated_at_ms=?3
                     WHERE request_key=?1 AND agent_id=?4 AND state='started' AND last_completed_step='c'",
                    params![key, reply_json(&reply)?, now, agent],
                )? != 1 {
                    return Err(rusqlite::Error::QueryReturnedNoRows);
                }
                crate::ask::hire_decision::notify_deferred_hire_failure(&tx, key, agent, failure, now)?
            } else {
                None
            };
            tx.commit()?;
            Ok(proposer)
        })
    }

    pub fn frozen_hire_configuration(
        &self,
        key: &str,
    ) -> Result<Option<InitialAgentConfiguration>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT initial_configuration_json FROM hire_requests
             WHERE request_key=?1 AND initial_configuration_json IS NOT NULL",
                [key],
                |r| decode(r, 0),
            )
            .optional()
        })
    }

    pub fn freeze_legacy_hire_configuration(
        &self,
        key: &str,
        initial: &InitialAgentConfiguration,
        dropped: &[String],
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            let written = tx.execute("UPDATE hire_requests SET initial_configuration_json=?2 WHERE request_key=?1
                AND initial_configuration_json IS NULL AND last_completed_step='b' AND state IN ('pending','failed')", params![key,encode(initial)?])?;
            if written != 0 && !dropped.is_empty() {
                tx.execute("INSERT INTO hire_configuration_dropped VALUES (?1,?2)", params![key,encode(&dropped)?])?;
            }
            tx.commit()
        })
    }

    pub fn dropped_hire_configuration(
        &self,
        key: &str,
    ) -> Result<Option<Vec<String>>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT items_json FROM hire_configuration_dropped WHERE request_key=?1",
                [key],
                |r| decode(r, 0),
            )
            .optional()
        })
    }

    pub fn pending_catalog_hires(&self) -> Result<Vec<HireRequest>, CoreStoreError> {
        self.with_read(|c| {
            let mut s = c.prepare_cached(&format!(
                "SELECT h.request_key FROM hire_requests h WHERE {CATALOG_HIRE_RECOVERY_PENDING}
                 ORDER BY h.updated_at_ms, h.request_key"
            ))?;
            let keys = s.query_map([], |r| r.get::<_, String>(0))?;
            keys.map(|key| load(c, &key?)?.ok_or(rusqlite::Error::QueryReturnedNoRows))
                .collect()
        })
    }

    /// The hires of project heads that were done since `since`.
    pub fn head_hires_started_since(&self, since: i64) -> Result<Vec<HireRequest>, CoreStoreError> {
        self.with_read(|c| {
            let mut s = c.prepare(
                "SELECT request_key FROM hire_requests
                 WHERE state='started' AND placement='head' AND updated_at_ms>=?1",
            )?;
            let keys = s.query_map([since], |r| r.get::<_, String>(0))?;
            keys.map(|key| load(c, &key?)?.ok_or(rusqlite::Error::QueryReturnedNoRows))
                .collect()
        })
    }

    pub fn catalog_hire_read_obligations(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            let mut s = c.prepare("SELECT request_key FROM catalog_hire_read_due")?;
            let keys = s.query_map([], |r| r.get(0))?;
            keys.collect()
        })
    }

    pub fn settle_catalog_hire_reads(&self, started_with: &[String]) -> Result<(), CoreStoreError> {
        if started_with.is_empty() {
            return Ok(());
        }
        self.with_conn_mut(|c| {
            let tx = c.transaction()?;
            let mut s = tx.prepare(
                "DELETE FROM catalog_hire_read_due WHERE request_key=?1
                AND NOT EXISTS (SELECT 1 FROM agent_catalog_hire_fence WHERE request_key=?1)",
            )?;
            for key in started_with {
                s.execute([key])?;
            }
            drop(s);
            tx.commit()
        })
    }

    pub fn catalog_hire_selection_lost(&self, key: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_hire_selection_lost WHERE request_key=?1)",
                [key],
                |r| r.get(0),
            )
        })
    }

    /// The catalog persona that this hire was approved with, or that the person chose
    /// while its start waited, once the catalog has replaced it with the default persona
    /// in the agent's configuration.
    pub fn replaced_hire_persona(&self, key: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT h.approved FROM (
                    SELECT agent_id, coalesce(
                        (SELECT package FROM catalog_hire_deferred_start WHERE request_key=?1),
                        json_extract(params_json,'$.persona.package'),
                        json_extract(initial_configuration_json,'$.persona_id')) AS approved
                    FROM hire_requests WHERE request_key=?1) h
                 JOIN agent_configuration a ON a.agent_id=h.agent_id
                 WHERE h.approved LIKE '@%' AND h.approved<>?2
                   AND a.persona_id=?2 AND a.autonomy_only=0",
                params![key, catalog_reconcile::SWE_HEAD_CATALOG_PERSONA],
                |r| r.get(0),
            )
            .optional()
        })
    }

    pub fn checkpoint_catalog_hire(
        &self,
        key: &str,
        agent: &str,
        package: &str,
        version: &str,
        generation: Option<u64>,
        now: i64,
    ) -> Result<HireRequest, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let request = checkpoint(&tx, key, HireStep::C, agent, now)?;
            let initial = tx
                .query_row(
                    "SELECT configuration_json FROM catalog_hire_unfinished WHERE request_key=?1
                 AND configuration_json IS NOT NULL AND package=?2 AND version=?3",
                    params![key, package, version],
                    |r| decode::<InitialAgentConfiguration>(r, 0),
                )
                .optional()?;
            let revision = tx
                .query_row(
                    "SELECT revision FROM agent_configuration WHERE agent_id=?1",
                    [agent],
                    |r| r.get(0),
                )
                .optional()?
                .unwrap_or(0);
            if revision != 0 {
                tx.execute(
                    "DELETE FROM agent_configuration_item WHERE agent_id=?1 AND EXISTS
                    (SELECT 1 FROM agent_configuration WHERE agent_id=?1 AND persona_id<>?2)",
                    params![agent, package],
                )?;
            }
            let configuration_key = hire_create_relay_key(key);
            apply_in_transaction(
                &tx,
                ApplyAgentConfiguration {
                    agent_id: agent,
                    persona_id: package,
                    persona_incarnation: initial
                        .as_ref()
                        .and_then(|i| i.persona_incarnation.as_deref()),
                    expected_revision: revision,
                    updated_at_ms: now,
                    updated_by: ConfigurationActor::Person,
                    request_key: &configuration_key,
                    changes: initial.as_ref().map_or(&[], |i| i.changes.as_slice()),
                },
            )?
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            tx.execute(
                "INSERT INTO agent_catalog_hire_fence VALUES (?1,?2,?3,?4,?5)",
                params![
                    agent,
                    key,
                    package,
                    version,
                    generation.map(i64::try_from).transpose().map_err(|error| {
                        rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                    })?
                ],
            )?;
            tx.execute("INSERT INTO catalog_hire_read_due VALUES (?1)", [key])?;
            tx.execute(
                "DELETE FROM catalog_hire_unfinished WHERE request_key=?1",
                [key],
            )?;
            if let Some(selection) = self
                .catalog_selection
                .lock()
                .expect("catalog selection lock")
                .as_ref()
            {
                catalog_reconcile::release_hire_fence(&tx, selection, agent, now)?;
            }
            tx.commit()?;
            Ok(request)
        })
    }
}
