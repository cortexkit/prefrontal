//! Successful head registrations are receipts for an exact residence, not for
//! the agent forever: a session, root, or hosting runner change needs a new write.

use rusqlite::{params, Connection, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadRegistration {
    pub agent_id: String,
    pub harness: String,
    pub native_session: String,
    pub project_root: String,
    pub runner: Option<String>,
    pub residence_epoch: i64,
    pub attempts: i64,
}

pub(crate) fn clear_revisions(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE entorhinal_head_registration SET registration_revision=NULL,changed_revision=NULL
         WHERE agent_id=?1 AND (registration_revision IS NOT NULL OR changed_revision IS NOT NULL)",
        [agent],
    )?;
    Ok(())
}

pub(crate) fn keep_registered_head(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    // A check only settles the revision that triggered it. If another write has
    // since advanced the registry, the next registration will have to compare again.
    conn.execute(
        "UPDATE entorhinal_head_registration SET registration_revision=changed_revision,
             changed_revision=NULL,registered_at_ms=NULL,retry_due_at_ms=NULL
         WHERE agent_id=?1 AND changed_revision IS NOT NULL",
        [agent],
    )?;
    Ok(())
}

pub(crate) fn forget_registration_change(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE entorhinal_head_registration SET changed_revision=NULL
         WHERE agent_id=?1 AND changed_revision IS NOT NULL",
        [agent],
    )?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadSessionEnd {
    pub agent_id: String,
    pub residence_epoch: i64,
    pub harness: String,
    pub native_session: String,
    pub runner: Option<String>,
    pub attempts: i64,
}

fn retry_due(now: i64, attempts: i64) -> i64 {
    now.saturating_add(
        60_000_i64
            .saturating_mul(1_i64 << (attempts - 1).clamp(0, 6))
            .min(3_600_000),
    )
}

fn registration_may_have_committed(failure: Option<&str>) -> bool {
    let Some(failure) = failure else { return true };
    let cause = if failure.starts_with("agent_claim_unavailable: agent.register_session for agent:")
    {
        failure
            .split_once(" failed: ")
            .map(|(_, cause)| cause)
            .unwrap_or("")
    } else {
        failure
    };
    matches!(
        cause.split(':').next(),
        Some("transport_failure" | "timeout" | "relay_outcome_unknown" | "invalid_reply")
    )
}

const CREATE_ROOT_SQL: &str = r#"(SELECT NULLIF(json_extract(c.local_fields_json, '$.registration_project_root'), '')
                  FROM agent_identity_create_continuation c
                 WHERE c.agent_id = a.agent_id
                   AND json_extract(c.local_fields_json, '$.residence.harness') = a.residence_harness
                   AND json_extract(json_extract(c.local_fields_json, '$.residence.address_json'), '$.session')
                       = json_extract(a.residence_address_json, '$.session')
                 ORDER BY c.completed_at_ms DESC LIMIT 1)"#;

/// Roots come only from the matching session's address, runner binding, local
/// session records, create continuation, or earlier registration. A project's root is not necessarily
/// the directory of a particular session in a multi-root project.
pub const HEAD_REGISTRATION_CANDIDATES_SQL: &str = r#"
WITH heads AS (
    SELECT a.agent_id, a.residence_harness AS harness,
           json_extract(a.residence_address_json, '$.session') AS native_session,
           a.residence_epoch,
           COALESCE(
               NULLIF(h.project_root, ''),
               NULLIF(json_extract(a.residence_address_json, '$.project_root'), ''),
               (SELECT NULLIF(n.directory, '') FROM primary_session_evidence n
                 WHERE n.session_id = json_extract(a.residence_address_json, '$.session')),
               /* host root */ NULL,
               /* create continuation */ NULL,
               CASE WHEN r.harness = a.residence_harness
                          AND r.native_session = json_extract(a.residence_address_json, '$.session')
                    THEN r.project_root END
           ) AS project_root,
           h.runner_module AS runner
      FROM agent a
      LEFT JOIN runner_head_binding h ON h.agent_id = a.agent_id
           AND h.harness = a.residence_harness
           AND h.native_session = json_extract(a.residence_address_json, '$.session')
           AND (h.host_started_at_ms IS NOT NULL OR h.adopted_at_ms IS NOT NULL)
      LEFT JOIN entorhinal_head_registration r ON r.agent_id = a.agent_id
     WHERE a.terminal_reason IS NULL
       AND a.residence_state = 'live'
       AND a.residence_machine_id = ?1
       AND NOT EXISTS (SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=a.agent_id AND e.status='archived')
        AND (a.residence_harness IN ('opencode', 'pi', 'broca')
             OR a.residence_harness IN (SELECT value FROM json_each(?5)))
       AND length(trim(json_extract(a.residence_address_json, '$.session'))) > 0
       AND (?3 IS NULL OR a.agent_id = ?3)
), pending AS (
    SELECT heads.*, r.attempts, r.registered_at_ms, r.retry_due_at_ms, r.last_attempt_at_ms,
           (r.harness = heads.harness AND r.native_session = heads.native_session
            AND r.project_root = heads.project_root AND r.runner IS heads.runner
            AND r.residence_epoch = heads.residence_epoch) AS same_binding
      FROM heads LEFT JOIN entorhinal_head_registration r ON r.agent_id = heads.agent_id
     WHERE length(trim(heads.project_root)) > 0
)
SELECT agent_id, harness, native_session, project_root, runner, residence_epoch,
       CASE WHEN same_binding THEN attempts ELSE 0 END AS attempts
  FROM pending
 WHERE NOT COALESCE(same_binding, 0)
    OR (registered_at_ms IS NULL AND COALESCE(retry_due_at_ms, 0) <= ?2)
 ORDER BY COALESCE(last_attempt_at_ms, 0), agent_id
 LIMIT ?4
"#;

impl AlfonsoCoreStore {
    /// A planned or adopted runner, an open harness switch, or a running import
    /// can still take ownership of a head that Entorhinal lists without a runner.
    /// An import reserves its source session before it has an agent ID.
    pub fn entorhinal_head_has_local_owner(
        &self,
        agent: &str,
        harness: &str,
        native_session: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1 AND native_session=?2)
                     OR EXISTS(SELECT 1 FROM runner_head_harness_switch WHERE agent_id=?1 AND phase='open')
                     OR EXISTS(SELECT 1 FROM import_run_row r JOIN import_run i USING (import_id)
                                WHERE i.state='running' AND (r.agent_id=?1
                                   OR (r.chat_harness=?3 AND r.chat_session=?2)))",
                params![agent, native_session, harness],
                |row| row.get(0),
            )
        })
    }

    pub fn entorhinal_head_candidates(
        &self,
        machine_id: &str,
        now: i64,
        agent_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<HeadRegistration>, CoreStoreError> {
        self.with_read(|connection| {
            // Older test schemas have no saved create operations. Production
            // stores retain their transport roots as evidence for the same session.
            let mut sql = if self.is_agent_identity_cut() {
                HEAD_REGISTRATION_CANDIDATES_SQL.replace("/* create continuation */ NULL", CREATE_ROOT_SQL)
            } else {
                HEAD_REGISTRATION_CANDIDATES_SQL.to_owned()
            };
            if crate::peer_messages::has_harness_instance_table(connection)? {
                sql = sql.replace("/* host root */ NULL", "(SELECT COALESCE(NULLIF(host.session_directory_ref, ''), NULLIF(host.work_directory, '')) FROM harness_instance host WHERE host.session_id = json_extract(a.residence_address_json, '$.session') AND COALESCE(NULLIF(host.session_directory_ref, ''), NULLIF(host.work_directory, '')) IS NOT NULL LIMIT 1)");
            }
            connection.prepare_cached(&sql)?.query_map(
                params![machine_id, now, agent_id, limit as i64,
                    serde_json::json!(crate::agent_registry::THALAMUS_RUNNER_HEAD_HARNESSES).to_string()],
                |row| Ok(HeadRegistration {
                    agent_id: row.get(0)?,
                    harness: row.get(1)?,
                    native_session: row.get(2)?,
                    project_root: row.get(3)?,
                    runner: row.get(4)?,
                    residence_epoch: row.get(5)?,
                    attempts: row.get(6)?,
                }),
            )?.collect()
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

impl AlfonsoCoreStore {
    pub fn entorhinal_registration_revision(
        &self,
        agent: &str,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT registration_revision FROM entorhinal_head_registration WHERE agent_id=?1",
                [agent],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()
            .map(Option::flatten)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn record_entorhinal_head_registration(
        &self,
        head: &HeadRegistration,
        now: i64,
        failure: Option<&str>,
    ) -> Result<(), CoreStoreError> {
        self.record_entorhinal_head_registration_with_revision(head, now, failure, None)
    }

    pub fn record_entorhinal_head_registration_with_revision(
        &self,
        head: &HeadRegistration,
        now: i64,
        failure: Option<&str>,
        revision: Option<i64>,
    ) -> Result<(), CoreStoreError> {
        let attempts = if failure.is_some() {
            head.attempts.saturating_add(1)
        } else {
            0
        };
        let retry_due = failure.map(|_| retry_due(now, attempts));
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            transaction.execute(
                "INSERT INTO entorhinal_head_session_end
                    (agent_id, residence_epoch, harness, native_session, runner, queued_at_ms)
                 SELECT agent_id, residence_epoch, harness, native_session, COALESCE(runner, ''), ?2
                   FROM entorhinal_head_registration
                  WHERE agent_id = ?1 AND may_have_registered = 1
                  ON CONFLICT DO UPDATE SET release_only=0 WHERE release_only=1",
                params![head.agent_id, now],
            )?;
            // Keep end evidence before a later attempt overwrites the receipt.
            // Candidates protect the binding while any live agent resides there.
            if registration_may_have_committed(failure) {
                transaction.execute(
                    "INSERT INTO entorhinal_head_session_end
                        (agent_id, residence_epoch, harness, native_session, runner, queued_at_ms)
                      VALUES (?1, ?2, ?3, ?4, COALESCE(?5, ''), ?6)
                      ON CONFLICT DO UPDATE SET release_only=0 WHERE release_only=1",
                    params![head.agent_id, head.residence_epoch, head.harness,
                        head.native_session, head.runner, now],
                )?;
            }
            transaction.execute(
                "INSERT INTO entorhinal_head_registration
                    (agent_id, harness, native_session, project_root, runner, residence_epoch,
                     registered_at_ms, attempts, retry_due_at_ms, last_attempt_at_ms, last_error,
                     may_have_registered, registration_revision)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
                 ON CONFLICT(agent_id) DO UPDATE SET
                    harness = excluded.harness, native_session = excluded.native_session,
                    project_root = excluded.project_root, runner = excluded.runner,
                    residence_epoch = excluded.residence_epoch,
                    registered_at_ms = excluded.registered_at_ms, attempts = excluded.attempts,
                    retry_due_at_ms = excluded.retry_due_at_ms,
                    last_attempt_at_ms = excluded.last_attempt_at_ms, last_error = excluded.last_error,
                    may_have_registered = excluded.may_have_registered,
                    registration_revision = CASE WHEN excluded.last_error IS NULL
                        THEN excluded.registration_revision ELSE entorhinal_head_registration.registration_revision END,
                    changed_revision = CASE WHEN excluded.last_error IS NULL
                        THEN NULL ELSE entorhinal_head_registration.changed_revision END",
                params![head.agent_id, head.harness, head.native_session, head.project_root,
                    head.runner, head.residence_epoch, failure.is_none().then_some(now), attempts,
                    retry_due, now, failure, registration_may_have_committed(failure), revision],
            )?;
            transaction.commit()?;
            Ok(())
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Backfill only identities retained in registration receipts. Neither a
    /// retired agent's project nor its current address proves an older binding.
    pub fn queue_entorhinal_head_ends(
        &self,
        now: i64,
        agent_id: Option<&str>,
        limit: usize,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|connection| {
            connection.execute(
                "INSERT INTO entorhinal_head_session_end
                    (agent_id, residence_epoch, harness, native_session, runner, queued_at_ms)
                 SELECT r.agent_id, r.residence_epoch, r.harness, r.native_session, COALESCE(r.runner, ''), ?1
                   FROM entorhinal_head_registration r JOIN agent a ON a.agent_id = r.agent_id
                  WHERE (?2 IS NULL OR r.agent_id = ?2)
                    AND r.may_have_registered = 1
                    AND (a.terminal_reason IS NOT NULL
                         OR (a.residence_state = 'live'
                             AND length(trim(json_extract(a.residence_address_json, '$.session'))) > 0
                             AND (a.residence_harness <> r.harness
                                  OR json_extract(a.residence_address_json, '$.session') <> r.native_session)))
                    AND NOT EXISTS (SELECT 1 FROM entorhinal_head_session_end e
                         WHERE e.agent_id = r.agent_id AND e.residence_epoch = r.residence_epoch
                           AND e.harness = r.harness AND e.native_session = r.native_session
                            AND e.runner = COALESCE(r.runner, '') AND e.release_only=0)
                  ORDER BY r.last_attempt_at_ms, r.agent_id LIMIT ?3
                  ON CONFLICT DO UPDATE SET release_only=0 WHERE release_only=1",
                params![now, agent_id, limit as i64],
            )?;
            Ok(())
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn entorhinal_head_end_candidates(
        &self,
        now: i64,
        agent_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<HeadSessionEnd>, CoreStoreError> {
        self.with_read(|connection| {
            connection.prepare(
                "SELECT e.agent_id, e.residence_epoch, e.harness, e.native_session, NULLIF(e.runner, ''), e.attempts
                   FROM entorhinal_head_session_end e
                   WHERE e.release_only=0 AND e.outcome IS NULL AND COALESCE(e.retry_due_at_ms, 0) <= ?1
                    AND (?2 IS NULL OR e.agent_id = ?2)
                    AND NOT EXISTS (SELECT 1 FROM runner_head_harness_switch s
                         WHERE s.agent_id=e.agent_id AND s.phase='open' AND s.source_epoch=e.residence_epoch)
                    AND NOT EXISTS (SELECT 1 FROM agent a
                         WHERE a.terminal_reason IS NULL AND a.residence_harness = e.harness
                           AND json_extract(a.residence_address_json, '$.session') = e.native_session)
                  ORDER BY e.attempts > 0, COALESCE(e.last_attempt_at_ms, e.queued_at_ms), e.agent_id
                  LIMIT ?3"
            )?.query_map(params![now, agent_id, limit as i64], |row| Ok(HeadSessionEnd {
                agent_id: row.get(0)?, residence_epoch: row.get(1)?, harness: row.get(2)?,
                native_session: row.get(3)?, runner: row.get(4)?, attempts: row.get(5)?,
            }))?.collect()
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn record_entorhinal_head_end(
        &self,
        head: &HeadSessionEnd,
        now: i64,
        outcome: Option<&crate::entorhinal_session_sync::EntorhinalSyncOutcome>,
        failure: Option<&str>,
    ) -> Result<(), CoreStoreError> {
        use crate::entorhinal_session_sync::EntorhinalSyncOutcome;
        let (outcome, ended_at) = match outcome {
            Some(EntorhinalSyncOutcome::Ended { ended_at_ms }) => {
                (Some("ended"), Some(*ended_at_ms))
            }
            Some(EntorhinalSyncOutcome::NotFound) => (Some("not_found"), None),
            Some(EntorhinalSyncOutcome::RunnerMismatch) => (Some("runner_mismatch"), None),
            None => (None, None),
            _ => {
                return Err(CoreStoreError::new(
                    "A head session end can record only ended, not found or runner mismatch."
                        .to_owned(),
                ))
            }
        };
        let attempts = head.attempts.saturating_add(1);
        self.with_conn(|connection| {
            connection.execute(
                "UPDATE entorhinal_head_session_end
                    SET outcome = ?5, ended_at_ms = ?6, attempts = ?7,
                        retry_due_at_ms = ?8, last_attempt_at_ms = ?9, last_error = ?10
                  WHERE agent_id = ?1 AND residence_epoch = ?2 AND harness = ?3
                    AND native_session = ?4 AND runner = COALESCE(?11, '') AND outcome IS NULL",
                params![
                    head.agent_id,
                    head.residence_epoch,
                    head.harness,
                    head.native_session,
                    outcome,
                    ended_at,
                    attempts,
                    outcome.is_none().then(|| retry_due(now, attempts)),
                    now,
                    failure,
                    head.runner
                ],
            )?;
            Ok(())
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entorhinal_session_sync::EntorhinalSyncOutcome;

    const FAILURE_CASES: &[(&str, bool)] = &[
        ("agent_claim_unavailable: agent.register_session for agent:head failed: transport_failure: Sample transport failure", true),
        ("agent_claim_unavailable: agent.register_session for agent:head failed: timeout: Sample timeout", true),
        ("agent_claim_unavailable: agent.register_session for agent:head failed: invalid_reply: Sample invalid reply", true),
        ("agent_claim_unavailable: agent.register_session for agent:head failed: relay_outcome_unknown: Sample unknown outcome", true),
        ("agent_claim_unavailable: agent.register_session for agent:head failed: session_bound_elsewhere: Sample binding refusal", false),
        ("agent_held_elsewhere: Sample claim refusal", false),
        ("agent_claim_unavailable: agent.where for agent:head failed: transport_failure: Sample claim unavailable", false),
        ("project_root_too_broad: Sample invalid root", false),
    ];

    fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
        let scratch = crate::ScratchDir::new(label);
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            label,
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        (scratch, store)
    }

    fn registration(agent: &str, session: &str, epoch: i64) -> HeadRegistration {
        HeadRegistration {
            agent_id: agent.into(),
            harness: "opencode".into(),
            native_session: session.into(),
            project_root: "/project".into(),
            runner: Some("thalamus-harness".into()),
            residence_epoch: epoch,
            attempts: 0,
        }
    }

    #[test]
    fn new_registration_receipts_distinguish_uncertain_writes_from_refusals() {
        let (_scratch, store) = store("entorhinal-head-registration-outcomes");
        let cases = FAILURE_CASES
            .iter()
            .map(|&(failure, expected)| (Some(failure), expected))
            .chain([(None, true)]);
        for (index, (failure, expected)) in cases.enumerate() {
            let head = registration(&format!("head-{index}"), "ses_head", 0);
            store
                .record_entorhinal_head_registration(&head, 1, failure)
                .unwrap();
            let actual: bool = store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT may_have_registered FROM entorhinal_head_registration WHERE agent_id = ?1",
                        [&head.agent_id],
                        |row| row.get(0),
                    )
                })
                .unwrap();
            assert_eq!(actual, expected, "registration outcome: {failure:?}");
        }
    }

    #[test]
    fn overwritten_receipt_keeps_the_old_binding_and_its_end_retry() {
        let (_scratch, store) = store("entorhinal-head-old-end");
        store
            .register_inbox_test_head("head", "opencode", "ses_latest")
            .unwrap();
        let old = registration("head", "ses_old", 0);
        store
            .record_entorhinal_head_registration(
                &old,
                1,
                Some("transport_failure: Sample transport failure"),
            )
            .unwrap();
        let new = registration("head", "ses_new", 1);
        store
            .record_entorhinal_head_registration(&new, 2, None)
            .unwrap();
        let end = store
            .entorhinal_head_end_candidates(2, None, 1)
            .unwrap()
            .remove(0);
        assert_eq!(
            (&end.harness, &end.native_session, &end.runner),
            (&old.harness, &old.native_session, &old.runner)
        );
        store
            .record_entorhinal_head_end(&end, 2, None, Some("transport"))
            .unwrap();
        // Another residence change cannot replace or reset the old retry.
        store
            .record_entorhinal_head_registration(&registration("head", "ses_latest", 2), 3, None)
            .unwrap();
        let pending = store
            .entorhinal_head_end_candidates(60_001, None, 10)
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].native_session, "ses_new");
        let due = store
            .entorhinal_head_end_candidates(60_002, None, 10)
            .unwrap();
        let retried = due
            .iter()
            .find(|end| end.native_session == "ses_old")
            .unwrap();
        assert_eq!(retried.attempts, 1);
        store
            .record_entorhinal_head_end(
                retried,
                60_002,
                Some(&EntorhinalSyncOutcome::Ended { ended_at_ms: 55 }),
                None,
            )
            .unwrap();
        let receipt = store
            .with_read(|connection| {
                connection.query_row(
                    "SELECT outcome, ended_at_ms FROM entorhinal_head_session_end
              WHERE agent_id = 'head' AND native_session = 'ses_old'",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
            })
            .unwrap();
        assert_eq!(receipt, ("ended".into(), 55));
        assert!(store
            .entorhinal_head_end_candidates(120_002, None, 10)
            .unwrap()
            .iter()
            .all(|end| end.native_session != "ses_old"));
    }

    #[test]
    fn terminal_backfill_uses_receipts_and_protects_a_live_agents_session() {
        let (_scratch, store) = store("entorhinal-head-end-backfill");
        for (id, session) in [
            ("retired", "ses_shared"),
            ("unrecorded", "ses_unrecorded"),
            ("live", "ses_live"),
        ] {
            store
                .register_inbox_test_head(id, "opencode", session)
                .unwrap();
        }
        store
            .record_entorhinal_head_registration(&registration("retired", "ses_shared", 0), 1, None)
            .unwrap();
        store
            .record_entorhinal_head_registration(&registration("live", "ses_shared", 0), 1, None)
            .unwrap();
        store
            .with_board_write_for_test(|connection| {
                connection.execute(
                    "UPDATE agent SET terminal_reason = 'deleted', terminal_at_ms = 2
              WHERE agent_id IN ('retired', 'unrecorded')",
                    [],
                )
            })
            .unwrap();
        store
            .with_conn(|connection| {
                connection.execute("DELETE FROM entorhinal_head_session_end", [])
            })
            .unwrap();
        store
            .register_inbox_test_head("live", "opencode", "ses_shared")
            .unwrap();
        store.queue_entorhinal_head_ends(3, None, 10).unwrap();
        assert!(store
            .entorhinal_head_end_candidates(3, None, 10)
            .unwrap()
            .is_empty());
        let queued: Vec<String> = store
            .with_read(|connection| {
                connection
                    .prepare("SELECT agent_id FROM entorhinal_head_session_end ORDER BY agent_id")?
                    .query_map([], |row| row.get(0))?
                    .collect()
            })
            .unwrap();
        assert_eq!(queued, vec!["retired"]);
        store.with_board_write_for_test(|connection| connection.execute(

            "UPDATE agent SET terminal_reason = 'deleted', terminal_at_ms = 4 WHERE agent_id = 'live'", [],
        )).unwrap();
        assert_eq!(
            store
                .entorhinal_head_end_candidates(4, None, 10)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn root_runner_or_epoch_refresh_does_not_end_a_live_session() {
        let (_scratch, store) = store("entorhinal-head-end-identity");
        store
            .register_inbox_test_head("head", "opencode", "ses_same")
            .unwrap();
        let mut head = registration("head", "ses_same", 0);
        store
            .record_entorhinal_head_registration(&head, 1, None)
            .unwrap();
        head.residence_epoch += 1;
        head.runner = None;
        head.project_root = "/other-root".into();
        store
            .record_entorhinal_head_registration(&head, 2, None)
            .unwrap();
        assert!(store
            .entorhinal_head_end_candidates(2, None, 10)
            .unwrap()
            .is_empty());
        head.harness = "pi".into();
        store
            .record_entorhinal_head_registration(&head, 3, None)
            .unwrap();
        store
            .with_board_write_for_test(|connection| {
                connection.execute(
                    "UPDATE agent SET residence_harness = 'pi' WHERE agent_id = 'head'",
                    [],
                )
            })
            .unwrap();
        let ends = store.entorhinal_head_end_candidates(3, None, 10).unwrap();
        assert_eq!(ends.len(), 2);
        assert!(ends.iter().all(|end| end.harness == "opencode"));
        assert!(ends.iter().any(|end| end.runner.is_none()));
        assert!(ends
            .iter()
            .any(|end| end.runner.as_deref() == Some("thalamus-harness")));
    }

    #[test]
    fn entorhinal_head_backfill_query_reads_the_replica_cut_schema() {
        let scratch = crate::ScratchDir::new("entorhinal-head-cut");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "entorhinal-head-cut",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let machine = store.ensure_local_machine_binding().unwrap();
        assert!(store
            .entorhinal_head_candidates(&machine.machine_id, 1, None, 50)
            .unwrap()
            .is_empty());
    }
}
