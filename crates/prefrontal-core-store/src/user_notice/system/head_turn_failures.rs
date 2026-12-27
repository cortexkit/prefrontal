use super::*;
use crate::runner_head::RunnerHeadBinding;

/// A failure counted in a head's current streak.
#[derive(serde::Serialize, serde::Deserialize)]
struct FailedRun {
    run: String,
    at: i64,
    code: String,
    message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    window: Option<TokenWindow>,
    #[serde(default)]
    notice_silent: bool,
}

/// The streak keeps its newest failures, as many as the replay window keeps
/// run identities.
const FAILED_RUNS_KEPT: usize = 9;

fn binding_is_current(tx: &Transaction<'_>, binding: &RunnerHeadBinding) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM runner_head_binding b JOIN agent a ON a.agent_id=b.agent_id
         WHERE b.agent_id=?1 AND b.runner_module=?2 AND b.harness=?3
         AND b.native_session=?4 AND b.adopted_at_ms=?5 AND b.project_root=?6 AND b.plan_identity=?7
         AND a.terminal_reason IS NULL AND a.residence_state='live'
         AND a.residence_harness=b.harness
         AND json_extract(a.residence_address_json, '$.session')=b.native_session)",
        params![
            binding.agent_id,
            binding.runner_module,
            binding.harness,
            binding.native_session,
            binding.adopted_at_ms,
            binding.project_root,
            binding.plan_identity
        ],
        |row| row.get(0),
    )
}

fn run_identity(binding: &RunnerHeadBinding, run: &str) -> rusqlite::Result<String> {
    serde_json::to_string(&(&binding.runner_module, &binding.native_session, run))
        .map_err(|_| rusqlite::Error::InvalidQuery)
}

fn streak_notice(
    fonso: Thing,
    count: i64,
    first: i64,
    now: i64,
    reason: TurnFailure<'_>,
) -> UserNoticeContent {
    FonsoTurnsFail {
        fonso,
        count: nonnegative(count),
        since: nonnegative(first),
        now,
        reason,
    }
    .content()
}

impl AlfonsoCoreStore {
    pub fn observe_runner_head_spending_refusal(
        &self,
        binding: &RunnerHeadBinding,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if binding_is_current(&tx, binding)? {
                super::head_delivery_refusals::spending_refused(&tx, &binding.agent_id, now)?;
            }
            tx.commit()
        })
    }

    /// Commit the terminal-run identity, streak and notice together. A replay
    /// after a restart must neither count twice nor lose a threshold notice.
    pub fn observe_runner_head_turn_end(
        &self,
        binding: &RunnerHeadBinding,
        run: &str,
        failure: Option<TurnFailure<'_>>,
        now: i64,
        resolution: impl FnOnce(&str) -> String,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            // An old subscription cannot change the new head's streak or notice.
            if !binding_is_current(&tx, binding)? {
                return Ok(());
            }
            let (mut count, mut first, recent, failed): (i64, Option<i64>, String, String) = tx.query_row(
                "SELECT consecutive_errors,first_failed_at_ms,recent_runs_json,failed_runs_json
                 FROM runner_head_turn_failures WHERE agent_id=?1",
                [&binding.agent_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            ).optional()?.unwrap_or((0, None, "[]".into(), "[]".into()));
            let mut recent: Vec<String> = serde_json::from_str(&recent)
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            let mut failed: Vec<FailedRun> = serde_json::from_str(&failed)
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            let identity = run_identity(binding, run)?;
            if recent.contains(&identity) {
                return Ok(());
            }
            recent.push(identity.clone());
            // Match the observation's bounded replay window. The session identity
            // prevents a replacement runner's reused run id from being suppressed.
            let excess = recent.len().saturating_sub(9);
            recent.drain(..excess);
            if let Some(failure) = failure {
                count = count.saturating_add(1);
                first = first.or(Some(now));
                let (code, message, window, notice_silent) = match failure {
                    TurnFailure::Program { code, message: "" } => (code, "unknown", None, true),
                    TurnFailure::Program { code, message } => (code, message, None, false),
                    TurnFailure::Interrupted { code, diagnostic } => (code, diagnostic, None, true),
                    TurnFailure::ContextCeiling { window, diagnostic } => ("context_ceiling", diagnostic, window, false),
                };
                failed.push(FailedRun {
                    run: identity,
                    at: now,
                    code: code.to_owned(),
                    message: clip(message, 300),
                    window,
                    notice_silent,
                });
                let excess = failed.len().saturating_sub(FAILED_RUNS_KEPT);
                failed.drain(..excess);
            } else {
                count = 0;
                first = None;
                failed.clear();
            }
            tx.execute(
                "INSERT INTO runner_head_turn_failures(agent_id,consecutive_errors,first_failed_at_ms,recent_runs_json,failed_runs_json)
                 VALUES (?1,?2,?3,?4,?5) ON CONFLICT(agent_id) DO UPDATE SET
                 consecutive_errors=excluded.consecutive_errors,first_failed_at_ms=excluded.first_failed_at_ms,
                 recent_runs_json=excluded.recent_runs_json,failed_runs_json=excluded.failed_runs_json",
                params![binding.agent_id, count, first, serde_json::to_string(&recent)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?, serde_json::to_string(&failed)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?],
            )?;
            let key = SystemNoticePrefix::HeadTurnFailures.key(&binding.agent_id);
            let name: String = tx.query_row("SELECT name FROM agent WHERE agent_id=?1", [&binding.agent_id], |row| row.get(0))?;
            if let Some(failure) = failure {
                if count >= 3 {
                    let content = streak_notice(Thing::new(&binding.agent_id, &name), count, first.unwrap_or(now), now, failure);
                    let previous = get_by_key_conn(&tx, "system", "system", &key)?;
                    if let Some(mut row) = previous.filter(|row| row.resolved_at.is_none()) {
                        // Refresh the same condition without reopening a dismissal
                        // or reserving another immediate push.
                        row.title = content.title;
                        row.body = content.body;
                        row.words_json = content.words_json;
                        row.updated_at = now;
                        row.update_count += 1;
                        save_conn(&tx, &row)?;
                    } else {
                        reconcile_conn(&tx, &key, Some(&binding.agent_id), true, &content, now)?;
                    }
                }
            } else {
                tx.execute(
                    "UPDATE runner_head_observation
                     SET last_completed_turn_ms=max(coalesce(last_completed_turn_ms,0),?2)
                     WHERE agent_id=?1",
                    params![binding.agent_id, now],
                )?;
                super::head_delivery_refusals::account_recovered(&tx, &binding.agent_id, run, now)?;
                resolve_system_notice(&tx, &key, &resolution(&name), now)?;
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Take a run back out of the head's failure streak once a later
    /// observation shows it was an account wait, which is not a failed turn.
    /// A head read can count the run before its account-wait code arrives.
    /// The open alert is corrected to match: refreshed with the streak's
    /// remaining count and last error while 3 or more failures remain, and
    /// otherwise closed with `withdrawal` as its resolution. A run that was not
    /// counted, or was taken back already, changes nothing.
    pub fn withdraw_runner_head_turn_failure(
        &self,
        binding: &RunnerHeadBinding,
        run: &str,
        now: i64,
        withdrawal: impl FnOnce(&str) -> String,
    ) -> Result<(), CoreStoreError> {
        self.withdraw_runner_head_failure(binding, run, Some((now, Box::new(withdrawal))))
    }

    /// Remove a catalog stop from the failure count without touching the
    /// notice or triggering account recovery.
    pub fn withdraw_runner_head_catalog_failure(
        &self,
        binding: &RunnerHeadBinding,
        run: &str,
    ) -> Result<(), CoreStoreError> {
        self.withdraw_runner_head_failure(binding, run, None)
    }

    fn withdraw_runner_head_failure(
        &self,
        binding: &RunnerHeadBinding,
        run: &str,
        notice: Option<(i64, Box<dyn FnOnce(&str) -> String + '_>)>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if !binding_is_current(&tx, binding)? {
                return Ok(());
            }
            let streak: Option<(i64, Option<i64>, String)> = tx
                .query_row(
                    "SELECT consecutive_errors,first_failed_at_ms,failed_runs_json
                 FROM runner_head_turn_failures WHERE agent_id=?1",
                    [&binding.agent_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let Some((count, mut first, failed)) = streak else {
                return Ok(());
            };
            let mut failed: Vec<FailedRun> =
                serde_json::from_str(&failed).map_err(|_| rusqlite::Error::InvalidQuery)?;
            let identity = run_identity(binding, run)?;
            let Some(index) = failed.iter().position(|failure| failure.run == identity) else {
                return Ok(());
            };
            let withdrawn = failed.remove(index);
            let count = count.saturating_sub(1).max(0);
            if count == 0 {
                first = None;
                failed.clear();
            } else if first == Some(withdrawn.at) {
                first = failed.first().map(|failure| failure.at).or(first);
            }
            // The run stays in the replay window, so a replay cannot count it again.
            tx.execute(
                "UPDATE runner_head_turn_failures SET consecutive_errors=?2,first_failed_at_ms=?3,
                 failed_runs_json=?4 WHERE agent_id=?1",
                params![
                    binding.agent_id,
                    count,
                    first,
                    serde_json::to_string(&failed).map_err(|_| rusqlite::Error::InvalidQuery)?
                ],
            )?;
            let Some((now, withdrawal)) = notice else {
                return tx.commit();
            };
            let key = SystemNoticePrefix::HeadTurnFailures.key(&binding.agent_id);
            let Some(mut row) = get_by_key_conn(&tx, "system", "system", &key)?
                .filter(|row| row.resolved_at.is_none())
            else {
                return tx.commit();
            };
            let name: String = tx.query_row(
                "SELECT name FROM agent WHERE agent_id=?1",
                [&binding.agent_id],
                |row| row.get(0),
            )?;
            if count >= 3 {
                // A streak that began before its failures were kept has no
                // last error to show; its alert keeps the text it has.
                if let Some(last) = failed.last() {
                    let reason = match last.code.as_str() {
                        "context_ceiling" => TurnFailure::ContextCeiling {
                            window: last.window,
                            diagnostic: &last.message,
                        },
                        code if last.notice_silent => TurnFailure::Interrupted {
                            code,
                            diagnostic: &last.message,
                        },
                        code => TurnFailure::Program {
                            code,
                            message: &last.message,
                        },
                    };
                    let content = streak_notice(
                        Thing::new(&binding.agent_id, &name),
                        count,
                        first.unwrap_or(last.at),
                        now,
                        reason,
                    );
                    row.title = content.title;
                    row.body = content.body;
                    row.words_json = content.words_json;
                    row.updated_at = now;
                    row.update_count += 1;
                    save_conn(&tx, &row)?;
                }
            } else {
                close_condition(&tx, &key, now)?;
                if let Some(mut row) = get_by_key_conn(&tx, "system", "system", &key)? {
                    row.resolution = Some(withdrawal(&name));
                    save_conn(&tx, &row)?;
                }
            }
            tx.commit()
        })
    }
}
