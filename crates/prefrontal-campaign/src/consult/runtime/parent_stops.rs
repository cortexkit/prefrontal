//! Stopping the runs an ended consult left behind.
//!
//! A terminalizing or parked consult settles its attempts straight to `canceled`, and a
//! phase advance retires them as `superseded`. These transactions skip the canceling
//! driver, the only other path that sends `run.cancel`, so without this queue such a run
//! keeps generating for a consult that can never use it. One went on for 21 minutes.

use super::*;

/// How many stops run at once.
const STOPS_AT_ONCE: usize = 4;
const STOP_PAGE: usize = 16;
/// One stop is a few calls to the runner. Without a limit of its own, a call that never
/// ends would hold one of the places above for good.
const STOP_LIMIT: Duration = Duration::from_secs(60);

impl CampaignService {
    /// Work through the stops that are due, beside the recovery pass that calls this: a
    /// runner that answers slowly must not keep live seats waiting. A round that is still
    /// running goes on, and wakes the consult owner when it ends.
    pub(super) fn start_parent_stops(&self, ports: Arc<dyn CampaignPorts>, now: i64) {
        let Some(round) = self.consult.begin_parent_stops() else {
            return;
        };
        let mut seen = HashSet::new();
        let page = self.due_parent_stops(ports.as_ref(), now, &mut seen);
        if page.is_empty() {
            return;
        }
        let runtime = self.clone();
        tokio::spawn(async move {
            let _round = round;
            runtime
                .run_parent_stops(ports.as_ref(), now, page, seen)
                .await;
        });
    }

    /// One whole round in the foreground: how many stops were confirmed.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn cancel_parent_terminal_runs(&self, ports: &dyn CampaignPorts, now: i64) -> usize {
        let Some(_round) = self.consult.begin_parent_stops() else {
            return 0;
        };
        let mut seen = HashSet::new();
        let page = self.due_parent_stops(ports, now, &mut seen);
        self.run_parent_stops(ports, now, page, seen).await
    }

    /// Try every due stop once. A stop that fails gets its own next time, so the round
    /// goes on to the rows behind it.
    async fn run_parent_stops(
        &self,
        ports: &dyn CampaignPorts,
        now: i64,
        mut page: Vec<LlmAttemptRecord>,
        mut seen: HashSet<String>,
    ) -> usize {
        use futures_util::StreamExt as _;
        let mut stopped = 0;
        while !page.is_empty() {
            stopped += futures_util::stream::iter(page)
                .map(|attempt| async move {
                    usize::from(self.stop_parent_ended_attempt(ports, &attempt, now).await)
                })
                .buffer_unordered(STOPS_AT_ONCE)
                .fold(0, |total, stopped| async move { total + stopped })
                .await;
            page = self.due_parent_stops(ports, now, &mut seen);
        }
        stopped
    }

    /// The next stops that this round hasn't looked at, oldest first. Those that wait for
    /// their own next time take no place on the page.
    fn due_parent_stops(
        &self,
        ports: &dyn CampaignPorts,
        now: i64,
        seen: &mut HashSet<String>,
    ) -> Vec<LlmAttemptRecord> {
        loop {
            let held = self.consult.held_parent_stops(now);
            let limit = STOP_PAGE + held.len() + seen.len();
            let rows = match ports.store().list_parent_terminal_runs_to_cancel(
                now.saturating_sub(AlfonsoCoreStore::PARENT_TERMINAL_RUN_CANCEL_WINDOW_MS),
                limit,
            ) {
                Ok(rows) => rows,
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: parent-terminal run cancel sweep failed: {error}");
                    return Vec::new();
                }
            };
            if rows.len() < limit {
                // The whole queue, so a wait for any other attempt has nothing to wait for.
                self.consult.retain_parent_stops(
                    &rows
                        .iter()
                        .map(|row| row.attempt_id.as_str())
                        .collect::<HashSet<_>>(),
                );
            }
            let page: Vec<_> = rows
                .into_iter()
                .filter(|row| !seen.contains(&row.attempt_id) && !held.contains(&row.attempt_id))
                .take(STOP_PAGE)
                .collect();
            if page.is_empty() {
                return page;
            }
            seen.extend(page.iter().map(|row| row.attempt_id.clone()));
            // A drive that began before the consult ended may still be sending one of these
            // attempts. Once its claim is free, that send is over, and no later drive sends
            // an ended attempt. So the claim is only tried, not kept: a parked consult may
            // go on while its old run is being stopped. A drive in the way wakes the
            // consult owner when it ends.
            let mut idle: BTreeMap<String, bool> = BTreeMap::new();
            let page: Vec<_> = page
                .into_iter()
                .filter(|row| {
                    *idle.entry(row.consult_id.clone()).or_insert_with(|| {
                        self.consult.claim_recovery_drive(&row.consult_id).is_some()
                    })
                })
                .collect();
            if !page.is_empty() {
                return page;
            }
        }
    }

    /// Stop what one attempt's own send started. False when that couldn't be confirmed.
    async fn stop_parent_ended_attempt(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        // Tests drive consult attempts through a probe script with no Broca; the stamp
        // still records that the sweep reached each attempt.
        let scripted = self
            .consult_probe_script
            .lock()
            .expect("consult probe script poisoned")
            .is_some();
        let confirmed = scripted
            || tokio::time::timeout(STOP_LIMIT, self.stop_parent_ended_run(ports, attempt))
                .await
                .unwrap_or(false);
        // The round's own `now` may lie minutes back by the time a slow runner has failed.
        let failed_at = ports.recovery_clock().now_ms().max(now);
        if !confirmed {
            self.consult
                .defer_parent_stop(&attempt.attempt_id, failed_at);
            return false;
        }
        match ports
            .store()
            .mark_parent_terminal_run_cancel_sent(&attempt.attempt_id, now)
        {
            Ok(marked) => {
                self.consult.clear_parent_stop(&attempt.attempt_id);
                if marked {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] cancelled the run of parent-terminal attempt {} (consult {})",
                        attempt.attempt_id, attempt.consult_id
                    );
                }
                marked
            }
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not record the stop of parent-terminal attempt {}: {error}", attempt.attempt_id);
                self.consult
                    .defer_parent_stop(&attempt.attempt_id, failed_at);
                false
            }
        }
    }

    async fn stop_parent_ended_run(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
    ) -> bool {
        let Ok(consumer) = self
            .work
            .llm_runner_consumer_for_placement(&Self::consult_worker_placement(attempt))
            .await
        else {
            return false;
        };
        let root = consult_attempt_session_bind(
            attempt,
            &ports
                .store()
                .get_consult(&attempt.consult_id)
                .ok()
                .flatten()
                .map(|consult| consult.caller_directory)
                .unwrap_or_else(|| self.ctx.project_root.to_string_lossy().into_owned()),
        );
        cancel_consult_attempt_run(&consumer, ports.store().as_ref(), &root, attempt)
            .await
            .is_ok()
    }
}
