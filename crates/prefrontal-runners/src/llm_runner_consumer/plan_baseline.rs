//! Records which plan a runner admitted, or applied later, for a worker's session.

use super::*;
use crate::fetch_plan::admission::{
    applied_refresh_baseline, baseline_from_send_reply, BaselineAnswer,
};

/// Pauses between further reads of `session.baseline` while a refreshed plan has
/// no proof yet. One read can fail while a runner restarts, and the worker's
/// next message, which would read it again, may never come. A new refresh
/// withdraws the worker's codemode grant until its proof arrives.
const REREAD_PAUSES: [Duration; 4] = [
    Duration::from_secs(1),
    Duration::from_secs(3),
    Duration::from_secs(10),
    Duration::from_secs(30),
];

impl LlmRunnerRunState {
    /// Check `baseline` against the refreshed plan and record it. `Ok(false)`
    /// means that it doesn't describe the current refresh, so it proves nothing.
    fn record_applied_refresh(&mut self, baseline: &Value) -> Result<bool, String> {
        let Some(applied) = applied_refresh_baseline(baseline, self.plan_refresh_generation) else {
            return Ok(false);
        };
        if let (Some(record), Some(plan)) = (self.plan.as_mut(), self.refreshed_plan.as_ref()) {
            record.record_baseline(plan, applied)?;
        }
        Ok(true)
    }

    /// Whether the recorded baseline already proves the current refresh.
    fn refresh_proven(&self) -> bool {
        self.plan
            .as_ref()
            .and_then(|plan| plan.baseline.as_ref())
            .is_some_and(|baseline| {
                applied_refresh_baseline(baseline, self.plan_refresh_generation).is_some()
            })
    }
}

impl LlmRunnerEffectExecutor {
    /// Record what Broca froze from the plan: the admission reply's `baseline`, or, when the
    /// reply carried none that settles it, what `session.baseline` answers.
    pub(super) async fn record_plan_baseline(
        &self,
        state: &mut LlmRunnerRunState,
        planned: &Value,
        reply: &[u8],
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<(), String> {
        let from_reply = serde_json::from_slice::<Value>(reply)
            .ok()
            .and_then(|value| baseline_from_send_reply(value.get("result")?));
        // After a refresh the session's baseline describes the plan it was
        // first admitted with; the refreshed plan is checked against the
        // applied refresh under `effective`. While that can't be read (the
        // refresh isn't applied yet, or the runner predates `effective`), the
        // session keeps the baseline it was admitted with. Clearing it would
        // mark the session as never admitted, and core then refuses to wake it.
        if state.plan_refresh_generation > 0 && state.refreshed_plan.as_ref() == Some(planned) {
            if let Some(baseline) = &from_reply {
                if state.record_applied_refresh(baseline)? {
                    return Ok(());
                }
            }
            let read = self.read_plan_baseline(project_root, session, scope).await;
            let proven = match read {
                Some(baseline) => state.record_applied_refresh(&baseline)?,
                None => false,
            };
            if !proven && !state.refresh_proven() {
                self.keep_reading_refresh_proof(
                    state.plan_refresh_generation,
                    project_root,
                    session,
                    scope,
                );
            }
            return Ok(());
        }
        let baseline = match from_reply {
            Some(baseline) => Some(baseline),
            None => self.read_plan_baseline(project_root, session, scope).await,
        };
        if let Some(plan) = state.plan.as_mut() {
            if let Some(baseline) = baseline {
                plan.record_baseline(planned, baseline)?;
            } else {
                plan.baseline = None;
            }
        }
        Ok(())
    }

    async fn read_plan_baseline(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Option<Value> {
        match self
            .consumer
            .session_baseline(project_root, session, scope)
            .await
        {
            Ok(BaselineAnswer::Ready(baseline)) => Some(baseline),
            Ok(BaselineAnswer::NotYet) => None,
            Err(error) => {
                eprintln!("[Broca] session.baseline for {session} failed: {error}");
                None
            }
        }
    }

    /// Read the proof of refresh `generation` again in the background. The
    /// caller holds the task's run-state lock, so waiting here would hold up
    /// the worker's own events.
    fn keep_reading_refresh_proof(
        &self,
        generation: u64,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) {
        let executor = LlmRunnerEffectExecutor::new(
            Arc::clone(&self.consumer),
            Arc::clone(&self.store),
            self.default_project_root.clone(),
            Arc::clone(&self.run_state_locks),
        );
        let (project_root, session, scope) =
            (project_root.to_owned(), session.to_owned(), scope.cloned());
        tokio::spawn(async move {
            for pause in REREAD_PAUSES {
                tokio::time::sleep(pause).await;
                if executor.unproven_refresh(&session, generation).is_none() {
                    return;
                }
                let Some(baseline) = executor
                    .read_plan_baseline(&project_root, &session, scope.as_ref())
                    .await
                else {
                    continue;
                };
                if executor
                    .settle_refresh_proof(&session, generation, &baseline)
                    .await
                {
                    return;
                }
            }
        });
    }

    /// The session's task while it still waits for proof of refresh `generation`.
    fn unproven_refresh(
        &self,
        session: &str,
        generation: u64,
    ) -> Option<(ManagerTaskRecord, LlmRunnerRunState)> {
        let task = self.task_for_session(session).ok()?;
        let state = parse_run_state(&task);
        (task.session_id.as_deref() == Some(session)
            && state.plan_refresh_generation == generation
            && !state.refresh_proven())
        .then_some((task, state))
    }

    /// Record `baseline` if it settles refresh `generation`. Returns whether
    /// nothing is left to read.
    async fn settle_refresh_proof(&self, session: &str, generation: u64, baseline: &Value) -> bool {
        let Some((task, _)) = self.unproven_refresh(session, generation) else {
            return true;
        };
        let lock = self.run_state_lock(&task.background_task_id).await;
        let _guard = lock.lock().await;
        // Another send may have proven or replaced the refresh during the read.
        let Some((task, mut state)) = self.unproven_refresh(session, generation) else {
            return true;
        };
        let task_id = &task.background_task_id;
        match state.record_applied_refresh(baseline) {
            Ok(false) => false,
            Ok(true) => {
                if let Err(error) = self.update_run_state(task_id, state) {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] worker {task_id}: could not record the applied plan of session {session}: {error}");
                    return false;
                }
                true
            }
            // The runner applied a different plan. Reading again can't change that.
            Err(mismatch) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] worker {task_id}: session {session} runs another plan than the refreshed one: {mismatch}");
                true
            }
        }
    }
}
