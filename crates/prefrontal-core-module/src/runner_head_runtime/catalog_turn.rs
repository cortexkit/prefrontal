use super::{observation_port::RunnerHeadObservationPort, *};
mod driver;
mod receipt;
use crate::inbox::runner_head::{head_catalog_record, head_catalog_snapshot, RunnerHeadAdapter};
use crate::llm_runner_consumer::{
    catalog_policy::{
        CatalogHint, CatalogHold, CatalogPolicy, CatalogRun, CatalogSend, CatalogSurface,
    },
    LlmRunnerDeliveredAs, LlmRunnerLineageRunState as RunState, LlmRunnerSendReply,
    LlmRunnerSendResponse, RunStatusEnvelope, CALL_TIMEOUT,
};
use prefrontal_core_store::background_pass::PassOwner;
use prefrontal_core_store::inbox::head_catalog::{
    HeadCatalogChange, HeadCatalogHold, HeadCatalogKind, HeadCatalogPolicyRecord, HeadCatalogScope,
    HeadCatalogState, HEAD_CATALOG_SNAPSHOT_VERSION,
};
use prefrontal_core_store::runner_head::{
    RunnerHeadCatalogSend, RunnerHeadCatalogStarts, RunnerHeadLookup, RunnerHeadObservation,
    RunnerHeadSubscriptionBinding,
};
pub(super) use receipt::Start;

const CODE: &str = "catalog_withdrawn";
const MAX_UNRESOLVED: usize = 8;

pub(super) fn provider_code(error: Option<&Value>) -> Option<&str> {
    error?.get("provider_code")?.as_str()
}

pub(super) fn full_stop_status(
    policy: &CatalogPolicy,
    session: &str,
    run: &str,
    status: &RunStatusEnvelope,
) -> Option<CatalogRun> {
    if policy.observes_run_code(provider_code(status.error.as_ref())) {
        serde_json::from_value::<crate::llm_runner_consumer::run_awaits::LlmRunnerRunAwaits>(
            status.awaits.clone()?,
        )
        .ok()?;
    }
    policy.full_run_status(session, run, status)
}

fn note_start(starts: &mut RunnerHeadCatalogStarts, run: &str) {
    if starts.effective_run.as_deref() == Some(run) || starts.unresolved.iter().any(|id| id == run)
    {
        return;
    }
    starts.unresolved.push(run.to_owned());
    if starts.unresolved.len() > MAX_UNRESOLVED {
        starts.unresolved.remove(0);
        starts.overflowed = true;
        static REPORTED: std::sync::Once = std::sync::Once::new();
        REPORTED.call_once(|| {
            tracing::warn!("head catalog recovery dropped an older unresolved run start")
        });
    }
}

// A different effective run supersedes a stop only if the stop did not start
// after it. An unresolved later start must not authorize dispatch or replace
// the effective run; a refusal removes only its own start from that list.
fn superseded(starts: &RunnerHeadCatalogStarts, run: &str) -> bool {
    starts.effective_run.as_deref() != Some(run)
        && (starts.effective_run.is_some() || starts.overflowed)
        && !starts.unresolved.iter().any(|id| id == run)
}

struct HeadCatalog<'a> {
    runtime: &'a ManagerRuntime,
    policy: &'a CatalogPolicy,
    binding: RunnerHeadSubscriptionBinding,
    scope: HeadCatalogScope,
    port: &'a dyn RunnerHeadPort,
    observation: Option<&'a dyn RunnerHeadObservationPort>,
}

impl<'a> HeadCatalog<'a> {
    fn new(
        runtime: &'a ManagerRuntime,
        binding: RunnerHeadSubscriptionBinding,
        port: &'a dyn RunnerHeadPort,
        observation: Option<&'a dyn RunnerHeadObservationPort>,
    ) -> Result<Option<Self>, String> {
        let Some(policy) = &runtime.catalog_policy else {
            return Ok(None);
        };
        let RunnerHeadLookup::Located(location) = runtime
            .store
            .locate_runner_head(&binding.agent_id)
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        if location.runner_module != binding.runner_module
            || location.harness != binding.harness
            || location.session != binding.native_session
        {
            return Ok(None);
        }
        let scope = HeadCatalogScope {
            agent_id: binding.agent_id.clone(),
            residence_epoch: location.residence_epoch,
            runner_module: location.runner_module,
            native_session: location.session,
        };
        Ok(Some(Self {
            runtime,
            policy,
            binding,
            scope,
            port,
            observation,
        }))
    }

    fn hold(&self) -> Result<Option<HeadCatalogHold>, String> {
        self.runtime
            .store
            .inbox_head_catalog_hold(&self.scope, HeadCatalogKind::StoppedTurn)
            .map_err(|error| error.to_string())
    }

    fn wake(&self) -> Result<(), String> {
        self.runtime
            .store
            .background_pass_changed(PassOwner::Inbox)
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    fn retire(&self, row: &HeadCatalogHold, now: i64) -> Result<(), String> {
        if self
            .runtime
            .store
            .inbox_head_catalog_retire(row, now)
            .map_err(|error| error.to_string())?
            == HeadCatalogChange::Applied
        {
            self.wake()?;
        }
        Ok(())
    }

    fn carry_turn_episode(
        &self,
        runtime: &Arc<ManagerRuntime>,
        start: &Start,
        now: i64,
    ) -> Result<(), String> {
        let Start::Owned(candidate, _, receipt) = start else {
            return Ok(());
        };
        RunnerHeadAdapter::new(
            self.runtime.store.clone(),
            Arc::new(RuntimeRunnerHeadSender(runtime.clone())),
        )
        .with_head_catalog(self.runtime.catalog_policy.clone())
        .reconcile_catalog_turn_receipt(&candidate.attempt_id, &candidate.send_id, receipt, now)
        .map_err(|error| error.to_string())
    }

    fn superseded_hold(
        &self,
        starts: &RunnerHeadCatalogStarts,
    ) -> Result<Option<HeadCatalogHold>, String> {
        Ok(self.hold()?.filter(|row| {
            row.triggering_run_id
                .as_deref()
                .is_some_and(|run| superseded(starts, run))
        }))
    }

    fn record_stop(
        &self,
        row: &HeadCatalogHold,
        old: Option<&HeadCatalogHold>,
    ) -> Result<(), String> {
        if self
            .runtime
            .store
            .inbox_head_catalog_record_stop(row, old)
            .map_err(|error| error.to_string())?
            == HeadCatalogChange::Applied
        {
            self.wake()?;
        }
        Ok(())
    }

    fn new_row(&self, run: &str, policy: HeadCatalogPolicyRecord, now: i64) -> HeadCatalogHold {
        HeadCatalogHold {
            scope: self.scope.clone(),
            kind: HeadCatalogKind::StoppedTurn,
            policy,
            triggering_attempt_id: None,
            triggering_run_id: Some(run.to_owned()),
            claimed_attempt_id: None,
            claimed_send_id: None,
            continuation_item_id: None,
            created_at_ms: now,
            updated_at_ms: now,
        }
    }

    fn unverified(
        &self,
        reading: &RunnerHeadObservation,
        run: &str,
        now: i64,
    ) -> Result<(), String> {
        let old = self.hold()?;
        if reading
            .catalog_starts
            .as_ref()
            .is_some_and(|starts| superseded(starts, run))
            || old.as_ref().is_some_and(|row| {
                row.triggering_run_id.as_deref() != Some(run)
                    || row.policy.state != HeadCatalogState::Episode
            })
        {
            return Ok(());
        }
        let id = self.id(run, "candidate");
        let episode = old.as_ref().and_then(head_catalog_snapshot);
        let snapshot = episode.map(|episode| {
            json!({"id":id,"revision":0,"state":"unverified","episode":episode}).to_string()
        });
        let row = self.new_row(
            run,
            HeadCatalogPolicyRecord {
                hold_id: id,
                revision: 0,
                state: HeadCatalogState::Unverified,
                blocked_send_id: None,
                blocked_run_id: Some(run.into()),
                stopped_run_id: Some(run.into()),
                snapshot_version: HEAD_CATALOG_SNAPSHOT_VERSION,
                snapshot,
            },
            now,
        );
        self.record_stop(&row, old.as_ref())
    }

    fn id(&self, run: &str, kind: &str) -> String {
        use sha2::{Digest, Sha256};
        // Keep a stable, bounded inbox key even when a runner identity needs
        // escaping in JSON or contains characters used as key separators.
        let identity = json!([self.scope.agent_id, self.scope.residence_epoch, run]).to_string();
        format!(
            "head-catalog:{kind}:{:x}",
            Sha256::digest(identity.as_bytes())
        )
    }

    fn reject_stop(&self, run: &str, now: i64) -> Result<(), String> {
        if let Some(row) = self.hold()?.filter(|row| {
            row.triggering_run_id.as_deref() == Some(run)
                && matches!(
                    row.policy.state,
                    HeadCatalogState::Unverified | HeadCatalogState::Episode
                )
        }) {
            self.retire(&row, now)?;
        }
        Ok(())
    }

    async fn stopped(
        &self,
        runtime: &Arc<ManagerRuntime>,
        reading: &mut RunnerHeadObservation,
        run: &str,
        full: Option<&CatalogRun>,
        now: i64,
    ) -> Result<(), String> {
        if reading
            .catalog_starts
            .as_ref()
            .is_some_and(|starts| superseded(starts, run))
        {
            return self.reject_stop(run, now);
        }
        // A release (even a refused continuation) stays owned by the original
        // stopped run until the successor's own receipt shows it started.
        if self.hold()?.is_some_and(|row| {
            row.triggering_run_id.as_deref() == Some(run)
                && matches!(
                    row.policy.state,
                    HeadCatalogState::Waiting | HeadCatalogState::Released
                )
        }) {
            return Ok(());
        }
        let Some(full) = full else {
            return self.unverified(reading, run, now);
        };
        if full.withdrawal_cause().is_none() {
            return self.reject_stop(run, now);
        }
        let start = self.start(run).await?;
        if matches!(start, Start::Unreadable) {
            return self.unverified(reading, run, now);
        }
        if let Some(starts) = reading.catalog_starts.as_mut() {
            start.apply(starts, run);
        }
        let Start::Owned(candidate, reply, _) = &start else {
            return self.reject_stop(run, now);
        };
        let send = self.send(candidate);
        let Some(block) = self.policy.stopped_turn(&send, &send, reply, full) else {
            return self.reject_stop(run, now);
        };
        self.carry_turn_episode(runtime, &start, now)?;
        let old = self.hold()?;
        if old
            .as_ref()
            .is_some_and(|row| row.triggering_run_id.as_deref() != Some(run))
        {
            return Ok(());
        }
        let episode = old.as_ref().and_then(|row| match row.policy.state {
            HeadCatalogState::Episode => head_catalog_snapshot(row),
            HeadCatalogState::Unverified => row
                .policy
                .snapshot
                .as_ref()
                .and_then(|json| serde_json::from_str::<Value>(json).ok())
                .and_then(|mut value| serde_json::from_value(value["episode"].take()).ok()),
            _ => None,
        });
        let id = self.id(run, "stop");
        let hold = if let Some(mut episode) = episode {
            if !episode.reblock(block, id, now) {
                return Ok(());
            }
            episode
        } else {
            CatalogHold::new(id, block, now)
        };
        let mut row = self.new_row(run, head_catalog_record(&hold), now);
        row.triggering_attempt_id = Some(candidate.attempt_id.clone());
        self.record_stop(&row, old.as_ref())
    }

    async fn current(
        &self,
        row: &HeadCatalogHold,
        now: i64,
        not_dispatched: Option<&str>,
    ) -> Result<bool, String> {
        let Some(run) = row.triggering_run_id.as_deref() else {
            return Ok(false);
        };
        let reading = self
            .runtime
            .store
            .runner_head_observation(&self.scope.agent_id)
            .map_err(|error| error.to_string())?;
        let mut starts = reading.catalog_starts.unwrap_or_default();
        if superseded(&starts, run) {
            self.retire(row, now)?;
            return Ok(false);
        }
        let read = async {
            if let Some(port) = self.observation {
                return port.head().await;
            }
            let raw = self
                .port
                .call(cortexkit_role_llm_runner::ops::SESSION_HEAD, json!({}))
                .await
                .map_err(|error| error.message)?;
            super::observation_port::HeadReading::decode(raw)
        };
        let Ok(Ok(head)) = tokio::time::timeout(CALL_TIMEOUT, read).await else {
            return Ok(false);
        };
        let Some(latest) = head.meta.last_run_state else {
            return Ok(false);
        };
        if latest.run_id != run {
            note_start(&mut starts, &latest.run_id);
        } else if latest.state != "error" {
            // The run now has a different terminal outcome (for example it
            // was manually stopped). An active reading is not a terminal one.
            if cortexkit_role_llm_runner::run::RunState::parse(&latest.state).is_terminal() {
                self.retire(row, now)?;
            }
            return Ok(false);
        }
        // Recheck the latest candidate first. An independent run makes all
        // earlier unsettled starts irrelevant, including across restart.
        for id in starts.unresolved.clone().into_iter().rev() {
            let result = self.start_excluding(&id, not_dispatched).await?;
            result.apply(&mut starts, &id);
            if superseded(&starts, run) {
                self.retire(row, now)?;
                return Ok(false);
            }
            if matches!(result, Start::Owned(..) | Start::Independent) {
                break;
            }
        }
        Ok(starts.unresolved.is_empty() && self.hold()?.as_ref() == Some(row))
    }
}

impl RunnerHeadSubscription {
    #[cfg(test)]
    pub(super) async fn catalog_start_for_tests(&self, run: &str) -> Start {
        let runtime = self.runtime().unwrap();
        self.catalog_head(&runtime)
            .unwrap()
            .unwrap()
            .start(run)
            .await
            .unwrap()
    }

    fn catalog_head<'a>(
        &'a self,
        runtime: &'a ManagerRuntime,
    ) -> Result<Option<HeadCatalog<'a>>, String> {
        HeadCatalog::new(
            runtime,
            (&self.binding).into(),
            self.port.as_ref(),
            Some(self.port.as_ref()),
        )
    }

    pub(super) async fn observe_catalog_start(
        &self,
        reading: &mut RunnerHeadObservation,
        run: &str,
        now: i64,
    ) -> Result<(), String> {
        let runtime = self.runtime()?;
        let Some(head) = self.catalog_head(&runtime)? else {
            return Ok(());
        };
        let starts = reading.catalog_starts.get_or_insert_with(Default::default);
        if starts.effective_run.as_deref() == Some(run) {
            return Ok(());
        }
        note_start(starts, run);
        let pending = starts.unresolved.clone();
        let replies = futures_util::future::join_all(pending.iter().map(|id| head.start(id))).await;
        let mut effective = None;
        for (id, reply) in pending.iter().zip(replies) {
            let reply = reply?;
            reply.apply(starts, id);
            if matches!(reply, Start::Owned(..) | Start::Independent) {
                effective = Some(reply);
            }
        }
        // The effective start may be the very continuation its row was
        // waiting to deliver. Carry that receipt before retiring older rows.
        if let Some(start) = &effective {
            head.carry_turn_episode(&runtime, start, now)?;
        }
        if let Some(obsolete) = head.superseded_hold(
            reading
                .catalog_starts
                .as_ref()
                .expect("catalog start recorded"),
        )? {
            // Save start order before deleting its hold, so a delayed result
            // cannot recreate it after a crash. This does not save a turn end.
            self.save_observation(reading.clone(), true)?;
            head.retire(&obsolete, now)?;
            if let Some(start) = &effective {
                // A delivered input could not replace an unrelated stopped turn
                // before start-order checks proved that turn obsolete.
                head.carry_turn_episode(&runtime, start, now)?;
            }
        }
        Ok(())
    }

    pub(super) async fn catalog_head_full_status(
        &self,
        run: &str,
    ) -> Result<Option<RunStatusEnvelope>, String> {
        let runtime = self.runtime()?;
        let Some(head) = self.catalog_head(&runtime)? else {
            return Ok(None);
        };
        Ok(head.full_status(run).await)
    }

    pub(super) fn note_unverified_catalog_stop(
        &self,
        reading: &RunnerHeadObservation,
        run: &str,
        now: i64,
    ) -> Result<(), String> {
        let runtime = self.runtime()?;
        if let Some(head) = self.catalog_head(&runtime)? {
            head.unverified(reading, run, now)?;
        }
        Ok(())
    }

    pub(super) async fn observe_catalog_end(
        &self,
        reading: &mut RunnerHeadObservation,
        run: &str,
        state: &str,
        error: Option<&Value>,
        full: Option<&CatalogRun>,
        now: i64,
    ) -> Result<bool, String> {
        let runtime = self.runtime()?;
        let Some(head) = self.catalog_head(&runtime)? else {
            return Ok(false);
        };
        // Without a trust record this stop is an ordinary failure, unless its hold
        // was taken earlier: that turn already gets its continuation.
        let follows = || -> Result<bool, String> {
            Ok(head.policy.takes_holds()
                || head.hold()?.is_some_and(|row| {
                    row.triggering_run_id.as_deref() == Some(run)
                        && matches!(
                            row.policy.state,
                            HeadCatalogState::Waiting | HeadCatalogState::Released
                        )
                }))
        };
        if state == "error" && provider_code(error) == Some(CODE) && follows()? {
            head.stopped(&runtime, reading, run, full, now).await?;
            self.store
                .withdraw_runner_head_catalog_failure(&self.binding, run)
                .map_err(|error| error.to_string())?;
            return Ok(true);
        }
        if let Some(row) = head
            .hold()?
            .filter(|row| row.triggering_run_id.as_deref() == Some(run))
        {
            if row.policy.state == HeadCatalogState::Unverified
                || state == "completed"
                || state == "stopped"
            {
                head.retire(&row, now)?;
            }
        }
        Ok(false)
    }

    #[cfg(test)]
    pub(super) async fn check_catalog_stop_for_tests(&self, now: i64) -> bool {
        let runtime = self.runtime().unwrap();
        let head = self.catalog_head(&runtime).unwrap().unwrap();
        let row = head.hold().unwrap().unwrap();
        let mut hold = head_catalog_snapshot(&row).unwrap();
        let Some(check) = head.policy.check_batch(&[&hold], None).await else {
            return false;
        };
        if !head
            .policy
            .apply_check(&mut hold, &check, CatalogSurface::Head)
            || !head.current(&row, now, None).await.unwrap()
        {
            return false;
        }
        runtime
            .apply_stopped_catalog_check(head.policy, &row, &head_catalog_record(&hold), now)
            .unwrap()
    }
}
