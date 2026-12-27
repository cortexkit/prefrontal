use super::*;

impl ManagerRuntime {
    pub(super) fn apply_stopped_catalog_check(
        &self,
        policy: &CatalogPolicy,
        row: &HeadCatalogHold,
        next: &HeadCatalogPolicyRecord,
        now: i64,
    ) -> Result<bool, String> {
        let changed = self
            .store
            .inbox_head_catalog_apply_check(
                row,
                next,
                policy.continuation_text(CatalogSurface::Head),
                now,
            )
            .map_err(|error| error.to_string())?
            == HeadCatalogChange::Applied;
        if changed && next.state == HeadCatalogState::Released {
            self.inbox
                .runner_queue_state()
                .mark_due(&row.scope.agent_id);
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) async fn stopped_catalog_candidates(
        self: &Arc<Self>,
        now: i64,
    ) -> Result<Vec<(HeadCatalogHold, CatalogHold)>, String> {
        if self.catalog_policy.is_none() {
            return Ok(Vec::new());
        }
        let mut waiting = Vec::new();
        for mut row in self
            .store
            .inbox_head_catalog_holds()
            .map_err(|error| error.to_string())?
        {
            if row.kind != HeadCatalogKind::StoppedTurn || !row.snapshot_supported() {
                continue;
            }
            if matches!(
                row.policy.state,
                HeadCatalogState::Unverified | HeadCatalogState::Episode
            ) {
                self.reconcile_stopped_catalog_row(&row, now).await?;
                let Some(next) = self
                    .store
                    .inbox_head_catalog_hold(&row.scope, row.kind)
                    .map_err(|error| error.to_string())?
                else {
                    continue;
                };
                row = next;
            }
            if row.policy.state == HeadCatalogState::Waiting
                && !self
                    .store
                    .inbox_dnd_hold(&prefrontal_core_store::inbox::InboxTarget::Head(
                        row.scope.agent_id.clone(),
                    ))
                    .map_err(|error| error.to_string())?
                    .is_active()
            {
                if let Some(hold) = head_catalog_snapshot(&row) {
                    waiting.push((row, hold));
                }
            }
        }
        Ok(waiting)
    }

    async fn reconcile_stopped_catalog_row(
        self: &Arc<Self>,
        row: &HeadCatalogHold,
        now: i64,
    ) -> Result<(), String> {
        let Some(run) = row.triggering_run_id.as_deref() else {
            return Ok(());
        };
        let mut reading = self
            .store
            .runner_head_observation(&row.scope.agent_id)
            .map_err(|error| error.to_string())?;
        // An episode itself has no timer and needs no reads while its turn is
        // active. Reconcile a recorded end if the receipt won the write race.
        if row.policy.state == HeadCatalogState::Episode
            && reading
                .turn_end
                .as_ref()
                .is_none_or(|end| end.run_id != run)
            && reading.last_finished_run.as_deref() != Some(run)
            && !(reading.latest_started_run.as_deref() == Some(run) && reading.busy == Some(false))
        {
            return Ok(());
        }
        let Some(binding) = self
            .store
            .runner_head_binding(&row.scope.agent_id)
            .map_err(|error| error.to_string())?
        else {
            return Ok(());
        };
        let port = ScopedRunnerHeadObservationPort {
            runtime: Arc::downgrade(self),
            binding: binding.clone(),
            describe_cache: Default::default(),
        };
        let Some(head) = HeadCatalog::new(self, (&binding).into(), &port, Some(&port))?
            .filter(|head| head.scope == row.scope)
        else {
            return Ok(());
        };
        if reading
            .catalog_starts
            .as_ref()
            .is_some_and(|starts| superseded(starts, run))
        {
            return head.retire(row, now);
        }
        if let Some(full) = head.full_status(run).await {
            if full.state == Some(RunState::Error)
                && provider_code(full.error.as_ref()) == Some(CODE)
            {
                let facts = full_stop_status(head.policy, &row.scope.native_session, run, &full);
                head.stopped(self, &mut reading, run, facts.as_ref(), now)
                    .await?;
            } else {
                head.retire(row, now)?;
            }
        }
        Ok(())
    }

    pub(crate) async fn check_stopped_catalog_turns(
        self: &Arc<Self>,
        candidates: Vec<(HeadCatalogHold, CatalogHold)>,
        hint: Option<CatalogHint>,
        now: i64,
    ) -> Result<(Option<i64>, bool), String> {
        self.check_stopped_catalog_turns_using(candidates, hint, now, None)
            .await
    }

    pub(in super::super) async fn check_stopped_catalog_turns_using(
        self: &Arc<Self>,
        candidates: Vec<(HeadCatalogHold, CatalogHold)>,
        hint: Option<CatalogHint>,
        now: i64,
        observation: Option<&dyn RunnerHeadObservationPort>,
    ) -> Result<(Option<i64>, bool), String> {
        let Some(policy) = &self.catalog_policy else {
            return Ok((None, false));
        };
        let mut eligible = Vec::new();
        for (row, hold) in candidates {
            // An overdue continuation can still be waiting for a later send's
            // receipt. Do not repeat the trust policy check on every inbox pass.
            if hold.next_check_at_ms().is_some_and(|due| due <= now)
                && !self.current_catalog_stop(&row, now, observation).await?
            {
                continue;
            }
            eligible.push((row, hold));
        }
        let mut released = false;
        let holds = eligible.iter().map(|(_, hold)| hold).collect::<Vec<_>>();
        if let Some(check) = policy.check_batch(&holds, hint).await {
            for (row, mut hold) in eligible {
                if !policy.apply_check(&mut hold, &check, CatalogSurface::Head) {
                    continue;
                }
                let next = head_catalog_record(&hold);
                if next.state == HeadCatalogState::Released
                    && !self.current_catalog_stop(&row, now, observation).await?
                {
                    continue;
                }
                released |= self.apply_stopped_catalog_check(policy, &row, &next, now)?;
            }
        }
        let mut next = None;
        for row in self
            .store
            .inbox_head_catalog_holds()
            .map_err(|error| error.to_string())?
        {
            if row.kind != HeadCatalogKind::StoppedTurn
                || row.policy.state != HeadCatalogState::Waiting
            {
                continue;
            }
            if let Some(due) = head_catalog_snapshot(&row)
                .and_then(|hold| hold.next_check_at_ms())
                .filter(|due| *due > now)
            {
                next = next.into_iter().chain(Some(due)).min();
            }
        }
        Ok((next, released))
    }

    async fn current_catalog_stop(
        self: &Arc<Self>,
        row: &HeadCatalogHold,
        now: i64,
        observation: Option<&dyn RunnerHeadObservationPort>,
    ) -> Result<bool, String> {
        let Some(binding) = self
            .store
            .runner_head_binding(&row.scope.agent_id)
            .map_err(|error| error.to_string())?
        else {
            return Ok(false);
        };
        let scoped = ScopedRunnerHeadObservationPort {
            runtime: Arc::downgrade(self),
            binding: binding.clone(),
            describe_cache: Default::default(),
        };
        let port = observation.unwrap_or(&scoped);
        let Some(head) = HeadCatalog::new(self, (&binding).into(), port, Some(port))?
            .filter(|head| head.scope == row.scope)
        else {
            return Ok(false);
        };
        head.current(row, now, None).await
    }

    pub(in super::super) async fn catalog_dispatch_current(
        &self,
        port: &dyn RunnerHeadPort,
        attempt: &prefrontal_core_store::inbox::InboxAttempt,
        send: &str,
        now: i64,
        same_id_repeat: bool,
    ) -> Result<bool, String> {
        let Some(row) = self
            .store
            .inbox_head_catalog_bound_hold(&attempt.attempt_id, send)
            .map_err(|error| error.to_string())?
            .filter(|row| row.kind == HeadCatalogKind::StoppedTurn)
        else {
            return self
                .store
                .runner_head_catalog_continuation(&attempt.attempt_id)
                .map(|continuation| !continuation)
                .map_err(|error| error.to_string());
        };
        let Some(binding) = self
            .store
            .runner_head_route(&row.scope.agent_id)
            .map_err(|error| error.to_string())?
        else {
            return Ok(false);
        };
        let Some(head) =
            HeadCatalog::new(self, binding, port, None)?.filter(|head| head.scope == row.scope)
        else {
            return Ok(false);
        };
        if !head_catalog_snapshot(&row)
            .is_some_and(|hold| head.policy.can_dispatch(&hold, CatalogSurface::Head))
        {
            return Ok(false);
        }
        head.current(
            &row,
            now,
            (!same_id_repeat).then_some(attempt.attempt_id.as_str()),
        )
        .await
    }
}
