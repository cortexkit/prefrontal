use super::*;
use prefrontal_base::llm_runner_consumer::spend_limit::may_end_run_waiting_at_limit;
use prefrontal_base::llm_runner_consumer::LlmRunnerCancelOutcome;

#[derive(Default)]
pub(in crate::consult::runtime) struct WaitPoll {
    pub(in crate::consult::runtime) until: Option<i64>,
    pub(in crate::consult::runtime) stopped: bool,
}

fn same_pause(status: &LlmRunnerStatusSnapshot, restriction: &SpendRestriction) -> bool {
    status.is_spend_limit_pause()
        && status.spend_limit.as_ref().is_some_and(|paused| {
            paused.limit.id == restriction.limit_id && paused.limit.scope == restriction.scope
        })
}

impl CampaignService {
    pub(in crate::consult::runtime) async fn poll_consult_spend_wait(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        status: &LlmRunnerStatusSnapshot,
        now: i64,
    ) -> Result<WaitPoll, ManagerOpError> {
        let context = repository_session::context(attempt);
        let (Some(predecessor), Some(run)) = (
            context["spendWaitPredecessor"].as_str(),
            status.run_id.as_deref(),
        ) else {
            return Ok(WaitPoll::default());
        };
        let Some(consult) = ports
            .store()
            .get_consult(&attempt.consult_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(WaitPoll::default());
        };
        let Some(mut recovery) = PanelSpendRecovery::read(&consult) else {
            return Ok(WaitPoll::default());
        };
        let now_ms = now.try_into().unwrap_or_default();
        let stopping_this_run = recovery
            .pending_cancel
            .get(&attempt.attempt_id)
            .is_some_and(|id| id == run);
        if status.state == Some(LlmRunnerLineageRunState::Active)
            || status.state == Some(LlmRunnerLineageRunState::Completed)
        {
            if !recovery.lifted {
                recovery.lifted = true;
                recovery.retry_times.clear();
                recovery.pending_cancel.clear();
                recovery.save(ports, &consult)?;
            }
            return Ok(WaitPoll::default());
        }
        if !stopping_this_run
            && (recovery.cost_at(now_ms).is_none() || !same_pause(status, &recovery.restriction))
        {
            return Ok(WaitPoll::default());
        }
        if !stopping_this_run {
            let Some(retry) = recovery.retry_times.get(predecessor).copied() else {
                return Ok(WaitPoll::default());
            };
            if retry > now_ms {
                return Ok(WaitPoll {
                    until: i64::try_from(retry).ok(),
                    stopped: false,
                });
            }
        }
        let description = consumer.role_description(consumer.connection_epoch()).await;
        if !may_end_run_waiting_at_limit(description.as_deref()) && !stopping_this_run {
            recovery.retry_times.remove(predecessor);
            recovery.save(ports, &consult)?;
            return Ok(WaitPoll::default());
        }
        if !stopping_this_run {
            let (selected, retry) = if let Some(slot) =
                member_slot(&attempt.subject_key).filter(|_| attempt.phase == ConsultPhase::Fanout)
            {
                self.select_timed_panel_seat(ports, &consult, attempt, &mut recovery, slot, now_ms)
                    .await?
            } else {
                let input = match attempt.phase {
                    ConsultPhase::Gather => {
                        crate::gather_evidence::runtime::gather_route_input(&consult, None)?
                    }
                    ConsultPhase::Merge if consult.kind == ConsultKind::Verdict => {
                        crate::gather_evidence::runtime::gather_route_input(&consult, None)?
                    }
                    ConsultPhase::Fanout
                        if attempt.subject_key == crate::spec::SPEC_EVIDENCE_REGATHER_SUBJECT =>
                    {
                        crate::gather_evidence::runtime::gather_route_input(&consult, None)?
                    }
                    _ => {
                        let completion = if consult.kind == ConsultKind::Spec
                            && attempt.phase != ConsultPhase::Synthesize
                            && (context["rulingApplication"] == true || context["mintOnly"] != true)
                        {
                            CompletionKind::SubmitTool
                        } else {
                            CompletionKind::FinalText
                        };
                        super::super::chair_credit::synthesizer_route_input(
                            &consult,
                            completion,
                            None,
                            &[],
                        )?
                    }
                };
                let (selected, retry) = self.select_spend_single(input, now_ms).await?;
                let found = selected.is_some();
                if found {
                    recovery
                        .singles
                        .insert(attempt.attempt_id.clone(), selected);
                }
                (found, retry)
            };
            recovery.retry_times.remove(predecessor);
            if let Some(retry) = retry.filter(|_| !selected) {
                recovery.retry_times.insert(predecessor.to_owned(), retry);
            }
            if selected {
                recovery
                    .pending_cancel
                    .insert(attempt.attempt_id.clone(), run.to_owned());
            }
            if !recovery.save(ports, &consult)? || !selected {
                return Ok(WaitPoll {
                    until: retry.and_then(|retry| i64::try_from(retry).ok()),
                    stopped: false,
                });
            }
        }

        let scope = repository_session::stored_selector(ports.store(), &attempt.session_id)
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        let read = consumer
            .status_snapshot_in(root, &attempt.session_id, Some(run), scope.as_ref())
            .await
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        if read.run_id.as_deref() != Some(run) {
            return Ok(WaitPoll::default());
        }
        if same_pause(&read, &recovery.restriction)
            && may_end_run_waiting_at_limit(description.as_deref())
        {
            // A resume can race the cancel. The run's own result, not the cancel
            // acknowledgment, decides whether the original seat finished.
            let cancel = consumer
                .cancel_in(root, &attempt.session_id, run, scope.as_ref())
                .await
                .map_err(|error| ManagerOpError::executor(error.to_string()))?;
            if !matches!(cancel, LlmRunnerCancelOutcome::Stopped) && !stopping_this_run {
                return Ok(WaitPoll::default());
            }
        } else if read.state != Some(LlmRunnerLineageRunState::Cancelled) || !stopping_this_run {
            return Ok(WaitPoll::default());
        }
        let result = consumer
            .run_result_in(root, &attempt.session_id, run, scope.as_ref())
            .await
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        if result.state != LlmRunnerLineageRunState::Cancelled || result.run_id != run {
            return Ok(WaitPoll::default());
        }
        let original = ports
            .store()
            .get_llm_attempt_lean(predecessor)
            .map_err(ManagerOpError::store)?
            .and_then(|attempt| refusal(&attempt));
        let Some(error) = original.and_then(|evidence| spend_error(evidence.get("detail"), false))
        else {
            return Ok(WaitPoll::default());
        };
        let changed = ports.store().reject_llm_attempt_reply(
            &attempt.attempt_id,
            &error.to_string(),
            None,
            now,
        );
        if attempt_write_applied(&attempt.attempt_id, "settle stopped spending wait", changed) {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
        Ok(WaitPoll {
            until: None,
            stopped: true,
        })
    }

    async fn select_timed_panel_seat(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        attempt: &LlmAttemptRecord,
        recovery: &mut PanelSpendRecovery,
        slot: usize,
        now: u64,
    ) -> Result<(bool, Option<u64>), ManagerOpError> {
        let Some(snapshot) = ports
            .store()
            .get_consult_snapshot(&consult.consult_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok((false, None));
        };
        let Some(round) = snapshot.panel_round.as_ref() else {
            return Ok((false, None));
        };
        let members: Vec<Option<PanelMember>> = serde_json::from_str(&round.panel_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let rounds = ports
            .store()
            .list_panel_rounds(&consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let mut used = seating::consult_used_routes(&snapshot, &rounds);
        let mut families = BTreeSet::new();
        for (index, member) in members
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != slot)
        {
            let attempts = snapshot
                .attempts
                .iter()
                .filter(|attempt| {
                    attempt.phase == ConsultPhase::Fanout
                        && attempt.round == round.round
                        && member_slot(&attempt.subject_key) == Some(index)
                })
                .collect::<Vec<_>>();
            let family = leaf_slot_attempt(&attempts)
                .and_then(|attempt| {
                    repository_session::context(attempt)["member"]["family"]
                        .as_str()
                        .map(str::to_owned)
                })
                .or_else(|| member.as_ref()?.family.clone());
            families.extend(family);
        }
        let mut retry = None;
        if !recovery
            .spares
            .iter()
            .any(|spare| seating::spare_may_fill_seat(spare, &used, &families))
        {
            let (spares, reset) = self
                .select_spend_panel(ports, &snapshot, &used, now)
                .await?;
            recovery.spares.extend(spares);
            retry = reset;
        }
        let temperature = members
            .get(slot)
            .and_then(Option::as_ref)
            .and_then(|member| member.temperature);
        recovery.assign(&attempt.attempt_id, temperature, &mut used, &mut families);
        Ok((recovery.successors[&attempt.attempt_id].is_some(), retry))
    }
}
