use super::{
    catalog_turn::{full_stop_status, provider_code},
    ManagerRuntime, RunnerHeadSubscription,
};
use crate::llm_runner_consumer::{
    LlmRunnerLineageRunState as RunState, LlmRunnerRunResultWithAwaits, SpendingWait,
};
use prefrontal_core_store::runner_head::{
    RunnerHeadObservation, RunnerHeadTurnEnd, RunnerHeadTurnPosition,
};
use serde_json::{Map, Value};

pub(super) fn wal_position(
    fields: &Map<String, Value>,
    incarnation: &str,
) -> Option<RunnerHeadTurnPosition> {
    if incarnation.is_empty() {
        return None;
    }
    let (wal_seq, sub_index) = wal_coordinates(fields)?;
    Some(RunnerHeadTurnPosition {
        incarnation: incarnation.to_owned(),
        wal_seq,
        sub_index,
    })
}

fn wal_coordinates(fields: &Map<String, Value>) -> Option<(u64, u64)> {
    Some((
        fields.get("wal_seq")?.as_u64()?,
        fields.get("sub_index")?.as_u64()?,
    ))
}

fn stream_position(cursor: Option<&Map<String, Value>>) -> Option<RunnerHeadTurnPosition> {
    let cursor = cursor?;
    wal_position(cursor, cursor.get("incarnation")?.as_str()?)
}

fn at_or_before(
    candidate: Option<&RunnerHeadTurnPosition>,
    frontier: Option<&RunnerHeadTurnPosition>,
) -> Option<bool> {
    let (candidate, frontier) = (candidate?, frontier?);
    (candidate.incarnation == frontier.incarnation).then_some(
        (candidate.wal_seq, candidate.sub_index) <= (frontier.wal_seq, frontier.sub_index),
    )
}

pub fn counts_as_failure(state: &str, error: Option<&Value>) -> bool {
    match state {
        // Later turns still exceed the model's window until the session carries less context.
        "context_ceiling" => true,
        // An ended scope stops the turn, not the model: `run.result` gives it as
        // an interruption, while a head read still names the error.
        "error" => !error.is_some_and(|error| {
            crate::llm_runner_consumer::refusal_rule::spending_placement_run_error(error)
                || SpendingWait::from_run_error(error).is_some()
                || crate::llm_runner_consumer::provider_message::is_scope_end(error)
                || error["provider_code"]
                    .as_str()
                    .is_some_and(cortexkit_role_llm_runner::errors::is_wait)
        }),
        _ => false,
    }
}

#[test]
fn spending_wait_does_not_count_as_a_failed_fonso_turn() {
    for code in ["spend_check_unavailable", "spending_unsettled"] {
        let outage = serde_json::json!({"provider_code":code});
        assert!(!counts_as_failure("error", Some(&outage)));
    }
    let unknown = serde_json::json!({"provider_code":"some_other_error"});
    assert!(counts_as_failure("error", Some(&unknown)));
}

pub fn turn_failure_details<'a>(
    state: &str,
    error: Option<&'a Value>,
    ceiling: Option<&cortexkit_role_llm_runner::errors::ContextCeilingDetail>,
) -> Option<(&'a str, std::borrow::Cow<'a, str>)> {
    if !counts_as_failure(state, error) {
        return None;
    }
    if state == "context_ceiling" {
        let message = match ceiling {
            Some(detail) => format!(
                "the next request was about {} tokens, over the {}-token window ({})",
                detail.size, detail.window, detail.cause
            )
            .into(),
            None => "the next request would not fit the model's window".into(),
        };
        return Some(("context_ceiling", message));
    }
    let code = error
        .and_then(|error| error["provider_code"].as_str())
        .unwrap_or("unknown");
    let message = error
        .and_then(|error| error["message"].as_str())
        .unwrap_or("unknown");
    Some((code, message.into()))
}

pub(super) fn covered_stream_turn(
    reading: &RunnerHeadObservation,
    run: &str,
    cursor: Option<&Map<String, Value>>,
) -> bool {
    reading.turn_end.as_ref().is_some_and(|last| {
        last.run_id == run
            || cursor
                .zip(last.position.as_ref())
                .is_some_and(|(cursor, frontier)| {
                    cursor.get("incarnation").and_then(Value::as_str)
                        == Some(frontier.incarnation.as_str())
                        && wal_coordinates(cursor).is_some_and(|position| {
                            position <= (frontier.wal_seq, frontier.sub_index)
                        })
                })
    })
}

pub(super) fn needs_reconciled_answer_stamp(reading: &RunnerHeadObservation, run: &str) -> bool {
    reading
        .turn_end
        .as_ref()
        .is_some_and(|last| last.run_id == run && last.completed_from_head)
}

pub(super) fn matches_recorded_turn(reading: &RunnerHeadObservation, run: &str) -> bool {
    reading
        .turn_end
        .as_ref()
        .is_some_and(|last| last.run_id == run)
}

impl RunnerHeadSubscription {
    pub(super) async fn observe_head_turn_end(
        &self,
        reading: &mut RunnerHeadObservation,
        run: &str,
        state: &str,
        error: Option<&Value>,
        position: Option<RunnerHeadTurnPosition>,
        now: i64,
    ) -> Result<(), String> {
        let runtime = self.runtime()?;
        let enabled = runtime.catalog_policy.as_ref();
        let typed_stop =
            enabled.is_some_and(|policy| policy.observes_run_code(provider_code(error)));
        let full = if state == "error"
            && enabled.is_some()
            && (typed_stop || provider_code(error).is_none())
        {
            let full = self.catalog_head_full_status(run).await?;
            if !typed_stop && full.as_ref().and_then(|status| status.state) != Some(RunState::Error)
            {
                // The short head may be ahead of the typed error. Do not count
                // or acknowledge this turn end until the full record is readable.
                return Ok(());
            }
            full
        } else {
            None
        };
        let error = if typed_stop {
            error
        } else if let Some(full) = &full {
            full.error.as_ref()
        } else {
            error
        };
        let facts = enabled.zip(full.as_ref()).and_then(|(policy, status)| {
            full_stop_status(policy, &self.binding.native_session, run, status)
        });
        let catalog = self
            .observe_catalog_end(reading, run, state, error, facts.as_ref(), now)
            .await?;
        if matches_recorded_turn(reading, run) {
            // A later read can add an account-wait code to the same failed
            // run. The inbox schedules at most one follow-up prompt per run.
            if !catalog && state == "error" && !needs_reconciled_answer_stamp(reading, run) {
                self.account_wait_ended(reading, run, state, error, now)?;
                self.safety_filter_ended(reading, run, state, error, now)?;
                if !counts_as_failure(state, error) {
                    self.withdraw_wait_failure(run, now)?;
                }
            }
            return Ok(());
        }
        if reading.turn_end.as_ref().is_some_and(|last| {
            at_or_before(position.as_ref(), last.position.as_ref()) == Some(true)
        }) {
            return Ok(());
        }
        if !catalog {
            self.account_wait_ended(reading, run, state, error, now)?;
            self.safety_filter_ended(reading, run, state, error, now)?;
            self.observe_turn_end(run, state, error, None, now)?;
        }
        reading.turn_end = Some(RunnerHeadTurnEnd {
            run_id: run.to_owned(),
            completed_from_head: state == "completed",
            position,
        });
        Ok(())
    }

    pub(super) async fn apply_stream_turn_end(
        &self,
        runtime: &ManagerRuntime,
        reading: &mut RunnerHeadObservation,
        run: &str,
        full_result: &LlmRunnerRunResultWithAwaits,
        cursor: Option<&Map<String, Value>>,
        now: i64,
    ) -> Result<(), String> {
        let result = &full_result.result;
        let state = match result.state {
            RunState::Error => "error",
            RunState::Completed => "completed",
            RunState::ContextCeiling => "context_ceiling",
            _ => "stopped",
        };
        let position = stream_position(cursor);
        let mut facts = None;
        if let Some(policy) = runtime.catalog_policy.as_ref().filter(|policy| {
            state == "error" && policy.observes_run_code(provider_code(result.error.as_ref()))
        }) {
            facts = if full_result.awaits.is_some() {
                policy.full_run_result(&self.binding.native_session, run, full_result)
            } else {
                self.catalog_head_full_status(run)
                    .await?
                    .as_ref()
                    .and_then(|status| {
                        full_stop_status(policy, &self.binding.native_session, run, status)
                    })
            };
        }
        if self
            .observe_catalog_end(
                reading,
                run,
                state,
                result.error.as_ref(),
                facts.as_ref(),
                now,
            )
            .await?
        {
            if !reading.turn_end.as_ref().is_some_and(|last| {
                at_or_before(position.as_ref(), last.position.as_ref()) == Some(true)
            }) {
                reading.turn_end = Some(RunnerHeadTurnEnd {
                    run_id: run.to_owned(),
                    completed_from_head: false,
                    position,
                });
            }
            return Ok(());
        }
        if needs_reconciled_answer_stamp(reading, run) {
            // session.head already reset the failure streak and handled the
            // account-wait state, but only run.result carries the final answer.
            return self.stamp_final_answer(runtime, reading, run, result, now);
        }
        let failure = counts_as_failure(state, result.error.as_ref());
        let unordered_after_head_success = reading.turn_end.as_ref().is_some_and(|last| {
            last.completed_from_head
                && at_or_before(position.as_ref(), last.position.as_ref()).is_none()
        });
        if failure && unordered_after_head_success && !self.is_window_canary()? {
            // A head read can overtake queued finishes. Without coordinates,
            // count the failure only if a fresh head still names it as terminal.
            let head = self.port.head().await?;
            if !head.meta.last_run_state.as_ref().is_some_and(|last| {
                last.run_id == run
                    && cortexkit_role_llm_runner::run::RunState::parse(&last.state).is_terminal()
            }) {
                return Ok(());
            }
        }
        self.account_wait_ended(
            reading,
            run,
            match result.state {
                RunState::Error => "error",
                RunState::Cancelled => "cancelled",
                _ => "completed",
            },
            result.error.as_ref(),
            now,
        )?;
        self.safety_filter_ended(reading, run, state, result.error.as_ref(), now)?;
        self.observe_turn_end(
            run,
            state,
            result.error.as_ref(),
            result.context_ceiling.as_ref(),
            now,
        )?;
        self.stamp_final_answer(runtime, reading, run, result, now)?;
        // A non-failure without comparable coordinates got no head check.
        // Don't let it erase the evidence that later queued failures need.
        if !unordered_after_head_success || failure {
            reading.turn_end = Some(RunnerHeadTurnEnd {
                run_id: run.to_owned(),
                completed_from_head: false,
                position,
            });
        }
        Ok(())
    }

    pub(super) fn observe_turn_end(
        &self,
        run: &str,
        state: &str,
        error: Option<&Value>,
        ceiling: Option<&cortexkit_role_llm_runner::errors::ContextCeilingDetail>,
        now: i64,
    ) -> Result<(), String> {
        if self.is_window_canary()? {
            return Ok(());
        }
        if state == "error"
            && error
                .is_some_and(crate::llm_runner_consumer::refusal_rule::spending_placement_run_error)
        {
            return self
                .store
                .observe_runner_head_spending_refusal(&self.binding, now)
                .map_err(|error| error.to_string());
        }
        // Auth pauses are nonterminal and belong to the runner. Cancellation and
        // other stopped runs are not evidence that the agent can answer again.
        use prefrontal_core_store::user_notice::own::{TokenWindow, TurnFailure};
        let detail = turn_failure_details(state, error, ceiling);
        let failure = detail.as_ref().map(|(code, diagnostic)| {
            if state == "context_ceiling" {
                TurnFailure::ContextCeiling {
                    window: ceiling.map(|detail| TokenWindow {
                        requested: detail.size as u64,
                        window: detail.window as u64,
                    }),
                    diagnostic,
                }
            } else {
                TurnFailure::Program {
                    code,
                    message: error
                        .and_then(|error| error["message"].as_str())
                        .unwrap_or_default(),
                }
            }
        });
        if state != "completed" && failure.is_none() {
            if state == "error" {
                // A wait. A head read may have counted this run
                // before its code arrived.
                self.withdraw_wait_failure(run, now)?;
            }
            return Ok(());
        }
        self.store
            .observe_runner_head_turn_end(&self.binding, run, failure, now, |name| {
                format!("{name} answers again.")
            })
            .map_err(|error| error.to_string())
    }

    /// Count a turn a restart cut off as a failed one. Only for a head that keeps
    /// being cut off: a single cut turn goes on and says nothing about the agent.
    pub(super) fn count_cut_turn(&self, run: &str, reason: &str, at: i64) -> Result<(), String> {
        self.store
            .observe_runner_head_turn_end(
                &self.binding,
                run,
                Some(
                    prefrontal_core_store::user_notice::own::TurnFailure::Interrupted {
                        code: reason,
                        diagnostic: "a restart cut the turn off",
                    },
                ),
                at,
                |name| format!("{name} answers again."),
            )
            .map_err(|error| error.to_string())
    }

    /// Take `run` back out of the failure streak: its error was a
    /// wait, which the streak leaves out, but a head read without the code
    /// may have counted it already.
    fn withdraw_wait_failure(&self, run: &str, now: i64) -> Result<(), String> {
        if self.is_window_canary()? {
            return Ok(());
        }
        self.store
            .withdraw_runner_head_turn_failure(
                &self.binding,
                run,
                now,
                // The resolution shown when an alert closes because its last counted
                // turn turned out to be a wait (for an account or for routing capacity),
                // not a failure.
                |name| format!("{name}'s last turn was waiting for model capacity to free up, not failing."),
            )
            .map_err(|error| error.to_string())
    }

    pub(super) fn is_window_canary(&self) -> Result<bool, String> {
        self.store
            .runner_head_is_canary(&self.binding.agent_id)
            .map_err(|error| error.to_string())
    }

    pub(super) fn stamp_final_answer(
        &self,
        runtime: &crate::manager_runtime::ManagerRuntime,
        reading: &mut prefrontal_core_store::runner_head::RunnerHeadObservation,
        run: &str,
        result: &crate::llm_runner_consumer::LlmRunnerRunResult,
        now: i64,
    ) -> Result<(), String> {
        let owner = prefrontal_core::rooms::types::RoomIdentity::new(
            &self.binding.harness,
            &self.binding.native_session,
        );
        if self.is_window_canary()?
            || !runtime
                .store
                .board_caller_is_primary(&owner)
                .map_err(|e| e.to_string())?
        {
            return Ok(());
        }
        if !reading.primary_registered {
            reading.primary_registered = runtime
                .store
                .register_board_owner(&owner, now)
                .map_err(|e| e.to_string())?;
        }
        if let Some(message) = &result.final_message {
            #[cfg(any(test, feature = "test-support"))]
            self.turn_complete_stamps
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let decision = runtime
                .status_line_holder()
                .stamp_json(
                    serde_json::json!({
                        "action": "turn_complete", "session_id": self.binding.native_session,
                        "message_id": run, "part_id": "final", "text": message.text,
                    }),
                    now as u64,
                )
                .map_err(|e| e.message)?;
            if decision["record_question_leak"] == true {
                runtime
                    .store
                    .board_owner_counters(
                        &owner,
                        &prefrontal_core::rooms::types::BoardEnforcementCountersInput {
                            turn_final_questions_without_ask: 1,
                            rung3_nudges: 0,
                            send_id: format!(
                                "runner-question:{}:{}",
                                self.binding.native_session, run
                            ),
                            now: Some(now),
                        },
                    )
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_llm_runner::{read::HeadMeta, wire::read_reply};

    #[test]
    fn a_turn_that_ended_with_its_scope_is_no_failed_turn() {
        let head: HeadMeta = read_reply(include_bytes!(
            "../../../../test-vectors/broca-scope-ended-v1/now.session.head.reply.json"
        ))
        .unwrap();
        let state = head.last_run_state.unwrap().state;
        let error = serde_json::to_value(head.last_run_error.unwrap()).unwrap();
        assert_eq!(state, "error");
        assert!(!counts_as_failure(&state, Some(&error)));
        assert!(counts_as_failure(
            &state,
            Some(&serde_json::json!({"provider_code": "content_filter"}))
        ));
    }
}
