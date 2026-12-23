//! Settle steers that were admitted into a run that has since ended.
//!
//! A steer receipt proves Broca accepted the text for a running turn, not that the
//! model saw it. While the run lives, the steer stays pending. Once Broca reports the
//! run completed, the steer has no turn left to land in, and it must not hold the
//! run's completion. This follow asks Broca, read-only and by send id, what became of
//! each such steer and records the answer; it never resends and never guesses a run.

use super::*;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

/// What Broca's `send.status` said about one ended-run steer.
enum EndedSteerFate {
    /// A `delivered` receipt names the step or turn that carried it.
    Delivered,
    /// Broca says it was not delivered, or holds no record of the send id.
    Undelivered { reason: String },
}

/// Longest owner text quoted in the owner's completion notice.
const UNDELIVERED_EXCERPT_CHARS: usize = 120;

/// Error code this follow closes a steer's receipt with once Broca says the steer never
/// reached its ended run. The receipt is the durable record that the steer is settled and
/// reported: the status poll's undelivered-steer recovery reads it and must not turn such
/// a steer into a new turn.
pub const STEER_NOT_DELIVERED: &str = "steer_not_delivered";

/// Whether the owner wrote this steer (a work prompt, a steer, an ask answer), as
/// opposed to a sidekick answer or a notice core composed for the worker. Core's
/// notices to a worker are wrapped in a `<system-reminder>` block; owner text is not.
fn written_by_owner(effect_id: &str, text: &str) -> bool {
    if effect_id.starts_with("sidekick-answer-") {
        return false;
    }
    if effect_id.starts_with("ask-answer-") || effect_id.starts_with("parent-answer-") {
        return true;
    }
    !text.trim_start().starts_with("<system-reminder>")
}

/// The steer's text on one line, cut to the notice's excerpt length.
fn notice_excerpt(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(UNDELIVERED_EXCERPT_CHARS)
        .collect()
}

/// Excerpts of the owner-written steers still pending on a task, for the notice
/// of a task that ended without a turn to deliver them in.
pub fn pending_owner_steer_excerpts(state: &LlmRunnerRunState) -> Vec<String> {
    state
        .pending_steers
        .iter()
        .filter_map(|(effect_id, pending)| {
            let text = send_prompt(&pending.request).ok()?;
            written_by_owner(effect_id, &text).then(|| notice_excerpt(&text))
        })
        .collect()
}

fn ended_steer_fate(follow: LlmRunnerSendFollow) -> Option<EndedSteerFate> {
    match follow {
        LlmRunnerSendFollow::Reply(LlmRunnerSendReply {
            delivered: Some(_), ..
        }) => Some(EndedSteerFate::Delivered),
        LlmRunnerSendFollow::Reply(LlmRunnerSendReply {
            response: LlmRunnerSendResponse::NotDelivered { reason },
            ..
        }) => Some(EndedSteerFate::Undelivered { reason }),
        LlmRunnerSendFollow::UnknownSend => Some(EndedSteerFate::Undelivered {
            reason: "unknown_send".into(),
        }),
        // Any other answer (still pending, delivery unknown, a run state without a
        // receipt) does not settle the steer either way.
        LlmRunnerSendFollow::Reply(_) | LlmRunnerSendFollow::TimedOut => None,
    }
}

#[cfg(test)]
#[test]
fn broca_immediate_turn_receipt_settles_a_followed_steer() {
    for sample in crate::broca_immediate_turn_samples::samples()
        .filter(|sample| sample.method == cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS)
    {
        let reply = decode_send_reply_envelope(sample.method, &sample.bytes).unwrap();
        assert!(
            matches!(
                ended_steer_fate(LlmRunnerSendFollow::Reply(reply)),
                Some(EndedSteerFate::Delivered)
            ),
            "{}",
            sample.file
        );
        println!(
            "{}: PASS (followed steer settles as delivered)",
            sample.file
        );
    }
}

impl LlmRunnerEffectExecutor {
    /// Follow every steer that is still pending after Broca reported the session's
    /// latest run completed. Call this only with that report in hand: the caller, not
    /// this function, establishes that the run ended.
    ///
    /// Each steer is read once with `send.status` under its own send id. A delivery
    /// receipt moves it to `completed_steers`. An answer that it was not delivered, or
    /// that Broca does not know the send id, removes it: an owner-written steer is
    /// remembered so the completion notice can name it, and a sidekick answer or core
    /// notice is dropped with one log line. Any other answer, a failed read, or a
    /// runner without `send.status` leaves the steer as it was. Terminal non-delivery
    /// is remembered even when instruction text stays for a replacement opening.
    /// Returns how many steers settled.
    pub async fn follow_ended_run_steers(&self, session: &str) -> Result<usize, String> {
        self.follow_terminal_steers(session, true).await
    }

    /// A failed or interrupted turn may be continued. Keep unlanded instructions
    /// pending so the replacement opening folds them in under its durable send key.
    pub async fn follow_noncompleted_run_steers(&self, session: &str) -> Result<usize, String> {
        self.follow_terminal_steers(session, false).await
    }

    async fn follow_terminal_steers(
        &self,
        session: &str,
        settle_undelivered: bool,
    ) -> Result<usize, String> {
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        let lock = self.run_state_lock(&task.background_task_id).await;
        let _guard = lock.lock().await;
        let task = self
            .task_for_session(session)
            .map_err(|error| error.to_string())?;
        if !matches!(task.task_state.as_deref(), Some("running" | "starting")) {
            return Ok(0);
        }
        let mut state = parse_run_state(&task);
        let mut candidates: Vec<(String, PendingSteer)> = state
            .pending_steers
            .iter()
            .filter(|(id, pending)| {
                let send_id = pending.request["send_id"].as_str().unwrap_or(id);
                // A replaying steer is core's own next-turn admission, and a folded one
                // travels inside a replacement opening send; neither is an ended steer.
                !pending.replaying
                    && !state.folded_sends.contains_key(*id)
                    && !state.unknown_send_ids.contains(*id)
                    && !state.unknown_send_ids.contains(send_id)
                    && (settle_undelivered || !state.undelivered_send_reasons.contains_key(send_id))
            })
            .map(|(id, pending)| (id.clone(), pending.clone()))
            .collect();
        if candidates.is_empty() {
            return Ok(0);
        }
        candidates.sort_by_key(|(id, pending)| {
            (
                pending.sent_at_ms.unwrap_or(i64::MAX),
                state.steer_order.iter().position(|ordered| ordered == id),
            )
        });
        let mut settled = 0usize;
        let mut undelivered = Vec::new();
        for (effect_id, pending) in candidates {
            let send_id = pending.request["send_id"]
                .as_str()
                .unwrap_or(&effect_id)
                .to_owned();
            let recorded = state.send_by_id(&send_id).cloned();
            let root = recorded
                .as_ref()
                .and_then(|send| send.project_root.clone())
                .unwrap_or_else(|| task_project_root(&self.default_project_root, &task));
            let scope = recorded
                .as_ref()
                .and_then(|send| send.scope.clone())
                .or_else(|| state.session_send_scope.clone());
            let follow = if let Some(reason) = state.undelivered_send_reasons.get(&send_id) {
                LlmRunnerSendFollow::Reply(LlmRunnerSendReply::observed(
                    LlmRunnerSendResponse::NotDelivered {
                        reason: reason.clone(),
                    },
                ))
            } else {
                match crate::bus::broca_run_events::read_as(
                    "ended_steer",
                    self.consumer
                        .read_send_status_once(&root, session, scope.as_ref(), &send_id),
                )
                .await
                {
                    Ok(Some(follow)) => follow,
                    // Without send.status nothing can be asked without resending.
                    Ok(None) => {
                        return self.finish_ended_steer_follow(&task, state, settled, undelivered)
                    }
                    Err(error) => {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] ended-run steer follow send_id={send_id}: {error}"
                        );
                        continue;
                    }
                }
            };
            if let LlmRunnerSendFollow::Reply(LlmRunnerSendReply {
                response: LlmRunnerSendResponse::Finished { run_id, reason },
                delivered: None,
                ..
            }) = &follow
            {
                if reason == "error" {
                    // Admission failed without rendering a turn, so no delivery
                    // receipt can arrive. Retire the steer even after a failed
                    // run; folding it into a replacement would repeat a refusal.
                    let error = crate::bus::broca_run_events::read_as(
                        "ended_steer",
                        self.consumer
                            .send_run_error(&root, session, run_id, scope.as_ref()),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                    let Some(error) = error else {
                        continue;
                    };
                    let error = error.error;
                    record_send_refusal(&mut state, &send_id, error.to_string());
                    state.record_finished_send(&send_id, run_id.clone());
                    state.pending_steers.remove(&effect_id);
                    state.forget_queued_send(&send_id);
                    undelivered.push((effect_id, error.to_string()));
                    settled += 1;
                    continue;
                }
            }
            match ended_steer_fate(follow) {
                Some(EndedSteerFate::Delivered) => {
                    state.complete_folded_send(&effect_id);
                    state.pending_steers.remove(&effect_id);
                    state.forget_queued_send(&effect_id);
                    if !state.completed_steers.contains(&effect_id) {
                        state.completed_steers.push(effect_id.clone());
                    }
                    settled += 1;
                }
                Some(EndedSteerFate::Undelivered { reason }) => {
                    self.store
                        .record_owned_send_receipt(session, &send_id, false)
                        .map_err(|error| error.to_string())?;
                    if !settle_undelivered
                        && reason != cortexkit_role_llm_runner::send::REASON_HOST_REFUSED
                    {
                        state
                            .undelivered_send_reasons
                            .insert(send_id.clone(), reason);
                        state.forget_queued_send(&send_id);
                        self.update_run_state(&task.background_task_id, state.clone())
                            .map_err(|error| error.to_string())?;
                        continue;
                    }
                    state.pending_steers.remove(&effect_id);
                    state.forget_queued_send(&effect_id);
                    let text = send_prompt(&pending.request).unwrap_or_default();
                    if written_by_owner(&effect_id, &text) {
                        state.undelivered_owner_steers.push(notice_excerpt(&text));
                    } else {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] dropping undelivered steer task_id={} effect_id={effect_id} reason={reason}: its run ended before the worker saw it",
                            task.background_task_id
                        );
                    }
                    undelivered.push((effect_id, reason));
                    settled += 1;
                }
                None => {}
            }
        }
        self.finish_ended_steer_follow(&task, state, settled, undelivered)
    }

    fn finish_ended_steer_follow(
        &self,
        task: &ManagerTaskRecord,
        state: LlmRunnerRunState,
        settled: usize,
        undelivered: Vec<(String, String)>,
    ) -> Result<usize, String> {
        use prefrontal_core::effects::{store::EffectStore, types::IntentOutcome};
        if settled == 0 {
            return Ok(0);
        }
        // The run state is what completion reads, so it is written first; the
        // receipts of steers that never landed are then closed so nothing redrives them.
        self.update_run_state(&task.background_task_id, state)
            .map_err(|error| error.to_string())?;
        for (effect_id, reason) in undelivered {
            self.store
                .resolve_reconciled_intent(
                    &effect_id,
                    &IntentOutcome::Terminal {
                        error_code: Some(STEER_NOT_DELIVERED.into()),
                        error_json: Some(json!({ "reason": reason }).to_string()),
                    },
                    now_ms(),
                )
                .map_err(|error| error.to_string())?;
        }
        Ok(settled)
    }
}
