use super::*;

impl LlmRunnerStatusSnapshot {
    pub(super) fn merge_error_result(
        &mut self,
        result: LlmRunnerRunResult,
    ) -> Result<(), LlmRunnerConsumerError> {
        if self.run_id.as_deref() != Some(result.run_id.as_str()) {
            return Err(msg("Broca run.result returned another run's error"));
        }
        self.state = Some(result.state);
        self.error = result.error;
        self.reason = self.reason.take().or(result.reason);
        self.usage = self.usage.take().or(result.usage);
        Ok(())
    }
}

pub fn for_task(task: &ManagerTaskRecord) -> Option<EndedRun> {
    if !matches!(task.task_state.as_deref(), Some("running" | "starting"))
        || task.finalized_at.is_some()
    {
        return None;
    }
    parse_run_state(task).current_ended_run().cloned()
}

/// A durable idle clock: status polls and task-row updates must not renew it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EndedRun {
    pub run_id: String,
    pub state: String,
    pub since_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_since_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_reason: Option<String>,
}

impl EndedRun {
    pub fn activity(&self, now: i64) -> String {
        let minutes = now.saturating_sub(self.since_ms).max(0) / 60_000;
        let age = if minutes >= 60 {
            format!("{}h {}m", minutes / 60, minutes % 60)
        } else {
            format!("{minutes}m")
        };
        let held = self
            .hold_reason
            .as_deref()
            .map_or_else(String::new, |reason| format!(" and held: {reason}"));
        format!("idle {age}, run ended ({}){held}", self.state)
    }
}

impl LlmRunnerRunState {
    pub fn current_ended_run(&self) -> Option<&EndedRun> {
        self.ended_run.as_ref().filter(|ended| {
            self.status_run_id() == Some(ended.run_id.as_str()) && self.active_run_id.is_none()
        })
    }

    pub fn observe_ended_run(&mut self, snapshot: &LlmRunnerStatusSnapshot, now: i64) {
        let Some(run) = snapshot
            .run_id
            .as_deref()
            .filter(|run| self.status_run_id() == Some(*run))
        else {
            return;
        };
        if !run_state_has_ended(snapshot.state) {
            return;
        }
        let state = match snapshot.state {
            Some(LlmRunnerLineageRunState::Completed) => "completed",
            Some(LlmRunnerLineageRunState::Interrupted) => "interrupted",
            Some(LlmRunnerLineageRunState::Cancelled) => "cancelled",
            _ => "failed",
        };
        if self
            .ended_run
            .as_ref()
            .is_none_or(|ended| ended.run_id != run)
        {
            self.ended_run = Some(EndedRun {
                run_id: run.into(),
                state: state.into(),
                since_ms: now,
                held_since_ms: None,
                hold_reason: None,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ended_run_is_held_only_by_known_next_turn_work() {
        let mut state = LlmRunnerRunState::default();
        state
            .pending_steers
            .insert("old-steer".into(), PendingSteer::default());
        assert!(
            !state.holds_ended_run(),
            "an admission into the dead run cannot hold it"
        );
        state.pending_steers.get_mut("old-steer").unwrap().replaying = true;
        assert!(state.holds_ended_run(), "a next-turn replay owns delivery");
        state.unknown_send_ids.insert("old-steer".into());
        assert!(
            !state.holds_ended_run(),
            "uncertain sends must not hold indefinitely"
        );
        state.queued_send_ids.push("next-turn".into());
        assert!(state.holds_ended_run());
    }

    #[test]
    fn ended_run_clock_survives_polls_but_does_not_follow_a_new_run() {
        let mut state = LlmRunnerRunState {
            latest_run_id: Some("old".into()),
            ..Default::default()
        };
        let snapshot =
            decode_run_status_reply_for_test(json!({"state":"interrupted", "run_id":"old"}));
        state.observe_ended_run(&snapshot, 1_000);
        state.observe_ended_run(&snapshot, 900_000);
        assert_eq!(state.current_ended_run().unwrap().since_ms, 1_000);
        state.latest_run_id = Some("new".into());
        assert!(state.current_ended_run().is_none());
        state.observe_ended_run(&snapshot, 1_000_000);
        assert!(
            state.current_ended_run().is_none(),
            "late evidence cannot idle a replacement run"
        );
        let snapshot =
            decode_run_status_reply_for_test(json!({"state":"completed", "run_id":"new"}));
        state.observe_ended_run(&snapshot, 1_100_000);
        assert_eq!(state.current_ended_run().unwrap().since_ms, 1_100_000);
    }
}
