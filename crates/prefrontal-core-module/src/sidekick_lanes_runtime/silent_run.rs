use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Duration;
use tokio::time::Instant;

use super::{
    is_cancelled, now_ms, provider_retry, BrocaLanesBackend, BrocaSession, CanonicalMessage,
    CanonicalPart, LaneBackend, RouteChoice, StageError, CLEANUP_TIMEOUT,
};
use crate::llm_runner_consumer::{
    LlmRunnerCancelOutcome, LlmRunnerLineageRunState, LlmRunnerStatusSnapshot,
};
use crate::worker_liveness::stall_watchdog::visible_in_flight_tool;

/// A provider can go silent and still answer pings. The runner ends such a call only after half
/// an hour. Four minutes is enough: of 164,000 finished reader calls in one week, only one was
/// silent for longer, and moving that one to another model costs one repeated lookup.
const QUIET_LIMIT: Duration = Duration::from_secs(4 * 60);

#[derive(Default)]
pub(super) struct RunSilence {
    since: Option<Instant>,
    content_at_ms: Option<i64>,
    transcript_activity: Option<u64>,
    checked: bool,
}

impl RunSilence {
    pub(super) fn admitted(&mut self) {
        self.since = Some(Instant::now());
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        if self.checked {
            return None;
        }
        self.since
            .map(|since| since + QUIET_LIMIT)
            // After a failed read at the deadline, use the normal poll interval.
            // Otherwise a dead status endpoint would spin on the past deadline.
            .filter(|deadline| *deadline > Instant::now())
    }

    pub(super) fn observe(
        &mut self,
        status: &LlmRunnerStatusSnapshot,
        messages: &[CanonicalMessage],
    ) -> Option<Duration> {
        let current_turn = messages
            .iter()
            .rposition(|message| {
                message.role == "user" && !message.notice && !message.is_compaction
            })
            .map_or(messages, |index| &messages[index + 1..]);
        let wall_now = now_ms();
        if status.state != Some(LlmRunnerLineageRunState::Active)
            || status.runner_wait_at(wall_now)
            || provider_retry::retry_at(status)
                .is_some_and(|at| i128::from(at) > i128::from(wall_now))
            || visible_in_flight_tool(current_turn).is_some()
        {
            // Time spent in a reported wait does not count towards a quiet run.
            self.since = None;
            self.checked = false;
            return None;
        }

        let content_at = status
            .step
            .as_ref()
            .and_then(|step| step.last_content_at_ms);
        let activity = transcript_activity(current_turn);
        let moved = content_at > self.content_at_ms
            || activity.is_some() && activity != self.transcript_activity;
        self.content_at_ms = self.content_at_ms.max(content_at);
        self.transcript_activity = activity;
        let now = Instant::now();
        if moved {
            self.since = Some(now);
            self.checked = false;
        }
        let quiet = now - *self.since.get_or_insert(now);
        if quiet < QUIET_LIMIT || self.checked {
            return None;
        }
        self.checked = true;
        Some(quiet)
    }
}

// Some runners update streamed content in place without updating its message
// timestamp. Compare the model and tool parts, not the timestamp of the poll.
fn transcript_activity(messages: &[CanonicalMessage]) -> Option<u64> {
    let mut hash = DefaultHasher::new();
    let mut has_activity = false;
    for message in messages.iter().filter(|message| !message.is_compaction) {
        for part in &message.parts {
            match part {
                CanonicalPart::Text { text } | CanonicalPart::Reasoning { text }
                    if message.role == "assistant" && !text.is_empty() =>
                {
                    text.hash(&mut hash)
                }
                CanonicalPart::ToolCall {
                    name,
                    started_at,
                    call_id,
                    state,
                    ..
                } => (
                    name,
                    started_at,
                    call_id,
                    state.is_some_and(|s| s.is_finished()),
                )
                    .hash(&mut hash),
                CanonicalPart::ToolResult { call_id, .. } => call_id.hash(&mut hash),
                _ => continue,
            }
            has_activity = true;
            std::mem::discriminant(part).hash(&mut hash);
            (message.created_at, &message.message_id).hash(&mut hash);
        }
    }
    has_activity.then(|| hash.finish())
}

pub(super) fn rerouted(quiet: Duration) -> StageError {
    StageError {
        code: "silent_run".into(),
        message: "No model or tool activity for four minutes, so the task moved to another model."
            .into(),
        detail: Some(serde_json::json!({"silent_for_ms": quiet.as_millis() as u64})),
        transient: None,
    }
}

impl BrocaSession {
    pub(super) async fn try_silent_reroute(
        &self,
        run: &str,
        quiet: Duration,
    ) -> Option<RouteChoice> {
        let replacement = self.reserve_and_move_silent_run(run, quiet).await;
        tracing::info!(
            request_id = self.shared.request_id,
            task = self.slot.task,
            lane = self.slot.lane.as_str(),
            group = ?self.slot.group,
            route = self.model.route_key(),
            silent_for_ms = quiet.as_millis() as u64,
            replacement = replacement.as_ref().map(|route| route.model.route_key()),
            retry_started = replacement.is_some(),
            "sidekick silent run",
        );
        replacement
    }

    async fn reserve_and_move_silent_run(&self, run: &str, quiet: Duration) -> Option<RouteChoice> {
        if is_cancelled(&self.shared.cancellation) || self.has_submitted() {
            return None;
        }
        let mut exclusions = self.route_exclusions.clone();
        for key in self.journal.route.exclusion_keys() {
            if !exclusions.contains(&key) {
                exclusions.push(key);
            }
        }
        let backend = BrocaLanesBackend {
            shared: self.shared.clone(),
            routing_root: self.routing_root.clone(),
        };
        // Silence alone must not end a task. Keep the current run if routing
        // cannot offer a distinct replacement or the runner does not stop it.
        let choice = backend
            .select_route(self.slot, exclusions.clone())
            .await
            .ok()?;
        let mut unused = rerouted(quiet);
        unused.code = "silent_run_replacement_unused".into();
        unused.message =
            "The silent task didn't move to the reserved model, so it carries on where it was."
                .into();
        let mut reserved = provider_retry::ReservedRoute {
            backend,
            choice: Some(choice),
            unused,
        };
        let choice = reserved.choice.as_ref()?;
        if choice
            .exclusion_keys()
            .iter()
            .any(|key| exclusions.contains(key))
            || (choice.model.provider == self.model.provider
                && choice.model.model == self.model.model)
            || is_cancelled(&self.shared.cancellation)
            || self.has_submitted()
        {
            return None;
        }
        let cancelled = self
            .shared
            .wait(
                "turn_abort_timeout",
                &self.session_id,
                CLEANUP_TIMEOUT,
                self.consumer.cancel(&self.root, &self.session_id, run),
            )
            .await;
        // An already ended run may have an answer to harvest.
        if !matches!(cancelled, Ok(Ok(LlmRunnerCancelOutcome::Stopped))) || self.has_submitted() {
            return None;
        }
        reserved.choice.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_result_cut_v1_counts_as_transcript_activity() {
        for bytes in [
            include_bytes!("../../../../test-vectors/broca-reader-checks/tool-result-cut-v1/cut-on.entries.json").as_slice(),
            include_bytes!("../../../../test-vectors/broca-reader-checks/tool-result-cut-v1/cut-off.entries.json").as_slice(),
        ] {
            let body = crate::llm_runner_consumer::parse_envelope("session.read", bytes).unwrap();
            let page = crate::llm_runner_consumer::contract_read_reply(body).unwrap();
            let messages = crate::llm_runner_consumer::read_snapshot_from_page(page).messages;
            let before = transcript_activity(&messages[..2]);
            let after = transcript_activity(&messages[..3]);
            assert!(before.is_some());
            assert_ne!(before, after, "the result adds activity before the final reply");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reasoning_updates_the_silence_clock_without_a_new_message() {
        let status = LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Active),
            ..Default::default()
        };
        let mut messages = [CanonicalMessage {
            role: "assistant".into(),
            notice: false,
            parts: vec![CanonicalPart::Reasoning { text: "a".into() }],
            created_at: 1,
            completed_at: None,
            seq: None,
            message_id: Some("message".into()),
            is_compaction: false,
            error: None,
        }];
        let mut silence = RunSilence::default();
        assert_eq!(silence.observe(&status, &messages), None);
        tokio::time::advance(QUIET_LIMIT - Duration::from_secs(1)).await;
        messages[0].parts[0] = CanonicalPart::Reasoning { text: "ab".into() };
        assert_eq!(silence.observe(&status, &messages), None);
        tokio::time::advance(QUIET_LIMIT - Duration::from_secs(1)).await;
        assert_eq!(silence.observe(&status, &messages), None);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(silence.observe(&status, &messages), Some(QUIET_LIMIT));
        tokio::time::advance(QUIET_LIMIT).await;
        assert_eq!(silence.observe(&status, &messages), None);
        messages[0].parts[0] = CanonicalPart::Reasoning { text: "abc".into() };
        assert_eq!(silence.observe(&status, &messages), None);
        tokio::time::advance(QUIET_LIMIT).await;
        assert_eq!(silence.observe(&status, &messages), Some(QUIET_LIMIT));
    }
}
