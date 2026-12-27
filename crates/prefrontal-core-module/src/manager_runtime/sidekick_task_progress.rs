use super::ManagerRuntime;
use crate::llm_runner_consumer::{
    read_page_to_canonical_at, LlmRunnerLineageRunState, LlmRunnerPauseReason, LlmRunnerReadPage,
    LlmRunnerReadSnapshot, LlmRunnerStatusSnapshot,
};
#[cfg(test)]
use crate::sidekick_task_progress::render;
use crate::sidekick_task_progress::POSSIBLY_STALLED_AFTER_MS;
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use prefrontal_core_store::{
    awaited_work::sidekick::ItemState,
    owned_execution_stall::Movement,
    sidekick_progress::{
        SidekickPause, SidekickProgressAttempt, SidekickReroute, SidekickSessionIdentity,
        SidekickSessionProgress,
    },
};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(super) fn read_snapshot(page: LlmRunnerReadPage) -> LlmRunnerReadSnapshot {
    let lineage_state = page.lineage_state.clone();
    // A repeat read of an untimed transcript entry is not new activity.
    let messages = read_page_to_canonical_at(page, &lineage_state, 0);
    LlmRunnerReadSnapshot {
        messages,
        lineage_state,
    }
}

fn last_movement(
    messages: &[CanonicalMessage],
    status: &LlmRunnerStatusSnapshot,
) -> Option<Movement> {
    let mut latest = status
        .step
        .as_ref()
        .and_then(|step| step.last_content_at_ms)
        .map(|at| (at, 0, "runner_progress"));
    for message in messages.iter().filter(|message| !message.is_compaction) {
        for part in &message.parts {
            let candidate = match part {
                CanonicalPart::Text { text } | CanonicalPart::Reasoning { text }
                    if message.role == "assistant" && !text.is_empty() =>
                {
                    Some((message.created_at, 0, "runner_progress"))
                }
                CanonicalPart::ToolCall { started_at, .. } => {
                    started_at.map(|at| (at, 1, "tool_call"))
                }
                CanonicalPart::ToolResult { .. } if message.role == "tool" => {
                    Some((message.created_at, 2, "tool_result"))
                }
                _ => None,
            };
            latest = latest.max(candidate.filter(|&(at, _, _)| at > 0));
        }
    }
    latest.map(|(at_ms, _, kind)| Movement {
        at_ms,
        kind: kind.into(),
    })
}

pub(super) fn observation(
    messages: &[CanonicalMessage],
    complete: bool,
    status: &LlmRunnerStatusSnapshot,
) -> SidekickSessionProgress {
    let assistants: Vec<_> = messages
        .iter()
        .filter(|message| message.role == "assistant" && !message.is_compaction)
        .collect();
    let last_tool = assistants.iter().rev().find_map(|message| {
        message.parts.iter().rev().find_map(|part| match part {
            CanonicalPart::ToolCall {
                name, started_at, ..
            } => Some((name.clone(), *started_at)),
            _ => None,
        })
    });
    let pause = if status.state == Some(LlmRunnerLineageRunState::Paused) {
        let awaits = status.awaits.as_ref();
        status
            .reason
            .as_deref()
            .or_else(|| awaits.and_then(|wait| wait.reason.as_deref()))
            .or_else(|| {
                status.pause_reason.as_ref().map(|reason| match reason {
                    LlmRunnerPauseReason::AuthRequired => "auth_required",
                    LlmRunnerPauseReason::Restart => "restart",
                    LlmRunnerPauseReason::AccountLimit => "account_limit",
                    LlmRunnerPauseReason::SpendLimit => "spend_limit",
                    LlmRunnerPauseReason::Other(reason) => reason.as_str(),
                })
            })
            .filter(|reason| !reason.is_empty())
            .map(|reason| SidekickPause {
                reason: reason.to_owned(),
                awaits: awaits.map(|wait| json!(wait)),
            })
    } else {
        None
    };
    SidekickSessionProgress {
        steps_finished: complete.then(|| {
            assistants
                .iter()
                .filter(|m| m.completed_at.is_some())
                .count()
        }),
        last_tool: last_tool.as_ref().map(|(name, _)| name.clone()),
        last_tool_at_ms: last_tool.and_then(|(_, at)| at),
        last_movement: last_movement(messages, status),
        silent_since_ms: status
            .step
            .as_ref()
            .filter(|_| status.state == Some(LlmRunnerLineageRunState::Active))
            .map(|step| {
                step.last_content_at_ms
                    .unwrap_or(step.attempt_started_at_ms)
                    .max(step.attempt_started_at_ms)
            }),
        pause,
        provider_retry_reroute: None,
    }
}

pub(super) fn record(
    manager: &ManagerRuntime,
    request: &str,
    session: &str,
    messages: &[CanonicalMessage],
    complete: bool,
    status: &LlmRunnerStatusSnapshot,
    reroute: Option<SidekickReroute>,
) -> (Option<usize>, Option<i64>) {
    let mut progress = observation(messages, complete, status);
    if reroute.is_some() {
        progress.silent_since_ms = None;
        progress.pause = None;
        progress.provider_retry_reroute = reroute;
    }
    let attempt = status
        .step
        .as_ref()
        .filter(|_| progress.silent_since_ms.is_some())
        .map(|step| SidekickProgressAttempt {
            run_id: status.run_id.clone(),
            step_id: step.step_id,
            attempt: step.attempt,
            started_at_ms: step.attempt_started_at_ms,
        });
    if let Err(error) = manager
        .store
        .save_sidekick_session_progress(request, session, &progress, attempt)
    {
        eprintln!("[sidekick] progress persistence: {error}");
    }
    (
        progress.steps_finished,
        progress.last_movement.map(|movement| movement.at_ms),
    )
}

pub(super) fn record_send_wait(
    manager: &ManagerRuntime,
    request: &str,
    session: &str,
    wait: Option<&crate::llm_runner_consumer::RunnerSendWait>,
) {
    let progress = SidekickSessionProgress {
        pause: wait.map(|wait| SidekickPause {
            reason: "send_awaits_runner".into(),
            awaits: Some(json!(wait)),
        }),
        ..Default::default()
    };
    if let Err(error) = manager
        .store
        .save_sidekick_session_progress(request, session, &progress, None)
    {
        eprintln!("[sidekick] send wait progress persistence: {error}");
    }
}

/// The runner refused a session's send before starting a run, and the lane
/// sends again at `retry_at_ms`. Record that as the session's pause, so the
/// task's progress and a stall notice say it waits for a model slot. A later
/// observation of the resent turn's run replaces it.
pub(super) fn record_admission_wait(
    manager: &ManagerRuntime,
    request: &str,
    session: &str,
    retry_at_ms: i64,
    reason: &str,
) {
    let mut awaits = json!({ "next_ms": retry_at_ms });
    awaits[ADMISSION_WAIT_KEY] = json!(true);
    let progress = SidekickSessionProgress {
        pause: Some(SidekickPause {
            reason: reason.to_owned(),
            awaits: Some(awaits),
        }),
        ..Default::default()
    };
    if let Err(error) = manager
        .store
        .save_sidekick_session_progress(request, session, &progress, None)
    {
        eprintln!("[sidekick] admission wait progress persistence: {error}");
    }
}

/// Marks a session pause that is the lane's own wait after an admission
/// refusal, not a pause the runner reported.
const ADMISSION_WAIT_KEY: &str = "admission_wait";

#[derive(Default)]
struct Task {
    state: Option<&'static str>,
    steps: usize,
    steps_known: bool,
    last_tool: Option<String>,
    last_tool_at_ms: Option<i64>,
    silent_since_ms: Option<i64>,
    sessions: Vec<SidekickSessionIdentity>,
    kept_answer: Option<String>,
    provider_retry_reroutes: Vec<SidekickReroute>,
    runner_send_wait: Option<crate::llm_runner_consumer::RunnerSendWait>,
    unfinished_sessions: usize,
    spending_wait_sessions: usize,
    spending_wait: Option<crate::llm_runner_consumer::SpendingWait>,
    /// The latest admission wait among the task's unfinished sessions: when
    /// the next send goes, and routing's reason for the refusal.
    model_slot_wait: Option<(i64, String)>,
}

impl ManagerRuntime {
    pub(crate) fn sidekick_task_progress(
        &self,
        request: &str,
        state: ItemState,
        now: i64,
    ) -> Result<Value, prefrontal_core_store::CoreStoreError> {
        Ok(self.sidekick_task_details(request, state, now, false)?.0)
    }

    pub(crate) fn sidekick_task_details(
        &self,
        request: &str,
        state: ItemState,
        now: i64,
        show: bool,
    ) -> Result<(Value, Option<String>), prefrontal_core_store::CoreStoreError> {
        let (count, sessions) = if show && matches!(state, ItemState::Open | ItemState::Cancelled) {
            self.store
                .sidekick_progress_sessions_with_answers(request)?
        } else {
            self.store.sidekick_progress_sessions(request)?
        };
        let mut tasks: BTreeMap<u32, Task> = (1..=count as u32)
            .map(|position| {
                (
                    position,
                    Task {
                        steps_known: true,
                        ..Default::default()
                    },
                )
            })
            .collect();
        for session in sessions {
            let task = tasks.entry(session.task_position).or_insert_with(|| Task {
                steps_known: true,
                ..Default::default()
            });
            if show {
                task.sessions.push(session.identity);
            }
            match session.answered {
                Some(true) => {
                    task.state = Some("answered");
                    if let Some(text) = session.kept_answer {
                        let heading = crate::sidekick::lanes::task_section_heading(
                            session.task_position as usize,
                            session.lane.unwrap_or("sidekick"),
                        );
                        task.kept_answer =
                            Some(format!("{heading}{}", text.trim_end_matches(['\r', '\n'])));
                    }
                }
                Some(false) if state != ItemState::Cancelled => {
                    task.state = Some("failed");
                }
                _ => {}
            }
            if session.answered.is_none() {
                task.unfinished_sessions += 1;
            }
            if let Some(progress) = session.progress {
                if session.answered.is_none() {
                    if let Some(wait) = progress.pause.as_ref().and_then(|pause| {
                        crate::llm_runner_consumer::SpendingWait::from_reason(&pause.reason)
                    }) {
                        task.spending_wait_sessions += 1;
                        task.spending_wait.get_or_insert(wait);
                    }
                    if let Some(wait) = progress
                        .pause
                        .as_ref()
                        .filter(|pause| pause.reason == "send_awaits_runner")
                        .and_then(|pause| {
                            serde_json::from_value::<crate::llm_runner_consumer::RunnerSendWait>(
                                pause.awaits.clone()?,
                            )
                            .ok()
                        })
                        .filter(|wait| wait.is_spending_wait() || now < wait.expires_at_ms())
                    {
                        if task
                            .runner_send_wait
                            .as_ref()
                            .is_none_or(|old| wait.deadline_ms < old.deadline_ms)
                        {
                            task.runner_send_wait = Some(wait);
                        }
                    }
                    if let Some((next_ms, reason)) = progress
                        .pause
                        .as_ref()
                        .filter(|pause| {
                            pause
                                .awaits
                                .as_ref()
                                .is_some_and(|awaits| awaits[ADMISSION_WAIT_KEY] == true)
                        })
                        .and_then(|pause| {
                            Some((
                                pause.awaits.as_ref()?["next_ms"].as_i64()?,
                                pause.reason.clone(),
                            ))
                        })
                    {
                        if task
                            .model_slot_wait
                            .as_ref()
                            .is_none_or(|(old, _)| next_ms > *old)
                        {
                            task.model_slot_wait = Some((next_ms, reason));
                        }
                    }
                }
                task.provider_retry_reroutes
                    .extend(progress.provider_retry_reroute);
                task.steps += progress.steps_finished.unwrap_or(0);
                task.steps_known &= progress.steps_finished.is_some();
                if progress.last_tool.is_some()
                    && (task.last_tool.is_none()
                        || progress.last_tool_at_ms >= task.last_tool_at_ms)
                {
                    task.last_tool = progress.last_tool;
                    task.last_tool_at_ms = progress.last_tool_at_ms;
                }
                // A review task can have several live group sessions; expose the
                // longest silence rather than hiding it behind a busy sibling.
                if let Some(at) = progress.silent_since_ms {
                    task.silent_since_ms = Some(task.silent_since_ms.map_or(at, |old| old.min(at)));
                }
            } else {
                task.steps_known = false;
            }
        }
        let fallback = match state {
            ItemState::Open => "running",
            ItemState::Done => "answered",
            ItemState::Cancelled => "cancelled",
            _ => "failed",
        };
        let mut kept = Vec::new();
        let progress = Value::Array(tasks.into_iter().map(|(position, task)| {
            if let Some(answer) = task.kept_answer {
                kept.push(answer);
            }
            let run_wait = task.spending_wait.filter(|_| state == ItemState::Open);
            let state = task.state.unwrap_or(if run_wait.is_some() && task.spending_wait_sessions == task.unfinished_sessions {
                "paused"
            } else {
                fallback
            });
            let silent_for_ms = (state == "running").then_some(task.silent_since_ms).flatten()
                .map(|at| now.saturating_sub(at).max(0));
            let mut facts = json!({
                "task": position, "state": state,
                "steps_finished": task.steps_known.then_some(task.steps),
                "last_tool": task.last_tool, "last_tool_at_ms": task.last_tool_at_ms,
                "silent_for_ms": silent_for_ms,
                "possibly_stalled": silent_for_ms.is_some_and(|ms| ms > POSSIBLY_STALLED_AFTER_MS),
            });
            if show && !task.sessions.is_empty() {
                facts["sessions"] = json!(task.sessions);
            }
            if !task.provider_retry_reroutes.is_empty() {
                facts["provider_retry_reroutes"] = json!(task.provider_retry_reroutes);
            }
            if let Some(wait) = task.runner_send_wait.filter(|wait| !wait.is_sleep()) {
                facts["runner_send_wait"] = json!(wait.progress());
            }
            let send_wait = task.model_slot_wait.as_ref().and_then(|(_, reason)| {
                crate::llm_runner_consumer::SpendingWait::from_code(reason)
            });
            if let Some(wait) = run_wait.or(send_wait) {
                facts["spend_check_wait"] = json!(crate::llm_runner_consumer::spending_wait_pause_label(wait));
            }
            if let Some((next_ms, reason)) = task.model_slot_wait.filter(|_| state == "running" && send_wait.is_none()) {
                facts["model_slot_wait"] = json!({"reason": reason, "next_ms": next_ms});
            }
            facts
        }).collect());
        Ok((progress, (!kept.is_empty()).then(|| kept.join("\n\n"))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm_runner_consumer::LlmRunnerStepStatus;

    fn active(last_content_at_ms: Option<i64>) -> LlmRunnerStatusSnapshot {
        LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Active),
            step: Some(LlmRunnerStepStatus {
                attempt: 1,
                attempt_started_at_ms: 200,
                started_at_ms: 200,
                step_id: 2,
                last_content_at_ms,
                max_content_gap_ms: None,
                max_content_gap_ended_at_ms: None,
            }),
            ..Default::default()
        }
    }

    fn messages() -> Vec<CanonicalMessage> {
        serde_json::from_value(json!([
            {"role":"assistant","parts":[
                {"kind":"tool_call","name":"search","started_at":150},
                {"kind":"tool_call","name":"read","started_at":160}
            ],"createdAt":100,"completedAt":170},
            {"role":"assistant","parts":[{"kind":"reasoning","text":"working"}],"createdAt":200}
        ]))
        .unwrap()
    }

    fn fixture() -> std::sync::Arc<ManagerRuntime> {
        let runtime = super::super::tests::runtime();
        runtime
            .store
            .record_agent_sidekick_request(
                "sk_progress",
                "agent_progress",
                "progress",
                None,
                r#"[{"map":"one"},{"explore":"two"}]"#,
                1,
            )
            .unwrap();
        runtime
            .store
            .bind_agent_sidekick_task_session("sk_progress", 1, "session-one", "null")
            .unwrap();
        runtime
            .store
            .bind_agent_sidekick_task_session("sk_progress", 2, "session-two", "null")
            .unwrap();
        runtime
            .store
            .register_inbox_test_head("agent_progress", "pi", "caller")
            .unwrap();
        runtime
            .store
            .register_head_session_scope("agent_progress", 1)
            .unwrap();
        crate::sidekick_test_fixtures::seed_sidekick_item(
            &runtime.store,
            "sk_progress",
            "caller",
            1,
        );
        runtime
    }

    #[test]
    fn host_retry_waits_do_not_record_sidekick_pauses_or_silence() {
        use crate::llm_runner_consumer::run_awaits_tests::host_retry_waits::{envelope, CAPTURES};
        use crate::llm_runner_consumer::{
            parse_envelope, status_snapshot_from_envelope, OP_RUN_STATUS,
        };

        for capture in &CAPTURES {
            let status = status_snapshot_from_envelope(
                parse_envelope(OP_RUN_STATUS, &envelope(capture.status)).unwrap(),
            );
            let progress = observation(&[], true, &status);
            assert!(
                progress.pause.is_none(),
                "{}: active retry is not a Sidekick pause",
                capture.host
            );
            assert!(
                progress.silent_since_ms.is_none(),
                "{}: no in-flight step to flag as stalled",
                capture.host
            );
        }
    }

    #[test]
    fn spending_wait_pauses_sidekick_progress_without_a_stall_warning() {
        use crate::llm_runner_consumer::{status_snapshot_from_envelope, LlmRunnerLineageRunState};
        for (reason, deadline) in [("spend_check", None), ("spending_unsettled", Some(30_123))] {
            let runtime = fixture();
            let snapshot = status_snapshot_from_envelope(
                serde_json::from_value(json!({"state":"paused", "reason":reason,
            "awaits":{"party":"runner", "reason":reason, "since_ms":123, "deadline_ms":deadline}}))
                .unwrap(),
            );
            assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Paused));
            record(
                &runtime,
                "sk_progress",
                "session-one",
                &[],
                true,
                &snapshot,
                None,
            );
            let progress = runtime
                .sidekick_task_progress("sk_progress", ItemState::Open, 1_000_000)
                .unwrap();
            assert_eq!(progress[0]["state"], "paused");
            assert_eq!(progress[0]["possibly_stalled"], false);
            assert!(progress[0]["spend_check_wait"].is_string());
            assert_eq!(progress[1]["state"], "running");
        }
    }

    #[test]
    fn paused_sidekick_progress_keeps_only_the_current_typed_wait() {
        let runtime = fixture();
        let status: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/thalamus-routing-capacity-v1/run.status.paused.json"
        ))
        .unwrap();
        let snapshot = crate::llm_runner_consumer::status_snapshot_from_advertised_envelope(
            serde_json::from_value(status.clone()).unwrap(),
            false,
        );
        record(
            &runtime,
            "sk_progress",
            "session-one",
            &[],
            false,
            &snapshot,
            None,
        );
        let pauses = runtime.store.sidekick_pauses("sk_progress").unwrap();
        assert_eq!(pauses.len(), 1);
        assert_eq!(pauses[0]["reason"], "concurrency_full");
        assert_eq!(pauses[0]["awaits"]["next_ms"], status["awaits"]["next_ms"]);

        record(
            &runtime,
            "sk_progress",
            "session-one",
            &[],
            false,
            &active(Some(400)),
            None,
        );
        assert!(runtime
            .store
            .sidekick_pauses("sk_progress")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn running_task_exposes_finished_steps_last_tool_and_silence_in_work_show_and_wait() {
        let runtime = fixture();
        record(
            &runtime,
            "sk_progress",
            "session-one",
            &messages(),
            true,
            &active(Some(400)),
            None,
        );
        let tasks = runtime
            .sidekick_task_progress("sk_progress", ItemState::Open, 500)
            .unwrap();
        assert_eq!(
            tasks[0],
            json!({"task":1,"state":"running","steps_finished":1,
            "last_tool":"read","last_tool_at_ms":160,"silent_for_ms":100,"possibly_stalled":false})
        );
        assert_eq!(tasks[1]["state"], "running");
        assert_eq!(tasks[1]["steps_finished"], Value::Null);
        for show in [false, true] {
            let visible = runtime
                .sidekick_result_status("sk_progress", "sk_progress", Some("caller"), show)
                .unwrap();
            assert_eq!(visible["task"]["researchTasks"][0]["last_tool"], "read");
            let rendered = crate::work_output_render::render_wait(&json!({
                "task_ids":["sk_progress"], "visible":[visible], "timeout_ms":0,
                "wait_started_at_ms":500, "now_ms":500,
            }))
            .unwrap();
            let text = rendered["rendered_text"].as_str().unwrap();
            // Until it reports progress, task 2 is visible only in show, which lists its session.
            assert_eq!(
                text.lines()
                    .filter(|line| line.starts_with("Task "))
                    .count(),
                if show { 2 } else { 1 },
                "{text}"
            );
            assert!(
                text.contains("Task 1: running, 1 step done, last tool read, no output for"),
                "{text}"
            );
        }
    }

    #[test]
    fn sidekick_records_timed_output_calls_and_results_without_replaying_old_activity() {
        let runtime = fixture();
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
            "history_version": 1, "incarnation": "progress-record", "lineage_state": {},
            "messages": [
                {"ordinal":1,"mid":"m1","created_at_ms":100,"completed_at_ms":150,
                 "message":{"role":"assistant","content":[{"type":"tool_call","name":"read","call_id":"c1","input":{}}]}},
                {"ordinal":2,"mid":"m2","created_at_ms":190,
                 "message":{"role":"tool","content":[{"type":"tool_result","call_id":"c1","content":"data"}]}},
                {"ordinal":3,"mid":"m3",
                 "message":{"role":"tool","content":[{"type":"tool_result","call_id":"c1","content":"untimed"}]}}
            ]
        })).unwrap();
        let read = read_snapshot(page);
        let progress = |messages: &[CanonicalMessage], status: &LlmRunnerStatusSnapshot| {
            record(
                &runtime,
                "sk_progress",
                "session-two",
                messages,
                false,
                status,
                None,
            );
            let (_, sessions) = runtime
                .store
                .sidekick_progress_sessions("sk_progress")
                .unwrap();
            let session = sessions
                .into_iter()
                .find(|session| session.task_position == 2)
                .unwrap();
            session.progress.unwrap().last_movement.unwrap()
        };
        let expect = |at_ms, kind: &str| Movement {
            at_ms,
            kind: kind.into(),
        };
        let no_step = LlmRunnerStatusSnapshot::default();
        assert_eq!(
            progress(&read.messages[..1], &no_step),
            expect(150, "tool_call")
        );
        assert_eq!(
            progress(&read.messages, &no_step),
            expect(190, "tool_result")
        );
        assert_eq!(
            progress(&read.messages[2..], &no_step),
            expect(190, "tool_result")
        );
        assert_eq!(
            progress(&[], &active(Some(250))),
            expect(250, "runner_progress")
        );
        runtime
            .store
            .clear_sidekick_session_step("sk_progress", "session-two")
            .unwrap();
        assert_eq!(progress(&[], &no_step), expect(250, "runner_progress"));
    }

    #[test]
    fn tool_result_cut_v1_is_sidekick_progress_even_before_the_final_reply() {
        for bytes in [
            include_bytes!("../../../../test-vectors/broca-reader-checks/tool-result-cut-v1/cut-on.entries.json").as_slice(),
            include_bytes!("../../../../test-vectors/broca-reader-checks/tool-result-cut-v1/cut-off.entries.json").as_slice(),
        ] {
            let body = crate::llm_runner_consumer::parse_envelope("session.read", bytes).unwrap();
            let page = crate::llm_runner_consumer::contract_read_reply(body).unwrap();
            let snapshot = read_snapshot(page);
            let messages = &snapshot.messages;
            let status = LlmRunnerStatusSnapshot::default();
            assert_eq!(last_movement(&messages[..2], &status).unwrap().kind, "tool_call");
            let progress = observation(&messages[..3], false, &status);
            assert_eq!(progress.last_tool.as_deref(), Some("work"));
            assert_eq!(progress.last_movement.unwrap(), Movement {
                at_ms: messages[2].created_at,
                kind: "tool_result".into(),
            });
        }
    }

    #[test]
    fn silence_warning_uses_content_or_attempt_start_and_is_display_only() {
        let runtime = fixture();
        record(
            &runtime,
            "sk_progress",
            "session-one",
            &messages(),
            true,
            &active(None),
            None,
        );
        let at_boundary = runtime
            .sidekick_task_progress("sk_progress", ItemState::Open, 600_200)
            .unwrap();
        assert_eq!(at_boundary[0]["silent_for_ms"], 600_000);
        assert_eq!(at_boundary[0]["possibly_stalled"], false);
        let stalled = runtime
            .sidekick_task_progress("sk_progress", ItemState::Open, 600_201)
            .unwrap();
        assert_eq!(stalled[0]["possibly_stalled"], true);
        assert!(render(&stalled)
            .contains("It may have stalled: a healthy model rarely goes 10m without output."));
        assert_eq!(
            crate::sidekick_test_fixtures::owned_sidekick_item(
                &runtime.store,
                "sk_progress",
                "caller"
            )
            .state,
            ItemState::Open
        );
        record(
            &runtime,
            "sk_progress",
            "session-one",
            &messages(),
            true,
            &active(Some(600_200)),
            None,
        );
        let moving = runtime
            .sidekick_task_progress("sk_progress", ItemState::Open, 600_201)
            .unwrap();
        assert_eq!(moving[0]["silent_for_ms"], 1);
        assert_eq!(moving[0]["possibly_stalled"], false);
        runtime
            .store
            .clear_sidekick_session_step("sk_progress", "session-one")
            .unwrap();
        let finished_step = runtime
            .sidekick_task_progress("sk_progress", ItemState::Open, 1_500_000)
            .unwrap();
        assert_eq!(finished_step[0]["silent_for_ms"], Value::Null);
    }

    #[test]
    fn answered_task_stays_answered_while_sibling_runs_or_request_is_cancelled() {
        let runtime = fixture();
        record(
            &runtime,
            "sk_progress",
            "session-one",
            &messages(),
            true,
            &active(None),
            None,
        );
        runtime
            .store
            .record_sidekick_lane_answer(
                "sk_progress",
                1,
                r#"{"text":"answer","answered":true,"timed_out":false}"#,
            )
            .unwrap();
        let tasks = runtime
            .sidekick_task_progress("sk_progress", ItemState::Open, 900_000)
            .unwrap();
        assert_eq!(tasks[0]["state"], "answered");
        assert_eq!(tasks[0]["silent_for_ms"], Value::Null);
        assert_eq!(tasks[0]["possibly_stalled"], false);
        assert_eq!(tasks[1]["state"], "running");
        assert!(
            render(&tasks).starts_with("Task 1: answered"),
            "{}",
            render(&tasks)
        );
        let cancelled = runtime
            .sidekick_task_progress("sk_progress", ItemState::Cancelled, 900_000)
            .unwrap();
        assert_eq!(cancelled[0]["state"], "answered");
        assert_eq!(cancelled[1]["state"], "cancelled");
        runtime
            .store
            .record_sidekick_lane_answer(
                "sk_progress",
                2,
                r#"{"text":"failed","answered":false,"timed_out":false}"#,
            )
            .unwrap();
        let failed = runtime
            .sidekick_task_progress("sk_progress", ItemState::Open, 900_000)
            .unwrap();
        assert_eq!(failed[1]["state"], "failed");
    }

    #[test]
    fn work_show_gives_the_answers_that_are_there_while_other_tasks_run() {
        let runtime = fixture();
        let read = |show: bool| {
            let visible = runtime
                .sidekick_result_status("sk_progress", "sk_progress", Some("caller"), show)
                .unwrap();
            let task = visible["task"].clone();
            let text = crate::work_output_render::render_wait(
                &json!({"task_ids":["sk_progress"],"visible":[visible],"timeout_ms":0,
                    "wait_started_at_ms":100,"now_ms":100}),
            )
            .unwrap()["rendered_text"]
                .as_str()
                .unwrap()
                .to_owned();
            (task, text)
        };
        let (task, text) = read(true);
        assert_eq!(task["researchResult"], Value::Null);
        assert!(!text.contains("Answered so far"), "{text}");

        runtime
            .store
            .record_sidekick_lane_answer(
                "sk_progress",
                1,
                r#"{"text":"result of task one","answered":true,"timed_out":false}"#,
            )
            .unwrap();
        let (task, text) = read(true);
        assert_eq!(task["status"], "running");
        assert_eq!(task["researchResultPath"], Value::Null);
        assert!(text.contains("SIDEKICK still running"), "{text}");
        assert!(
            text.ends_with(
                "\n\nAnswered so far:\n## 1. map\n\nresult of task one\n\nremaining: sk_progress"
            ),
            "{text}"
        );
        let (task, text) = read(false);
        assert_eq!(task["researchResult"], Value::Null);
        assert!(!text.contains("result of task one"), "{text}");
        assert!(
            text.ends_with(
                "Read the answers that are already there with work(action=\"show\", id=\"sk_progress\").\n\nremaining: sk_progress"
            ),
            "{text}"
        );
    }

    #[test]
    fn work_show_keeps_sidekick_answers_after_cancelling_other_tasks() {
        let runtime = fixture();
        runtime
            .store
            .record_sidekick_lane_answer(
                "sk_progress",
                1,
                r#"{"text":"kept result from task one","answered":true,"timed_out":false}"#,
            )
            .unwrap();
        let cancelled = runtime
            .cancel_detached_sidekick("sk_progress", "sk_progress", Some("caller"))
            .unwrap();
        assert_eq!(cancelled["state"], "cancelled");
        runtime
            .store
            .record_sidekick_lane_answer(
                "sk_progress",
                2,
                r#"{"text":"raced with cancellation","answered":true,"timed_out":false}"#,
            )
            .unwrap();
        assert!(runtime
            .store
            .sidekick_lane_answer("sk_progress", 2)
            .unwrap()
            .is_none());
        let shown = runtime
            .sidekick_result_status("sk_progress", "sk_progress", Some("caller"), true)
            .unwrap();
        assert_eq!(shown["task"]["researchTasks"][0]["state"], "answered");
        assert_eq!(shown["task"]["researchTasks"][1]["state"], "cancelled");
        assert_eq!(
            shown["task"]["researchResult"],
            "## 1. map\n\nkept result from task one"
        );
        assert_eq!(shown["task"]["researchResultPath"], Value::Null);
    }

    #[test]
    fn work_show_lists_runner_and_route_for_each_sidekick_session() {
        let runtime = fixture();
        for (session, route, module, harness) in [
            ("session-one", "fake/one", "broca", "broca"),
            ("session-retry", "fake/two", "thalamus-harness", "opencode2"),
        ] {
            runtime
                .store
                .bind_agent_sidekick_task_session(
                    "sk_progress",
                    1,
                    session,
                    &json!({"routeKey":route, "runner":{"module":module,"harness":harness}})
                        .to_string(),
                )
                .unwrap();
        }
        let shown = runtime
            .sidekick_result_status("sk_progress", "sk_progress", Some("caller"), true)
            .unwrap();
        assert_eq!(
            shown["task"]["researchTasks"][0]["sessions"],
            json!([
                {"session_id":"session-one","route":"fake/one","runner":{"module":"broca","harness":"broca"}},
                {"session_id":"session-retry","route":"fake/two","runner":{"module":"thalamus-harness","harness":"opencode2"}},
            ])
        );
        let rendered = crate::work_output_render::render_wait(&json!({
            "task_ids":["sk_progress"], "visible":[shown], "timeout_ms":0,
            "wait_started_at_ms":500, "now_ms":500,
        }))
        .unwrap();
        let text = rendered["rendered_text"].as_str().unwrap();
        for expected in [
            "session-one",
            "fake/one",
            "broca",
            "session-retry",
            "fake/two",
            "thalamus-harness",
            "opencode2",
        ] {
            assert!(text.contains(expected), "missing {expected:?}: {text}");
        }
    }

    #[test]
    fn partial_transcripts_do_not_claim_a_total_or_invent_a_tool_timestamp() {
        let mut messages = messages();
        let CanonicalPart::ToolCall { started_at, .. } = &mut messages[0].parts[1] else {
            panic!()
        };
        *started_at = None;
        let observed = observation(&messages, false, &active(Some(400)));
        assert_eq!(observed.steps_finished, None);
        assert_eq!(observed.last_tool.as_deref(), Some("read"));
        assert_eq!(observed.last_tool_at_ms, None);
        let mut paused = active(None);
        paused.state = Some(LlmRunnerLineageRunState::Paused);
        assert_eq!(observation(&messages, true, &paused).silent_since_ms, None);
    }
}
