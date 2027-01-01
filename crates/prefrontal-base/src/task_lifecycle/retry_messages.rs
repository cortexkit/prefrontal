//! The part of a retry's brief that repeats what the earlier workers of the
//! same item were sent after theirs. A retry starts a new model session, so
//! its worker knows none of it otherwise.

use prefrontal_core::manager::provider_policy::{SendInput, PROVIDER_POLICY_REFUSAL};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::worker_prompt::WorkerPrompt;
use prefrontal_core_store::AlfonsoCoreStore;

use super::work_delivery_items::startup_steer_records;
use crate::llm_runner_consumer::refused_send::read_slot_prompt;
use crate::llm_runner_consumer::{parse_run_state, refused_send_input, LlmRunnerRunState};
use crate::text_bounds::truncate_utf8_bytes;
use std::cell::OnceCell;
use std::collections::{BTreeMap, HashSet};

/// The most the messages may add to a retry's brief.
const MAX_BYTES: usize = 16_000;
/// A message with less room than this is left out rather than shortened.
const MIN_SHORTENED_BYTES: usize = 500;
const INTRO: &str = "## Messages to the earlier worker\n\nAn earlier worker had this task and got these messages after the brief. They still count; where two disagree, the later one does.";
const SHORTENED: &str = "\n[The rest of this message is left out. Ask if you need it.]";

/// Whether the next worker is told a prompt that this one was sent. It is when the prompt
/// arrived, or may have. The failure notice names the ones that didn't arrive, so the head
/// knows to send those again itself. A change of model ends a worker without that notice, so
/// then the ones that still waited go along as well.
fn passes_on(
    task: &ManagerTaskRecord,
    prompt: &WorkerPrompt,
    inputs: &OnceCell<RetryInputs>,
) -> bool {
    let key = &prompt.message_key;
    if prompt.waits_for_resume {
        return false;
    }
    let moved = task.terminal_reason.as_deref() == Some("quota_model_move");
    match prompt.send_status.as_deref() {
        Some("completed") => return true,
        Some("terminal" | "not_sent") => return false,
        // Ending the worker closed its open sends this way.
        Some("superseded") if !moved => return false,
        _ => {}
    }
    let inputs = inputs.get_or_init(|| RetryInputs::read(task, moved));
    // Dropped with a worker that finished while paused; the head was told to send again
    // what still matters.
    if inputs.run.retired_sends.contains(key) {
        return false;
    }
    if moved {
        return true;
    }
    !inputs.waiting.contains(key) && !inputs.run.pending_steers.contains_key(key)
}

struct RetryInputs {
    run: LlmRunnerRunState,
    waiting: HashSet<String>,
}

impl RetryInputs {
    fn read(task: &ManagerTaskRecord, moved: bool) -> Self {
        let run = parse_run_state(task);
        let mut waiting = HashSet::new();
        if !moved {
            waiting.extend(
                startup_steer_records(task)
                    .into_iter()
                    .filter_map(|record| {
                        (!matches!(
                            record["state"].as_str(),
                            Some("delivered" | "accepted_into_run")
                        ))
                        .then(|| record["effectId"].as_str().map(str::to_owned))
                        .flatten()
                    }),
            );
            waiting.extend(read_slot_prompt(task).map(|slot| slot.effect_id));
            waiting.extend(run.held_sends.iter().map(|held| held.effect_id.clone()));
        }
        Self { run, waiting }
    }
}

#[derive(Default)]
struct MessageSuffix {
    newest: BTreeMap<(i64, usize), String>,
    bytes: usize,
    total: usize,
}

impl MessageSuffix {
    fn push(&mut self, at: i64, parts: &[&str]) {
        let key = (at, self.total);
        self.total += 1;
        // All retained bodies already fill the brief. An earlier message only
        // affects the omission count, so do not allocate or format its body.
        if self.bytes >= MAX_BYTES
            && self
                .newest
                .first_key_value()
                .is_some_and(|(first, _)| key < *first)
        {
            return;
        }
        let mut body = String::new();
        for part in parts {
            // Keep enough extra bytes that clipping here cannot make the final
            // renderer mistake this body for a complete message.
            let room = MAX_BYTES + 4 - body.len();
            body.push_str(truncate_utf8_bytes(part, room));
            if part.len() > room {
                break;
            }
        }
        self.bytes += body.len();
        self.newest.insert(key, body);
        while let Some((_, first)) = self.newest.first_key_value() {
            if self.bytes - first.len() < MAX_BYTES {
                break;
            }
            self.bytes -= first.len();
            self.newest.pop_first();
        }
    }

    fn add_answers(&mut self, store: &AlfonsoCoreStore, execution: &str) -> Result<(), String> {
        store
            .visit_worker_answers(execution, |answer| {
                self.push(
                    answer.answered_at_ms,
                    &[
                        "answer to its question\nQuestion: ",
                        answer.question.trim(),
                        "\nAnswer: ",
                        answer.answer.trim(),
                    ],
                );
            })
            .map_err(|error| error.to_string())
    }

    fn render(self) -> Option<String> {
        let suffix: Vec<_> = self
            .newest
            .into_iter()
            .map(|((at, _), message)| (at, message))
            .collect();
        render(&suffix, self.total)
    }
}

/// What the workers of `executions` were told and still counts, as one section for
/// the next worker's brief, or `None` when there were none.
pub fn earlier_messages(
    store: &AlfonsoCoreStore,
    executions: &[String],
) -> Result<Option<String>, String> {
    let mut messages = MessageSuffix::default();
    for execution in executions {
        let task = store
            .get_task(execution)
            .map_err(|error| error.to_string())?;
        if let Some(task) = task {
            // The head is told that a retry sends the prompt again which the
            // provider refused, whatever became of its send.
            let refused = task.terminal_reason.as_deref() == Some(PROVIDER_POLICY_REFUSAL)
                && refused_send_input(&task) == SendInput::OwnerPrompt;
            let inputs = OnceCell::new();
            store
                .visit_worker_prompts(execution, |prompt, is_last| {
                    if passes_on(&task, &prompt, &inputs) || (refused && is_last) {
                        messages.push(prompt.sent_at_ms, &["instruction\n", prompt.body.trim()]);
                    }
                })
                .map_err(|error| error.to_string())?;
        }
        messages.add_answers(store, execution)?;
    }
    Ok(messages.render())
}

/// General answers are durable independently of the worker session and checkout.
pub fn earlier_answers(
    store: &AlfonsoCoreStore,
    execution: &str,
) -> Result<Option<String>, String> {
    let mut messages = MessageSuffix::default();
    messages.add_answers(store, execution)?;
    Ok(messages.render())
}

fn render(messages: &[(i64, String)], total: usize) -> Option<String> {
    if messages.is_empty() {
        return None;
    }
    // The newest messages matter most, so they get the room first.
    let mut room = MAX_BYTES - INTRO.len() - left_out_line(total).len();
    let mut kept: Vec<String> = Vec::new();
    for (at, message) in messages.iter().rev() {
        let at = chrono::DateTime::from_timestamp_millis(*at)
            .unwrap_or_default()
            .format("%Y-%m-%d %H:%M UTC");
        let entry = format!("\n\n### {at}, {message}");
        if entry.len() <= room {
            room -= entry.len();
            kept.push(entry);
            continue;
        }
        if room >= MIN_SHORTENED_BYTES {
            let start = truncate_utf8_bytes(&entry, room - SHORTENED.len());
            kept.push(format!("{start}{SHORTENED}"));
        }
        break;
    }
    let mut section = INTRO.to_owned();
    if kept.len() < total {
        section.push_str(&left_out_line(total - kept.len()));
    }
    section.extend(kept.into_iter().rev());
    Some(section)
}

fn left_out_line(count: usize) -> String {
    let messages = if count == 1 {
        "1 older message is".to_owned()
    } else {
        format!("{count} older messages are")
    };
    format!("\n\n[{messages} left out, because the total was too long. Ask if something seems to be missing.]")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(at: i64, body: &str) -> (i64, String) {
        (at, format!("instruction\n{body}"))
    }

    #[test]
    fn a_retry_decodes_one_run_to_classify_many_unknown_sends() {
        use prefrontal_core::manager::task_record::RecordTaskInput;
        let dir = prefrontal_core_store::ScratchDir::new("retry-skips-old-messages");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "retry-messages",
                dir.path().join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let task = "bg_retry_history";
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task.into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .set_task_substrate_run_json(task, Some(r#"{"latest_run_id":"run"}"#), 2)
            .unwrap();
        for n in 1..=5 {
            store
                .record_worker_prompt(
                    task,
                    &format!("message-{n}"),
                    &format!("number {n} {}", "ü".repeat(3_500)),
                    n + 2,
                )
                .unwrap();
        }
        let before = crate::work_run_state::RUN_STATE_PARSES.with(std::cell::Cell::get);
        let section = earlier_messages(&store, &[task.into()]).unwrap().unwrap();
        assert_eq!(
            crate::work_run_state::RUN_STATE_PARSES.with(std::cell::Cell::get) - before,
            1
        );
        assert!(section.len() <= MAX_BYTES);
        assert!(
            section.contains("[2 older messages are left out"),
            "retry must count messages outside the retained suffix"
        );
        assert!(!section.contains("number 2 "));
        assert!(section.find("number 3 ") < section.find(SHORTENED));
        assert!(section.find("number 4 ") < section.find("number 5 "));
    }

    #[test]
    fn messages_are_dated_and_in_order() {
        assert_eq!(render(&[], 0), None);
        assert_eq!(
            render(&[
                message(1_798_380_180_000, "Use the new key."),
                (
                    1_798_381_200_000,
                    "answer to its question\nQuestion: Which one?\nAnswer: The second.".into(),
                ),
            ], 2)
            .unwrap(),
            format!("{INTRO}\n\n### 2026-12-27 14:03 UTC, instruction\nUse the new key.\n\n### 2026-12-27 14:20 UTC, answer to its question\nQuestion: Which one?\nAnswer: The second.")
        );
    }

    #[test]
    fn the_total_is_bounded_and_the_newest_messages_are_kept() {
        let long = "ü".repeat(3_500);
        let messages: Vec<_> = (0..5)
            .map(|index| message(index * 60_000, &format!("number {index} {long}")))
            .collect();
        let section = render(&messages, messages.len()).unwrap();
        assert!(section.len() <= MAX_BYTES, "{}", section.len());
        assert!(section.contains("[2 older messages are left out, because the total was too long."));
        assert!(!section.contains("number 1 "));
        // The oldest message that is kept fills the rest of the room.
        assert!(section.find("number 2 ") < section.find(SHORTENED));
        assert!(section.find(SHORTENED) < section.find("number 3 "));
        assert!(section.find("number 3 ") < section.find("number 4 "));
        assert_eq!(section.matches(&long).count(), 2);

        let one = render(&[message(0, &"x".repeat(40_000))], 1).unwrap();
        assert!(one.len() <= MAX_BYTES, "{}", one.len());
        assert!(one.ends_with(SHORTENED) && !one.contains("older"), "{one}");
    }
}
