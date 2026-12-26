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
use crate::llm_runner_consumer::{parse_run_state, refused_send_input};
use crate::text_bounds::truncate_utf8_bytes;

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
fn passes_on(task: &ManagerTaskRecord, prompt: &WorkerPrompt) -> bool {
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
    let state = parse_run_state(task);
    // Dropped with a worker that finished while paused; the head was told to send again
    // what still matters.
    if state.retired_sends.contains(key) {
        return false;
    }
    if moved {
        return true;
    }
    let waits_in_task = startup_steer_records(task).iter().any(|record| {
        record["effectId"] == *key
            && !matches!(
                record["state"].as_str(),
                Some("delivered" | "accepted_into_run")
            )
    }) || read_slot_prompt(task).is_some_and(|slot| slot.effect_id == *key)
        || state.held_sends.iter().any(|held| held.effect_id == *key);
    !waits_in_task && !state.pending_steers.contains_key(key)
}

/// What the workers of `executions` were told and still counts, as one section for
/// the next worker's brief, or `None` when there were none.
pub fn earlier_messages(
    store: &AlfonsoCoreStore,
    executions: &[String],
) -> Result<Option<String>, String> {
    let mut messages: Vec<(i64, String)> = Vec::new();
    for execution in executions {
        let prompts = store
            .worker_prompts(execution)
            .map_err(|error| error.to_string())?;
        let task = if prompts.is_empty() {
            None
        } else {
            store
                .get_task(execution)
                .map_err(|error| error.to_string())?
        };
        if let Some(task) = task {
            // The head is told that a retry sends the prompt again which the
            // provider refused, whatever became of its send.
            let refused = task.terminal_reason.as_deref() == Some(PROVIDER_POLICY_REFUSAL)
                && refused_send_input(&task) == SendInput::OwnerPrompt;
            let last = prompts.len() - 1;
            for (index, prompt) in prompts.iter().enumerate() {
                if passes_on(&task, prompt) || (refused && index == last) {
                    messages.push((
                        prompt.sent_at_ms,
                        format!("instruction\n{}", prompt.body.trim()),
                    ));
                }
            }
        }
        for answer in store
            .worker_answers(execution)
            .map_err(|error| error.to_string())?
        {
            messages.push((
                answer.answered_at_ms,
                format!(
                    "answer to its question\nQuestion: {}\nAnswer: {}",
                    answer.question.trim(),
                    answer.answer.trim()
                ),
            ));
        }
    }
    messages.sort_by_key(|(at, _)| *at);
    Ok(render(&messages))
}

fn render(messages: &[(i64, String)]) -> Option<String> {
    if messages.is_empty() {
        return None;
    }
    // The newest messages matter most, so they get the room first.
    let mut room = MAX_BYTES - INTRO.len() - left_out_line(messages.len()).len();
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
    if kept.len() < messages.len() {
        section.push_str(&left_out_line(messages.len() - kept.len()));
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
    fn messages_are_dated_and_in_order() {
        assert_eq!(render(&[]), None);
        assert_eq!(
            render(&[
                message(1_798_380_180_000, "Use the new key."),
                (
                    1_798_381_200_000,
                    "answer to its question\nQuestion: Which one?\nAnswer: The second.".into(),
                ),
            ])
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
        let section = render(&messages).unwrap();
        assert!(section.len() <= MAX_BYTES, "{}", section.len());
        assert!(section.contains("[2 older messages are left out, because the total was too long."));
        assert!(!section.contains("number 1 "));
        // The oldest message that is kept fills the rest of the room.
        assert!(section.find("number 2 ") < section.find(SHORTENED));
        assert!(section.find(SHORTENED) < section.find("number 3 "));
        assert!(section.find("number 3 ") < section.find("number 4 "));
        assert_eq!(section.matches(&long).count(), 2);

        let one = render(&[message(0, &"x".repeat(40_000))]).unwrap();
        assert!(one.len() <= MAX_BYTES, "{}", one.len());
        assert!(one.ends_with(SHORTENED) && !one.contains("older"), "{one}");
    }
}
