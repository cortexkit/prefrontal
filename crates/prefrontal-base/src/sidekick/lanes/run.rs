use std::collections::BTreeSet;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::stream::{FuturesUnordered, StreamExt};

use crate::sidekick::SIDEKICK_MAX_INLINE_TOKENS;
use crate::sidekick_answers::NOTICE_FRAME_BYTES;

use super::{
    group_refusals, refusal_task_prefix, CheckoutResolver, Lane, LaneBackend, LaneReport,
    LaneRequest, LeadLimits, LeadOutcome, Task, TaskContext, MIN_MAP_INLINE_TOKENS,
};

const SECTION_SEPARATOR: &str = "\n\n";

tokio::task_local! {
    static EXTRA_REVIEW_PARTS: AtomicUsize;
}

pub(super) fn available_review_parts() -> usize {
    EXTRA_REVIEW_PARTS
        .try_with(|left| 1 + left.load(Ordering::Relaxed))
        .unwrap_or(super::MAX_TASKS)
}

pub(super) fn reserve_review_parts(parts: usize) -> bool {
    let extra = parts.saturating_sub(1);
    EXTRA_REVIEW_PARTS
        .try_with(|left| {
            left.try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(extra)
            })
            .is_ok()
        })
        .unwrap_or(parts <= super::MAX_TASKS)
}

/// Poll tasks independently but return results in request order.
pub(super) async fn ordered_tasks<F: Future>(
    tasks: impl IntoIterator<Item = F>,
    mut completed: impl FnMut(usize),
) -> Vec<F::Output> {
    let mut pending = FuturesUnordered::new();
    let mut results = Vec::new();
    for (index, task) in tasks.into_iter().enumerate() {
        results.push(None);
        pending.push(async move { (index, task.await) });
    }
    while let Some((index, result)) = pending.next().await {
        results[index] = Some(result);
        completed(index);
    }
    results.into_iter().map(Option::unwrap).collect()
}

fn section_heading(index: usize, task: &Task) -> String {
    task_section_heading(index + 1, task.lane().as_str())
}

pub fn task_section_heading(position: usize, lane: &str) -> String {
    format!("## {position}. {lane}\n\n")
}

/// Divide the reply's excerpt space equally among the call's map tasks.
pub fn default_map_inline_tokens(tasks: &[Task]) -> u64 {
    let maps = tasks.iter().filter(|task| task.lane() == Lane::Map).count();
    let framing_bytes = tasks
        .iter()
        .enumerate()
        .map(|(index, task)| section_heading(index, task).len())
        .sum::<usize>()
        + SECTION_SEPARATOR.len() * tasks.len().saturating_sub(1)
        + NOTICE_FRAME_BYTES;
    ((SIDEKICK_MAX_INLINE_TOKENS.saturating_sub(framing_bytes.div_ceil(4)) / maps.max(1)) as u64)
        .max(MIN_MAP_INLINE_TOKENS)
}

struct StopTasks<'a, B: LaneBackend + ?Sized> {
    backend: &'a B,
    pending: BTreeSet<usize>,
}

impl<B: LaneBackend + ?Sized> Drop for StopTasks<'_, B> {
    fn drop(&mut self) {
        for position in &self.pending {
            self.backend.stop_task(*position);
        }
    }
}

/// Admit the whole call, then poll every task independently.
/// Results occupy their original positions, not their completion positions.
pub async fn run_lanes<B: LaneBackend + ?Sized>(
    backend: &B,
    request: LaneRequest,
    limits: LeadLimits,
) -> LeadOutcome {
    let error = |cause| LeadOutcome::Error {
        cause,
        report: LaneReport::default(),
    };
    if let Err(reason) = super::validate_tasks(&request.tasks) {
        return error(format!("invalid_tasks: {reason}"));
    }
    let home = crate::user_home();
    if let Some(cause) = super::caller_directory_refusal(&request.caller_directory, home.as_deref())
    {
        return error(cause);
    }
    if let Err(cause) = backend.ready().await {
        return error(cause);
    }
    let caller = request.caller_directory.clone();
    let deadline = CheckoutResolver::checkout_deadline();
    let resolver = backend.checkout_resolver();
    let resolution = tokio::task::spawn_blocking(move || {
        resolver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .binding(&caller, deadline)
    });
    let binding = match tokio::time::timeout(super::admission::CHECKOUT_TIMEOUT, resolution).await {
        Ok(Ok(Ok(binding))) => binding,
        Ok(Ok(Err(cause))) => return error(cause),
        _ => return error("sidekick checkout resolution could not finish".into()),
    };

    let default_map_budget = limits.map_inline_tokens.is_none();
    let map_inline_tokens = limits
        .map_inline_tokens
        .unwrap_or_else(|| default_map_inline_tokens(&request.tasks));
    let limits = LeadLimits {
        map_inline_tokens: Some(map_inline_tokens),
        ..limits
    };
    let mut stop = StopTasks {
        backend,
        pending: (1..=request.tasks.len()).collect(),
    };
    let tasks = request
        .tasks
        .iter()
        .cloned()
        .enumerate()
        .map(|(index, task)| {
            let context = TaskContext {
                position: index + 1,
                task,
                binding: binding.clone(),
                limits,
            };
            backend.run_task(context)
        });
    let extra = super::MAX_TASKS
        .saturating_sub(request.tasks.len())
        .saturating_sub(backend.completed_review_extra_parts(&request.tasks));
    let lanes = EXTRA_REVIEW_PARTS
        .scope(
            AtomicUsize::new(extra),
            super::gate::scoped(
                std::sync::Arc::new(super::gate::SendGate::new(super::MAX_TASKS)),
                ordered_tasks(tasks, |index| {
                    stop.pending.remove(&(index + 1));
                }),
            ),
        )
        .await;
    let refusals = group_refusals(lanes.iter().enumerate().filter_map(|(index, result)| {
        result.refusal_code()?;
        Some((index + 1, result.text.as_str()))
    }));
    let mut inline_sections = Vec::with_capacity(lanes.len());
    let mut full_sections = Vec::with_capacity(lanes.len());
    let mut shortened = false;
    let budget_bytes = map_inline_tokens as usize * 4;
    for (index, result) in lanes.iter().enumerate() {
        let task = &request.tasks[index];
        let position = index + 1;
        let heading = match refusals
            .iter()
            .find(|(positions, _)| positions.contains(&position))
        {
            Some((positions, _)) if positions[0] != position => continue,
            Some((positions, _)) if positions.len() > 1 => refusal_task_prefix(positions),
            _ => section_heading(index, task),
        };
        let body = result.text.trim_end_matches(['\r', '\n']);
        if default_map_budget && task.lane() == Lane::Map && body.len() > budget_bytes {
            let bounded =
                super::map::bounded_section(body, &result.report.map_range_ends, budget_bytes);
            inline_sections.push(format!("{heading}{bounded}"));
            shortened = true;
        } else {
            inline_sections.push(format!("{heading}{body}"));
        }
        full_sections.push((heading, body));
    }
    let full_map_answer = shortened.then(|| {
        full_sections
            .into_iter()
            .map(|(heading, body)| format!("{heading}{body}"))
            .collect::<Vec<_>>()
            .join(SECTION_SEPARATOR)
    });
    let mut report = LaneReport {
        lanes,
        full_map_answer,
    };
    let mut text = inline_sections.join(SECTION_SEPARATOR);
    if let Some(code) = report.incomplete_reply() {
        let heading = format!(
            "Incomplete answer ({code}): a reply was cut off before it finished. \
             Treat what follows as partial and ask again for what is missing.\n\n"
        );
        text.insert_str(0, &heading);
        if let Some(full) = &mut report.full_map_answer {
            full.insert_str(0, &heading);
        }
        LeadOutcome::Partial { text, report }
    } else if report.lanes.iter().all(|lane| lane.answered) {
        LeadOutcome::Completed { text, report }
    } else {
        // A split review has per-part coverage in its text that a single
        // catalog refusal would hide.
        if !report
            .lanes
            .iter()
            .any(|lane| lane.answered || lane.report.review_extra_parts > 0)
        {
            if let Some(error) = report
                .lanes
                .iter()
                .find_map(|lane| lane.report.catalog_refusal.clone())
            {
                return LeadOutcome::Refused { error, report };
            }
        }
        LeadOutcome::Partial { text, report }
    }
}

#[cfg(test)]
mod tests;
