use std::{
    future::Future,
    path::{Path, PathBuf},
    sync::Mutex,
};

use serde_json::Value;

use crate::llm_runner_consumer::{
    exhausted_read_page, finish_read_pages, LlmRunnerConsumerError, LlmRunnerReadPage,
    LlmRunnerReadPageMessage,
};
use crate::sidekick::lanes::reads::{from_transcript_messages, refused_message_paths, SourceRead};

/// A session's citation evidence, not the verdict on any particular answer.
/// Relay reads are checked separately because they can arrive after submit.
pub(super) type Memo = Mutex<Option<Prefix>>;

pub(super) struct Prefix {
    incarnation: String,
    version: u64,
    through: u64,
    reads: Vec<SourceRead>,
    /// The paths the session's tools refused, for the note that names another checkout.
    refused: Vec<PathBuf>,
    // A result appended after submit can answer a call in the last step.
    step: Vec<LlmRunnerReadPageMessage>,
}

impl Prefix {
    fn observed_end(&self, head: &Value) -> Option<u64> {
        let last = head["last_ordinal"].as_u64()?;
        (head["incarnation"].as_str() == Some(&self.incarnation)
            && head["history_version"].as_u64() == Some(self.version)
            && last >= self.through)
            .then_some(last)
    }

    fn covers_suffix(&self, page: &LlmRunnerReadPage, last: u64) -> bool {
        page.incarnation.as_ref() == Some(&self.incarnation)
            && page.history_version == Some(self.version)
            && page
                .messages
                .first()
                .is_some_and(|row| row.ordinal == self.through + 1)
            && page.messages.last().is_some_and(|row| row.ordinal >= last)
    }
}

async fn range<F, Fut>(from: u64, read: &mut F) -> Result<LlmRunnerReadPage, LlmRunnerConsumerError>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<LlmRunnerReadPage, LlmRunnerConsumerError>>,
{
    let first = read(from).await.or_else(exhausted_read_page)?;
    finish_read_pages(first, from, read).await
}

/// A matching head can certify the already-read prefix without a transcript RPC.
/// If the runner cannot identify the snapshot, read the complete range as before.
pub(super) async fn read<F, Fut, H>(
    root: &Path,
    memo: Option<&Memo>,
    mut read_page: F,
    head: H,
) -> Result<Vec<SourceRead>, LlmRunnerConsumerError>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<LlmRunnerReadPage, LlmRunnerConsumerError>>,
    H: Future<Output = Option<Value>>,
{
    let saved = memo.and_then(take);
    if let Some(prefix) = saved {
        if let Some(last) = head.await.and_then(|head| prefix.observed_end(&head)) {
            if last == prefix.through {
                let reads = prefix.reads.clone();
                remember(memo, Some(prefix));
                return Ok(reads);
            }
            if let Ok(page) = range(prefix.through + 1, &mut read_page).await {
                if prefix.covers_suffix(&page, last) {
                    return Ok(collect(root, memo, Some(prefix), page));
                }
            }
        }
    }
    let page = range(0, &mut read_page).await?;
    Ok(collect(root, memo, None, page))
}

/// The paths a finished session's tools refused. A citation check has usually collected them
/// already, and then only later rows are read. Without one the whole transcript is read, but
/// of each page only the refused paths and its last step are kept.
pub(super) async fn refused<F, Fut, H>(
    root: &Path,
    memo: &Memo,
    mut read_page: F,
    head: H,
) -> Result<Vec<PathBuf>, LlmRunnerConsumerError>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<LlmRunnerReadPage, LlmRunnerConsumerError>>,
    H: Future<Output = Option<Value>>,
{
    if let Some(prefix) = take(memo) {
        if let Some(last) = head.await.and_then(|head| prefix.observed_end(&head)) {
            if last == prefix.through {
                return Ok(prefix.refused);
            }
            if let Ok(page) = range(prefix.through + 1, &mut read_page).await {
                if prefix.covers_suffix(&page, last) {
                    let mut refusals = Refusals {
                        paths: prefix.refused,
                        step: prefix.step,
                    };
                    refusals.add(root, page.messages);
                    return Ok(refusals.paths);
                }
            }
        }
    }
    let refusals = Mutex::new(Refusals::default());
    let mut read_page = |from: u64| {
        let page = read_page(from);
        let refusals = &refusals;
        async move {
            let mut page = page.await?;
            let messages = std::mem::take(&mut page.messages);
            refusals
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .add(root, messages);
            Ok::<_, LlmRunnerConsumerError>(page)
        }
    };
    let first = read_page(0).await.or_else(exhausted_read_page)?;
    // The emptied pages still carry the cursor and history version this checks.
    finish_read_pages(first, 0, read_page).await?;
    Ok(refusals
        .into_inner()
        .unwrap_or_else(|e| e.into_inner())
        .paths)
}

/// Refused paths gathered over consecutive pages.
#[derive(Default)]
struct Refusals {
    paths: Vec<PathBuf>,
    /// The last step so far: a result on the next page can answer one of its calls.
    step: Vec<LlmRunnerReadPageMessage>,
}

impl Refusals {
    fn add(&mut self, root: &Path, messages: Vec<LlmRunnerReadPageMessage>) {
        extend_step(&mut self.step, messages);
        self.paths.extend(refused_message_paths(root, &self.step));
        self.paths.sort();
        self.paths.dedup();
        keep_last_step(&mut self.step);
    }
}

fn extend_step(
    step: &mut Vec<LlmRunnerReadPageMessage>,
    mut messages: Vec<LlmRunnerReadPageMessage>,
) {
    if messages.first().is_some_and(|row| row.role == "assistant") {
        step.clear();
    }
    step.append(&mut messages);
}

fn keep_last_step(step: &mut Vec<LlmRunnerReadPageMessage>) {
    if let Some(last_step) = step.iter().rposition(|row| row.role == "assistant") {
        step.drain(..last_step);
    }
}

/// Free the source text once no citation of this session can be checked any more.
pub(super) fn release_reads(memo: &Memo) {
    if let Some(prefix) = memo.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
        prefix.reads = Vec::new();
    }
}

fn take(memo: &Memo) -> Option<Prefix> {
    memo.lock().unwrap_or_else(|e| e.into_inner()).take()
}

fn remember(memo: Option<&Memo>, prefix: Option<Prefix>) {
    if let (Some(memo), Some(prefix)) = (memo, prefix) {
        *memo.lock().unwrap_or_else(|e| e.into_inner()) = Some(prefix);
    }
}

fn collect(
    root: &Path,
    memo: Option<&Memo>,
    prefix: Option<Prefix>,
    mut page: LlmRunnerReadPage,
) -> Vec<SourceRead> {
    if memo.is_none() {
        return from_transcript_messages(root, &page.messages);
    }
    let starts_at_beginning = page.messages.first().is_some_and(|row| row.ordinal <= 1);
    // The runner may still be writing the trailing assistant message. Use it
    // for the current check, but read it again before crediting it on completion.
    let in_flight = page
        .messages
        .last()
        .is_some_and(|row| row.role == "assistant" && row.completed_at_ms.is_none());
    let unfinished = in_flight.then(|| page.messages.pop().unwrap());
    let through = page.messages.last().map(|row| row.ordinal);
    let (mut reads, mut refused, mut step, prior_end) = match prefix {
        Some(prefix) => (
            prefix.reads,
            prefix.refused,
            prefix.step,
            Some(prefix.through),
        ),
        None => (Vec::new(), Vec::new(), Vec::new(), None),
    };
    extend_step(&mut step, std::mem::take(&mut page.messages));
    reads.extend(from_transcript_messages(root, &step));
    reads.sort();
    reads.dedup();
    refused.extend(refused_message_paths(root, &step));
    refused.sort();
    refused.dedup();
    keep_last_step(&mut step);
    let mut result = reads.clone();
    if let Some(row) = unfinished {
        result.extend(from_transcript_messages(root, std::slice::from_ref(&row)));
        result.sort();
        result.dedup();
    }
    if let (Some(incarnation), Some(version), Some(through)) = (
        page.incarnation,
        page.history_version,
        through.or(prior_end),
    ) {
        if starts_at_beginning || prior_end.is_some() {
            remember(
                memo,
                Some(Prefix {
                    incarnation,
                    version,
                    through,
                    reads,
                    refused,
                    step,
                }),
            );
        }
    }
    result
}

#[cfg(test)]
#[path = "explore_evidence/tests.rs"]
mod tests;
