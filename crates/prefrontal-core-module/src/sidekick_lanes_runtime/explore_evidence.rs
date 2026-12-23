use std::{future::Future, path::Path, sync::Mutex};

use serde_json::Value;

use crate::llm_runner_consumer::{
    exhausted_read_page, finish_read_pages, LlmRunnerConsumerError, LlmRunnerReadPage,
    LlmRunnerReadPageMessage,
};
use crate::sidekick::lanes::reads::{from_transcript_messages, SourceRead};

/// A session's citation evidence, not the verdict on any particular answer.
/// Relay reads are checked separately because they can arrive after submit.
pub(super) type Memo = Mutex<Option<Prefix>>;

pub(super) struct Prefix {
    incarnation: String,
    version: u64,
    through: u64,
    reads: Vec<SourceRead>,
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
    let saved = memo.and_then(|memo| memo.lock().unwrap_or_else(|e| e.into_inner()).take());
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
    let (mut reads, mut step, prior_end) = match prefix {
        Some(prefix) => (prefix.reads, prefix.step, Some(prefix.through)),
        None => (Vec::new(), Vec::new(), None),
    };
    if page
        .messages
        .first()
        .is_some_and(|row| row.role == "assistant")
    {
        step.clear();
    }
    step.append(&mut page.messages);
    reads.extend(from_transcript_messages(root, &step));
    reads.sort();
    reads.dedup();
    if let Some(last_step) = step.iter().rposition(|row| row.role == "assistant") {
        step.drain(..last_step);
    }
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
