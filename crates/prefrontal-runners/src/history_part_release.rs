//! The pass that has the sealed parts of deleted chats deleted, and of chats that
//! moved to another computer.
//!
//! A chat that switched harness with its older messages left in place keeps
//! them in parts that the runner of another harness wrote. The store decides
//! when a part is due (`prefrontal_core_store::runner_history_release`); this
//! pass finds the runner that owns the part's store and asks it.
//!
//! A runner that is away, or that doesn't declare sealed history yet, leaves
//! the row waiting. So does `sealed_part_in_use`, which only says that a session
//! still has to go first. Rows are never given up: nothing else would delete the
//! messages. A crash between the call and the row's end repeats the call with
//! the same key, and a part that is already gone answers `released: false`.

use std::future::Future;

use cortexkit_role_llm_runner::sealed::{PartRef, ReleasePartAnswer, ReleasePartRequest};
use prefrontal_core_store::{
    runner_history_release::{HistoryPart, HistoryPartRelease},
    runner_session_release::SEALED_PART_IN_USE,
    AlfonsoCoreStore,
};
use serde_json::Value;

use crate::llm_runner_consumer::{LlmRunnerConsumer, LlmRunnerConsumerError};
use crate::runner_session_release::{retry_delay_ms, FIRST_WAIT_RETRY_MS};

const PASS_LIMIT: i64 = 64;
const FIRST_RETRY_MS: i64 = 1_000;
/// A management route needs a label where other calls name a session.
const ROUTE_LABEL: &str = "sealed-history-release";

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PartReleasePass {
    pub released: usize,
    pub deferred: usize,
}

/// Ask for every due part through `release`, which answers `None` when no
/// running runner declares the part's store.
pub async fn run_part_release_pass<F, Fut>(
    store: &AlfonsoCoreStore,
    now: i64,
    mut release: F,
) -> PartReleasePass
where
    F: FnMut(HistoryPartRelease) -> Fut,
    Fut: Future<Output = Option<Result<bool, LlmRunnerConsumerError>>>,
{
    let mut pass = PartReleasePass::default();
    let due = match store.due_history_part_releases(now, PASS_LIMIT) {
        Ok(due) => due,
        Err(error) => {
            tracing::warn!(%error, "could not read the sealed parts of deleted chats that are due for release");
            return pass;
        }
    };
    for row in due {
        let part = row.part.clone();
        // Calls for earlier rows can take long enough for a chat that had moved
        // away to come back with this part.
        match store.history_part_release_waits(&part) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                tracing::warn!(store = part.store, %error, "could not check whether a sealed part is still to be deleted; the next pass tries again");
                continue;
            }
        }
        let attempts = row.attempts;
        let (reason, first_retry_ms) = match release(row).await {
            Some(Ok(released)) => {
                let outcome = if released { "released" } else { "absent" };
                match store.finish_history_part_release(&part, outcome, now) {
                    Ok(true) => {
                        pass.released += 1;
                        crate::sealed_part_registration::changed();
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(store = part.store, %error, "a sealed part was released but its row could not be finished; the release is repeated")
                    }
                }
                continue;
            }
            Some(Err(LlmRunnerConsumerError::Module { code, .. }))
                if code == SEALED_PART_IN_USE =>
            {
                (code, FIRST_WAIT_RETRY_MS)
            }
            None => {
                if attempts == 0 {
                    tracing::info!(
                        store = part.store,
                        "a deleted chat's sealed part waits for the runner that owns its store"
                    );
                }
                (
                    "no running runner declares this store".into(),
                    FIRST_RETRY_MS,
                )
            }
            Some(Err(error)) => {
                if attempts == 0 {
                    tracing::warn!(store = part.store, %error, "releasing a deleted chat's sealed part failed; retrying with backoff");
                }
                (error.to_string(), FIRST_RETRY_MS)
            }
        };
        let next = now.saturating_add(retry_delay_ms(first_retry_ms, attempts));
        if store
            .defer_history_part_release(&part, &reason, next)
            .unwrap_or(false)
        {
            pass.deferred += 1;
        }
    }
    pass
}

/// The store a runner writes its sealed parts to, from its `role.describe`.
pub fn declared_store(description: &Value) -> Option<&str> {
    crate::llm_runner_consumer::declares_sealed_history(description)
        .then(|| description["sealed_history"]["store"].as_str())
        .flatten()
}

impl LlmRunnerConsumer {
    /// Ask the runner to delete a whole part of its store. The request names no
    /// session, because one part can hold messages of several.
    pub async fn release_history_part(
        &self,
        part: &HistoryPart,
        request_key: &str,
    ) -> Result<bool, LlmRunnerConsumerError> {
        let request = ReleasePartRequest::new(
            PartRef::new(&part.store, &part.locator, &part.incarnation),
            request_key,
        );
        let answer: ReleasePartAnswer = self
            .call_replaced_head(
                ROUTE_LABEL,
                cortexkit_role_llm_runner::ops::SEALED_HISTORY_RELEASE_PART,
                serde_json::to_value(request).map_err(LlmRunnerConsumerError::Json)?,
            )
            .await?;
        Ok(answer.released)
    }
}

#[cfg(test)]
#[path = "history_part_release_tests.rs"]
mod tests;
