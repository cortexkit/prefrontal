use std::time::Duration;

use futures_util::{stream, StreamExt};
use prefrontal_core_store::AlfonsoCoreStore;

use crate::consent_client::ConsentClient;

const BATCH_SIZE: u32 = 8;
const RETRY_DELAYS_MS: [i64; 4] = [5_000, 10_000, 30_000, 300_000];

#[cfg(test)]
#[path = "ended_seat_tests.rs"]
mod tests;

pub async fn flush_for_scope_sync(
    store: &AlfonsoCoreStore,
    client: &ConsentClient,
    now: i64,
    log: &(dyn Fn(&str) + Send + Sync),
) {
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        withdraw_ended_seat_permissions(store, client, now, log),
    )
    .await
    .unwrap_or_else(|_| Err("provider withdrawal exceeded 5s".into()));
    if let Err(error) = result {
        if let Some(held_back) = crate::log_throttle::admit("scope.withdraw_seats", &error) {
            log(&format!(
                "withdraw seat permissions deferred: {error} (held back {held_back})"
            ));
        }
    }
}

/// Local retirement survives an outage. Keep the provider withdrawal queued
/// until it settles: otherwise the person could still answer an open card.
async fn withdraw_ended_seat_permissions(
    store: &AlfonsoCoreStore,
    client: &ConsentClient,
    now: i64,
    log: &(dyn Fn(&str) + Send + Sync),
) -> Result<(), String> {
    let due = store
        .due_seat_permission_withdrawals(now, BATCH_SIZE)
        .map_err(|e| e.to_string())?;
    // A slow provider call for one id must not consume the time for the rest.
    let mut replies = stream::iter(due)
        .map(|(id, failures)| async move {
            let reply = tokio::time::timeout(
                Duration::from_secs(3),
                client.withdraw_tool_permission(&id, now),
            )
            .await;
            (id, failures, reply)
        })
        .buffer_unordered(BATCH_SIZE as usize);
    let mut store_error = None;
    while let Some((id, failures, reply)) = replies.next().await {
        let failure = match reply {
            Ok(Ok(_)) => None,
            Ok(Err(error)) if error.code == "elicitation_not_found" => None,
            Ok(Err(error)) => Some(error.code),
            Err(_) => Some("timeout".into()),
        };
        let result = if let Some(reason) = failure {
            let last = RETRY_DELAYS_MS.len() as u32;
            let delay = RETRY_DELAYS_MS[failures.min(last - 1) as usize];
            let result = store.defer_seat_permission_withdrawal(
                &id,
                failures.saturating_add(1).min(last),
                now.saturating_add(delay),
                now,
            );
            if matches!(result, Ok(true)) {
                if failures == last - 1 {
                    log(&format!(
                        "withdraw seat permission {id} reached maximum backoff: {reason}; retrying every {delay}ms"
                    ));
                } else if failures < last {
                    if let Some(held_back) =
                        crate::log_throttle::admit("scope.withdraw_seat_permission", &id)
                    {
                        log(&format!(
                            "withdraw seat permissions deferred: {id}: {reason} (held back {held_back})"
                        ));
                    }
                }
            }
            result.map(|_| ())
        } else {
            store.finish_seat_permission_withdrawal(&id)
        };
        if let Err(error) = result {
            store_error.get_or_insert_with(|| error.to_string());
        }
    }
    store_error.map_or(Ok(()), Err)
}
