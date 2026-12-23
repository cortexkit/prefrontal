use super::{blocking, encode, error_end, FeedWake, HandlerOutcome, Watch, NOTICE_BOUND};
use crate::harness_switch_app;
use serde_json::{json, Value};
use std::sync::Arc;

pub(super) async fn run(watch: Watch) -> HandlerOutcome {
    let store = &watch.state.store;
    let mut feed = FeedWake::new(store, &[harness_switch_app::TABLE]);
    let mut sent: Option<Value> = None;
    loop {
        if sent.is_none() || !feed.take_tables().is_empty() {
            let params = match watch.readmit() {
                Ok(params) => params,
                Err(outcome) => return outcome,
            };
            let store = Arc::clone(store);
            let read = blocking(move || harness_switch_app::status(&store, params));
            let payload = tokio::select! {
                biased;
                _ = watch.stopped() => return HandlerOutcome::Streamed,
                result = read => match result {
                    Some(Ok(payload)) => payload,
                    Some(Err(refusal)) => return refusal.outcome(),
                    None => return harness_switch_app::Refusal::store_unavailable().outcome(),
                },
            };
            if sent.as_ref() != Some(&payload) {
                let kind = if sent.is_none() { "resync" } else { "changes" };
                let body = encode(&json!({"kind": kind, "switch": payload["switch"]}));
                if body.len() > NOTICE_BOUND {
                    return error_end(
                        "reply_too_large",
                        "This switch record is too large for one watch update. Read it with agent.switch_status.",
                    );
                }
                if watch.emit(body).await.is_err() {
                    return HandlerOutcome::Streamed;
                }
                sent = Some(payload);
            }
            // A commit during the read or emit left its wake pending.
            continue;
        }
        tokio::select! {
            biased;
            _ = watch.stopped() => return HandlerOutcome::Streamed,
            _ = feed.notify.notified() => {}
        }
    }
}
