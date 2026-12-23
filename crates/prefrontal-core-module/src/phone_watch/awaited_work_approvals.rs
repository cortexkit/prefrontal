use prefrontal_base::awaited_work::approvals;
use prefrontal_core_store::AlfonsoCoreStore;

use super::{
    blocking, encode, error_end, Arc, FeedWake, HandlerOutcome, Value, Watch, NOTICE_BOUND,
};
use crate::RouteContext;
use serde_json::json;

pub(crate) fn admit(params: &Value, route: Option<&RouteContext>) -> Result<(), HandlerOutcome> {
    if !crate::operator_app_authority::operator_app(route) {
        return Err(error_end(approvals::OPERATOR_REQUIRED, "Only Alfonso Desktop on this computer, or an app or phone paired with it, can read waiting approvals."));
    }
    if !params.as_object().is_some_and(serde_json::Map::is_empty) {
        return Err(error_end(
            "invalid_params",
            "This read takes no parameters. Send {}.",
        ));
    }
    Ok(())
}

pub(crate) async fn serve_read(store: Arc<AlfonsoCoreStore>) -> HandlerOutcome {
    match read_rows(store).await {
        Ok(rows) => crate::result_outcome(json!({"seq":1,"rows":rows})),
        Err(outcome) => outcome,
    }
}

async fn read_rows(store: Arc<AlfonsoCoreStore>) -> Result<Vec<Value>, HandlerOutcome> {
    match blocking(move || approvals::rows(&store)).await {
        Some(Ok(rows)) => Ok(rows),
        Some(Err(error)) => {
            tracing::warn!(%error, "awaited_work.approvals");
            Err(error_end(
                "store_error",
                "Agent Coordination couldn't read the waiting approvals. Try again.",
            ))
        }
        None => Err(error_end(
            "store_error",
            "Agent Coordination couldn't read the waiting approvals. Try again.",
        )),
    }
}

pub(super) async fn run(watch: Watch) -> HandlerOutcome {
    let tables = watch.op.input_tables().expect("approval watch inputs");
    // Subscribe before the first read so a commit that races the snapshot
    // either appears in that snapshot or wakes the next read.
    let mut feed = FeedWake::new(&watch.state.store, &tables);
    let mut sent = None;
    let mut seq = 0_u64;
    loop {
        if let Err(outcome) = watch.readmit() {
            return outcome;
        }
        let rows = tokio::select! {
            biased;
            _ = watch.stopped() => return HandlerOutcome::Streamed,
            result = read_rows(Arc::clone(&watch.state.store)) => match result {
                Ok(rows) => rows,
                Err(outcome) => return outcome,
            },
        };
        if sent.as_ref() != Some(&rows) {
            seq += 1;
            let body = encode(&json!({"seq":seq,"rows":&rows}));
            if body.len() > NOTICE_BOUND {
                return error_end(
                    "reply_too_large",
                    "The waiting approvals list is too large to send in one update.",
                );
            }
            if watch.emit(body).await.is_err() {
                return HandlerOutcome::Streamed;
            }
            sent = Some(rows);
        }
        while feed.take_tables().is_empty() {
            tokio::select! {
                biased;
                _ = watch.stopped() => return HandlerOutcome::Streamed,
                _ = feed.notify.notified() => {}
            }
        }
    }
}
