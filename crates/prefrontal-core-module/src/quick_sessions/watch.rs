use super::*;

impl Service {
    pub(super) fn subscribe(
        &self,
    ) -> Result<(Value, tokio::sync::broadcast::Receiver<SessionChange>), ErrorBody> {
        let _guard = self
            .mutation
            .lock()
            .expect("quick session publication lock poisoned");
        let receiver = self.changes.subscribe();
        let version = self.store.quick_session_version().map_err(store_error)?;
        Ok((json!({"version":version, "changed":[]}), receiver))
    }
}

pub(super) fn notice(event: SessionChange) -> Value {
    if event.deleted {
        json!({"version":event.version,"deleted":[event.id]})
    } else {
        json!({"version":event.version,"changed":[event.id]})
    }
}

pub(super) async fn serve(
    handler: &crate::CoreHandler,
    service: &Service,
    ctx: RequestCtx,
    connection: u64,
    params: Value,
) -> HandlerOutcome {
    if params != json!({}) {
        return error_body_outcome(refusal("invalid_params"));
    }
    use crate::phone_watch::OpenRefusal;
    let mut slot = match handler
        .inner
        .phone_watches
        .open(connection, ctx.route_handle())
    {
        Ok(slot) => slot,
        Err(OpenRefusal::Capacity) => return error_body_outcome(refusal("watch_capacity")),
        Err(OpenRefusal::Stopping) => return HandlerOutcome::Streamed,
    };
    let (baseline, mut changes) = match service.subscribe() {
        Ok(subscribed) => subscribed,
        Err(error) => return error_body_outcome(error),
    };
    let stream = async {
        if ctx.emit(baseline.to_string().into_bytes()).await.is_err() {
            return HandlerOutcome::Streamed;
        }
        loop {
            let event = match changes.recv().await {
                Ok(event) => event,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    return error_body_outcome(refusal("session_watch_lagged"));
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    return HandlerOutcome::Streamed
                }
            };
            if ctx
                .emit(notice(event).to_string().into_bytes())
                .await
                .is_err()
            {
                return HandlerOutcome::Streamed;
            }
        }
    };
    tokio::select! {
        _ = ctx.cancelled() => HandlerOutcome::Streamed,
        _ = slot.ended.wait_for(|ended| *ended) => HandlerOutcome::Streamed,
        result = stream => result,
    }
}
