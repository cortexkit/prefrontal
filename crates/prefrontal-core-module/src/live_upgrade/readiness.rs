use prefrontal_base::scope_owner::upgrade_readiness::{
    HoldError, Readiness, RunScopeReadiness, Turn,
};
use subc_client_rs::{HandlerOutcome, RequestCtx, ScopeSelector};

use crate::management_request::refusal_causes;
use crate::tool_call_dispatch::ask_pre_record::AskPreRecord;
use crate::{CoreHandler, DecodedRequest, RouteContext};

impl CoreHandler {
    pub(crate) async fn handle_request(
        &self,
        ctx: RequestCtx,
        body: Vec<u8>,
        route: Option<&RouteContext>,
        mut request: DecodedRequest,
        connection: u64,
    ) -> HandlerOutcome {
        let refusal_operation = refusal_causes::app_operation(&mut request, route);
        let ask_pre_record =
            AskPreRecord::for_request(&request, route, &ctx).map(|ask| (ask, ctx.clone()));
        if let Some(scope) = route.and_then(|route| route.scope.as_ref()) {
            let owner = self.inner.live_upgrade.lock().owner.clone();
            if let Some(owner) = owner {
                let admitted = admit(
                    owner.as_ref(),
                    format!("incoming:{connection}:{:?}", ctx.route_handle()),
                    &ScopeSelector::new(
                        scope.owner.clone(),
                        scope.scope_ref.clone(),
                        Some(scope.scope_epoch),
                    ),
                    ctx.cancelled(),
                )
                .await;
                if !admitted {
                    return HandlerOutcome::Streamed;
                }
            }
        }
        let dispatch = || {
            prefrontal_core_store::request::scope(self.handle_request_inner(
                ctx,
                body,
                connection,
                route.map(|route| route.surface),
                request,
            ))
        };
        let outcome = if let Some((ask, cancel_ctx)) = ask_pre_record {
            ask.run(
                prefrontal_base::heap_future::heap_future(dispatch),
                cancel_ctx.cancelled(),
            )
            .await
        } else {
            dispatch().await
        };
        match refusal_operation {
            Some(operation) => refusal_causes::add(operation, outcome),
            None => outcome,
        }
    }
}

async fn admit(
    owner: &dyn RunScopeReadiness,
    route: String,
    scope: &ScopeSelector,
    cancelled: impl std::future::Future<Output = ()>,
) -> bool {
    let result = tokio::select! {
        biased;
        () = cancelled => Ok(false),
        result = async {
            let mut turn = Turn::acquire(Some(owner), route, None).await?;
            loop {
                let generation = turn.ready(Some(scope)).await?;
                if turn.start(generation, true, std::future::ready(())).await.is_some() {
                    return Ok(true);
                }
            }
        } => result,
    };
    if result == Err(HoldError::ProcessExit) || owner.readiness() == Readiness::Failed {
        // The exiting process must not write a reply or refusal. Leave the
        // request counted as unfinished when shutdown drops the serving task.
        return std::future::pending().await;
    }
    result.unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_base::scope_owner::upgrade_readiness::Publication;
    use subc_protocol::Principal;
    use tokio::sync::watch;

    struct Owner {
        state: watch::Sender<Readiness>,
        wake: watch::Sender<()>,
    }
    impl Owner {
        fn set(&self, state: Readiness) {
            self.state.send_replace(state);
            self.wake.send_replace(());
        }
    }
    impl RunScopeReadiness for Owner {
        fn changed(&self) -> watch::Receiver<()> {
            self.wake.subscribe()
        }
        fn readiness(&self) -> Readiness {
            *self.state.borrow()
        }
        fn publication(&self, _: &ScopeSelector) -> Publication {
            Publication::Current
        }
        fn start_if_ready(&self, generation: u64, start: &mut dyn FnMut()) -> bool {
            if self.readiness() != Readiness::Ready(generation) {
                return false;
            }
            start();
            true
        }
    }

    #[tokio::test]
    async fn scoped_incoming_waits_while_unready_and_does_not_return_on_failure() {
        let owner = Owner {
            state: watch::channel(Readiness::Waiting).0,
            wake: watch::channel(()).0,
        };
        let scope = ScopeSelector::new(
            Principal::Reserved {
                module_id: "basal".into(),
            },
            "scope",
            Some(1),
        );
        let mut first = Box::pin(admit(
            &owner,
            "incoming".into(),
            &scope,
            std::future::pending(),
        ));
        assert!(futures_util::poll!(&mut first).is_pending());
        owner.set(Readiness::Ready(1));
        assert!(first.await);

        owner.set(Readiness::Waiting);
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        let mut next = Box::pin(admit(&owner, "incoming".into(), &scope, async {
            let _ = cancelled.await;
        }));
        assert!(futures_util::poll!(&mut next).is_pending());
        owner.set(Readiness::Failed);
        cancel.send(()).unwrap();
        assert!(
            futures_util::poll!(&mut next).is_pending(),
            "a failure must not complete even if the wire cancels the request"
        );
    }
}
