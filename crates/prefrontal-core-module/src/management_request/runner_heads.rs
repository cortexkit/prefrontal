//! Runner head control and delegated readers.

use super::*;

pub(super) async fn attach(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    // Only a runner that hosts heads can attach a session, and only on its
    // own daemon-verified route.
    let runner = route_context
        .as_ref()
        .filter(|route| route.scope.is_none())
        .and_then(|route| route.principal.as_deref())
        .and_then(|principal| principal.strip_prefix("reserved:"))
        .filter(|module| {
            prefrontal_core_module::runner_head::ATTACH_RUNNERS
                .iter()
                .any(|(runner, _)| runner == module)
        })
        .map(str::to_owned);
    let Some(runner) = runner else {
        return error_outcome(
            "not_permitted",
            format!(
                "{} is served only to a runner that hosts heads, on its own unscoped route",
                envelope.method
            ),
        );
    };
    match state
        .manager
        .runner_head_attach(&runner, envelope.params)
        .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) async fn refresh(mut request: Request<'_>) -> HandlerOutcome {
    // Verified module refreshes answer before project settings. A caller that
    // isn't on that route still passes the remaining checks as an operator call.
    if let Some(outcome) = module_services::try_chat(&request, false).await {
        return outcome;
    }
    if catalog_consumer_request(request.route_context.as_ref(), &request.envelope.method) {
        return request.catalog_consumer(Through::Breaker).await;
    }
    if let Err(refusal) = request.check(Through::Breaker, Through::All).await {
        return refusal;
    }
    operator(request, Action::Refresh).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    Adopt,
    Prepare,
    Start,
    FreshSession,
    ImportHistory,
    InstallView,
    Release,
    RefetchAll,
    Status,
    Refresh,
}

pub(super) async fn operator(request: Request<'_>, action: Action) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        confirmed,
        ..
    } = request;
    let operator = route_context.as_ref().is_some_and(|route| {
        route.scope.is_none() && operator_app_authority::operator_route(Some(route))
    });
    // The person confirmed a terminal refetch on this request above.
    let refetch_confirmed = confirmed && action == Action::RefetchAll;
    if !operator && !refetch_confirmed {
        if action == Action::RefetchAll {
            return error_outcome(
                "not_permitted",
                prefrontal_core_module::runner_head_refresh::tool_refetch::OPERATOR_REFUSAL,
            );
        }
        if matches!(action, Action::ImportHistory | Action::InstallView) {
            return error_outcome("not_permitted", "runner_head.import_history and runner_head.install_view are served only on the operator's attested unscoped app route; a head, worker or module route can't move a head's history.");
        }
        if action == Action::FreshSession {
            return error_outcome("not_permitted", "runner_head.fresh_session is served only on the operator's attested unscoped app route; a head, worker or module route can't restart a head's session.");
        }
        if action == Action::Start {
            return error_outcome("not_permitted", "runner_head.start is served only on the operator's attested unscoped app route; a head, worker or module route can't start a runner session.");
        }
        return error_outcome(
            "not_permitted",
            format!(
                "{} is the operator's: call it from an attested operator app route with no scope",
                envelope.method
            ),
        );
    }
    use prefrontal_base::heap_future::heap_future;

    let manager = &state.manager;
    let params = envelope.params;
    let result = match action {
        Action::Status => manager.runner_head_status(params),
        Action::Refresh => heap_future(|| manager.runner_head_refresh(params)).await,
        Action::RefetchAll => heap_future(|| manager.runner_head_refetch_all(params)).await,
        Action::Prepare => heap_future(|| manager.runner_head_prepare(params)).await,
        Action::Start => heap_future(|| manager.runner_head_start(params)).await,
        Action::FreshSession => heap_future(|| manager.runner_head_fresh_session(params)).await,
        Action::ImportHistory => heap_future(|| manager.runner_head_import_history(params)).await,
        Action::InstallView => heap_future(|| manager.runner_head_install_view(params)).await,
        Action::Release => manager.runner_head_release(params),
        Action::Adopt => heap_future(|| manager.runner_head_adopt(params)).await,
    };
    result.map_or_else(error_body_outcome, result_outcome)
}

pub(super) async fn head_reader(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let operator = operator_app_authority::head_reader_route(route_context.as_ref());
    let module = operator_app_authority::head_reader_end_module(route_context.as_ref());
    let result = if envelope.method == prefrontal_core_module::head_reader::BOARD {
        state
            .manager
            .head_reader_board(envelope.params, module)
            .await
    } else if envelope.method == prefrontal_core_module::head_reader::END
        && operator.is_none()
        && module.is_some()
    {
        state
            .manager
            .head_reader_end_from_module(envelope.params, module.unwrap())
            .await
    } else {
        state
            .manager
            .head_reader_op(&envelope.method, envelope.params, operator)
            .await
    };
    match result {
        Ok(result) => result_outcome(result),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) async fn maintenance(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        confirmed,
        ..
    } = request;
    let result = runner_head_maintenance::dispatch(
        &state.manager,
        &envelope.method,
        envelope.params,
        route_context.as_ref(),
        confirmed,
    )
    .await;
    match result {
        Ok(result) => result_outcome(result),
        Err(error) => error_body_outcome(error),
    }
}
