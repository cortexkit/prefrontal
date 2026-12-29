//! Operator, hiring, authored personas, and data viewed in the apps.

use super::*;
use prefrontal_core_module::{inbox::phone, manager_runtime::memory_report};

pub(super) async fn agent_hire(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    prefrontal_base::heap_future::heap_future(|| {
        dispatch::agent_hire::dispatch(
            &state.store,
            &state.manager,
            route_context.as_ref(),
            envelope.params,
        )
    })
    .await
}

pub(super) async fn persona_authoring(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    dispatch::persona_authoring::dispatch(
        &state.manager,
        route_context.as_ref(),
        &envelope.method,
        envelope.params,
    )
    .await
}

pub(super) async fn agent_supervisor(request: Request<'_>) -> HandlerOutcome {
    let Request {
        handler,
        state,
        route_context,
        ctx,
        envelope,
        ..
    } = request;
    dispatch::agent_supervisor::dispatch(
        &state,
        route_context.as_ref(),
        envelope.params,
        handler.inner.confirm_handle.get(),
        &ctx,
    )
    .await
}

pub(super) async fn agent_purpose(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    dispatch::agent_purpose::dispatch(&state.store, route_context.as_ref(), envelope.params)
}

pub(super) async fn keep_for_later(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    ask_operator::keep_for_later(&state, route_context.as_ref(), envelope.params)
}

pub(super) async fn reopen_ask(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    ask_operator::reopen(&state, route_context.as_ref(), envelope.params)
}

pub(super) async fn push_auth(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    // Only the attested phone route names a phone: its fingerprint is
    // the identity the acknowledgement is stored under, never a field
    // of the request. The simulator profile is refused.
    let phone = route_context
        .as_ref()
        .filter(|route| paired_phone_caller(Some(route)))
        .and_then(|route| route.harness.strip_prefix("fed-phone:"));
    match state
        .manager
        .push_auth()
        .serve_phone_op(&envelope.method, &envelope.params, phone, now_ms() as i64)
        .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => match error.detail {
            Some(detail) => HandlerOutcome::ErrorWithDetail {
                code: error.code.to_string(),
                message: error.message,
                detail,
            },
            None => error_outcome(error.code, error.message),
        },
    }
}

#[cfg(feature = "heap-profile")]
pub(super) async fn heap_profile(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        ..
    } = request;
    let operator = operator_app_authority::operator_route(route_context.as_ref())
        && route_context
            .as_ref()
            .is_some_and(|route| route.scope.is_none());
    if !operator {
        return error_outcome(
            "operator_required",
            "Heap profiles are written only for the operator on an unscoped route.",
        );
    }
    match state.manager.heap_profile_dump().await {
        Ok(profile) => result_outcome(json!({
            "path": profile.path.to_string_lossy(),
            "allocated_bytes": profile.allocated_bytes,
        })),
        Err(error) => error_outcome(
            "heap_profile_failed",
            format!("The heap profile could not be written: {error}"),
        ),
    }
}

pub(super) async fn memory_report(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        ..
    } = request;
    let local = route_context
        .as_ref()
        .is_some_and(operator_app_authority::local_program);
    let result = if local {
        state.manager.memory_report().await
    } else {
        Err(memory_report::refused())
    };
    match result {
        Ok(result) => result_outcome(result),
        Err(error) => error_outcome(error.code, error.message),
    }
}

pub(super) async fn dnd(request: Request<'_>) -> HandlerOutcome {
    let Request {
        handler,
        state,
        route_context,
        ctx,
        envelope,
        ..
    } = request;
    use prefrontal_core_store::inbox::MoveHoldOwner;
    let owner = operator_app_authority::dnd_move_hold_owner(route_context.as_ref());
    // A command-line caller can hold an agent for restart. Only the
    // person's apps can put an individual agent or the fleet to Sleep.
    let admitted = match owner {
        Some(MoveHoldOwner::Person) => true,
        Some(MoveHoldOwner::Restart) => envelope.params["scope"]["kind"] == "agent_move",
        Some(MoveHoldOwner::Move | MoveHoldOwner::Replaced) | None => false,
    };
    if owner == Some(MoveHoldOwner::Restart) && admitted {
        if let Err(error) =
            phone::validate_restart_move_hold(&envelope.method, &envelope.params, now_ms() as i64)
        {
            return error_outcome(error.code, error.message);
        }
        let summary = if envelope.method == phone::OP_SET {
            "Hold this Fonso for an update window"
        } else {
            "Release this Fonso after an update window"
        };
        if let Err(refusal) = operator_confirmation::confirm_request(
            handler.inner.confirm_handle.get(),
            &ctx,
            summary,
            Some(&envelope.method),
        )
        .await
        {
            return refusal;
        }
    }
    match state
        .manager
        .dispatch_operator_dnd(&envelope.method, envelope.params, admitted, owner)
        .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => error_outcome(error.code, error.message),
    }
}

pub(super) async fn disk(request: Request<'_>) -> HandlerOutcome {
    let Request {
        route_context,
        ctx,
        envelope,
        ..
    } = request;
    operator_disk_ops::dispatch(
        &ctx,
        envelope.method,
        envelope.params,
        route_context.as_ref(),
    )
    .await
}

pub(super) async fn content_lists(request: Request<'_>) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let operator = content_list_operator(route_context.as_ref());
    let store = Arc::clone(&state.store);
    match tokio::task::spawn_blocking(move || {
        prefrontal_core_module::content_lists::dispatch(
            &envelope.method,
            envelope.params,
            &store,
            operator,
        )
    })
    .await
    {
        Ok(Ok(result)) => result_outcome(result),
        Ok(Err(error)) => error_outcome(error.code, error.message),
        Err(error) => error_outcome(
            "executor_error",
            format!("content list worker failed: {error}"),
        ),
    }
}

pub(super) async fn reviews(request: Request<'_>, op: Op) -> HandlerOutcome {
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    dispatch_review_op(&state, op, envelope.params, route_context.as_ref()).await
}
