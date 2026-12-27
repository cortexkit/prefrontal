//! Operations that use the apps' own admission before general dispatch.
use crate::management_request::Request;
use crate::{harness_switch_app, phone_watch, HandlerOutcome};

#[path = "../agent_configuration_app.rs"]
pub(super) mod agent_configuration_app;
#[path = "../agent_person_wrote.rs"]
mod agent_person_wrote;
#[path = "../agent_sleep.rs"]
mod agent_sleep;
#[path = "../chat_commands/mod.rs"]
pub(super) mod chat_commands;
#[path = "../chat_hosts.rs"]
pub(crate) mod chat_hosts;
#[path = "../chat_switches.rs"]
pub(crate) mod chat_switches;
#[path = "../project_removal/mod.rs"]
pub(crate) mod project_removal;
#[path = "../quick_sessions/folder.rs"]
mod quick_session_folder;
#[path = "../quick_sessions/mod.rs"]
pub(crate) mod quick_sessions;
#[path = "../session_describe.rs"]
pub(crate) mod session_describe;
#[path = "../worker_control_app.rs"]
pub(crate) mod worker_control_app;

/// Whether `principal` is the module that serves the person's chats to the apps.
async fn is_app_server<E>(
    principal: Option<&subc_protocol::Principal>,
    modules: impl std::future::Future<Output = Result<Vec<serde_json::Value>, E>>,
) -> Result<bool, E> {
    let Some(subc_protocol::Principal::Reserved { module_id }) = principal else {
        return Ok(false);
    };
    let modules = modules.await?;
    Ok(prefrontal_base::fetch_plan::app_server::select(&modules) == Some(module_id.as_str()))
}

pub(super) async fn project_removal(request: Request<'_>) -> HandlerOutcome {
    project_removal::serve(
        &request.state,
        request.route_context.as_ref(),
        &request.envelope.method,
        request.envelope.params,
    )
    .await
}

pub(super) async fn quick_session(request: Request<'_>) -> HandlerOutcome {
    quick_sessions::serve(
        request.handler,
        request.ctx,
        request.state,
        request.route_context.as_ref(),
        &request.envelope.method,
        request.envelope.params,
        request.connection,
    )
    .await
}

pub(super) async fn quick_session_folder(request: Request<'_>) -> HandlerOutcome {
    quick_session_folder::serve(
        &request.state,
        request.route_context.as_ref(),
        request.envelope.params,
    )
    .await
}

pub(super) async fn chat_hosts(request: Request<'_>) -> HandlerOutcome {
    chat_hosts::serve(
        &request.state.manager,
        request.route_context.as_ref(),
        request.envelope.params,
    )
    .await
}

pub(super) async fn chat_switches(request: Request<'_>) -> HandlerOutcome {
    chat_switches::serve(
        &request.state,
        request.route_context.as_ref(),
        request.envelope.params,
    )
    .await
}

pub(super) async fn sleep(request: Request<'_>) -> HandlerOutcome {
    agent_sleep::serve(
        &request.state,
        request.route_context.as_ref(),
        request.envelope.params,
    )
    .await
}

pub(super) async fn person_wrote(request: Request<'_>) -> HandlerOutcome {
    agent_person_wrote::serve(
        &request.state,
        request.route_context.as_ref(),
        request.envelope.params,
    )
    .await
}

pub(super) async fn worker_control(request: Request<'_>) -> HandlerOutcome {
    worker_control_app::serve(
        &request.state.manager,
        request.route_context.as_ref(),
        &request.envelope.method,
        request.envelope.params,
    )
    .await
}

// A watch checks the caller as if they had requested the corresponding read.
pub(super) async fn watch(request: Request<'_>, watch: phone_watch::WatchOp) -> HandlerOutcome {
    phone_watch::serve(
        request.handler,
        request.ctx,
        watch,
        request.envelope.params,
        request.state,
        request.route_context,
        request.connection,
    )
    .await
}

pub(super) async fn harness_switch(request: Request<'_>) -> HandlerOutcome {
    harness_switch_app::serve(
        &request.state,
        request.route_context.as_ref(),
        &request.envelope.method,
        request.envelope.params,
        &request.handler.inner.connection_file_path,
    )
    .await
}

pub(super) async fn agent_configuration(request: Request<'_>) -> HandlerOutcome {
    agent_configuration_app::serve(
        &request.state.manager,
        request.route_context.as_ref(),
        &request.envelope.method,
        request.envelope.params,
    )
    .await
}
