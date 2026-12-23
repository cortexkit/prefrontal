//! Awaited-work route ingress and worker lifecycle guards.

use std::sync::Arc;

pub use cortexkit_role_agent_orchestrator::AWAITED_WORK_CARD;
use cortexkit_role_agent_orchestrator::{
    errors::{Code, Refusal},
    ops,
    request::Request,
    AWAITED_WORK, REQUIRED_OPS, ROLE, VERSION,
};
use cortexkit_role_tool_provider::describe::{Major, RoleDescribe};
use prefrontal_core::manager::{canonical::CanonicalMessage, ManagerTaskStore};
use prefrontal_core_store::{awaited_work::AwaitedWorkWrite, AlfonsoCoreStore};
use serde::Serialize;
use serde_json::Value;
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    scope::{ScopeKind, ScopeStamp},
    Principal,
};

pub mod approvals;
pub(crate) mod delivery;
pub(crate) mod module_gone;
pub(crate) mod unconfirmed_results;
pub(crate) mod visibility;

const ROLE_DESCRIBE: &str = cortexkit_role_tool_provider::ops::ROLE_DESCRIBE;

/// Resolve a worker by durable task ID, not the session that opened its item.
/// `None` means leave the notice pending: do not start a run, stamp delivery,
/// or immediately retry. Recheck before transport admission and after revival.
pub fn worker_delivery_session(store: &AlfonsoCoreStore, task_id: &str) -> Option<String> {
    let task = store.get_task(task_id).ok().flatten()?;
    let session = task
        .session_id
        .as_deref()
        .filter(|session| !session.is_empty())?;
    if task.finalized_at.is_some()
        || !matches!(
            task.task_state.as_deref().unwrap_or(&task.status_snapshot),
            "running" | "starting"
        )
        || store.is_task_paused(task_id).unwrap_or(true)
        || crate::work_run_state::broca_context_overflow_stop(&task).is_some()
    {
        return None;
    }
    if crate::task_lifecycle::work_session_items::broca_context_revival(
        task.progress_json.as_deref(),
    )
    .is_some_and(|revival| revival.delivery_pending || revival.new_session != session)
    {
        return None;
    }
    task.session_id
}

fn worker_delivery_admission_session(store: &AlfonsoCoreStore, task_id: &str) -> Option<String> {
    use crate::work_run_state::{overflow_stop_record, stored_worker_substrate};

    let task = store.awaited_worker_candidate(task_id).ok().flatten()?;
    let progress = task.progress_json.as_deref();
    if stored_worker_substrate(task.substrate.as_deref(), task.model_json.as_deref())
        .is_llm_runner()
        && progress
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|progress| {
                overflow_stop_record(&progress, Some(&task.session_id)).is_some()
            })
    {
        return None;
    }
    if crate::task_lifecycle::work_session_items::broca_context_revival(progress)
        .is_some_and(|revival| revival.delivery_pending || revival.new_session != task.session_id)
    {
        return None;
    }
    Some(task.session_id)
}

pub(crate) fn holds_stall_reminders(store: &AlfonsoCoreStore, task_id: &str, now: i64) -> bool {
    store
        .awaited_work_holds_reminders(task_id, now)
        .unwrap_or(true)
}

/// Returns the ended run's idle clock so the inbox can start a turn carrying a
/// late awaited result. This also applies after `submit_result`: completion can
/// handle results that have landed, but it cannot deliver an inbox item.
pub(crate) fn idle_result_turn_since(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> Option<i64> {
    if task.task_state.as_deref() != Some("running") || task.finalized_at.is_some() {
        return None;
    }
    let state = crate::work_run_state::parse_llm_runner_run_state(task);
    let ended = state.current_ended_run()?;
    if state.holds_ended_run() {
        return None;
    }
    Some(ended.since_ms)
}

// A notice, user prompt or compaction after delivery is not a worker turn.
pub(crate) fn worker_turn_watermark(messages: &[CanonicalMessage]) -> Option<i64> {
    messages
        .iter()
        .filter_map(|m| {
            (m.role == "assistant" && !m.notice && !m.is_compaction && m.error.is_none())
                .then_some(m.created_at)
        })
        .max()
}

pub(crate) fn worker_run_opened_at(
    page: &crate::llm_runner_consumer::LlmRunnerReadPage,
    run_id: &str,
    task_start: i64,
) -> Option<i64> {
    let opener = page
        .messages
        .iter()
        .find(|m| m.delivery_origin.run_id() == Some(run_id))?;
    // A notice that starts a turn can write a system entry before the user
    // entry. Use the acceptance time, not when Broca later wrote that notice.
    let at = if opener.notice && matches!(opener.role.as_str(), "system" | "user") {
        opener.delivery_origin.accepted_at_ms()
    } else if !opener.notice && opener.role == "user" {
        opener.created_at_ms
    } else {
        None
    }?;
    (at >= task_start).then_some(at)
}

pub(crate) fn before_mason_submit<'a>(
    page: &'a crate::llm_runner_consumer::LlmRunnerReadPage,
    run_id: &str,
    turn_at: i64,
) -> Vec<(&'a str, i64)> {
    use crate::llm_runner_consumer::LlmRunnerReadPagePart;
    use prefrontal_core::manager::canonical::CanonicalPart;

    let in_run = |m: &&crate::llm_runner_consumer::LlmRunnerReadPageMessage| {
        m.delivery_origin.run_id() == Some(run_id)
    };
    let Some(declaration) = page.messages.iter().filter(in_run).rev().find(|m| {
        m.role == "assistant" && !m.notice && m.parts.iter().any(|part| {
            matches!(part, LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { name, .. })
                    if name == crate::structured_output::SUBMIT_RESULT_TOOL)
        })
    }) else {
        return Vec::new();
    };
    page.messages
        .iter()
        .filter(in_run)
        .filter(|m| m.ordinal < declaration.ordinal)
        .flat_map(|m| {
            let origin = &m.delivery_origin;
            let own_entry = m
                .notice
                .then_some(())
                .and_then(|_| origin.send_id().zip(origin.accepted_at_ms()));
            let carried = origin.carried_notice_send_ids().filter_map(|id| {
                (m.role == "tool")
                    .then_some(id)
                    .zip(origin.accepted_at_ms().or(m.created_at_ms))
            });
            own_entry.into_iter().chain(carried)
        })
        .filter(|(_, presented_at)| *presented_at < turn_at)
        .collect()
}

pub fn operations() -> impl Iterator<Item = ManagementOperation> {
    std::iter::once(ROLE_DESCRIBE)
        .chain(REQUIRED_OPS.iter().copied())
        .map(|name| ManagementOperation {
            name: name.into(),
            kind: if matches!(name, ROLE_DESCRIBE | ops::AWAITED_WORK_LIST) {
                ManagementOperationKind::Query
            } else {
                ManagementOperationKind::Mutate
            },
            description: None,
        })
}

fn describes_role() -> RoleDescribe {
    RoleDescribe::new(
        vec![Major {
            version: format!("{ROLE}/{VERSION}"),
            ops: REQUIRED_OPS.iter().map(|op| (*op).to_owned()).collect(),
            stability: "alpha".to_owned(),
        }],
        env!("CARGO_PKG_VERSION"),
    )
    .with_capabilities(vec![AWAITED_WORK.to_owned(), AWAITED_WORK_CARD.to_owned()])
}

#[derive(Clone, Copy)]
pub struct Route<'a> {
    pub principal: Option<&'a Principal>,
    pub scope: Option<&'a ScopeStamp>,
    pub module_id: &'a str,
}

pub async fn serve(
    method_hint: Option<&str>,
    body: &[u8],
    route: Route<'_>,
    store: &Arc<AlfonsoCoreStore>,
    now: i64,
) -> Option<HandlerOutcome> {
    if method_hint == Some(ROLE_DESCRIBE) {
        return Some(reply(&describes_role()));
    }
    if !is_awaited_work(method_hint, body) {
        return None;
    }

    let Some(Principal::Reserved { module_id }) = route.principal else {
        return Some(refuse(Refusal::new(
            Code::CallerNotModule,
            "awaited_work accepts calls only from a module on its own route to prefrontal. This call carried no module identity.",
        )));
    };
    // The generic management decoder only supplies a routing hint. Decode the
    // original bytes so it cannot erase extra members or supply missing params.
    let request = match serde_json::from_slice::<Request>(body) {
        Ok(request) => request,
        Err(error) => {
            return Some(refuse(Refusal::new(
                Code::InvalidParams,
                format!("request: {error}"),
            )))
        }
    };
    if let Err(refusal) = request.validate() {
        return Some(refuse(refusal));
    }

    let scope = route
        .scope
        .filter(|scope| {
            matches!(&request, Request::Open(_))
                && matches!(&scope.owner, Principal::Reserved { module_id }
                    if module_id == route.module_id)
        })
        .cloned();
    let module_id = module_id.clone();
    let store = Arc::clone(store);
    Some(
        tokio::task::spawn_blocking(move || {
            handle(&store, &module_id, scope.as_ref(), request, now)
        })
        .await
        .unwrap_or_else(internal_error),
    )
}

fn is_awaited_work(method_hint: Option<&str>, body: &[u8]) -> bool {
    // App reads use the management handler, not the module's write protocol.
    let in_namespace =
        |method: &str| method.starts_with("awaited_work.") && !approvals::handles(method);
    if let Some(method) = method_hint {
        return in_namespace(method);
    }

    // Even a positional envelope with an awaited-work method belongs here, so
    // the closed request decoder can refuse it rather than another surface.
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .is_some_and(|value| {
            value
                .get("method")
                .or_else(|| value.get(0))
                .and_then(serde_json::Value::as_str)
                .is_some_and(in_namespace)
        })
}

fn handle(
    store: &AlfonsoCoreStore,
    module_id: &str,
    scope: Option<&ScopeStamp>,
    request: Request,
    now: i64,
) -> HandlerOutcome {
    match request {
        // The store resolves the owner and checks the module instance, session
        // liveness, and open-item limit in one transaction, without a runtime lock.
        Request::Open(params) => written(match scope {
            Some(scope) if scope.kind == ScopeKind::Ephemeral => store
                .open_awaited_work_from_run_scope(
                    module_id,
                    &scope.scope_ref,
                    scope.scope_epoch,
                    &params,
                    now,
                ),
            _ => store.open_awaited_work(
                module_id,
                scope
                    .filter(|scope| matches!(scope.kind, ScopeKind::Head | ScopeKind::Worker))
                    .map(|scope| scope.scope_ref.as_str()),
                &params,
                now,
            ),
        }),
        Request::Finish(params) => written(store.finish_awaited_work(module_id, &params, now)),
        Request::Progress(params) => written(store.progress_awaited_work(module_id, &params)),
        Request::Cancel(params) => written(store.cancel_awaited_work(module_id, &params, now)),
        Request::Sync(params) => written(store.sync_awaited_work(module_id, &params, now)),
        Request::List(_) => store
            .list_awaited_work(module_id)
            .map_or_else(internal_error, |value| reply(&value)),
        _ => refuse(Refusal::new(
            Code::InvalidParams,
            "method: unsupported awaited-work operation",
        )),
    }
}

fn written<T: Serialize>(result: AwaitedWorkWrite<T>) -> HandlerOutcome {
    match result {
        Ok(Ok(value)) => reply(&value),
        Ok(Err(refusal)) => refuse(refusal),
        Err(error) => internal_error(error),
    }
}

fn reply(value: &impl Serialize) -> HandlerOutcome {
    serde_json::to_vec(value).map_or_else(internal_error, HandlerOutcome::Response)
}

fn refuse(refusal: Refusal) -> HandlerOutcome {
    let code = refusal.code.as_str().to_owned();
    let message = refusal.message;
    match refusal.detail {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        },
        None => HandlerOutcome::Error { code, message },
    }
}

fn internal_error(error: impl std::fmt::Display) -> HandlerOutcome {
    tracing::error!(%error, "awaited-work handler failed");
    HandlerOutcome::Error {
        code: "internal_error".into(),
        message: "prefrontal hit an internal error serving this awaited_work call. Retry it unchanged: a repeat of a call that already took effect gets the same answer.".into(),
    }
}

#[cfg(test)]
mod tests;
