//! Admission and runner epoch fences for project folder changes.

mod driver;
mod runner;
#[cfg(test)]
mod tests;

use std::{collections::BTreeMap, path::Path, time::Duration};

use prefrontal_core_store::{
    folder_change::{
        FolderChange, FolderChangeChat, FolderChangeChatKind, FolderChangeOutcome,
        HoldProjectFolder,
    },
    CoreStoreError,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::{
    error_body_outcome, result_outcome, CoreState, HandlerOutcome, RouteContext, RouteSurface,
};
use prefrontal_core::causes::{folder_follow as causes, Cause};
use runner::{Chat, FolderRunner, Head};

pub(super) use driver::spawn;
pub(super) const CHECK: &str = "project.folder_check";
pub(super) const HOLD: &str = "project.folder_hold";

// Serialize asynchronous proof and recovery of a hold. Admission of new work
// is decided by the store transaction, not by this lock.
static HOLD_PROOF: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static HOLD_CHANGED: tokio::sync::Notify = tokio::sync::Notify::const_new();

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Check {
    project_id: String,
    root: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hold {
    project_id: String,
    root: String,
    request_key: String,
}

fn valid(project: &str, root: &str) -> bool {
    !project.is_empty()
        && Path::new(root).is_absolute()
        && !Path::new(root)
            .components()
            .any(|part| part == std::path::Component::ParentDir)
}

fn bad_params() -> ErrorBody {
    ErrorBody::new("invalid_params", "Send project_id and root, and for a hold a request_key. root is an absolute path without \"..\".")
}

fn store_error(error: CoreStoreError) -> ErrorBody {
    if error.refusal() == Some(prefrontal_core_store::StoreRefusal::IdempotencyConflict) {
        return ErrorBody::new(
            "request_key_conflict",
            "This request_key was used for another project or folder. Take a new one.",
        );
    }
    tracing::warn!(%error, "project folder change store operation failed");
    ErrorBody::new(
        "store_error",
        "Agent Coordination couldn't use its records just now. Try again with the same request.",
    )
}

fn busy(reason: &str) -> ErrorBody {
    let text = match reason {
        "chats_changed" => "A chat came, went or changed during the check. Try again.",
        "hold_expired" => "This hold ran out before the change was made, so the chats are back in the old folder. Hold again with a new request_key.",
        "hold_taken_back" => "This hold was taken back, and the chats are back in the old folder. Hold again with a new request_key.",
        _ => "The last change of this project's folder isn't finished yet. Try again in a minute.",
    };
    let mut error = ErrorBody::new("busy", text);
    error.detail = Some(if matches!(reason, "hold_expired" | "hold_taken_back") {
        json!({"reason":reason})
    } else {
        json!({"reason":reason,"retryable":true})
    });
    error
}

fn operation_caller(route: Option<&RouteContext>, method: &str) -> bool {
    let route =
        route.filter(|route| route.surface == RouteSurface::Management && route.scope.is_none());
    route.is_some_and(|route| {
        prefrontal_core_module::agent_move::caller_admitted(route.carrier.as_ref())
    }) || (method == CHECK && crate::operator_app_authority::operator_app(route))
}

pub(super) async fn serve(
    state: &CoreState,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
) -> HandlerOutcome {
    serve_with(state, route, method, params, state.manager.as_ref()).await
}

async fn serve_with(
    state: &CoreState,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
    runner: &dyn FolderRunner,
) -> HandlerOutcome {
    if !operation_caller(route, method) {
        return error_body_outcome(ErrorBody::new(
            "caller_forbidden",
            "Only Fonsos and Projects may hold a project's folder. The apps may ask for the check.",
        ));
    }
    let reply = match method {
        CHECK => match serde_json::from_value::<Check>(params) {
            Ok(req) if valid(&req.project_id, &req.root) => {
                check(state, &req.project_id, &req.root, false, runner)
                    .await
                    .map(CheckResult::reply)
            }
            _ => Err(bad_params()),
        },
        HOLD => match serde_json::from_value::<Hold>(params) {
            Ok(req) if valid(&req.project_id, &req.root) && !req.request_key.is_empty() => {
                let registry_enabled = state
                    .manager
                    .projects_registry_config
                    .lock()
                    .expect("projects config poisoned")
                    .enabled;
                if registry_enabled {
                    let project = req.project_id.clone();
                    let reply = hold(state, req, runner).await;
                    log_refused_hold(&project, &reply);
                    reply
                } else {
                    Err(ErrorBody::new(
                        "projects_unavailable",
                        "Projects are switched off in Agent Coordination's settings, so no chat can follow a folder.",
                    ))
                }
            }
            _ => Err(bad_params()),
        },
        _ => unreachable!("only declared folder operations reach this handler"),
    };
    match reply {
        Ok(body) => result_outcome(body),
        Err(error) => error_body_outcome(error),
    }
}

/// The app shows the person a sentence without the chat or the reason when it doesn't know them.
fn log_refused_hold(project_id: &str, reply: &Result<Value, ErrorBody>) {
    let reasons = match reply {
        Ok(reply) if reply["held"] != true => reply["blocked"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| {
                let chat = row["agent_id"].as_str().or(row["session_id"].as_str());
                let code = row["causes"][0]["code"].as_str().unwrap_or("unknown");
                format!("{}: {code}", chat.unwrap_or("work"))
            })
            .collect::<Vec<_>>()
            .join(", "),
        Err(error) if error.code == "busy" => error
            .detail
            .as_ref()
            .and_then(|detail| detail["reason"].as_str())
            .unwrap_or("busy")
            .to_owned(),
        _ => return,
    };
    tracing::info!(project_id, %reasons, "a project's folder was not held for a move");
}

struct CheckResult {
    chats: usize,
    blocked: Vec<Value>,
    members: Vec<FolderChangeChat>,
}

impl CheckResult {
    fn reply(self) -> Value {
        json!({"ready": self.blocked.is_empty(), "chats": self.chats, "blocked": self.blocked})
    }

    fn work(&mut self, count: usize) {
        if count > 0 {
            self.blocked.push(json!({"kind":"work", "count":count,
                "causes":[causes::work_running(count as u64)]}));
        }
    }
}

async fn check(
    state: &CoreState,
    project: &str,
    root: &str,
    turns: bool,
    runner: &dyn FolderRunner,
) -> Result<CheckResult, ErrorBody> {
    let members = state
        .store
        .project_folder_chats(project, root)
        .map_err(store_error)?;
    let moving = state
        .store
        .project_folder_moving_chats(project, root)
        .map_err(store_error)?;
    let count = state
        .store
        .project_folder_active_work(project, root)
        .map_err(store_error)?;
    let mut result = CheckResult {
        chats: members.len(),
        blocked: Vec::new(),
        members,
    };
    let chats = result
        .members
        .iter()
        .map(|member| Chat::load(&state.store, member))
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_error)?;
    let describes = describe_chats(runner, &chats).await;
    let mut check_turns = Vec::new();
    for chat in &chats {
        let is_moving =
            chat.kind == FolderChangeChatKind::Head && moving.iter().any(|row| row.id == chat.id);
        let support = chat
            .program_key()
            .and_then(|key| describes.get(&key))
            .copied()
            .flatten();
        let mut found: Vec<Cause> = if is_moving {
            vec![causes::chat_moving()]
        } else {
            Vec::new()
        };
        found.extend(match support {
            None => Some(chat.not_running()),
            Some(false) => Some(chat.too_old()),
            Some(true) => None,
        });
        if found.is_empty() && turns {
            check_turns.push(chat);
        } else if !found.is_empty() {
            result.blocked.push(chat.blocked(found));
        }
    }
    result
        .blocked
        .extend(probe_heads(runner, check_turns).await);
    result.work(count);
    Ok(result)
}

async fn describe_chats<'a>(
    runner: &dyn FolderRunner,
    chats: &'a [Chat],
) -> BTreeMap<(&'a str, &'a str), Option<bool>> {
    let mut describes = BTreeMap::new();
    for chat in chats {
        if let Some(key) = chat.program_key() {
            describes.entry(key).or_insert(chat);
        }
    }
    futures_util::future::join_all(describes.into_iter().map(|(key, chat)| async move {
        (
            key,
            tokio::time::timeout(PROBE_TIMEOUT, runner.describe(chat))
                .await
                .ok()
                .flatten(),
        )
    }))
    .await
    .into_iter()
    .collect()
}

async fn probe_heads(runner: &dyn FolderRunner, chats: Vec<&Chat>) -> Vec<Value> {
    futures_util::future::join_all(chats.into_iter().map(|chat| async move {
        match tokio::time::timeout(PROBE_TIMEOUT, runner.head(chat))
            .await
            .unwrap_or(Head::Unavailable)
        {
            Head::Clear => None,
            Head::Running => Some(chat.blocked(vec![causes::turn_running()])),
            Head::Unavailable => Some(chat.blocked(vec![chat.not_running()])),
        }
    }))
    .await
    .into_iter()
    .flatten()
    .collect()
}

fn replay(change: &FolderChange) -> Option<Result<Value, ErrorBody>> {
    if let Some(refusal) = &change.refusal {
        return Some(Ok(refusal.clone()));
    }
    if change.releasing || change.outcome == Some(FolderChangeOutcome::Released) {
        return Some(Err(busy(
            change
                .release_reason
                .as_deref()
                .unwrap_or("hold_taken_back"),
        )));
    }
    change.confirmed_at_ms.map(|_| {
        Ok(json!({"held":true, "chats":change.chat_count, "held_until_ms":change.held_until_ms}))
    })
}

async fn hold(state: &CoreState, req: Hold, runner: &dyn FolderRunner) -> Result<Value, ErrorBody> {
    let _proof = HOLD_PROOF.lock().await;
    let already = state
        .store
        .folder_change_for_request(&req.project_id, &req.root, &req.request_key)
        .map_err(store_error)?;
    let resumed = already.is_some();
    let change = if let Some(change) = already {
        change
    } else {
        let mut result = check(state, &req.project_id, &req.root, true, runner).await?;
        if !result.blocked.is_empty() {
            return Ok(result.reply());
        }
        match state
            .store
            .hold_project_folder_with_chats(
                &req.project_id,
                &req.root,
                &req.request_key,
                runner.now_ms(),
                Some(&result.members),
            )
            .map_err(store_error)?
        {
            HoldProjectFolder::Held(change) => {
                HOLD_CHANGED.notify_one();
                change
            }
            HoldProjectFolder::StillRewriting { .. } => return Err(busy("rewrite_pending")),
            HoldProjectFolder::ChatsChanged => return Err(busy("chats_changed")),
            HoldProjectFolder::WorkRunning { count } => {
                result.work(count);
                return Ok(result.reply());
            }
            HoldProjectFolder::ChatsMoving { chats } => {
                for member in chats {
                    let chat = Chat::load(&state.store, &member).map_err(store_error)?;
                    result
                        .blocked
                        .push(chat.blocked(vec![causes::chat_moving()]));
                }
                return Ok(result.reply());
            }
        }
    };
    if let Some(reply) = replay(&change) {
        if change.releasing && change.ended_at_ms.is_none() {
            state
                .store
                .release_project_folder(change.id, crate::now_ms() as i64)
                .map_err(store_error)?;
            HOLD_CHANGED.notify_one();
        }
        return reply;
    }
    if runner.now_ms() >= change.held_until_ms {
        state
            .store
            .expire_project_folder(change.id, runner.now_ms())
            .map_err(store_error)?;
        HOLD_CHANGED.notify_one();
        return Err(busy("hold_expired"));
    }
    let members = state
        .store
        .folder_change_chats(change.id)
        .map_err(store_error)?;
    let chats = members
        .iter()
        .map(|member| Chat::load(&state.store, member))
        .collect::<Result<Vec<_>, _>>()
        .map_err(store_error)?;
    let mut preflight = Vec::new();
    let mut probes = Vec::new();
    if resumed || change.request_key != req.request_key {
        let describes = describe_chats(runner, &chats).await;
        for chat in &chats {
            match chat
                .program_key()
                .and_then(|key| describes.get(&key))
                .copied()
                .flatten()
            {
                None => preflight.push(chat.blocked(vec![chat.not_running()])),
                Some(false) => preflight.push(chat.blocked(vec![chat.too_old()])),
                Some(true) => probes.push(chat),
            }
        }
    } else {
        probes.extend(&chats);
    }
    preflight.extend(probe_heads(runner, probes).await);
    let blocked = preflight;
    if !blocked.is_empty() {
        let response = CheckResult {
            chats: change.chat_count as usize,
            blocked,
            members,
        }
        .reply();
        state
            .store
            .refuse_project_folder(change.id, runner.now_ms(), &response)
            .map_err(store_error)?;
        HOLD_CHANGED.notify_one();
        prefrontal_base::scope_owner::scope_set_changed();
        return Ok(response);
    }
    let change = state
        .store
        .confirm_project_folder(change.id, runner.now_ms())
        .map_err(store_error)?;
    HOLD_CHANGED.notify_one();
    Ok(json!({"held":true,"chats":change.chat_count,"held_until_ms":change.held_until_ms}))
}

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
