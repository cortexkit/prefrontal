use std::{collections::BTreeMap, path::Path};

use futures_util::{stream, StreamExt};
use prefrontal_base::{
    fetch_plan::plan::jcs_digest,
    llm_runner_consumer::{decode_head_reply, session_retention::release_expect_declared},
};
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core_store::{
    project_removal::REVIEW_LIFETIME_MS, quick_sessions::StoredSession, CoreStoreError,
};
use rand_core::{OsRng, RngCore};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    ErrorBody,
};

use super::quick_sessions::live::QuickRuntime;
use crate::{CoreState, ManagerRuntime, RouteContext, RouteSurface};

const REVIEW: &str = "project.removal_review";
const STATUS: &str = "project.removal_status";
const DELETED_CHATS: &str = "project.removal_deleted_chats";
const SCOPE: &str = "this_computer";
/// Magic Context provides this once its `chat.erase` accepts worker and reader
/// chats. Until it does, the review leaves worker chats out of its groups and
/// only counts them in `held` (chats the review saw but doesn't offer).
const MC_WORKER_ERASE: &str = "magic-context-chat-erase-workers/v1";

pub(super) fn handles(method: &str) -> bool {
    matches!(method, REVIEW | STATUS | DELETED_CHATS)
}

pub(super) fn operations() -> impl Iterator<Item = ManagementOperation> {
    [REVIEW, STATUS, DELETED_CHATS]
        .into_iter()
        .map(|name| ManagementOperation {
            name: name.into(),
            kind: ManagementOperationKind::Query,
            description: None,
        })
}

pub(super) async fn serve(
    state: &CoreState,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
) -> HandlerOutcome {
    if method == DELETED_CHATS {
        // A reserved principal is proved at bind. A scoped or paired route
        // acts for a different caller, not for the local module itself.
        let principal = route
            .filter(|route| {
                route.surface == RouteSurface::Management
                    && route.scope.is_none()
                    && !route.harness.starts_with("fed-")
            })
            .and_then(|route| route.principal.as_deref());
        if principal != Some("reserved:occipital") {
            return crate::error_body_outcome(ErrorBody::new(
                "occipital_required",
                "Only Chat Views on this computer can read which project chats were deleted.",
            ));
        }
        return match status::deleted_chats(state, params) {
            Ok(body) => crate::result_outcome(body),
            Err(error) => crate::error_body_outcome(error),
        };
    }
    if !crate::operator_app_authority::operator_app(route.filter(|route| route.scope.is_none())) {
        return crate::error_body_outcome(refusal("operator_carrier_required"));
    }
    if method == STATUS {
        return match status::status(state, params) {
            Ok(body) => crate::result_outcome(body),
            Err(error) => crate::error_body_outcome(error),
        };
    }
    // Building the review needs to persist it even though it is a management query.
    if let Some(evidence) = state.breaker.as_ref() {
        return crate::breaker_refusal(evidence);
    }
    debug_assert_eq!(method, REVIEW);
    let runtime = LiveReview(&state.manager);
    let port: &dyn ReviewPort = &runtime;
    #[cfg(test)]
    let port = state
        ._background_tasks
        .project_removal_fixture
        .get()
        .map_or(port, |fixture| fixture.as_ref());
    match review(state, port, params).await {
        Ok(body) => crate::result_outcome(body),
        Err(error) => crate::error_body_outcome(error),
    }
}

fn refusal(code: &str) -> ErrorBody {
    ErrorBody::new(
        code,
        match code {
            "operator_carrier_required" => "Only the Alfonso apps can review a project removal.",
            "invalid_params" => "Send a valid project ID.",
            _ => "This computer couldn't save the review. Try again.",
        },
    )
}

fn store_error(error: CoreStoreError) -> ErrorBody {
    tracing::warn!(%error, "project removal review store failed");
    refusal("review_unavailable")
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct ChatRef {
    runner: String,
    harness: String,
    session_id: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Revision {
    incarnation: String,
    history_version: u64,
    last_ordinal: u64,
}

impl Revision {
    fn idle_head(head: Value) -> Option<Self> {
        if matches!(
            head["last_run_state"]["state"].as_str(),
            Some("active" | "paused" | "queued" | "waiting")
        ) || !head["released"].is_null()
        {
            return None;
        }
        serde_json::from_value::<Self>(head)
            .ok()
            .filter(|rev| !rev.incarnation.is_empty())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Group {
    QuickSessions,
    WorkerChats,
}

impl Group {
    /// The group id a receipt names in `selected`.
    fn id(self) -> &'static str {
        match self {
            Self::QuickSessions => "quick_sessions",
            Self::WorkerChats => "worker_chats",
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Item {
    chat: ChatRef,
    revision: Revision,
}

#[derive(Deserialize, Serialize)]
struct ReviewedGroup {
    group: Group,
    scope: String,
    label: String,
    counts: BTreeMap<String, usize>,
    items: Vec<Item>,
}

#[derive(Deserialize, Serialize)]
struct KeptReview {
    review_id: String,
    project_id: String,
    computer: String,
    created_at_ms: i64,
    groups: Vec<ReviewedGroup>,
}

impl KeptReview {
    fn reply(&self, digest: &str, held: [usize; 2]) -> Value {
        let groups: Vec<_> = self.groups.iter().map(|group| json!({
            "group": group.group, "scope": group.scope, "label": group.label, "counts": group.counts,
            "chats": group.items.iter().map(|item| &item.chat).collect::<Vec<_>>(),
        })).collect();
        json!({
            "review_id": self.review_id, "review_digest": digest, "computer": self.computer,
            "created_at_ms": self.created_at_ms,
            "expires_at_ms": self.created_at_ms.saturating_add(REVIEW_LIFETIME_MS),
            "groups": groups, "held": {"quick_sessions": held[0], "worker_chats": held[1]},
        })
    }
}

pub(crate) struct Candidate {
    chat: ChatRef,
    source: Source,
}

enum Source {
    Quick(Box<StoredSession>),
    Worker { workdir: String, finished: bool },
}

#[subc_client_rs::async_trait]
pub(crate) trait ReviewPort: Send + Sync {
    fn now_ms(&self) -> i64 {
        prefrontal_base::clock::now_ms()
    }
    fn review_id(&self) -> Result<String, ErrorBody> {
        let mut bytes = [0; 16];
        OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|_| refusal("review_unavailable"))?;
        Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
    }
    async fn worker_erase_supported(&self) -> bool;
    async fn description(&self, candidate: &Candidate) -> Option<Value>;
    async fn head(&self, candidate: &Candidate) -> Option<Value>;
}

struct LiveReview<'a>(&'a ManagerRuntime);

#[subc_client_rs::async_trait]
impl ReviewPort for LiveReview<'_> {
    async fn worker_erase_supported(&self) -> bool {
        self.0
            .daemon_catalog_modules()
            .await
            .is_ok_and(|modules| mc_worker_erase_supported(&modules))
    }

    async fn description(&self, candidate: &Candidate) -> Option<Value> {
        match &candidate.source {
            Source::Quick(row) => {
                let reply = QuickRuntime(self.0)
                    .call(
                        row,
                        &row.runner,
                        json!({"method":"role.describe","params":{}}),
                        false,
                        false,
                    )
                    .await
                    .ok()?;
                Some(reply.get("result").cloned().unwrap_or(reply))
            }
            Source::Worker { .. } => {
                let consumer = self
                    .0
                    .work
                    .llm_runner_consumer_for_placement(&placement(&candidate.chat))
                    .await
                    .ok()?;
                consumer
                    .role_description(consumer.connection_epoch())
                    .await
                    .as_deref()
                    .cloned()
            }
        }
    }

    async fn head(&self, candidate: &Candidate) -> Option<Value> {
        match &candidate.source {
            Source::Quick(row) => {
                let reply = QuickRuntime(self.0)
                    .call(
                        row,
                        &row.runner,
                        json!({"method":"session.head","params":{}}),
                        true,
                        false,
                    )
                    .await
                    .ok()?;
                decode_head_reply(reply.get("result")?.clone()).ok()
            }
            Source::Worker { workdir, .. } => {
                let consumer = self
                    .0
                    .work
                    .llm_runner_consumer_for_placement(&placement(&candidate.chat))
                    .await
                    .ok()?;
                consumer
                    .session_head(Path::new(workdir), &candidate.chat.session_id)
                    .await
                    .ok()
            }
        }
    }
}

fn mc_worker_erase_supported(modules: &[Value]) -> bool {
    modules.iter().any(|entry| {
        entry["module_id"].as_str() == Some("magic-context")
            && entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|provides| {
                    provides
                        .iter()
                        .any(|cap| cap.as_str() == Some(MC_WORKER_ERASE))
                })
    })
}

fn placement(chat: &ChatRef) -> WorkerPlacement {
    WorkerPlacement::new(&chat.runner, Some(&chat.harness))
}

pub(crate) fn spawn_expiry(
    manager: &ManagerRuntime,
    store: std::sync::Arc<prefrontal_core_store::AlfonsoCoreStore>,
) -> tokio::task::JoinHandle<()> {
    manager.spawn_supervised_cadence(
        "project_removal_review_expiry",
        std::time::Duration::from_secs(60 * 60),
        move || {
            let store = store.clone();
            async move {
                match tokio::task::spawn_blocking(move || {
                    store.expire_project_removal_reviews(prefrontal_base::clock::now_ms())
                })
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        store_error(error);
                    }
                    Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                    Err(_) => {}
                }
            }
        },
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReviewRequest {
    project_id: String,
}

async fn review(
    state: &CoreState,
    port: &dyn ReviewPort,
    params: Value,
) -> Result<Value, ErrorBody> {
    let invalid = || refusal("invalid_params").with_detail(json!({"field": "project_id"}));
    let ReviewRequest { project_id } = serde_json::from_value(params).map_err(|_| invalid())?;
    if subc_protocol::scope::validate_project_id(&project_id).is_err() {
        return Err(invalid());
    }
    let computer = state
        .store
        .ensure_local_machine_binding()
        .map_err(|_| refusal("review_unavailable"))?
        .machine_id;
    let mut groups = Vec::new();
    let mut held = [0; 2];
    let mut descriptions = BTreeMap::new();
    let (quick, workers) = state
        .store
        .project_removal_chats(&project_id)
        .map_err(store_error)?;
    let worker_erase_supported = !workers.is_empty() && port.worker_erase_supported().await;
    let quick = quick.into_iter().map(|row| Candidate {
        chat: ChatRef {
            runner: row.runner.clone(),
            harness: row.harness.clone(),
            session_id: row.session.clone(),
        },
        source: Source::Quick(Box::new(row)),
    });
    let workers = workers.into_iter().map(|row| Candidate {
        chat: ChatRef {
            runner: row.runner,
            harness: row.harness,
            session_id: row.session,
        },
        source: Source::Worker {
            workdir: row.workdir,
            finished: row.finished,
        },
    });
    for (index, (group, candidates)) in [
        (Group::QuickSessions, quick.collect::<Vec<_>>()),
        (Group::WorkerChats, workers.collect()),
    ]
    .into_iter()
    .enumerate()
    {
        let mut eligible = Vec::new();
        for candidate in candidates {
            if matches!(candidate.source, Source::Worker { finished, .. } if !finished || !worker_erase_supported)
            {
                held[index] += 1;
                continue;
            }
            let key = (
                candidate.chat.runner.clone(),
                candidate.chat.harness.clone(),
            );
            let supports = match descriptions.entry(key) {
                std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                std::collections::btree_map::Entry::Vacant(entry) => *entry.insert(
                    port.description(&candidate)
                        .await
                        .as_ref()
                        .is_some_and(release_expect_declared),
                ),
            };
            if supports {
                eligible.push(candidate);
            } else {
                held[index] += 1;
            }
        }
        let items = stream::iter(eligible)
            .map(|candidate| async move {
                let revision = Revision::idle_head(port.head(&candidate).await?)?;
                Some(Item {
                    chat: candidate.chat,
                    revision,
                })
            })
            .buffer_unordered(8)
            .collect::<Vec<_>>()
            .await;
        let mut kept = Vec::new();
        for item in items {
            if let Some(item) = item {
                kept.push(item);
            } else {
                held[index] += 1;
            }
        }
        if !kept.is_empty() {
            kept.sort_unstable_by(|a, b| a.chat.cmp(&b.chat));
            let count = kept.len();
            let label = match group {
                Group::QuickSessions => {
                    if count == 1 {
                        "1 quick session chat".to_owned()
                    } else {
                        format!("{count} quick session chats")
                    }
                }
                Group::WorkerChats => {
                    if count == 1 {
                        "1 worker chat".to_owned()
                    } else {
                        format!("{count} worker chats")
                    }
                }
            };
            groups.push(ReviewedGroup {
                group,
                scope: SCOPE.into(),
                label,
                counts: BTreeMap::from([("chats".into(), count)]),
                items: kept,
            });
        }
    }
    let created_at_ms = port.now_ms();
    let kept = KeptReview {
        review_id: port.review_id()?,
        project_id,
        computer,
        created_at_ms,
        groups,
    };
    let body = serde_json::to_value(&kept).expect("review serializes");
    let digest = jcs_digest(&body).map_err(|_| refusal("review_unavailable"))?;
    state
        .store
        .keep_project_removal_review(
            &digest,
            &kept.project_id,
            created_at_ms,
            created_at_ms,
            &body.to_string(),
        )
        .map_err(store_error)?;
    Ok(kept.reply(&digest, held))
}

#[cfg(test)]
mod tests;

mod receipts;
mod status;
pub(crate) use receipts::spawn_receipts;
