use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use prefrontal_base::{catalog_consumer::CatalogConsumer, llm_runner_consumer::session_retention};
use prefrontal_base::{
    persona::quick_session,
    runner_head::{model_moment, ModelRef},
};
use prefrontal_core_store::{
    quick_sessions::{DeleteStep, ListedSession, RequestState, SessionChange, StoredSession},
    AlfonsoCoreStore, CoreStoreError,
};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{HandlerOutcome, RequestCtx};
use subc_protocol::ErrorBody;

use crate::{error_body_outcome, operator_app_authority, result_outcome, CoreState, RouteContext};

mod activity;
pub(super) mod live;
mod lost_changes;
mod lost_opens;
use prefrontal_base::llm_runner_consumer::SpendingWait;
mod model;
pub(crate) mod own_folder;
mod personas;
mod picked_folder;
mod plan;
mod rename;
mod text;
mod turn_failures;
mod watch;
use live::QuickRuntime;
use lost_changes::ChangeFate;
use lost_opens::SendFate;
pub(crate) use text::{check_runner_grant, serve_catalog};

const OPEN: &str = "session.open";
const LIST: &str = "session.list";
pub(crate) const WATCH: &str = "session.watch";
const DELETE: &str = "session.delete";
const RENAME: &str = "session.rename";
const PERSONAS: &str = "session.personas";
const SET_PERSONAS: &str = "session.set_personas";
const SET_MODEL: &str = "session.set_model";

/// The code for an open whose first message may have reached the runner. Unlike a refusal,
/// it tells the app to keep its request: a new one would start a second session.
const OPEN_UNCONFIRMED: &str = "session_open_unconfirmed";

pub(super) use live::host;

pub(super) async fn serve(
    handler: &crate::CoreHandler,
    ctx: RequestCtx,
    state: Arc<CoreState>,
    route: Option<&RouteContext>,
    method: &str,
    params: Value,
    connection: u64,
) -> HandlerOutcome {
    // The person manages quick sessions from any of their devices: this
    // computer's desktop app, a paired app or the paired phone.
    let allowed = operator_app_authority::operator_app(route.filter(|route| route.scope.is_none()));
    if !allowed {
        return error_body_outcome(refusal("operator_carrier_required"));
    }
    if let Some(refusal) = crate::breaker_method_gate(state.breaker.as_ref(), method) {
        return refusal;
    }
    let quick = service(&state);
    if method == WATCH {
        return watch::serve(handler, quick, ctx, connection, params).await;
    }
    let live = QuickRuntime(&state.manager);
    let port: &dyn SessionPort = &live;
    #[cfg(test)]
    let port = quick.fixture.get().map_or(port, |fixture| fixture.as_ref());
    let reply = match method {
        LIST => quick.list(params, port),
        model_moment::COSTS => quick.model_change_costs(params, port).await,
        PERSONAS => quick.personas(params, state.manager.persona.catalog_consumer()),
        SET_PERSONAS => quick.set_personas(params, state.manager.persona.catalog_consumer()),
        RENAME => quick.rename(params, port).await,
        SET_MODEL => {
            // As below: the change goes on when the app's route closes.
            let quick = Arc::clone(quick);
            let manager = state.manager.clone();
            tokio::spawn(async move {
                let live = QuickRuntime(&manager);
                let port: &dyn SessionPort = &live;
                #[cfg(test)]
                let port = quick.fixture.get().map_or(port, |fixture| fixture.as_ref());
                let id = params["id"].as_str().map(str::to_owned);
                let reply = quick.set_model(params, port).await;
                // After most refusals nothing is open, and this ends at once.
                if let Some(id) = id.filter(|_| reply.is_err()) {
                    let quick = Arc::clone(&quick);
                    let manager = manager.clone();
                    tokio::spawn(async move {
                        let live = QuickRuntime(&manager);
                        let port: &dyn SessionPort = &live;
                        #[cfg(test)]
                        let port = quick.fixture.get().map_or(port, |fixture| fixture.as_ref());
                        quick.follow_change(&id, port).await;
                    });
                }
                reply
            })
            .await
            .unwrap_or_else(|_| Err(refusal("session_store_unavailable")))
        }
        OPEN | DELETE => {
            // A disconnected app can recover the answer or find the opened
            // chat in a list. Do not cancel a mutation with the app's route.
            let opening = method == OPEN;
            let quick = Arc::clone(quick);
            let manager = state.manager.clone();
            let work = tokio::spawn(async move {
                let live = QuickRuntime(&manager);
                let port: &dyn SessionPort = &live;
                #[cfg(test)]
                let port = quick.fixture.get().map_or(port, |fixture| fixture.as_ref());
                if opening {
                    let key = params["request_key"].as_str().map(str::to_owned);
                    let reply = quick
                        .open(params, port, manager.persona.catalog_consumer())
                        .await;
                    // After most refusals nothing is pending, and this ends at once.
                    if let Some(key) = key.filter(|_| reply.is_err()) {
                        tokio::spawn(async move {
                            let live = QuickRuntime(&manager);
                            let port: &dyn SessionPort = &live;
                            #[cfg(test)]
                            let port = quick.fixture.get().map_or(port, |fixture| fixture.as_ref());
                            quick.settle_open(&key, port).await;
                        });
                    }
                    reply
                } else {
                    let id = params["id"].as_str().map(str::to_owned);
                    let reply = quick.delete(params, port).await;
                    if let Some(id) = id.filter(|_| reply.is_ok()) {
                        tokio::spawn(async move {
                            let live = QuickRuntime(&manager);
                            let port: &dyn SessionPort = &live;
                            #[cfg(test)]
                            let port = quick.fixture.get().map_or(port, |fixture| fixture.as_ref());
                            quick.cleanup_delete(&id, port).await;
                            if let Some(catalog) = manager.persona.catalog_consumer() {
                                catalog.reclaim_install_material().await;
                            }
                        });
                    }
                    reply
                }
            });
            if opening {
                work.await
                    .unwrap_or_else(|_| Err(refusal(OPEN_UNCONFIRMED)))
            } else {
                deleted_in_time(work).await
            }
        }
        _ => unreachable!("quick session operation"),
    };
    match reply {
        Ok(body) => result_outcome(body),
        Err(error) => error_body_outcome(error),
    }
}

/// Answer a deletion before the app stops waiting. The deletion goes on without
/// the app, also after a restart, and the session watch tells when it's done.
async fn deleted_in_time(deletion: tokio::task::JoinHandle<Reply>) -> Reply {
    const APP_WAITS: Duration = Duration::from_secs(8);
    match tokio::time::timeout(APP_WAITS, deletion).await {
        Ok(reply) => reply.unwrap_or_else(|_| Err(refusal("session_store_unavailable"))),
        Err(_) => Err(refusal("session_delete_waiting")),
    }
}

pub(super) fn service(state: &CoreState) -> &Arc<Service> {
    state
        ._background_tasks
        .quick_sessions
        .get_or_init(|| Arc::new(Service::new(Arc::clone(&state.store))))
}

pub(crate) fn refusal(code: &str) -> ErrorBody {
    let meaning = match code {
        "project_not_found" => "This project isn't registered on this computer.",
        "folder_not_approved" => {
            "That folder isn't one of this project's approved folders on this computer."
        }
        "folder_not_found" => "That folder doesn't exist on this computer. Choose another one, then start the session again.",
        "folder_too_broad" => "That's the whole disk or your whole home folder. Choose a folder inside it, then start the session again.",
        "folder_unavailable" => "That folder didn't answer. If your computer asks whether CortexKit may open it, allow it, then start the session again.",
        "session_needs_folder" => "A quick session works in a folder, and this project has none. Choose a project that has a folder, or no project.",
        "persona_unavailable" => "This kind of session can't start: its persona or a tool it needs isn't available on this computer.",
        "persona_not_installed" => "That persona isn't installed on this computer. Install it from the Catalog, or pick another.",
        "session_persona_archive_missing" => "This session's persona files are no longer on this computer, so it can't continue. Start a new quick session.",
        "host_unavailable" => {
            "The chosen runner can't host a quick session right now."
        }
        "model_unavailable" => "The chosen model isn't offered for this runner.",
        "change_unconfirmed" => "It isn't known yet whether the change arrived. The next answer may already come from the new model. Look again in a minute.",
        OPEN_UNCONFIRMED => "It isn't known yet whether your first message arrived. The session may already be running, so look at the list in a minute before you send it again.",
        "request_key_reused" => {
            "This request key was already used for a different request. Use a new key."
        }
        "operator_carrier_required" => {
            "Quick sessions are managed from the Alfonso apps: this computer's desktop app, a paired app or your phone."
        }
        "session_parts_unsupported" => {
            "A session's first message must be text. Send attachments in the next message."
        }
        "not_a_session" => "Magic Context doesn't treat this chat as a quick session, so it erased nothing.",
        "chat_live" => "The released chat is still finishing its work. Its deletion completes on its own.",
        "session_delete_waiting" => "The program that runs this chat doesn't answer. The chat is deleted as soon as it does. You don't need to delete it again.",
        "session_unknown" => "This session doesn't exist anymore.",
        "invalid_cursor" => "This list cursor isn't valid. Read the list again from the start.",
        "invalid_params" => "The request has missing or invalid fields.",
        "watch_capacity" => "Too many session watches are open. Close one and try again.",
        "session_watch_lagged" => "This watch fell behind. Reconnect it and read the session list again.",
        "scope_not_owned" => "This route doesn't hold this quick session's scope.",
        "project_folder_changing" => prefrontal_core::causes::refusals::projects::PROJECT_FOLDER_CHANGING_TEXT,
        _ => "This quick-session request couldn't be finished. Try again.",
    };
    let mut error = ErrorBody::new(code, meaning);
    if code == "project_folder_changing" {
        error.detail = Some(json!({"group":"wait","retryable":true}));
    }
    error
}

fn store_error(error: CoreStoreError) -> ErrorBody {
    if error.refusal() == Some(prefrontal_core_store::StoreRefusal::ProjectFolderChanging) {
        return refusal("project_folder_changing");
    }
    tracing::warn!(%error, "quick session store operation failed");
    refusal("session_store_unavailable")
}

/// What a failure means once the first message may have arrived: a store that couldn't be
/// read or written says nothing about the message. Every other refusal stays as it is.
fn unconfirmed(error: ErrorBody) -> ErrorBody {
    if error.code == "session_store_unavailable" {
        refusal(OPEN_UNCONFIRMED)
    } else {
        error
    }
}

type Reply = Result<Value, ErrorBody>;

fn selection_facts(mut error: ErrorBody, harness: &str, model: &str) -> ErrorBody {
    let (name, id) = match error.code.as_str() {
        "host_unavailable" => ("program", harness),
        "model_unavailable" => ("model", model),
        _ => return error,
    };
    if !id.is_empty() {
        let detail = error.detail.get_or_insert_with(|| json!({}));
        detail[name] = json!({"id": id});
    }
    error
}

pub(crate) struct Service {
    store: Arc<AlfonsoCoreStore>,
    mutation: Mutex<()>,
    keys: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    changes: tokio::sync::broadcast::Sender<SessionChange>,
    /// Whether each session's run is open, by session id. Kept in memory only:
    /// after a restart nobody can tell until the session's next run event.
    working: Mutex<HashMap<String, bool>>,
    /// How often this process sent the first message of each unfinished open, by
    /// request key.
    first_sends: Mutex<HashMap<String, u64>>,
    #[cfg(test)]
    fixture: std::sync::OnceLock<Arc<dyn SessionPort>>,
}

impl Service {
    pub(crate) fn new(store: Arc<AlfonsoCoreStore>) -> Self {
        Self {
            store,
            mutation: Mutex::new(()),
            keys: Mutex::default(),
            changes: tokio::sync::broadcast::channel(128).0,
            working: Mutex::default(),
            first_sends: Mutex::default(),
            #[cfg(test)]
            fixture: std::sync::OnceLock::new(),
        }
    }

    fn lock_handle(&self, namespace: &str, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut keys = self.keys.lock().expect("quick session locks poisoned");
        keys.retain(|_, lock| lock.strong_count() > 0);
        let slot = keys.entry(format!("{namespace}:{key}")).or_default();
        slot.upgrade().unwrap_or_else(|| {
            let lock = Arc::new(tokio::sync::Mutex::new(()));
            *slot = Arc::downgrade(&lock);
            lock
        })
    }

    pub(crate) async fn lock(
        &self,
        namespace: &str,
        key: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_handle(namespace, key).lock_owned().await
    }

    fn claim(&self, key: &str, method: &str, params: &Value) -> Result<Option<Reply>, ErrorBody> {
        let digest = prefrontal_base::fetch_plan::plan::jcs_digest(params)
            .map_err(|_| refusal("invalid_params"))?;
        match self
            .store
            .claim_quick_session_request(key, method, &digest)
            .map_err(store_error)?
        {
            RequestState::Pending => Ok(None),
            RequestState::Replay(reply) => serde_json::from_str(&reply)
                .map(Some)
                .map_err(|_| refusal("session_store_unavailable")),
            RequestState::Reused => Err(refusal("request_key_reused")),
        }
    }

    fn save(&self, key: &str, reply: Reply) -> Reply {
        self.store
            .save_quick_session_reply(key, &encoded_reply(&reply))
            .map_err(store_error)?;
        reply
    }

    async fn open(
        &self,
        params: Value,
        port: &dyn SessionPort,
        catalog: Option<&CatalogConsumer>,
    ) -> Reply {
        let key = params["request_key"].as_str().map(str::to_owned);
        let sent_before = key.as_deref().is_some_and(|key| self.first_send_saved(key));
        let receipt = match self.open_once(params, port, catalog).await {
            Ok(receipt) => receipt,
            Err(error) => {
                // Also when this attempt failed before its own send, because an earlier
                // one, perhaps of the process before this one, can have arrived.
                let may_have_arrived =
                    sent_before || key.is_some_and(|key| self.first_sends().contains_key(&key));
                return Err(
                    if may_have_arrived && SpendingWait::from_code(&error.code).is_none() {
                        unconfirmed(error)
                    } else {
                        error
                    },
                );
            }
        };
        let id = receipt["id"]
            .as_str()
            .ok_or_else(|| refusal(OPEN_UNCONFIRMED))?;
        Ok(json!({"session": self.listed(id, port).map_err(unconfirmed)?}))
    }

    /// Whether an earlier attempt at request `key` got as far as its first send.
    fn first_send_saved(&self, key: &str) -> bool {
        let row = self.store.pending_quick_session_open(key).ok().flatten();
        row.and_then(|row| self.store.saved_quick_session_first_send(&row.id).ok()?)
            .is_some()
    }

    /// Open the session once and answer with its receipt. The receipt is kept
    /// for good, so that a repeated request never opens a second session. It
    /// names the session and says nothing else of it: the rest changes, and has
    /// to go when the person deletes the session.
    async fn open_once(
        &self,
        params: Value,
        port: &dyn SessionPort,
        catalog: Option<&CatalogConsumer>,
    ) -> Reply {
        let key = request_key(&params)?.to_owned();
        let _request = self.lock("request", &key).await;
        if let Some(reply) = self.claim(&key, OPEN, &params)? {
            return reply;
        }
        if params["message"].get("parts").is_some() {
            return self.save(&key, Err(refusal("session_parts_unsupported")));
        }
        let mut request: Open = match serde_json::from_value(params) {
            Ok(request) => request,
            Err(_) => return self.save(&key, Err(refusal("invalid_params"))),
        };
        if request.message.text.trim().is_empty()
            || request.message.client_message_id.trim().is_empty()
        {
            return self.save(&key, Err(refusal("invalid_params")));
        }
        if request
            .title
            .as_deref()
            .is_none_or(|title| title.trim().is_empty())
        {
            request.title = Some(title_from(&request.message.text));
        }
        let mut row = match self
            .store
            .pending_quick_session_open(&key)
            .map_err(store_error)?
        {
            Some(pending) => pending,
            None => {
                let mut row = match port
                    .resolve_open(&self.store, &key, &request)
                    .await
                    .map_err(|mut error| {
                        if matches!(
                            error.code.as_str(),
                            "folder_not_found" | "folder_not_approved" | "folder_unavailable"
                        ) {
                            if let Some(folder) = request
                                .folder
                                .as_deref()
                                .and_then(|path| std::path::Path::new(path).file_name())
                                .and_then(|name| name.to_str())
                            {
                                let detail = error.detail.get_or_insert_with(|| json!({}));
                                detail["folder"] = json!(folder);
                            }
                        }
                        error
                    }) {
                    Ok(row) => row,
                    // The system can grant folder access after the first attempt times out.
                    Err(error) if error.code == "folder_unavailable" => return Err(error),
                    Err(error) => {
                        return self.save(
                            &key,
                            Err(selection_facts(
                                error,
                                &request.host.harness,
                                &request.model.model,
                            )),
                        )
                    }
                };
                if let Err(error) = quick_session::reserve(catalog, &self.store, &mut row) {
                    return self.save(&key, Err(error));
                }
                row
            }
        };
        if row.restore_folder.is_some() {
            return Err(refusal("folder_not_approved"));
        }
        own_folder::create(&self.store, &row)?;
        let saved = self
            .store
            .saved_quick_session_first_send(&row.id)
            .map_err(store_error)?;
        // An earlier attempt may have reached the runner without telling us.
        let repeated = saved.is_some();
        let send = match saved {
            Some(bytes) => serde_json::from_str::<Value>(&bytes)
                .map_err(|_| refusal("session_store_unavailable"))?,
            None => {
                let plan = match port.prepare(&row, &[]).await {
                    Ok(plan) => plan,
                    Err(error) => {
                        return self.abandon_open(
                            &key,
                            &row,
                            selection_facts(error, &row.harness, &row.model_id),
                        )
                    }
                };
                let send = first_send(&row, &request.message, plan);
                let frozen = self
                    .store
                    .quick_session_first_send(&row.id, &send.to_string())
                    .map_err(store_error)?;
                serde_json::from_str(&frozen).map_err(|_| refusal("session_store_unavailable"))?
            }
        };
        row.context_provider = Some(context_provider(&send)?);
        let plan_id = self.describe_plan(&row, &send, port.now_ms())?;
        self.count_first_send(&key);
        let mut result = port.send(&row, send.clone()).await;
        if !repeated && matches!(result, Err(FirstSendError::BackupUnsupported)) {
            if let Some(retry) = session_retention::without_backup(&send) {
                // The refusal happened before the write. Freeze the downgraded
                // request before dispatch in case its reply is lost.
                self.store
                    .replace_quick_session_first_send(&row.id, &retry.to_string())
                    .map_err(store_error)?;
                self.count_first_send(&key);
                result = port.send(&row, retry).await;
            }
        }
        match result {
            Ok(_) => self.finish_open(&key, &row, plan_id, port),
            // This attempt was refused, perhaps before it reached the runner. That
            // says nothing about an earlier one, so `settle_open` asks the runner.
            Err(
                FirstSendError::Refused(_)
                | FirstSendError::BackupUnsupported
                | FirstSendError::SpendingWaitRefused(_),
            ) if repeated => Err(refusal(OPEN_UNCONFIRMED)),
            // A refusal is final; a lost reply instead keeps the exact request
            // for the next open to replay with the same runner send id.
            // Without one, `settle_open` asks the runner about that id.
            Err(FirstSendError::Refused(error)) => self.abandon_open(
                &key,
                &row,
                selection_facts(error, &row.harness, &row.model_id),
            ),
            Err(FirstSendError::BackupUnsupported) => self.abandon_open(
                &key,
                &row,
                selection_facts(refusal("host_unavailable"), &row.harness, &row.model_id),
            ),
            Err(FirstSendError::Uncertain) => Err(refusal(OPEN_UNCONFIRMED)),
            Err(FirstSendError::FinalUnknown) => self.finish_uncertain_open(&key, &row.id),
            Err(FirstSendError::SpendingWaitPending(kind, wait)) => {
                Err(ErrorBody::new(
                    OPEN_UNCONFIRMED,
                    match kind {
                        SpendingWait::CheckUnavailable => "Spending limits can't be checked right now, so the first message waits. Look at the list in a minute before you send it again.",
                        SpendingWait::Unsettled => "Earlier spending is still being added up, so the first message waits. Look at the list in a minute before you send it again.",
                    },
                )
                .with_detail(json!({"send_awaits":wait})))
            }
            Err(FirstSendError::SpendingWaitRefused(kind)) => {
                // A proven unsent first message can be retried by the app. Do not
                // cache a terminal reply or replay the expired send in this chat.
                self.drop_open(&key, &row)?;
                Err(ErrorBody::new(
                    kind.code(),
                    match kind {
                        SpendingWait::CheckUnavailable => "Spending limits can't be checked right now, so the chat didn't start. Try again in a few minutes.",
                        SpendingWait::Unsettled => "Earlier spending is still being added up, so the chat didn't start. Try again in a minute.",
                    },
                )
                .with_detail(json!({"retryable": true})))
            }
        }
    }

    fn finish_uncertain_open(&self, key: &str, id: &str) -> Reply {
        let error = ErrorBody::new(
            OPEN_UNCONFIRMED,
            "It isn't known whether your first message arrived, because the data of the program that runs this chat was replaced by a restore in the meantime. The message isn't sent again by itself. If you still need an answer, start a new quick session.",
        )
        .with_detail(json!({"id":id}));
        self.store
            .save_quick_session_reply(key, &encoded_reply(&Err(error.clone())))
            .map_err(store_error)?;
        self.first_sends().remove(key);
        Err(error)
    }

    /// Put the session whose first message the runner took in the list.
    fn finish_open(
        &self,
        key: &str,
        row: &StoredSession,
        plan_id: Option<String>,
        port: &dyn SessionPort,
    ) -> Reply {
        if let Some(plan_id) = plan_id {
            self.store
                .mark_session_description_applied(&row.scope, &plan_id, port.now_ms())
                .map_err(store_error)?;
        }
        let receipt = Ok(json!({"id": row.id}));
        self.changed(&row.id, false, || {
            self.store
                .finish_quick_session_open(key, row, &encoded_reply(&receipt), port.now_ms())
        })?;
        self.first_sends().remove(key);
        receipt
    }

    /// Write down what the plan in the first send says about the session, before
    /// the runner can work under it. The send goes out as it is here, and a
    /// retry without a backup carries the same plan.
    fn describe_plan(
        &self,
        row: &StoredSession,
        send: &Value,
        now: i64,
    ) -> Result<Option<String>, ErrorBody> {
        let Some(plan) = send.get("plan").filter(|plan| plan.is_object()) else {
            return Ok(None);
        };
        prefrontal_base::session_description::record_plan(
            &self.store,
            &row.scope,
            Some(row.scope_epoch),
            plan,
            now,
            |_| Ok(Default::default()),
        )
        .map_err(store_error)
    }

    fn abandon_open(&self, key: &str, row: &StoredSession, error: ErrorBody) -> Reply {
        own_folder::remove_empty(&self.store, row)?;
        let reply = Err(error);
        self.forget_open(key, row, Some(&encoded_reply(&reply)))?;
        reply
    }

    fn forget_open(
        &self,
        key: &str,
        row: &StoredSession,
        reply: Option<&str>,
    ) -> Result<(), ErrorBody> {
        {
            let _guard = self
                .mutation
                .lock()
                .expect("quick session publication lock poisoned");
            self.store
                .abandon_quick_session_open(key, reply)
                .map_err(store_error)?;
            self.working().remove(&row.id);
        }
        self.first_sends().remove(key);
        prefrontal_base::scope_owner::scope_set_changed();
        Ok(())
    }

    pub(crate) fn changed(
        &self,
        id: &str,
        deleted: bool,
        commit: impl FnOnce() -> Result<Option<i64>, CoreStoreError>,
    ) -> Result<(), ErrorBody> {
        self.publish_change(id, deleted, || commit().map(|version| ((), version)))
    }

    fn publish_change<R>(
        &self,
        id: &str,
        deleted: bool,
        commit: impl FnOnce() -> Result<(R, Option<i64>), CoreStoreError>,
    ) -> Result<R, ErrorBody> {
        let _guard = self
            .mutation
            .lock()
            .expect("quick session publication lock poisoned");
        let (reply, version) = commit().map_err(store_error)?;
        if let Some(version) = version {
            if deleted {
                self.working().remove(id);
            }
            let _ = self.changes.send(SessionChange {
                version,
                id: id.into(),
                deleted,
            });
        }
        Ok(reply)
    }
}

fn request_key(params: &Value) -> Result<&str, ErrorBody> {
    params["request_key"]
        .as_str()
        .filter(|key| !key.trim().is_empty() && key.len() <= 256)
        .ok_or_else(|| refusal("invalid_params"))
}

fn encoded_reply(reply: &Reply) -> String {
    serde_json::to_string(reply).expect("quick session reply serializes")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Open {
    #[serde(rename = "request_key")]
    _request_key: String,
    project_id: Option<String>,
    folder: Option<String>,
    persona: String,
    model: ModelRef,
    host: Host,
    title: Option<String>,
    message: Message,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Host {
    runner: String,
    harness: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Message {
    text: String,
    client_message_id: String,
}

enum FirstSendError {
    SpendingWaitPending(
        SpendingWait,
        prefrontal_base::llm_runner_consumer::RunnerSendWait,
    ),
    SpendingWaitRefused(SpendingWait),
    Refused(ErrorBody),
    Uncertain,
    FinalUnknown,
    BackupUnsupported,
}

#[subc_client_rs::async_trait]
trait SessionPort: Send + Sync {
    fn now_ms(&self) -> i64 {
        prefrontal_base::clock::now_ms()
    }
    fn computer(&self, store: &AlfonsoCoreStore) -> Result<Value, ErrorBody>;
    async fn resolve_open(
        &self,
        store: &AlfonsoCoreStore,
        key: &str,
        request: &Open,
    ) -> Result<StoredSession, ErrorBody>;
    /// Whether routing offers the row's model for the row's runner.
    async fn offered(&self, row: &StoredSession) -> Result<(), ErrorBody>;
    /// The session's plan. The runner has to declare every group in `needs`.
    async fn prepare(&self, row: &StoredSession, needs: &[&str]) -> Result<Value, ErrorBody>;
    /// Read the runner's model-change capability or costs without preparing a plan.
    async fn model_change_read(&self, row: &StoredSession, method: &str, params: Value) -> Reply;
    /// Send another plan and return when the runner says its model will count.
    async fn change(
        &self,
        row: &StoredSession,
        params: Value,
    ) -> Result<Option<String>, model::ChangeError>;
    /// What became of the change with the number `generation`. Asking changes
    /// nothing.
    async fn change_fate(&self, row: &StoredSession, generation: u64) -> ChangeFate;
    /// The model of the session's next message, if the runner tells it.
    async fn session_model(&self, row: &StoredSession) -> Option<ModelRef>;
    async fn send(&self, row: &StoredSession, params: Value) -> Result<Value, FirstSendError>;
    /// What became of the first send `send_id`. Asking never starts anything.
    async fn first_send_fate(&self, row: &StoredSession, send_id: &str) -> SendFate;
    /// Have Chat Views delete what it keeps of the chat.
    async fn forget_views(&self, row: &StoredSession) -> Result<(), ErrorBody>;
    async fn release_runner(&self, row: &StoredSession) -> Result<(), ErrorBody>;
    async fn erase_context(&self, row: &StoredSession) -> Result<(), ErrorBody>;
    async fn release_scope(&self) -> Result<(), ErrorBody>;
}

/// The start of the person's first message, on one line and cut at a word.
/// `text` isn't blank.
fn title_from(text: &str) -> String {
    const MAX_CHARS: usize = 60;
    let line = text
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or_default();
    let line = line.split_whitespace().collect::<Vec<_>>().join(" ");
    let Some((end, _)) = line.char_indices().nth(MAX_CHARS) else {
        return line;
    };
    // Keep a word that ends exactly at the limit. A text without spaces, such
    // as Chinese or a long address, is cut at the limit itself.
    let cut = &line[..end];
    let cut = match (line[end..].starts_with(' '), cut.rfind(' ')) {
        (false, Some(space)) if space > 0 => &cut[..space],
        _ => cut,
    };
    format!("{}…", cut.trim_end_matches([' ', ',', ';', ':', '.', '-']))
}

fn first_send(row: &StoredSession, message: &Message, plan: Value) -> Value {
    let mut params = json!({
        "send_id": format!("quick-session-{}", blake3::hash(row.open_request_key.as_bytes()).to_hex()),
        "client_message_id": message.client_message_id,
        "prompt": message.text,
        "plan": plan,
        (session_retention::POLICY_FIELD): session_retention::head_policy(),
    });
    if row.runner == "broca" {
        params["session_class"] = json!("head");
    }
    params
}

/// The module that the plan in a first send names for the chat's context.
fn context_provider(send: &Value) -> Result<String, ErrorBody> {
    send["plan"]["compaction_item"]["provider"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| refusal("persona_unavailable"))
}

/// The stored model in the same shape `agent.hire` takes and returns:
/// `{provider, model, variant?, service_tier?}`. The store holds the
/// validated parts; unknown tier spellings fall back to no tier, which runs
/// as standard.
pub(super) fn row_model(row: &StoredSession) -> ModelRef {
    stored_model(
        &row.model_provider,
        &row.model_id,
        row.model_variant.as_deref(),
        row.model_service_tier.as_deref(),
    )
}

fn stored_model(
    provider: &str,
    model: &str,
    variant: Option<&str>,
    tier: Option<&str>,
) -> ModelRef {
    ModelRef {
        provider: provider.into(),
        model: model.into(),
        variant: variant.map(str::to_owned),
        service_tier: tier.and_then(|tier| serde_json::from_value(json!(tier)).ok()),
    }
}

/// How the store spells the service tier of `model`.
fn stored_tier(model: &ModelRef) -> Option<String> {
    model.service_tier.as_ref().map(|tier| {
        serde_json::to_value(tier)
            .expect("quick session service tier serializes")
            .as_str()
            .expect("service tier serializes as a string")
            .to_owned()
    })
}

fn session_value(row: &ListedSession, computer: &Value) -> Value {
    let model = stored_model(
        &row.model_provider,
        &row.model_id,
        row.model_variant.as_deref(),
        row.model_service_tier.as_deref(),
    );
    let mut value = json!({
        "id": row.id, "folder": row.folder, "persona": row.persona,
        "persona_version": row.persona_version, "persona_incarnation": row.persona_incarnation,
        "model": serde_json::to_value(model).expect("quick session model serializes"),
        "runner": row.runner, "harness": row.harness, "session": row.session,
        "computer": computer, "created_at_ms": row.created_at_ms,
        "open_request_key": row.open_request_key,
    });
    if let Some(project_id) = &row.project_id {
        value["project_id"] = json!(project_id);
    }
    if row.own_folder {
        value["own_folder"] = json!(true);
    }
    if let Some(title) = &row.person_title {
        value["title"] = json!(title);
        value["title_by"] = json!("person");
        if let Some(automatic) = &row.title {
            value["auto_title"] = json!(automatic);
        }
    } else if let Some(title) = &row.title {
        value["title"] = json!(title);
    }
    value
}

mod lifecycle;
pub(in crate::app_operation) use lifecycle::cleanup_after_removal;
pub(crate) use lifecycle::resume_unfinished;
#[cfg(test)]
mod tests;
