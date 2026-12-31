use super::*;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::restored::RestoredQuickFolder;

impl Service {
    pub(super) fn list(&self, params: Value, port: &dyn SessionPort) -> Reply {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct List {
            project_id: Option<String>,
            limit: Option<u32>,
            cursor: Option<String>,
        }
        let input: List = serde_json::from_value(params).map_err(|_| refusal("invalid_params"))?;
        let limit = input.limit.unwrap_or(50);
        if !(1..=200).contains(&limit) {
            return Err(refusal("invalid_params"));
        }
        let before = input
            .cursor
            .as_deref()
            .map(|cursor| {
                let bytes = URL_SAFE_NO_PAD
                    .decode(cursor)
                    .map_err(|_| refusal("invalid_cursor"))?;
                let (project, ms, id): (Option<String>, i64, String) =
                    serde_json::from_slice(&bytes).map_err(|_| refusal("invalid_cursor"))?;
                if project != input.project_id || !id.starts_with("qs_") {
                    return Err(refusal("invalid_cursor"));
                }
                Ok((ms, id))
            })
            .transpose()?;
        let rows = self
            .store
            .list_quick_sessions(
                input.project_id.as_deref(),
                before.as_ref().map(|(ms, id)| (*ms, id.as_str())),
                limit + 1,
            )
            .map_err(store_error)?;
        let computer = port.computer(&self.store)?;
        let sessions = rows
            .iter()
            .take(limit as usize)
            .map(|row| self.listed_value(row, &computer))
            .collect::<Vec<_>>();
        let mut reply = json!({"sessions":sessions});
        if rows.len() > limit as usize {
            let last = &rows[limit as usize - 1];
            let cursor = json!([input.project_id, last.created_at_ms, last.id]);
            reply["next_cursor"] = json!(URL_SAFE_NO_PAD.encode(cursor.to_string()));
        }
        Ok(reply)
    }

    /// The session as a list shows it, for the answers that name one session.
    pub(super) fn listed(&self, id: &str, port: &dyn SessionPort) -> Reply {
        let row = self
            .store
            .listed_quick_session(id)
            .map_err(store_error)?
            .ok_or_else(|| refusal("session_unknown"))?;
        Ok(self.listed_value(&row, &port.computer(&self.store)?))
    }

    pub(super) fn listed_value(&self, row: &ListedSession, computer: &Value) -> Value {
        let mut value = session_value(row, computer);
        self.add_activity(&mut value, row);
        value
    }

    pub(super) async fn delete(&self, params: Value, port: &dyn SessionPort) -> Reply {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Delete {
            #[serde(rename = "request_key")]
            _request_key: String,
            id: String,
        }
        let key = request_key(&params)?.to_owned();
        let _request = self.lock("request", &key).await;
        if let Some(reply) = self.claim(&key, DELETE, &params)? {
            return reply;
        }
        let input: Delete = match serde_json::from_value(params) {
            Ok(input) => input,
            Err(_) => return self.save(&key, Err(refusal("invalid_params"))),
        };
        self.finish_delete(&key, &input.id, port).await
    }

    pub(super) async fn finish_delete(&self, key: &str, id: &str, port: &dyn SessionPort) -> Reply {
        let _session = self.lock("session", id).await;
        let deleted = Ok(json!({"deleted":true}));
        let Some(mut row) = self.session_for_deletion(id)? else {
            return self.save(key, deleted);
        };
        if row.restore_folder.is_some() {
            // Its project may never come back to this computer, and a deletion doesn't need it.
            let session = RestoredQuickFolder {
                id: row.id,
                project: row.project_id,
                folder: row.folder,
                scope_epoch: row.scope_epoch,
                own: true,
            };
            if let Some(folder) = own_folder::create_restored(&self.store, &session)
                .map_err(|error| own_folder::folder_error(id, error))?
            {
                self.changed(id, false, || {
                    self.store.bind_restored_quick_folder(&session, &folder)
                })?;
                prefrontal_core_module::scope_owner::scope_set_changed();
            }
            row = match self.session_for_deletion(id)? {
                Some(row) => row,
                None => return self.save(key, deleted),
            };
        }
        self.store
            .begin_quick_session_delete(key, id)
            .map_err(store_error)?;
        let step = self
            .store
            .quick_session_delete_step(id)
            .map_err(store_error)?;
        if step != Some(DeleteStep::ReleaseRunner) {
            return self.save(key, deleted);
        }
        // Chat Views keeps the output of the chat's tool calls, and only the messages say which
        // calls are its own. So it deletes them before the runner deletes the messages.
        let forgotten = retry_delete(id, DeleteStep::ReleaseRunner, || port.forget_views(&row));
        if tokio::time::timeout(VIEWS_LIMIT, forgotten).await.is_err() {
            tracing::warn!(session_id = %id, "Chat Views gave no answer; the quick session is deleted now, and what Chat Views can still match to it later");
        }
        retry_delete(id, DeleteStep::ReleaseRunner, || port.release_runner(&row)).await;
        self.changed(id, true, || {
            self.store
                .mark_quick_session_runner_released(key, id, &encoded_reply(&deleted))
        })?;
        deleted
    }

    pub(super) async fn cleanup_delete(&self, id: &str, port: &dyn SessionPort) {
        let Ok(_guard) = self.lock_handle("cleanup", id).try_lock_owned() else {
            return;
        };
        if let Err(error) = self.cleanup(id, port).await {
            tracing::warn!(session_id = %id, code = %error.code, "quick session cleanup deferred until recovery");
        }
    }

    async fn cleanup(&self, id: &str, port: &dyn SessionPort) -> Result<(), ErrorBody> {
        let Some(row) = self.session_for_deletion(id)? else {
            return Ok(());
        };
        match self
            .store
            .quick_session_delete_step(id)
            .map_err(store_error)?
        {
            Some(DeleteStep::EraseContext) => {
                while !retry_delete(id, DeleteStep::EraseContext, || port.erase_context(&row)).await
                {
                    let Some(pause) = self.pause_after_refusal(id, port.now_ms())? else {
                        break;
                    };
                    tokio::time::sleep(pause).await;
                }
                self.store
                    .mark_quick_session_context_done(id)
                    .map_err(store_error)?;
                self.first_refusals(|refused| refused.remove(id).is_some())?;
            }
            Some(DeleteStep::ReleaseScope) => {}
            _ => return Ok(()),
        }
        self.store
            .retire_quick_session_scope(id)
            .map_err(store_error)?;
        retry_delete(id, DeleteStep::ReleaseScope, || port.release_scope()).await;
        own_folder::remove(&self.store, &row)?;
        // Again, for a deletion that didn't wait for Chat Views. It still finds the records
        // that name the chat themselves, and `already_gone` is the ordinary answer.
        let mut pause = Duration::from_secs(30);
        while port.forget_views(&row).await.is_err() {
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(60 * 60));
        }
        self.store
            .finish_quick_session_delete(id)
            .map_err(store_error)
    }

    /// How long to wait before the owner of the memory is asked again to erase a
    /// chat that it refused to erase. `None` once it has refused for a week. The
    /// first refusal is saved, so a restart doesn't begin another week.
    fn pause_after_refusal(&self, id: &str, now: i64) -> Result<Option<Duration>, ErrorBody> {
        let mut first = None;
        self.first_refusals(|refused| {
            first = refused.get(id).copied();
            refused.entry(id.to_owned()).or_insert(now);
            first.is_none()
        })?;
        let pause = match first {
            None => Some(Duration::from_secs(60)),
            Some(first) if now.saturating_sub(first) < REFUSED_ERASURE_LIMIT_MS => {
                Some(Duration::from_secs(60 * 60))
            }
            Some(_) => None,
        };
        if pause.is_none() || first.is_none() {
            tracing::warn!(session_id = %id, goes_on = pause.is_some(), "context provider refused chat.erase: not_a_session");
        }
        Ok(pause)
    }

    /// When the owner of the memory first refused to erase each chat. `change`
    /// says whether it changed something.
    fn first_refusals(
        &self,
        change: impl FnOnce(&mut HashMap<String, i64>) -> bool,
    ) -> Result<(), ErrorBody> {
        static WRITER: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _writer = WRITER.lock().expect("refused erasures poisoned");
        let saved = self
            .store
            .load_module_config(REFUSED_ERASURES)
            .map_err(|_| refusal("session_store_unavailable"))?;
        let mut refused = saved
            .and_then(|saved| serde_json::from_str(&saved).ok())
            .unwrap_or_default();
        if change(&mut refused) {
            let refused = json!(refused).to_string();
            self.store
                .save_module_config(REFUSED_ERASURES, &refused, prefrontal_base::clock::now_ms())
                .map_err(|_| refusal("session_store_unavailable"))?;
        }
        Ok(())
    }

    fn session_for_deletion(&self, id: &str) -> Result<Option<StoredSession>, ErrorBody> {
        let Some(mut row) = self
            .store
            .quick_session_for_deletion(id)
            .map_err(store_error)?
        else {
            return Ok(None);
        };
        if row.context_provider.is_none() {
            if let Some(send) = self
                .store
                .saved_quick_session_first_send(id)
                .map_err(store_error)?
            {
                let send = serde_json::from_str(&send)
                    .map_err(|_| refusal("session_store_unavailable"))?;
                row.context_provider = Some(context_provider(&send)?);
            }
        }
        Ok(Some(row))
    }
}

/// The saved times of the first refusals, by session.
const REFUSED_ERASURES: &str = "quick_session_refused_erasures/v1";
const REFUSED_ERASURE_LIMIT_MS: i64 = 7 * 24 * 60 * 60_000;

/// How long the person waits for Chat Views, which can be off. The messages matter most, and
/// they are deleted then all the same.
const VIEWS_LIMIT: Duration = Duration::from_secs(5 * 60);

/// Perform one step of a deletion, again and again while it fails. False when the
/// owner of the memory refused to erase the chat, which it can repeat for good.
async fn retry_delete<F: std::future::Future<Output = Result<(), ErrorBody>>>(
    id: &str,
    step: DeleteStep,
    mut perform: impl FnMut() -> F,
) -> bool {
    // Failures in the first seconds are ordinary: the runner may be restarting.
    const HANGING_AFTER: u32 = 6;
    let mut failures = 0;
    let mut delay = Duration::from_millis(250);
    loop {
        match perform().await {
            Ok(()) => return true,
            Err(error) if step == DeleteStep::EraseContext && error.code == "not_a_session" => {
                return false;
            }
            Err(error) => {
                failures += 1;
                if failures == HANGING_AFTER {
                    tracing::warn!(session_id = %id, code = %error.code, message = %error.message, ?step, "a quick session can't be deleted yet; trying again until it can");
                } else {
                    tracing::debug!(session_id = %id, code = %error.code, ?step, "quick session delete deferred");
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        }
    }
}

/// Go on with the opens, the changes of a model and the deletions that the last
/// process left without an outcome.
pub(crate) fn resume_unfinished(state: &CoreState) {
    state
        ._background_tasks
        .quick_session_recovery
        .get_or_init(|| {
            let service = Arc::clone(service(state));
            let manager = state.manager.clone();
            tokio::spawn(async move {
                let store = &service.store;
                let mut pause = Duration::from_secs(1);
                // Nothing else looks for unfinished work, so a failed read is repeated.
                let (opens, changes, changed, deletes) = loop {
                    let pending = store.pending_quick_session_opens().and_then(|opens| {
                        Ok((
                            opens,
                            store.open_quick_session_changes(None)?,
                            store.quick_sessions_with_taken_change()?,
                            store.pending_quick_session_deletes()?,
                        ))
                    });
                    match pending {
                        Ok(pending) => break pending,
                        Err(error) => store_error(error),
                    };
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_secs(60));
                };
                let mut tasks = tokio::task::JoinSet::new();
                for key in opens {
                    let service = Arc::clone(&service);
                    let manager = manager.clone();
                    tasks.spawn(async move {
                        service.settle_open(&key, &QuickRuntime(&manager)).await;
                    });
                }
                for change in changes {
                    let service = Arc::clone(&service);
                    let manager = manager.clone();
                    tasks.spawn(async move {
                        let port = QuickRuntime(&manager);
                        service
                            .follow_inherited_change(&change.session_id, &port)
                            .await;
                    });
                }
                for id in changed {
                    let service = Arc::clone(&service);
                    let manager = manager.clone();
                    tasks.spawn(async move {
                        service
                            .check_changed_model(&id, &QuickRuntime(&manager))
                            .await;
                    });
                }
                for (key, id, step) in deletes {
                    let service = Arc::clone(&service);
                    let manager = manager.clone();
                    tasks.spawn(async move {
                        let port = QuickRuntime(&manager);
                        if step == DeleteStep::ReleaseRunner {
                            let _request = service.lock("request", &key).await;
                            if service.finish_delete(&key, &id, &port).await.is_err() {
                                return;
                            }
                        }
                        service.cleanup_delete(&id, &port).await;
                        if let Some(catalog) = manager.persona.catalog_consumer() {
                            catalog.reclaim_install_material().await;
                        }
                    });
                }
                while tasks.join_next().await.is_some() {}
            })
        });
}

/// Finish a quick session whose runner chat a project removal already
/// released: the same context erase and scope release `session.delete` runs
/// after its runner step.
pub(in crate::app_operation) fn cleanup_after_removal(
    quick: Arc<Service>,
    manager: Arc<crate::ManagerRuntime>,
    id: String,
) {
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
