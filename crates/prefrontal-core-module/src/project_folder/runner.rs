use std::sync::Arc;

use cortexkit_role_llm_runner::{ops::SESSION_HEAD, read::HeadMeta, run::RunState};
use prefrontal_base::{
    catalog_follower::{shared_daemon_catalog_consumer, CatalogConsumer},
    outbound_scope::{core_scope_selector, open_core_route_scoped_raw},
    scope_owner::{quick_sessions::quick_session_scope, wait_scope_held},
};
use prefrontal_core::causes::{folder_follow as causes, Cause};
use prefrontal_core_store::{
    folder_change::{FolderChangeChat, FolderChangeChatKind},
    AlfonsoCoreStore, CoreStoreError,
};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, RouteHandle};
use subc_protocol::{scope::ScopeRecord, BindIdentity, RouteTarget};

use super::{Duration, PROBE_TIMEOUT};
use crate::ManagerRuntime;

pub(super) struct Chat {
    pub(super) kind: FolderChangeChatKind,
    pub(super) id: String,
    name: Option<String>,
    runner: Option<String>,
    program: Option<String>,
    session: Option<String>,
    pub(super) scope: Option<ScopeRecord>,
}

pub(super) enum Head {
    Clear,
    Running,
    Unavailable,
}

#[async_trait::async_trait]
pub(super) trait FolderRunner: Sync {
    fn now_ms(&self) -> i64 {
        crate::now_ms() as i64
    }
    async fn describe(&self, chat: &Chat) -> Option<bool>;
    async fn head(&self, chat: &Chat) -> Head;
}

#[async_trait::async_trait]
impl FolderRunner for ManagerRuntime {
    async fn describe(&self, chat: &Chat) -> Option<bool> {
        chat.describe(self).await
    }
    async fn head(&self, chat: &Chat) -> Head {
        chat.read_head(self).await
    }
}

impl Chat {
    pub(super) fn load(
        store: &AlfonsoCoreStore,
        member: &FolderChangeChat,
    ) -> Result<Self, CoreStoreError> {
        let mut chat = Self {
            kind: member.kind,
            id: member.id.clone(),
            name: None,
            runner: None,
            program: None,
            session: None,
            scope: None,
        };
        match member.kind {
            FolderChangeChatKind::Head => {
                if let Some(agent) = store
                    .get_agent_row(&chat.id)
                    .map_err(|error| CoreStoreError::new(error.to_string()))?
                {
                    chat.name = Some(agent.name);
                    chat.program = agent
                        .residence
                        .map(|residence| residence.harness.as_str().to_owned());
                }
                if let Some(binding) = store.runner_head_route(&chat.id)? {
                    chat.runner = Some(binding.runner_module);
                    chat.program = Some(binding.harness);
                    chat.session = Some(binding.native_session);
                }
                if let Some(scope) = store
                    .session_scope_for_agent(&chat.id)?
                    .filter(|scope| scope.removed_at.is_none())
                {
                    chat.scope = Some(prefrontal_base::scope_record::scope_record(
                        &scope,
                        prefrontal_core::MODULE_ID,
                    ));
                }
            }
            FolderChangeChatKind::Quick => {
                if let Some(row) = store.quick_session(&chat.id)? {
                    chat.scope = Some(quick_session_scope(&row));
                    chat.name = row.person_title.or(row.title);
                    chat.runner = Some(row.runner);
                    chat.program = Some(row.harness);
                    chat.session = Some(row.session);
                }
            }
        }
        Ok(chat)
    }

    pub(super) fn blocked(&self, causes: Vec<Cause>) -> Value {
        let mut value = match self.kind {
            FolderChangeChatKind::Head => {
                json!({"kind":"fonso","agent_id":self.id,"causes":causes})
            }
            FolderChangeChatKind::Quick => {
                json!({"kind":"quick_session","session_id":self.id,"causes":causes})
            }
        };
        if let Some(name) = &self.name {
            value["name"] = json!(name);
        }
        value
    }

    pub(super) fn program_key(&self) -> Option<(&str, &str)> {
        Some((self.runner.as_deref()?, self.program.as_deref()?))
    }

    pub(super) fn not_running(&self) -> Cause {
        causes::chat_program_not_running(self.program.as_deref())
    }

    pub(super) fn too_old(&self) -> Cause {
        causes::chat_program_too_old(self.program.as_deref())
    }

    pub(super) async fn describe(&self, manager: &ManagerRuntime) -> Option<bool> {
        let (runner, program) = self.program_key()?;
        let describe = async {
            let consumer = shared_daemon_catalog_consumer(
                manager.connection_file(),
                &manager.catalog_consumer(),
            )
            .await
            .ok()?;
            let bytes = consumer
                .call(
                    target(runner),
                    BindIdentity::new(program, self.session.as_deref().unwrap_or("folder-check")),
                    request("role.describe"),
                    options(),
                )
                .await
                .ok()?;
            let value = result(&bytes)?;
            value.as_object()?;
            Some(prefrontal_base::runner_head::declares_group(
                &value,
                "follows_folder",
            ))
        };
        tokio::time::timeout(PROBE_TIMEOUT, describe)
            .await
            .ok()
            .flatten()
    }

    async fn read_head(&self, manager: &ManagerRuntime) -> Head {
        let (Some((runner, program)), Some(session), Some(scope)) =
            (self.program_key(), &self.session, &self.scope)
        else {
            return Head::Unavailable;
        };
        // A route stamped at any earlier epoch cannot prove the runner heard the hold.
        if wait_scope_held(&scope.scope_ref, scope.scope_epoch, PROBE_TIMEOUT)
            .await
            .is_err()
        {
            return Head::Unavailable;
        }
        let Ok(consumer) =
            shared_daemon_catalog_consumer(manager.connection_file(), &manager.catalog_consumer())
                .await
        else {
            return Head::Unavailable;
        };
        let Ok(selector) = core_scope_selector(
            &scope.scope_ref,
            scope.scope_epoch,
            &scope.attributes,
            runner,
        ) else {
            return Head::Unavailable;
        };
        let Ok(handle) = open_core_route_scoped_raw(
            &consumer,
            target(runner),
            runner,
            BindIdentity::new(program, session),
            selector,
            &scope.attributes,
            options(),
        )
        .await
        else {
            return Head::Unavailable;
        };
        let route = FenceRoute { consumer, handle };
        let reply = route
            .consumer
            .request(&route.handle, request(SESSION_HEAD), options())
            .await;
        match reply {
            Err(CallError::Module(error)) if error.code == "session_unknown" => Head::Clear,
            Ok(bytes) => result(&bytes).map_or(Head::Unavailable, head_result),
            _ => Head::Unavailable,
        }
    }
}

struct FenceRoute {
    consumer: Arc<CatalogConsumer>,
    handle: RouteHandle,
}

impl Drop for FenceRoute {
    fn drop(&mut self) {
        // The probe deadline may cancel the request before the runner answers.
        let consumer = Arc::clone(&self.consumer);
        let handle = self.handle;
        tokio::spawn(async move {
            let _ = tokio::time::timeout(
                PROBE_TIMEOUT,
                consumer.close_handle(&handle, Default::default()),
            )
            .await;
        });
    }
}

fn target(runner: &str) -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: runner.into(),
    }
}

fn request(method: &str) -> Vec<u8> {
    json!({"method":method,"params":{}})
        .to_string()
        .into_bytes()
}

fn options() -> CallOptions {
    CallOptions {
        timeout: Duration::from_secs(4),
        ..Default::default()
    }
}

fn result(bytes: &[u8]) -> Option<Value> {
    serde_json::from_slice::<Value>(bytes)
        .ok()?
        .get("result")
        .cloned()
}

fn head_result(value: Value) -> Head {
    let Ok(meta) = serde_json::from_value::<HeadMeta>(value) else {
        return Head::Unavailable;
    };
    if meta.incarnation.is_empty() {
        return Head::Unavailable;
    }
    match meta.last_run_state {
        None => Head::Clear,
        Some(run) if RunState::parse(&run.state).is_terminal() => Head::Clear,
        Some(run)
            if matches!(
                run.state.as_str(),
                "active" | "running" | "paused" | "waiting"
            ) =>
        {
            Head::Running
        }
        Some(_) => Head::Unavailable,
    }
}
