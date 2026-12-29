//! The worker scope a sidekick session runs under.
//!
//! Core registers it when it opens the session, parented to the scope of the
//! head or worker that called sidekick, and sends the session's turns under
//! it, so the runner has the session's workdir and stamps its tool calls. When the session
//! calls codemode, Basal opens the program's run under this scope, and core
//! recognises the run as this sidekick task's from the binding stored with
//! the scope (`codemode_scope::open`). The scope, and every codemode run
//! opened under it, ends when the session is dropped, which happens when its
//! task ends, when its parent ends, or when startup cleans up orphaned scopes.

use prefrontal_base::llm_runner_consumer::service_items::ScopeHold;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_core_store::session_scope::{NewSidekickScope, SessionScopeKind, SessionScopeRow};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{Map, Value};

/// The caller's own live scope: a head's, bound as `<harness>:<session>`, or
/// a worker task's, bound to the worker's session. `None` when there is none,
/// or when two scopes match and the caller is ambiguous.
pub(super) fn caller_scope(
    store: &AlfonsoCoreStore,
    caller_session: &str,
) -> Option<SessionScopeRow> {
    let rows = store.list_live_session_scopes().ok()?;
    let mut matches = rows.into_iter().filter(|row| match row.kind {
        SessionScopeKind::Head => row
            .bound_session
            .as_deref()
            .and_then(|bound| bound.split_once(':'))
            .is_some_and(|(_, session)| session == caller_session),
        SessionScopeKind::Worker => {
            row.task_id.is_some() && row.bound_session.as_deref() == Some(caller_session)
        }
    });
    let first = matches.next()?;
    matches.next().is_none().then_some(first)
}

/// The module that serves each of the session's declared tools, as the JSON
/// object the binding stores.
pub(super) fn tool_modules(tools: &[Value]) -> String {
    let modules: Map<String, Value> = tools
        .iter()
        .filter_map(|tool| {
            Some((
                tool["name"].as_str()?.to_owned(),
                Value::String(tool["module"].as_str()?.to_owned()),
            ))
        })
        .collect();
    Value::Object(modules).to_string()
}

/// What one session's scope stands for.
pub(super) struct ScopeRequest<'a> {
    pub caller_session: &'a str,
    pub module_call: bool,
    pub session: &'a str,
    pub request_id: &'a str,
    pub task_position: usize,
    pub root: &'a Path,
    pub tools: &'a [Value],
    pub placement: Option<&'a prefrontal_core::manager::substrate::WorkerPlacement>,
}

/// A registered sidekick session scope. Dropping it ends the scope and every
/// codemode run opened under it, once every [`SessionScope::hold`] taken from
/// it has been released too.
pub(super) struct SessionScope {
    _registered: Arc<Registered>,
    /// The selector the session's sends go under.
    pub(super) selector: subc_client_rs::ScopeSelector,
}

impl SessionScope {
    pub(super) fn preserve_on_shutdown(&mut self, flag: Arc<std::sync::atomic::AtomicBool>) {
        let _ = self._registered.preserve_on_shutdown.set(flag);
    }

    /// Leave the scope open when this session is dropped: its turn is held and a
    /// later pass opens the same session again.
    pub(super) fn keep_for_held_turn(&self) {
        self._registered
            .held
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Keep the scope open past this session's own drop until the returned
    /// value is dropped as well. A turn hands one to the task that cancels its
    /// run, so the scope ends only after the runner has answered the cancel.
    pub(super) fn hold(&self) -> Box<dyn Send + Sync> {
        Box::new(self._registered.clone())
    }

    /// A [`Self::hold`] for an abandoned turn's cancellation, released when the
    /// runner answers the cancel or [`SCOPE_RELEASE_CANCEL_BOUND`] passes.
    pub(super) fn cancel_hold(&self) -> ScopeHold {
        ScopeHold {
            hold: self.hold(),
            bound: SCOPE_RELEASE_CANCEL_BOUND,
        }
    }
}

/// How long an abandoned turn's session scope waits for the runner to answer
/// its run's cancel before the scope ends anyway: a cancel normally answers
/// in well under a second, and a runner that cannot answer must not hold it.
pub(super) const SCOPE_RELEASE_CANCEL_BOUND: Duration = Duration::from_secs(5);

/// Ends a registered scope, and the codemode runs opened under it, on drop.
struct Registered {
    store: Arc<AlfonsoCoreStore>,
    session: String,
    scope_ref: String,
    preserve_on_shutdown: std::sync::OnceLock<Arc<std::sync::atomic::AtomicBool>>,
    held: std::sync::atomic::AtomicBool,
}

impl Drop for Registered {
    fn drop(&mut self) {
        if self
            .preserve_on_shutdown
            .get()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst))
            || self.held.load(std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        end(&self.store, &self.session, &self.scope_ref);
    }
}

fn end(store: &AlfonsoCoreStore, session: &str, scope_ref: &str) {
    prefrontal_base::session_description::forget_sidekick_role(scope_ref);
    if let Err(error) = store.release_sidekick_session_scope(session, super::now_ms()) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] sidekick session {session}: ending its scope failed: {error}"
        );
    }
    // The scope owner keeps sending a terminal run's end until the daemon
    // confirms it.
    if let Err(error) = store.end_invoking_run_scopes(scope_ref) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] sidekick session {session}: ending its codemode runs failed: {error}"
        );
    }
    crate::scope_owner::scope_set_changed();
}

/// End the scope a held turn kept open, once that turn will not be sent again.
pub(super) fn end_held(store: &AlfonsoCoreStore, session: &str) {
    match store.list_live_session_scopes() {
        Ok(rows) => {
            if let Some(row) = rows
                .into_iter()
                .find(|row| row.bound_session.as_deref() == Some(session))
            {
                end(store, session, &row.scope_ref);
            }
        }
        Err(error) => {
            tracing::warn!(%error, session, "could not end the scope of a retired sidekick turn");
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ScopeRefusal {
    Unavailable,
    FolderChanging,
}

/// Register the session's scope and wait until the daemon holds it.
/// A session-scoped request waits for the caller's scope to be registered,
/// within the sidekick setup budget.
pub(super) async fn register(
    store: Arc<AlfonsoCoreStore>,
    request: ScopeRequest<'_>,
    now: i64,
) -> Result<SessionScope, ScopeRefusal> {
    register_inner(store, request, now, None).await
}

pub(super) async fn reattach(
    store: Arc<AlfonsoCoreStore>,
    request: ScopeRequest<'_>,
    now: i64,
    suspension: Arc<std::sync::atomic::AtomicBool>,
) -> Result<SessionScope, ScopeRefusal> {
    register_inner(store, request, now, Some(suspension)).await
}

async fn register_inner(
    store: Arc<AlfonsoCoreStore>,
    request: ScopeRequest<'_>,
    now: i64,
    suspension: Option<Arc<std::sync::atomic::AtomicBool>>,
) -> Result<SessionScope, ScopeRefusal> {
    let parent_ref = if request.module_call {
        None
    } else {
        loop {
            if let Some(parent) = caller_scope(&store, request.caller_session) {
                break Some(parent.scope_ref);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    };
    let binding = NewSidekickScope {
        session: request.session.to_owned(),
        request_id: request.request_id.to_owned(),
        task_position: u32::try_from(request.task_position)
            .map_err(|_| ScopeRefusal::Unavailable)?,
        binding_root: request.root.to_string_lossy().into_owned(),
        tools_json: tool_modules(request.tools),
        parent_ref,
        expires_at_ms: None,
    };
    let placement = request.placement.cloned().unwrap_or_default();
    let registered = if suspension.is_some() {
        store.reattach_sidekick_session_scope(&binding, now)
    } else {
        store.register_placed_sidekick_session_scope(&binding, &placement, now)
    };
    let row = match registered {
        Ok(Some(row)) => row,
        Ok(None) => return Err(ScopeRefusal::Unavailable),
        Err(error)
            if error.refusal()
                == Some(prefrontal_core_store::StoreRefusal::ProjectFolderChanging) =>
        {
            return Err(ScopeRefusal::FolderChanging);
        }
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] sidekick session {}: registering its scope failed: {error}",
                request.session
            );
            return Err(ScopeRefusal::Unavailable);
        }
    };
    crate::scope_owner::scope_set_changed();
    // From here on, any early return ends the scope again.
    let registered = Arc::new(Registered {
        store,
        session: request.session.to_owned(),
        scope_ref: row.scope_ref.clone(),
        preserve_on_shutdown: suspension
            .map(std::sync::OnceLock::from)
            .unwrap_or_default(),
        held: Default::default(),
    });
    let selector = match crate::outbound_scope::core_scope_selector(
        &row.scope_ref,
        row.scope_epoch,
        &crate::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID).attributes,
        &placement.module,
    ) {
        Ok(selector) => selector,
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] sidekick session {}: its scope has no selector: {}",
                request.session,
                error.message()
            );
            return Err(ScopeRefusal::Unavailable);
        }
    };
    if let Err(error) = crate::scope_owner::wait_scope_synced(
        &row.scope_ref,
        row.scope_epoch,
        crate::scope_owner::SCOPE_SYNC_WAIT,
    )
    .await
    {
        // Unit tests have no daemon sync loop. A scope registered in the store
        // is still a real scope, and the stand-in runner does not ask the daemon
        // whether it holds it. Production still refuses to send until the daemon
        // has applied the scope.
        #[cfg(any(test, feature = "test-support"))]
        if prefrontal_base::test_mode::active()
            && matches!(error, crate::scope_owner::ScopeWaitError::NoOwner)
        {
            return Ok(SessionScope {
                _registered: registered,
                selector,
            });
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] sidekick session {}: its scope did not sync ({error})",
            request.session
        );
        return Err(ScopeRefusal::Unavailable);
    }
    Ok(SessionScope {
        _registered: registered,
        selector,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use serde_json::json;

    #[tokio::test]
    async fn sidekick_shutdown_preserves_the_scope_and_reattaches_its_original_epoch() {
        let scratch = ScratchDir::new("sidekick-scope-restart");
        let path = scratch.path().join("core.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                prefrontal_core::MODULE_ID,
                path.to_str().unwrap(),
            ))
            .unwrap(),
        );
        rusqlite::Connection::open(&path).unwrap().execute_batch("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at) VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode','agent_head','opencode:caller',1,1)").unwrap();
        let tools = [json!({"name":"read","module":"aft"})];
        let request = || ScopeRequest {
            placement: None,
            caller_session: "caller",
            module_call: false,
            session: "sidekick-resume",
            request_id: "request",
            task_position: 1,
            root: scratch.path(),
            tools: &tools,
        };
        let mut original = register(store.clone(), request(), super::super::now_ms())
            .await
            .unwrap();
        let selector = serde_json::to_value(&original.selector).unwrap();
        let suspended = Arc::new(std::sync::atomic::AtomicBool::new(true));
        original.preserve_on_shutdown(suspended);
        drop(original);
        assert!(store
            .sidekick_session_scope_is_live("sidekick-resume")
            .unwrap());
        let attached = reattach(
            store.clone(),
            request(),
            super::super::now_ms(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();
        assert_eq!(serde_json::to_value(&attached.selector).unwrap(), selector);
        drop(attached);
        assert!(!store
            .sidekick_session_scope_is_live("sidekick-resume")
            .unwrap());
        assert!(matches!(
            reattach(
                store,
                request(),
                super::super::now_ms(),
                Arc::new(std::sync::atomic::AtomicBool::new(false))
            )
            .await,
            Err(ScopeRefusal::Unavailable)
        ));
    }

    #[tokio::test]
    async fn a_hold_keeps_the_scope_open_past_the_sessions_drop_until_it_is_released() {
        let scratch = ScratchDir::new("sidekick-scope-hold");
        let path = scratch.path().join("core.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                prefrontal_core::MODULE_ID,
                path.to_str().unwrap(),
            ))
            .unwrap(),
        );
        rusqlite::Connection::open(&path).unwrap().execute_batch("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at) VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode','agent_head','opencode:caller',1,1)").unwrap();
        let tools = [json!({"name":"read","module":"aft"})];
        let scope = register(
            store.clone(),
            ScopeRequest {
                placement: None,
                caller_session: "caller",
                module_call: false,
                session: "sidekick-held",
                request_id: "request",
                task_position: 1,
                root: scratch.path(),
                tools: &tools,
            },
            super::super::now_ms(),
        )
        .await
        .unwrap();
        let hold = scope.hold();
        drop(scope);
        assert!(
            store
                .sidekick_session_scope_is_live("sidekick-held")
                .unwrap(),
            "a cancel still in flight keeps the scope"
        );
        drop(hold);
        assert!(!store
            .sidekick_session_scope_is_live("sidekick-held")
            .unwrap());
    }

    #[test]
    fn the_callers_scope_is_found_by_its_bound_session() {
        let scratch = ScratchDir::new("sidekick-caller-scope");
        let path = scratch.path().join("core.db");
        let store = open_migrated_for_tests(&dev_descriptor(
            prefrontal_core::MODULE_ID,
            path.to_str().unwrap(),
        ))
        .unwrap();
        rusqlite::Connection::open(&path).unwrap().execute_batch(
            "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
             VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode','agent_head','opencode:ses_head',1,1);
             INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,parent_ref,created_at,updated_at)
             VALUES ('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','worker',1,'broca','task_1','ses_worker','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',1,1);",
        ).unwrap();
        assert_eq!(
            caller_scope(&store, "ses_head").unwrap().scope_ref,
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        assert_eq!(
            caller_scope(&store, "ses_worker").unwrap().scope_ref,
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        );
        assert!(caller_scope(&store, "opencode").is_none());
        assert!(caller_scope(&store, "ses_unknown").is_none());
    }

    #[test]
    fn the_binding_names_each_declared_tools_module() {
        let tools = [
            json!({"name":"read","module":"aft"}),
            json!({"name":"git_history","module":prefrontal_core::MODULE_ID}),
            json!({"name":"unnamed_module"}),
        ];
        assert_eq!(
            serde_json::from_str::<Value>(&tool_modules(&tools)).unwrap(),
            json!({"read":"aft","git_history":prefrontal_core::MODULE_ID})
        );
    }
}
