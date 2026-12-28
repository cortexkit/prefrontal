use super::{bind_identity, stream, unwrap_broca_session, ConsumerConnections, LlmRunnerConsumer};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use subc_protocol::BindIdentity;

impl LlmRunnerConsumer {
    pub(super) async fn forget_cached_session(&self, project_root: &Path, identity: &BindIdentity) {
        let session = unwrap_broca_session(&identity.session);
        self.forget_session_send_evidence(project_root, session)
            .await;
        self.session_registrations.forget(identity);
        self.send_policy_logged
            .lock()
            .expect("send policy log poisoned")
            .remove(session);
        let key = (project_root.to_path_buf(), session.to_owned());
        self.opened_sessions
            .lock()
            .expect("opened sessions poisoned")
            .remove(&key);
        self.raw_send_requests.lock().await.remove(&key);
    }

    pub async fn close_ephemeral_routes(&self, project_root: &Path, identity: BindIdentity) {
        self.forget_cached_session(project_root, &identity).await;
        let options = super::session_routes::close_options();
        // Subscriptions read no rows and declare nothing.
        let subscribed = subc_client_rs::CloseRouteOptions::default();
        match &self.connections {
            ConsumerConnections::Connected {
                consumer,
                subscription_consumer,
            } => {
                consumer
                    .close_route(self.target.clone(), identity.clone(), options)
                    .await;
                subscription_consumer
                    .close_route(self.target.clone(), identity, subscribed)
                    .await;
            }
            #[cfg(any(test, feature = "test-support"))]
            ConsumerConnections::RawCallTest(transport) => {
                transport
                    .close_route(identity.clone(), false, options)
                    .await;
                transport.close_route(identity, true, subscribed).await;
            }
        }
    }
}

/// Owns only a session created for bounded work, never an existing worker session.
#[derive(Clone)]
pub struct EphemeralSessionRoutes {
    owner: Option<Arc<EphemeralSessionRouteOwner>>,
}

struct EphemeralSessionRouteOwner {
    consumer: Option<Arc<LlmRunnerConsumer>>,
    identity: subc_protocol::BindIdentity,
    project_root: PathBuf,
    released: Arc<tokio::sync::Notify>,
}

impl EphemeralSessionRoutes {
    pub fn new(consumer: Arc<LlmRunnerConsumer>, root: &Path, session: &str) -> Self {
        Self {
            owner: Some(Arc::new(EphemeralSessionRouteOwner {
                consumer: Some(consumer),
                identity: bind_identity(root, session),
                project_root: root.to_path_buf(),
                released: Arc::new(tokio::sync::Notify::new()),
            })),
        }
    }

    fn start_close(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        // A cancellation task can outlive its waiter while a reader reuses the
        // same session. Close only after both the pipeline and cleanup release it.
        match Arc::try_unwrap(self.owner.take()?) {
            Ok(mut owner) => owner.start_close(),
            Err(owner) => {
                let released = owner.released.clone();
                drop(owner);
                released.notify_one();
                None
            }
        }
    }

    pub async fn close(mut self) {
        if let Some(task) = self.start_close() {
            let _ = task.await;
        }
    }

    async fn close_when_idle(mut self) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let released = owner.released.notified();
            if Arc::strong_count(&owner) == 1 {
                break;
            }
            if tokio::time::timeout_at(deadline, released).await.is_err() {
                eprintln!("[{PREFRONTAL_MODULE_ID}] route_lease_release_timeout session={}; cleanup continues when the last lease drops", owner.identity.session);
                return;
            }
        }
        if let Ok(mut owner) = Arc::try_unwrap(owner) {
            if let Some(task) = owner.start_close() {
                let _ = task.await;
            }
        }
    }
}

impl EphemeralSessionRouteOwner {
    fn start_close(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let consumer = self.consumer.take()?;
        let identity = self.identity.clone();
        let project_root = self.project_root.clone();
        // Cleanup outlives a dropped caller future, including task aborts and unwinding.
        // The stream runtime also owns the subscription connection's socket tasks.
        Some(stream::broca_stream_runtime().spawn(async move {
            let session = identity.session.clone();
            if tokio::time::timeout(
                std::time::Duration::from_secs(5),
                consumer.close_ephemeral_routes(&project_root, identity),
            )
            .await
            .is_err()
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] ephemeral_route_close_timeout session={session}"
                );
            }
        }))
    }
}

impl Drop for EphemeralSessionRoutes {
    fn drop(&mut self) {
        self.start_close();
    }
}

impl Drop for EphemeralSessionRouteOwner {
    fn drop(&mut self) {
        self.start_close();
    }
}

/// Keeps reader sessions alive across search, conclusion and citation repair turns.
pub struct EphemeralRoutes {
    sessions: Mutex<Option<BTreeMap<(PathBuf, String), EphemeralSessionRoutes>>>,
}

impl Default for EphemeralRoutes {
    fn default() -> Self {
        Self {
            sessions: Mutex::new(Some(BTreeMap::new())),
        }
    }
}

impl EphemeralRoutes {
    pub fn hold(
        &self,
        consumer: Arc<LlmRunnerConsumer>,
        root: &Path,
        session: &str,
    ) -> Option<EphemeralSessionRoutes> {
        let mut sessions = self.sessions.lock().unwrap();
        Some(
            sessions
                .as_mut()?
                .entry((root.into(), session.into()))
                .or_insert_with(|| EphemeralSessionRoutes::new(consumer, root, session))
                .clone(),
        )
    }

    pub async fn close(&self) {
        let sessions = self.sessions.lock().unwrap().take().unwrap_or_default();
        for (_, session) in sessions {
            // Cancellation cleanup also holds a clone of the session routes.
            // Wait for it to be released before returning, rather than leaving
            // route teardown to a detached task.
            session.close_when_idle().await;
        }
    }
}
