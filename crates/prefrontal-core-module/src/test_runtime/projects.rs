//! A stand-in for the module that resolves projects.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_base::projects_consumer::{
    ProjectStampError, ProjectStampOutcome, ProjectsResolveResult, SharedProjectsConsumer,
};
use prefrontal_core_store::dev_descriptor;
use tokio::sync::Notify;

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::route_cooldowns::FakeRouteCooldownRecorder;

/// A fake projects consumer used by tests for project identity, provider liveness,
/// and provider-stamping behavior. It records every authority entry point so
/// read-only projections can prove
/// that they did not derive an identity from retained origin metadata.
#[derive(Clone)]
pub struct FakeProjectsConsumer {
    pub enumerate_calls: Arc<std::sync::atomic::AtomicUsize>,
    pub resolve_calls: Arc<Mutex<Vec<String>>>,
    pub resolve_result: Arc<Mutex<Option<ProjectsResolveResult>>>,
    pub enumerate_result: Arc<
        Mutex<
            Result<
                crate::projects_consumer::ProjectsEnumerateResult,
                crate::projects_consumer::UnavailableCause,
            >,
        >,
    >,
    pub stamp_calls: Arc<Mutex<Vec<PathBuf>>>,
    pub stamp_result: Arc<Mutex<ProjectStampOutcome>>,
    /// When set, each stamp signals the first `Notify` and waits on the second before
    /// answering, so a test can act while a registration is stamping.
    pub stamp_gate: Arc<Mutex<Option<(Arc<Notify>, Arc<Notify>)>>>,
    pub hang_resolve: Arc<AtomicBool>,
    pub connected: Arc<AtomicBool>,
    /// Every revalidation request: the stored id and the origin it names.
    pub revalidate_calls: Arc<Mutex<Vec<(String, Option<PathBuf>)>>>,
    /// The answer to every revalidation request.
    pub revalidate_result: Arc<Mutex<crate::projects_consumer::ProjectRevalidationOutcome>>,
}

impl Default for FakeProjectsConsumer {
    fn default() -> Self {
        Self {
            enumerate_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            resolve_calls: Arc::new(Mutex::new(Vec::new())),
            resolve_result: Arc::new(Mutex::new(None)),
            enumerate_result: Arc::new(Mutex::new(Err(
                crate::projects_consumer::UnavailableCause::TargetUnavailable,
            ))),
            stamp_calls: Arc::new(Mutex::new(Vec::new())),
            stamp_result: Arc::new(Mutex::new(ProjectStampOutcome::Disabled {
                project_id: "fake-project".to_string(),
            })),
            stamp_gate: Arc::new(Mutex::new(None)),
            hang_resolve: Arc::new(AtomicBool::new(false)),
            connected: Arc::new(AtomicBool::new(true)),
            revalidate_calls: Arc::new(Mutex::new(Vec::new())),
            revalidate_result: Arc::new(Mutex::new(
                crate::projects_consumer::ProjectRevalidationOutcome::Disabled,
            )),
        }
    }
}

impl crate::projects_consumer::ProjectsConsumer for FakeProjectsConsumer {
    fn enumerate<'a>(
        &'a self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        crate::projects_consumer::ProjectsEnumerateResult,
                        crate::projects_consumer::UnavailableCause,
                    >,
                > + Send
                + 'a,
        >,
    > {
        self.enumerate_calls.fetch_add(1, Ordering::SeqCst);
        let result = Arc::clone(&self.enumerate_result);
        Box::pin(async move { result.lock().expect("enumerate result poisoned").clone() })
    }

    fn resolve<'a>(
        &'a self,
        canonical_root: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Option<ProjectsResolveResult>> + Send + 'a>,
    > {
        let calls = Arc::clone(&self.resolve_calls);
        let result = Arc::clone(&self.resolve_result);
        let hang = Arc::clone(&self.hang_resolve);
        let root = canonical_root.to_string();
        Box::pin(async move {
            calls.lock().expect("resolve calls poisoned").push(root);
            if hang.load(std::sync::atomic::Ordering::Relaxed) {
                // Simulate a hanging consumer: sleep past the 3s budget.
                tokio::time::sleep(Duration::from_secs(10)).await;
                return None;
            }
            result.lock().expect("resolve result poisoned").clone()
        })
    }

    fn stamp_project_id<'a>(
        &'a self,
        input_path: &'a Path,
        _deadline: &'a crate::projects_consumer::ProjectDeadlineContext,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ProjectStampOutcome, ProjectStampError>>
                + Send
                + 'a,
        >,
    > {
        let calls = Arc::clone(&self.stamp_calls);
        let outcome = self
            .stamp_result
            .lock()
            .expect("stamp result poisoned")
            .clone();
        let path = input_path.to_path_buf();
        let gate = self.stamp_gate.lock().expect("stamp gate poisoned").clone();
        Box::pin(async move {
            calls.lock().expect("stamp calls poisoned").push(path);
            if let Some((entered, release)) = gate {
                entered.notify_one();
                release.notified().await;
            }
            Ok(outcome)
        })
    }

    fn revalidate_project_id<'a>(
        &'a self,
        stored_project_id: &'a str,
        origin: Option<&'a Path>,
        _deadline: &'a crate::projects_consumer::ProjectDeadlineContext,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = crate::projects_consumer::ProjectRevalidationOutcome>
                + Send
                + 'a,
        >,
    > {
        self.revalidate_calls
            .lock()
            .expect("revalidate calls poisoned")
            .push((stored_project_id.to_string(), origin.map(Path::to_path_buf)));
        let outcome = self
            .revalidate_result
            .lock()
            .expect("revalidate result poisoned")
            .clone();
        Box::pin(async move { outcome })
    }

    fn is_connected(&self) -> bool {
        self.connected.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Build a runtime with a fake projects consumer injected (test seam).
pub fn runtime_with_projects_consumer(consumer: Arc<FakeProjectsConsumer>) -> Arc<ManagerRuntime> {
    let scratch = prefrontal_test_support::ScratchDir::new("alfonso-mgr-projects");
    let dir = scratch.path().to_path_buf();
    let desc = dev_descriptor(
        "alfonso-mgr-projects-test",
        dir.join("store.db").to_string_lossy().to_string(),
    );
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&desc)
            .expect("open store")
            .with_test_scratch(scratch),
    );
    let consumer_dyn: Arc<dyn crate::projects_consumer::ProjectsConsumer> = consumer;
    let emitter = Arc::new(
        crate::projects_consumer::SessionLivenessEmitter::new()
            .with_residence_store(Arc::clone(&store)),
    );
    Arc::new(
        ManagerRuntime::new_with_consumers(
            store,
            dir.join("conn.json"),
            dir.join("store.db"),
            dir,
            Arc::new(FakeRouteCooldownRecorder::default()),
            SharedProjectsConsumer::new(consumer_dyn),
            Arc::new(Mutex::new(emitter)),
            Arc::new(Mutex::new(
                crate::projects_consumer::ProjectsRegistryConfig::default(),
            )),
        )
        .fenced_for_tests(),
    )
}
