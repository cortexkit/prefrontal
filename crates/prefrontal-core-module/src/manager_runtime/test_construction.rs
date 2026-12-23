//! Constructors for tests, here and in the crates that build on this one.
use super::*;

impl ManagerRuntime {
    /// Fence test runtimes, including dependency-built integration tests, before
    /// any dispatch or janitor pass can observe the machine's worktree container.
    /// The pool and hydrated caches are descendants of this same configured root.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn fenced_for_tests(self) -> Self {
        // Unit fixtures without an AFT daemon model the pre-command-stop catalog.
        // Scope-stop tests explicitly install their advertised transport.
        #[cfg(test)]
        let runtime = Self {
            scope_kills: worker_scope_kill::ScopeKills::unsupported_for_tests(),
            background_completion:
                worker_background_gate::BackgroundCompletion::unsupported_for_tests(),
            ..self
        };
        #[cfg(not(test))]
        let runtime = self;
        let scratch = prefrontal_core_store::enable_test_ambient_root();
        let parent = runtime
            .core_ctx
            .sqlite_path
            .parent()
            .expect("test store has a parent");
        assert!(
            parent.starts_with(scratch),
            "test runtime store must live under the shared scratch root: {}",
            runtime.core_ctx.sqlite_path.display()
        );
        let root = parent.join("worktrees");
        std::fs::create_dir_all(&root).expect("create fenced test worktree root");
        runtime.core_ctx.worktrees.lock().unwrap().root = Some(root.to_string_lossy().into_owned());
        runtime
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn new_for_tests(
        store: Arc<AlfonsoCoreStore>,
        connection_file: PathBuf,
        sqlite_path: PathBuf,
        project_root: PathBuf,
    ) -> Self {
        Self::new_with_sqlite_path(store, connection_file, sqlite_path, project_root)
            .fenced_for_tests()
    }

    #[cfg(test)]
    pub(crate) fn new_with_cooldown_for_tests(
        store: Arc<AlfonsoCoreStore>,
        connection_file: PathBuf,
        sqlite_path: PathBuf,
        project_root: PathBuf,
        recorder: Arc<dyn RouteCooldownRecorder>,
    ) -> Self {
        Self::new_with_route_cooldown_recorder(
            store,
            connection_file,
            sqlite_path,
            project_root,
            recorder,
        )
        .fenced_for_tests()
    }
}
