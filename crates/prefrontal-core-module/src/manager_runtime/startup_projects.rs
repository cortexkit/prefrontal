use super::*;

impl ManagerRuntime {
    /// Install the registry mode declared in HELLO before scope location is resolved.
    pub fn prepare_projects_registry_on_boot(&self, config: ProjectsRegistryConfig) {
        self.remember_startup_projects_registry(config);
        self.install_startup_projects_registry();
    }

    /// Rehydrate all settings using the registry mode declared in HELLO.
    pub fn rehydrate_module_config_with_projects_registry(&self, config: ProjectsRegistryConfig) {
        self.remember_startup_projects_registry(config);
        self.rehydrate_module_config();
    }

    fn remember_startup_projects_registry(&self, config: ProjectsRegistryConfig) {
        let _ = self
            .startup_projects_registry_config
            .set(self.resolve_projects_registry_connection(config));
    }

    pub(super) fn resolve_projects_registry_connection(
        &self,
        mut startup: ProjectsRegistryConfig,
    ) -> ProjectsRegistryConfig {
        match self.store.load_module_config("projects_registry") {
            Ok(Some(raw)) => {
                let stored = ProjectsRegistryConfig::from_json(&raw);
                if stored.enabled != startup.enabled {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: stored projects_registry enabled={} disagrees with startup enabled={}; startup mode wins",
                        stored.enabled, startup.enabled
                    );
                }
                if startup.enabled && stored.enabled && stored.connection.is_some() {
                    startup.connection = stored.connection;
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: projects_registry config load failed: {error}"
                )
            }
        }
        startup
    }
}
