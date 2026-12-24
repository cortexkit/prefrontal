use super::{Harness, Model};
use prefrontal_base::harness_move::{
    sealed::HistoryRefusal,
    start::{SourceDeclarations, StartRefusal},
    DriverRegistry,
};
use prefrontal_base::{
    agent_hire::head_choices, catalog_follower, entorhinal_sessions, route_open,
    runner_head::ModelRef,
};
use prefrontal_core_store::runner_head::{switch_harness::SwitchHistory, RunnerHeadBinding};
use serde_json::Value;
use subc_client_rs::{CallOptions, CatalogList};
use subc_protocol::{BindIdentity, RouteTarget};

#[derive(Clone, Copy)]
pub(super) enum AgentWhere {
    Ready,
    Moving,
    Archived,
}

#[subc_client_rs::async_trait]
pub(super) trait StartReads: Sync {
    async fn agent_where(&self, agent: &str) -> Result<AgentWhere, String>;
    async fn head_choices(&self, target: Harness, model: &Model) -> Result<bool, String>;
    async fn catalog(&self) -> Result<CatalogList, String>;
    /// The `role.describe` answer of the runner hosting `source`, the head
    /// being moved.
    async fn runner_describe(&self, source: &RunnerHeadBinding) -> Result<Value, String>;
    /// The destination's `role.describe`, without opening a session there.
    async fn destination_describe(&self, harness: Harness) -> Result<Value, String>;
    /// How the chat's history would move there, or why a chat that depends on
    /// its sealed parts can't. The outer error is a module that didn't answer.
    async fn history(
        &self,
        source: &RunnerHeadBinding,
        harness: Harness,
    ) -> Result<Result<SwitchHistory, HistoryRefusal>, String>;
}

/// Shares the location, catalog and source description across one
/// `agent.switch_targets` request. Each destination has its own description.
pub(super) struct ReadOnce<'a> {
    reads: &'a dyn StartReads,
    location: tokio::sync::OnceCell<Result<AgentWhere, String>>,
    catalog: tokio::sync::OnceCell<Result<CatalogList, String>>,
    describe: tokio::sync::OnceCell<Result<Value, String>>,
}

impl<'a> ReadOnce<'a> {
    pub(super) fn new(reads: &'a dyn StartReads) -> Self {
        Self {
            reads,
            location: Default::default(),
            catalog: Default::default(),
            describe: Default::default(),
        }
    }
}

#[subc_client_rs::async_trait]
impl StartReads for ReadOnce<'_> {
    async fn agent_where(&self, agent: &str) -> Result<AgentWhere, String> {
        self.location
            .get_or_init(|| self.reads.agent_where(agent))
            .await
            .clone()
    }

    async fn head_choices(&self, target: Harness, model: &Model) -> Result<bool, String> {
        self.reads.head_choices(target, model).await
    }

    async fn catalog(&self) -> Result<CatalogList, String> {
        self.catalog
            .get_or_init(|| self.reads.catalog())
            .await
            .clone()
    }

    async fn runner_describe(&self, source: &RunnerHeadBinding) -> Result<Value, String> {
        self.describe
            .get_or_init(|| self.reads.runner_describe(source))
            .await
            .clone()
    }

    async fn destination_describe(&self, harness: Harness) -> Result<Value, String> {
        self.reads.destination_describe(harness).await
    }

    async fn history(
        &self,
        source: &RunnerHeadBinding,
        harness: Harness,
    ) -> Result<Result<SwitchHistory, HistoryRefusal>, String> {
        tokio::time::timeout(
            super::TARGET_HISTORY_WAIT,
            self.reads.history(source, harness),
        )
        .await
        .unwrap_or_else(|_| Err("the modules didn't answer in time for a list".into()))
    }
}

pub(super) struct Live<'a> {
    pub runtime: &'a prefrontal_core_module::manager_runtime::ManagerRuntime,
    pub drivers: &'a DriverRegistry,
    pub connection_file: &'a std::path::Path,
    /// Read once per request: a list asks it for every harness.
    pub declared: tokio::sync::OnceCell<Result<SourceDeclarations, String>>,
}

#[subc_client_rs::async_trait]
impl StartReads for Live<'_> {
    async fn agent_where(&self, agent: &str) -> Result<AgentWhere, String> {
        match entorhinal_sessions::check_not_moving(&self.runtime.session_service(), agent).await {
            Ok(()) => Ok(AgentWhere::Ready),
            Err(error) if error.code == "agent_moving" => Ok(AgentWhere::Moving),
            Err(error) if error.code == "agent_archived" => Ok(AgentWhere::Archived),
            Err(error) => Err(format!("agent.where: {}", error.code)),
        }
    }

    async fn head_choices(&self, target: Harness, model: &Model) -> Result<bool, String> {
        head_choices::offered_for_host(
            self.connection_file,
            &self.runtime.catalog_consumer(),
            target.runner_module(),
            target.name(),
            &ModelRef {
                provider: model.provider.clone(),
                model: model.model.clone(),
                variant: model.variant.clone(),
                service_tier: None,
            },
            super::START_READ_TIMEOUT,
        )
        .await
        // A harness that isn't hosted here offers no model either.
        .map(|offered| offered.unwrap_or(false))
    }

    async fn catalog(&self) -> Result<CatalogList, String> {
        catalog_follower::read_daemon_catalog(
            self.connection_file,
            &self.runtime.catalog_consumer(),
        )
        .await
        .map_err(|error| error.message)
    }

    async fn runner_describe(&self, source: &RunnerHeadBinding) -> Result<Value, String> {
        self.runtime
            .runner_head_describe(source)
            .await
            .map_err(|error| format!("role.describe: {}", error.code))
    }

    async fn destination_describe(&self, harness: Harness) -> Result<Value, String> {
        let consumer = catalog_follower::shared_daemon_catalog_consumer(
            self.connection_file,
            &self.runtime.catalog_consumer(),
        )
        .await
        .map_err(|error| error.message)?;
        // The bind's harness selects the description even when there is no session.
        let reply = route_open::call(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: harness.runner_module().into(),
            },
            BindIdentity::new(harness.name(), "prefrontal-switch-describe"),
            br#"{"method":"role.describe","params":{}}"#.to_vec(),
            CallOptions {
                timeout: super::START_READ_TIMEOUT,
                ..CallOptions::default()
            },
        )
        .await
        .map_err(|error| format!("role.describe for {}: {error}", harness.name()))?;
        prefrontal_base::llm_runner_consumer::parse_envelope::<serde_json::Map<String, Value>>(
            "role.describe",
            &reply,
        )
        .map(Value::Object)
        .map_err(|error| format!("role.describe for {}: {error}", harness.name()))
    }

    async fn history(
        &self,
        source: &RunnerHeadBinding,
        harness: Harness,
    ) -> Result<Result<SwitchHistory, HistoryRefusal>, String> {
        let unread = |error: StartRefusal| format!("sealed history: {error:?}");
        let declared = self
            .declared
            .get_or_init(|| async {
                let declared = self.drivers.source_declarations(source).await;
                declared.map_err(unread)
            })
            .await
            .as_ref()
            .map_err(Clone::clone)?;
        let choice = self.drivers.choose(source, declared, harness.name()).await;
        match choice {
            Ok(history) => Ok(Ok(history)),
            Err(StartRefusal::History(refusal)) => Ok(Err(refusal)),
            Err(error) => Err(unread(error)),
        }
    }
}
