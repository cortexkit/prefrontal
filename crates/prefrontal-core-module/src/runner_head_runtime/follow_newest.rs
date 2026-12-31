use super::*;
use prefrontal_base::follow_newest::{self, Adoption, Compose, ComposedPlan, Runner};
use prefrontal_core_store::runner_head::RunnerHeadBinding;

struct Port(Arc<ManagerRuntime>);

impl ManagerRuntime {
    pub(crate) async fn sync_head_registry_pass(&self) {
        let advertised = crate::entorhinal_sessions::LifecycleGate::shared()
            .advertised(
                &self.core_ctx.connection_file,
                &self.core_ctx.catalog_consumer,
            )
            .await;
        let report = crate::entorhinal_session_sync::run_pass(
            &self.store,
            &self.session_service(),
            advertised,
            crate::clock::now_ms(),
            crate::entorhinal_session_sync::PASS_LIMIT,
        )
        .await;
        if report != Default::default() {
            eprintln!("[{PREFRONTAL_MODULE_ID}] entorhinal session sync: {report:?}");
        }
    }

    pub(crate) async fn follow_newest_pass(self: &Arc<Self>, now: i64) {
        let sessions = self.session_service();
        let port = Port(Arc::clone(self));
        let inbox = self.inbox.runner_queue_state();
        follow_newest::run_due(&self.store, &sessions, &inbox, &port, &port, now).await;
    }
}

#[async_trait]
impl Runner for Port {
    async fn read(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
        method: &'static str,
        params: Value,
    ) -> Result<Value, ErrorBody> {
        crate::harness_move_clients::read_recovery_chat(
            Arc::clone(&self.0),
            runner,
            harness,
            session,
            method,
            params,
        )
        .await
    }

    async fn publish_scope(&self) -> Result<(), ErrorBody> {
        RunnerHeadStartBackend::sync_binding(self.0.as_ref()).await
    }

    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<Adoption, ErrorBody> {
        use crate::agent_move::incoming::MoveAdoption;
        let (port, _, describe) = self
            .0
            .move_runner_port(binding, true)
            .await
            .map_err(unavailable)?;
        let model = crate::runner_head::binding_model(binding)?;
        let mut refusal = None;
        let adopted = if super::agent_move::starts_host(&describe) {
            super::agent_move::start_moved_host_using(
                &port,
                &describe,
                binding,
                &model,
                Some(&mut refusal),
            )
            .await
        } else {
            use crate::runner_head::{adopt_request, check_applied, OP_SESSION_ADOPT};
            let request = adopt_request(&binding.plan, &binding.plan_identity);
            match port.call(OP_SESSION_ADOPT, request).await {
                Ok(reply) => {
                    check_applied(OP_SESSION_ADOPT, &reply, &binding.plan_identity)?;
                    return Ok(Adoption::Adopted { generation: 0 });
                }
                Err(error) if crate::agent_move::incoming::chat_has_another_plan(&error, false) => {
                    super::agent_move::send_moved_plan_using(&port, binding, Some(&mut refusal))
                        .await
                }
                Err(error)
                    if crate::agent_move::incoming::session_missing(&error)
                        || error.code == "unknown_session"
                        || error.code == "session_left" =>
                {
                    return Ok(Adoption::MissingSession);
                }
                Err(error) if crate::runner_head::plan_stale(&error) => {
                    return Ok(Adoption::StalePlan)
                }
                Err(error) => return Err(error),
            }
        }
        .map_err(|error| {
            refusal.map_or_else(
                || unavailable(error),
                |code| refuse(&code, "the runner refused to take over the newest chat"),
            )
        })?;
        match adopted {
            MoveAdoption::Taken => Ok(Adoption::Adopted { generation: 0 }),
            MoveAdoption::Pending { generation } => Ok(Adoption::Adopted {
                generation: i64::try_from(generation).map_err(unavailable)?,
            }),
            MoveAdoption::PlanStale(_) => Ok(Adoption::StalePlan),
            MoveAdoption::SessionMissing(_) => Ok(Adoption::MissingSession),
            _ => Err(refuse(
                "follow_newest_runner_adoption_pending",
                "the runner hasn't confirmed the newest chat yet",
            )),
        }
    }
}

#[async_trait]
impl Compose for Port {
    async fn compose(&self, binding: &RunnerHeadBinding) -> Result<ComposedPlan, ErrorBody> {
        let plan = self
            .0
            .compose_moving_head(binding, true)
            .await
            .map_err(unavailable)?;
        Ok(ComposedPlan {
            value: plan.plan,
            identity: plan.identity,
            guard: plan.catalog_guard,
            routes: plan.route_projection,
        })
    }
}

fn unavailable(error: impl std::fmt::Debug) -> ErrorBody {
    tracing::warn!(?error, "Runner could not take over the newest chat");
    refuse(
        "follow_newest_runner_unavailable",
        "the runner can't take over the newest chat now",
    )
}
