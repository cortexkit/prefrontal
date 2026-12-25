//! The hooks of modules that aren't CortexKit's own and that the person allowed
//! in their chats. A sidekick reads repositories and changes, which can hold
//! what such a module keeps from a model.

use super::*;
use crate::fetch_plan::{
    module_hooks::{
        policy::{read_allowed, AllowedInChats},
        HOOK_STRUCTURED, PRE_USER_REPLACE,
    },
    plan::RunnerCapabilities,
    production::launch_preflight_deadline,
};
use crate::llm_runner_consumer::LlmRunnerConsumer;

/// Longer than a plan waits for a module, so that the refusal can name it.
const HOOKS_TIMEOUT: Duration = Duration::from_secs(90);

pub(super) fn unavailable(message: String) -> StageError {
    StageError {
        detail: None,
        code: "lane_plan_unavailable".into(),
        message,
        transient: None,
    }
}

/// What a runner declares about hooks, for the plan of a lane.
pub(super) async fn hook_capabilities(consumer: &LlmRunnerConsumer) -> RunnerCapabilities {
    RunnerCapabilities {
        step_hooks: consumer.step_hooks_advertised().await,
        declares_pre_user_replace: consumer.mode3_feature_advertised(PRE_USER_REPLACE).await,
        declares_hook_structured: consumer.mode3_feature_advertised(HOOK_STRUCTURED).await,
        ..Default::default()
    }
}

/// How the first send of a resumed session went out. A session keeps that, also
/// when the person allowed a module or took a yes back since. The default is a
/// session that has sent nothing yet.
#[derive(Default)]
pub(super) struct FirstSend {
    pub(super) scoped: bool,
    /// It has a plan because of an allowed module, not to let an app read it.
    pub(super) needs_plan: bool,
}

impl FirstSend {
    pub(super) fn of(journal: &lane_resume::Journal) -> Self {
        let first = journal.turns.first();
        let Some(admission) = first.and_then(|turn| turn.admission.as_ref()) else {
            return Self::default();
        };
        let plan = &admission.recorded.request["plan"];
        let some = |list: &str| plan[list].as_array().is_some_and(|list| !list.is_empty());
        Self {
            scoped: admission.recorded.scope.is_some(),
            needs_plan: plan.is_object() && (some("step_transform_items") || !some("readers")),
        }
    }
}

/// What core serves to a built-in review that has sent its plan already.
pub(super) fn resumed_review_plan() -> Result<lane_plan::ComposedLane, StageError> {
    lane_plan::compose_review(&[], RunnerCapabilities::default(), true)
        .expect("a review that needs a plan has one")
        .build()
        .map_err(|error| unavailable(error.to_string()))
}

impl BrocaLanesBackend {
    /// The allowed modules, or `None` when the service lists none.
    pub(super) async fn allowed_modules(&self) -> Result<Option<AllowedInChats>, StageError> {
        let manager = &self.shared.manager;
        read_allowed(&manager.store, &manager.core_ctx.connection_file)
            .await
            .map_err(|error| unavailable(error.message))
    }

    /// Build a lane's plan, with the hooks of the allowed modules when it is for
    /// a session that opens now.
    pub(super) async fn build_lane(
        &self,
        mut draft: lane_plan::LaneDraft,
        consumer: &LlmRunnerConsumer,
        allowed: Option<&AllowedInChats>,
        scope: Option<&session_scope::SessionScope>,
        session_id: &str,
        root: &Path,
    ) -> Result<lane_plan::ComposedLane, StageError> {
        if let Some((allowed, scope)) = allowed.zip(scope) {
            let shared = &self.shared;
            shared
                .wait("lane_plan_unavailable", session_id, HOOKS_TIMEOUT, async {
                    let deadline = launch_preflight_deadline();
                    let (policy, modules) = (allowed.policy.clone(), &allowed.modules);
                    let runner = consumer.runner_name();
                    let runner_groups = consumer.declared_groups().await;
                    match &shared.modules {
                        ToolModules::Daemon => {
                            let preflighter = self
                                .lane_preflighter(scope, None)
                                .await
                                .map_err(unavailable)?
                                .with_hook_policy(policy)
                                .with_runner(&runner, runner_groups);
                            draft
                                .add_allowed_modules(&preflighter, modules, root, deadline)
                                .await
                        }
                        #[cfg(any(test, feature = "test-support"))]
                        ToolModules::Fixed(_) => {
                            let preflighter =
                                crate::test_runtime::sidekick_lanes::lane_catalog_preflighter()
                                    .with_hook_policy(policy)
                                    .with_runner(&runner, runner_groups);
                            draft
                                .add_allowed_modules(&preflighter, modules, root, deadline)
                                .await
                        }
                    }
                    .map_err(|error| unavailable(error.not_started()))
                })
                .await??;
        }
        draft
            .build()
            .map_err(|error| unavailable(error.to_string()))
    }

    /// The plan of a built-in review. Without an allowed module it only lets the
    /// app server read the transcript, and the review can go without it. With
    /// one, the review always has a plan: a diff can hold a key.
    pub(super) async fn review_plan(
        &self,
        consumer: &LlmRunnerConsumer,
        allowed: Option<&AllowedInChats>,
        scope: Option<&session_scope::SessionScope>,
        session_id: &str,
        root: &Path,
    ) -> Result<Option<lane_plan::ComposedLane>, StageError> {
        let Some(allowed) = allowed else {
            return Ok(self.review_reader_plan(consumer, session_id).await);
        };
        let runner = RunnerCapabilities {
            declares_app_readers: consumer.app_readers_advertised().await,
            ..hook_capabilities(consumer).await
        };
        let draft = lane_plan::compose_review(&allowed.modules, runner, true)
            .expect("a review that needs a plan has one");
        self.build_lane(draft, consumer, Some(allowed), scope, session_id, root)
            .await
            .map(Some)
    }
}
