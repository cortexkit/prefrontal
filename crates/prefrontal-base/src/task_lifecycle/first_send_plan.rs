use prefrontal_core::held_memory::HeldBytes;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::session_scope::SessionScopeRow;
use serde_json::{json, Value};

use super::work_prompt_items::{task_project_root, InitialPromptOutcome};
use super::work_service::WorkService;
use crate::fetch_plan::plan::SessionKind;
use crate::flow_relay::{FlowScopeDirectory, HeadScope};
use crate::llm_runner_consumer::worker_plan_refresh::{worker_catalog_params, worker_compaction};
use crate::llm_runner_consumer::{BROCA_MASON_WORKLOAD, SEND_PLAN_KEY};
use crate::persona::catalog::{loader, CatalogFailure, CatalogRootInputs, LoadedCatalogRole};
use crate::work_run_state::task_workload;

#[derive(Clone, Default)]
pub(super) struct FirstSendPlans(Arc<Mutex<HashMap<String, PreparedPlan>>>);

impl FirstSendPlans {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("work.first_send_plans", &self.0, |plans, meter| {
            let each = std::mem::size_of::<(String, PreparedPlan)>();
            let content = plans.iter().map(|(task, prepared)| {
                task.held_bytes(meter)
                    + prepared.plan.held_bytes(meter)
                    + prepared.inputs.allow_paths.held_bytes(meter)
                    + prepared.inputs.catalog_params.held_bytes(meter)
                    + prepared.inputs.prompt_model.held_bytes(meter)
            });
            let content: usize = content.sum();
            (plans.len(), content + plans.capacity() * each)
        });
    }
}

impl FirstSendPlans {
    pub(super) fn remove(&self, task_id: &str) {
        self.0
            .lock()
            .expect("first send plans poisoned")
            .remove(task_id);
    }
}

impl WorkService {
    pub(super) async fn prepare_first_send_plan(
        &self,
        task: &ManagerTaskRecord,
        payload: &mut Value,
        replan: bool,
    ) -> Result<(), InitialPromptOutcome> {
        let role = task_workload(task).unwrap_or_else(|| "sidekick.gather".into());
        let kind = if role == BROCA_MASON_WORKLOAD {
            SessionKind::Worker
        } else {
            SessionKind::ReadOnlyWorker
        };
        let task_id = &task.background_task_id;
        if task.worker_role.as_ref().is_some_and(|role| {
            role.source != crate::persona::role::launch::WorkerRoleSource::Builtin
        }) {
            // Catalog renders are checked with live grants on every send, not
            // retained in the built-in plan's cached preparation.
            return crate::heap_future::heap_future(|| {
                self.prepare_broca_mason_plan(task, payload, replan)
            })
            .await;
        }
        let inputs = PlanInputs::capture(self, task, payload, &role, kind, replan);
        let evidence = ProviderEvidence::capture(self).await;
        if let Some(plan) = {
            let plans = self
                .first_send_plans
                .0
                .lock()
                .expect("first send plans poisoned");
            plans
                .get(task_id)
                .filter(|entry| {
                    inputs.as_ref() == Some(&entry.inputs) && evidence == entry.evidence
                })
                .map(|entry| entry.plan.clone())
        } {
            if !inputs.as_ref().is_some_and(PlanInputs::is_admitted) {
                return Err(InitialPromptOutcome::RetryLater);
            }
            super::work_service_session_setup::attach_first_send_plan(payload, &role, kind, plan);
            return Ok(());
        }

        self.first_send_plans.remove(task_id);
        // Plan composition futures are large in unoptimized builds; keep them
        // out of this frame, which sits beneath a worker's first send.
        if kind == SessionKind::Worker {
            crate::heap_future::heap_future(|| {
                self.prepare_broca_mason_plan(task, payload, replan)
            })
            .await?;
        } else {
            crate::heap_future::heap_future(|| {
                self.prepare_broca_reader_plan(task, payload, replan)
            })
            .await?;
        }
        let after = ProviderEvidence::capture(self).await;
        // Do not cache an answer observed while inputs, admission or provider evidence changed.
        if let Some(inputs) = inputs.filter(|inputs| {
            evidence.unchanged_during_composition(&after)
                && inputs.is_admitted()
                && PlanInputs::capture(self, task, payload, &role, kind, replan).as_ref()
                    == Some(inputs)
        }) {
            self.first_send_plans
                .0
                .lock()
                .expect("first send plans poisoned")
                .insert(
                    task_id.clone(),
                    PreparedPlan {
                        inputs,
                        evidence: after,
                        plan: payload[SEND_PLAN_KEY].clone(),
                    },
                );
        }
        Ok(())
    }
}

struct PreparedPlan {
    inputs: PlanInputs,
    evidence: ProviderEvidence,
    plan: Value,
}

#[derive(PartialEq, Eq)]
struct PlanInputs {
    worker_scope: SessionScopeRow,
    head_scope: Option<HeadScope>,
    run_started: i64,
    placement: WorkerPlacement,
    root: PathBuf,
    machine: Option<String>,
    allow_paths: Value,
    catalog_params: Value,
    compaction: bool,
    model: Option<String>,
    prompt_model: Value,
    role: String,
    persona: Result<Option<LoadedCatalogRole>, CatalogFailure>,
    replan: bool,
}

impl PlanInputs {
    fn capture(
        service: &WorkService,
        task: &ManagerTaskRecord,
        payload: &Value,
        role: &str,
        kind: SessionKind,
        replan: bool,
    ) -> Option<Self> {
        let store = &service.ctx.store;
        let worker_scope = store
            .session_scope_for_task(&task.background_task_id)
            .ok()??;
        if worker_scope.removed_at.is_some()
            || worker_scope.bound_session != task.session_id
            || task.session_id.is_none()
        {
            return None;
        }
        let root = task_project_root(&service.ctx.project_root, task);
        let repository = crate::remote_workspaces::repository_for_task(&root, Some(task));
        let allow_paths = crate::work_allow_paths::recorded_list(task).unwrap_or_else(|| json!([]));
        let catalog_params = worker_catalog_params(store, &repository, kind, &allow_paths);
        let (head_scope, catalog_params) = crate::fetch_plan::production::worker_preflight_context(
            if kind == SessionKind::Worker {
                &allow_paths
            } else {
                &Value::Null
            },
            catalog_params,
            || store.resolve_head_scope(task.parent_session_id.as_deref().unwrap_or_default()),
        )
        .ok()?;
        let compaction = kind == SessionKind::Worker
            && role == BROCA_MASON_WORKLOAD
            && worker_compaction(&service.ctx.core_config, &repository).ok()?;
        let persona = loader::load_catalog_role(
            &CatalogRootInputs::from_environment(Some(&root)),
            role,
            None,
        );
        Some(Self {
            worker_scope,
            head_scope,
            run_started: task.started_at.unwrap_or(task.time_created),
            placement: task.worker_placement(),
            root,
            machine: store
                .get_local_machine_binding()
                .ok()?
                .map(|binding| binding.machine_id),
            allow_paths,
            catalog_params,
            compaction,
            model: task.model_json.clone(),
            prompt_model: payload["model"].clone(),
            role: role.into(),
            persona,
            replan,
        })
    }

    fn is_admitted(&self) -> bool {
        let Some(owner) = crate::scope_owner::current_scope_owner() else {
            return false;
        };
        let view = owner.synced_view();
        let view = view.borrow();
        view.scopes.get(&self.worker_scope.scope_ref) == Some(&self.worker_scope.scope_epoch)
            && self
                .head_scope
                .as_ref()
                .is_none_or(|head| view.scopes.get(&head.scope_ref) == Some(&head.scope_epoch))
    }
}

#[derive(PartialEq, Eq)]
struct ProviderEvidence {
    spawns: u64,
    catalog: Option<(usize, u64, Option<u64>)>,
}

impl ProviderEvidence {
    async fn capture(service: &WorkService) -> Self {
        let slot = service.ctx.catalog_consumer.lock().await;
        Self {
            spawns: crate::runner_head_refresh::provider_spawns(),
            catalog: slot.as_ref().map(|consumer| {
                let (epoch, generation) = consumer.observed_revision();
                (Arc::as_ptr(consumer) as usize, epoch, generation)
            }),
        }
    }

    fn unchanged_during_composition(&self, after: &Self) -> bool {
        self.spawns == after.spawns
            && (self.catalog == after.catalog
                // A composition that ran before anything read the daemon catalog has none to compare.
                || self.catalog.is_none())
    }
}
