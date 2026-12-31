use prefrontal_base::cause_answer;
use prefrontal_base::import_run::{
    can_retry_with_model, failed_model, failure_cause, failure_view, OwnerCall,
};
use prefrontal_core::causes::{import, Causes};
use prefrontal_core_store::import_run::{
    FrozenProject, ImportChange, ImportFailure, ImportRole, ImportRowSnapshot, ImportRowState,
    ImportRunSnapshot, ImportRunState, ImportStep, ImportWatch,
};
use serde_json::{json, Value};
use std::sync::Arc;

use super::{Refusal, Reply};

const LEGACY_CHAT_STEPS: [ImportStep; 8] = [
    ImportStep::Create,
    ImportStep::Scope,
    ImportStep::Check,
    ImportStep::Install,
    ImportStep::CodeHistory,
    ImportStep::History,
    ImportStep::FirstView,
    ImportStep::Adopt,
];

const PREPARED_CHAT_STEPS: [ImportStep; 9] = [
    ImportStep::Check,
    ImportStep::Prepare,
    ImportStep::Create,
    ImportStep::Scope,
    ImportStep::Install,
    ImportStep::CodeHistory,
    ImportStep::History,
    ImportStep::FirstView,
    ImportStep::Adopt,
];

/// Whether a persona's package still has to be installed on this computer.
pub(super) type MissingPersona = Arc<dyn Fn(&str) -> bool + Send + Sync>;

pub(super) fn row_view(
    projects: &[FrozenProject],
    row: &ImportRowSnapshot,
    blocked_by_head: bool,
    missing: &MissingPersona,
) -> Value {
    let names: &[ImportStep] = match row.role {
        None => &[ImportStep::Knowledge],
        Some(_) if row.uses_prepare => &PREPARED_CHAT_STEPS,
        Some(_) => &LEGACY_CHAT_STEPS,
    };
    let current = names
        .iter()
        .position(|step| *step == row.step)
        .expect("import row has a known step for its kind");
    let steps = names
        .iter()
        .enumerate()
        .map(|(index, step)| {
            use std::cmp::Ordering::*;
            let state = match index.cmp(&current) {
                Less => ImportRowState::Done,
                Equal => row.state,
                Greater
                    if row.step == ImportStep::Prepare
                        && row.agent_id.is_some()
                        && matches!(step, ImportStep::Create | ImportStep::Scope) =>
                {
                    ImportRowState::Done
                }
                Greater => ImportRowState::Pending,
            };
            json!({"name": step.as_str(), "state": state.as_str()})
        })
        .collect::<Vec<_>>();
    let mut view = json!({
        "kind": if row.role.is_some() { "chat" } else { "project" },
        "rowId": row.row_id, "projectId": row.project_id,
        "state": row.state.as_str(), "step": row.step.as_str(), "steps": steps,
    });
    if let Some(role) = row.role {
        let project = projects
            .iter()
            .find(|p| p.project_id == row.project_id)
            .expect("import row has a frozen project");
        let pick = project
            .head
            .iter()
            .chain(&project.hires)
            .find(|p| p.row_id == row.row_id)
            .expect("chat row has a frozen pick");
        view["role"] = json!(role.as_str());
        view["chat"] = json!(row.chat);
        view["name"] = json!(row.name_override.as_deref().unwrap_or(&pick.name));
        view["tag"] = json!(row.tag_override.as_deref().unwrap_or(&pick.tag));
        view["agentId"] = json!(row.agent_id);
        view["supervisorAgentId"] = json!(row.supervisor_agent_id);
        view["waitingOn"] = json!(row.waiting_on);
        // Creating the agent for the first chat installs its persona. The other
        // chats wait for that.
        if row.state == ImportRowState::Running
            && row.step == ImportStep::Create
            && row.agent_id.is_none()
            && pick.persona.starts_with('@')
            && missing(&pick.persona)
        {
            view["installing"] = json!({"package": pick.persona});
        }
        // Conversion runs inside prepare; once preparation answers for real or
        // the row leaves prepare, the driver clears `converting` from the row.
        if row.state == ImportRowState::Running && row.step == ImportStep::Prepare {
            if let Some(converting) = &row.converting {
                view["converting"] = match &converting.progress {
                    Some(progress) => json!({
                        "done_messages": progress.done_messages,
                        "all_messages": progress.all_messages,
                    }),
                    None => json!({}),
                };
            }
        }
    }
    if let Some(brought) = row.brought {
        view["brought"] = json!({"memories": brought.memories, "notes": brought.notes});
    }
    if let Some(stopped) = &row.failure {
        let (message, retryable) = failure_view(stopped);
        view["stopped"] = json!({"code": stopped.code, "message": message,
            "retryable": retryable, "detail": stopped.detail});
        if can_retry_with_model(row) {
            view["stopped"]["retryWith"] = json!(["model"]);
            if let Some(choice) = failed_model(row, stopped) {
                let detail = &mut view["stopped"]["detail"];
                if !detail.is_object() {
                    *detail = json!({});
                }
                detail["model"] = json!({"provider": choice["provider"], "model": choice["model"]});
                if choice["variant"].is_string() {
                    detail["model"]["variant"] = choice["variant"].clone();
                }
            }
        }
        if let Some(local) = cause_answer::for_answer([failure_cause(row, stopped)]) {
            let origin = Causes::from_detail(&stopped.detail);
            let causes = match (origin.as_ref(), refusing_module(row, stopped)) {
                (Some(origin), Some(module)) => origin.passed_on(local.first().clone(), module),
                (Some(origin), None) => {
                    // Some older rows don't say which owner refused. An entry
                    // that already names its owner can still be passed on.
                    let entries: Vec<_> = origin.iter().filter(|c| c.module.is_some()).collect();
                    let named = Causes::from_detail(&json!({"causes":entries}));
                    Causes::pass_on(
                        local.first().clone(),
                        named.as_ref(),
                        prefrontal_core::MODULE_ID,
                    )
                }
                (None, _) => local,
            };
            view["stopped"]["causes"] = json!(causes);
        }
    }
    if blocked_by_head {
        view["blocked"] = json!({
            "code": "import_head_stopped",
            "message": "This chat waits for the project's Fonso. Try again on that chat first; this one continues when the Fonso exists."
        });
        cause_answer::add_to(
            &mut view["blocked"],
            [import::import_waits_for_main_fonso()],
        );
    }
    view
}

fn refusing_module<'a>(row: &'a ImportRowSnapshot, stopped: &ImportFailure) -> Option<&'a str> {
    use prefrontal_base::runner_bind_identity::THALAMUS_MODULE_ID;
    use prefrontal_base::scope_record::{AFT, BROCA, MAGIC_CONTEXT};
    use OwnerCall::*;

    let call = stopped.failed_call.as_deref()?;
    if [Knowledge, Check, History]
        .iter()
        .any(|owner| owner.as_str() == call)
    {
        Some(MAGIC_CONTEXT)
    } else if call == CodeHistory.as_str() {
        Some(AFT)
    } else if call == Prepare.as_str() {
        Some(THALAMUS_MODULE_ID)
    } else if call == ListSources.as_str() {
        Some(BROCA)
    } else if [Install, FirstView, HostStart, SessionAdopt]
        .iter()
        .any(|owner| owner.as_str() == call)
    {
        row.failed_runner_module.as_deref()
    } else {
        None
    }
}

pub(super) fn run_view(run: &ImportRunSnapshot, missing: &MissingPersona) -> Value {
    let stopped_heads = run
        .rows
        .iter()
        .filter(|row| {
            row.role == Some(ImportRole::Head)
                && row.state == ImportRowState::Failed
                && row.agent_id.is_none()
        })
        .map(|row| row.row_id.as_str())
        .collect::<std::collections::HashSet<_>>();
    json!({
        "importId": run.import_id, "state": run.state.as_str(),
        "startedAtMs": run.started_at_ms, "endedAtMs": run.ended_at_ms,
        "rows": run.rows.iter().map(|row| {
            let blocked = row.waiting_on.as_deref().is_some_and(|id| stopped_heads.contains(id));
            row_view(&run.projects, row, blocked, missing)
        }).collect::<Vec<_>>(),
    })
}

pub(super) struct Watch {
    initial: Option<ImportRunSnapshot>,
    terminal: Option<Value>,
    ended: bool,
    projects: Vec<FrozenProject>,
    subscription: ImportWatch,
    missing: MissingPersona,
}

impl Watch {
    pub(super) fn new(
        run: ImportRunSnapshot,
        subscription: ImportWatch,
        missing: MissingPersona,
    ) -> Self {
        Self {
            projects: run.projects.clone(),
            initial: Some(run),
            terminal: None,
            ended: false,
            subscription,
            missing,
        }
    }

    pub(super) async fn next(&mut self) -> Reply<Option<Value>> {
        if let Some(run) = self.initial.take() {
            let view = run_view(&run, &self.missing);
            if run.state != ImportRunState::Running {
                self.terminal = Some(view.clone());
            }
            return Ok(Some(json!({"kind": "resync", "import": view})));
        }
        if let Some(view) = self.terminal.take() {
            self.ended = true;
            return Ok(Some(json!({"kind": "import", "import": view})));
        }
        if self.ended {
            return Ok(None);
        }
        let change = self
            .subscription
            .recv()
            .await
            .ok_or_else(|| Refusal::new("watch_lagged"))?;
        Ok(Some(match change.as_ref() {
            ImportChange::Row(row) => {
                json!({"kind": "row", "row": row_view(&self.projects, row, false, &self.missing)})
            }
            ImportChange::Run(run) => {
                self.ended = run.state != ImportRunState::Running;
                json!({"kind": "import", "import": run_view(run, &self.missing)})
            }
        }))
    }
}
