use std::sync::Arc;

use prefrontal_base::harness_move::DriverRegistry;
use prefrontal_core_store::{
    import_run::{ImportAdvance, ImportFailure, ImportRowState},
    replaced_computer::{ReplacementWork, CODE},
    runner_head::switch_harness::{app::AppSwitchCancel, SwitchState},
};

use super::{now_ms, ManagerOpError, ManagerRuntime};

impl ManagerRuntime {
    pub async fn sweep_computer_replacement(
        self: &Arc<Self>,
        switches: &DriverRegistry,
    ) -> Result<(), ManagerOpError> {
        if self
            .store
            .replaced_computer()
            .map_err(ManagerOpError::store)?
            .is_none()
        {
            return Ok(());
        }
        for work in self
            .store
            .pending_computer_replacement_work()
            .map_err(ManagerOpError::store)?
        {
            match self.cancel_replaced_computer_work(switches, &work).await {
                Ok(Some(outcome)) => self
                    .store
                    .finish_computer_replacement_work(&work, &outcome)
                    .map_err(ManagerOpError::store)?,
                Ok(None) => (),
                Err(error) => {
                    tracing::warn!(id=%work.id, kind=%work.kind, message=%error.message, "retrying work stopped on a replaced computer")
                }
            }
        }
        self.store
            .notify_kept_computer(now_ms())
            .map_err(ManagerOpError::store)?;
        Ok(())
    }

    async fn cancel_replaced_computer_work(
        self: &Arc<Self>,
        switches: &DriverRegistry,
        work: &ReplacementWork,
    ) -> Result<Option<String>, ManagerOpError> {
        let id = work.id.as_str();
        let now = now_ms();
        let outcome = match work.kind.as_str() {
            "worker" => {
                return self
                    .work
                    .cancel_for_replaced_computer(self.owned_work_ports(), id)
                    .await
            }
            "review" | "plan" => {
                let result = self
                    .campaign
                    .cancel_consult_for_replaced_computer(self.owned_campaign_ports(), id)
                    .await?;
                match result["state"].as_str() {
                    Some("canceled") | Some("already_terminal")
                        if result["terminalReason"] == CODE =>
                    {
                        "cancelled"
                    }
                    Some("canceled") | Some("already_terminal") => {
                        result["phase"].as_str().unwrap_or("ended")
                    }
                    _ => return Ok(None),
                }
                .to_owned()
            }
            "sidekick" => {
                if self.cancel_retired_sidekick(id)? {
                    "cancelled".into()
                } else {
                    self.store
                        .computer_replacement_sidekick_status(id)
                        .map_err(ManagerOpError::store)?
                        .unwrap_or_else(|| "not_found".into())
                }
            }
            "hire" => {
                let Some(_lock) = prefrontal_base::agent_hire::try_lock_hire_request(id) else {
                    return Ok(None);
                };
                self.store
                    .fail_hire_on_replaced_computer(id, now)
                    .map_err(ManagerOpError::store)?
                    .into()
            }
            "import" => return self.stop_import_on_replaced_computer(work, now),
            "program change" => {
                match self
                    .store
                    .cancel_app_runner_head_switch(id, CODE, now)
                    .map_err(ManagerOpError::store)?
                {
                    AppSwitchCancel::Started => {
                        switches.signal(id);
                        return Ok(None);
                    }
                    AppSwitchCancel::Unknown => "not_found".into(),
                    AppSwitchCancel::NotCancellable | AppSwitchCancel::Unchanged => {
                        let Some(row) = self
                            .store
                            .app_runner_head_switch(id)
                            .map_err(ManagerOpError::store)?
                        else {
                            return Ok(Some("not_found".into()));
                        };
                        let cancel_started = row
                            .app
                            .as_ref()
                            .and_then(|app| app.abort.as_ref())
                            .is_some();
                        if cancel_started && row.state == SwitchState::Running {
                            switches.signal(id);
                            return Ok(None);
                        }
                        match row.state {
                            SwitchState::Aborted => "cancelled",
                            SwitchState::Done => "done",
                            SwitchState::Stuck => "stuck",
                            SwitchState::Running => "running",
                        }
                        .into()
                    }
                }
            }
            "move" => {
                let Some(agent) = work.agent_id.as_deref() else {
                    return Ok(Some("not_found".into()));
                };
                return crate::agent_move::abort_on_replaced_computer(&self.store, id, agent, now)
                    .await
                    .map_err(|error| ManagerOpError::executor(error.message));
            }
            _ => {
                return Err(ManagerOpError::corrupt(
                    "Unknown kind of work recorded on a replaced computer.",
                ))
            }
        };
        Ok(Some(outcome))
    }

    fn stop_import_on_replaced_computer(
        &self,
        work: &ReplacementWork,
        now: i64,
    ) -> Result<Option<String>, ManagerOpError> {
        let Some(run) = self
            .store
            .import_run(&work.id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(Some("not_found".into()));
        };
        let Some(row) = run.rows.iter().find(|row| row.row_id == work.sub_id) else {
            return Ok(Some("not_found".into()));
        };
        if row.state == ImportRowState::Failed || row.state == ImportRowState::Done {
            let outcome = if row
                .failure
                .as_ref()
                .is_some_and(|failure| failure.code == CODE)
            {
                "cancelled"
            } else {
                row.state.as_str()
            };
            return Ok(Some(outcome.into()));
        }
        if run.state.as_str() != "running" {
            return Ok(Some(row.state.as_str().into()));
        }
        let mut next = row.clone();
        next.state = ImportRowState::Failed;
        next.waiting_on = None;
        next.failure = Some(ImportFailure {
            code: CODE.into(),
            message: self
                .store
                .replaced_computer()
                .map_err(ManagerOpError::store)?
                .map(|row| row.replacement.refusal())
                .unwrap_or_default(),
            detail: serde_json::Value::Null,
            retryable: false,
            failed_call: None,
            retry_keeps_attempt: false,
        });
        match self
            .store
            .advance_import_row(row, &next, now)
            .map_err(ManagerOpError::store)?
        {
            ImportAdvance::Applied => Ok(Some("cancelled".into())),
            ImportAdvance::Stale => Ok(None),
            ImportAdvance::Refused(_) => Ok(Some(row.state.as_str().into())),
        }
    }
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use super::*;
    use prefrontal_core::manager::ManagerTaskStore;
    use prefrontal_core_store::replaced_computer::{Replacement, ReplacementState};
    use serde_json::json;

    #[tokio::test]
    async fn kept_sweep_opens_only_the_fonso_confirmed_here_and_files_its_summary_first() {
        use prefrontal_core_store::{
            entorhinal_residence::EntorhinalResidence, inbox::InboxTarget,
        };
        let dir = prefrontal_core_store::ScratchDir::new("kept-computer-work");
        let path = dir.join("store.db");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "kept-computer-work",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let manager = Arc::new(ManagerRuntime::new_for_tests(
            store.clone(),
            dir.join("no-daemon"),
            path,
            dir.join("."),
        ));
        for agent in ["stayed", "moved"] {
            store
                .register_inbox_test_head(agent, "broca", agent)
                .unwrap();
        }
        let mut verdict = Replacement {
            id: "old-box".into(),
            by: Some("Other".into()),
            at_ms: 10,
            state: ReplacementState::Replaced,
        };
        store
            .observe_computer_replacement(verdict.clone(), 10)
            .unwrap();
        store.with_board_write_for_test(|conn| conn.execute(
            "INSERT INTO replaced_computer_work VALUES('old-box','worker','job','','stayed','work','Fix the build','cancelled')", [],
        )).unwrap();
        verdict.state = ReplacementState::Kept;
        store.observe_computer_replacement(verdict, 20).unwrap();
        let switches = crate::harness_move_clients::registry(&manager);
        manager.sweep_computer_replacement(&switches).await.unwrap();
        let held = |agent: &str| {
            store
                .inbox_move_hold_active(&InboxTarget::Head(agent.into()))
                .unwrap()
        };
        assert!(held("stayed") && held("moved"));
        for (agent, status) in [("stayed", "held_here"), ("moved", "held_elsewhere")] {
            store
                .record_entorhinal_residence(&EntorhinalResidence {
                    agent_id: agent.into(),
                    status: status.into(),
                    holder: Some("a-box".into()),
                    holder_box: None,
                    holder_name: None,
                    epoch: 1,
                    observed_at_ms: 21,
                })
                .unwrap();
        }
        manager.sweep_computer_replacement(&switches).await.unwrap();
        assert!(!held("stayed"));
        assert!(held("moved"));
        assert_eq!(
            store
                .with_board_write_for_test(|conn| conn.query_row(
                    "SELECT target_id FROM inbox_item WHERE family='computer_replacement_summary'",
                    [],
                    |r| r.get::<_, String>(0),
                ))
                .unwrap(),
            "stayed"
        );
    }

    #[tokio::test]
    async fn replaced_computer_stops_worker_without_discard_and_refuses_work_in_a_fresh_runtime() {
        let dir = prefrontal_core_store::ScratchDir::new("replaced-computer-worker");
        let path = dir.join("store.db");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "replaced-computer-worker",
            path.to_string_lossy(),
        );
        // The store test covers closing and reopening the database. Start a new
        // manager here without opening a second writer in the same process.
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let runtime = || {
            Arc::new(ManagerRuntime::new_for_tests(
                store.clone(),
                dir.join("no-daemon"),
                path.clone(),
                dir.join("."),
            ))
        };
        let manager = runtime();
        assert_ne!(manager.launch(json!({})).await.unwrap_err().code, CODE);
        let id = "bg_replaced_test";
        let checkout =
            crate::test_runtime::tasks::record_cancel_test_task(&manager, id, "running", None);
        manager
            .store
            .observe_computer_replacement(
                Replacement {
                    id: "10".repeat(16),
                    by: Some("Studio".into()),
                    at_ms: 10,
                    state: ReplacementState::Replaced,
                },
                12,
            )
            .unwrap();
        let pending = manager.store.pending_computer_replacement_work().unwrap();
        assert_eq!(pending.len(), 1);
        let switches = crate::harness_move_clients::registry(&manager);
        manager.sweep_computer_replacement(&switches).await.unwrap();
        assert!(manager
            .store
            .pending_computer_replacement_work()
            .unwrap()
            .is_empty());
        let task = manager.store.get_task(id).unwrap().unwrap();
        assert_eq!(task.task_state.as_deref(), Some("cancelled"));
        assert_eq!(task.terminal_reason.as_deref(), Some(CODE));
        assert!(std::path::Path::new(&checkout.path).exists());
        assert!(task.finalized_at.is_none());
        drop(switches);
        drop(manager);

        let manager = runtime();
        for (method, refused) in [
            ("manager.launch", manager.launch(json!({})).await),
            (
                "manager.retry_queued_launch",
                manager.retry_queued_launch_op(json!({})).await,
            ),
            ("athena.consult", manager.athena_consult_op(json!({})).await),
        ] {
            let error = refused.unwrap_err();
            assert_eq!(error.code, CODE, "{method}");
            assert_eq!(
                error.message,
                "This computer was replaced by Studio. Its Fonsos work there now."
            );
        }
        manager.refresh_health_store_snapshot(now_ms());
        assert_eq!(manager.domain_health().detail.as_deref(), Some("This computer was replaced by Studio. Its Fonsos work there now, so nothing starts here."));
    }
}
