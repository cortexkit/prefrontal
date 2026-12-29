use prefrontal_core::directory_key;
use prefrontal_core::manager::task_record::{ManagerTaskRecord, RecordTaskInput};
use rusqlite::{params, Connection};

use super::{require_worktree_identity, row_to_task};

pub(super) fn insert_task_row(
    connection: &Connection,
    input: &RecordTaskInput,
    launch_idempotency_key: Option<&str>,
    now: i64,
) -> rusqlite::Result<ManagerTaskRecord> {
    require_worktree_identity(input.worktree_json.as_deref())?;
    admit_new_work(connection, input, None)?;
    let worker_role_json = input
        .worker_role
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    connection.execute(
        "INSERT INTO manager_task (
            background_task_id, root_session_id, parent_session_id, parent_message_id,
            parent_directory, description, prompt, agent, parent_agent,
            task_state, status_snapshot, owner_provider_id, parent_provider_id,
            substrate,
            recovery_state, resume_allowed, manual_resume_required, resume_nudge_attempts,
            parent_model_json, parent_tools_json, model_json, fallback_chain_json,
            system_content, session_permission_json, worktree_json, routing_json,
            concurrency_group, spawn_depth, ttl, write_output_to_file, output_file_path,
            retain_until, queued_at, initial_prompt_json, row_version, worktree_version,
            time_created, time_updated, parent_tool_call_id, launch_idempotency_key, worker_role_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?30,
            ?31, 'live', 0, 0, 0, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20,
            ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, 1, 1, ?29, ?29, ?32, ?33, ?34)",
        params![
            input.background_task_id,
            input.root_session_id,
            input.parent_session_id,
            input.parent_message_id,
            input.parent_directory.as_deref().map(directory_key),
            input.description,
            input.prompt,
            input.agent,
            input.parent_agent,
            input.task_state,
            input.status_snapshot,
            input.owner_provider_id,
            input.parent_model_json,
            input.parent_tools_json,
            input.model_json,
            input.fallback_chain_json,
            input.system_content,
            input.session_permission_json,
            input.worktree_json,
            input.routing_json,
            input.concurrency_group,
            input.spawn_depth,
            input.ttl,
            i64::from(input.write_output_to_file),
            input.output_file_path,
            input.retain_until,
            input.queued_at,
            input.initial_prompt_json,
            now,
            input.parent_provider_id,
            input.substrate,
            input.parent_tool_call_id,
            launch_idempotency_key,
            worker_role_json,
        ],
    )?;
    if input.task_state.as_deref() == Some("completed") {
        super::delivery_backfill::refresh_candidate(connection, &input.background_task_id)?;
    }
    // Every launched worker is registered under its own scope from the start,
    // written with the task row so neither exists without the other.
    crate::session_scope::refresh_task_scope_tx(connection, &input.background_task_id, now)?;
    connection.execute(
        "UPDATE session_scope SET workdir=?2 WHERE task_id=?1",
        params![input.background_task_id, input.scope_workdir],
    )?;
    connection.query_row(
        "SELECT * FROM manager_task WHERE background_task_id = ?1",
        params![input.background_task_id],
        |row| row_to_task(connection, row),
    )
}

pub(super) fn admit_new_work(
    connection: &Connection,
    input: &RecordTaskInput,
    project: Option<&str>,
) -> rusqlite::Result<()> {
    if let Some(parent) = input.parent_directory.as_deref() {
        crate::folder_change::admit_folder(connection, project, parent)?;
    }
    if let Some(tree) = input
        .worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
    {
        if let Some(root) = tree["repoRoot"].as_str() {
            let owner = tree["executionBinding"]["projectId"].as_str().or(project);
            crate::folder_change::admit_folder(connection, owner, root)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::task_record::{WorkerRoleChoice, WorkerRoleSource};
    use prefrontal_core::manager::ManagerTaskStore;

    #[test]
    fn mason_role_record_survives_reload_and_legacy_rows_are_unrecorded() {
        let scratch = crate::ScratchDir::new("mason-role-attribution");
        let path = scratch.path().join("core.sqlite");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "mason-role-attribution",
            path.to_string_lossy(),
        ))
        .unwrap();
        store.with_conn(|conn| conn.execute("INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated) VALUES ('bg_legacy','completed',1,1)", [])).unwrap();
        let role = WorkerRoleChoice {
            id: "@cortexkit/role-a@1.2.3".into(),
            digest: Some("1".repeat(64)),
            source: WorkerRoleSource::Persona,
            agent_id: Some("agent_alfonso".into()),
        };
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_catalog".into(),
                    status_snapshot: "pending".into(),
                    agent: Some("mason".into()),
                    worker_role: Some(role.clone()),
                    ..Default::default()
                },
                42,
            )
            .unwrap();
        assert_eq!(
            store.get_task("bg_legacy").unwrap().unwrap().worker_role,
            None
        );
        assert_eq!(
            store.get_task("bg_catalog").unwrap().unwrap().worker_role,
            Some(role)
        );
    }
}
