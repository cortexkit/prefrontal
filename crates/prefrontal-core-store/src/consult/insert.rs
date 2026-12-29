use super::{directory_key, CreateConsultInput, ProjectIdentitySnapshot};
use rusqlite::{params, Connection};

pub(super) fn insert_consult_row_tx(
    tx: &Connection,
    input: &CreateConsultInput,
    caller_identity: &ProjectIdentitySnapshot,
    now: i64,
) -> rusqlite::Result<()> {
    crate::folder_change::admit_folder(
        tx,
        Some(&caller_identity.project_id),
        &input.caller_directory,
    )?;
    tx.execute(
        "INSERT INTO consult
         (consult_id, caller_kind, caller_session, caller_directory, prompt_json, panel_context,
          resolved_scope_json, roster_json, selection_mode, effective_config_json,
          available_models_json, exclude_route_keys_json, subscription_keys_json,
           caller_provider_id, evidence_head_sha, evidence_ref, evidence_includes_json,
           phase, phase_epoch, round, created_at, updated_at,
           caller_origin_dir, caller_project_id, caller_project_id_provisional,
           caller_project_id_provisional_since)
          VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                  NULLIF(?15,''), ?16, ?17, 'classify', 0, -1, ?18, ?18, ?19, ?20, ?21, ?22)",
        params![
            input.consult_id,
            input.caller_kind,
            input.caller_session,
            directory_key(&input.caller_directory),
            input.prompt_json,
            input.panel_context,
            input.resolved_scope_json,
            input.roster_json,
            input.selection_mode,
            input.effective_config_json,
            input.available_models_json,
            input.exclude_route_keys_json,
            input.subscription_keys_json,
            input.caller_provider_id,
            input.evidence_head_sha,
            input.evidence_ref,
            input.evidence_includes_json,
            now,
            caller_identity.origin_dir,
            caller_identity.project_id,
            i64::from(caller_identity.provisional),
            caller_identity.provisional_since,
        ],
    )?;
    Ok(())
}
