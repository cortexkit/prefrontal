use rusqlite::Transaction;

use super::{PutToRest, Restored};

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    _report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    tx.execute("DELETE FROM main.restore_quick_sessions", [])?;
    // Only the backup's rows are checked on this computer. The incoming rows
    // already belong to it, including any unfinished opens and deletions.
    let marked = tx.execute(
        "UPDATE main.quick_sessions SET restore_epoch=NULL,
            restore_folder=CASE WHEN project_id IS NULL THEN 'own' ELSE 'project' END
         WHERE scope_live=1 AND delete_step=0",
        [],
    )?;
    if restored.here.is_some()
        && restored.this_computer
        && source_columns(tx, "quick_sessions")?
            .iter()
            .any(|name| name == "scope_epoch")
    {
        // The daemon may already have seen an epoch newer than the backup's.
        tx.execute_batch(
            "UPDATE main.quick_sessions AS saved
                SET scope_epoch=MAX(saved.scope_epoch,here.scope_epoch)
               FROM restore_here.quick_sessions AS here
              WHERE saved.id=here.id AND saved.scope=here.scope AND saved.restore_folder IS NOT NULL;",
        )?;
    }
    let copied = if restored.here.is_some() && !restored.this_computer {
        let copied = carry_sessions(tx, restored.run)?;
        super::gone_fonsos::release(tx, restored)?;
        copied
    } else {
        0
    };
    if marked != 0 || (restored.here.is_some() && !restored.this_computer) {
        crate::quick_sessions::next_version(tx)?;
    }
    Ok((marked + copied) as u64)
}

fn carry_sessions(tx: &Transaction<'_>, run: &str) -> rusqlite::Result<usize> {
    if source_columns(tx, "quick_sessions")?.is_empty()
        && source_columns(tx, "quick_session_names")?.is_empty()
    {
        return Ok(0);
    }
    const SESSIONS: &str =
        "id,session,project_id,folder,persona,persona_version,persona_incarnation,\
        persona_revision_json,persona_templates_json,title,model_provider,model_id,model_variant,\
        model_service_tier,runner,harness,scope,created_at_ms,open_request_key,opened,scope_live,\
        first_send_json,context_provider,delete_request_key,delete_step";
    const OPTIONAL: &[&str] = &[
        "person_title",
        "own_folder",
        "runner_ref",
        "last_activity_at_ms",
        "run_epoch",
        "run_seq",
        "last_turn_failure_json",
        "scope_epoch",
        "restore_folder",
        "restore_epoch",
    ];
    let names = columns(tx, "quick_session_names", "session,id", &[])?;
    let sessions = columns(tx, "quick_sessions", SESSIONS, OPTIONAL)?;
    let requests = columns(
        tx,
        "quick_session_requests",
        "request_key,method,fingerprint,reply_json",
        &[],
    )?;
    let personas = columns(
        tx,
        "quick_session_personas",
        "singleton,persona_0,persona_1,persona_2",
        &[],
    )?;
    columns(tx, "quick_session_version", "singleton,version", &[])?;

    // Keep the backup's chat address for deletions, finished or under way, before the
    // carried names displace its rows. The name survives deletion on the source computer.
    tx.execute(
        "INSERT INTO main.restore_quick_sessions(restore_run,session,runner,harness,kept)
         SELECT ?1,s.session,s.runner,s.harness,0
           FROM main.quick_sessions s JOIN restore_here.quick_session_names n USING(id)
          WHERE NOT EXISTS (SELECT 1 FROM restore_here.quick_sessions h
                              WHERE h.id=n.id AND h.delete_step=0)",
        [run],
    )?;
    tx.execute_batch(
        "DELETE FROM main.session_description WHERE scope_ref IN (
            SELECT s.scope FROM main.quick_sessions s JOIN restore_here.quick_session_names n USING(id)
            UNION SELECT scope FROM restore_here.quick_sessions);
         DELETE FROM main.quick_session_requests WHERE request_key IN (
            SELECT s.open_request_key FROM main.quick_sessions s JOIN restore_here.quick_session_names n USING(id)
            UNION SELECT s.delete_request_key FROM main.quick_sessions s JOIN restore_here.quick_session_names n USING(id));
         DELETE FROM main.quick_sessions WHERE id IN (SELECT id FROM restore_here.quick_session_names);
         DELETE FROM main.quick_session_names WHERE id IN (SELECT id FROM restore_here.quick_session_names);",
    )?;
    copy(tx, "quick_session_names", &names, "")?;
    let copied = copy(tx, "quick_sessions", &sessions, "")?;
    tx.execute(
        "INSERT INTO main.restore_quick_sessions(restore_run,session,runner,harness,kept)
         SELECT ?1,session,runner,harness,1 FROM restore_here.quick_sessions WHERE delete_step=0",
        [run],
    )?;
    copy(tx, "quick_session_requests", &requests, "OR REPLACE")?;
    tx.execute_batch(include_str!(
        "../../migrations/929_quick_session_receipts.sql"
    ))?;
    copy(tx, "quick_session_personas", &personas, "OR REPLACE")?;
    let descriptions = source_columns(tx, "session_description")?;
    if !descriptions.is_empty() {
        let cols = columns(tx, "session_description",
            "scope_ref,plan_id,scope_epoch,agent_id,project_id,role_contract,role_package,role_package_version,\
             read_only,step_transforms_json,recorded_at_ms,applied_at_ms,replaced_at_ms,ended_at_ms", &[])?;
        tx.execute(&format!(
            "INSERT INTO main.session_description({cols}) SELECT {cols} FROM restore_here.session_description
             WHERE scope_ref IN (SELECT scope FROM restore_here.quick_sessions)"
        ), [])?;
    }
    tx.execute(
        "UPDATE main.quick_session_version SET version=max(version,coalesce(
           (SELECT version FROM restore_here.quick_session_version WHERE singleton=1),0)) WHERE singleton=1",
        [],
    )?;
    Ok(copied)
}

fn copy(
    tx: &Transaction<'_>,
    table: &str,
    columns: &str,
    conflict: &str,
) -> rusqlite::Result<usize> {
    tx.execute(
        &format!(
        "INSERT {conflict} INTO main.{table}({columns}) SELECT {columns} FROM restore_here.{table}"
    ),
        [],
    )
}

fn source_columns(tx: &Transaction<'_>, table: &str) -> rusqlite::Result<Vec<String>> {
    tx.prepare("SELECT name FROM pragma_table_info(?1,'restore_here')")?
        .query_map([table], |row| row.get(0))?
        .collect()
}

pub(super) fn columns(
    tx: &Transaction<'_>,
    table: &str,
    required: &str,
    optional: &[&str],
) -> rusqlite::Result<String> {
    let source = source_columns(tx, table)?;
    let required = required.split(',');
    let exists = |column: &str| source.iter().any(|name| name == column);
    if let Some(column) = required.clone().find(|column| !exists(column)) {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "restore_here_missing_column:{table}.{column}"
        )));
    }
    Ok(required
        .chain(optional.iter().copied().filter(|column| exists(column)))
        .collect::<Vec<_>>()
        .join(","))
}
