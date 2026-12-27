use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::Transaction;

use super::{quick_sessions::columns, Restored};
use crate::runner_session_release::{insert_placed_release_intent, reason};

pub(super) fn release(tx: &Transaction<'_>, restored: &Restored<'_>) -> rusqlite::Result<()> {
    if restored.gone_fonsos.is_empty() {
        return Ok(());
    }
    for (table, needed) in [
        ("agent", "agent_id,residence_harness,residence_address_json"),
        (
            "runner_head_binding",
            "agent_id,runner_module,harness,native_session,project_root",
        ),
        (
            "runner_head_harness_switch",
            "agent_id,phase,source_binding_json",
        ),
        (
            "manager_task",
            "background_task_id,session_id,parent_directory,worktree_json,substrate,model_json",
        ),
        ("work_owner", "kind,id,agent_id"),
        (
            "consult",
            "consult_id,parent_consult_id,caller_directory,caller_session",
        ),
        ("llm_attempt", "consult_id,session_id,registry_context_json"),
        (
            "agent_sidekick_work",
            "agent_id,request_id,session_id,model_json",
        ),
        (
            "agent_sidekick_task_session",
            "request_id,session_id,resume_json,model_json",
        ),
        ("sidekick_session_binding", "session,binding_root"),
        ("session_scope", "task_id,attempt_session,workdir"),
    ] {
        columns(tx, table, needed, &[])?;
    }
    for agent in restored.gone_fonsos {
        chats(tx, agent, restored.now)?;
    }
    Ok(())
}

fn chats(tx: &Transaction<'_>, agent: &str, now: i64) -> rusqlite::Result<()> {
    // The local store is never changed. Only the addressing facts for the
    // sessions go into the restored store, not the agent that owned them or its work.
    let mut heads = tx.prepare_cached(
        "SELECT COALESCE(NULLIF(a.residence_address_json->>'$.project_root',''),b.project_root),
                COALESCE(a.residence_address_json->>'$.session',b.native_session),
                COALESCE(a.residence_harness,b.harness),b.runner_module,0
           FROM restore_here.agent a LEFT JOIN restore_here.runner_head_binding b USING(agent_id)
          WHERE a.agent_id=?1
          UNION ALL
         SELECT source_binding_json->>'$.project_root', source_binding_json->>'$.native_session',
                source_binding_json->>'$.harness', source_binding_json->>'$.runner_module',1
           FROM restore_here.runner_head_harness_switch WHERE agent_id=?1 AND phase='committed'",
    )?;
    let mut rows = heads.query([agent])?;
    while let Some(row) = rows.next()? {
        let (Some(root), Some(session), Some(harness)) = (
            row.get::<_, Option<String>>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
        ) else {
            continue;
        };
        let runner: Option<String> = row.get(3)?;
        let Some(runner) =
            runner
                .as_deref()
                .filter(|name| !name.is_empty())
                .or(match harness.as_str() {
                    "broca" => Some("broca"),
                    "opencode2" | "claude-code" | "antigravity" | "pi" => Some("thalamus-harness"),
                    _ => None,
                })
        else {
            continue;
        };
        let reason = if row.get::<_, bool>(4)? {
            reason::LEFT_SESSION
        } else {
            reason::AGENT_TERMINAL
        };
        insert_placed_release_intent(
            tx,
            &root,
            &session,
            reason,
            now,
            &WorkerPlacement::new(runner, Some(&harness)),
        )?;
    }
    workflow_chats(tx, agent, now)
}

fn workflow_chats(tx: &Transaction<'_>, agent: &str, now: i64) -> rusqlite::Result<()> {
    let mut tasks = tx.prepare_cached(
        "SELECT t.session_id, COALESCE(s.workdir,
                CASE WHEN json_valid(t.worktree_json) THEN t.worktree_json->>'$.path' END,t.parent_directory),
                t.model_json,t.substrate
           FROM restore_here.work_owner o JOIN restore_here.manager_task t ON t.background_task_id=o.id
           LEFT JOIN restore_here.session_scope s ON s.task_id=t.background_task_id
          WHERE o.kind='task' AND o.agent_id=?1 AND t.session_id IS NOT NULL",
    )?;
    let mut rows = tasks.query([agent])?;
    while let Some(row) = rows.next()? {
        let session: String = row.get(0)?;
        let Some(root) = row.get::<_, Option<String>>(1)? else {
            continue;
        };
        let model: Option<String> = row.get(2)?;
        let substrate: Option<String> = row.get(3)?;
        if let Some(placement) =
            WorkerPlacement::stored_for_task(model.as_deref(), substrate.as_deref())
        {
            workflow(tx, &root, &session, &placement, now)?;
        }
    }

    let mut seats = tx.prepare_cached(
        "WITH RECURSIVE owned(id) AS (
           SELECT id FROM restore_here.work_owner WHERE kind='consult' AND agent_id=?1
           UNION SELECT c.consult_id FROM restore_here.consult c JOIN restore_here.runner_head_binding b
                   ON c.caller_session=b.native_session WHERE b.agent_id=?1
           UNION SELECT c.consult_id FROM restore_here.consult c JOIN owned ON c.parent_consult_id=owned.id
         )
         SELECT a.session_id, COALESCE(s.workdir,c.caller_directory),
                a.registry_context_json->>'$.workerPlacement'
           FROM owned JOIN restore_here.consult c ON c.consult_id=owned.id
           JOIN restore_here.llm_attempt a USING(consult_id)
           LEFT JOIN restore_here.session_scope s ON s.attempt_session=a.session_id",
    )?;
    let mut rows = seats.query([agent])?;
    while let Some(row) = rows.next()? {
        let session: String = row.get(0)?;
        let root: String = row.get(1)?;
        let placement = row
            .get::<_, Option<String>>(2)?
            .and_then(|json| serde_json::from_str(&json).ok())
            .unwrap_or_default();
        workflow(tx, &root, &session, &placement, now)?;
    }

    let mut sidekicks = tx.prepare_cached(
        "WITH sessions AS (
           SELECT w.session_id, NULL AS resume, w.model_json FROM restore_here.agent_sidekick_work w WHERE w.agent_id=?1
             AND NOT EXISTS (SELECT 1 FROM restore_here.agent_sidekick_task_session s WHERE s.request_id=w.request_id AND s.session_id=w.session_id)
           UNION ALL SELECT s.session_id,s.resume_json,s.model_json FROM restore_here.agent_sidekick_task_session s
                 JOIN restore_here.agent_sidekick_work w USING(request_id) WHERE w.agent_id=?1
         )
         SELECT s.session_id,COALESCE(b.binding_root,h.project_root,a.residence_address_json->>'$.project_root'),
                s.resume->>'$.runner',COALESCE(s.resume->>'$.route',s.model_json)
           FROM sessions s LEFT JOIN restore_here.sidekick_session_binding b ON b.session=s.session_id
           LEFT JOIN restore_here.runner_head_binding h ON h.agent_id=?1
           LEFT JOIN restore_here.agent a ON a.agent_id=?1 WHERE s.session_id IS NOT NULL",
    )?;
    let mut rows = sidekicks.query([agent])?;
    while let Some(row) = rows.next()? {
        let session: String = row.get(0)?;
        let Some(root) = row.get::<_, Option<String>>(1)? else {
            continue;
        };
        let model: Option<String> = row.get(3)?;
        let placement = row
            .get::<_, Option<String>>(2)?
            .and_then(|json| serde_json::from_str(&json).ok())
            .or_else(|| {
                model
                    .and_then(|json| serde_json::from_str(&json).ok())
                    .as_ref()
                    .and_then(WorkerPlacement::from_model)
            })
            .unwrap_or_default();
        workflow(tx, &root, &session, &placement, now)?;
    }
    Ok(())
}

fn workflow(
    tx: &Transaction<'_>,
    root: &str,
    session: &str,
    placement: &WorkerPlacement,
    now: i64,
) -> rusqlite::Result<()> {
    insert_placed_release_intent(
        tx,
        root,
        session,
        reason::FONSO_RESTORED_AWAY,
        now,
        placement,
    )
}
