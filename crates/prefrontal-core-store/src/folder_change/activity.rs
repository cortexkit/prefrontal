use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError, StoreRefusal};

pub(super) fn folder_is_held(
    conn: &Connection,
    project: Option<&str>,
    path: &str,
) -> rusqlite::Result<bool> {
    let mut query = if project.is_some() {
        conn.prepare_cached(
            "SELECT from_root FROM folder_change WHERE ended_at_ms IS NULL AND project_id=?1",
        )?
    } else {
        // A reservation with no project ID must still respect a hold at its path.
        conn.prepare_cached("SELECT from_root FROM folder_change WHERE ended_at_ms IS NULL")?
    };
    let mut rows = if let Some(project) = project {
        query.query([project])?
    } else {
        query.query([])?
    };
    while let Some(row) = rows.next()? {
        if Path::new(path).starts_with(row.get::<_, String>(0)?) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn admit_folder(
    conn: &Connection,
    project: Option<&str>,
    path: &str,
) -> rusqlite::Result<()> {
    if folder_is_held(
        conn,
        project.filter(|id| !id.starts_with("pj-implicit1-")),
        path,
    )? {
        return Err(StoreRefusal::ProjectFolderChanging.error());
    }
    Ok(())
}

pub(crate) fn admit_agent(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    let current = conn
        .query_row(
            "SELECT a.project_id,a.residence_address_json,b.project_root FROM agent a
           LEFT JOIN runner_head_binding b USING(agent_id) WHERE a.agent_id=?1",
            [agent],
            |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get(2)?,
                ))
            },
        )
        .optional()?;
    if let Some((project, address, binding)) = current {
        if let Some(path) =
            crate::agent_identity_replica::project_working_root(address.as_deref(), binding)
        {
            admit_folder(conn, project.as_deref(), &path)?;
        }
    }
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn project_folder_active_work(
        &self,
        project: &str,
        root: &str,
    ) -> Result<usize, CoreStoreError> {
        self.with_read(|conn| active_work(conn, project, root))
    }
}

pub(super) fn active_work(conn: &Connection, project: &str, root: &str) -> rusqlite::Result<usize> {
    let (prefix, end) = super::rewrite::below(root);
    // Starts from the few rows that are live, on indexes that exist anyway. An
    // index by folder would have to read every worker that ever ran when it is
    // made, which takes longer than a start may take.
    // An unrelated project at the same path does not block this one.
    conn.query_row(
        "WITH live AS (
                 SELECT parent_directory AS folder,parent_project_id AS project,
                        CASE WHEN json_valid(worktree_json) THEN worktree_json END AS tree
                   FROM manager_task INDEXED BY manager_task_owned_stall_source_idx
                  WHERE finalized_at IS NULL AND recovery_state='live'
                    AND status_snapshot IN ('pending','running','queued')
             ), workers AS (
                 SELECT 1 FROM live
                  WHERE ((folder=?1 OR (folder>=?2 AND folder<?3))
                         AND (project IS NULL OR project=?4 OR project GLOB 'pj-implicit1-*'))
                     OR ((tree->>'$.repoRoot'=?1 OR (tree->>'$.repoRoot'>=?2 AND tree->>'$.repoRoot'<?3))
                         AND coalesce(tree->>'$.executionBinding.projectId',?4)=?4)
             )
         SELECT (SELECT count(*) FROM workers)
              + (SELECT count(*) FROM consult INDEXED BY ownership_live_consults
                  WHERE phase NOT IN ('done','failed','superseded')
                    AND consult_role != 'partition_child'
                    AND (caller_directory=?1 OR (caller_directory>=?2 AND caller_directory<?3))
                    AND (caller_project_id IS NULL OR caller_project_id=?4 OR caller_project_id GLOB 'pj-implicit1-*'))
              + (SELECT count(DISTINCT b.request_id)
                   FROM session_scope s INDEXED BY session_scope_live_idx
                  CROSS JOIN sidekick_session_binding b ON b.scope_ref=s.scope_ref
                  CROSS JOIN agent_sidekick_work w ON w.request_id=b.request_id
                  WHERE s.removed_at IS NULL AND w.ended_at_ms IS NULL
                    AND (b.binding_root=?1 OR (b.binding_root>=?2 AND b.binding_root<?3))
                    AND (w.caller_project_id IS NULL OR w.caller_project_id=?4 OR w.caller_project_id GLOB 'pj-implicit1-*'))
              + (SELECT count(*) FROM hire_requests WHERE state='pending'
                    AND (bound_folder=?1 OR (bound_folder>=?2 AND bound_folder<?3))
                    AND (project_id IS NULL OR project_id=?4))",
        params![root, prefix, end, project],
        |r| r.get::<_, i64>(0).map(|count| count as usize),
    )
}
