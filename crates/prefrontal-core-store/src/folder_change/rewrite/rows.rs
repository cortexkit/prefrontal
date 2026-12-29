use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use super::{json_error, Child, Cursor, Move, Questions, Source};

pub(super) fn rewrite(
    conn: &Connection,
    m: &Move<'_>,
    cursor: &mut Cursor,
    source: Source,
    key: &str,
) -> rusqlite::Result<()> {
    let revisitable = Path::new(&m.change.from_root).starts_with(m.to);
    let seen = revisitable
        && conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM folder_change_rewrite_seen
                WHERE change_id=?1 AND source=?2 AND row_key=?3)",
            params![m.change.id, source.table(), key],
            |r| r.get::<_, bool>(0),
        )?;
    if seen {
        return Ok(());
    }
    let changed = match source {
        Source::Item => item(conn, m, cursor, key)?,
        Source::Consult => consult(conn, m, cursor, key)?,
        Source::Execution => execution(conn, m, cursor, key)?,
        Source::Task => task(conn, m, cursor, key)?,
        Source::Evidence => evidence(conn, m, key)?,
        Source::ParkedAsk => parked_ask(conn, m, key)?,
        Source::Escape => path_column(
            conn,
            m,
            key,
            "worker_escape_request",
            "request_id",
            "folder",
        )?,
    };
    if revisitable && changed {
        conn.execute(
            "INSERT INTO folder_change_rewrite_seen(change_id,source,row_key) VALUES(?1,?2,?3)",
            params![m.change.id, source.table(), key],
        )?;
    }
    Ok(())
}

fn path_column(
    conn: &Connection,
    m: &Move<'_>,
    key: &str,
    table: &str,
    id: &str,
    column: &str,
) -> rusqlite::Result<bool> {
    let current: Option<String> = conn
        .query_row(
            &format!("SELECT {column} FROM {table} WHERE {id}=?1"),
            [key],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let Some(next) = current.as_deref().and_then(|path| m.path(path)) else {
        return Ok(false);
    };
    conn.execute(
        &format!("UPDATE {table} SET {column}=?2 WHERE {id}=?1"),
        params![key, next],
    )?;
    Ok(true)
}

fn evidence(conn: &Connection, m: &Move<'_>, key: &str) -> rusqlite::Result<bool> {
    let current: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT directory,project_id FROM primary_session_evidence WHERE session_id=?1",
            [key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((path, project)) = current else {
        return Ok(false);
    };
    let Some(path) = m
        .path(&path)
        .filter(|_| m.matches_project(project.as_deref()))
    else {
        return Ok(false);
    };
    conn.execute(
        "UPDATE primary_session_evidence SET directory=?2 WHERE session_id=?1",
        params![key, path],
    )?;
    Ok(true)
}

fn parked_ask(conn: &Connection, m: &Move<'_>, key: &str) -> rusqlite::Result<bool> {
    let pending = conn.query_row("SELECT EXISTS (SELECT 1 FROM ask_requests WHERE request_id=?1
         AND answered_at IS NULL AND auto_proceeded_at IS NULL AND consumed_at IS NULL AND canceled_at IS NULL)",
         [key], |r| r.get::<_, bool>(0))?;
    if !pending {
        return Ok(false);
    }
    path_column(conn, m, key, "policy_parked_ask", "ask_id", "project_root")
}

fn json_path(raw: &str, key: &str, m: &Move<'_>) -> rusqlite::Result<Option<String>> {
    let mut value: Value = serde_json::from_str(raw).map_err(json_error)?;
    let Some(path) = value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|path| m.path(path))
    else {
        return Ok(None);
    };
    value[key] = Value::String(path);
    serde_json::to_string(&value).map(Some).map_err(json_error)
}

fn item(conn: &Connection, m: &Move<'_>, cursor: &mut Cursor, id: &str) -> rusqlite::Result<bool> {
    let (path, defaults, unsettled): (Option<String>, Option<String>, bool) = conn.query_row(
        "SELECT w.origin_directory,w.run_defaults_json,w.status NOT IN ('done','cancelled')
         FROM work_items w LEFT JOIN consult c ON c.consult_id=w.campaign_id WHERE w.id=?1
           AND (c.caller_project_id IS NULL OR c.caller_project_id=?2 OR c.caller_project_id GLOB 'pj-implicit1-*')",
        params![id,m.change.project_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).optional()?.unwrap_or((None, None, false));
    let origin = path.as_deref().and_then(|path| m.path(path));
    if origin.is_none() && cursor.campaign.is_none() {
        return Ok(false);
    }
    cursor.item = Some(Child {
        id: id.into(),
        last: Vec::new(),
    });
    let defaults = if unsettled {
        defaults
            .as_deref()
            .map(|value| json_path(value, "root", m))
            .transpose()?
            .flatten()
    } else {
        None
    };
    if origin.is_none() && defaults.is_none() {
        return Ok(false);
    }
    conn.execute(
        "UPDATE work_items SET origin_directory=coalesce(?2,origin_directory),
                 run_defaults_json=coalesce(?3,run_defaults_json) WHERE id=?1",
        params![id, origin, defaults],
    )?;
    Ok(true)
}

fn consult(
    conn: &Connection,
    m: &Move<'_>,
    cursor: &mut Cursor,
    id: &str,
) -> rusqlite::Result<bool> {
    let (project, path, scope, live, kind, session): (Option<String>, String, String, bool, String, Option<String>) = conn.query_row(
        "SELECT caller_project_id,caller_directory,resolved_scope_json,
                phase NOT IN ('done','failed','superseded'),consult_kind,caller_session FROM consult WHERE consult_id=?1",
        [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)),
    )?;
    let Some(next) = m
        .path(&path)
        .filter(|_| m.matches_project(project.as_deref()))
    else {
        return Ok(false);
    };
    if kind != "verdict" {
        cursor.campaign = Some(Child {
            id: id.into(),
            last: Vec::new(),
        });
    }
    let scope = if live {
        json_path(&scope, "root", m)?
    } else {
        None
    };
    conn.execute("UPDATE consult SET caller_directory=?2,resolved_scope_json=coalesce(?3,resolved_scope_json)
                   WHERE consult_id=?1", params![id,next,scope])?;
    cursor.pending_evidence.extend(session);
    Ok(true)
}

fn execution(
    conn: &Connection,
    m: &Move<'_>,
    cursor: &mut Cursor,
    id: &str,
) -> rusqlite::Result<bool> {
    let (task, origin, parent_project, campaign_project): (String, Option<String>, Option<String>, Option<String>) = conn.query_row(
        "SELECT x.background_task_id,x.origin_directory,t.parent_project_id,c.caller_project_id
           FROM work_item_executions x LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
           LEFT JOIN work_items w ON w.id=x.work_item_id LEFT JOIN consult c ON c.consult_id=w.campaign_id WHERE x.id=?1",
        [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
    )?;
    if !m.matches_project(parent_project.as_deref())
        || !m.matches_project(campaign_project.as_deref())
    {
        return Ok(false);
    }
    cursor.pending_task = Some(task);
    let Some(next) = origin.as_deref().and_then(|path| m.path(path)) else {
        return Ok(false);
    };
    conn.execute(
        "UPDATE work_item_executions SET origin_directory=?2 WHERE id=?1",
        params![id, next],
    )?;
    Ok(true)
}

fn worktree(
    conn: &Connection,
    raw: &str,
    m: &Move<'_>,
    task: &str,
) -> rusqlite::Result<Option<String>> {
    let Some(binding) = m.binding else {
        return Ok(None);
    };
    let mut tree: Value = serde_json::from_str(raw).map_err(json_error)?;
    let current = &tree["executionBinding"];
    if current["projectId"].as_str() != Some(&m.change.project_id)
        || current["incarnation"]["kind"].as_str() != Some("token")
        || current["incarnation"]["value"].as_str() != Some(&binding.incarnation_token)
    {
        return Ok(None);
    }
    let Some(repo) = tree["repoRoot"].as_str() else {
        return Ok(None);
    };
    if current["root"].as_str() != Some(repo) {
        return Ok(None);
    }
    let Some(next) = m.path(repo) else {
        return Ok(None);
    };
    // The supplied common directory belongs to the relocated repository itself,
    // not to nested repositories that might happen to use the same token text.
    if Path::new(repo) != Path::new(&m.change.from_root) {
        return Ok(None);
    }
    let original = tree.clone();
    if let Some(path) = tree["path"].as_str().and_then(|path| m.path(path)) {
        tree["path"] = Value::String(path);
    }
    tree["repoRoot"] = Value::String(next.clone());
    tree["executionBinding"]["root"] = Value::String(next);
    tree["executionBinding"]["commonDir"] = Value::String(binding.common_dir.clone());
    tree["executionBinding"]["registrationEpoch"] =
        Value::String(binding.registration_epoch.clone());
    super::super::checkout::stage(conn, m.change, binding, task, &original, &tree)?;
    serde_json::to_string(&tree).map(Some).map_err(json_error)
}

fn task(conn: &Connection, m: &Move<'_>, cursor: &mut Cursor, id: &str) -> rusqlite::Result<bool> {
    let task = conn.query_row(
        "SELECT t.parent_project_id,t.parent_directory,t.worktree_json,coalesce(t.started_at,t.time_created),
                CASE WHEN EXISTS (SELECT 1 FROM work_item_executions x WHERE x.background_task_id=t.background_task_id)
                  THEN EXISTS (SELECT 1 FROM work_item_executions x JOIN work_items w ON w.id=x.work_item_id
                              WHERE x.background_task_id=t.background_task_id AND x.terminal_state IS NULL AND x.adoption_state IS NULL
                                AND w.status NOT IN ('done','cancelled') AND (t.finalized_at IS NULL OR NOT EXISTS (
                                    SELECT 1 FROM manager_task_evaluation e WHERE e.background_task_id=t.background_task_id)))
                  ELSE t.finalized_at IS NULL END,t.parent_session_id,t.session_id
           FROM manager_task t WHERE t.background_task_id=?1", [id], |r| {
            Ok((r.get::<_,Option<String>>(0)?, r.get::<_,Option<String>>(1)?, r.get::<_,Option<String>>(2)?,
                r.get::<_,i64>(3)?, r.get::<_,bool>(4)?, r.get::<_,Option<String>>(5)?, r.get::<_,Option<String>>(6)?))
        },
    ).optional()?;
    let Some((project, path, tree, started, unsettled, parent, session)) = task else {
        return Ok(false);
    };
    if !m.matches_project(project.as_deref()) {
        return Ok(false);
    }
    let origin = path.as_deref().and_then(|path| m.path(path));
    let moved_tree = if unsettled {
        tree.as_deref()
            .map(|value| worktree(conn, value, m, id))
            .transpose()?
            .flatten()
    } else {
        None
    };
    // Settlement uses the latest declaration as its fallback when the live task
    // has no checkout metadata. Older declarations and settled receipts are history.
    let mut snapshot_changed = false;
    if unsettled && tree.is_none() {
        let latest: Option<(i64, Option<String>)> = conn.query_row(
            "SELECT declaration_ordinal,execution_worktree_json FROM manager_task_result
             WHERE background_task_id=?1 AND snapshotted_at>=?2 ORDER BY declaration_ordinal DESC LIMIT 1",
            params![id,started], |r| Ok((r.get(0)?,r.get(1)?)),
        ).optional()?;
        if let Some((ordinal, Some(raw))) = latest {
            if let Some(snapshot) = worktree(conn, &raw, m, id)? {
                conn.execute(
                    "UPDATE manager_task_result SET execution_worktree_json=?3
                              WHERE background_task_id=?1 AND declaration_ordinal=?2",
                    params![id, ordinal, snapshot],
                )?;
                snapshot_changed = true;
            }
        }
    }
    if origin.is_some() || moved_tree.is_some() {
        conn.execute(
            "UPDATE manager_task SET parent_directory=coalesce(?2,parent_directory),
                       worktree_json=coalesce(?3,worktree_json),
                       worktree_version=worktree_version+(?3 IS NOT NULL),row_version=row_version+1
                       WHERE background_task_id=?1",
            params![id, origin, moved_tree],
        )?;
    }
    let changed = origin.is_some() || moved_tree.is_some() || snapshot_changed;
    if changed {
        cursor.pending_evidence.extend(parent);
        cursor.pending_evidence.extend(session);
    }
    if unsettled && changed {
        cursor.pending_questions = Some(Questions {
            task: id.into(),
            after: None,
            escape: false,
        });
    }
    Ok(changed)
}

pub(super) fn next_question(
    conn: &Connection,
    q: &mut Questions,
) -> rusqlite::Result<Option<(Source, String)>> {
    // The pending indexes are ordered by task then rowid. A question with no
    // stored task link is not evidence that a folder decision belongs to it.
    if !q.escape {
        let ask = conn.query_row("SELECT rowid,request_id FROM ask_requests INDEXED BY ask_requests_task_unsettled_idx
          WHERE task_id=?1 AND task_id IS NOT NULL AND consumed_at IS NULL AND canceled_at IS NULL
            AND rowid>?2 ORDER BY rowid LIMIT 1", params![q.task,q.after.unwrap_or(i64::MIN)],
            |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((next, id)) = ask {
            q.after = Some(next);
            return Ok(Some((Source::ParkedAsk, id)));
        }
        q.escape = true;
        q.after = None;
    }
    let escape = conn.query_row("SELECT rowid,request_id FROM worker_escape_request INDEXED BY worker_escape_request_pending_task
      WHERE task_id=?1 AND state='pending' AND rowid>?2 ORDER BY rowid LIMIT 1", params![q.task,q.after.unwrap_or(i64::MIN)],
        |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((next, id)) = escape {
        q.after = Some(next);
        return Ok(Some((Source::Escape, id)));
    }
    Ok(None)
}
