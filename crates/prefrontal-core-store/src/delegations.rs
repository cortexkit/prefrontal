//! Durable rows for the caller-scoped `work.delegations` phone projection.

use rusqlite::{params, Row};

use crate::{AlfonsoCoreStore, CoreStoreError};

/// The complete set of delegation kinds that `work.delegations` can return.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelegationKind {
    Mason,
    Sidekick,
    Consult,
    SpecCampaign,
}

impl DelegationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Mason => "mason",
            Self::Sidekick => "sidekick",
            Self::Consult => "consult",
            Self::SpecCampaign => "spec_campaign",
        }
    }
}

/// One durable delegation candidate before process-local candidacy activity is overlaid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelegationStoreRow {
    pub id: String,
    pub kind: DelegationKind,
    pub title: String,
    pub status: String,
    pub worker_session_id: Option<String>,
    pub worker_harness: Option<String>,
    /// Generation activity only. Steering updates deliberately do not feed this timestamp.
    pub generation_activity_ms: i64,
    pub updated_at_ms: i64,
    pub created_at_ms: i64,
    pub terminal: bool,
    pub agent: Option<String>,
    pub worktree_json: Option<String>,
    pub launched_at_ms: Option<i64>,
    pub progress_json: Option<String>,
}

fn normalized_task_status(raw: &str) -> (&'static str, bool) {
    match raw {
        "completed" => ("completed", true),
        "error" | "interrupt" => ("failed", true),
        "cancelled" => ("cancelled", true),
        _ => ("", false),
    }
}

fn normalized_work_status(raw: &str) -> (&'static str, bool) {
    match raw {
        "done" => ("completed", true),
        "cancelled" => ("cancelled", true),
        _ => ("", false),
    }
}

fn normalized_consult_status(raw: &str) -> (&'static str, bool) {
    match raw {
        "done" => ("completed", true),
        "failed" => ("failed", true),
        "superseded" => ("cancelled", true),
        _ => ("", false),
    }
}

fn worker_harness(session_id: Option<&str>, substrate: Option<&str>) -> Option<String> {
    session_id.map(|_| {
        if substrate == Some("broca") {
            "broca".to_string()
        } else {
            "opencode".to_string()
        }
    })
}

fn prompt_title(prompt_json: &str, fallback: &str) -> String {
    serde_json::from_str::<serde_json::Value>(prompt_json)
        .ok()
        .and_then(|value| {
            value
                .get("prompt")
                .and_then(|value| value.as_str())
                .map(str::to_string)
        })
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

fn mason_row(row: &Row<'_>) -> rusqlite::Result<DelegationStoreRow> {
    let item_status: String = row.get("item_status")?;
    let task_status: Option<String> = row.get("task_status")?;
    let (item_normalized, item_terminal) = normalized_work_status(&item_status);
    let (task_normalized, task_terminal) = task_status
        .as_deref()
        .map(normalized_task_status)
        .unwrap_or(("", false));
    let terminal = item_terminal || task_terminal;
    let status = if item_terminal {
        item_normalized.to_string()
    } else if task_terminal {
        task_normalized.to_string()
    } else {
        task_status.unwrap_or(item_status)
    };
    let worker_session_id: Option<String> = row.get("worker_session_id")?;
    let substrate: Option<String> = row.get("substrate")?;
    Ok(DelegationStoreRow {
        id: row.get("id")?,
        kind: DelegationKind::Mason,
        title: row.get("title")?,
        status,
        worker_harness: worker_harness(worker_session_id.as_deref(), substrate.as_deref()),
        worker_session_id,
        generation_activity_ms: row.get("generation_activity_ms")?,
        updated_at_ms: row.get("updated_at_ms")?,
        created_at_ms: row.get("created_at_ms")?,
        terminal,
        agent: row.get("worker_agent")?,
        worktree_json: row.get("worker_worktree_json")?,
        launched_at_ms: row.get("launched_at_ms")?,
        progress_json: row.get("worker_progress_json")?,
    })
}

fn sidekick_row(row: &Row<'_>) -> rusqlite::Result<DelegationStoreRow> {
    let raw_status: String = row.get("task_status")?;
    let (normalized, terminal) = normalized_task_status(&raw_status);
    let worker_session_id: Option<String> = row.get("worker_session_id")?;
    let substrate: Option<String> = row.get("substrate")?;
    Ok(DelegationStoreRow {
        id: format!("wi_sk_{}", row.get::<_, String>("background_task_id")?),
        kind: DelegationKind::Sidekick,
        title: row.get("title")?,
        status: if normalized.is_empty() {
            raw_status
        } else {
            normalized.to_string()
        },
        worker_harness: worker_harness(worker_session_id.as_deref(), substrate.as_deref()),
        worker_session_id,
        generation_activity_ms: row.get("generation_activity_ms")?,
        updated_at_ms: row.get("updated_at_ms")?,
        created_at_ms: row.get("created_at_ms")?,
        terminal,
        agent: row.get("worker_agent")?,
        worktree_json: row.get("worker_worktree_json")?,
        launched_at_ms: row.get("launched_at_ms")?,
        progress_json: row.get("worker_progress_json")?,
    })
}

fn consult_row(row: &Row<'_>) -> rusqlite::Result<DelegationStoreRow> {
    let id: String = row.get("id")?;
    let raw_status: String = row.get("consult_status")?;
    let (normalized, terminal) = normalized_consult_status(&raw_status);
    let worker_session_id: Option<String> = row.get("worker_session_id")?;
    let prompt_json: String = row.get("prompt_json")?;
    Ok(DelegationStoreRow {
        title: prompt_title(&prompt_json, &id),
        id,
        kind: if row.get::<_, String>("consult_kind")? == "spec" {
            DelegationKind::SpecCampaign
        } else {
            DelegationKind::Consult
        },
        status: if normalized.is_empty() {
            raw_status
        } else {
            normalized.to_string()
        },
        worker_harness: worker_session_id.as_ref().map(|_| "broca".to_string()),
        worker_session_id,
        generation_activity_ms: row.get("generation_activity_ms")?,
        updated_at_ms: row.get("updated_at_ms")?,
        created_at_ms: row.get("created_at_ms")?,
        terminal,
        agent: None,
        worktree_json: None,
        launched_at_ms: None,
        progress_json: None,
    })
}

impl AlfonsoCoreStore {
    /// Join the durable delegation sources for one authenticated caller. When a
    /// session is available it is authoritative; directory scope is the legacy
    /// fallback and is never ORed with a different session's rows.
    pub fn list_delegation_rows(
        &self,
        caller_session: Option<&str>,
        caller_directory: Option<&str>,
        since_ms: i64,
        source_limit: usize,
    ) -> Result<Vec<DelegationStoreRow>, CoreStoreError> {
        let source_limit = i64::try_from(source_limit)
            .map_err(|_| CoreStoreError::new("delegation limit exceeds SQLite range".into()))?;
        let caller_directory = caller_directory.map(prefrontal_core::directory_key);
        self.with_conn(|connection| {
            let mut rows = Vec::new();
            let mut mason = connection.prepare(
                "SELECT wi.id,wi.title,wi.status AS item_status,
                        COALESCE(t.task_state,t.status_snapshot) AS task_status,
                        t.session_id AS worker_session_id,t.substrate,
                        t.agent AS worker_agent,t.worktree_json AS worker_worktree_json,
                        t.progress_json AS worker_progress_json,
                        COALESCE(t.started_at,t.queued_at,t.time_created,wi.created_at) AS launched_at_ms,
                        COALESCE(t.completed_at,t.started_at,t.queued_at,t.time_created,wi.created_at)
                          AS generation_activity_ms,
                         MAX(wi.updated_at,COALESCE(t.time_updated,wi.updated_at),COALESCE(heartbeat.time_updated,wi.updated_at)) AS updated_at_ms,
                        wi.created_at AS created_at_ms
                   FROM work_items wi
                   LEFT JOIN work_item_executions x ON x.id=(
                     SELECT newest.id FROM work_item_executions newest
                      WHERE newest.work_item_id=wi.id
                      ORDER BY newest.created_at DESC,newest.id DESC LIMIT 1
                   )
                    LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
                    LEFT JOIN manager_task_run_heartbeat heartbeat ON heartbeat.background_task_id=t.background_task_id
                  WHERE wi.type IN ('task','decision')
                    AND (x.id IS NOT NULL OR (
                      wi.campaign_id IS NOT NULL
                      AND wi.campaign_role LIKE 's%'
                      AND wi.campaign_role NOT LIKE '%v'
                      AND length(wi.campaign_role)>1
                      AND substr(wi.campaign_role,2) NOT GLOB '*[^0-9]*'
                    ))
                    AND (
                      (?1 IS NOT NULL AND CASE WHEN wi.campaign_id IS NOT NULL
                        THEN EXISTS(SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id AND c.caller_session=?1)
                        ELSE t.parent_session_id=?1 END)
                      OR (?1 IS NULL AND ?2 IS NOT NULL AND CASE WHEN wi.campaign_id IS NOT NULL
                        THEN EXISTS(SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?2)
                        ELSE COALESCE(x.origin_directory,t.parent_directory)=?2 END)
                    )
                    AND (
                      (wi.status NOT IN ('done','cancelled')
                       AND COALESCE(t.task_state,t.status_snapshot,wi.status) NOT IN
                         ('completed','error','cancelled','interrupt'))
                       OR MAX(wi.updated_at,COALESCE(t.time_updated,wi.updated_at),COALESCE(heartbeat.time_updated,wi.updated_at))>=?3
                    )
                  ORDER BY CASE WHEN wi.status IN ('done','cancelled')
                    OR COALESCE(t.task_state,t.status_snapshot,wi.status) IN
                      ('completed','error','cancelled','interrupt') THEN 1 ELSE 0 END,
                    updated_at_ms DESC,wi.id
                  LIMIT ?4",
            )?;
            rows.extend(
                mason
                    .query_map(
                        params![caller_session, caller_directory, since_ms, source_limit],
                        mason_row,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            );

            let mut sidekick = connection.prepare(
                "SELECT t.background_task_id,
                        COALESCE(NULLIF(t.description,''),NULLIF(t.agent,''),t.background_task_id) AS title,
                        COALESCE(t.task_state,t.status_snapshot) AS task_status,
                        t.session_id AS worker_session_id,t.substrate,
                        t.agent AS worker_agent,t.worktree_json AS worker_worktree_json,
                        t.progress_json AS worker_progress_json,
                        COALESCE(t.started_at,t.queued_at,t.time_created) AS launched_at_ms,
                        COALESCE(t.completed_at,t.started_at,t.queued_at,t.time_created) AS generation_activity_ms,
                         MAX(t.time_updated,COALESCE(heartbeat.time_updated,t.time_updated)) AS updated_at_ms,t.time_created AS created_at_ms
                    FROM manager_task t
                    LEFT JOIN manager_task_run_heartbeat heartbeat ON heartbeat.background_task_id=t.background_task_id
                  WHERE NOT EXISTS(SELECT 1 FROM work_item_executions x
                                    WHERE x.background_task_id=t.background_task_id)
                    AND ((?1 IS NOT NULL AND t.parent_session_id=?1)
                      OR (?1 IS NULL AND ?2 IS NOT NULL AND t.parent_directory=?2))
                    AND (COALESCE(t.task_state,t.status_snapshot) NOT IN
                         ('completed','error','cancelled','interrupt')
                       OR MAX(t.time_updated,COALESCE(heartbeat.time_updated,t.time_updated))>=?3)
                  ORDER BY CASE WHEN COALESCE(t.task_state,t.status_snapshot) IN
                    ('completed','error','cancelled','interrupt') THEN 1 ELSE 0 END,
                     updated_at_ms DESC,t.background_task_id
                  LIMIT ?4",
            )?;
            rows.extend(
                sidekick
                    .query_map(
                        params![caller_session, caller_directory, since_ms, source_limit],
                        sidekick_row,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            );

            let mut consult = connection.prepare(
                "SELECT c.consult_id AS id,c.consult_kind,c.prompt_json,c.phase AS consult_status,
                        (SELECT a.session_id FROM llm_attempt a
                          WHERE a.consult_id=c.consult_id AND a.state IN ('prepared','sent','canceling')
                          ORDER BY a.created_at DESC,a.attempt_id DESC LIMIT 1) AS worker_session_id,
                        COALESCE((SELECT MAX(COALESCE(a.settled_at,a.sent_at,a.created_at))
                                   FROM llm_attempt a WHERE a.consult_id=c.consult_id),c.created_at)
                          AS generation_activity_ms,
                        c.updated_at AS updated_at_ms,c.created_at AS created_at_ms
                   FROM consult c
                  WHERE c.parent_consult_id IS NULL
                    AND ((?1 IS NOT NULL AND c.caller_session=?1)
                      OR (?1 IS NULL AND ?2 IS NOT NULL AND c.caller_directory=?2))
                    AND (c.phase NOT IN ('done','failed','superseded') OR c.updated_at>=?3)
                  ORDER BY CASE WHEN c.phase IN ('done','failed','superseded') THEN 1 ELSE 0 END,
                    c.updated_at DESC,c.consult_id
                  LIMIT ?4",
            )?;
            rows.extend(
                consult
                    .query_map(
                        params![caller_session, caller_directory, since_ms, source_limit],
                        consult_row,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?,
            );
            Ok(rows)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests};

    fn store() -> AlfonsoCoreStore {
        let path = crate::scratch_root().join(format!(
            "delegations-store-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        open_migrated_for_tests(&dev_descriptor(
            "delegations-store-test",
            path.to_string_lossy(),
        ))
        .unwrap()
    }

    #[test]
    fn caller_scope_and_since_window_are_enforced_in_the_store_join() {
        let store = store();
        store
            .with_conn(|connection| {
                for (id, session, state, created, updated) in [
                    ("bg_live", "owner", "running", 100, 900),
                    ("bg_terminal_inside", "owner", "completed", 200, 800),
                    ("bg_terminal_outside", "owner", "completed", 300, 400),
                    ("bg_foreign", "foreign", "running", 400, 1_000),
                ] {
                    connection.execute(
                        "INSERT INTO manager_task
                         (background_task_id,parent_session_id,parent_directory,description,
                          task_state,status_snapshot,time_created,time_updated)
                         VALUES (?1,?2,'/project','row',?3,?3,?4,?5)",
                        params![id, session, state, created, updated],
                    )?;
                }
                Ok(())
            })
            .unwrap();

        let rows = store
            .list_delegation_rows(Some("owner"), Some("/project"), 500, 200)
            .unwrap();
        let ids = rows.iter().map(|row| row.id.as_str()).collect::<Vec<_>>();
        assert_eq!(ids, ["wi_sk_bg_live", "wi_sk_bg_terminal_inside"]);
        assert!(!ids.contains(&"wi_sk_bg_foreign"));
        assert!(!ids.contains(&"wi_sk_bg_terminal_outside"));
    }

    /// A sidekick row and a mason row are terminal exactly when their task is finished, for
    /// every state token core writes: a finished row outside the since window is dropped, and
    /// inside it carries its normalized status.
    #[test]
    fn a_delegation_row_is_terminal_exactly_when_its_task_is_finished() {
        use prefrontal_core::manager::task_state::CanonicalTaskState as S;
        let store = store();
        let states = crate::task_state_token_tests::core_written_states();
        store
            .with_conn(|connection| {
                for state in &states {
                    let label = state.label();
                    for task in [format!("bg_sk_{label}"), format!("bg_mason_{label}")] {
                        connection.execute(
                            "INSERT INTO manager_task
                             (background_task_id,parent_session_id,parent_directory,description,
                              task_state,status_snapshot,time_created,time_updated)
                             VALUES (?1,'owner','/project','row',?2,?3,100,100)",
                            params![task, state.task_state, state.status_snapshot],
                        )?;
                    }
                    connection.execute(
                        "INSERT INTO work_items (id,type,title,status,created_by,created_at,updated_at)
                         VALUES (?1,'task','mason','in_progress','owner',100,100)",
                        params![format!("wi_mason_{label}")],
                    )?;
                    connection.execute(
                        "INSERT INTO work_item_executions
                         (id,work_item_id,background_task_id,created_at,origin_directory)
                         VALUES (?1,?2,?3,100,'/project')",
                        params![
                            format!("wex_{label}"),
                            format!("wi_mason_{label}"),
                            format!("bg_mason_{label}")
                        ],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let ids = |label: &str| [format!("wi_sk_bg_sk_{label}"), format!("wi_mason_{label}")];

        let outside = store
            .list_delegation_rows(Some("owner"), Some("/project"), 500, 200)
            .unwrap();
        let inside = store
            .list_delegation_rows(Some("owner"), Some("/project"), 50, 200)
            .unwrap();
        for state in &states {
            for id in ids(&state.label()) {
                let listed = outside.iter().any(|row| row.id == id);
                assert_eq!(listed, !state.terminal(), "{id} outside the window");
                let row = inside
                    .iter()
                    .find(|row| row.id == id)
                    .unwrap_or_else(|| panic!("{id} is listed inside the window"));
                assert_eq!(row.terminal, state.terminal(), "{id}");
                let status = match state.state {
                    S::Completed => "completed",
                    S::Error | S::Interrupt => "failed",
                    S::Cancelled => "cancelled",
                    _ => state.task_state,
                };
                assert_eq!(row.status, status, "{id}");
            }
        }
    }
}
