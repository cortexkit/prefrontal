//! Check the caller's workspace seat and the target's workspace membership in
//! the same committed snapshot as the data, so a project move cannot split the check and read.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::{json, Value};

use crate::{agent_identity_replica::placement_workspace_sql, AlfonsoCoreStore, CoreStoreError};

const ALFONSO_ROLES: &str = "('head','hiree','workspace_head')";

pub enum WorkspaceRead<'a> {
    Agents,
    Board(&'a str),
    Work(&'a str),
    Asks(&'a str),
}

impl<'a> WorkspaceRead<'a> {
    pub fn target(&self) -> Option<&'a str> {
        match *self {
            Self::Agents => None,
            Self::Board(agent) | Self::Work(agent) | Self::Asks(agent) => Some(agent),
        }
    }
}

pub enum WorkspaceSnapshot {
    Local(Value),
    HeldElsewhere,
}

#[derive(Debug)]
pub enum WorkspaceReadRefusal {
    NotWorkspaceHead,
    TargetOutsideWorkspace,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReportingHead {
    pub agent_id: String,
    pub name: String,
}

#[derive(Debug, Default)]
pub struct HeadReportingTree {
    pub reports_to: Option<ReportingHead>,
    pub reports: Vec<ReportingHead>,
}

impl AlfonsoCoreStore {
    pub fn head_reporting_tree(&self, agent: &str) -> Result<HeadReportingTree, CoreStoreError> {
        if !self.is_agent_identity_cut() {
            return Ok(HeadReportingTree::default());
        }
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT 1 AS is_supervisor, s.agent_id, s.name
                 FROM agent_identity_replica_agent a
                 JOIN agent_identity_replica_agent s ON s.agent_id=a.supervisor_agent_id
                 WHERE a.agent_id=?1 AND s.role='workspace_head' AND s.terminal_reason IS NULL
                 UNION ALL
                 SELECT 0, agent_id, name FROM agent_identity_replica_agent
                 WHERE supervisor_agent_id=?1 AND terminal_reason IS NULL
                   AND role IN ('head', 'workspace_head')
                 ORDER BY is_supervisor DESC, name, agent_id",
            )?;
            let mut rows = query.query([agent])?;
            let mut tree = HeadReportingTree::default();
            while let Some(row) = rows.next()? {
                let head = ReportingHead {
                    agent_id: row.get(1)?,
                    name: row.get(2)?,
                };
                if row.get::<_, bool>(0)? {
                    tree.reports_to = Some(head);
                } else {
                    tree.reports.push(head);
                }
            }
            Ok(tree)
        })
    }

    pub fn workspace_tool_allowed(&self, caller: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| Ok(workspace_head_workspace_in(conn, caller)?.is_some()))
    }

    /// The workspace that this live agent heads.
    pub fn workspace_headed_by(&self, agent: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| workspace_head_workspace_in(conn, agent))
    }

    /// The project that this live agent leads.
    pub fn project_led_by(&self, agent: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT project_id FROM agent
                 WHERE agent_id=?1 AND role='head' AND terminal_reason IS NULL",
                [agent],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    pub fn is_live_workspace_head_in(
        &self,
        agent: &str,
        workspace: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            Ok(workspace_head_workspace_in(conn, agent)?.as_deref() == Some(workspace))
        })
    }

    pub fn workspace_read(
        &self,
        caller: &str,
        read: WorkspaceRead<'_>,
        now: i64,
    ) -> Result<Result<WorkspaceSnapshot, WorkspaceReadRefusal>, CoreStoreError> {
        let cut = self.is_agent_identity_cut();
        self.with_read(|conn| {
            let Some(workspace) = workspace_head_workspace_in(conn, caller)? else {
                return Ok(Err(WorkspaceReadRefusal::NotWorkspaceHead));
            };
            if let Some(target) = read.target() {
                if !target_in_workspace(conn, target, &workspace)? {
                    return Ok(Err(WorkspaceReadRefusal::TargetOutsideWorkspace));
                }
                if crate::entorhinal_residence::held_elsewhere(conn, target)? {
                    return Ok(Ok(WorkspaceSnapshot::HeldElsewhere));
                }
            }
            Ok(Ok(WorkspaceSnapshot::Local(match read {
                WorkspaceRead::Agents => json!({"agents": agents_in(conn, &workspace, cut)?}),
                _ => self.workspace_target_in(conn, read, now)?,
            })))
        })
    }

    pub fn fleet_workspace_read(
        &self,
        read: WorkspaceRead<'_>,
        now: i64,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(agent) = read.target() else {
                return Ok(None);
            };
            if !crate::entorhinal_residence::claim_held_here(conn, agent)? {
                return Ok(None);
            }
            self.workspace_target_in(conn, read, now).map(Some)
        })
    }

    fn workspace_target_in(
        &self,
        conn: &Connection,
        read: WorkspaceRead<'_>,
        now: i64,
    ) -> rusqlite::Result<Value> {
        Ok(match read {
            WorkspaceRead::Board(agent) => {
                json!({"board": self.workspace_board_in(conn, agent, now)?})
            }
            WorkspaceRead::Work(agent) => work_in(conn, agent)?,
            WorkspaceRead::Asks(agent) => json!({"asks": asks_in(conn, agent)?}),
            WorkspaceRead::Agents => unreachable!("a workspace target read is not a roster"),
        })
    }
}

pub(crate) fn workspace_head_workspace_in(
    conn: &Connection,
    caller: &str,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT workspace_id FROM agent
         WHERE agent_id=?1 AND terminal_reason IS NULL AND role='workspace_head' AND project_id IS NULL",
        [caller],
        |row| row.get::<_, Option<String>>(0),
    )
    .optional()
    .map(Option::flatten)
}

fn target_in_workspace(conn: &Connection, agent: &str, workspace: &str) -> rusqlite::Result<bool> {
    let placement = placement_workspace_sql("a");
    conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NULL
                 AND a.role IN {ALFONSO_ROLES} AND ({placement})=?2)"
        ),
        params![agent, workspace],
        |row| row.get(0),
    )
}

fn agents_in(conn: &Connection, workspace: &str, cut: bool) -> rusqlite::Result<Vec<Value>> {
    let placement = placement_workspace_sql("a");
    let supervisor = if cut {
        "(SELECT r.supervisor_agent_id FROM agent_identity_replica_agent r WHERE r.agent_id=a.agent_id)"
    } else {
        "NULL"
    };
    let mut statement = conn.prepare(&format!(
        "SELECT a.agent_id, a.name, a.role, a.project_id, {supervisor}, p.purpose,
                EXISTS(SELECT 1 FROM entorhinal_residence e WHERE e.agent_id=a.agent_id AND e.status='held_elsewhere')
         FROM agent a LEFT JOIN agent_purpose p USING (agent_id)
         WHERE a.terminal_reason IS NULL AND a.role IN {ALFONSO_ROLES} AND ({placement})=?1
         ORDER BY a.agent_id"
    ))?;
    let rows = statement.query_map([workspace], |row| {
        let mut row_value = json!({
            "agent_id": row.get::<_, String>(0)?,
            "name": row.get::<_, String>(1)?,
            "role": row.get::<_, String>(2)?,
            "project_id": row.get::<_, Option<String>>(3)?,
            "supervisor_agent_id": row.get::<_, Option<String>>(4)?,
            "purpose": row.get::<_, Option<String>>(5)?,
        });
        if row.get::<_, bool>(6)? {
            row_value["residence"] = json!("held_elsewhere");
        }
        Ok(row_value)
    })?;
    rows.collect()
}

fn work_in(conn: &Connection, agent: &str) -> rusqlite::Result<Value> {
    let waiting = crate::work_list::workspace_waiting_work_in(conn, agent)?;
    let waiting_ids: BTreeSet<_> = waiting
        .iter()
        .filter_map(|row| row["work_id"].as_str())
        .collect();
    let mut statement = conn.prepare(
        "SELECT wi.id, wi.title, wi.campaign_id, wi.status FROM work_owner o
         JOIN work_items wi ON wi.id=o.id
         WHERE o.agent_id=?1 AND o.kind='item' AND wi.type IN ('task','decision','epic')
           AND wi.status IN ('open','in_progress','blocked')
         ORDER BY wi.updated_at DESC, wi.id",
    )?;
    let mut rows = statement.query([agent])?;
    let mut items = Vec::new();
    while let Some(row) = rows.next()? {
        let id = row.get::<_, String>(0)?;
        if !waiting_ids.contains(id.as_str()) {
            items.push(json!({
                "work_id": id,
                "title": row.get::<_, String>(1)?,
                "campaign_id": row.get::<_, Option<String>>(2)?,
                "state": row.get::<_, String>(3)?,
            }));
        }
    }
    Ok(json!({"items":items,"waiting":waiting}))
}

fn asks_in(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<Value>> {
    let head = crate::residence_session::board_head(conn, agent)?;
    // Select only open-ask metadata; the full ask and its answer are not read.
    let mut statement = conn.prepare(
        "SELECT request_id, question, asked_at FROM ask_requests
         WHERE answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
           AND (COALESCE(asker_agent_id,head_agent_id)=?1
             OR (recipient_kind='parent_session' AND parent_session_id=?2))
         ORDER BY asked_at, request_id",
    )?;
    let rows = statement.query_map(params![agent, head.map(|head| head.session_id)], |row| {
        Ok(json!({
            "ask_id": row.get::<_, String>(0)?,
            "question": row.get::<_, String>(1)?,
            "state": "open",
            "created_at": row.get::<_, i64>(2)?,
        }))
    })?;
    rows.collect()
}
