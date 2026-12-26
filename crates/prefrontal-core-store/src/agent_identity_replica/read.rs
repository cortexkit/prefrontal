use super::{invalid, CutoverState, Placement, PlacementSnapshot};
use crate::{agent_registry::AgentRow, AlfonsoCoreStore, CoreStoreError};
use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;

impl AlfonsoCoreStore {
    /// When Fonsos and Projects last answered. It is asked again every half minute, so after a
    /// start this is about when core ran last, unless that module was gone before.
    pub fn last_heard_from_projects(&self) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT last_success_ms FROM agent_identity_replica_state WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_last_heard_from_projects_for_test(&self, at: i64) {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE agent_identity_replica_state SET last_success_ms=?1 WHERE singleton=1",
                [at],
            )
        })
        .unwrap();
    }
}

pub(crate) fn query_cutover_state(
    c: &Connection,
    identity_cut: bool,
) -> rusqlite::Result<Option<CutoverState>> {
    if !identity_cut {
        return Ok(None);
    }
    let state: String = c.query_row(
        "SELECT state FROM agent_identity_cutover WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    serde_json::from_value(Value::String(state))
        .map(Some)
        .map_err(|_| invalid("invalid cutover state"))
}

pub(crate) fn query_placement_snapshot(
    c: &Connection,
) -> rusqlite::Result<Option<PlacementSnapshot>> {
    let state = c
        .query_row(
            "SELECT watermark,last_success_ms,lag_ms FROM agent_placement_state WHERE singleton=1",
            [],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((watermark, last_success_ms, lag_ms)) = state else {
        return Ok(None);
    };
    let projects = c
        .prepare("SELECT * FROM agent_placement ORDER BY project_id")?
        .query_map([], placement_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some(PlacementSnapshot {
        watermark,
        last_success_ms,
        lag_ms,
        projects,
    }))
}

pub(super) fn placement_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Placement> {
    let roots: String = row.get("roots_json")?;
    // Read-only startup skips migrations and can read an older placement table.
    let rootless = match row.get("rootless") {
        Err(rusqlite::Error::InvalidColumnName(_)) => false,
        other => other?,
    };
    Ok(Placement {
        project_id: row.get("project_id")?,
        workspace_id: row.get("workspace_id")?,
        roots: serde_json::from_str(&roots).map_err(|_| invalid("corrupt placement"))?,
        rootless,
    })
}

pub(crate) fn query_placement_workspace(
    c: &Connection,
    agent: &AgentRow,
) -> rusqlite::Result<Option<String>> {
    let Some(project_id) = agent.project_id.as_deref() else {
        return Ok(agent.workspace_id.clone());
    };
    c.query_row(
        "SELECT workspace_id FROM agent_placement WHERE project_id=?1",
        [project_id],
        |r| r.get::<_, Option<String>>(0),
    )
    .optional()
    .map(Option::flatten)
}
