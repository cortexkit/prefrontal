use super::*;
use crate::agent_identity_replica::{AppliedPair, CutoverState, PlacementSnapshot};
use crate::{CoreStoreError, CoreStoreErrorKind};
use rusqlite::{params_from_iter, types::Value as SqlValue};

/// A read-only view over one committed SQLite snapshot. Local registry data
/// (for example machine bindings) and the replica checkpoint share the view.
/// Flow-instance writes can commit during the read without changing that snapshot.
pub struct AgentRegistryRead<'a> {
    connection: &'a Connection,
    identity_cut: bool,
}

impl AlfonsoCoreStore {
    /// Primary-session evidence whose session is currently an unambiguous,
    /// unmanaged primary board. The single read snapshot replaces the point
    /// resolver, agent load and primary-board lookup for every evidence row.
    pub fn list_primary_board_session_evidence(
        &self,
    ) -> Result<Vec<prefrontal_core::manager::store::PrimarySessionEvidence>, AgentRegistryError>
    {
        self.with_read(primary_board_session_evidence)
            .map_err(storage_error)
    }

    pub fn with_agent_registry_read<T>(
        &self,
        read: impl FnOnce(&AgentRegistryRead<'_>) -> T,
    ) -> Result<T, CoreStoreError> {
        self.with_read(|connection| {
            Ok(read(&AgentRegistryRead {
                connection,
                identity_cut: self.is_agent_identity_cut(),
            }))
        })
    }
}

impl AgentRegistryRead<'_> {
    pub fn cutover_state(&self) -> Result<Option<CutoverState>, CoreStoreError> {
        agent_identity_replica::query_cutover_state(self.connection, self.identity_cut)
            .map_err(read_error)
    }

    pub fn applied_pair(&self) -> Result<Option<AppliedPair>, CoreStoreError> {
        if !self.identity_cut {
            return Ok(None);
        }
        agent_identity_replica::applied_pair(self.connection).map_err(read_error)
    }

    pub fn activation_marker_exists(&self) -> Result<bool, AgentRegistryError> {
        if let Some(state) = self.cutover_state().map_err(storage_error)? {
            return Ok(state == CutoverState::Active);
        }
        #[cfg(not(any(test, feature = "fault-seams")))]
        return Ok(false);
        #[cfg(any(test, feature = "fault-seams"))]
        self.connection
            .query_row(
                "SELECT 1 FROM agent_registry_activation_marker WHERE marker_id=1",
                [],
                |_| Ok(()),
            )
            .optional()
            .map(|row| row.is_some())
            .map_err(|error| storage_error(read_error(error)))
    }

    pub fn resolve_agent(&self, agent_id: &str) -> Result<ResolveAgent, AgentRegistryError> {
        let row = load_agent(self.connection, agent_id)
            .map_err(|error| storage_error(read_error(error)))?;
        if let Some(row) = &row {
            validate_agent_row(row)?;
        }
        Ok(resolve_row(row))
    }

    pub fn list_agents(
        &self,
        filter: &AgentListFilter,
    ) -> Result<AgentListPage, AgentRegistryError> {
        validate_page_limit(filter.limit)?;
        query_agent_page(self.connection, self.identity_cut, filter)
            .map_err(|error| storage_error(read_error(error)))?
    }

    pub fn get_agent_avatar(
        &self,
        agent_id: &str,
    ) -> Result<Option<AgentAvatar>, AgentRegistryError> {
        query_avatar(self.connection, agent_id).map_err(|error| storage_error(read_error(error)))
    }

    pub fn get_machine_binding(
        &self,
        machine_id: &str,
    ) -> Result<Option<MachineBindingRow>, AgentRegistryError> {
        query_machine_binding(self.connection, machine_id)
            .map_err(|error| storage_error(read_error(error)))
    }

    pub fn agent_placement_workspace(
        &self,
        agent: &AgentRow,
    ) -> Result<Option<String>, CoreStoreError> {
        agent_identity_replica::query_placement_workspace(self.connection, agent)
            .map_err(read_error)
    }

    pub fn agent_placement_snapshot(&self) -> Result<Option<PlacementSnapshot>, CoreStoreError> {
        agent_identity_replica::query_placement_snapshot(self.connection).map_err(read_error)
    }

    pub fn probe_agent_ids(&self) -> Result<BTreeSet<String>, CoreStoreError> {
        crate::probe_agents::query_probe_agent_ids(self.connection).map_err(read_error)
    }
}

fn read_error(error: rusqlite::Error) -> CoreStoreError {
    CoreStoreError::from_connection(
        cortexkit_store::StoreError::Backend(error.to_string()),
        Some(CoreStoreErrorKind::of_driver_error(&error)),
    )
}

pub(super) fn resolve_row(row: Option<AgentRow>) -> ResolveAgent {
    let Some(row) = row else {
        return ResolveAgent::NotFound;
    };
    let terminal = match &row.terminal {
        None => return ResolveAgent::Live(row),
        Some(AgentTerminal::Deleted { at }) => GoneTerminal {
            reason: GoneReason::Deleted,
            at: *at,
        },
        Some(AgentTerminal::Merged { at, into_agent_id }) => GoneTerminal {
            reason: GoneReason::Merged {
                into_agent_id: into_agent_id.clone(),
            },
            at: *at,
        },
    };
    ResolveAgent::Gone(terminal)
}

pub(super) fn validate_page_limit(limit: usize) -> Result<(), AgentRegistryError> {
    if limit == 0 || limit > 200 {
        return Err(AgentRegistryError::InvalidAgentShape {
            reason: InvalidAgentShapeReason::InvalidVersion,
        });
    }
    Ok(())
}

// Select the same columns and joins as SELECT_AGENT without going through the
// view. The replica's clocks, terminal state and GitHub identity sit after
// the avatar genome on overflow pages. replica_agent_list_cover supplies all
// the replica columns without reading those pages. Keep the view's name as
// the table alias so the list filters also work on this projection.
macro_rules! select_replica_agent {
    ($index:literal, $tail:literal) => {
        concat!(
            "SELECT agent.agent_id,agent.name,agent.name_normalization_version,agent.tag,agent.role,agent.project_id,agent.workspace_id,r.persona_ref,agent.name_version,d.residence_machine_id,d.residence_harness,d.residence_address_json,d.residence_epoch,d.residence_state,agent.created_at_ms,agent.updated_at_ms,agent.terminal_reason,agent.terminal_at_ms,agent.merged_into_agent_id,agent.github_identity_json,agent.generation,agent.labels_json FROM agent_identity_replica_agent AS agent",
            $index,
            " LEFT JOIN agent_residence d USING(agent_id) LEFT JOIN agent_runtime r USING(agent_id)",
            $tail,
        )
    };
}

const SELECT_REPLICA_AGENT_PAGE: &str = select_replica_agent!("", "");

// Point lookups otherwise prefer the unique primary-key index and fetch the
// replica row, even though the covering index has every column they need.
pub(crate) const LOAD_BOARD_AGENT_SQL: &str = select_replica_agent!(
    " INDEXED BY replica_agent_list_cover",
    " WHERE agent.agent_id=?1"
);

pub(crate) fn load_board_agent(
    conn: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<AgentRow>> {
    prepare_identity_cover(
        conn,
        LOAD_BOARD_AGENT_SQL,
        &format!("{SELECT_AGENT} WHERE agent_id=?1"),
    )?
    .query_row([agent_id], row_to_agent)
    .optional()
}

/// Historical schemas lack the replica table or the covering index. Fall
/// back only on those prepare errors, never on a row decode or query error.
pub(crate) fn prepare_identity_cover<'a>(
    conn: &'a Connection,
    covered: &str,
    legacy: &str,
) -> rusqlite::Result<rusqlite::CachedStatement<'a>> {
    match conn.prepare_cached(covered) {
        Err(rusqlite::Error::SqliteFailure(_, Some(message)))
            if matches!(
                message.as_str(),
                "no such table: agent_identity_replica_agent"
                    | "no such table: agent_residence"
                    | "no such index: replica_agent_list_cover"
            ) =>
        {
            conn.prepare_cached(legacy)
        }
        result => result,
    }
}

fn primary_board_session_evidence(
    conn: &Connection,
) -> rusqlite::Result<Vec<prefrontal_core::manager::store::PrimarySessionEvidence>> {
    use prefrontal_core::manager::store::PrimarySessionEvidence;

    // The covered registry projection has exactly the scalar and JSON columns
    // needed to decode and validate AgentRow, without avatar payloads. Keeping
    // the validator is essential: a role/address-only SQL filter would admit
    // corrupt rows that the point lookup refuses.
    static QUERIES: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();
    let (covered, legacy) = QUERIES.get_or_init(|| {
        let evidence = "SELECT n.session_id AS evidence_session_id,n.directory,n.last_activity_ms,";
        let suffix = " JOIN primary_session_evidence n
             ON json_extract(residence_address_json,'$.session')=n.session_id
          WHERE n.session_id<>'' AND agent.terminal_reason IS NULL
            AND NOT EXISTS(SELECT 1 FROM manager_task managed WHERE managed.session_id=n.session_id)
          ORDER BY n.last_activity_ms ASC,n.session_id ASC,agent.agent_id ASC";
        let covered = LOAD_BOARD_AGENT_SQL
            .strip_suffix(" WHERE agent.agent_id=?1")
            .expect("board-agent point lookup suffix")
            .replacen("SELECT ", evidence, 1)
            + suffix;
        let legacy = format!(
            "SELECT n.session_id AS evidence_session_id,n.directory,n.last_activity_ms,agent.*
             FROM ({SELECT_AGENT}) agent{suffix}"
        );
        (covered, legacy)
    });
    let mut statement = prepare_identity_cover(conn, covered, legacy)?;
    let mut rows = statement.query([])?;
    let mut candidates = Vec::new();
    while let Some(row) = rows.next()? {
        let evidence = PrimarySessionEvidence {
            session_id: row.get("evidence_session_id")?,
            directory: row.get("directory")?,
            last_activity_ms: row.get("last_activity_ms")?,
        };
        // Decode and validation failures disqualify this session, not the whole
        // batch. Keep the row in the candidate list so a second live agent at
        // the same address still makes it ambiguous even if either row is bad.
        let agent = row_to_agent(row).ok();
        candidates.push((evidence, agent));
    }
    drop(rows);
    drop(statement);

    let mut eligible = Vec::new();
    let mut start = 0;
    while start < candidates.len() {
        let mut end = start + 1;
        while end < candidates.len()
            && candidates[end].0.session_id == candidates[start].0.session_id
        {
            end += 1;
        }
        if end == start + 1 {
            let (evidence, agent) = &candidates[start];
            if let Some(agent) = agent
                .as_ref()
                .filter(|agent| validate_agent_row(agent).is_ok())
            {
                let current = agent
                    .residence
                    .as_ref()
                    .and_then(residence_session_for_display);
                if matches!(agent.role, AgentRole::Head | AgentRole::WorkspaceHead)
                    && current.as_deref() == Some(evidence.session_id.as_str())
                {
                    // This is the only live agent at the session across every
                    // harness, so no second agent can share that session at this
                    // agent's own harness either.
                    eligible.push(evidence.clone());
                }
            }
        }
        start = end;
    }
    Ok(eligible)
}

/// One keyset page of agents. `identity_cut` says whether the store has the
/// identity replica. Before the cut, `agent` is a plain table and the page is
/// read from it.
pub(super) fn query_agent_page(
    connection: &Connection,
    identity_cut: bool,
    filter: &AgentListFilter,
) -> rusqlite::Result<Result<AgentListPage, AgentRegistryError>> {
    // The workspace filter uses project placement, not the agent's stored workspace_id.
    let placed_workspace_filter = format!(
        "({}) = ?",
        agent_identity_replica::placement_workspace_sql("agent")
    );
    let mut clauses = Vec::new();
    let mut values = Vec::new();
    if let Some(after_agent_id) = &filter.after_agent_id {
        clauses.push("agent.agent_id > ?");
        values.push(SqlValue::Text(after_agent_id.clone()));
    }
    if let Some(role) = filter.role {
        clauses.push("agent.role = ?");
        values.push(SqlValue::Text(role.as_str().to_owned()));
    }
    if let Some(project_id) = &filter.project_id {
        clauses.push("agent.project_id = ?");
        values.push(SqlValue::Text(project_id.clone()));
    }
    if let Some(workspace_id) = &filter.workspace_id {
        clauses.push(placed_workspace_filter.as_str());
        values.push(SqlValue::Text(workspace_id.clone()));
    }
    if !filter.include_gone {
        clauses.push("agent.terminal_reason IS NULL");
    }
    let mut sql_tail = String::new();
    if !clauses.is_empty() {
        sql_tail.push_str(" WHERE ");
        sql_tail.push_str(&clauses.join(" AND "));
    }
    sql_tail.push_str(" ORDER BY agent.agent_id LIMIT ?");
    values.push(SqlValue::Integer((filter.limit + 1) as i64));

    let select = if identity_cut {
        SELECT_REPLICA_AGENT_PAGE
    } else {
        SELECT_AGENT
    };
    let sql = format!("{select}{sql_tail}");
    let mut statement = connection.prepare(&sql)?;
    let mut rows = statement
        .query_map(params_from_iter(values.iter()), row_to_agent)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = rows.len() > filter.limit;
    rows.truncate(filter.limit);
    let next_cursor = has_more.then(|| rows.last().unwrap().agent_id.clone());
    Ok(crate::residence_session::readable_agents(connection, rows)
        .map(|rows| AgentListPage { rows, next_cursor }))
}

pub(super) fn query_avatar(
    connection: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<AgentAvatar>> {
    connection
        .query_row(
            "SELECT avatar_genome, avatar_type, avatar_version FROM agent WHERE agent_id=?1",
            params![agent_id],
            |row| {
                let genome: Option<String> = row.get(0)?;
                let avatar_type: Option<String> = row.get(1)?;
                let version: Option<i64> = row.get(2)?;
                Ok(genome.map(|genome| AgentAvatar {
                    genome,
                    avatar_type,
                    version,
                }))
            },
        )
        .optional()
        .map(Option::flatten)
}

pub(super) fn query_machine_binding(
    connection: &Connection,
    machine_id: &str,
) -> rusqlite::Result<Option<MachineBindingRow>> {
    connection
        .prepare_cached("SELECT machine_id,binding_kind,pairing_state,callo_peer_id,binding_version,transport_binding_digest,source_locator,observed_at_ms,rebind_generation FROM machine_binding WHERE machine_id=?1")?
        .query_row(
            params![machine_id],
            row_to_machine_binding,
        )
        .optional()
}
