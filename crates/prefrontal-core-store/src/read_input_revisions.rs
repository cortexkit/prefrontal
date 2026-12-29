//! Small, durable input tokens for readers that retain decoded data.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::Connection;

pub(crate) const AGENTS: &[&str] = &[
    "agent",
    "agent_identity_replica_agent",
    "agent_residence",
    "agent_runtime",
    "agent_placement",
];
pub(crate) const POLICIES: &[&str] = &["wake_policy"];
/// Every table a target's inbox residence (`inbox::claim::residence`) reads
/// besides the `AGENTS` tables: a head's runner binding and first send, its
/// Entorhinal claim and move state, and a worker's task and session scope.
pub(crate) const RESIDENCES: &[&str] = &[
    "runner_head_binding",
    "runner_head_first_send",
    "entorhinal_residence",
    "agent_move_incoming",
    "agent_move_tombstone",
    "manager_task",
    "session_scope",
];
pub(crate) const BOARD_OWNERS: &[&str] = &[
    "rooms",
    "agent",
    "agent_identity_replica_agent",
    "agent_residence",
    "primary_session_evidence",
];
pub(crate) const FLOW_RECOVERY: &[&str] = &[
    "inbox_move_hold_claim",
    "flow_instance",
    "flow_instance_admitted_version",
    "flow_package",
    "persona_active_revision",
    "entorhinal_residence",
    "agent_move_incoming",
    "agent_move_tombstone",
];
// When `agent` is a view, the live/terminal flag comes from the identity replica.
pub(crate) const FLOW_LIVE_AGENTS: &[&str] = &["agent", "agent_identity_replica_agent"];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Revisions(BTreeMap<String, Vec<u8>>);
prefrontal_core::held_bytes!(Revisions { 0 });

impl Revisions {
    pub(crate) fn same(&self, other: &Self, tables: &[&str]) -> bool {
        tables
            .iter()
            .all(|table| self.0.get(*table) == other.0.get(*table))
    }

    /// Whether every table in `tables` has a token. `install` adds a token only
    /// for a table that exists, together with its triggers; without both, a
    /// change to that table would go unseen.
    pub(crate) fn tracks(&self, tables: &[&str]) -> bool {
        tables.iter().all(|table| self.0.contains_key(*table))
    }
}

pub(crate) fn read(conn: &Connection) -> rusqlite::Result<Revisions> {
    conn.prepare_cached("SELECT table_name,revision FROM read_input_revision ORDER BY table_name")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()
        .map(Revisions)
}

pub(crate) fn flow_recovery(conn: &Connection) -> rusqlite::Result<Option<Revisions>> {
    let names = FLOW_RECOVERY.iter().chain(FLOW_LIVE_AGENTS);
    let marks = std::iter::repeat_n("?", FLOW_RECOVERY.len() + FLOW_LIVE_AGENTS.len())
        .collect::<Vec<_>>()
        .join(",");
    let revisions = conn
        .prepare_cached(&format!(
            "SELECT table_name,revision FROM read_input_revision WHERE table_name IN ({marks})"
        ))?
        .query_map(rusqlite::params_from_iter(names), |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()
        .map(Revisions)?;
    Ok((revisions.tracks(FLOW_RECOVERY)
        && FLOW_LIVE_AGENTS
            .iter()
            .any(|&name| revisions.tracks(&[name])))
    .then_some(revisions))
}

fn update_columns(table: &str) -> &'static str {
    match table {
        // SELECT_AGENT and row_to_agent decode/validate the complete registry
        // row, except for avatar columns, which are not in that selector.
        "agent" => "agent_id,name,name_normalization_version,tag,role,project_id,workspace_id,persona_ref,name_version,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms,merged_into_agent_id,github_identity_json,generation,labels_json",
        // The agent view takes identity fields from the replica, residence
        // fields from agent_residence, and persona from agent_runtime.
        "agent_identity_replica_agent" => "agent_id,name,name_normalization_version,tag,role,project_id,workspace_id,name_version,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms,merged_into_agent_id,github_identity_json,generation,labels_json",
        "agent_residence" => "agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state",
        "agent_runtime" => "agent_id,persona_ref",
        // Scope lookup predicates on the project and returns its workspace.
        "agent_placement" => "project_id,workspace_id",
        // POLICY_COLUMNS is returned in full, including provenance/timestamps.
        "wake_policy" => "policy_id,scope_kind,scope_key,source_kind,source_key,urgency_action,min_interval_ms,coalesce_window_ms,debounce_ms,debounce_cap_ms,quiet_start_local,quiet_end_local,quiet_zone,break_through,created_by,created_at,updated_at",
        // Owner selection reads identity/mode and orders fallback boards by
        // recency, so updated_at is required even though room bodies are not.
        "rooms" => "room_id,mode,created_by_harness,created_by_session_id,updated_at",
        // An old owner session can attribute a board through its project.
        "primary_session_evidence" => "session_id,project_id",
        // The inbox residence query's join and filter columns, and the
        // runner address it builds from the binding.
        "runner_head_binding" => "agent_id,harness,native_session,runner_module,project_root,plan_identity,adopted_at_ms",
        "runner_head_first_send" => "agent_id,awaited_identity",
        "entorhinal_residence" => "agent_id,status",
        "inbox_move_hold_claim" => "agent_id,claim",
        "agent_move_incoming" => "agent_id,phase",
        "agent_move_tombstone" => "agent_id,archive_id,destination_machine_id",
        // The fleet counts both running tasks and pending launches held by Routing.
        "manager_task" => "background_task_id,session_id,task_state,status_snapshot,finalized_at,started_at,recovery_state",
        "session_scope" => "task_id,kind,bound_session,removed_at,scope_epoch,worker_runner,harness,scope_ref",
        "flow_instance" => "flow_id,agent_id,package,declared_version,confirmed_version,pin_version,disabled,recorded_conflict,removed_at_ms,marker_op,marker_version,marker_generation,last_error,generation,updated_at_ms",
        "flow_instance_admitted_version" => "flow_id,package,version",
        "flow_package" => "package,version,approval_state,approved_at_ms,needs_registration,code_hash",
        "persona_active_revision" => "target,role,source_revision_hash,updated_at",
        _ => unreachable!("missing revision columns for {table}"),
    }
}

/// Install after the registry schema has established the `agent` table or
/// view and its residence/runtime backing tables. Observe every physical
/// input, never an AFTER trigger on
/// a view. Persistent triggers keep tokens atomic with external writes too.
pub(crate) fn install(conn: &Connection) -> rusqlite::Result<()> {
    install_tables(
        conn,
        AGENTS
            .iter()
            .chain(POLICIES)
            .chain(BOARD_OWNERS)
            .copied()
            .collect(),
    )
}

/// Install the residence and flow recovery tokens once every migration has run.
/// Several of those tables belong to namespaces that migrate after `install`,
/// and a migration that rebuilds a table drops its triggers; installing last
/// means a token is only ever present together with its triggers.
pub(crate) fn install_late_inputs(conn: &Connection) -> rusqlite::Result<()> {
    install_tables(
        conn,
        RESIDENCES
            .iter()
            .chain(FLOW_RECOVERY)
            .chain(FLOW_LIVE_AGENTS)
            .copied()
            .collect(),
    )
}

fn install_tables(conn: &Connection, inputs: BTreeSet<&str>) -> rusqlite::Result<()> {
    let mut statement = conn.prepare(
        "SELECT type='table', name, sql FROM main.sqlite_schema
         WHERE type='table' OR (type='trigger' AND name GLOB 'read_input_revision_*')",
    )?;
    let mut tables = BTreeSet::<String>::new();
    let mut triggers = BTreeMap::<String, String>::new();
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, bool>(0)? {
            tables.insert(row.get(1)?);
        } else {
            triggers.insert(row.get(1)?, row.get(2)?);
        }
    }
    drop(rows);

    for table in inputs.into_iter().filter(|table| tables.contains(*table)) {
        conn.execute(
            "INSERT OR IGNORE INTO read_input_revision(table_name) VALUES(?1)",
            [table],
        )?;
        for (suffix, event) in [("i", "INSERT"), ("u", "UPDATE"), ("d", "DELETE")] {
            let (of, when) = if event == "UPDATE" {
                let columns = update_columns(table);
                let mut of = format!(" OF {columns}");
                let mut when = format!(
                    " WHEN {}",
                    columns
                        .split(',')
                        .map(|column| format!("OLD.{column} IS NOT NEW.{column}"))
                        .collect::<Vec<_>>()
                        .join(" OR ")
                );
                if table == "manager_task" {
                    // Counts change when the hold appears or goes away, not
                    // when the retry clock moves or a worker reports progress.
                    of.push_str(",progress_json");
                    let has_hold = |row| {
                        format!("CASE WHEN json_valid({row}.progress_json) THEN
                        json_type({row}.progress_json,'$.masonAccountLaunchWait.wait.reason') IS 'text' ELSE 0 END")
                    };
                    when.push_str(&format!(" OR CASE WHEN OLD.task_state='pending' AND NEW.task_state='pending'
                        AND OLD.progress_json IS NOT NEW.progress_json THEN ({}) IS NOT ({}) ELSE 0 END",
                        has_hold("OLD"), has_hold("NEW")));
                }
                (of, when)
            } else {
                (String::new(), String::new())
            };
            let name = format!("read_input_revision_{table}_{suffix}");
            // SQLite stores the CREATE statement without its final semicolon.
            let definition = format!(
                "CREATE TRIGGER {name} AFTER {event}{of} ON {table}{when}
                 BEGIN UPDATE read_input_revision SET revision=randomblob(16) WHERE table_name='{table}'; END"
            );
            if triggers.get(&name) != Some(&definition) {
                conn.execute_batch(&format!("DROP TRIGGER IF EXISTS {name};\n{definition};"))?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbox_readiness_revision_updates_are_column_specific_and_ignore_noops() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(&crate::baseline::object_sql("read_input_revision"))
            .unwrap();
        let tables = AGENTS
            .iter()
            .chain(POLICIES)
            .chain(BOARD_OWNERS)
            .chain(RESIDENCES)
            .chain(FLOW_RECOVERY)
            .copied()
            .collect::<BTreeSet<_>>();
        for table in &tables {
            let columns = update_columns(table)
                .split(',')
                .map(|column| format!("{column} TEXT"))
                .collect::<Vec<_>>()
                .join(",");
            conn.execute_batch(&format!(
                "CREATE TABLE {table}({columns},unselected_progress TEXT{});
                INSERT INTO {table} DEFAULT VALUES;",
                if *table == "manager_task" {
                    ",progress_json TEXT"
                } else {
                    ""
                }
            ))
            .unwrap();
        }
        install(&conn).unwrap();
        install_late_inputs(&conn).unwrap();
        for table in tables {
            let before = read(&conn).unwrap();
            let flow_before = flow_recovery(&conn).unwrap();
            conn.execute(
                &format!("UPDATE {table} SET unselected_progress='heartbeat'"),
                [],
            )
            .unwrap();
            assert_eq!(
                read(&conn).unwrap(),
                before,
                "{table}: unselected progress must stay quiet"
            );
            assert_eq!(flow_recovery(&conn).unwrap(), flow_before);
            for column in update_columns(table).split(',') {
                let before = read(&conn).unwrap();
                let flow_before = flow_recovery(&conn).unwrap();
                conn.execute(&format!("UPDATE {table} SET {column}='changed'"), [])
                    .unwrap();
                let after = read(&conn).unwrap();
                assert!(
                    !before.same(&after, &[table]),
                    "{table}.{column} must advance its token"
                );
                assert_eq!(
                    flow_recovery(&conn).unwrap() != flow_before,
                    FLOW_RECOVERY.contains(&table) || FLOW_LIVE_AGENTS.contains(&table),
                    "whether {table}.{column} wakes flow recovery"
                );
                conn.execute(&format!("UPDATE {table} SET {column}={column}"), [])
                    .unwrap();
                assert_eq!(
                    read(&conn).unwrap(),
                    after,
                    "{table}.{column}: no-op update must stay quiet"
                );
            }
        }
    }

    /// A real store tracks every residence input with a token and the three
    /// triggers that move it, and every column a token watches exists.
    #[test]
    fn an_opened_store_tracks_every_residence_input() {
        let dir = crate::ScratchDir::new("residence-revisions");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "residence-revisions",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_read(|conn| {
                assert!(read(conn)?.tracks(RESIDENCES));
                assert!(flow_recovery(conn)?.is_some());
                for table in RESIDENCES.iter().chain(FLOW_RECOVERY) {
                    for suffix in ["i", "u", "d"] {
                        let name = format!("read_input_revision_{table}_{suffix}");
                        let found: bool = conn.query_row(
                            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name=?1)",
                            [&name],
                            |r| r.get(0),
                        )?;
                        assert!(found, "missing trigger {name}");
                    }
                    let columns = conn
                        .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))?
                        .query_map([], |r| r.get::<_, String>(0))?
                        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
                    for column in update_columns(table).split(',') {
                        assert!(columns.contains(column), "{table} has no column {column}");
                    }
                }
                Ok(())
            })
            .unwrap();
    }
}
