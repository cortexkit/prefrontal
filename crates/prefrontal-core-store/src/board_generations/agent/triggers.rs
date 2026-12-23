use std::collections::{BTreeMap, BTreeSet};

use rusqlite::Connection;

use super::super::{bump_condition, MANAGER_TASK_BOARD_COLUMNS};

/// Physical inputs to the agent board. The seen cursor is deliberately absent.
pub const AGENT_INPUTS: &[&str] = &[
    "board",
    "board_block",
    "board_lane",
    "board_item",
    "board_lane_attachment",
    "board_reserved_id",
    "board_held_post",
    "board_request_receipt",
    "board_cutover_identity",
    "board_change_log",
    "work_items",
    "work_item_deps",
    "work_item_executions",
    "work_dispatch_intent",
    "owned_execution_deadline",
    "manager_task",
    "manager_task_result",
    "manager_task_evaluation",
    "board_enforcement_state",
    "ask_requests",
    "ask_kept_for_later",
    "ask_artifact",
    "review",
    "policy_parked_ask",
    "artifact",
    "consult",
    "campaign",
    "awaited_work",
    "peer_messages",
    "agent_identity_replica_agent",
    "agent_residence",
    "agent_runtime",
    "agent",
    "machine_binding",
    "primary_session_evidence",
    "harness_instance",
    "flow_instance",
    "flow_template_instance",
    "flow_wait_end",
];

pub(in crate::board_generations) fn install(conn: &Connection) -> rusqlite::Result<()> {
    let mut tables = BTreeSet::new();
    let mut existing = BTreeMap::<String, String>::new();
    let mut catalog = conn.prepare(
        "SELECT type='table', name, sql FROM main.sqlite_schema
         WHERE type='table' OR (type='trigger' AND name GLOB 'board_generation_*')",
    )?;
    let mut rows = catalog.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if row.get::<_, bool>(0)? {
            tables.insert(name);
        } else {
            existing.insert(name, row.get(2)?);
        }
    }
    drop(rows);

    let mut sql = String::new();
    for table in AGENT_INPUTS {
        if !tables.contains(*table) {
            continue;
        }
        for (op, rows) in [
            ("INSERT", &["NEW"][..]),
            ("UPDATE", &["OLD", "NEW"]),
            ("DELETE", &["OLD"]),
        ] {
            let mut queries = Vec::new();
            for row in rows {
                candidates(table, row, &mut queries);
            }
            // A source OR REPLACE can override OR IGNORE inside a trigger.
            // UNION and the anti-join exclude duplicates under either policy.
            let name = format!("board_generation_{table}_{op}");
            let definition = format!(
                "CREATE TRIGGER {name} AFTER {op} ON {table}{} BEGIN
                 INSERT INTO board_generation_dirty_owner
                 SELECT agent FROM ({}) AS hit
                 WHERE NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner q WHERE q.agent=hit.agent);
                 END", condition(table, op, rows), queries.join(" UNION "),
            );
            // SQLite stores this CREATE TRIGGER text without the final semicolon.
            // Keep the installed version only if its body is still current.
            if existing.get(&name) != Some(&definition) {
                sql.push_str(&format!("DROP TRIGGER IF EXISTS {name};\n{definition};\n"));
            }
        }
    }
    if !sql.is_empty() {
        conn.execute_batch(&sql)?;
    }
    Ok(())
}

fn condition(table: &str, op: &str, rows: &[&str]) -> String {
    // History-only writes do not affect a rendered board unless they record a drop.
    if matches!(table, "board_change_log" | "board_reserved_id") {
        let visible = rows
            .iter()
            .map(|row| match table {
                "board_change_log" => {
                    format!("({row}.source_room_id IS NULL OR {})", dropped_item(row))
                }
                _ => format!("{row}.occurrence_key IS NULL"),
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        return format!(" WHEN ({visible})");
    }
    if table == "machine_binding" {
        let local = rows
            .iter()
            .map(|row| format!("{row}.binding_kind='local'"))
            .collect::<Vec<_>>()
            .join(" OR ");
        return if op == "UPDATE" {
            format!(" WHEN ({local}) AND (OLD.machine_id IS NOT NEW.machine_id OR OLD.binding_kind IS NOT NEW.binding_kind)")
        } else {
            format!(" WHEN {local}")
        };
    }
    if op != "UPDATE" {
        return String::new();
    }
    if table == "ask_kept_for_later" {
        return " WHEN OLD.request_id IS NOT NEW.request_id".into();
    }
    let cols: &[&str] = match table {
        "agent" | "agent_identity_replica_agent" => {
            &["agent_id", "name", "role", "terminal_reason"]
        }
        "agent_residence" => &[
            "agent_id",
            "residence_machine_id",
            "residence_harness",
            "residence_address_json",
            "residence_epoch",
            "residence_state",
        ],
        "agent_runtime" => &["agent_id"],
        // Boards read an instance's owning agent by flow id and nothing else.
        // Both are immutable, so marker, reply and declaration writes, which
        // change only the other columns, leave every board as it was.
        "flow_instance" => &["flow_id", "agent_id"],
        "consult" => &[
            "consult_id",
            "phase",
            "updated_at",
            "caller_session",
            "caller_directory",
            "routing_wait_json",
            "routing_retry_at",
        ],
        "awaited_work" => &[
            "module_id",
            "work_key",
            "state",
            "opened_at_ms",
            "ended_at_ms",
        ],
        _ if table != "manager_task" => return bump_condition(table, op),
        _ => MANAGER_TASK_BOARD_COLUMNS,
    };
    let columns = cols.iter().copied().chain(
        match table {
            "manager_task" => &["session_id"][..],
            "agent" => &[
                "residence_machine_id",
                "residence_harness",
                "residence_address_json",
                "residence_epoch",
                "residence_state",
            ][..],
            _ => &[],
        }
        .iter()
        .copied(),
    );
    format!(
        " WHEN {}",
        columns
            .map(|c| format!("OLD.{c} IS NOT NEW.{c}"))
            .collect::<Vec<_>>()
            .join(" OR ")
    )
}

fn dropped_item(row: &str) -> String {
    format!("({row}.subject_kind='item' AND {row}.after_value IS NULL)")
}

fn candidates(table: &str, row: &str, out: &mut Vec<String>) {
    let dep = |kind, key: &str| {
        format!(
            "SELECT owner AS agent FROM board_dependency WHERE kind='{kind}' AND object_key={key}"
        )
    };
    let field = |name: &str| format!("{row}.{name}");
    let key = |kind, name| dep(kind, &field(name));
    let by_session = |session: &str| dep("head_session", session);
    let residence_owners = |session: &str, harness: Option<&str>| {
        format!(
            "SELECT a.agent_id AS agent FROM agent a WHERE a.terminal_reason IS NULL AND json_extract(a.residence_address_json,'$.session')={session} {}",
        harness.map(|h| format!("AND a.residence_harness={h}")).unwrap_or_default(),
    )
    };
    let peer_names = "SELECT owner AS agent FROM board_dependency WHERE kind='peer_name' OR (kind='agent' AND NOT EXISTS(SELECT 1 FROM agent WHERE agent_id=object_key))";
    match table {
        "board_item" => out.extend([format!("SELECT {row}.agent AS agent"), dep("item", &format!("{row}.agent || '/' || {row}.id"))]),
        "board_change_log" => out.extend([
            format!("SELECT {row}.agent AS agent WHERE {row}.source_room_id IS NULL"),
            format!("{} AND {}", dep("item", &format!("{row}.agent || '/' || {row}.subject_id")), dropped_item(row)),
        ]),
        "board" | "board_block" | "board_lane" | "board_lane_attachment" | "board_reserved_id" | "board_held_post" | "board_request_receipt" | "board_cutover_identity" => out.push(format!("SELECT {row}.agent AS agent")),
        "board_enforcement_state" => out.push(by_session(&field("session_id"))),
        "ask_requests" => out.extend([key("ask", "request_id"), by_session(&field("asker_session_id"))]),
        "ask_kept_for_later" | "ask_artifact" => out.push(key("ask", "request_id")),
        "review" => out.push(key("ask", "ask_request_id")),
        "policy_parked_ask" => out.push(key("ask", "ask_id")),
        "artifact" => out.push(key("artifact", "artifact_id")),
        "peer_messages" => out.extend([key("pm", "id"), key("pm", "reply_to_pmid")]),
        "awaited_work" => out.push(dep("sidekick", &format!("CASE WHEN {row}.module_id='prefrontal' THEN {row}.work_key END"))),
        "work_items" => out.extend([
            key("work", "id"), by_session(&field("claimed_by")), by_session(&field("created_by")),
            key("directory", "origin_directory"),
            dep("directory", &format!("(SELECT caller_directory FROM consult WHERE consult_id={row}.campaign_id)")),
        ]),
        "work_item_deps" => out.extend([
            key("work", "from_id"), key("work", "to_id"),
            format!("SELECT d.owner AS agent FROM work_items w JOIN board_dependency d ON d.kind='head_session' AND d.object_key IN (w.created_by,w.claimed_by) WHERE w.id IN ({row}.from_id,{row}.to_id)"),
        ]),
        "work_item_executions" => out.extend([
            key("work", "work_item_id"), key("task", "background_task_id"), key("directory", "origin_directory"),
            dep("directory", &format!("(SELECT c.caller_directory FROM work_items w JOIN consult c ON c.consult_id=w.campaign_id WHERE w.id={row}.work_item_id)")),
        ]),
        "work_dispatch_intent" => out.push(key("work", "item_id")),
        "manager_task" => out.extend([key("task", "background_task_id"), residence_owners(&field("session_id"), None)]),
        "manager_task_result" | "manager_task_evaluation" => out.push(key("task", "background_task_id")),
        "owned_execution_deadline" => out.extend([
            format!("{} AND {row}.kind='task'", key("task", "execution_id")),
            format!("{} AND {row}.kind IN ('consult','spec_v2')", key("consult", "execution_id")),
            format!("{} AND {row}.kind='sidekick'", key("sidekick", "execution_id")),
        ]),
        "consult" => out.extend([key("consult", "consult_id"), key("directory", "caller_directory")]),
        "campaign" => out.push(key("consult", "campaign_id")),
        "primary_session_evidence" | "harness_instance" => out.push(residence_owners(&field("session_id"), None)),
        "agent" | "agent_residence" | "agent_identity_replica_agent" | "agent_runtime" => {
            out.extend([format!("SELECT {row}.agent_id AS agent"), key("agent", "agent_id")]);
            if table != "agent_runtime" {
                out.push(key("item_residence", "agent_id"));
                match table {
                    "agent" | "agent_residence" => out.push(residence_owners(
                        &format!("json_extract({row}.residence_address_json,'$.session')"), Some(&field("residence_harness")),
                    )),
                    _ => out.push(format!("SELECT other.agent_id AS agent FROM agent changed JOIN agent other
                        ON other.residence_harness=changed.residence_harness
                        AND json_extract(other.residence_address_json,'$.session')=json_extract(changed.residence_address_json,'$.session')
                         WHERE changed.agent_id={row}.agent_id AND other.terminal_reason IS NULL")),
                }
            }
            if matches!(table, "agent" | "agent_identity_replica_agent") {
                out.push(peer_names.into());
            }
        }
        "machine_binding" => out.push("SELECT owner AS agent FROM board_dependency WHERE kind='item_residence'".into()),
        "flow_instance" | "flow_template_instance" | "flow_wait_end" => {
            // A flow can decorate a direct wait or an item reached through a
            // chain of waits. Its state does not affect unrelated boards. A
            // board reads an instance row only for the agent that owns the
            // flow (`rooms_flow_wait::flow_owner`), so only boards waiting on
            // that flow can change when an instance row is added or removed.
            let matching = format!("i.wait_ref GLOB 'flow:*' AND i.wait_ref='flow:' || {row}.flow_id");
            out.push(format!("SELECT i.agent FROM board_item i WHERE {matching}"));
            out.push(format!("SELECT d.owner AS agent FROM board_item i
                CROSS JOIN board_dependency d ON d.kind='item' AND d.object_key=i.agent || '/' || i.id
                WHERE {matching}"));
        }
        _ => unreachable!("unclassified board input: {table}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE awaited_work(
                 module_id TEXT, work_key TEXT, state TEXT, opened_at_ms INTEGER, ended_at_ms INTEGER
             );
             CREATE TABLE board_dependency(kind TEXT, object_key TEXT, owner TEXT);
             CREATE TABLE board_generation_dirty_owner(agent TEXT);",
        )
        .unwrap();
        install(&conn).unwrap();
        conn
    }

    fn schema(conn: &Connection) -> Vec<(String, String, String, i64, String)> {
        conn.prepare(
            "SELECT type, name, tbl_name, rootpage, sql FROM main.sqlite_schema ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    fn schema_version(conn: &Connection) -> i64 {
        conn.pragma_query_value(None, "schema_version", |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn current_agent_board_triggers_leave_the_schema_unchanged() {
        let conn = store();
        let installed = schema(&conn);
        let version = schema_version(&conn);
        assert_eq!(installed.iter().filter(|row| row.0 == "trigger").count(), 3);

        install(&conn).unwrap();

        assert_eq!(schema_version(&conn), version, "installer executed DDL");
        assert_eq!(schema(&conn), installed);
    }

    #[test]
    fn missing_and_stale_agent_board_triggers_are_repaired() {
        let conn = store();
        let installed = schema(&conn);
        conn.execute_batch(
            "DROP TRIGGER board_generation_awaited_work_INSERT;
             DROP TRIGGER board_generation_awaited_work_UPDATE;
             CREATE TRIGGER board_generation_awaited_work_UPDATE AFTER UPDATE ON awaited_work
             BEGIN SELECT 1; END;",
        )
        .unwrap();
        let version = schema_version(&conn);

        install(&conn).unwrap();

        // One CREATE for the missing trigger; a DROP and a CREATE for the stale
        // one. The unchanged DELETE trigger must not be rewritten during repair.
        assert_eq!(schema_version(&conn), version + 3);
        assert_eq!(schema(&conn), installed);
    }

    fn dirty(conn: &Connection) -> Vec<String> {
        conn.prepare("SELECT agent FROM board_generation_dirty_owner ORDER BY agent")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    #[test]
    fn flow_instance_writes_dirty_only_boards_waiting_on_that_flow() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE flow_instance(flow_id TEXT, agent_id TEXT, last_error TEXT);
             CREATE TABLE board_item(agent TEXT, id TEXT, wait_ref TEXT);
             CREATE TABLE board_dependency(kind TEXT, object_key TEXT, owner TEXT);
             CREATE TABLE board_owner_generation(agent TEXT);
             CREATE TABLE board_generation_dirty_owner(agent TEXT);",
        )
        .unwrap();
        install(&conn).unwrap();
        for (name, sql) in conn
            .prepare("SELECT name, sql FROM sqlite_schema WHERE type='trigger' AND tbl_name='flow_instance'")
            .unwrap()
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .unwrap()
            .map(Result::unwrap)
        {
            assert!(!sql.contains("board_owner_generation"), "{name}: {sql}");
        }
        // `waiter` waits on the flow, `indirect` waits on that item, and
        // `unrelated` has a board but no wait on it.
        conn.execute_batch(
            "INSERT INTO board_owner_generation VALUES('waiter'),('indirect'),('unrelated');
             INSERT INTO board_item VALUES('waiter','item','flow:watched'),
                 ('indirect','item','item:waiter/item'),('unrelated','item',NULL);
             INSERT INTO board_dependency VALUES('item','waiter/item','indirect');
             DELETE FROM board_generation_dirty_owner;",
        )
        .unwrap();

        conn.execute(
            "INSERT INTO flow_instance VALUES('other','unrelated',NULL)",
            [],
        )
        .unwrap();
        assert!(dirty(&conn).is_empty());
        conn.execute(
            "INSERT INTO flow_instance VALUES('watched','waiter',NULL)",
            [],
        )
        .unwrap();
        assert_eq!(dirty(&conn), ["indirect", "waiter"]);

        conn.execute("DELETE FROM board_generation_dirty_owner", [])
            .unwrap();
        conn.execute("UPDATE flow_instance SET last_error='lost_route'", [])
            .unwrap();
        assert!(dirty(&conn).is_empty(), "a marker or reply write");
        conn.execute("DELETE FROM flow_instance WHERE flow_id='watched'", [])
            .unwrap();
        assert_eq!(dirty(&conn), ["indirect", "waiter"]);
    }
}
