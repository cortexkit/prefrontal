//! Compact work-list pages: one line of facts per item. An item's execution
//! history and the worker's completion report are read with `work show`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use rusqlite::{
    params,
    types::{Value, ValueRef},
    Connection, ToSql,
};
use serde::Serialize;

use crate::work_graph::{delivery_selection_conn, WorkDeliverySelection, DELIVERY_CANDIDATES_SQL};
use crate::work_waiting_indexes::WaitingIndexes;
use crate::AlfonsoCoreStore;

// Even JSON-escaped control characters in every bounded field leave room for
// the rendered page and continuation inside the 64 KiB model-visible budget.
pub const PAGE_SIZE: usize = 50;
/// Caller-supplied item ids can run past 128 bytes. Keep the larger item bound
/// while every other id field keeps 128. Fifty rows still fit the page budget.
const MAX_ITEM_ID_BYTES: usize = 256;
const BASE_SQL: &str = include_str!("work_list.sql");
const PAGE_SQL: &str = include_str!("work_list_page.sql");
/// For a query that reads `work_items` as `wi`.
macro_rules! launch_base_sql {
    () => {
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/work_item_launch_base.sql"
        ))
    };
}
pub(crate) use launch_base_sql;
const RANKED_COLUMNS: usize = 9;

// A lone link is already the selection unless dispatch history or a saved
// delivery cursor can change the choice.
pub(super) const NEEDS_DELIVERY_SELECTION_SQL: &str = "wi.delivery_execution_id IS NOT NULL
    OR EXISTS (SELECT 1 FROM work_item_executions sibling
      WHERE sibling.work_item_id=wi.id AND sibling.adoption_state IS NULL AND sibling.rowid<>x.rowid)
    OR EXISTS (SELECT 1 FROM work_dispatch_intent intent WHERE intent.item_id=wi.id
      AND (intent.bg_task_id<>x.background_task_id OR intent.superseded_at IS NOT NULL))";

fn waiting_sql(needs_selection: &str, indexes: WaitingIndexes) -> String {
    waiting_sql_with_owner(needs_selection, indexes, false)
}

fn waiting_sql_with_owner(
    needs_selection: &str,
    indexes: WaitingIndexes,
    task_first: bool,
) -> String {
    const OWNER_JOIN: &str = "CROSS JOIN work_owner owner
        ON owner.kind='task' AND owner.id=x.background_task_id";
    // The fleet count rejects finalized tasks with the covering index before
    // seeking their owners. Pages still only read task rows for the selected owner.
    let (early_owner_join, late_owner_join) = if task_first {
        (String::new(), OWNER_JOIN)
    } else {
        (
            format!(
                "CROSS JOIN review_owner {OWNER_JOIN} AND owner.agent_id=review_owner.agent_id"
            ),
            "",
        )
    };
    format!(
        include_str!("work_waiting.sql"),
        needs_selection = needs_selection,
        task_index = indexes.task_clause(),
        result_index = indexes.result_clause(),
        early_owner_join = early_owner_join,
        late_owner_join = late_owner_join,
    )
}

pub(super) struct WaitingDeliveryFilter<'a> {
    connection: &'a Connection,
    selections: HashMap<String, Option<String>>,
}

impl<'a> WaitingDeliveryFilter<'a> {
    pub(super) fn new(connection: &'a Connection) -> Self {
        Self {
            connection,
            selections: HashMap::new(),
        }
    }

    pub(super) fn accepts(&mut self, item: &str, execution: &str) -> rusqlite::Result<bool> {
        if let Some(selection) = self.selections.get(item) {
            return Ok(selection.as_deref() == Some(execution));
        }
        let selected = match delivery_selection_conn(self.connection, item, None)? {
            WorkDeliverySelection::Execution(Some(id)) if !self.has_later_active(item, &id)? => {
                Some(id)
            }
            _ => None,
        };
        let accepts = selected.as_deref() == Some(execution);
        self.selections.insert(item.to_owned(), selected);
        Ok(accepts)
    }

    fn has_later_active(&self, item: &str, selected: &str) -> rusqlite::Result<bool> {
        // An empty terminal retry can select an earlier execution that delivered
        // commits, but not while a newer attempt is still live. A dispatch can
        // already be queued before its manager row exists.
        self.connection.query_row(&format!(
            "WITH timeline AS MATERIALIZED (
               SELECT *, ROW_NUMBER() OVER (ORDER BY created_at,candidate_rowid) AS position
               FROM ({DELIVERY_CANDIDATES_SQL})
             )
             SELECT EXISTS (SELECT 1 FROM timeline later
               LEFT JOIN manager_task t ON t.background_task_id=later.task_id
               WHERE later.live_link AND NOT later.superseded_link
                 AND later.position > COALESCE((SELECT position FROM timeline WHERE task_id=?2),0)
                 AND CASE WHEN t.background_task_id IS NULL
                   THEN later.dispatch_state IS NULL OR later.dispatch_state IN ('pending','launched')
                   ELSE t.finalized_at IS NULL AND COALESCE(t.task_state,t.status_snapshot,'pending')
                     NOT IN ('completed','error','cancelled','interrupt') END)"
        ), params![item, selected], |row| row.get(0))
    }
}

fn excluded_waiting_keys(
    connection: &Connection,
    agent: &str,
    indexes: WaitingIndexes,
) -> rusqlite::Result<String> {
    // Only items whose history can change the choice need a delivery-selection lookup.
    // Pass exclusions back to SQL so they apply before counting or pagination.
    let mut statement = connection.prepare(&format!(
        "WITH review_owner(agent_id) AS (VALUES (?1)), waiting AS NOT MATERIALIZED ({})
         SELECT key,id,execution_id FROM waiting WHERE needs_selection",
        waiting_sql(NEEDS_DELIVERY_SELECTION_SQL, indexes),
    ))?;
    let mut rows = statement.query(params![agent])?;
    let mut filter = WaitingDeliveryFilter::new(connection);
    let mut excluded = Vec::<i64>::new();
    while let Some(row) = rows.next()? {
        if !filter.accepts(row.get_ref(1)?.as_str()?, row.get_ref(2)?.as_str()?)? {
            excluded.push(row.get(0)?);
        }
    }
    Ok(serde_json::json!(excluded).to_string())
}

fn waiting_page_sql() -> String {
    format!(
        "WITH RECURSIVE review_owner(agent_id) AS (VALUES (?10)), waiting AS MATERIALIZED ({}),
         candidates AS (
           SELECT key,id,at,type,execution_id,NULL AS ask_id,
             CASE WHEN follow_up_failed THEN 'follow_up_not_delivered' ELSE 'delivered' END AS status,
             1 AS priority,terminal_at FROM waiting
           WHERE (?3 IS NULL OR campaign_id=?3)
             AND (?4 IS NULL OR (item_status='blocked')=?4)
              AND (?5 IS NULL OR at>=?5)
              AND key NOT IN (SELECT value FROM json_each(?11))
         ), remaining AS (
           SELECT * FROM candidates
           WHERE ?7 IS NULL OR priority>?7 OR (priority=?7 AND (at<?8 OR (at=?8 AND key<?9)))
         )", waiting_sql("0", WaitingIndexes::default()),
    )
}

#[cfg(test)]
fn waiting_count_sql(indexes: WaitingIndexes) -> String {
    format!(
        // Inlining lets the count skip page-only fields, including progress JSON.
        "WITH review_owner(agent_id) AS (VALUES (?1)), waiting AS NOT MATERIALIZED ({})
             SELECT count(*) FROM waiting WHERE review_at<=?2
               AND key NOT IN (SELECT value FROM json_each(?3))",
        waiting_sql("0", indexes),
    )
}

fn waiting_review_clocks_sql(indexes: WaitingIndexes) -> String {
    format!(
        "SELECT agent_id,id,execution_id,review_at,needs_selection FROM ({})",
        waiting_sql_with_owner(NEEDS_DELIVERY_SELECTION_SQL, indexes, true),
    )
}

const REVIEW_COUNTS_INTERVAL: Duration = Duration::from_secs(60);

type ReviewClocks = HashMap<String, Vec<i64>>;

pub(crate) struct WaitingReviewCounts {
    revision: u64,
    refreshed_at: Instant,
    clocks: ReviewClocks,
}
prefrontal_core::held_bytes!(entries(clocks) WaitingReviewCounts { clocks });

fn read_review_clocks(
    connection: &Connection,
    indexes: WaitingIndexes,
) -> rusqlite::Result<ReviewClocks> {
    let mut statement = connection.prepare_cached(&waiting_review_clocks_sql(indexes))?;
    let mut rows = statement.query([])?;
    let mut filter = WaitingDeliveryFilter::new(connection);
    let mut clocks = ReviewClocks::new();
    while let Some(row) = rows.next()? {
        if let Some(review_at) = row.get::<_, Option<i64>>(3)? {
            if !row.get::<_, bool>(4)?
                || filter.accepts(row.get_ref(1)?.as_str()?, row.get_ref(2)?.as_str()?)?
            {
                clocks.entry(row.get(0)?).or_default().push(review_at);
            }
        }
    }
    for owner_clocks in clocks.values_mut() {
        owner_clocks.sort_unstable();
    }
    Ok(clocks)
}

fn count_by_cutoff(clocks: &ReviewClocks, agent: &str, cutoff: i64) -> usize {
    // Keeping the clocks rather than a count preserves the caller's exact cutoff
    // as deliveries cross the grace window, without another SQLite read.
    clocks
        .get(agent)
        .map_or(0, |times| times.partition_point(|&at| at <= cutoff))
}

fn page_cte(base_sql: &str) -> String {
    format!(
        "{base_sql}, page AS MATERIALIZED (
                SELECT *,?6 AS waiting FROM remaining ORDER BY priority,at DESC,key DESC LIMIT {PAGE_SIZE}
            )"
    )
}

fn page_projection_sql(page_sql: &str, selections_parameter: usize) -> String {
    let projection = PAGE_SQL.replace("{launch_base}", launch_base_sql!());
    format!(
        "{page_sql}, selected_delivery AS (
                 SELECT key,value FROM json_each(?{selections_parameter})
             ) {projection}"
    )
}

fn ranked_projection_sql(bindings: usize) -> String {
    let rows = if bindings == 0 {
        "SELECT NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,0 WHERE 0".to_owned()
    } else {
        format!(
            "VALUES (?,?,?,?,?,?,?,?,?,0){}",
            ",(?,?,?,?,?,?,?,?,?,0)".repeat(bindings / RANKED_COLUMNS - 1)
        )
    };
    page_projection_sql(
        &format!("WITH RECURSIVE page(key,id,at,type,execution_id,ask_id,status,priority,terminal_at,waiting) AS MATERIALIZED ({rows})"),
        bindings + 1,
    )
}

#[cfg(test)]
pub(super) fn forced_index_plan_sql(base_sql: &str) -> [String; 2] {
    [
        format!("{base_sql} SELECT count(*) FROM remaining"),
        ranking_sql(base_sql),
    ]
}

fn ranking_sql(base_sql: &str) -> String {
    let page_sql = page_cte(base_sql);
    format!(
        "{page_sql} SELECT p.key,p.id,p.at,p.type,p.execution_id,p.ask_id,p.status,p.priority,p.terminal_at,
           CASE WHEN p.status='delivered' THEN EXISTS (
             SELECT 1 FROM work_items wi
             LEFT JOIN work_item_executions x ON x.work_item_id=p.id AND x.background_task_id=p.execution_id
             WHERE wi.id=p.id AND (x.rowid IS NULL OR {NEEDS_DELIVERY_SELECTION_SQL})
           ) ELSE 0 END
         FROM page p"
    )
}

/// Keep the compact ranked rows in the read snapshot while resolving only the
/// delivery choices that can differ from the latest execution on the page.
fn rank_page(
    connection: &Connection,
    base_sql: &str,
    parameters: &[&dyn ToSql],
) -> rusqlite::Result<(Vec<Value>, String)> {
    let mut statement = connection.prepare(&ranking_sql(base_sql))?;
    let mut rows = statement.query(parameters)?;
    let mut page = Vec::new();
    let mut selected = serde_json::Map::new();
    while let Some(row) = rows.next()? {
        let id = row.get_ref(1)?.as_str()?;
        if row.get::<_, bool>(RANKED_COLUMNS)? {
            let execution = match delivery_selection_conn(connection, id, None)? {
                WorkDeliverySelection::Execution(execution) => execution,
                WorkDeliverySelection::Ambiguous { .. } => None,
            };
            selected.insert(id.to_owned(), serde_json::json!(execution));
        }
        for column in 0..RANKED_COLUMNS {
            // Read text fallibly, as in the final row decoder.
            let value = match row.get_ref(column)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(value) => Value::Integer(value),
                ValueRef::Real(value) => Value::Real(value),
                ValueRef::Text(_) => Value::Text(row.get(column)?),
                ValueRef::Blob(value) => Value::Blob(value.to_vec()),
            };
            page.push(value);
        }
    }
    Ok((page, serde_json::Value::Object(selected).to_string()))
}

pub(crate) fn workspace_waiting_work_in(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<Vec<serde_json::Value>> {
    let excluded = excluded_waiting_keys(conn, agent, WaitingIndexes::default())?;
    let mut statement = conn.prepare(&format!(
        "WITH review_owner(agent_id) AS (VALUES (?1)), waiting AS ({})
         SELECT w.id, wi.title, w.campaign_id, w.follow_up_failed
         FROM waiting w JOIN work_items wi ON wi.id=w.id
         WHERE w.key NOT IN (SELECT value FROM json_each(?2))
         ORDER BY w.at DESC, w.id",
        waiting_sql("0", WaitingIndexes::default()),
    ))?;
    let rows = statement.query_map(params![agent, excluded], |row| {
        Ok(serde_json::json!({
            "work_id": row.get::<_, String>(0)?,
            "title": row.get::<_, String>(1)?,
            "campaign_id": row.get::<_, Option<String>>(2)?,
            "state": if row.get::<_, bool>(3)? { "follow_up_not_delivered" } else { "delivered" },
        }))
    })?;
    rows.collect()
}
const INVALID_CURSOR: &str = "work list: that continuation doesn't belong to this list (or is damaged). Pass the after value from this list's own last page with the same filters, or list again without after.";

pub struct Query<'a> {
    pub directory: &'a str,
    pub session: Option<&'a str>,
    pub campaign: Option<&'a str>,
    pub waiting: bool,
    pub blocked: Option<bool>,
    pub updated_since: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owned_waiting_store() -> (crate::ScratchDir, AlfonsoCoreStore) {
        let scratch = crate::ScratchDir::new("owned-waiting-list");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "owned-waiting-list",
            scratch.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store.with_board_write_for_test(|c| {
            c.execute_batch("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
                VALUES ('old-host','remote','paired'),('new-host','remote','paired');")?;
            for (agent, session) in [("head-a", "old-a"), ("head-b", "head-b-session"), ("head-c", "head-c-session")] {
                c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,
                    residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                    VALUES (?1,?1,'t','head',?1,'old-host','pi',?2,0,'live',1,1)",
                    params![agent, serde_json::json!({"session":session}).to_string()])?;
            }
            for (task, session, state) in [
                ("completed-a", "old-a", "completed"),
                ("failed-a", "old-a", "error"),
                ("cancelled-a", "old-a", "cancelled"),
                ("interrupted-a", "old-a", "interrupt"),
                ("completed-b", "head-b-session", "completed"),
            ] {
                c.execute("INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                    VALUES (?1,'task',?1,'in_progress',1,100)", params![task])?;
                c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,
                    parent_directory,task_state,status_snapshot,started_at,completed_at,time_created,time_updated)
                    VALUES (?1,?2,?1,'/shared',?3,?3,10,100,1,100)", params![task, session, state])?;
                c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                    VALUES (?1,?1,?1,1,'/shared')", params![task])?;
                if state == "completed" {
                    c.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
                        VALUES (?1,1,'<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>',100,?1)", params![task])?;
                }
            }
            c.execute("UPDATE agent SET residence_address_json='{\"session\":\"new-a\"}',
                residence_machine_id='new-host' WHERE agent_id='head-a'", [])?;
            Ok(())
        }).unwrap();
        (scratch, store)
    }

    fn waiting_query(session: &str) -> Query<'_> {
        Query {
            directory: "/shared",
            session: Some(session),
            campaign: None,
            waiting: true,
            blocked: None,
            updated_since: None,
        }
    }

    #[test]
    fn waiting_count_and_list_survive_launching_heads_session_and_host_change() {
        let (_scratch, store) = owned_waiting_store();
        let page = store.work_list_page(waiting_query("new-a"), None).unwrap();
        let mut tasks = page
            .entries
            .iter()
            .map(|entry| entry.execution_id.as_deref().unwrap())
            .collect::<Vec<_>>();
        tasks.sort();
        assert_eq!(
            tasks,
            ["cancelled-a", "completed-a", "failed-a", "interrupted-a"]
        );
        assert_eq!(
            store.waiting_work_count("head-a", 100).unwrap(),
            page.entries.len()
        );
        assert_eq!(
            store.waiting_work_count("head-a", 99).unwrap(),
            0,
            "grace may only remove list rows"
        );
        assert_eq!(
            store
                .work_list_page(waiting_query("old-a"), None)
                .unwrap()
                .entries
                .len(),
            0
        );
    }

    #[test]
    fn waiting_list_shows_work_item_ids_longer_than_128_bytes() {
        let (_scratch, store) = owned_waiting_store();
        let slice = "wi_00000000000000000000000000000101_0000000000000000000000000000000000000000000000000000000000000102_long_caller_supplied_work_item_identity";
        assert!(slice.len() > 128);
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE work_items SET id=?1 WHERE id='completed-a'",
                    params![slice],
                )?;
                c.execute(
                    "UPDATE work_item_executions SET work_item_id=?1 WHERE id='completed-a'",
                    params![slice],
                )?;
                Ok(())
            })
            .unwrap();
        let page = store.work_list_page(waiting_query("new-a"), None).unwrap();
        assert!(page.entries.iter().any(|entry| entry.id == slice));
    }

    #[test]
    fn waiting_count_and_list_isolate_two_agents_in_one_root_and_exclude_revisions() {
        let (_scratch, store) = owned_waiting_store();
        assert_eq!(store.waiting_work_count("head-a", 1_000).unwrap(), 4);
        store.with_conn(|c| {
            c.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,
                owner_provider,intent_epoch,payload_json,status,created_at)
                VALUES ('revision','completed-a','prompt_session','completed-a','provider',1,'{}','completed',101)", [])?;
            Ok(())
        }).unwrap();
        for (agent, session, expected) in [("head-a", "new-a", 3), ("head-b", "head-b-session", 1)]
        {
            let page = store.work_list_page(waiting_query(session), None).unwrap();
            assert_eq!(page.entries.len(), expected);
            assert_eq!(store.waiting_work_count(agent, 1_000).unwrap(), expected);
            assert!(!page.entries.iter().any(|entry| entry.id == "completed-a"));
        }
        store.with_conn(|c| {
            c.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
                VALUES ('completed-a',2,'new delivery',102,'completed-a')", [])?;
            Ok(())
        }).unwrap();
        assert_eq!(
            store.waiting_work_count("head-a", 1_000).unwrap(),
            4,
            "a newer delivery ends revision exclusion"
        );
        assert_eq!(
            store
                .work_list_page(waiting_query("new-a"), None)
                .unwrap()
                .entries
                .len(),
            4
        );
    }

    #[test]
    fn waiting_counts_share_one_walk_until_delivery_or_settlement() {
        let (_scratch, store) = owned_waiting_store();
        store.access_timing.set_enabled(true);
        let walks = || {
            store
                .access_timing
                .totals_for_probe()
                .into_iter()
                .filter(|(label, ..)| label.ends_with("::waiting_work_count"))
                .map(|(_, calls, ..)| calls)
                .sum::<u64>()
        };
        for (agent, cutoff, expected) in [
            ("head-a", 100, 4),
            ("head-b", 99, 0),
            ("head-b", 100, 1),
            ("head-c", 100, 0),
        ] {
            assert_eq!(store.waiting_work_count(agent, cutoff).unwrap(), expected);
        }
        assert_eq!(walks(), 1, "different heads and cutoffs share one read");

        // A later delivery moves the grace boundary past the same cutoff.
        store.with_conn(|c| c.execute_batch(
            "INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
             VALUES ('completed-b',2,'new result',101,'completed-b');"
        )).unwrap();
        assert_eq!(store.waiting_work_count("head-b", 100).unwrap(), 0);
        assert_eq!(store.waiting_work_count("head-b", 101).unwrap(), 1);
        assert_eq!(walks(), 2);

        store.with_conn(|c| c.execute_batch(
            "UPDATE work_item_executions SET terminal_state='settled' WHERE background_task_id='completed-a';"
        )).unwrap();
        assert_eq!(store.waiting_work_count("head-a", 100).unwrap(), 3);
        assert_eq!(store.waiting_work_count("head-b", 101).unwrap(), 1);
        assert_eq!(walks(), 3);

        store
            .waiting_review_counts
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .refreshed_at -= REVIEW_COUNTS_INTERVAL;
        assert_eq!(store.waiting_work_count("head-a", 100).unwrap(), 3);
        assert_eq!(
            walks(),
            4,
            "expiry forces another read even without a write"
        );
    }

    #[test]
    fn waiting_count_matches_page_across_execution_states_and_agents() {
        let (_scratch, store) = owned_waiting_store();
        store.with_conn(|c| {
            for (agent, session) in [("head-a", "new-a"), ("head-b", "head-b-session")] {
                for (case, state, terminal, adoption, finalized, item_status) in [
                    ("waiting", "completed", None, None, None, "in_progress"),
                    ("running", "running", None, None, None, "in_progress"),
                    ("settled", "completed", Some("settled"), None, None, "in_progress"),
                    ("adopted", "completed", None, Some("superseded_by_adoption"), None, "in_progress"),
                    ("finalized", "completed", None, None, Some(101), "in_progress"),
                    ("follow-up-pending", "completed", None, None, None, "in_progress"),
                    ("follow-up-failed", "completed", None, None, None, "in_progress"),
                    ("done", "completed", None, None, None, "done"),
                    ("cancelled", "cancelled", None, None, None, "cancelled"),
                ] {
                    let task = format!("{agent}-{case}");
                    c.execute("INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                        VALUES (?1,'task',?1,?2,1,100)", params![task, item_status])?;
                    c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,
                        parent_directory,task_state,status_snapshot,started_at,completed_at,time_created,time_updated,finalized_at)
                        VALUES (?1,?2,?1,'/shared',?3,?3,10,100,1,100,?4)", params![task, session, state, finalized])?;
                    c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,
                        origin_directory,terminal_state,adoption_state)
                        VALUES (?1,?1,?1,1,'/shared',?2,?3)", params![task, terminal, adoption])?;
                    if case == "follow-up-pending" {
                        c.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,
                            owner_provider,intent_epoch,payload_json,status,created_at)
                            VALUES (?1,?1,'prompt_session',?1,'provider',1,'{}','pending',101)", params![task])?;
                    } else if case == "follow-up-failed" {
                        c.execute("UPDATE manager_task SET progress_json=
                            '{\"follow_up_failure\":{\"reason\":\"not delivered\"}}'
                            WHERE background_task_id=?1", params![task])?;
                    }
                }
            }
            Ok(())
        }).unwrap();
        for (agent, session, expected) in [("head-a", "new-a", 6), ("head-b", "head-b-session", 3)]
        {
            let page = store.work_list_page(waiting_query(session), None).unwrap();
            assert_eq!(page.entries.len(), expected, "{agent}");
            assert_eq!(
                store.waiting_work_count(agent, 1_000).unwrap(),
                page.entries.len(),
                "{agent}"
            );
            for case in ["waiting", "follow-up-failed"] {
                assert!(page
                    .entries
                    .iter()
                    .any(|entry| entry.execution_id.as_deref()
                        == Some(format!("{agent}-{case}").as_str())));
            }
            for case in [
                "running",
                "settled",
                "adopted",
                "finalized",
                "follow-up-pending",
                "done",
                "cancelled",
            ] {
                assert!(!page
                    .entries
                    .iter()
                    .any(|entry| entry.execution_id.as_deref()
                        == Some(format!("{agent}-{case}").as_str())));
            }
        }
    }

    fn add_retry(store: &AlfonsoCoreStore, state: &str, prior_delivered: bool) {
        let report = if prior_delivered {
            r#"<alfonso_background_result>{"status":"completed","commit_sha":"old-tip"}</alfonso_background_result>"#
        } else {
            r#"<alfonso_background_result>{"status":"blocked","commit_sha":"","completion_arm":"commitless_report","delivery_source":"commitless_report"}</alfonso_background_result>"#
        };
        let task_state = if state == "paused" { "running" } else { state };
        store.with_conn(|c| {
            c.execute("UPDATE manager_task_result SET result_text=?1
                WHERE background_task_id='completed-a'", params![report])?;
            c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,session_id,
                parent_directory,task_state,status_snapshot,started_at,completed_at,time_created,time_updated)
                VALUES ('bg_retry','new-a','bg_retry','/shared',?1,?1,110,?2,110,120)",
                params![task_state, matches!(state, "completed" | "cancelled").then_some(120)])?;
            c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                VALUES ('retry','completed-a','bg_retry',110,'/shared')", [])?;
            if state == "completed" {
                c.execute("INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
                    VALUES ('bg_retry',1,?1,120,'bg_retry')", params![
                    r#"<alfonso_background_result>{"status":"completed","commit_sha":"new-tip"}</alfonso_background_result>"#
                ])?;
            }
            Ok(())
        }).unwrap();
        if state == "paused" {
            store
                .record_task_pause("bg_retry", "new-a", "waiting on another crate", None, 115)
                .unwrap();
        }
    }

    fn assert_retry_waiting(store: &AlfonsoCoreStore, expected: Option<&str>) {
        let page = store.work_list_page(waiting_query("new-a"), None).unwrap();
        let attempts = page
            .entries
            .iter()
            .filter(|entry| entry.id == "completed-a")
            .map(|entry| entry.execution_id.as_deref().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(attempts, expected.into_iter().collect::<Vec<_>>());
        assert_eq!(
            store.waiting_work_count("head-a", 120).unwrap(),
            page.entries.len()
        );
        assert_eq!(page.remaining, 0);
    }

    #[test]
    fn waiting_list_hides_commitless_blocked_report_during_paused_retry() {
        let (_scratch, store) = owned_waiting_store();
        let waiting_before = store.waiting_work_count("head-a", 120).unwrap();
        let board_before = store.list_board_review_executions().unwrap();
        assert!(board_before
            .iter()
            .any(|row| row.work_item_id == "completed-a"));
        add_retry(&store, "paused", false);
        assert_retry_waiting(&store, None);
        let board_after = store.list_board_review_executions().unwrap();
        assert!(board_after
            .iter()
            .all(|row| row.work_item_id != "completed-a"));
        assert_eq!(
            waiting_before - store.waiting_work_count("head-a", 120).unwrap(),
            1
        );
        assert_eq!(board_before.len() - board_after.len(), 1);
        assert!(store
            .list_unsettled_work_executions(None, None)
            .unwrap()
            .iter()
            .any(|row| row.work_item_id == "completed-a"));
    }

    #[test]
    fn waiting_list_tracks_the_retry_or_the_prior_commit_delivery() {
        for (state, prior_delivered, expected) in [
            ("running", true, None),
            ("completed", true, Some("bg_retry")),
            ("cancelled", true, Some("completed-a")),
        ] {
            let (_scratch, store) = owned_waiting_store();
            add_retry(&store, state, prior_delivered);
            assert_retry_waiting(&store, expected);
            if let Some(id) = expected {
                assert!(matches!(
                    store.work_delivery_selection("completed-a").unwrap(),
                    crate::work_graph::WorkDeliverySelection::Execution(Some(selected)) if selected == id
                ));
            }
        }
    }

    #[test]
    fn ordinary_list_reviews_the_delivery_not_a_newer_commitless_failure() {
        let (_scratch, store) = owned_waiting_store();
        add_retry(&store, "error", true);
        store.with_conn(|c| {
            c.execute(
                "INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,
                   snapshotted_at,source_session_id) VALUES ('bg_retry',1,?1,120,'bg_retry')",
                [r#"<alfonso_background_result>{"status":"blocked","commit_sha":""}</alfonso_background_result>"#],
            )?;
            Ok(())
        }).unwrap();
        assert!(matches!(
            store.work_delivery_selection("completed-a").unwrap(),
            WorkDeliverySelection::Execution(Some(selected)) if selected == "completed-a"
        ));
        assert_retry_waiting(&store, Some("completed-a"));

        let page = store
            .work_list_page(
                Query {
                    waiting: false,
                    ..waiting_query("new-a")
                },
                None,
            )
            .unwrap();
        let row = page
            .entries
            .iter()
            .find(|row| row.id == "completed-a")
            .unwrap();
        assert_eq!(row.status, "delivered");
        assert_eq!(row.execution_id.as_deref(), Some("completed-a"));
    }

    #[test]
    fn ordinary_list_ranks_once_per_page_with_or_without_delivery_selection() {
        use rusqlite::ffi;
        use std::{
            cell::Cell,
            ffi::{c_void, CStr},
        };

        thread_local! { static RANKINGS: Cell<usize> = const { Cell::new(0) }; }
        unsafe extern "C" fn count_rankings(
            _: u32,
            _: *mut c_void,
            stmt: *mut c_void,
            _: *mut c_void,
        ) -> i32 {
            let sql = unsafe { ffi::sqlite3_sql(stmt.cast()) };
            if sql.is_null() {
                return 0;
            }
            let sql = unsafe { CStr::from_ptr(sql) };
            if sql
                .to_bytes()
                .windows(b"FROM remaining ORDER BY".len())
                .any(|part| part == b"FROM remaining ORDER BY")
            {
                RANKINGS.set(RANKINGS.get() + 1);
            }
            0
        }

        let (scratch, store) = owned_waiting_store();
        let descriptor = crate::dev_descriptor(
            "owned-waiting-list",
            scratch.join("store.sqlite").to_string_lossy(),
        );
        store.with_conn(|c| {
            for n in 0..PAGE_SIZE + 3 {
                let id = format!("running-{n}");
                let origin = if n == PAGE_SIZE + 2 { "/foreign" } else { "/rank" };
                c.execute("INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                    VALUES (?1,'task',?1,'in_progress',1,100)", [&id])?;
                c.execute("INSERT INTO manager_task(background_task_id,parent_directory,task_state,status_snapshot,time_created,time_updated)
                    VALUES (?1,?2,'running','running',1,100)", params![id, origin])?;
                c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                    VALUES (?1,?1,?1,1,?2)", params![id, origin])?;
            }
            Ok(())
        }).unwrap();
        let reader = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
        reader
            .with_read(|c| {
                assert_eq!(
                    unsafe {
                        ffi::sqlite3_trace_v2(
                            c.handle(),
                            ffi::SQLITE_TRACE_STMT as u32,
                            Some(count_rankings),
                            std::ptr::null_mut(),
                        )
                    },
                    ffi::SQLITE_OK
                );
                Ok(())
            })
            .unwrap();

        let list = |after: Option<&str>| {
            RANKINGS.set(0);
            let page = reader
                .work_list_page(
                    Query {
                        directory: "/rank",
                        session: None,
                        campaign: None,
                        waiting: false,
                        blocked: None,
                        updated_since: None,
                    },
                    after,
                )
                .unwrap();
            assert_eq!(
                RANKINGS.get(),
                1,
                "each request must rank its scoped candidates only once"
            );
            page
        };
        let first = list(None);
        assert_eq!(first.remaining, 2);
        assert_eq!(first.entries.len(), PAGE_SIZE);
        for (row, n) in first.entries.iter().zip((2..PAGE_SIZE + 2).rev()) {
            let expected = format!("running-{n}");
            assert_eq!(
                (&row.id, &row.title, row.execution_id.as_ref()),
                (&expected, &expected, Some(&expected))
            );
            assert_eq!(
                (row.status.as_str(), row.priority, row.at),
                ("running", 0, 100)
            );
        }
        let second = list(first.continuation.as_deref());
        assert_eq!(
            second
                .entries
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            ["running-1", "running-0"]
        );
        assert_eq!(second.remaining, 0);
        assert!(second.continuation.is_none());

        add_retry(&store, "error", true);
        store.with_conn(|c| c.execute_batch(
            "UPDATE work_item_executions SET origin_directory='/rank' WHERE work_item_id='completed-a';
             UPDATE work_items SET delivery_execution_id='completed-a' WHERE id='completed-a';"
        )).unwrap();
        let with_delivery = list(None);
        assert_eq!(with_delivery.remaining, 3);
        assert_eq!(with_delivery.continuation, first.continuation);
        assert_eq!(
            serde_json::to_value(&with_delivery.entries).unwrap(),
            serde_json::to_value(&first.entries).unwrap()
        );
        let tail = list(with_delivery.continuation.as_deref());
        assert_eq!(
            tail.entries
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            ["running-1", "running-0", "completed-a"]
        );
        assert_eq!(tail.remaining, 0);
        assert!(tail.continuation.is_none());
        let delivery = &tail.entries[2];
        assert_eq!(delivery.status, "delivered");
        assert_eq!(delivery.execution_id.as_deref(), Some("completed-a"));
        assert!(delivery.has_result && delivery.has_declaration);
    }

    #[test]
    fn waiting_list_defers_fallback_while_a_newer_dispatch_is_queued() {
        let (_scratch, store) = owned_waiting_store();
        add_retry(&store, "cancelled", true);
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO work_dispatch_intent(intent_id,item_id,campaign_id,bg_task_id,
                launch_payload_json,launch_payload_hash,state,created_at)
                VALUES ('intent','completed-a','campaign','bg_queued','{}','hash','pending',105)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            store.work_delivery_selection("completed-a").unwrap(),
            WorkDeliverySelection::Execution(Some(selected)) if selected == "completed-a"
        ));
        assert_retry_waiting(&store, None);
    }

    #[test]
    fn waiting_status_count_scans_open_executions_once_and_checks_tasks_before_owners() {
        let (_scratch, store) = owned_waiting_store();
        store.prepare_waiting_review_indexes().unwrap();
        store
            .with_conn(|c| {
                let plan = c
                    .prepare(&format!(
                        "EXPLAIN QUERY PLAN {}",
                        waiting_review_clocks_sql(WaitingIndexes::BOTH)
                    ))?
                    .query_map([], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
                    .join("\n");
                let executions = plan.find("SCAN x USING INDEX work_waiting_execution_idx");
                let owner = plan.find("SEARCH owner USING PRIMARY KEY (kind=? AND id=?)");
                let task =
                    plan.find("SEARCH t USING COVERING INDEX manager_task_waiting_review_idx");
                assert_eq!(
                    plan.matches("SCAN x USING INDEX work_waiting_execution_idx")
                        .count(),
                    1,
                    "{plan}"
                );
                assert!(
                    executions.is_some() && owner.is_some() && task.is_some(),
                    "{plan}"
                );
                assert!(
                    executions.unwrap() < task.unwrap() && task.unwrap() < owner.unwrap(),
                    "{plan}"
                );
                assert!(!plan.contains("work_owner_agent"), "{plan}");
                assert!(
                    !plan.lines().any(|line| [
                        "SCAN t",
                        "SCAN work_item_executions",
                        "SCAN manager_task"
                    ]
                    .iter()
                    .any(|scan| line.starts_with(scan))),
                    "{plan}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn waiting_status_count_skips_execution_payloads_and_page_only_json() {
        let (_scratch, store) = owned_waiting_store();
        store
            .with_conn(|c| {
                let execution_index_root: i64 = c.query_row(
                    "SELECT rootpage FROM sqlite_schema WHERE name='work_waiting_execution_idx'",
                    [],
                    |row| row.get(0),
                )?;
                let program = c
                    .prepare(&format!(
                        "EXPLAIN {}",
                        waiting_review_clocks_sql(WaitingIndexes::default())
                    ))?
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, i64>(3)?,
                            row.get::<_, i64>(4)?,
                            row.get::<_, Option<String>>(5)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let execution_index_cursor = program
                    .iter()
                    .find(|(op, _, root, _, _)| op == "OpenRead" && *root == execution_index_root)
                    .unwrap()
                    .1;
                // Check the leading scan's cursor, not the sibling lookup's.
                let execution_cursors = program
                    .iter()
                    .filter(|(op, from, _, _, _)| {
                        op == "DeferredSeek" && *from == execution_index_cursor
                    })
                    .map(|(_, _, _, to, _)| *to)
                    .collect::<Vec<_>>();
                assert!(
                    !program
                        .iter()
                        .any(
                            |(op, cursor, _, _, _)| ["Column", "Rowid"].contains(&op.as_str())
                                && execution_cursors.contains(cursor)
                        ),
                    "the open-execution scan must read its keys from the index: {program:?}"
                );
                assert!(
                    !program.iter().any(|(_, _, _, _, function)| function
                        .as_deref()
                        .is_some_and(|name| name.starts_with("json_"))),
                    "counting must not decode page-only progress JSON: {program:?}"
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(store.waiting_work_count("head-a", 100).unwrap(), 4);
        assert_eq!(
            store
                .work_list_page(waiting_query("new-a"), None)
                .unwrap()
                .entries
                .len(),
            4
        );
    }

    /// Root pages of the two wide tables the review count used to read row by row.
    fn wide_table_roots(c: &Connection) -> rusqlite::Result<Vec<i64>> {
        c.prepare(
            "SELECT rootpage FROM sqlite_schema WHERE type='table'
             AND name IN ('manager_task','manager_task_result')",
        )?
        .query_map([], |row| row.get(0))?
        .collect()
    }

    /// The task and result columns a statement reads from table rows, not indexes.
    fn wide_row_reads(c: &Connection, sql: &str, args: &[&dyn rusqlite::ToSql]) -> Vec<String> {
        let roots = wide_table_roots(c).unwrap();
        let program = c
            .prepare(&format!("EXPLAIN {sql}"))
            .unwrap()
            .query_map(args, |row| {
                Ok((
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let cursors = program
            .iter()
            .filter(|(op, _, root)| op == "OpenRead" && roots.contains(root))
            .map(|(_, cursor, _)| *cursor)
            .collect::<Vec<_>>();
        program
            .iter()
            .filter(|(op, cursor, _)| {
                ["Column", "Rowid"].contains(&op.as_str()) && cursors.contains(cursor)
            })
            .map(|(op, cursor, column)| format!("{op} cursor {cursor} column {column}"))
            .collect()
    }

    /// The review count gives the same answers once its indexes are built, and then
    /// reads every task clock and result clock from them: no task or result row.
    #[test]
    fn waiting_count_matches_and_reads_no_wide_row_once_review_indexes_are_built() {
        let (_scratch, store) = owned_waiting_store();
        store
            .with_conn(|c| {
                // A newer declaration moves the review clock past the completion; one
                // from before the run started does not count.
                c.execute_batch(
                    "INSERT INTO manager_task_result(background_task_id,declaration_ordinal,result_text,snapshotted_at,source_session_id)
                       VALUES ('failed-a',1,'late report',150,'failed-a'),('cancelled-a',1,'stale report',5,'cancelled-a');
                     INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES ('finalized-a','task','finalized-a','in_progress',1,100);
                     INSERT INTO manager_task(background_task_id,parent_session_id,session_id,parent_directory,task_state,status_snapshot,
                       started_at,completed_at,finalized_at,time_created,time_updated)
                       VALUES ('finalized-a','old-a','finalized-a','/shared','completed','completed',10,100,120,1,120);
                     INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                        VALUES ('finalized-a','finalized-a','finalized-a',1,'/shared');
                     INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES
                        ('running-c','task','running-c','in_progress',1,140),('completed-c','task','completed-c','in_progress',1,140);
                     INSERT INTO manager_task(background_task_id,parent_session_id,session_id,parent_directory,task_state,status_snapshot,
                        started_at,completed_at,time_created,time_updated) VALUES
                        ('running-c','head-c-session','running-c','/shared','running','running',10,NULL,1,140),
                        ('completed-c','head-c-session','completed-c','/shared','completed','completed',10,140,1,140);
                     INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory) VALUES
                        ('running-c','running-c','running-c',1,'/shared'),('completed-c','completed-c','completed-c',1,'/shared');",
                )
            })
            .unwrap();
        // Two terminal links for one item still count only the selected delivery.
        add_retry(&store, "cancelled", true);
        let cases = [
            ("head-a", 99),
            ("head-a", 100),
            ("head-a", 150),
            ("head-b", 100),
            ("head-c", 139),
            ("head-c", 140),
            ("nobody", 150),
        ];
        let before = store
            .with_read(|c| {
                cases
                    .into_iter()
                    .map(|(agent, cutoff)| {
                        let indexes = WaitingIndexes::default();
                        let excluded = excluded_waiting_keys(c, agent, indexes)?;
                        c.query_row(
                            &waiting_count_sql(indexes),
                            params![agent, cutoff, excluded],
                            |row| crate::sql_int::get(row, 0),
                        )
                    })
                    .collect::<rusqlite::Result<Vec<usize>>>()
            })
            .unwrap();
        assert_eq!(before, [0, 3, 4, 1, 0, 1, 0]);
        assert_eq!(
            cases
                .map(|(agent, cutoff)| store.waiting_work_count(agent, cutoff).unwrap())
                .as_slice(),
            before
        );
        let plain = store
            .with_read(|c| {
                Ok(wide_row_reads(
                    c,
                    &waiting_review_clocks_sql(WaitingIndexes::default()),
                    &[],
                ))
            })
            .unwrap();
        assert!(
            !plain.is_empty(),
            "without the indexes the count reads task rows"
        );

        store.prepare_waiting_review_indexes().unwrap();
        store.waiting_review_counts.lock().unwrap().take();
        let after = cases.map(|(agent, cutoff)| store.waiting_work_count(agent, cutoff).unwrap());
        assert_eq!(after.as_slice(), before);
        store
            .with_read(|c| {
                assert_eq!(
                    store.waiting_review_indexes.indexes(c)?,
                    WaitingIndexes::BOTH
                );
                let clocks = waiting_review_clocks_sql(WaitingIndexes::BOTH);
                assert_eq!(wide_row_reads(c, &clocks, &[]), Vec::<String>::new());
                Ok(())
            })
            .unwrap();

        // A read snapshot that predates an index falls back to the plain statements.
        store
            .with_conn(|c| c.execute_batch("DROP INDEX manager_task_waiting_review_idx"))
            .unwrap();
        store.waiting_review_counts.lock().unwrap().take();
        let fallback =
            cases.map(|(agent, cutoff)| store.waiting_work_count(agent, cutoff).unwrap());
        assert_eq!(fallback.as_slice(), before);
    }

    #[test]
    fn work_list_count_and_page_probe_only_pending_asks() {
        let scratch = crate::ScratchDir::new("work-list-pending-ask-plan");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "work-list-pending-ask-plan",
            scratch.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_conn(|c| {
                // Stale estimates can make ordered history look cheaper than
                // pending asks. The production pin must override that choice.
                c.execute_batch("ANALYZE;
                    DELETE FROM sqlite_stat1 WHERE idx IN ('ask_requests_parent_pending_idx','ask_requests_list_parent_idx');
                    INSERT INTO sqlite_stat1(tbl,idx,stat) VALUES
                      ('ask_requests','ask_requests_parent_pending_idx','1000000 1000000 1'),
                      ('ask_requests','ask_requests_list_parent_idx','1000000 1 1 1 1 1 1 1');
                    ANALYZE sqlite_schema;")?;
                for sql in forced_index_plan_sql(BASE_SQL) {
                    let common = params![
                        "/project", "head", None::<String>, None::<bool>, None::<i64>, false,
                        None::<i64>, None::<i64>, None::<i64>
                    ];
                    let plan = c
                        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map(common, |row| row.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                        .join("\n");
                    assert!(!plan.contains("ask_requests_list_parent_idx"), "{plan}");
                    assert!(
                        plan.lines()
                            .filter(|line| line.contains("SEARCH a "))
                            .all(|line| line.contains("ask_requests_parent_pending_idx")),
                        "{plan}"
                    );
                    assert!(plan.contains("ask_requests_parent_pending_idx"), "{plan}");
                }
                Ok(())
            })
            .unwrap();
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    pub id: String,
    pub title: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<&'static str>,
    #[serde(skip)]
    pub review_state: Option<String>,
    pub r#type: String,
    pub execution_id: Option<String>,
    pub prompt_id: Option<String>,
    pub request_id: Option<String>,
    pub terminal_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
    pub ready_to_settle: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commits_ahead: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub integration_ref: Option<String>,
    /// True when Git delivery facts were compared with the launch's base branch
    /// rather than the branch checked out in the main repository.
    #[serde(default, skip_serializing_if = "is_false")]
    pub launch_base_comparison: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub follow_up_failure: Option<String>,
    pub unblocks: usize,
    pub unblocks_aliases: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_detail: Option<String>,
    #[serde(skip)]
    pub has_result: bool,
    #[serde(skip)]
    pub has_declaration: bool,
    #[serde(skip)]
    pub git: Option<GitInput>,
    #[serde(skip)]
    key: i64,
    #[serde(skip)]
    at: i64,
    #[serde(skip)]
    priority: i64,
}

#[derive(Debug)]
pub struct GitInput {
    pub repo_root: String,
    pub path: String,
    pub branch: String,
    pub base_sha: String,
    pub git_admin_id: Option<String>,
    /// The base named at launch (`run_defaults.base`), before resolving to a commit.
    pub launch_base: Option<String>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Bound one presentation field in UTF-8 bytes, keeping it on a single line.
pub fn line_excerpt(text: &str, max_bytes: usize) -> String {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut text: String = text.chars().filter(|c| !c.is_control()).collect();
    if text.len() > max_bytes {
        let mut end = max_bytes.saturating_sub('…'.len_utf8());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        text.push('…');
    }
    text
}

#[derive(Debug, Serialize)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub remaining: usize,
    pub continuation: Option<String>,
    pub user_asks_pending_operator: usize,
}

impl AlfonsoCoreStore {
    /// Count the same owner-scoped terminal executions that the waiting list pages.
    /// Share a single open-execution walk among all owners for the status interval.
    pub fn waiting_work_count(&self, agent: &str, cutoff: i64) -> Result<usize, String> {
        // Take the gate before borrowing a reader, so concurrent heads share a
        // rebuild without occupying the reader pool while they wait for it.
        let mut cached = self
            .waiting_review_counts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        // Only this store's writer is observed. A hard read-only handle has
        // no feed on its connection and must always read a fresh snapshot.
        let revision = if matches!(&self.store, crate::CoreConnection::ReadWrite(_)) {
            self.change_feed.waiting_review_revision()
        } else {
            None
        };
        if let Some(cached) = cached.as_ref().filter(|cached| {
            revision == Some(cached.revision)
                && cached.refreshed_at.elapsed() < REVIEW_COUNTS_INTERVAL
        }) {
            return Ok(count_by_cutoff(&cached.clocks, agent, cutoff));
        }

        let clocks = self
            .with_read(|connection| {
                self.waiting_review_indexes.read(connection, |indexes| {
                    read_review_clocks(connection, indexes)
                })
            })
            .map_err(|error| error.to_string())?;
        let count = count_by_cutoff(&clocks, agent, cutoff);
        // A commit racing the read may change the next reader's snapshot.
        // Return this snapshot's count but don't reuse it across that commit.
        *cached = revision
            .filter(|&revision| self.change_feed.waiting_review_revision() == Some(revision))
            .map(|revision| WaitingReviewCounts {
                revision,
                refreshed_at: Instant::now(),
                clocks,
            });
        Ok(count)
    }

    /// Read only compact page rows and a count in one SQLite read snapshot.
    /// Project-specific branches use directory indexes. Waiting pages resolve
    /// delivery history only for items whose selection can change. Only page
    /// rows fetch title and question text.
    pub fn work_list_page(&self, query: Query<'_>, after: Option<&str>) -> Result<Page, String> {
        let agent = if query.waiting {
            match query
                .session
                .map(|session| self.resolve_live_agent_id_by_session_id(session))
                .transpose()
                .map_err(|error| error.to_string())?
            {
                Some(crate::agent_registry::ResolveSessionAgent::Live(agent)) => Some(agent),
                _ => None,
            }
        } else {
            None
        };
        let base_sql = if query.waiting {
            waiting_page_sql()
        } else {
            BASE_SQL.to_owned()
        };
        let directory = prefrontal_core::directory_key(query.directory);
        let scope = super::work_graph::payload_hash(
            &serde_json::to_string(&(
                &directory,
                query.session,
                query.campaign,
                query.waiting,
                query.blocked,
                query.updated_since.is_some(),
            ))
            .unwrap(),
        );
        let scope = &scope[..16];
        let cursor = after
            .map(|after| {
                if after.len() > 256 {
                    return Err(INVALID_CURSOR.to_owned());
                }
                let parts: Vec<_> = after.split(':').collect();
                if parts.len() != 6 || parts[0] != "wl1" || parts[1] != scope {
                    return Err(INVALID_CURSOR.to_owned());
                }
                let number = |n: usize| {
                    parts[n]
                        .parse::<i64>()
                        .map_err(|_| INVALID_CURSOR.to_owned())
                };
                let since = if query.updated_since.is_some() {
                    Some(number(5)?)
                } else if parts[5] == "n" {
                    None
                } else {
                    return Err(INVALID_CURSOR.to_owned());
                };
                let cursor = (number(2)?, number(3)?, number(4)?, since);
                if !(0..=2).contains(&cursor.0) {
                    return Err(INVALID_CURSOR.to_owned());
                }
                Ok(cursor)
            })
            .transpose()?;
        // Keep the all-today window fixed while following a continuation.
        let updated_since = cursor.map_or(query.updated_since, |cursor| cursor.3);
        self.with_read(|connection| {
            let excluded = agent.as_deref().map(|agent| excluded_waiting_keys(connection, agent, WaitingIndexes::default())).transpose()?;
            let common_parameters = params![directory, query.session, query.campaign,
                query.blocked, updated_since, query.waiting,
                cursor.map(|c| c.0), cursor.map(|c| c.1), cursor.map(|c| c.2)];
            let mut parameters = common_parameters.to_vec();
            if query.waiting {
                parameters.push(&agent);
                parameters.push(&excluded);
            }
            let parameters = parameters.as_slice();
            let count: usize = connection.query_row(
                &format!("{base_sql} SELECT count(*) FROM remaining"), parameters, |row| crate::sql_int::get(row, 0),
            )?;
            let user_asks_pending_operator = if query.waiting || query.session.is_none() { 0 } else {
                connection.query_row("SELECT count(*) FROM ask_requests a
                    WHERE a.recipient_kind='user' AND a.answered_at IS NULL
                      AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
                      AND (?2 IS NULL OR a.asker_session_id=?2 OR a.task_id=?2)
                      AND (EXISTS (SELECT 1 FROM manager_task t
                        WHERE t.background_task_id=a.task_id AND t.parent_directory=?1)
                        OR EXISTS (SELECT 1 FROM consult c
                          WHERE c.consult_id IN (a.task_id,a.asker_session_id) AND c.caller_directory=?1)
                        OR EXISTS (SELECT 1 FROM primary_session_evidence n
                          WHERE n.session_id=a.asker_session_id AND n.directory=?1))",
                     params![directory, query.campaign], |row| crate::sql_int::get(row, 0))?
            };
            let ranked = (!query.waiting).then(|| rank_page(connection, &base_sql, parameters)).transpose()?;
            let (sql, parameters) = match &ranked {
                Some((page, selected)) => {
                    let mut parameters: Vec<&dyn ToSql> = page.iter().map(|value| value as &dyn ToSql).collect();
                    parameters.push(selected);
                    (ranked_projection_sql(page.len()), parameters)
                }
                None => {
                    // The waiting query already excluded every unselected execution.
                    let mut parameters = parameters.to_vec();
                    parameters.push(&"{}");
                    (page_projection_sql(&page_cte(&base_sql), parameters.len()), parameters)
                }
            };
            let mut statement = connection.prepare(&sql)?;
            let entries = statement.query_map(parameters.as_slice(), |row| {
                let status: String = row.get(1)?;
                let repo: Option<String> = row.get(14)?;
                let path: Option<String> = row.get(15)?;
                let branch: Option<String> = row.get(16)?;
                let base: Option<String> = row.get(17)?;
                let aliases: String = row.get(19)?;
                let git_admin_id = row.get(22)?;
                let launch_base: Option<String> = row.get(23)?;
                Ok(Entry { id:row.get(0)?, r#type:row.get(2)?,
                    execution_id:row.get(3)?, key:row.get(4)?, at:row.get(5)?, priority:row.get(6)?,
                    title:row.get::<_, Option<String>>(7)?.unwrap_or_default(), prompt_id:row.get(8)?, request_id:row.get(9)?, terminal_at:row.get(10)?,
                    delivery:(status=="delivered").then(|| "unknown".to_owned()), status,
                    kind:None,review_state:row.get(20)?,
                    ready_to_settle:false,commits_ahead:None,integration_ref:None,
                    launch_base_comparison:false,branch:None,
                    has_result:row.get(11)?,has_declaration:row.get(21)?,error_class:row.get(12)?,follow_up_failure:row.get(13)?,
                    unblocks:crate::sql_int::get(row, 18)?,unblocks_aliases:serde_json::from_str(&aliases).map_err(|error|
                        rusqlite::Error::FromSqlConversionFailure(19,rusqlite::types::Type::Text,Box::new(error)))?,
                    delivery_detail:None,
                    git:repo.zip(path).zip(branch).zip(base).map(|(((repo_root,path),branch),base_sha)|
                        GitInput {repo_root,path,branch,base_sha,git_admin_id,launch_base}),
                })
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            let remaining = count.saturating_sub(entries.len());
            let continuation = entries.last().filter(|_| remaining>0)
                .map(|last| format!("wl1:{scope}:{}:{}:{}:{}",last.priority,last.at,last.key,
                    updated_since.map_or_else(|| "n".to_owned(), |since| since.to_string())));
            Ok(Page { entries, remaining, continuation, user_asks_pending_operator })
        }).map_err(|error| error.to_string()).and_then(|mut page| {
            for entry in &mut page.entries {
                let undisplayable = |field: &String, max: usize| field.len() > max
                    || field.chars().any(|c| c.is_control() || c.is_whitespace());
                if undisplayable(&entry.id, MAX_ITEM_ID_BYTES)
                    || [&entry.status, &entry.r#type].into_iter()
                    .chain(entry.execution_id.as_ref()).chain(entry.prompt_id.as_ref())
                    .chain(entry.request_id.as_ref())
                    .any(|field| undisplayable(field, 128)) {
                    return Err("work list: a stored work item has an id or state core can't display, so the page wasn't sent. work show still reads single items.".into());
                }
                entry.title = entry.title.split_whitespace().collect::<Vec<_>>().join(" ")
                    .chars().filter(|c| !c.is_control()).collect();
                entry.error_class = entry.error_class.as_deref().map(|value| line_excerpt(value,128));
                entry.follow_up_failure = entry.follow_up_failure.as_deref().map(|value| line_excerpt(value,128));
                entry.unblocks_aliases = entry.unblocks_aliases.iter().map(|alias| line_excerpt(alias,64)).collect();
            }
            Ok(page)
        })
    }
}
