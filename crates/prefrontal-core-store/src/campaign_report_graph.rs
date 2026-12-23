use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::Connection;

#[derive(Default)]
pub struct CampaignReportGraph {
    pub owner_role: Option<String>,
    pub members: Vec<CampaignReportMember>,
    pub blocks: Vec<(String, String)>,
}

pub struct CampaignReportMember {
    pub id: String,
    pub role: String,
    pub title: String,
    pub done: bool,
}

impl AlfonsoCoreStore {
    /// Read the target's role and the newest revision of its campaign in one
    /// statement, without materializing work item descriptions. A slice's role
    /// starts with `s` followed by its ordinal; the caller checks that the
    /// suffix is numeric so verifier roles such as `s1v` do not qualify.
    pub fn campaign_report_graph(
        &self,
        item_id: &str,
    ) -> Result<CampaignReportGraph, CoreStoreError> {
        self.with_read(|connection| read_report_graph(connection, item_id))
    }
}

fn read_report_graph(
    connection: &Connection,
    item_id: &str,
) -> rusqlite::Result<CampaignReportGraph> {
    let mut statement = connection.prepare_cached(
        "WITH owner AS (
                     SELECT campaign_id, campaign_role FROM work_items
                     WHERE id = ?1 AND campaign_id IS NOT NULL AND campaign_role GLOB 's*'
                 ), members AS (
                     SELECT id, campaign_role, title, status FROM work_items
                     WHERE campaign_id = (SELECT campaign_id FROM owner)
                       AND campaign_revision = (SELECT MAX(campaign_revision) FROM work_items
                                                WHERE campaign_id = (SELECT campaign_id FROM owner))
                       AND campaign_role GLOB 's*'
                 )
                 SELECT 0, campaign_role, NULL, NULL, NULL FROM owner
                 UNION ALL
                 SELECT 1, id, campaign_role, title, status = 'done' FROM members
                 UNION ALL
                 SELECT 2, edge.from_id, edge.to_id, NULL, NULL
                 FROM members AS target
                 JOIN work_item_deps AS edge ON edge.to_id = target.id AND edge.type = 'blocks'
                 WHERE edge.from_id IN (SELECT id FROM members)",
    )?;
    let mut rows = statement.query([item_id])?;
    let mut graph = CampaignReportGraph::default();
    while let Some(row) = rows.next()? {
        match row.get::<_, u8>(0)? {
            0 => graph.owner_role = row.get(1)?,
            1 => graph.members.push(CampaignReportMember {
                id: row.get(1)?,
                role: row.get(2)?,
                title: row.get(3)?,
                done: row.get(4)?,
            }),
            2 => graph.blocks.push((row.get(1)?, row.get(2)?)),
            _ => unreachable!("campaign report query row kind"),
        }
    }
    Ok(graph)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::ffi;
    use std::{cell::Cell, ffi::c_void};

    #[test]
    fn campaign_report_graph_executes_one_statement_including_edges() {
        unsafe extern "C" fn count_statement(
            _: u32,
            counter: *mut c_void,
            _: *mut c_void,
            _: *mut c_void,
        ) -> i32 {
            // SAFETY: SQLite invokes this on the connection's thread, and the
            // counter remains alive until the connection closes.
            let counter = unsafe { &*counter.cast::<Cell<usize>>() };
            counter.set(counter.get() + 1);
            0
        }

        let statements = Cell::new(0_usize);
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(&crate::baseline::objects_sql(&[
            "work_items",
            "work_items_status_idx",
            "work_items_parent_idx",
            "work_item_deps",
            "work_item_deps_to_idx",
            "work_item_deps_from_idx",
            "work_item_deps_unique",
            "work_item_executions",
            "work_item_executions_item_idx",
            "work_item_executions_unique",
        ]))
        .unwrap();
        conn.execute_batch(&crate::baseline::objects_sql(&[
            "work_items_campaign_role_idx",
            "work_items_campaign_parent_idx",
            "work_graph_mint",
            "work_dispatch_intent",
            "work_dispatch_intent_item_idx",
            "work_dispatch_intent_state_idx",
            "rigor_envelope_charge",
            "rigor_envelope_charge_campaign_idx",
        ]))
        .unwrap();
        conn.execute_batch(
                "INSERT INTO work_items (id, type, title, created_at, updated_at, campaign_id, campaign_revision, campaign_role)
                 VALUES ('first', 'task', 'first', 1, 1, 'campaign', 1, 's1'),
                        ('second', 'task', 'second', 1, 1, 'campaign', 1, 's2');
                 INSERT INTO work_item_deps (id, from_id, to_id, type, created_at)
                 VALUES ('edge', 'first', 'second', 'blocks', 1);",
            ).unwrap();
        let rc = unsafe {
            ffi::sqlite3_trace_v2(
                conn.handle(),
                ffi::SQLITE_TRACE_STMT as u32,
                Some(count_statement),
                std::ptr::from_ref(&statements).cast_mut().cast(),
            )
        };
        assert_eq!(rc, ffi::SQLITE_OK);
        assert_eq!(
            read_report_graph(&conn, "second").unwrap().blocks,
            [("first".to_string(), "second".to_string())]
        );
        assert_eq!(statements.get(), 1);
    }
}
