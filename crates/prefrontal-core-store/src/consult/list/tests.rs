use super::*;
use crate::consult::tests::{create, TestDb};

#[test]
fn campaign_review_candidates_scan_only_live_consults_and_seek_the_owner() {
    let db = TestDb::new("campaign-review-candidates");
    let store = db.open();
    for (id, at) in [
        ("newer", 4),
        ("older", 3),
        ("finished", 5),
        ("unrelated", 6),
    ] {
        create(&store, id, at);
    }
    store.with_conn(|conn| {
        conn.execute_batch(
            "UPDATE consult SET consult_kind='spec', phase='fanout', caller_session='caller', prompt_json='not JSON';
             UPDATE consult SET phase='done' WHERE consult_id='finished';
             INSERT OR REPLACE INTO work_owner (kind,id,agent_id,created_at)
               SELECT 'consult',consult_id,CASE WHEN consult_id='unrelated' THEN 'other-agent' ELSE 'owner-agent' END,
                 created_at FROM consult;",
        )?;
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {CAMPAIGN_REVIEW_SQL}"))?
            .query_map(params!["owner-agent", 1], |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan[0].starts_with("SCAN c ") && plan[0].contains("ownership_live_consults"), "{plan:?}");
        assert!(plan.iter().any(|step| step.starts_with("SEARCH o USING PRIMARY KEY (kind=? AND id=?)")), "{plan:?}");
        Ok(())
    }).unwrap();

    let writers = store.writer_access_call_count();
    let candidates = store.campaign_review_candidates("owner-agent", 1).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].id, "newer");
    assert_eq!(candidates[0].started_at, 4);
    assert_eq!(store.writer_access_call_count(), writers);
}

#[test]
fn consult_list_scoped_page_seeks_caller_and_cursor_and_leaves_lookahead_unread() {
    let db = TestDb::new("consult-list-page");
    let store = db.open();
    create(&store, "older", 1);
    create(&store, "newer", 2);
    create(&store, "unrelated", 3);
    store.with_conn(|conn| {
        conn.execute_batch(
            "UPDATE consult SET caller_session = 'quiet' WHERE consult_id IN ('older', 'newer');
             UPDATE consult SET prompt_json = '{\"prompt\":\"only the visible row\"}' WHERE consult_id = 'newer';
             UPDATE consult SET prompt_json = 'not JSON' WHERE consult_id <> 'newer';",
        )?;
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", page_sql(true)))?
            .query_map(params![None::<i64>, 1, "quiet", 800], |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan.iter().any(|step| step.contains(
            "SEARCH c USING COVERING INDEX consult_list_caller_idx (caller_session=? AND rowid<?)"
        )), "{plan:?}");
        Ok(())
    }).unwrap();

    let writers = store.writer_access_call_count();
    let (page, has_more) = store.list_consult_page(None, 1, Some("quiet")).unwrap();
    assert!(has_more);
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].consult_id, "newer");
    assert_eq!(page[0].question_preview, "only the visible row");
    assert_eq!(store.writer_access_call_count(), writers);
}
