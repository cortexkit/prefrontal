use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const PREVIOUS_BOARD_SUMMARY_WORK_SQL: &str = "
    WITH candidates(id) AS (
        SELECT wi.id FROM work_items wi WHERE wi.status='in_progress' AND wi.type IN ('task','decision') AND (
            (wi.parent_id IS NULL AND wi.campaign_id IS NULL AND (
                EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id AND x.adoption_state IS NULL AND x.origin_directory=?1)
                OR (wi.origin_directory=?1 AND NOT EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id))))
            OR (wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT LIKE '%v'
                AND EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?1)))
        UNION SELECT wi.id FROM (
            SELECT work_item_id AS id FROM work_item_executions
                WHERE origin_directory=?1 AND terminal_state IS NULL AND adoption_state IS NULL
            UNION SELECT wi.id FROM consult c JOIN work_items wi ON wi.campaign_id=c.consult_id
                WHERE c.caller_directory=?1
        ) scoped CROSS JOIN work_items wi ON wi.id=scoped.id
            JOIN work_item_executions x ON x.work_item_id=wi.id
            WHERE x.terminal_state IS NULL AND x.adoption_state IS NULL
            AND wi.status NOT IN ('done','cancelled')
            AND CASE WHEN wi.campaign_id IS NULL THEN x.origin_directory=?1
                ELSE EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?1) END
    ) SELECT id FROM candidates
    UNION SELECT wi.parent_id FROM candidates c CROSS JOIN work_items wi ON wi.id=c.id
        WHERE wi.campaign_role GLOB 's[0-9]*' AND wi.parent_id IS NOT NULL";

#[test]
fn board_summary_subscriptions_are_directory_bounded_and_keep_unsettled_parents() {
    let dir = ScratchDir::new("board-summary-subscriptions");
    let store = open_migrated_for_tests(&dev_descriptor(
        "board-summary-subscriptions",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.with_conn(|conn| {
        for (id,path) in [("owned",Some("/local")),("foreign",Some("/other"))] {
            conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,round,phase_epoch,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES(?1,'spec','primary',?2,'{}','{}','dispatch',0,0,1,1,'/fixture','fixture-project',0)",params![id,path])?;
        }
        for (id,status,parent,campaign,role,origin) in [
            ("standalone","in_progress",None,None,None,Some("/local")),
            ("undisplayed","open",None,None,None,Some("/other")),
            ("slice","in_progress",Some("parent"),Some("owned"),Some("s1"),Some("/other")),
            ("verifier","open",Some("absent-parent"),Some("owned"),Some("s1v"),Some("/other")),
            ("foreign-slice","open",Some("foreign-parent"),Some("foreign"),Some("s1"),Some("/local")),
            ("missing-campaign","open",None,Some("missing-consult"),Some("s1"),None),
            ("null-origin","open",None,None,None,None),
            ("terminal","done",None,None,None,Some("/local")),
            ("adopted","open",None,None,None,Some("/local")),
            ("settled","open",None,None,None,Some("/local")),
        ] {
            conn.execute("INSERT INTO work_items(id,type,title,status,parent_id,campaign_id,campaign_role,origin_directory,created_at,updated_at) VALUES(?1,'task',?1,?2,?3,?4,?5,?6,1,1)",params![id,status,parent,campaign,role,origin])?;
        }
        conn.execute("UPDATE work_items SET claimed_by='head-session',claimed_at=1 WHERE id='standalone'",[])?;
        for (id,origin,terminal,adoption) in [
            ("undisplayed",Some("/local"),None,None),
            ("verifier",Some("/other"),None,None),
            ("foreign-slice",Some("/local"),None,None),
            ("missing-campaign",Some("/local"),None,None),
            ("null-origin",None,None,None),
            ("terminal",Some("/local"),Some("settled"),None),
            ("adopted",Some("/local"),None,Some("superseded_by_adoption")),
            ("settled",Some("/local"),Some("settled"),None),
        ] {
            conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,origin_directory,terminal_state,adoption_state,created_at) VALUES(?1,?1,'bg-'||?1,?2,?3,?4,1)",params![id,origin,terminal,adoption])?;
        }
        let ids = |path: Option<&str>| -> rusqlite::Result<Vec<String>> {
            let query = |sql| -> rusqlite::Result<Vec<String>> {
                conn.prepare(sql)?.query_map([path],|r|r.get(0))?.collect()
            };
            let current = query(BOARD_SUMMARY_WORK_SQL)?;
            assert_eq!(current, query(PREVIOUS_BOARD_SUMMARY_WORK_SQL)?, "summary ids for {path:?}");
            Ok(current)
        };
        assert_eq!(ids(None)?,Vec::<String>::new(),"NULL must not match unattributed work");
        assert_eq!(ids(Some("/missing"))?,Vec::<String>::new());
        assert_eq!(ids(Some("/local"))?,["absent-parent","parent","slice","standalone","undisplayed","verifier"]);
        assert_eq!(ids(Some("/other"))?,["foreign-parent","foreign-slice"]);

        conn.execute("UPDATE work_items SET parent_id='new-parent' WHERE id='slice'",[])?;
        assert_eq!(ids(Some("/local"))?,["absent-parent","new-parent","slice","standalone","undisplayed","verifier"],"parent subscriptions follow candidate ids even when the parent is absent");
        conn.execute("UPDATE consult SET caller_directory='/local' WHERE consult_id='foreign'",[])?;
        assert_eq!(ids(Some("/local"))?,["absent-parent","foreign-parent","foreign-slice","new-parent","slice","standalone","undisplayed","verifier"],"campaign ownership, not execution origin, determines the board");

        let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {BOARD_SUMMARY_WORK_SQL}"))?
            .query_map(["/local"],|r|r.get::<_,String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(!plan.iter().any(|p|p.starts_with("SCAN x") || p.starts_with("SCAN wi")),"execution and work history must use keyed searches: {plan:#?}");
        assert!(plan.iter().any(|p|p.contains("SEARCH wi USING INDEX sqlite_autoindex_work_items_1 (id=?)")),"candidate expansion must look up work by primary key: {plan:#?}");
        Ok(())
    }).unwrap();
}
