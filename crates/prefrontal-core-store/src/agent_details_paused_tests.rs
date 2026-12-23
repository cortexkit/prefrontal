use super::*;
use rusqlite::types::{Null, Value};
use std::collections::BTreeSet;

// The original candidate query, before the open-pause index and join-order hints.
const OWNER_FIRST_CANDIDATES: &str = "WITH owners(agent_id) AS (SELECT value FROM json_each(?1) WHERE ?7 IS NOT NULL),
item_ids AS (
  SELECT x.work_item_id AS id,o.agent_id FROM manager_task_pause p
  JOIN work_item_executions x ON x.background_task_id=p.background_task_id
  JOIN work_owner o ON o.kind='item' AND o.id=x.work_item_id
  WHERE p.resumed_at IS NULL AND EXISTS (SELECT 1 FROM manager_task t
     WHERE t.background_task_id=p.background_task_id AND t.finalized_at IS NULL) AND o.agent_id IN (SELECT agent_id FROM owners)
    AND x.id=(SELECT nx.id FROM work_item_executions nx WHERE nx.work_item_id=x.work_item_id
      ORDER BY nx.created_at DESC,nx.id DESC LIMIT 1)
), task_ids AS (
  SELECT p.background_task_id,o.agent_id FROM manager_task_pause p
  JOIN work_owner o ON o.kind='task' AND o.id=p.background_task_id
  WHERE p.resumed_at IS NULL AND EXISTS (SELECT 1 FROM manager_task t
     WHERE t.background_task_id=p.background_task_id AND t.finalized_at IS NULL) AND o.agent_id IN (SELECT agent_id FROM owners)
), consult_ids AS (
  SELECT p.consult_id,o.agent_id FROM consult_pause p
  JOIN work_owner o ON o.kind='consult' AND o.id=p.consult_id
  WHERE p.resumed_at IS NULL AND o.agent_id IN (SELECT agent_id FROM owners)
),
sidekick_ids(request_id,agent_id) AS (SELECT NULL,NULL WHERE 0),
v2_ids(id,agent_id) AS (SELECT NULL,NULL WHERE 0)
";

fn seed_pauses(c: &Connection) -> rusqlite::Result<()> {
    // Cover every worker lifecycle state, attached and detached work, all
    // pause states, and both the owner's and another agent's pauses.
    for (i, state) in [
        "pending",
        "starting",
        "running",
        "completing",
        "detached_pending",
        "detached_running",
        "completed",
        "error",
        "cancelled",
        "interrupt",
    ]
    .into_iter()
    .enumerate()
    {
        let status = [
            "open",
            "in_progress",
            "blocked",
            "done",
            "cancelled",
            "settled",
        ][i % 6];
        let item_kind = ["task", "decision", "epic"][i / 3 % 3];
        for (pause, resumed_at, finalized_at) in [
            ("open", None, None),
            ("resumed", Some(900), None),
            ("finalized", None, Some(900)),
            ("absent", None, None),
        ] {
            for source in ["item", "task"] {
                let id = format!("{source}-{state}-{pause}");
                let owner = if i == 9 { "head-b" } else { "head-a" };
                c.execute("INSERT INTO manager_task(background_task_id,parent_session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,finalized_at)
                    VALUES(?1,?2,?1,'opencode',?3,?3,500,500,500,?4)", params![id,owner,state,finalized_at])?;
                if source == "item" {
                    c.execute("INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at)
                        VALUES(?1,?2,?1,?3,?4,500,500)", params![id,item_kind,status,owner])?;
                    c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
                        VALUES(?1,?1,?1,500,'/fixture')", [&id])?;
                }
                if pause != "absent" {
                    c.execute("INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason,resumed_at)
                        VALUES(?1,?2,700,?1,?3)", params![id,owner,resumed_at])?;
                }
            }
        }
    }
    // A pause on an older execution must not pause the item after a relaunch.
    c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
        VALUES('newer-execution','item-running-open','task-running-absent',600,'/fixture')", [])?;
    for (id, kind, phase, role, parent, resumed_at) in [
        (
            "open-verdict",
            "verdict",
            "gather",
            "standalone",
            None,
            None,
        ),
        (
            "resumed-verdict",
            "verdict",
            "done",
            "standalone",
            None,
            Some(900),
        ),
        (
            "open-legacy-campaign",
            "campaign",
            "plan",
            "standalone",
            None,
            None,
        ),
        ("open-spec", "spec", "dispatch", "standalone", None, None),
        (
            "resumed-spec",
            "spec",
            "failed",
            "standalone",
            None,
            Some(900),
        ),
        (
            "verdict-parent",
            "verdict",
            "classify",
            "standalone",
            None,
            Some(900),
        ),
        (
            "verdict-child",
            "verdict",
            "gather",
            "partition_child",
            Some("verdict-parent"),
            None,
        ),
    ] {
        if parent.is_some() {
            c.execute_batch(
                "INSERT INTO partition_planning_decision VALUES('verdict-parent','promoted','{}',printf('%064d',0),400);
                 INSERT INTO consult_partition(parent_consult_id,partition_id,generation,fence_json,fence_digest,estimated_input_tokens,what_changed_json,splitter_basis,graph_coverage_basis_points,plan_digest,created_at)
                 VALUES('verdict-parent',1,0,'{}',printf('%064d',0),0,'{}','path_family_fallback',0,printf('%064d',0),400);
                 UPDATE consult SET consult_role='partition_parent',phase='plan',phase_epoch=1 WHERE consult_id='verdict-parent';"
            )?;
        }
        c.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,consult_role,parent_consult_id,partition_id,partition_generation,caller_origin_dir,caller_project_id,caller_project_id_provisional)
            VALUES(?1,?2,'primary','head-a','/fixture','{}','{}',?3,400,400,?4,?5,
                CASE WHEN ?5 IS NOT NULL THEN 1 END,CASE WHEN ?5 IS NOT NULL THEN 0 END,'/fixture','project_fixture',0)", params![id,kind,phase,role,parent])?;
        c.execute(
            "INSERT INTO consult_pause(pause_id,consult_id,paused_by,paused_at,reason,resumed_at)
            VALUES(?1,?1,'head-a',700,?1,?2)",
            params![id, resumed_at],
        )?;
    }
    Ok(())
}

#[test]
fn pause_first_page_and_counts_match_owner_first_queries() {
    let dir = crate::ScratchDir::new("agent-details-pause-equivalence");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "agent-details-pause-equivalence",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    crate::agent_details_fixtures::seed(&store).unwrap();
    store.with_board_write_for_test(seed_pauses).unwrap();

    let old_page = [
        OWNER_FIRST_CANDIDATES,
        include_str!("agent_details_owned_work.sql"),
        include_str!("agent_details_paused_page.sql"),
    ]
    .concat();
    let old_counts = [
        OWNER_FIRST_CANDIDATES,
        include_str!("agent_details_work_states.sql"),
        include_str!("agent_details_paused_counts.sql"),
    ]
    .concat();
    store
        .with_read(|c| {
            for agent in ["agent_aaaaaaaa", "agent_bbbbbbbb", "agent_missing"] {
                let agents = serde_json::to_string(&[agent]).unwrap();
                let page = |sql: &str, limit, kinds| {
                    let mut stmt = c.prepare(sql)?;
                    let columns = stmt.column_count();
                    let rows = stmt.query_map(
                        params![agents, Null, Null, Null, limit, kinds, "running"],
                        |r| {
                            (0..columns)
                                .map(|i| r.get::<_, Value>(i))
                                .collect::<rusqlite::Result<Vec<_>>>()
                        },
                    )?;
                    rows.collect::<rusqlite::Result<Vec<_>>>()
                };
                for kinds in [
                    None,
                    Some(r#"["mason"]"#),
                    Some(r#"["sidekick"]"#),
                    Some(r#"["consult"]"#),
                    Some(r#"["spec_campaign"]"#),
                    Some("[]"),
                ] {
                    for limit in [1_i64, 100] {
                        assert_eq!(
                            page(PAUSED_PAGE_SQL, limit, kinds)?,
                            page(&old_page, limit, kinds)?,
                            "{agent} {kinds:?} {limit}"
                        );
                    }
                }
                let counts = |sql: &str| {
                    let mut stmt = c.prepare(sql)?;
                    let mut rows = stmt
                        .query_map(
                            params![agents, Null, Null, Null, Null, Null, "active"],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
                        )?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    rows.sort_unstable();
                    Ok::<_, rusqlite::Error>(rows)
                };
                assert_eq!(counts(PAUSED_COUNTS_SQL)?, counts(&old_counts)?, "{agent}");
                if agent == "agent_aaaaaaaa" {
                    let rows = page(&old_page, 100, None)?;
                    let kind = |kind: &str| Value::Text(kind.into());
                    // The control must actually see all four page kinds.
                    let kinds = rows
                        .iter()
                        .map(|r| match &r[0] {
                            Value::Text(s) => s.as_str(),
                            unexpected => panic!("unexpected kind {unexpected:?}"),
                        })
                        .collect::<BTreeSet<_>>();
                    assert_eq!(
                        kinds,
                        BTreeSet::from(["mason", "sidekick", "consult", "spec_campaign"])
                    );
                    assert!(!rows.iter().any(
                        |r| r[1] == kind("item-running-open") || r[1] == kind("verdict-child")
                    ));
                }
            }
            Ok(())
        })
        .unwrap();
}
