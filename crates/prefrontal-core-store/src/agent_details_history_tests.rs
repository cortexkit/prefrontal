use super::*;

const AGENT: &str = "agent_details_history";
const LIMIT: i64 = 21;

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("agent-details-history");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "agent-details-history",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let wide = "details fixture ".repeat(1600);
    let prompt = serde_json::json!({"prompt": wide}).to_string();
    store.with_board_write_for_test(|c| {
        for i in 0..200 {
            let (item, task, sidekick) = (format!("wi_{i:03}"), format!("bg_{i:03}"), format!("sk_{i:03}"));
            c.execute(
                "INSERT INTO work_items(id,type,title,description,status,created_by,created_at,updated_at,campaign_id,campaign_role)
                 VALUES(?1,'task',?1,?2,'open','fixture',?3,?3,'ct_000','s'||?3)",
                params![item, wide, i],
            )?;
            c.execute(
                "INSERT INTO manager_task(background_task_id,parent_session_id,prompt,task_state,status_snapshot,time_created,time_updated)
                 VALUES(?1,'fixture',?2,'running','running',?3,?3)",
                params![task, wide, i],
            )?;
            c.execute(
                "INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('item',?1,?3,?4),('task',?2,?3,?4)",
                params![item, task, AGENT, i],
            )?;
            c.execute(
                "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms,request)
                 VALUES(?1,?2,?1,'running',?3,?4)",
                params![sidekick, AGENT, i, wide],
            )?;
        }
        for i in 0..50 {
            let consult = format!("ct_{i:03}");
            let kind = if i % 2 == 0 { "verdict" } else { "spec" };
            c.execute(
                "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,phase_epoch,round,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
                 VALUES(?1,?2,'primary','fixture','/fixture',?3,'{}','fanout',0,-1,?4,?4,'/fixture','project_fixture',0)",
                params![consult, kind, prompt, i * 4],
            )?;
            c.execute("INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('consult',?1,?2,?3)", params![consult,AGENT,i*4])?;
        }
        Ok(())
    }).unwrap();
    (dir, store)
}

#[test]
fn history_hydrates_only_the_selected_page() {
    let (_dir, store) = fixture();
    let page = store
        .agent_details_work_filtered(AGENT, None, None, LIMIT as usize)
        .unwrap();
    assert_eq!(page.len(), LIMIT as usize);
    let last = page.last().unwrap();
    assert_eq!(
        (last.sort_at, last.kind.as_str(), last.id.as_str()),
        (193, "sidekick", "bg_193")
    );
    let next = store
        .agent_details_work_filtered(
            AGENT,
            None,
            Some((last.sort_at, &last.kind, &last.id)),
            LIMIT as usize,
        )
        .unwrap();
    assert_eq!(next[0].id, "wi_193");
    let hydrated: i64 = store
        .with_read(|c| {
            // Count the display rows, not the rows left by the outer SELECT.
            let sql = HISTORY_PAGE_SQL
                .strip_suffix(include_str!("agent_details_work_page.sql"))
                .unwrap();
            c.query_row(
                &format!("{sql} SELECT count(*) FROM work"),
                params![
                    serde_json::json!([AGENT]).to_string(),
                    None::<i64>,
                    None::<&str>,
                    None::<&str>,
                    LIMIT,
                    None::<&str>
                ],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(hydrated, LIMIT);
}
