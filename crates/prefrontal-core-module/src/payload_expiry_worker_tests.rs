use prefrontal_base::core_config::applied::fixtures::publish_process_project;
use prefrontal_core::{manager::ManagerTaskStore, work_graph::WorkGraphStore};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;

use super::*;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const NOW: i64 = 400 * DAY_MS;

#[tokio::test]
async fn each_project_keeps_the_texts_as_long_as_its_chats() {
    let scratch = ScratchDir::new("payload-expiry-projects");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "payload-expiry-projects",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let folder = |name: &str| {
        let path = scratch.join(name);
        std::fs::create_dir_all(&path).unwrap();
        path.to_string_lossy().into_owned()
    };
    let (default, week, year) = (folder("default"), folder("week"), folder("year"));
    let unknown = folder("unknown");
    for (root, settings) in [
        (&default, json!({})),
        (&week, json!({"session_retention": {"masons": 7}})),
        (&year, json!({"session_retention": {"masons": 365}})),
    ] {
        publish_process_project(Path::new(root), settings);
    }
    let insert = |id: &str, root: &str, days_ago: i64| {
        let ended = NOW - days_ago * DAY_MS;
        // The checkout is gone, so only its repository leads to the settings.
        let worktree = json!({"path": format!("{root}/gone"), "repoRoot": root});
        store
            .with_board_write_for_test(|c| {
                c.execute_batch(&format!(
                    "INSERT INTO manager_task(background_task_id,session_id,parent_directory,worktree_json,
                        worktree_reclaimed_at,task_state,status_snapshot,recovery_state,time_created,time_updated,
                        completed_at,finalized_at,initial_prompt_json)
                     VALUES('{id}','{id}','/elsewhere','{worktree}',1,'completed','completed','terminal',1,{ended},
                        {ended},{ended},'{{}}')"
                ))
            })
            .unwrap();
    };
    insert("bg_default_30", &default, 30);
    insert("bg_default_29", &default, 29);
    insert("bg_week_7", &week, 7);
    insert("bg_week_6", &week, 6);
    insert("bg_year_364", &year, 364);
    insert("bg_unknown_399", &unknown, 399);

    let insert_item = |id: &str, root: &str, days_ago: i64| {
        let closed = NOW - days_ago * DAY_MS;
        store
            .with_board_write_for_test(|c| {
                c.execute_batch(&format!(
                    "INSERT INTO work_items(id,type,title,description,status,created_at,updated_at,
                        completed_at,run_defaults_json,origin_directory)
                     VALUES('{id}','task','Fix the','Fix the lamp in the hall now. Then more.','cancelled',1,
                        {closed},{closed},'{{\"root\":\"{root}\"}}','/elsewhere')"
                ))
            })
            .unwrap();
    };
    insert_item("wi_default_30", &default, 30);
    insert_item("wi_default_29", &default, 29);
    insert_item("wi_week_7", &week, 7);
    insert_item("wi_week_6", &week, 6);
    insert_item("wi_unknown_399", &unknown, 399);

    let mut lap = Lap::default();
    assert_eq!(
        step(&store, &mut lap, NOW).await.unwrap(),
        Step::NotReady,
        "no search without its index"
    );
    store.prepare_deferred_migration_indexes().unwrap();
    let mut deleted = 0;
    loop {
        match step(&store, &mut lap, NOW).await.unwrap() {
            Step::Deleted(tasks) => deleted += tasks,
            Step::CheckedAttempts => {}
            Step::LapDone => break,
            Step::NotReady => panic!("the index is built"),
        }
    }
    assert_eq!(deleted, 4, "two tasks and two items");
    for (id, gone) in [
        ("wi_default_30", true),
        ("wi_default_29", false),
        ("wi_week_7", true),
        ("wi_week_6", false),
        ("wi_unknown_399", false),
    ] {
        let item = store.get_item(id).unwrap().unwrap();
        assert_eq!(item.description.is_none(), gone, "{id}");
        assert_eq!(item.description_deleted_at, gone.then_some(NOW), "{id}");
    }
    for (id, gone) in [
        ("bg_default_30", true),
        ("bg_default_29", false),
        ("bg_week_7", true),
        ("bg_week_6", false),
        ("bg_year_364", false),
        // Its project's settings never arrived.
        ("bg_unknown_399", false),
    ] {
        let task = store.get_task(id).unwrap().unwrap();
        assert_eq!(task.initial_prompt_json.is_none(), gone, "{id}");
        assert_eq!(task.initial_prompt_deleted_at, gone.then_some(NOW), "{id}");
    }
    let writers = store.writer_access_call_count();
    assert_eq!(step(&store, &mut lap, NOW).await.unwrap(), Step::LapDone);
    assert_eq!(
        store.writer_access_call_count(),
        writers,
        "an idle lap writes nothing"
    );
}
