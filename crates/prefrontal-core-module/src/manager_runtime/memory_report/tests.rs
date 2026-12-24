use std::sync::Arc;

use prefrontal_core::rooms::store::RoomStore;
use prefrontal_core::rooms::types::{CreateRoomInput, RoomIdentity, RoomKind};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde_json::{json, Value};

use crate::harness_attach::SessionProjection;
use crate::harness_display::{DisplayChunk, DisplayPartType};
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::ManagerRuntime;

fn row<'a>(reply: &'a Value, name: &str) -> &'a Value {
    reply["held"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .unwrap_or_else(|| panic!("no row {name} in {reply:#}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reply_covers_the_process_sqlite_and_what_is_held() {
    let runtime = runtime();
    let empty = runtime.memory_report().await.unwrap();
    assert_eq!(row(&empty, "wake.probe_failures")["entries"], 0);
    assert!(empty["process"]["resident"].as_u64().unwrap() > 0);
    assert!(empty["sqlite"]["connections_total"].as_u64().unwrap() > 0);
    let connections = empty["sqlite"]["connections"].as_array().unwrap();
    assert!(empty["sqlite"].get("total").is_none());
    assert_eq!(
        empty["sqlite"]["busy_connections"],
        connections.iter().filter(|row| row["busy"] == true).count()
    );
    assert!(connections
        .iter()
        .any(|row| row["role"] == "writer" && row["busy"] == false && row["schema"].is_u64()));

    runtime
        .broca_model_content_persisted_at
        .lock()
        .unwrap()
        .extend((0..200).map(|task| (format!("task-{task:0>40}"), task)));
    let filled = runtime.memory_report().await.unwrap();
    let writes = row(&filled, "work.model_content_writes");
    assert_eq!(writes["entries"], 200);
    assert!(writes["bytes"].as_u64().unwrap() > 200 * 45, "{writes}");
    let sizes: Vec<u64> = filled["held"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["bytes"].as_u64().unwrap_or(0))
        .collect();
    assert!(
        sizes.is_sorted_by(|a, b| a >= b),
        "largest first: {sizes:?}"
    );
    if cfg!(any(target_os = "macos", target_env = "gnu")) {
        let used = filled["process"]["heap_in_use"].as_i64().unwrap();
        let held = sizes.iter().sum::<u64>() as i64;
        let sqlite = filled["sqlite"]["connections_total"].as_i64().unwrap();
        assert_eq!(filled["unexplained"], used - held - sqlite);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lock_in_use_makes_its_row_busy_and_not_the_reply_late() {
    let runtime = runtime();
    let steps = Arc::clone(&runtime.broca_run_steps);
    let (locked, wait) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let _steps = steps.lock().unwrap();
        locked.send(()).unwrap();
        let _ = released.recv();
    });
    wait.recv().unwrap();
    let reply = runtime.memory_report().await.unwrap();
    release.send(()).unwrap();
    holder.join().unwrap();
    assert_eq!(
        *row(&reply, "work.run_steps"),
        json!({"name": "work.run_steps", "busy": true})
    );
    assert!(row(&reply, "work.model_content_writes")["bytes"].is_u64());
}

/// One Fonso's plan: its text, its tools with their schemas and its routes, about
/// 120 KB of JSON. `head` makes the content differ, as projects do.
fn plan(head: usize) -> Value {
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../agent_configuration/plan/tests/fixtures/protected-head-plans/builtin-swe-head.json"
    ))
    .unwrap();
    let text = plan["system_text"].as_str().unwrap().to_owned();
    plan["system_text"] = json!(format!("{text}\nYou work on project {head}."));
    plan
}

/// Print how much the allocator's heap in use and the report's estimates grew
/// while one part of the store and runtime was filled. If the heap grew much more,
/// that part keeps something in memory for which the report has no row.
fn measured(runtime: &ManagerRuntime, part: &str, fill: impl FnOnce()) {
    let sizes = || {
        let reply = runtime.memory_report_blocking();
        let used = reply["process"]["heap_in_use"].as_i64().unwrap_or(0);
        (used, used - reply["unexplained"].as_i64().unwrap_or(0))
    };
    let before = sizes();
    fill();
    let after = sizes();
    println!(
        "{part}: the heap grew by {}, the estimates by {}",
        after.0 - before.0,
        after.1 - before.1
    );
}

fn fill_plans(runtime: &ManagerRuntime, heads: usize) {
    let store = &runtime.store;
    let cache = crate::fetch_plan::production::shared_cache();
    for head in 0..heads {
        let agent = format!("agent_{head:08}");
        let session = format!("ses_head_{head}");
        let plan = plan(head);
        store
            .seed_board_boot_agent_for_tests(&agent, &session, AgentRole::Head)
            .unwrap();
        let binding = RunnerHeadBinding {
            agent_id: agent.clone(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode".into(),
            native_session: session.clone(),
            project_root: format!("/projects/{head}"),
            model: json!({"provider": "p", "model": "m"}),
            plan: plan["plan"].clone(),
            plan_identity: format!("plan-{head}"),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store.record_runner_head_plan(&binding, 1).unwrap();

        crate::rich_ui_carrier::remember_sent_plan(&format!("scope-{head}"), &plan["plan"]);
        let mut tools: Vec<Value> = plan["tool_definitions"]
            .as_object()
            .unwrap()
            .values()
            .cloned()
            .collect();
        tools.push(json!({"name": "project", "description": plan["system_text"]}));
        cache.store_for_test("aft", &format!("/projects/{head}"), tools);
    }
}

fn fill_projections(runtime: &ManagerRuntime, heads: usize) {
    for head in 0..heads {
        let session = format!("ses_head_{head}");
        let projection = Arc::new(SessionProjection::new(256).unwrap());
        for message in 0..300 {
            projection.observe_display(DisplayChunk {
                session_id: session.clone(),
                message_id: format!("msg_{message}"),
                chunk: "Reading the next file of the project. ".repeat(4),
                part_type: DisplayPartType::Text,
            });
        }
        runtime.harness_sessions.lock().unwrap().insert(
            session.clone(),
            crate::attachments::PinnedHarnessSession {
                projection: Some(projection),
            },
        );
    }
}

fn fill_rooms(runtime: &ManagerRuntime, heads: usize) {
    let store = &runtime.store;
    for head in 0..heads {
        let agent = format!("agent_{head:08}");
        let session = format!("ses_head_{head}");
        let mut input = CreateRoomInput::meeting("Project room", vec![]);
        input.room_id = Some(format!("rm_{head}"));
        input.mode = RoomKind::Channel;
        input.now = Some(1_800_000_000_000);
        let owner = RoomIdentity::new("opencode", &session);
        store.create_room_with_events(&owner, &input).unwrap();
        store.get_room(&format!("rm_{head}")).unwrap().unwrap();
        for block in 0..30 {
            let post = json!({
                "lane": "status", "kind": "status", "blockId": format!("block-{block}"),
                "sendId": format!("send-{head}-{block}"),
                "props": {"text": "The build passed and the review is open. ".repeat(3)},
            });
            store
                .board_owner_post(&owner, &serde_json::from_value(post).unwrap())
                .unwrap();
        }
        store
            .board_agent_state(&agent, &serde_json::from_value(json!({})).unwrap())
            .unwrap();
    }
}

fn fill_workers(runtime: &ManagerRuntime, workers: usize) {
    let store = &runtime.store;
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    for worker in 0..workers {
        let send = |send: usize| {
            json!({
                "send_id": format!("send-{send}"),
                "request": {"send_id": format!("send-{send}"), "text": "Fix the parser. ".repeat(1200)},
                "project_root": "/projects/0",
            })
        };
        let sends: serde_json::Map<String, Value> =
            (0..6).map(|id| (format!("send-{id}"), send(id))).collect();
        let run = json!({
            "active_run_id": "run",
            "latest_run_id": "run",
            "send_requests": sends,
            "run_sends": {"run": send(5)},
            "last_send": send(5),
        });
        conn.execute(
            "INSERT INTO manager_task(background_task_id,parent_session_id,session_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,substrate_run_json)
             VALUES(?1,'ses_head_0',?2,?1,'broca','running','running',1,1,1,?3)",
            rusqlite::params![format!("bg_{worker}"), format!("ses_worker_{worker}"), run.to_string()],
        )
        .unwrap();
        let reading = runtime
            .work
            .worker_reads
            .by_id(store, &format!("bg_{worker}"))
            .unwrap()
            .unwrap();
        assert_eq!(reading.state.send_requests.len(), 6);
    }
}

/// The estimates are only useful if they add up to about what the allocator
/// counts, so this fills a store and a runtime the way a busy day does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_runtime_explains_most_of_its_heap() {
    let runtime = runtime();
    let before = runtime.memory_report().await.unwrap();
    let filling = Arc::clone(&runtime);
    tokio::task::spawn_blocking(move || {
        let runtime = &*filling;
        measured(runtime, "40 plans", || fill_plans(runtime, 40));
        measured(runtime, "40 live displays", || {
            fill_projections(runtime, 40)
        });
        measured(runtime, "40 rooms and boards", || fill_rooms(runtime, 40));
        measured(runtime, "60 workers", || fill_workers(runtime, 60));
    })
    .await
    .unwrap();
    let started = std::time::Instant::now();
    let after = runtime.memory_report().await.unwrap();
    let took = started.elapsed();
    println!("before the fill:\n{before:#}\nafter the fill, in {took:?}:\n{after:#}");

    let describe: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/role_describe.llm_runner.5262544.json"
    ))
    .unwrap();
    for (what, value) in [("plan", plan(0)), ("runner's describe reply", describe)] {
        println!(
            "one {what}: {} bytes of JSON, {} as a tree",
            value.to_string().len(),
            prefrontal_core::held_memory::serialized_bytes(&value)
        );
    }

    for (name, entries) in [
        ("plan.manifests", 40),
        ("plan.sent_tools", 40),
        ("work.worker_reads", 60),
        ("work.worker_run_states", 60),
        ("store.room_snapshots", 40),
        ("store.agent_boards", 40),
    ] {
        assert_eq!(row(&after, name)["entries"], entries, "{name}");
    }
    assert!(took < std::time::Duration::from_secs(5), "{took:?}");
    let Some(used) = after["process"]["heap_in_use"].as_i64() else {
        return;
    };
    let unexplained = after["unexplained"].as_i64().unwrap();
    assert!(
        unexplained.abs() * 4 < used,
        "{unexplained} of {used} bytes are unexplained"
    );
}
