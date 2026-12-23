use super::*;
use prefrontal_core_module::manager_runtime::sidekick_tool::{
    SidekickCall, SidekickEngine, SidekickToolReply,
};
use prefrontal_core_module::sidekick::lanes::{LaneReport, LeadOutcome, TaskResult};
use std::time::Duration;
use tokio::sync::Notify;

const ANSWER: &str = "A recovered sidekick answer.";

struct Reader(Option<Arc<Notify>>);

#[async_trait::async_trait]
impl SidekickEngine for Reader {
    async fn run(&self, _: SidekickCall) -> LeadOutcome {
        if let Some(release) = &self.0 {
            release.notified().await;
        }
        LeadOutcome::Completed {
            text: ANSWER.into(),
            report: LaneReport {
                full_map_answer: None,
                lanes: vec![TaskResult::answered(ANSWER)],
            },
        }
    }
}

async fn lose_sidekick_reply(f: &Fixture, title: &str, release: Option<Arc<Notify>>) {
    let args = json!({
        "background": release.is_some(), "title": title, "tasks": [{"explore": "Read a note"}]
    });
    let call = crate::ToolCallEnvelope {
        name: "sidekick".into(),
        arguments: args.clone(),
        ..Default::default()
    };
    let caller = crate::sidekick_route::sidekick_tool_caller(&f.head, &call, &f.state).unwrap();
    let reply = f
        .state
        .manager
        .serve_sidekick_tool_with(
            Arc::new(Reader(release)),
            Duration::from_secs(30),
            args,
            caller,
            std::future::pending(),
        )
        .await;
    assert!(
        matches!(
            reply,
            SidekickToolReply::Pending { .. } | SidekickToolReply::Completed(_)
        ),
        "{reply:?}"
    );
    // Transport lost the successful reply; recovery starts with the title alone.
    drop(reply);
}

async fn list_history(f: &Fixture, now: i64) -> ProgramReply {
    crate::work_tool_runtime::execute(
        &f.state,
        &f.head,
        &json!({"action":"list","all":true}),
        "list-history",
        now,
    )
    .await
    .unwrap()
}

fn agent(f: &Fixture) -> &str {
    f.head
        .scope
        .as_ref()
        .unwrap()
        .attributes
        .agent_id
        .as_deref()
        .unwrap()
}

#[tokio::test]
async fn work_list_finds_lost_foreground_sidekick_reply_by_title_and_answer_path() {
    let f = Fixture::new().await;
    let title = "Foreground reply lost";
    lose_sidekick_reply(&f, title, None).await;
    let now = now_ms() as i64;
    let store = &f.state.store;
    for (id, owner, title, started) in [
        (
            "sk_00000000000000000000000000000001",
            "other-agent",
            "Other head",
            now,
        ),
        (
            "sk_worker_00000000-0000-4000-8000-000000000002",
            agent(&f),
            "Head's worker",
            now,
        ),
        (
            "sk_00000000000000000000000000000003",
            agent(&f),
            "Old sidekick",
            now - 86_400_001,
        ),
    ] {
        store
            .record_agent_sidekick_request(id, owner, title, Some(title), "[]", started)
            .unwrap();
    }
    for args in [
        json!({"action":"list"}),
        json!({"action":"list","all":false}),
    ] {
        let listed = crate::work_tool_runtime::execute_program(
            &f.state,
            &f.head,
            &args,
            "list-open",
            now,
            None,
            None,
        )
        .await
        .unwrap();
        assert!(listed.structured.unwrap().get("recentSidekicks").is_none());
        assert!(!listed.text.contains(title), "{}", listed.text);
    }
    let listed = crate::work_tool_runtime::execute_program(
        &f.state,
        &f.head,
        &json!({"action":"list","all":true}),
        "list-history",
        now,
        None,
        None,
    )
    .await
    .unwrap();
    let structured = listed.structured.unwrap();
    assert_eq!(structured["filters"]["all"], true);
    let rows = structured["recentSidekicks"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{}", listed.text);
    let row = &rows[0];
    assert_eq!(row["title"], title);
    assert_eq!(row["state"], "done");
    assert!(row.get("handle").is_none());
    let path = row["answerPath"]
        .as_str()
        .expect("lost foreground reply must have a saved answer");
    assert!(
        path.starts_with(".cortexkit/sidekick-answers/sk_"),
        "{path}"
    );
    let checkout = crate::sidekick_route::head_answer_checkout(&f.head, store).unwrap();
    assert_eq!(
        std::fs::read_to_string(checkout.join(path)).unwrap(),
        ANSWER
    );
    assert!(
        listed
            .text
            .lines()
            .any(|line| line.contains(title) && line.contains(path)),
        "{}",
        listed.text
    );

    let mut other_route = f.head.clone();
    other_route.session = "other-session".into();
    let other = crate::work_tool_runtime::execute(
        &f.state,
        &other_route,
        &json!({"action":"list","all":true}),
        "other",
        now,
    )
    .await
    .unwrap();
    assert!(!other.text.contains(title), "{}", other.text);
}

#[tokio::test]
async fn work_list_finds_lost_background_sidekick_handle_for_show_and_wait() {
    let f = Fixture::new().await;
    let title = "Background reply lost";
    let release = Arc::new(Notify::new());
    lose_sidekick_reply(&f, title, Some(release.clone())).await;
    let listed = list_history(&f, now_ms() as i64).await;
    let structured = listed.structured.unwrap();
    let row = &structured["recentSidekicks"]["rows"][0];
    assert_eq!(row["title"], title);
    assert_eq!(row["state"], "running");
    let handle = row["handle"]
        .as_str()
        .expect("lost background reply must have a handle");
    assert!(
        listed
            .text
            .lines()
            .any(|line| line.contains(title) && line.contains(handle)),
        "{}",
        listed.text
    );
    let running = direct_work(&f, json!({"action":"show","id":handle}), "show-running").await;
    assert!(running.contains("SIDEKICK still running"), "{running}");

    release.notify_one();
    let waited = direct_work(
        &f,
        json!({"action":"wait","id":handle,"timeout_ms":5000}),
        "wait",
    )
    .await;
    assert!(waited.contains("SIDEKICK COMPLETED"), "{waited}");
    let shown = direct_work(&f, json!({"action":"show","id":handle}), "show-done").await;
    assert!(shown.contains(ANSWER), "{shown}");
}

#[tokio::test]
async fn work_list_caps_sidekicks_with_newest_starts_first() {
    let f = Fixture::new().await;
    let now = 1_767_225_600_000; // 2026-01-01T00:00:00Z
    let store = &f.state.store;
    for index in 0..23 {
        let id = format!("sk_{index:032x}");
        let title = format!("Sidekick number {index:02}");
        let started = now - (22 - index) * 1_000;
        store
            .record_agent_sidekick_request(&id, agent(&f), &title, None, "[]", started)
            .unwrap();
        store
            .finish_agent_sidekick_work(&id, "failed", started)
            .unwrap();
    }
    let listed = list_history(&f, now).await;
    let structured = listed.structured.unwrap();
    let section = &structured["recentSidekicks"];
    assert_eq!(section["hasMore"], true);
    let rows = section["rows"].as_array().unwrap();
    let titles = rows
        .iter()
        .map(|row| row["title"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        titles,
        (3..=22)
            .rev()
            .map(|index| format!("Sidekick number {index:02}"))
            .collect::<Vec<_>>()
    );
    assert_eq!(rows[0]["startedAt"], now);
    assert_eq!(rows[0]["state"], "failed");
    assert!(
        listed
            .text
            .lines()
            .any(|line| line.contains("2026-01-01T00:00:00Z")
                && line.contains("Sidekick number 22")
                && line.contains("failed")
                && line.contains("no answer recorded")),
        "{}",
        listed.text
    );
    assert!(
        listed
            .text
            .lines()
            .any(|line| line.contains("Older requests from the last 24 hours")),
        "{}",
        listed.text
    );
}
