use super::*;
use rusqlite::params;
use std::collections::VecDeque;

use prefrontal_core_module::inbox::runner_head::RunnerHeadSender;
use prefrontal_core_module::runner_head_status::{
    RunnerHeadCapabilitySource, RunnerHeadStatus, StatusPass,
};
use prefrontal_core_module::status_line::{StatusConnectionId, StatusLineHolder};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use subc_protocol::ErrorBody;

const TTL_MS: u64 = 10 * 60 * 1000;
const ROOT: &str = "/fixture";

pub(super) fn adopt_runner_head(f: &Fixture, harness: &str) {
    f.harness(harness);
    f.store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: HEAD.into(),
                runner_module: "thalamus-harness".into(),
                harness: harness.into(),
                native_session: "session-a".into(),
                project_root: ROOT.into(),
                model: json!({"provider":"anthropic", "id":"claude"}),
                plan: json!({"identity":"plan-a"}),
                plan_identity: "plan-a".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    assert!(f.store.mark_runner_head_adopted(HEAD, "plan-a", 1).unwrap());
}

fn publish(holder: &StatusLineHolder, module: &str, scope: &str, text: &str, now: u64) {
    holder
        .publish_segment(
            &StatusConnectionId::new(module),
            module,
            scope,
            text,
            TTL_MS,
            now,
            None,
            now,
        )
        .unwrap();
}

struct Runner {
    describe: Value,
    requests: Mutex<Vec<(String, Value)>>,
    replies: Mutex<VecDeque<Result<Value, ErrorBody>>>,
}

impl Default for Runner {
    fn default() -> Self {
        Self {
            describe: json!({
                "majors": [{"version": cortexkit_role_llm_runner::PROVIDES,
                    "ops": ["role.describe", "session.baseline", "session.send"], "stability": "stable"}],
                "implementation_version": "test",
                "capabilities": ["delivery_order"],
                "session_capabilities_from": "baseline"
            }),
            requests: Mutex::default(),
            replies: Mutex::default(),
        }
    }
}

#[async_trait::async_trait]
impl RunnerHeadSender for Runner {
    async fn send(&self, agent_id: &str, request: Value) -> Result<Value, ErrorBody> {
        self.requests
            .lock()
            .unwrap()
            .push((agent_id.into(), request));
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Ok(json!({"state":"pending"})))
    }
}

#[async_trait::async_trait]
impl RunnerHeadCapabilitySource for Runner {
    async fn describe(&self, binding: &RunnerHeadBinding) -> Result<Value, ErrorBody> {
        assert_eq!(binding.agent_id, HEAD);
        assert_eq!(binding.runner_module, "thalamus-harness");
        // The sender keeps a binding per head, so it must drop the plan's
        // large members. The fixture's plan names no model.
        assert_eq!(binding.plan, json!({}));
        cortexkit_role_llm_runner::describe::check_describe(&self.describe)
            .expect("the runner fixture must declare a valid role");
        Ok(self.describe.clone())
    }
}

async fn pass(
    status: &mut RunnerHeadStatus,
    f: &Fixture,
    holder: &StatusLineHolder,
    runner: &Runner,
    now: u64,
) -> StatusPass {
    status
        .pass(&f.store, holder, runner, runner, now)
        .await
        .unwrap()
}

#[tokio::test]
async fn broca_plan_notes_status_describe_keeps_tool_result_send_unchanged() {
    use prefrontal_base::broca_plan_notes_samples as notes;

    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    let mut observed = Vec::new();
    for describe in [
        notes::describe_without_plan_notes(),
        notes::result(notes::DESCRIBE),
    ] {
        let runner = Runner {
            describe,
            ..Default::default()
        };
        let outcome = pass(
            &mut RunnerHeadStatus::default(),
            &f,
            &holder,
            &runner,
            1_000,
        )
        .await;
        assert_eq!(outcome.sent, [HEAD]);
        let requests = runner.requests.into_inner().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].1["delivery"], json!(["tool_result"]));
        assert_eq!(requests[0].1["dedupe_key"], "status");
        observed.push(requests);
    }
    assert_eq!(observed[0], observed[1]);
}

#[tokio::test]
async fn broca_turn_system_status_describe_keeps_tool_result_send_unchanged() {
    let before = include_bytes!(
        "../../../../../test-vectors/broca-turn-system-v1/before/role-describe.response.json"
    );
    let after = include_bytes!(
        "../../../../../test-vectors/broca-turn-system-v1/after/role-describe.response.json"
    );
    for bytes in [before.as_slice(), after.as_slice()] {
        let f = Fixture::new();
        adopt_runner_head(&f, "opencode");
        let holder = StatusLineHolder::default();
        let mut status = RunnerHeadStatus::default();
        let mut describe: Value = cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap();
        // These captures predate the canonical op; the synthetic runner serves the 0.8 contract.
        describe["majors"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|major| major["version"] == "llm-runner/v1")
            .unwrap()["ops"]
            .as_array_mut()
            .unwrap()
            .push(json!("session.send_status"));
        let runner = Runner {
            describe,
            ..Default::default()
        };
        publish(&holder, "gh", "global", "GH NI3", 1_000);
        let outcome = pass(&mut status, &f, &holder, &runner, 1_000).await;
        assert_eq!(outcome.sent, [HEAD]);
        assert_eq!(
            *runner.requests.lock().unwrap(),
            vec![(
                HEAD.into(),
                json!({
                    "send_id": format!("runner_head_status:{HEAD}:1000"),
                    "prompt": "[GH NI3]",
                    "delivery": ["tool_result"],
                    "dedupe_key": "status",
                    "model": {"provider":"anthropic", "id":"claude"}
                })
            )]
        );
    }
}

#[tokio::test]
async fn runner_review_token_counts_only_its_launch_owners_waiting_rows() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    for (task, parent) in [
        ("owned-failure", "session-a"),
        ("foreign-failure", "other-session"),
    ] {
        f.conn
            .execute(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
            VALUES (?1,'task',?1,'in_progress',1,100)",
                [task],
            )
            .unwrap();
        f.conn
            .execute(
                "INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,
            task_state,status_snapshot,time_created,time_updated,completed_at)
            VALUES (?1,?2,?3,'error','error',1,100,100)",
                params![task, parent, ROOT],
            )
            .unwrap();
        f.conn.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
            VALUES (?1,?1,?1,1,?2)", params![task,ROOT]).unwrap();
    }
    let page = f
        .store
        .work_list_page(
            prefrontal_core_store::work_list::Query {
                directory: ROOT,
                session: Some("session-a"),
                campaign: None,
                waiting: true,
                blocked: None,
                updated_since: None,
            },
            None,
        )
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(
        page.entries[0].execution_id.as_deref(),
        Some("owned-failure")
    );
    let holder = StatusLineHolder::default();
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 10_000_000)
            .await
            .sent,
        [HEAD]
    );
    assert_eq!(runner.requests.lock().unwrap()[0].1["prompt"], "[WK R1]");
}

#[tokio::test]
async fn a_failed_count_read_defers_the_head_without_ending_the_pass() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    // The flow status counts can't be read.
    f.conn
        .execute_batch("ALTER TABLE wake_fire RENAME TO wake_fire_hidden")
        .unwrap();
    let deferred = pass(&mut status, &f, &holder, &runner, 1_000).await;
    assert!(deferred.sent.is_empty());
    assert!(runner.requests.lock().unwrap().is_empty());
    let retry = deferred
        .retry_at_ms
        .expect("the head's line is retried at the next pacing step");
    f.conn
        .execute_batch("ALTER TABLE wake_fire_hidden RENAME TO wake_fire")
        .unwrap();
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, retry).await.sent,
        [HEAD]
    );
}

#[tokio::test]
async fn closed_runner_status_gates_skip_count_queries() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    for failed in [false, true] {
        let mut status = RunnerHeadStatus::default();
        let runner = Runner::default();
        if failed {
            runner
                .replies
                .lock()
                .unwrap()
                .push_back(Err(ErrorBody::new("unavailable", "retry")));
        }
        pass(&mut status, &f, &holder, &runner, 1_000).await;
        let reads = f.store.connection_access_call_count();
        let closed = pass(&mut status, &f, &holder, &runner, 60_999).await;
        assert!(closed.sent.is_empty());
        assert_eq!(closed.retry_at_ms, Some(61_000));
        assert_eq!(runner.requests.lock().unwrap().len(), 1);
        assert_eq!(
            f.store.connection_access_call_count() - reads,
            0,
            "a closed send or retry gate with unchanged bindings does not read the store"
        );
    }
}

#[tokio::test]
async fn open_runner_status_gate_reads_fresh_waiting_count() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    f.conn.execute_batch("INSERT INTO work_items(id,type,title,status,created_at,updated_at)
        VALUES ('fresh-count','task','Waiting work','in_progress',1,100);
        INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,
          task_state,status_snapshot,time_created,time_updated,completed_at)
        VALUES ('fresh-count','session-a','/fixture','error','error',1,100,100);
        INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at,origin_directory)
        VALUES ('fresh-count','fresh-count','fresh-count',1,'/fixture');").unwrap();
    let holder = StatusLineHolder::default();
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    let now = 10_000_000;
    publish(&holder, "gh", "global", "GH NI3", now);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, now).await.sent,
        [HEAD]
    );
    assert_eq!(
        runner.requests.lock().unwrap()[0].1["prompt"],
        "[GH NI3 • WK R1]"
    );
    f.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE work_items SET status='done' WHERE id='fresh-count'",
                [],
            )
        })
        .unwrap();
    let closed = pass(&mut status, &f, &holder, &runner, now + 59_999).await;
    assert!(closed.sent.is_empty());
    assert_eq!(closed.retry_at_ms, Some(now + 60_000));
    assert_eq!(runner.requests.lock().unwrap().len(), 1);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, now + 60_000)
            .await
            .sent,
        [HEAD]
    );
    assert_eq!(runner.requests.lock().unwrap()[1].1["prompt"], "[GH NI3]");
}

#[tokio::test]
async fn a_changed_line_sends_a_tool_result_stamp_instead_of_an_inbox_notice() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    publish(&holder, "aft", &format!("project:{ROOT}"), "AFT ok", 1_000);
    publish(&holder, "zz", "project:/elsewhere", "other project", 1_000);

    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 1_000).await.sent,
        [HEAD]
    );
    assert_eq!(
        *runner.requests.lock().unwrap(),
        vec![(
            HEAD.into(),
            json!({
                "send_id": format!("runner_head_status:{HEAD}:1000"),
                "prompt": "[AFT ok \u{2022} GH NI3]",
                "delivery": ["tool_result"],
                "dedupe_key": "status",
                "model": {"provider":"anthropic", "id":"claude"}
            })
        )]
    );
    assert!(f.family_items("runner_head_status").is_empty());
}

#[tokio::test]
async fn a_pi_heads_status_request_names_no_model() {
    let f = Fixture::new();
    adopt_runner_head(&f, "pi");
    let holder = StatusLineHolder::default();
    let mut status = RunnerHeadStatus::default();
    let mut runner = Runner::default();
    runner.describe["delivery_order_modes"] = json!(["tool_result"]);
    publish(&holder, "gh", "global", "GH NI3", 1_000);

    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 1_000).await.sent,
        [HEAD]
    );
    assert_eq!(
        *runner.requests.lock().unwrap(),
        vec![(
            HEAD.into(),
            json!({
                "send_id": format!("runner_head_status:{HEAD}:1000"),
                "prompt": "[GH NI3]",
                "delivery": ["tool_result"],
                "dedupe_key": "status"
            })
        )]
    );
}

#[tokio::test]
async fn a_runner_without_tool_result_delivery_gets_no_status_send() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    for narrowed in [false, true] {
        let mut status = RunnerHeadStatus::default();
        let mut runner = Runner::default();
        if narrowed {
            runner.describe["delivery_order_modes"] = json!(["turn_system"]);
        } else {
            runner.describe["capabilities"] = json!([]);
        }
        let outcome = pass(&mut status, &f, &holder, &runner, 1_000).await;
        assert!(outcome.sent.is_empty());
        assert_eq!(outcome.retry_at_ms, None);
        assert!(runner.requests.lock().unwrap().is_empty());
        assert!(f.family_items("runner_head_status").is_empty());
    }
}

#[tokio::test]
async fn unchanged_lines_are_not_sent_and_early_changes_wait_until_due() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 1_000).await.sent,
        [HEAD]
    );

    let unchanged = pass(&mut status, &f, &holder, &runner, 2_000).await;
    assert!(unchanged.sent.is_empty());
    // The closed gate schedules one fresh composition at its deadline rather
    // than querying counts now to discover that the line has not changed.
    assert_eq!(unchanged.retry_at_ms, Some(61_000));
    assert_eq!(runner.requests.lock().unwrap().len(), 1);

    publish(&holder, "gh", "global", "GH NI4", 2_000);
    let early = pass(&mut status, &f, &holder, &runner, 2_000).await;
    assert!(early.sent.is_empty());
    assert_eq!(early.retry_at_ms, Some(61_000));
    assert_eq!(runner.requests.lock().unwrap().len(), 1);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 61_000).await.sent,
        [HEAD]
    );
    let unchanged = pass(&mut status, &f, &holder, &runner, 121_000).await;
    assert!(unchanged.sent.is_empty());
    assert_eq!(unchanged.retry_at_ms, None);
    let requests = runner.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].1["prompt"], "[GH NI4]");
    assert_eq!(requests[1].1["dedupe_key"], "status");
    assert_ne!(requests[0].1["send_id"], requests[1].1["send_id"]);
}

#[tokio::test]
async fn repeated_empty_and_unchanged_passes_bound_store_reads_per_head() {
    let mut measurements = Vec::new();
    for line in ["", "GH NI3"] {
        let f = Fixture::new();
        adopt_runner_head(&f, "opencode");
        let holder = StatusLineHolder::default();
        let mut status = RunnerHeadStatus::default();
        let runner = Runner::default();
        publish(&holder, "gh", "global", line, 1_000);
        pass(&mut status, &f, &holder, &runner, 1_000).await;
        let before = f.store.connection_access_call_count();
        assert!(pass(&mut status, &f, &holder, &runner, 61_000)
            .await
            .sent
            .is_empty());
        let one_refresh = f.store.connection_access_call_count() - before;
        assert!(one_refresh > 1);
        for n in 1..100 {
            assert!(pass(&mut status, &f, &holder, &runner, 61_000 + n)
                .await
                .sent
                .is_empty());
        }
        let reads = f.store.connection_access_call_count() - before;
        eprintln!("runner status measurement: line={line:?}, passes=100, store_reads={reads}, one_refresh={one_refresh}");
        measurements.push((line, reads, one_refresh));

        publish(&holder, "gh", "global", "GH NI4", 61_100);
        let before = f.store.connection_access_call_count();
        assert_eq!(
            pass(&mut status, &f, &holder, &runner, 61_100).await.sent,
            [HEAD]
        );
        assert_eq!(
            runner.requests.lock().unwrap().last().unwrap().1["prompt"],
            "[GH NI4]"
        );
        // Store parts stay cached. The pass reads the whole binding (and so the
        // plan) only the first time it sends to a head: with an empty first line
        // nothing was sent at 1,000, so this send reads it once.
        assert_eq!(
            f.store.connection_access_call_count() - before,
            usize::from(line.is_empty()),
            "a publisher change composes immediately using cached store parts"
        );
    }
    assert!(
        measurements
            .iter()
            .all(|(_, reads, expected)| reads == expected),
        "empty and unchanged lines must close the count-query window: {measurements:?}"
    );
}

#[tokio::test]
async fn runner_head_status_warm_fleet_skips_binding_queries_until_invalidated() {
    let f = Fixture::new();
    // The fixture already includes one adopted head.
    for n in 1..40 {
        super::super::runner_head_fixture::adopt(
            &f.store,
            &format!("status-head-{n:02}"),
            &format!("status-session-{n:02}"),
            ROOT,
        );
    }
    assert_eq!(f.store.live_runner_head_bindings().unwrap().len(), 40);
    let holder = StatusLineHolder::default();
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    assert!(pass(&mut status, &f, &holder, &runner, 1_000)
        .await
        .sent
        .is_empty());

    for now in [1_001, 2_000, 30_000] {
        let before = f.store.connection_access_call_count();
        assert!(pass(&mut status, &f, &holder, &runner, now)
            .await
            .sent
            .is_empty());
        assert_eq!(f.store.connection_access_call_count() - before, 0);
    }
    assert!(runner.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn passes_that_send_nothing_never_read_a_heads_plan() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 1_000).await.sent,
        [HEAD]
    );
    // A stored plan nothing can decode: a pass that reads the plans fails.
    f.conn
        .execute(
            "UPDATE runner_head_binding SET plan_json='{' WHERE agent_id=?1",
            [HEAD],
        )
        .unwrap();
    for now in [2_000, 30_000] {
        let idle = pass(&mut status, &f, &holder, &runner, now).await;
        assert!(idle.sent.is_empty());
        assert_eq!(idle.retry_at_ms, Some(61_000));
    }
    // A changed line is sent with the binding kept from the first send, whose
    // plan identity has not changed.
    publish(&holder, "gh", "global", "GH NI4", 61_000);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 61_000).await.sent,
        [HEAD]
    );
    assert_eq!(runner.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn refused_and_unknown_sends_are_retried_without_recording_the_line_as_sent() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    for reply in [
        Err(ErrorBody::new("invalid_params", "refused")),
        Ok(json!({"state":"not_delivered", "reason":"refused"})),
        Err(ErrorBody::new(
            "runner_head_outcome_unknown",
            "lost receipt",
        )),
        Ok(json!({"state":"unexpected"})),
    ] {
        let mut status = RunnerHeadStatus::default();
        let runner = Runner::default();
        runner.replies.lock().unwrap().push_back(reply);
        let failed = pass(&mut status, &f, &holder, &runner, 1_000).await;
        assert!(failed.sent.is_empty());
        assert_eq!(failed.retry_at_ms, Some(61_000));
        assert!(pass(&mut status, &f, &holder, &runner, 2_000)
            .await
            .sent
            .is_empty());
        assert_eq!(runner.requests.lock().unwrap().len(), 1);
        assert_eq!(
            pass(&mut status, &f, &holder, &runner, 61_000).await.sent,
            [HEAD]
        );
        assert!(pass(&mut status, &f, &holder, &runner, 121_000)
            .await
            .sent
            .is_empty());
        assert_eq!(runner.requests.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn thalamus_session_retention_status_describes_allow_tool_result_stamps() {
    for bytes in [
        include_bytes!("../../../../../test-vectors/thalamus-session-retention-v1/role-describe-opencode2.json").as_slice(),
        include_bytes!("../../../../../test-vectors/thalamus-session-retention-v1/role-describe-claude-code.json").as_slice(),
    ] {
        let f = Fixture::new();
        adopt_runner_head(&f, "opencode");
        let holder = StatusLineHolder::default();
        publish(&holder, "gh", "global", "GH NI3", 1_000);
        let runner = Runner { describe: serde_json::from_slice(bytes).unwrap(), ..Runner::default() };
        assert_eq!(pass(&mut RunnerHeadStatus::default(), &f, &holder, &runner, 1_000).await.sent, [HEAD]);
    }
}

#[tokio::test]
async fn thalamus_session_retention_status_retries_once_at_deletion() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    let mut refusal: ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-session-retention-v1/session-released.json"
    ))
    .unwrap();
    let delete_after = 31_000;
    refusal.detail = Some(json!({"delete_after_ms": delete_after}));
    runner
        .replies
        .lock()
        .unwrap()
        .extend([Err(refusal.clone()), Err(refusal)]);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 1_000)
            .await
            .retry_at_ms,
        Some(delete_after)
    );
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, delete_after - 1)
            .await
            .retry_at_ms,
        Some(delete_after)
    );
    assert_eq!(runner.requests.lock().unwrap().len(), 1);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, delete_after)
            .await
            .retry_at_ms,
        None
    );
    assert_eq!(runner.requests.lock().unwrap().len(), 2);
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 91_001).await,
        StatusPass::default()
    );
    assert_eq!(runner.requests.lock().unwrap().len(), 2);
    assert!(f
        .store
        .mark_runner_head_host_started(HEAD, "plan-a", 91_002)
        .unwrap());
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 91_002).await.sent,
        [HEAD]
    );
}

async fn assert_status_owner_hold(refusal: ErrorBody) {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    publish(&holder, "gh", "global", "GH NI3", 1_000);
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    runner.replies.lock().unwrap().push_back(Err(refusal));
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 1_000).await,
        StatusPass::default()
    );
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 61_001).await,
        StatusPass::default()
    );
    assert_eq!(runner.requests.lock().unwrap().len(), 1);
    assert!(f
        .store
        .mark_runner_head_host_started(HEAD, "plan-a", 61_002)
        .unwrap());
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 61_002).await.sent,
        [HEAD]
    );
}

#[tokio::test]
async fn thalamus_session_retention_status_holds_retention_conflict() {
    assert_status_owner_hold(
        serde_json::from_slice(include_bytes!(
            "../../../../../test-vectors/thalamus-session-retention-v1/retention-conflict.json"
        ))
        .unwrap(),
    )
    .await;
}

#[tokio::test]
async fn thalamus_session_retention_status_holds_scope_owner_mismatch() {
    assert_status_owner_hold(
        serde_json::from_slice(include_bytes!(
            "../../../../../test-vectors/thalamus-session-retention-v1/scope-owner-mismatch.json"
        ))
        .unwrap(),
    )
    .await;
}

#[tokio::test]
async fn thalamus_session_retention_status_holds_session_held_elsewhere() {
    assert_status_owner_hold(ErrorBody::new(
        "session_held_elsewhere",
        "session held by another writer",
    ))
    .await;
}

#[tokio::test]
async fn presence_rides_the_runner_status_line_for_the_watched_head_once_shown() {
    use cortexkit_presence::{Summary, Watching, Where};
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let holder = StatusLineHolder::default();
    let mut status = RunnerHeadStatus::default();
    let runner = Runner::default();
    holder.presence.update(
        Summary {
            location: Where::Computer,
            watching: vec![Watching {
                agent_id: HEAD.into(),
                shows_inline: vec![],
                seen_at_ms: 1_000,
            }],
        },
        200_000,
    );
    // Until the persona that explains the segment is active, nothing is sent.
    assert!(pass(&mut status, &f, &holder, &runner, 1_000)
        .await
        .sent
        .is_empty());

    holder.show_presence_in_status();
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 1_000).await.sent,
        [HEAD]
    );
    holder.presence.update(
        Summary {
            location: Where::Phone,
            watching: vec![],
        },
        200_000,
    );
    // A change inside the minimum interval waits like any other line change.
    let early = pass(&mut status, &f, &holder, &runner, 1_001).await;
    assert!(early.sent.is_empty());
    assert_eq!(early.retry_at_ms, Some(61_000));
    assert_eq!(
        pass(&mut status, &f, &holder, &runner, 61_000).await.sent,
        [HEAD]
    );
    let requests = runner.requests.lock().unwrap();
    assert_eq!(requests[0].1["prompt"], "[U:C*]");
    assert_eq!(requests[1].1["prompt"], "[U:P]");
}

struct MarkedRunner {
    group: bool,
    sent: tokio::sync::mpsc::UnboundedSender<Value>,
}

#[async_trait::async_trait]
impl RunnerHeadSender for MarkedRunner {
    async fn send(&self, _: &str, request: Value) -> Result<Value, ErrorBody> {
        let description =
            json!({"capabilities":if self.group {vec!["message_marks"]} else {vec![]}});
        let params = prefrontal_core_module::runner_head::core_send_request(request, &description);
        self.sent.send(params).unwrap();
        Ok(json!({"state":"pending"}))
    }
}

#[tokio::test]
async fn message_marks_scheduler_routes_single_agents_batches_and_user_turns() {
    use prefrontal_core_module::inbox::runner_head::RunnerHeadAdapter;
    for group in [true, false] {
        for case in ["one-peer", "two-same", "two-mixed", "core-notice", "user"] {
            let f = Fixture::new();
            adopt_runner_head(&f, "pi");
            f.store
                .register_inbox_test_head("peer-author", "pi", "peer-session")
                .unwrap();
            f.store
                .register_inbox_test_head("other-author", "pi", "other-session")
                .unwrap();
            let peer = |key: &str, author: &str| {
                f.store
                    .inbox_insert(
                        &InboxContext::namespaced(
                            author,
                            "peer_message",
                            "peer",
                            Attention::Wake,
                            false,
                        )
                        .with_source(json!({"message_ids":[key]}), false),
                        &head(),
                        &Notice::new(
                            key,
                            Content::text("the peer's unchanged words"),
                            Attention::Wake,
                        ),
                        &[],
                        1,
                    )
                    .unwrap()
                    .unwrap();
            };
            match case {
                "one-peer" => peer("first", "peer-author"),
                "two-same" => {
                    peer("first", "peer-author");
                    peer("second", "peer-author");
                }
                "two-mixed" => {
                    peer("first", "peer-author");
                    peer("second", "other-author");
                }
                "core-notice" => {
                    f.post("notice", Attention::Wake);
                }
                "user" => {
                    f.user_message("user-mark", "the person's unchanged typed words");
                }
                _ => unreachable!(),
            }
            let (sent, mut requests) = tokio::sync::mpsc::unbounded_channel();
            let runner = Arc::new(MarkedRunner { group, sent });
            let scheduler = f.scheduler().with_adapter(
                TargetKind::Head,
                "runner",
                Arc::new(RunnerHeadAdapter::new(f.store.clone(), runner)),
            );
            scheduler
                .run_pass(if case == "user" { 10 } else { 60_001 })
                .unwrap();
            let params = tokio::time::timeout(std::time::Duration::from_secs(5), requests.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                params.get("speaks_for"),
                (group && case == "one-peer")
                    .then(|| json!({"agent_id":"peer-author"}))
                    .as_ref(),
                "{case}: {params}"
            );
            assert_eq!(
                params.get("notice"),
                (group && case != "one-peer" && case != "user").then_some(&Value::Bool(true)),
                "{case}: {params}"
            );
            assert!(params.get("core_message_author").is_none());
            assert!(params.get("core_user_turn").is_none());
            if case == "user" {
                assert_eq!(params["prompt"], "the person's unchanged typed words");
            }
        }
    }
}
