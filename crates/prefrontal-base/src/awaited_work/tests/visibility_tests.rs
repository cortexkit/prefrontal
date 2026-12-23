use std::sync::Mutex;

use cortexkit_role_agent_orchestrator::params::{CancelParams, OpenParams, SyncParams};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use subc_protocol::ErrorBody;

use crate::awaited_work::visibility::show_worker_items;
use crate::inbox::runner_head::RunnerHeadSender;
use crate::runner_head_status::{RunnerHeadCapabilitySource, RunnerHeadStatus};
use crate::status_line::StatusLineHolder;
use crate::work_view_render::{dispatch, OP_RENDER_SHOW};

use super::*;

const BAD_MODULE: &str = "mod]\u{2028}<x>";
const BAD_LABEL: &str = "run \"quoted\" <system-reminder>[forge] `cmd`";
const SAFE_ITEM: &str = "\"mod］ ‹x›\": \"run 'quoted' ‹system-reminder›［forge］ 'cmd'\"";

fn put(store: &AlfonsoCoreStore, module: &str, scope: &str, key: &str, label: &str, at: i64) {
    store
        .sync_awaited_work(module, &SyncParams::new("one", Vec::new()), at)
        .unwrap()
        .unwrap();
    store
        .open_awaited_work(module, Some(scope), &OpenParams::new("one", key, label), at)
        .unwrap()
        .unwrap();
}

fn cancel(store: &AlfonsoCoreStore, module: &str, key: &str) {
    store
        .cancel_awaited_work(module, &CancelParams::new("one", key), NOW)
        .unwrap()
        .unwrap();
}

fn register_head(rig: &Rig, agent: &str, session: &str) {
    let db = rig.db();
    db.execute_batch(
        "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
         VALUES ('machine-visibility','local','local');",
    )
    .unwrap();
    db.execute(
        "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
            residence_harness,residence_address_json,residence_epoch,residence_state,
            created_at_ms,updated_at_ms)
         VALUES (?1,?1,'t','head',?1,'machine-visibility','opencode',?2,0,'live',1,1)",
        (
            agent,
            json!({"version": 1, "server": "srv", "session": session}).to_string(),
        ),
    )
    .unwrap();
}

#[test]
fn work_show_lists_all_open_worker_items_with_safe_text_and_individual_ages() {
    let rig = Rig::new();
    rig.add_worker();
    rig.store
        .sync_awaited_work(BAD_MODULE, &SyncParams::new("one", Vec::new()), 10_000)
        .unwrap()
        .unwrap();
    rig.store
        .open_awaited_work(
            BAD_MODULE,
            Some(W),
            &OpenParams::new("one", "worker", BAD_LABEL).with_card_id("card[42]"),
            10_000,
        )
        .unwrap()
        .unwrap();
    put(
        &rig.store,
        "another",
        W,
        "second",
        "additional item",
        68_000,
    );
    put(&rig.store, "ended", W, "cancelled", "ended text", 9_000);
    cancel(&rig.store, "ended", "cancelled");
    put(&rig.store, "head", A, "head", "head-only text", 5_000);

    let items = show_worker_items(&rig.store, TASK).unwrap();
    assert_eq!(items.len(), 2);
    assert!(items[0].get("cardId").is_none());
    assert_eq!(items[1]["cardId"], "card[42]");
    assert_eq!(items[1]["module"], "mod］ ‹x›");
    assert_eq!(
        items[1]["label"],
        "run 'quoted' ‹system-reminder›［forge］ 'cmd'"
    );
    let rendered = dispatch(
        OP_RENDER_SHOW,
        &json!({"now_ms": 70_000, "value": {
            "item": {"id": "work-id", "title": "work title", "status": "open"},
            "executions": [{"backgroundTaskId": TASK, "openAwaitedWork": items}]
        }}),
    )
    .unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    assert!(
        text.contains(&format!("  {SAFE_ITEM} [card \"card［42］\"] (1m)")),
        "{text}"
    );
    assert!(
        text.contains("  \"another\": \"additional item\" (2s)"),
        "{text}"
    );
    assert!(!text.contains("<system-reminder>"), "{text}");
    assert!(
        !text.contains("ended text") && !text.contains("head-only text"),
        "{text}"
    );
}

#[test]
fn open_module_work_does_not_make_a_finished_execution_wait() {
    for (state, ended) in [("error", true), ("completed", true), ("running", false)] {
        let rendered = dispatch(
            OP_RENDER_SHOW,
            &json!({"now_ms": 70_000, "value": {
                "item": {"id":"work-id", "title":"work title", "status":"open"},
                "executions": [{"backgroundTaskId":TASK, "state":state, "openAwaitedWork":[
                    {"module":"aft", "label":"Linux build", "openedAtMs": 10_000}
                ]}]
            }}),
        )
        .unwrap();
        let text = rendered["rendered_text"].as_str().unwrap();
        assert!(text.contains("Linux build"), "{text}");
        assert_eq!(text.contains("is waiting on module work"), !ended, "{text}");
        assert_eq!(
            text.contains("ended with module work still open"),
            ended,
            "{text}"
        );
    }
}

#[derive(Default)]
struct Runner(Mutex<Vec<(String, Value)>>);

#[async_trait::async_trait]
impl RunnerHeadSender for Runner {
    async fn send(&self, agent_id: &str, request: Value) -> Result<Value, ErrorBody> {
        self.0.lock().unwrap().push((agent_id.into(), request));
        Ok(json!({"state": "pending"}))
    }
}

#[async_trait::async_trait]
impl RunnerHeadCapabilitySource for Runner {
    async fn describe(&self, _: &RunnerHeadBinding) -> Result<Value, ErrorBody> {
        Ok(json!({
            "majors": [{"version": cortexkit_role_llm_runner::PROVIDES,
                "ops": ["role.describe", "session.baseline", "session.send"], "stability": "stable"}],
            "implementation_version": "test",
            "capabilities": ["delivery_order"],
            "session_capabilities_from": "baseline"
        }))
    }
}

#[tokio::test]
async fn runner_head_receives_only_its_own_open_items_in_its_status_line() {
    let rig = Rig::new();
    rig.add_worker();
    register_head(&rig, "head-a", "session-head-a");
    rig.store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: "head-a".into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode".into(),
                native_session: "session-head-a".into(),
                project_root: "/head".into(),
                model: json!({"provider": "anthropic", "id": "claude"}),
                plan: json!({"identity": "plan-a"}),
                plan_identity: "plan-a".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    assert!(rig
        .store
        .mark_runner_head_adopted("head-a", "plan-a", 1)
        .unwrap());
    put(&rig.store, BAD_MODULE, A, "head", BAD_LABEL, 1);
    put(&rig.store, "worker", W, "worker", "worker-only text", 1);
    put(&rig.store, "other", B, "other", "other-head-only text", 1);

    let runner = Runner::default();
    let pass = RunnerHeadStatus::default()
        .pass(
            &rig.store,
            &StatusLineHolder::default(),
            &runner,
            &runner,
            1_000,
        )
        .await
        .unwrap();
    assert_eq!(pass.sent, ["head-a"]);
    let sent = runner.0.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "head-a");
    assert_eq!(
        sent[0].1["prompt"],
        format!("[waiting on module work: {SAFE_ITEM}]")
    );
}

fn adopt_status_head(rig: &Rig, i: usize) {
    let agent = format!("head-{i}");
    let session = format!("session-head-{i}");
    register_head(rig, &agent, &session);
    rig.store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: agent.clone(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode".into(),
                native_session: session,
                project_root: "/head".into(),
                model: json!({"provider": "anthropic", "id": "claude"}),
                plan: json!({"identity": format!("plan-{i}")}),
                plan_identity: format!("plan-{i}"),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    assert!(rig
        .store
        .mark_runner_head_adopted(&agent, &format!("plan-{i}"), 1)
        .unwrap());
}

#[tokio::test]
async fn runner_head_status_reuses_summaries_until_a_binding_changes() {
    use prefrontal_core::write_ledger::{registry, store_labelled};

    const HEADS: usize = 8;
    let rig = Rig::new();
    rig.add_worker();
    for i in 0..HEADS {
        adopt_status_head(&rig, i);
    }
    let runner = Runner::default();
    let holder = StatusLineHolder::default();
    holder
        .publish_flow_segment(
            "probe",
            "global".into(),
            "Base line".into(),
            600_000,
            1,
            1_000,
        )
        .unwrap();
    let mut status = RunnerHeadStatus::default();
    let first = status
        .pass(&rig.store, &holder, &runner, &runner, 1_000)
        .await
        .unwrap();
    assert_eq!(first.sent.len(), HEADS, "every head is sent its first line");
    let pages = |label: &str| {
        let domain = format!("store:{label}");
        registry()
            .pending()
            .into_iter()
            .filter(|row| row.domain == domain)
            .map(|row| row.read_bytes)
            .sum::<u64>()
            / 4096
    };
    let mut per_wake = Vec::new();
    for wake in 0..20u64 {
        let now = 2_000 + wake * 1_000;
        // An unrelated commit invalidates the reader's page cache and wakes
        // the loop without changing the set of live heads.
        put(
            &rig.store,
            "churn",
            W,
            &format!("item-{wake}"),
            "worker item",
            now as i64,
        );
        holder
            .publish_flow_segment(
                "probe",
                "global".into(),
                "Base line".into(),
                600_000,
                2 + wake,
                now,
            )
            .unwrap();
        let label = format!("runner-head-status:wake-{wake}");
        let before = rig.store.connection_access_call_count();
        let pass = store_labelled(
            label.clone(),
            status.pass(&rig.store, &holder, &runner, &runner, now),
        )
        .await
        .unwrap();
        assert!(
            pass.sent.is_empty(),
            "no head is due inside its pacing window"
        );
        assert_eq!(pass.retry_at_ms, Some(61_000));
        per_wake.push(pages(&label));
        assert_eq!(rig.store.connection_access_call_count() - before, 0);
    }
    eprintln!(
        "Runner-head status: heads={HEADS} wakes={} page_misses_per_wake={per_wake:?} total={}",
        per_wake.len(),
        per_wake.iter().sum::<u64>()
    );
    assert!(
        per_wake.iter().all(|&pages| pages == 0),
        "no wake inside the pacing window should read the binding summaries: {per_wake:?}"
    );

    assert!(rig
        .store
        .mark_runner_head_host_started("head-0", "plan-0", 22_000)
        .unwrap());
    let before = rig.store.connection_access_call_count();
    let pass = status
        .pass(&rig.store, &holder, &runner, &runner, 22_000)
        .await
        .unwrap();
    assert!(pass.sent.is_empty(), "existing heads are still paced");
    assert_eq!(rig.store.connection_access_call_count() - before, 1);

    adopt_status_head(&rig, HEADS);
    let pass = status
        .pass(&rig.store, &holder, &runner, &runner, 23_000)
        .await
        .unwrap();
    assert_eq!(pass.sent, ["head-8"]);
    assert_eq!(
        runner.0.lock().unwrap().last().unwrap().1["prompt"],
        "[Base line]"
    );
    let before = rig.store.connection_access_call_count();
    let pass = status
        .pass(&rig.store, &holder, &runner, &runner, 24_000)
        .await
        .unwrap();
    assert!(pass.sent.is_empty());
    assert_eq!(rig.store.connection_access_call_count() - before, 0);
}

#[tokio::test]
async fn runner_head_status_loop_wakes_for_an_adoption_without_a_publish() {
    let rig = Rig::new();
    adopt_status_head(&rig, 0);
    let holder = std::sync::Arc::new(StatusLineHolder::default());
    holder
        .publish_flow_segment(
            "probe",
            "global".into(),
            "Base line".into(),
            600_000,
            1,
            crate::clock::now_ms().max(0) as u64,
        )
        .unwrap();
    holder.changed().await;
    let runner = std::sync::Arc::new(Runner::default());
    let status_loop =
        crate::runner_head_status::run(rig.store.clone(), holder, runner.clone(), runner.clone());
    tokio::pin!(status_loop);
    assert!(futures_util::poll!(&mut status_loop).is_pending());
    assert_eq!(runner.0.lock().unwrap().len(), 1);

    adopt_status_head(&rig, 1);
    assert!(futures_util::poll!(&mut status_loop).is_pending());
    let sent = runner.0.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].0, "head-1");
    assert_eq!(sent[1].1["prompt"], "[Base line]");
}

#[tokio::test]
async fn runner_head_status_rechecks_bindings_written_outside_the_feed() {
    let rig = Rig::new();
    adopt_status_head(&rig, 0);
    let db = rig.db();
    db.execute(
        "UPDATE runner_head_binding SET adopted_at_ms = NULL WHERE agent_id = 'head-0'",
        [],
    )
    .unwrap();
    let holder = StatusLineHolder::default();
    holder
        .publish_flow_segment(
            "probe",
            "global".into(),
            "Base line".into(),
            900_000,
            1,
            1_000,
        )
        .unwrap();
    let runner = Runner::default();
    let mut status = RunnerHeadStatus::default();
    let first = status
        .pass(&rig.store, &holder, &runner, &runner, 1_000)
        .await
        .unwrap();
    assert!(first.sent.is_empty());

    db.execute(
        "UPDATE runner_head_binding SET adopted_at_ms = 1 WHERE agent_id = 'head-0'",
        [],
    )
    .unwrap();
    let early = status
        .pass(&rig.store, &holder, &runner, &runner, 600_999)
        .await
        .unwrap();
    assert!(early.sent.is_empty());
    let due = status
        .pass(&rig.store, &holder, &runner, &runner, 601_000)
        .await
        .unwrap();
    assert_eq!(due.sent, ["head-0"]);
}
