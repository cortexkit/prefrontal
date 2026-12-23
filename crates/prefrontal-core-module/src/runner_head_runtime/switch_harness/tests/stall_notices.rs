use super::*;
use crate::diagnostics_findings::{reply, IdleChecks, Inputs};
use crate::harness_move_clients::notify_stalled_operator_switches;

const ID: &str = "switch-stall-test";
const START: i64 = 10_000_000;
const HOUR: i64 = 3_600_000;

fn start(rig: &Rig, origin: SwitchOrigin) {
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"sonnet"});
    let result = match origin {
        SwitchOrigin::Operator => rig.store.start_runner_head_switch(
            ID,
            AGENT,
            Some(&source),
            "claude-code",
            &model,
            START,
        ),
        SwitchOrigin::App => rig.store.start_app_runner_head_switch(
            ID,
            AGENT,
            Some(&source),
            "claude-code",
            &model,
            START,
        ),
    };
    assert_eq!(result.unwrap(), StartSwitch::Held);
}

fn finding(rig: &Rig, now: i64) -> Option<Value> {
    reply(
        Inputs {
            store: &rig.store,
            activity: &Default::default(),
            report: &subc_client_rs::HealthReport::ok(),
            now,
            candidacy: &Default::default(),
            unshipped_settled_work: &[],
        },
        json!({}),
        &IdleChecks {
            awaiting: &|_| false,
            paused: &|_| false,
        },
    )
    .unwrap()["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["check"] == "operator_harness_switch_stalled")
        .cloned()
}

fn assert_notices(rig: &Rig, expected: i64) {
    let conn = rig.conn();
    let rows = conn
        .prepare(
            "SELECT key, created_at, update_count FROM user_notice WHERE sender_kind='system'
                 AND subject_agent_id=?1 AND delivered_severity='attention' ORDER BY created_at",
        )
        .unwrap()
        .query_map([AGENT], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows.len(), expected as usize);
    for (n, (key, _, updates)) in (1..).zip(&rows) {
        assert_eq!(*key, format!("{ID}:stuck:{n}"));
        assert_eq!(*updates, 1, "a repeated scan must not reissue the notice");
    }
    let episodes: (i64, i64) = conn
        .query_row(
            "SELECT stuck_episode, stuck_notice_sent_through FROM runner_head_harness_switch WHERE switch_id=?1",
            [ID],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(episodes, (expected, expected));
}

async fn assert_operator_stall_lifecycle(commit: bool) {
    let rig = Rig::new("opencode2");
    start(&rig, SwitchOrigin::Operator);
    assert!(rig
        .store
        .mark_runner_head_switch_drained(ID, START)
        .unwrap());

    notify_stalled_operator_switches(&rig.store, START + HOUR - 1).unwrap();
    assert_notices(&rig, 0);
    assert!(finding(&rig, START + HOUR - 1).is_none());

    notify_stalled_operator_switches(&rig.store, START + HOUR).unwrap();
    assert_notices(&rig, 1);
    let first = finding(&rig, START + HOUR).unwrap();
    assert_eq!(first["count"], 1);
    assert_eq!(
        first["samples"],
        json!([{"agent_id":AGENT,"switch_id":ID,"age_ms":HOUR}])
    );
    assert!(rig.held());

    let rig = rig.restart();
    notify_stalled_operator_switches(&rig.store, START + 2 * HOUR - 1).unwrap();
    assert_notices(&rig, 1);
    for _ in 0..2 {
        notify_stalled_operator_switches(&rig.store, START + 2 * HOUR).unwrap();
    }
    assert_notices(&rig, 2);
    assert_eq!(finding(&rig, START + 2 * HOUR).unwrap()["count"], 1);

    let runner = Fake::new(&rig);
    if commit {
        runner.commit(ID).await.unwrap();
    } else {
        runner.abort(ID).await.unwrap();
    }
    assert!(!rig.held());
    notify_stalled_operator_switches(&rig.store, START + 3 * HOUR).unwrap();
    // Delivery also rechecks the phase in case closure raced the scan.
    rig.store
        .send_operator_harness_switch_stall_notice(ID, "Sample text", START + 3 * HOUR)
        .unwrap();
    assert_notices(&rig, 2);
    assert!(finding(&rig, START + 3 * HOUR).is_none());
}

#[tokio::test]
async fn operator_stall_notices_and_findings_stop_on_commit() {
    assert_operator_stall_lifecycle(true).await;
}

#[tokio::test]
async fn operator_stall_notices_and_findings_stop_on_abort() {
    assert_operator_stall_lifecycle(false).await;
}

#[test]
fn operator_stall_clock_resets_on_drain_but_not_its_replay() {
    let rig = Rig::new("opencode2");
    start(&rig, SwitchOrigin::Operator);
    let drained = START + HOUR / 2;
    assert!(rig
        .store
        .mark_runner_head_switch_drained(ID, drained)
        .unwrap());
    assert!(rig
        .store
        .mark_runner_head_switch_drained(ID, START + HOUR)
        .unwrap());
    notify_stalled_operator_switches(&rig.store, START + HOUR).unwrap();
    assert_notices(&rig, 0);
    assert!(finding(&rig, START + HOUR).is_none());
    notify_stalled_operator_switches(&rig.store, drained + HOUR).unwrap();
    assert_notices(&rig, 1);
    assert_eq!(
        finding(&rig, drained + HOUR).unwrap()["samples"][0]["age_ms"],
        HOUR + HOUR / 2
    );
}

#[test]
fn operator_stall_detects_a_preexisting_open_hold_without_a_drain_mark() {
    let rig = Rig::new("opencode2");
    start(&rig, SwitchOrigin::Operator);
    rig.conn()
        .execute(
            "UPDATE runner_head_harness_switch SET started_at_ms=NULL WHERE switch_id=?1",
            [ID],
        )
        .unwrap();
    notify_stalled_operator_switches(&rig.store, START + HOUR).unwrap();
    assert_notices(&rig, 1);
    assert_eq!(
        finding(&rig, START + HOUR).unwrap()["samples"][0]["age_ms"],
        HOUR
    );
}

#[test]
fn operator_stall_scan_ignores_app_switches() {
    let rig = Rig::new("opencode2");
    start(&rig, SwitchOrigin::App);
    assert!(rig
        .store
        .mark_runner_head_switch_drained(ID, START)
        .unwrap());
    notify_stalled_operator_switches(&rig.store, START + 2 * HOUR).unwrap();
    assert_notices(&rig, 0);
    assert!(finding(&rig, START + 2 * HOUR).is_none());
    assert_eq!(
        rig.store.app_runner_head_switches_needing_driver().unwrap(),
        vec![ID]
    );
}
