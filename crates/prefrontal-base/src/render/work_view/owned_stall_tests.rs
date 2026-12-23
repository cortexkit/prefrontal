use super::*;
use serde_json::json;

fn stall() -> Value {
    json!({"since_ms":1_793_893_211_036_i64,"reason":"runner_ended_without_new_run"})
}

#[test]
fn work_show_and_list_replace_running_with_stalled_since() {
    let expected = "stalled since 2026-11-05T15:40:11Z: its run was cut off";
    let shown = json!({"item":{"id":"wi_stall","title":"fixture","status":"in_progress"},
        "newestExecutionId":"bg_stall","executions":[{"backgroundTaskId":"bg_stall","state":"running","ownedStall":stall()}]});
    let show = render_work_show(&shown, 1_793_901_600_000);
    assert!(show.contains(expected), "{show}");
    assert!(!show.contains(" · running"), "{show}");
    let page = json!({"schema_version":2,"entries":[{"id":"wi_stall","status":"running","type":"task","executionId":"bg_stall","title":"fixture","ownedStall":stall()}]});
    let list = render_scoped_list(page.as_object().unwrap(), 1_793_901_600_000);
    assert!(list.contains(expected), "{list}");
    assert!(!list.contains(" · running"), "{list}");
    let campaign = json!({"campaign":{"id":"ct_stall","phase":"dispatch","round":1,"cap":3},
        "rows":[{"id":"wi_stall","title":"fixture","status":"in_progress","newestExecution":{"id":"bg_stall","state":"running","ownedStall":stall()}}]});
    let text = render_scoped_list(campaign.as_object().unwrap(), 1_793_901_600_000);
    assert!(text.contains(expected), "{text}");
}

const SHOW_NOW: i64 = 1_793_901_600_000;

fn show_with_recorded_stall() -> Value {
    json!({
        "item": {"id": "wi_stall", "title": "core-wire", "status": "in_progress"},
        "newestExecutionId": "bg_stall",
        "executions": [{"backgroundTaskId": "bg_stall", "state": "running",
            "ownedStall": {"since_ms": 1_793_893_211_036_i64, "reason": "no_movement"}}],
    })
}

#[test]
fn work_show_drops_recorded_stall_after_completion_is_claimed() {
    let mut shown = show_with_recorded_stall();
    let live = render_work_show_with_delivery(&shown, SHOW_NOW, Some("full"));
    assert!(
        live.contains("wi_stall · core-wire · stalled since 2026-11-05T15:40:11Z: no movement"),
        "{live}"
    );

    shown["executions"][0]["state"] = json!("completing");
    let claimed = render_work_show_with_delivery(&shown, SHOW_NOW, Some("full"));
    assert!(!claimed.contains("stalled since"), "{claimed}");
}

#[test]
fn work_show_drops_recorded_stall_after_run_ends() {
    let mut shown = show_with_recorded_stall();
    shown["executions"][0]["brocaRunEnded"] = json!({
        "runId": "run-old", "state": "completed", "sinceMs": SHOW_NOW - 60_000,
        "holdReason": "pending delivery"
    });
    let ended = render_work_show_with_delivery(&shown, SHOW_NOW, Some("full"));
    assert!(!ended.contains("stalled since"), "{ended}");
    assert!(
        ended.contains("now: idle 1m, run ended (completed) and held: pending delivery"),
        "{ended}"
    );

    let mut shown = show_with_recorded_stall();
    shown["executions"][0]["state"] = json!("completed");
    let completed = render_work_show_with_delivery(&shown, SHOW_NOW, Some("full"));
    assert!(!completed.contains("stalled since"), "{completed}");
}

#[test]
fn work_show_drops_recorded_stall_after_item_is_settled() {
    let mut shown = show_with_recorded_stall();
    shown["item"]["status"] = json!("done");
    shown["settledDelivery"] = json!({"integrated": false, "workQuality": 91});
    let settled = render_work_show_with_delivery(&shown, SHOW_NOW, Some("full"));
    assert!(!settled.contains("stalled since"), "{settled}");
    assert!(
        settled.starts_with("settled · score 91 · accepted, not merged"),
        "{settled}"
    );
}

#[test]
fn snapshot_annotation_uses_execution_identity_and_leaves_machine_state_intact() {
    let mut value = json!({"entries":[{"id":"wi_stall","executionId":"bg_stall","status":"running"}],
        "executions":[{"backgroundTaskId":"bg_stall","state":"running"}],
        "rows":[{"newestExecution":{"id":"bg_stall","state":"running"}}]});
    let stalls = std::collections::BTreeMap::from([(
        "bg_stall".into(),
        serde_json::from_value(stall()).unwrap(),
    )]);
    annotate_owned_stalls(&mut value, &stalls);
    assert_eq!(value["entries"][0]["status"], "running");
    assert_eq!(value["entries"][0]["ownedStall"], stall());
    assert_eq!(value["executions"][0]["ownedStall"], stall());
    assert_eq!(value["rows"][0]["newestExecution"]["ownedStall"], stall());
}
