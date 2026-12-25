//! One seeded row per check, the size cap, and the admission rules (head route,
//! worker route, flow scope).
//!
//! The checks themselves are store reads; these tests prove the op wires them into
//! a reply and that the reply's shape and admission are what a caller sees.
use crate::diagnostics_findings::fit_reply;
use crate::diagnostics_findings::hint_for;
use crate::diagnostics_findings::inbox_checks;
use crate::diagnostics_findings::is_infrastructure_reason;
use crate::diagnostics_findings::reply;
use crate::diagnostics_findings::summary_for;
use crate::diagnostics_findings::window_ms;
use crate::diagnostics_findings::IdleChecks;
use crate::diagnostics_findings::Inputs;
use crate::diagnostics_findings::BUSY_PROGRESS_QUIET_MS;
use crate::diagnostics_findings::DEFAULT_WINDOW_MS;
use crate::diagnostics_findings::MAX_SAMPLES;
use crate::diagnostics_findings::MAX_WINDOW_MS;
use crate::diagnostics_findings::OP;
use crate::diagnostics_findings::REPLY_BUDGET_BYTES;
use crate::diagnostics_findings::STRANDED_INBOX_AGE_MS;
use crate::manager_runtime::ManagerRuntime;
use crate::session_activity::SessionActivityTracker;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core_store::diagnostics::StrandedInboxRow;
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

fn fresh_store(label: &str) -> Arc<AlfonsoCoreStore> {
    let dir = ScratchDir::new(label);
    let descriptor = dev_descriptor(
        "diagnostics-findings-op-tests",
        dir.join("store.db").to_string_lossy(),
    );
    Arc::new(
        open_migrated_for_tests(&descriptor)
            .expect("open a migrated store")
            .with_test_scratch(dir),
    )
}

fn healthy() -> subc_client_rs::HealthReport {
    subc_client_rs::HealthReport::ok()
}

fn empty_candidacy() -> HashMap<String, SessionCandidacy> {
    HashMap::new()
}

fn never(_: &str) -> bool {
    false
}

fn run(
    store: &Arc<AlfonsoCoreStore>,
    report: &subc_client_rs::HealthReport,
    params: Value,
) -> Value {
    run_at(store, report, params, 10_000_000)
}

fn run_at(
    store: &Arc<AlfonsoCoreStore>,
    report: &subc_client_rs::HealthReport,
    params: Value,
    now: i64,
) -> Value {
    let candidacy = empty_candidacy();
    reply(
        Inputs {
            store,
            activity: &SessionActivityTracker::default(),
            report,
            now,
            candidacy: &candidacy,
            unshipped_settled_work: &[],
        },
        params,
        &IdleChecks {
            awaiting: &never,
            paused: &never,
        },
    )
    .expect("a healthy store serves the read")
}

fn check<'a>(reply: &'a Value, name: &str) -> Option<&'a Value> {
    reply["findings"]
        .as_array()
        .expect("findings is a list")
        .iter()
        .find(|finding| finding["check"] == name)
}

fn assert_vector(name: &str, value: &Value) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/diagnostics-findings-v1")
        .join(name);
    let mut bytes = serde_json::to_vec_pretty(value).unwrap();
    bytes.push(b'\n');
    if std::env::var_os("UPDATE_DIAGNOSTICS_FINDINGS_VECTORS").is_some() {
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(bytes, std::fs::read(path).unwrap(), "vector {name}");
}

#[test]
fn diagnostics_findings_v1_vectors_match_serving_replies() {
    let store = fresh_store("findings-v1-vectors");
    let mut report = healthy();
    for (name, params, window) in [
        ("request-empty.json", json!({}), DEFAULT_WINDOW_MS),
        ("request-window.json", json!({"window_ms": 60_000}), 60_000),
        (
            "request-max-window.json",
            json!({"window_ms": MAX_WINDOW_MS}),
            MAX_WINDOW_MS,
        ),
    ] {
        assert_vector(name, &json!({"method": OP, "params": params}));
        let reply = run(&store, &report, params);
        assert_eq!(reply["window_ms"], window);
        assert_eq!(reply["findings"], json!([]));
        if name == "request-empty.json" {
            assert_vector("reply-healthy.json", &json!({"result": reply}));
        }
    }

    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::RecordIntentInput;
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: "ef_stuck".into(),
                task_id: None,
                effect_type: "prompt_session".into(),
                target_session: Some("ses_worker".into()),
                owner_provider: "prov".into(),
                intent_epoch: 1,
                transport: None,
                payload_json: "{}".into(),
                reconcile_deadline: Some(9_000_000),
            },
            8_000_000,
        )
        .expect("record a stuck intent through the runtime's store API");
    report.status = subc_client_rs::HealthStatus::Degraded;
    report.detail = Some("1 critical unsettled intent".into());
    let reply = run(&store, &report, json!({}));
    assert_eq!(reply["findings"].as_array().unwrap().len(), 2);
    assert_vector("reply-core-findings.json", &json!({"result": reply}));
}

/// A clean store produces no findings at all, and the reply still names its window.
#[test]
fn a_clean_core_reports_no_findings() {
    let store = fresh_store("findings-clean");
    let report = healthy();
    let reply = run(&store, &report, json!({}));
    assert_eq!(reply["findings"], json!([]));
    assert_eq!(reply["window_ms"], DEFAULT_WINDOW_MS);
    assert_eq!(reply["generated_at_ms"], 10_000_000);
}

#[test]
fn runner_head_pending_restart_failure_remains_a_finding_until_cleared() {
    let store = fresh_store("runner-head-refresh-finding");
    store
        .register_inbox_test_head("head", "opencode", "session")
        .unwrap();
    let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
        agent_id: "head".into(),
        runner_module: "runner".into(),
        harness: "opencode".into(),
        native_session: "session".into(),
        project_root: "/project".into(),
        model: json!({}),
        plan: json!({}),
        plan_identity: "plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store.record_runner_head_plan(&binding, 1).unwrap();
    store.mark_runner_head_adopted("head", "plan", 2).unwrap();
    let head = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let mut failed = head.state.clone();
    failed.details.pending_failure = Some(
        serde_json::from_value(
            json!({"generation":1,"reason":"restart failed","attempts":2,"last_attempt_ms":3}),
        )
        .unwrap(),
    );
    assert!(store
        .record_typed_runner_head_state(&binding, &head.state, &failed, None, 3)
        .unwrap());
    let result = run(&store, &healthy(), json!({}));
    let finding = check(&result, "runner_head_refresh_failed").unwrap();
    assert_eq!(finding["count"], 1);
    assert_eq!(
        finding["samples"][0]["pending_failure"]["reason"],
        "restart failed"
    );
    assert!(finding["hint"]
        .as_str()
        .unwrap()
        .contains("runner_head.status"));
    assert!(store
        .record_typed_runner_head_state(&binding, &failed, &head.state, None, 4)
        .unwrap());
    assert!(check(
        &run(&store, &healthy(), json!({})),
        "runner_head_refresh_failed"
    )
    .is_none());
}

/// An unhealthy report is the one check that needs no stored row: its detail text
/// is the sample, so the reader sees what core says is wrong without another call.
#[test]
fn a_degraded_health_report_becomes_a_finding_with_its_detail() {
    let store = fresh_store("findings-health");
    let mut report = healthy();
    report.status = subc_client_rs::HealthStatus::Degraded;
    report.detail = Some("7 critical unsettled intents".into());
    let reply = run(&store, &report, json!({"window_ms": 60_000}));
    let finding = check(&reply, "health_degraded").expect("the degraded report is a finding");
    assert_eq!(finding["severity"], "error");
    assert_eq!(finding["count"], 1);
    assert_eq!(
        finding["samples"][0]["detail"],
        "7 critical unsettled intents"
    );
    assert!(finding["summary"]
        .as_str()
        .unwrap()
        .contains("7 critical unsettled intents"));
    assert!(finding["hint"]
        .as_str()
        .unwrap()
        .contains("the health report's own sentence"));
    assert_eq!(reply["window_ms"], 60_000);
}

/// Exhausted preservations are a warn finding, not degraded health, and only rows
/// terminalized inside the window are reported: the samples keep the task, the
/// checkout, and the exact remaining paths.
#[test]
fn exhausted_preservation_is_a_warn_finding_inside_its_window() {
    let store = fresh_store("findings-preservation-exhausted");
    let mut report = healthy();
    report.metrics = Some(json!({
        "worktreePreservationExhausted": [
            {"taskId": "bg_old", "path": "/wt/old", "retryCount": 10, "terminalAt": 9_000_000, "lastError": "WIP preservation failed: remains dirty: a.txt"},
            {"taskId": "bg_new", "path": "/wt/new", "retryCount": 10, "terminalAt": 9_999_000, "lastError": "WIP preservation failed: remains dirty: b.txt"},
        ]
    }));
    // now is 10_000_000 in run(); a 60 s window starts at 9_940_000.
    let reply = run(&store, &report, json!({"window_ms": 60_000}));
    let finding = check(&reply, "preservation_exhausted").expect("the exhausted row is a finding");
    assert_eq!(finding["severity"], "warn");
    assert_eq!(finding["count"], 1);
    assert_eq!(finding["samples"][0]["task_id"], "bg_new");
    assert!(finding["samples"][0]["last_error"]
        .as_str()
        .unwrap()
        .contains("b.txt"));
    assert!(finding["summary"]
        .as_str()
        .unwrap()
        .contains("kept without further retries"));
    assert!(finding["hint"].as_str().unwrap().contains("last_error"));
}

/// Every finding carries the fields an investigator reads: the seven named here
/// plus a hint, in the order a reader scans them.
#[test]
fn a_finding_carries_its_count_window_samples_and_hint() {
    let store = fresh_store("findings-shape");
    // Recorded through the store's own API, so the row is one the runtime could write.
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::RecordIntentInput;
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: "ef_stuck".into(),
                task_id: None,
                effect_type: "prompt_session".into(),
                target_session: Some("ses_worker".into()),
                owner_provider: "prov".into(),
                intent_epoch: 1,
                transport: None,
                payload_json: "{}".into(),
                reconcile_deadline: Some(9_000_000),
            },
            8_000_000,
        )
        .expect("the intent is recorded");
    let report = healthy();
    let reply = run(&store, &report, json!({}));
    let finding = check(&reply, "stuck_effect_intents").expect("the stuck intent is a finding");
    assert_eq!(finding["key"], "stuck_effect_intents");
    assert_eq!(finding["severity"], "warn");
    assert_eq!(finding["count"], 1);
    assert_eq!(finding["first_seen_ms"], 9_000_000);
    assert_eq!(finding["last_seen_ms"], 9_000_000);
    let sample = &finding["samples"][0];
    assert_eq!(sample["effect_id"], "ef_stuck");
    assert_eq!(sample["effect_type"], "prompt_session");
    assert_eq!(sample["status"], "sent_pending");
    assert_eq!(sample["age_ms"], 1_000_000);
    assert!(finding["summary"].as_str().unwrap().contains("unsettled"));
    assert!(!finding["hint"].as_str().unwrap().is_empty());
}

/// A window outside the accepted range is refused rather than silently clamped, so
/// a flow cannot ask for an unbounded history by accident.
#[test]
fn the_window_is_validated() {
    assert_eq!(window_ms(&json!({})).unwrap(), DEFAULT_WINDOW_MS);
    assert_eq!(window_ms(&json!({"window_ms": 1})).unwrap(), 1);
    assert_eq!(
        window_ms(&json!({"window_ms": MAX_WINDOW_MS})).unwrap(),
        MAX_WINDOW_MS
    );
    for bad in [
        json!({"window_ms": 0}),
        json!({"window_ms": MAX_WINDOW_MS + 1}),
        json!({"window_ms": -5}),
        json!({"window_ms": "6h"}),
        json!([]),
    ] {
        assert!(window_ms(&bad).is_err(), "{bad}");
    }
}

/// The reply never exceeds its budget, and trimming takes samples first: once every
/// sample is gone the finding itself still carries its count and its sentence.
#[test]
fn the_reply_stays_under_its_budget_by_trimming_samples_first() {
    let mut findings = Vec::new();
    for index in 0..12 {
        findings.push(json!({
            "check": format!("check_{index}"),
            "key": format!("check_{index}"),
            "severity": "warn",
            "count": 40,
            "first_seen_ms": 1,
            "last_seen_ms": 2,
            "summary": "a sentence naming what is wrong",
            "samples": (0..20)
                .map(|sample| json!({"index": sample, "detail": "x".repeat(2000)}))
                .collect::<Vec<_>>(),
            "hint": "where to look next",
        }));
    }
    let mut oversized = json!({
        "generated_at_ms": 1,
        "window_ms": DEFAULT_WINDOW_MS,
        "findings": findings,
    });
    assert!(serde_json::to_vec(&oversized).unwrap().len() > REPLY_BUDGET_BYTES);

    // A budget this generous only forces samples to go, never findings.
    let generous = REPLY_BUDGET_BYTES;
    assert!(fit_reply(&mut oversized, generous));
    let bytes = serde_json::to_vec(&oversized).unwrap().len();
    assert!(bytes <= generous, "reply is {bytes} bytes, over its budget");
    let findings = oversized["findings"].as_array().unwrap();
    assert!(
        !findings.is_empty(),
        "findings survive while samples can go"
    );
    let mut trimmed_any = false;
    for finding in findings {
        let samples = finding["samples"].as_array().unwrap();
        assert!(samples.len() <= 20, "the budget never adds samples");
        trimmed_any |= samples.len() < 20;
        assert_eq!(finding["count"], 40, "the count is never trimmed");
        assert!(finding["summary"].as_str().is_some());
    }
    assert!(
        trimmed_any,
        "the size budget trimmed a sample before any finding"
    );

    // A budget smaller than the empty envelope cannot be met by trimming samples or
    // findings, so the trim reports the miss instead of claiming a fit.
    let mut impossible = oversized.clone();
    assert!(!fit_reply(&mut impossible, 8));
    assert!(impossible["findings"].as_array().unwrap().is_empty());
}

/// Each check's summary is a plain sentence, never the row's own JSON, so a reader
/// who only sees the summary still learns what is wrong.
#[test]
fn every_summary_is_a_plain_sentence() {
    for (check, subject) in [
        ("seat_failures", "attempts"),
        ("stuck_effect_intents", "intents"),
        ("stranded_inbox_items", "inbox item"),
        ("missing_session_inbox_items", "inbox item"),
        ("unretired_inbox_items", "inbox item"),
        ("idle_masons", "masons"),
        ("contract_stalls", "masons"),
        ("worker_infra_failures", "tasks"),
        ("queued_launches", "launches"),
        ("health_degraded", "seven intents never settled"),
    ] {
        let summary = summary_for(check, 3, subject);
        if check == "health_degraded" {
            // Health's subject is core's own sentence, so the count is left out of it.
            assert!(summary.contains(subject), "{check}: {summary}");
        } else {
            assert!(summary.contains('3'), "{check}: {summary}");
        }
        assert!(
            !summary.trim().is_empty(),
            "{check} summary is a sentence: {summary}"
        );
        assert!(
            !summary.contains('{'),
            "{check} summary carries JSON: {summary}"
        );
        assert!(
            !summary.ends_with('.'),
            "{check}: sentences here have no stop"
        );
        assert!(!hint_for(check).is_empty(), "{check} needs a hint");
    }
}

/// An item for a worker that already ended is its own finding: it is reported as
/// unretired, never counted among the items stranded on a live target.
#[test]
fn an_ended_workers_item_is_unretired_not_stranded() {
    let row = |item_id: &str, target_ended: bool| StrandedInboxRow {
        item_id: item_id.into(),
        target_kind: "worker".into(),
        target_id: format!("bg_{item_id}"),
        target_name: None,
        target_session: None,
        family: "ask_auto_resolved".into(),
        urgency: None,
        sent_at_ms: None,
        claim_block_kind: None,
        claim_block_activity_seq: None,
        created_at_ms: 1_000,
        deliver_after_ms: 0,
        target_ended,
        runner_confirmed_ms: None,
    };
    let activity = SessionActivityTracker::default();
    let [stranded, unretired, missing] = inbox_checks(
        vec![row("live", false), row("ended", true)],
        2_000,
        &activity,
    );
    assert!(missing.is_none());
    let stranded = stranded.expect("the running worker's item is stranded");
    assert_eq!(stranded.name, "stranded_inbox_items");
    assert_eq!(stranded.count, 1);
    assert_eq!(stranded.samples[0]["item_id"], "live");
    assert!(stranded.into_finding()["summary"]
        .as_str()
        .unwrap()
        .contains("wake inbox item"));
    let unretired = unretired.expect("the ended worker's item is unretired");
    assert_eq!(unretired.name, "unretired_inbox_items");
    assert_eq!(unretired.count, 1);
    assert_eq!(unretired.samples[0]["item_id"], "ended");
    let mut scheduled = row("ended", true);
    scheduled.deliver_after_ms = 3_000;
    let [none, only, _] = inbox_checks(vec![scheduled], 2_000, &activity);
    assert!(none.is_none(), "no live target means no stranded finding");
    assert!(!summary_for("unretired_inbox_items", 1, "inbox item").contains("still live"));
    assert!(only.is_some());
}

#[test]
fn a_scheduled_inbox_item_is_not_stranded_until_due() {
    let dir = ScratchDir::new("findings-scheduled-inbox");
    let path = dir.join("store.db");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "diagnostics-findings-op-tests",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .register_inbox_test_head("head", "opencode", "session")
        .unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    let due = 900_001;
    conn.execute(
        "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
              family,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
             VALUES('scheduled','reserved:prefrontal-core','ask_answer','head','head',
              'ask_answer','scheduled','{}','wake',?1,'pending',1)",
        [due],
    )
    .unwrap();
    for (state, now, visible) in [
        ("pending", due - 1, false),
        ("pending", due, true),
        ("pending", due + 1, true),
        ("in_flight", due - 1, true),
        ("unconfirmed", due - 1, true),
    ] {
        conn.execute(
            "UPDATE inbox_item SET state=?1 WHERE item_id='scheduled'",
            [state],
        )
        .unwrap();
        let rows = store
            .diagnostics_stranded_inbox(now - STRANDED_INBOX_AGE_MS, now)
            .unwrap();
        assert_eq!(!rows.is_empty(), visible, "stored {state} row at {now}");
        let findings = run_at(&store, &healthy(), json!({}), now);
        assert_eq!(
            check(&findings, "stranded_inbox_items").is_some(),
            visible,
            "{state} finding at {now}: {findings}"
        );
    }
}

#[test]
fn idle_masons_excludes_a_current_prompt_with_a_future_account_retry_and_a_run_that_just_ended() {
    use prefrontal_core::manager::CanonicalStatus;
    use rusqlite::params;

    let dir = ScratchDir::new("findings-idle-account-wait");
    let path = dir.join("store.db");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "diagnostics-findings-op-tests",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let conn = rusqlite::Connection::open(path).unwrap();
    let now = 10_000_000;
    let anchor = now - 1_000_000;
    let due = now + 60_000;
    let session = "worker-session";
    let prompt = "follow-up-worker-r2";
    let wait = |retry_at, deadline| {
        json!({"routingWait": {
            "reason":"account_limit_exhausted", "retry_at":retry_at, "deadline":deadline
        }})
        .to_string()
    };
    let mut candidate = SessionCandidacy::new(anchor, "broca".into(), None);
    candidate.last_status = CanonicalStatus::Idle;
    let candidacy = HashMap::from([(session.to_owned(), candidate)]);
    let state = json!({"latest_run_id":"refused-run", "run_sends":{
        "refused-run":{"send_id":prompt,"request":{"send_id":prompt}}
    }})
    .to_string();
    conn.execute(
        "INSERT INTO manager_task(background_task_id,parent_session_id,agent,substrate,session_id,
              task_state,status_snapshot,substrate_run_json,time_created,time_updated,started_at)
         VALUES('worker','head','mason','broca',?1,'running','running',?2,100,?3,?3)",
        params![session, state, anchor],
    )
    .unwrap();
    let is_idle = |paused: bool| {
        let response = reply(
            Inputs {
                store: &store,
                activity: &SessionActivityTracker::default(),
                report: &healthy(),
                now,
                candidacy: &candidacy,
                unshipped_settled_work: &[],
            },
            json!({}),
            &IdleChecks {
                awaiting: &never,
                paused: &|_| paused,
            },
        )
        .unwrap();
        check(&response, "idle_masons").is_some()
    };

    let future = wait(due, due + 60_000);
    let cooldown = future.replace("account_limit_exhausted", "cooldown");
    for (label, effect, target, started, scheduled, error, visible) in [
        (
            "current",
            prompt,
            session,
            anchor,
            Some(due),
            future.as_str(),
            false,
        ),
        (
            "no schedule",
            prompt,
            session,
            anchor,
            None,
            future.as_str(),
            true,
        ),
        (
            "due now",
            prompt,
            session,
            anchor,
            Some(now),
            future.as_str(),
            true,
        ),
        (
            "overdue",
            prompt,
            session,
            anchor,
            Some(now - 1),
            future.as_str(),
            true,
        ),
        (
            "expired budget",
            prompt,
            session,
            anchor,
            Some(due),
            &wait(due, now),
            true,
        ),
        (
            "different session",
            prompt,
            "old-session",
            anchor,
            Some(due),
            future.as_str(),
            true,
        ),
        (
            "prior run",
            prompt,
            session,
            anchor - 1,
            Some(due),
            future.as_str(),
            true,
        ),
        (
            "ordinary retry",
            prompt,
            session,
            anchor,
            Some(due),
            "{}",
            true,
        ),
        (
            "routing cooldown",
            prompt,
            session,
            anchor,
            Some(due),
            cooldown.as_str(),
            true,
        ),
        (
            "initial prompt",
            "initial-prompt-worker",
            session,
            anchor,
            Some(due),
            future.as_str(),
            true,
        ),
    ] {
        conn.execute("DELETE FROM effect_intent", []).unwrap();
        conn.execute(
            "INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,
                  intent_epoch,payload_json,status,error_json,created_at,next_reconcile_at,hold_reason)
             VALUES(?1,'worker','prompt_session',?2,'broca',0,'{}','outcome_unknown',?3,?4,?5,'account_wait')",
            params![effect, target, error, started, scheduled],
        ).unwrap();
        assert_eq!(is_idle(false), visible, "{label}");
    }
    assert!(
        !is_idle(true),
        "the existing owner-pause exclusion still applies"
    );

    conn.execute("DELETE FROM effect_intent", []).unwrap();
    conn.execute(
        "INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,
              intent_epoch,payload_json,status,error_code,created_at)
         VALUES(?1,'worker','prompt_session',?2,'broca',0,'{}','terminal','account_limit_exhausted',?3)",
        params![prompt, session, anchor],
    ).unwrap();
    for (suffix, prompt_id, run, visible) in [
        ("refused-run", prompt, "refused-run", false),
        (prompt, prompt, "refused-run", false),
        (prompt, prompt, "older-run", true),
        (prompt, "unrelated-send", "refused-run", true),
    ] {
        let retry = format!("account-reprobe-worker-{suffix}");
        let payload = json!({"broca_account_retry_prompt":prompt_id,"broca_account_retry_run":run});
        conn.execute(
            "INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,
                  intent_epoch,payload_json,status,error_json,created_at,next_reconcile_at,hold_reason)
             VALUES(?1,'worker','prompt_session',?2,'broca',0,?3,'outcome_unknown',?4,?5,?6,'account_wait')",
            params![retry, session, payload.to_string(), future, anchor + 1, due],
        ).unwrap();
        assert_eq!(is_idle(false), visible, "{suffix}: {payload}");
        conn.execute("DELETE FROM effect_intent WHERE effect_id=?1", [&retry])
            .unwrap();
    }

    // The worker started long ago. What counts is when its run last showed life.
    conn.execute("DELETE FROM effect_intent", []).unwrap();
    for (ended_ago, visible) in [(60_000, false), (15 * 60_000, true)] {
        conn.execute(
            "INSERT OR REPLACE INTO manager_task_run_heartbeat
                 (background_task_id,last_control_event_at,last_active_status_at,time_updated)
             VALUES('worker',?1,?1-5000,?1)",
            [now - ended_ago],
        )
        .unwrap();
        assert_eq!(is_idle(false), visible, "run ended {ended_ago} ms ago");
    }
}

#[test]
fn low_urgency_peer_messages_wait_for_the_scheduler_defer_limit() {
    let dir = ScratchDir::new("findings-peer-deferral");
    let path = dir.join("store.db");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "diagnostics-findings-op-tests",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .register_inbox_test_head("agent_peer", "opencode", "ses_peer")
        .unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
              family,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
             VALUES('ii_peer','reserved:prefrontal-core','peer_message','head','agent_peer',
              'peer_message','peer-deferral','{}','wake',0,'pending',1000)",
        [],
    )
    .unwrap();
    let now = 10_000_000;
    for (label, source, created_age, stranded) in [
        (
            "low at 30 minutes",
            json!({"urgency":"low", "sent_at_ms":now - 30 * 60_000}),
            61 * 60_000,
            false,
        ),
        (
            "low at 61 minutes",
            json!({"urgency":"low", "sent_at_ms":now - 61 * 60_000}),
            30 * 60_000,
            true,
        ),
        (
            "medium at 10 minutes",
            json!({"urgency":"medium", "sent_at_ms":now - 10 * 60_000}),
            10 * 60_000,
            true,
        ),
        (
            "low just before the hard limit",
            json!({"urgency":"low", "sent_at_ms":now - 60 * 60_000 + 1}),
            30 * 60_000,
            false,
        ),
        (
            "low at the hard limit",
            json!({"urgency":"low", "sent_at_ms":now - 60 * 60_000}),
            30 * 60_000,
            true,
        ),
        (
            "low without send time at 30 minutes",
            json!({"urgency":"low"}),
            30 * 60_000,
            false,
        ),
        (
            "low without send time at 61 minutes",
            json!({"urgency":"low"}),
            61 * 60_000,
            true,
        ),
        (
            "low with invalid send time at 30 minutes",
            json!({"urgency":"low", "sent_at_ms":"old"}),
            30 * 60_000,
            false,
        ),
        (
            "default urgency at 10 minutes",
            json!({"sent_at_ms":now - 10 * 60_000}),
            10 * 60_000,
            true,
        ),
    ] {
        conn.execute(
            "UPDATE inbox_item SET source_json=?1,created_at_ms=?2 WHERE item_id='ii_peer'",
            rusqlite::params![source.to_string(), now - created_age],
        )
        .unwrap();
        let reply = run(&store, &healthy(), json!({}));
        let finding = check(&reply, "stranded_inbox_items");
        assert_eq!(finding.is_some(), stranded, "{label}: {reply}");
        if let Some(finding) = finding {
            assert_eq!(finding["count"], 1, "{label}");
            assert_eq!(finding["samples"][0]["item_id"], "ii_peer", "{label}");
        }
    }
}

#[test]
fn a_busy_held_item_stays_quiet_while_its_head_moves_even_in_a_long_turn() {
    let activity = SessionActivityTracker::default();
    let busy_since = 1_000_000;
    let now = busy_since + 3 * 60 * 60_000;
    let event = prefrontal_core::manager::canonical::CanonicalEvent::SessionActivity {
        session_id: "ses_gone".into(),
    };
    activity.observe(&event, busy_since);
    activity.observe(&event, now - 1);
    let row = head_inbox_row(
        "ii_waiting",
        busy_since - 60_000,
        Some(("busy", Some(busy_since))),
    );
    let [stranded, _, _] = inbox_checks(vec![row], now, &activity);
    assert!(
        stranded.is_none(),
        "progress, not turn length, bounds a busy wait"
    );
}

#[test]
fn a_busy_hold_that_renews_without_movement_is_stranded_after_the_quiet_window() {
    let activity = SessionActivityTracker::default();
    let busy_since = 1_000_000;
    activity.observe(
        &prefrontal_core::manager::canonical::CanonicalEvent::SessionActivity {
            session_id: "ses_gone".into(),
        },
        busy_since,
    );
    let now = busy_since + BUSY_PROGRESS_QUIET_MS;
    for block_clock in [busy_since, now] {
        let row = head_inbox_row(
            "ii_waiting",
            busy_since + 1,
            Some(("busy", Some(block_clock))),
        );
        let [stranded, _, _] = inbox_checks(vec![row], now, &activity);
        let stranded = stranded.expect("a fresh block is not fresh session activity");
        assert_eq!(stranded.samples[0]["item_id"], "ii_waiting");
    }
}

fn head_inbox_row(
    item_id: &str,
    created_at_ms: i64,
    block: Option<(&str, Option<i64>)>,
) -> StrandedInboxRow {
    StrandedInboxRow {
        item_id: item_id.into(),
        target_kind: "head".into(),
        target_id: "agent_head".into(),
        target_name: Some("Head".into()),
        target_session: Some("ses_gone".into()),
        family: "sidekick_answer".into(),
        urgency: None,
        sent_at_ms: None,
        claim_block_kind: block.map(|(kind, _)| kind.to_string()),
        claim_block_activity_seq: block.and_then(|(_, seq)| seq),
        created_at_ms,
        deliver_after_ms: 0,
        target_ended: false,
        runner_confirmed_ms: None,
    }
}

/// An agent can work for hours in one turn. What waits behind a send that its
/// runner keeps confirming isn't stranded, but a silent runner or a wait for
/// another reason is.
#[test]
fn items_behind_a_send_the_runner_confirms_are_not_stranded() {
    let minute = 60_000;
    let now = 100 * 60 * minute;
    let activity = SessionActivityTracker::default();
    let stranded = |age: i64, confirmed: Option<i64>, block: Option<&str>| {
        let mut row = head_inbox_row("ii", now - age, block.map(|kind| (kind, None)));
        row.runner_confirmed_ms = confirmed.map(|ago| now - ago);
        inbox_checks(vec![row], now, &activity)[0].is_some()
    };
    assert!(!stranded(72 * minute, Some(minute), None));
    assert!(!stranded(72 * minute, Some(minute), Some("busy")));
    assert!(stranded(72 * minute, None, None));
    assert!(stranded(72 * minute, Some(5 * minute), None));
    assert!(stranded(6 * 60 * minute, Some(minute), None));
    assert!(stranded(72 * minute, Some(minute), Some("backoff")));
    assert!(stranded(72 * minute, Some(minute), Some("capability")));
}

#[test]
fn an_idle_or_unknown_heads_hold_is_not_hidden_and_wait_reasons_stay_visible() {
    let activity = SessionActivityTracker::default();
    // A notice for a head with no busy block is still stranded, and the other
    // block kinds each name their own wait.
    let idle = head_inbox_row("ii_idle", 1_000, None);
    let backoff = head_inbox_row("ii_backoff", 1_000, Some(("backoff", None)));
    let capability = head_inbox_row("ii_capability", 1_000, Some(("capability", None)));
    let gone = head_inbox_row("ii_gone", 1_000, Some(("target_session_missing", None)));
    let [stranded, _, missing] = inbox_checks(
        vec![idle, backoff, capability, gone],
        1_000 + STRANDED_INBOX_AGE_MS + 1,
        &activity,
    );
    let stranded = stranded.expect("an idle head's notice is stranded");
    assert_eq!(stranded.count, 3);
    let reasons: Vec<(&str, Option<&str>)> = stranded
        .samples
        .iter()
        .map(|sample| {
            (
                sample["item_id"].as_str().unwrap_or_default(),
                sample.get("wait_reason").and_then(|reason| reason.as_str()),
            )
        })
        .collect();
    assert!(
        reasons.contains(&("ii_idle", None)),
        "no block means no wait reason: {reasons:?}"
    );
    assert!(reasons.contains(&("ii_backoff", Some("backoff"))));
    assert!(reasons.contains(&("ii_capability", Some("missing capability"))));
    assert!(!reasons.iter().any(|(item, _)| *item == "ii_gone"));
    let missing = missing.expect("the gone session is not stranded on a live head");
    assert_eq!(missing.name, "missing_session_inbox_items");
    assert_eq!(missing.count, 1);
    assert_eq!(missing.samples[0]["target"], "agent_head");
    assert_eq!(missing.samples[0]["target_name"], "Head");
    assert_eq!(missing.samples[0]["target_session"], "ses_gone");
    assert_eq!(missing.samples[0]["wait_reason"], "session gone");
    assert!(missing.into_finding()["summary"]
        .as_str()
        .unwrap()
        .contains("target session is gone"));

    for known_idle in [false, true] {
        if known_idle {
            let ended = serde_json::from_value(
                json!({"type":"turn_ended","sessionID":"ses_gone","stop_reason":"stop"}),
            )
            .unwrap();
            activity.observe(&ended, 2_000);
        }
        let row = head_inbox_row("ii_busy", 1_000, Some(("busy", Some(2_000))));
        let [stranded, _, _] = inbox_checks(vec![row], 2_001, &activity);
        assert!(
            stranded.is_some(),
            "an old busy block needs a current busy reading"
        );
    }
}

#[test]
fn a_missing_head_session_is_named_instead_of_stranded() {
    let dir = ScratchDir::new("findings-missing-head-session");
    let path = dir.join("store.db");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "diagnostics-findings-op-tests",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let agent = "agent_9000000000000103";
    let session = "ses_gone";
    store
        .register_inbox_test_head(agent, "opencode", session)
        .unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute("UPDATE agent SET name='ORCHARD' WHERE agent_id=?1", [agent])
        .unwrap();
    conn.execute(
        "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
              family,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
             VALUES('ii_gone','reserved:prefrontal-core','ask_answer','head',?1,
              'ask_answer','gone-session','{}','wake',0,'pending',1000)",
        [agent],
    )
    .unwrap();
    // Rows written while core still probed OpenCode's server keep this block.
    conn.execute(
        "INSERT INTO inbox_claim_block(item_id,kind,residence_epoch,created_at_ms)
             VALUES('ii_gone','target_session_missing',1,2000)",
        [],
    )
    .unwrap();
    let reply = run(&store, &healthy(), json!({}));
    assert!(check(&reply, "stranded_inbox_items").is_none());
    let finding = check(&reply, "missing_session_inbox_items").unwrap();
    assert_eq!(finding["count"], 1);
    assert_eq!(finding["samples"][0]["target"], agent);
    assert_eq!(finding["samples"][0]["target_name"], "ORCHARD");
    assert_eq!(finding["samples"][0]["target_session"], session);
    assert_eq!(
        finding["samples"][0]["claim_block_kind"],
        "target_session_missing"
    );
    assert!(finding["summary"]
        .as_str()
        .unwrap()
        .contains("session is gone"));
}

/// Terminal reasons are classified by name, so a reason that carries its own cause
/// after a colon still reads as infrastructure.
#[test]
fn infrastructure_reasons_are_recognised_with_their_causes() {
    assert!(is_infrastructure_reason("crashed"));
    assert!(is_infrastructure_reason("plan_unavailable: broca refused"));
    assert!(is_infrastructure_reason(
        "plan_baseline_unconfirmed: the first send was resent"
    ));
    for work_failure in ["completed", "cancelled", "stalled", "user_error", ""] {
        assert!(!is_infrastructure_reason(work_failure), "{work_failure}");
    }
}

/// The runtime serves the op, so a caller reaching it through the manager path
/// always has a handler.
#[test]
fn the_runtime_serves_the_op() {
    assert!(ManagerRuntime::handles(OP));
    assert_eq!(OP, "diagnostics.findings");
}

#[test]
fn slow_store_access_finding_samples_fit_the_reply_budget() {
    let store = fresh_store("slow-store-findings-budget");
    store.set_next_store_read_delay_for_test(1_050);
    prefrontal_core::write_ledger::with_store_label("budget.read", || {
        store.diagnostics_running_masons().unwrap();
    });
    let original = run(&store, &healthy(), json!({}));
    let finding = check(&original, "slow_store_access").expect("the slept read is diagnosed");
    assert_eq!(finding["severity"], "warn");
    assert!(finding["hint"].as_str().unwrap().contains("SQL/query plan"));
    assert!(finding["samples"].as_array().unwrap().len() <= MAX_SAMPLES);
    let mut reply = json!({
        "generated_at_ms": 10_000_000,
        "window_ms": DEFAULT_WINDOW_MS,
        "findings": (0..256).map(|i| {
            let mut finding = finding.clone();
            finding["key"] = json!(format!("slow_store_access/{i}"));
            finding["summary"] = json!(format!("{}: {}", "x".repeat(192), finding["summary"]));
            finding["samples"] = json!(vec![finding["samples"][0].clone(); MAX_SAMPLES]);
            finding
        }).collect::<Vec<_>>(),
    });
    assert!(serde_json::to_vec(&reply).unwrap().len() > REPLY_BUDGET_BYTES);
    assert!(fit_reply(&mut reply, REPLY_BUDGET_BYTES));
    assert!(serde_json::to_vec(&reply).unwrap().len() <= REPLY_BUDGET_BYTES);
    assert!(!reply["findings"].as_array().unwrap().is_empty());
    for retained in reply["findings"].as_array().unwrap() {
        assert_eq!(retained["count"], finding["count"]);
        assert!(retained["samples"].as_array().unwrap().len() <= MAX_SAMPLES);
    }
}

fn assert_waiter_names_holders(
    store: &Arc<AlfonsoCoreStore>,
    waiter: &str,
    connection: &str,
    labels: &[&str],
) {
    let reply = run(store, &healthy(), json!({}));
    let finding = reply["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["check"] == "slow_store_access" && f["key"].as_str().unwrap().contains(waiter))
        .unwrap();
    assert_eq!(finding["contention"]["connection"], connection);
    assert!(finding["contention"]["wait_ms"].as_u64().unwrap() >= 1_000);
    assert!(finding["samples"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["wait"] == true));
    let holders = finding["contention"]["holders"].as_array().unwrap();
    assert_eq!(holders.len(), labels.len().min(3));
    for holder in holders {
        let label = holder["label"].as_str().unwrap();
        assert!(labels.contains(&label), "unexpected holder: {holder}");
        assert!(holder["held_ms"].as_u64().unwrap() >= 1_000);
        assert!(finding["held_by"].as_str().unwrap().contains(label));
        assert!(finding["summary"].as_str().unwrap().contains(label));
    }
    assert!(finding["held_by"]
        .as_str()
        .unwrap()
        .starts_with("held_by: "));
    // Holder attribution stays in the finding header even if samples are trimmed.
    let mut without_samples = finding.clone();
    without_samples["samples"] = json!([]);
    let budget_reply = json!({"findings": [without_samples]});
    let budget = serde_json::to_vec(&budget_reply).unwrap().len();
    let mut trimmed = json!({"findings": [finding]});
    assert!(fit_reply(&mut trimmed, budget));
    assert_eq!(trimmed["findings"][0]["held_by"], finding["held_by"]);
}

#[test]
fn slow_store_access_writer_waiter_finding_names_its_holder() {
    use prefrontal_core::work_graph::{
        store::WorkGraphStore,
        types::{CreateWorkItemInput, WorkItemType},
    };
    let store = fresh_store("writer-holder-finding");
    let holder = store.hold_writer_for_test("fake.writer.holder");
    std::thread::scope(|scope| {
        scope.spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(1_200));
            drop(holder);
        });
        prefrontal_core::write_ledger::with_store_label("diagnostics.writer.waiter", || {
            store
                .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "waiter"))
                .unwrap();
        });
    });
    assert_waiter_names_holders(
        &store,
        "diagnostics.writer.waiter",
        "writer",
        &["fake.writer.holder"],
    );
}

#[test]
fn slow_store_access_read_pool_waiter_finding_names_its_top_holders() {
    let store = fresh_store("read-pool-holder-finding");
    let labels = [
        "fake.reader.one",
        "fake.reader.two",
        "fake.reader.three",
        "fake.reader.four",
    ];
    let holders = store.exhaust_labelled_read_pool_for_test(labels);
    std::thread::scope(|scope| {
        scope.spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(1_200));
            drop(holders);
        });
        prefrontal_core::write_ledger::with_store_label("diagnostics.read.waiter", || {
            store.diagnostics_running_masons().unwrap();
        });
    });
    assert_waiter_names_holders(&store, "diagnostics.read.waiter", "read_pool", &labels);
}
