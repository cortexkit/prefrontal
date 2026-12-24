use crate::runner_head_refresh::tests::{accepted, plan, runner, setup, typed_state};
use crate::runner_head_refresh::*;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

mod cutover;

fn diagnostics(store: &std::sync::Arc<AlfonsoCoreStore>, now: i64) -> Value {
    use crate::diagnostics_findings::{reply, IdleChecks, Inputs};
    reply(
        Inputs {
            store,
            activity: &crate::session_activity::SessionActivityTracker::default(),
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
    .unwrap()
}

fn fixed_member_findings(store: &std::sync::Arc<AlfonsoCoreStore>, now: i64) -> Vec<Value> {
    diagnostics(store, now)["findings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|finding| finding["check"] == "runner_head_refresh_failed")
        .cloned()
        .collect()
}

fn change_fixed_member(plan: &mut Value, member: &str) {
    match member {
        "compaction_item.provider" => plan["compaction_item"] = json!({"provider":"other"}),
        "render_tags" => plan["render_tags"] = json!(true),
        "interactive" => plan["interactive"] = json!(false),
        _ => panic!("unknown fixed member"),
    }
}

#[tokio::test]
async fn fixed_member_change_that_reverts_within_grace_refreshes_without_notice() {
    for member in ["compaction_item.provider", "render_tags", "interactive"] {
        let (store, binding) = setup();
        let store = std::sync::Arc::new(store);
        let mut new = binding.plan.clone();
        change_fixed_member(&mut new, member);
        let idle = runner(vec![]);
        for now in [2, 600_001] {
            let result = refresh(&store, &binding, &idle, &new, None, false, now).await;
            let line = watcher_pass_line("head", &result);
            let outcome = result.unwrap();
            assert!(outcome.owner_notice.is_none());
            assert_eq!(outcome.action, RefreshAction::FixedMemberPending);
            assert_eq!(outcome.status["fixed_member_since_ms"], 2);
            assert!(line.contains("action=skipped reason=fixed_member_pending"));
            assert!(line.contains(&format!("fixed_member=\"{member}\"")));
            assert!(line.contains("fixed_member_since_ms=2"));
            assert!(fixed_member_findings(&store, now).is_empty());
            assert!(store.inbox_listing("head", now).unwrap().entries.is_empty());
            assert_eq!(
                store.runner_head_binding("head").unwrap().unwrap().plan,
                binding.plan
            );
        }
        assert!(idle.calls.lock().unwrap().is_empty());
        // A diagnostic read alone must not turn an unconfirmed change into a finding.
        assert!(fixed_member_findings(&store, 900_000).is_empty());
        let recovered = plan("recovered", &["a", "b"]);
        let active = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
        let outcome = refresh(&store, &binding, &active, &recovered, None, false, 600_001)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Sent);
        assert!(outcome.owner_notice.is_none());
        assert!(outcome.status["fixed_member_changes"].is_null());
        assert_eq!(active.calls.lock().unwrap()[0].0, "session.refresh");
        assert!(fixed_member_findings(&store, 600_001).is_empty());
        assert!(store
            .inbox_listing("head", 600_001)
            .unwrap()
            .entries
            .is_empty());
        assert_eq!(
            store.runner_head_binding("head").unwrap().unwrap().plan,
            recovered
        );
    }
}

#[tokio::test]
async fn fixed_member_change_past_grace_raises_one_finding_and_no_head_notice() {
    for (member, old_value, new_value) in [
        ("compaction_item.provider", Value::Null, json!("other")),
        ("render_tags", json!(false), json!(true)),
        ("interactive", json!(true), json!(false)),
    ] {
        let (store, binding) = setup();
        let store = std::sync::Arc::new(store);
        let mut new = binding.plan.clone();
        change_fixed_member(&mut new, member);
        let runner = runner(vec![]);
        let pending = refresh(&store, &binding, &runner, &new, None, false, 2)
            .await
            .unwrap();
        assert!(pending.owner_notice.is_none());
        assert!(fixed_member_findings(&store, 2).is_empty());
        for now in [600_002, 700_000] {
            let outcome = refresh(&store, &binding, &runner, &new, None, false, now)
                .await
                .unwrap();
            assert_eq!(outcome.action, RefreshAction::FixedMemberChanged);
            if now == 600_002 {
                assert!(outcome.owner_notice.unwrap().contains(member));
            } else {
                assert!(outcome.owner_notice.is_none());
            }
            let findings = fixed_member_findings(&store, now);
            assert_eq!(findings.len(), 1);
            let finding = &findings[0];
            assert_eq!(
                finding["key"],
                format!("runner_head_refresh_failed/head/{member}")
            );
            assert_eq!(finding["severity"], "error");
            assert_eq!(finding["count"], 1);
            assert_eq!(finding["first_seen_ms"], 2);
            assert_eq!(finding["last_seen_ms"], now);
            let summary = finding["summary"].as_str().unwrap();
            assert!(
                summary.starts_with(&format!("runner head head takes no plan updates: its {member} changed from {old_value} to {new_value}")),
                "{summary}"
            );
            assert!(finding["hint"]
                .as_str()
                .unwrap()
                .starts_with(&format!("find why {member} changed")));
            assert_eq!(finding["samples"][0]["agent_id"], "head");
            assert_eq!(finding["samples"][0]["member"], member);
            assert_eq!(finding["samples"][0]["old_value"], old_value);
            assert_eq!(finding["samples"][0]["new_value"], new_value);
            assert!(store.inbox_listing("head", now).unwrap().entries.is_empty());
            assert_eq!(
                store.runner_head_binding("head").unwrap().unwrap().plan,
                binding.plan
            );
        }
        let recovered = refresh(
            &store,
            &binding,
            &runner,
            &binding.plan,
            None,
            false,
            700_001,
        )
        .await
        .unwrap();
        assert_eq!(recovered.action, RefreshAction::Unchanged);
        assert!(recovered.status["fixed_member_changes"].is_null());
        assert!(fixed_member_findings(&store, 700_001).is_empty());
        assert!(runner.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn fixed_member_pending_since_survives_binding_reload() {
    let (store, binding) = setup();
    let store = std::sync::Arc::new(store);
    let mut new = binding.plan.clone();
    change_fixed_member(&mut new, "compaction_item.provider");
    let runner = runner(vec![]);
    refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let state = typed_state(&store, "head");
    assert_eq!(
        state["fixed_member_changes"]["compaction_item.provider"]["since_ms"],
        2
    );
    let pending = refresh(&store, &binding, &runner, &new, None, false, 600_001)
        .await
        .unwrap();
    assert_eq!(pending.action, RefreshAction::FixedMemberPending);
    assert!(pending.owner_notice.is_none());
    assert!(fixed_member_findings(&store, 600_001).is_empty());
    let confirmed = refresh(&store, &binding, &runner, &new, None, false, 600_002)
        .await
        .unwrap();
    assert_eq!(confirmed.action, RefreshAction::FixedMemberChanged);
    assert!(confirmed.owner_notice.is_some());
    assert_eq!(fixed_member_findings(&store, 600_002).len(), 1);
    assert!(store
        .inbox_listing("head", 600_002)
        .unwrap()
        .entries
        .is_empty());
}

#[tokio::test]
async fn fixed_member_grace_tracks_each_member_and_replacement_independently() {
    let (store, binding) = setup();
    let store = std::sync::Arc::new(store);
    let mut new = binding.plan.clone();
    change_fixed_member(&mut new, "compaction_item.provider");
    change_fixed_member(&mut new, "render_tags");
    let runner = runner(vec![]);
    refresh(&store, &binding, &runner, &new, None, false, 2)
        .await
        .unwrap();
    new["compaction_item"]["provider"] = json!("third");
    refresh(&store, &binding, &runner, &new, None, false, 300_002)
        .await
        .unwrap();
    refresh(&store, &binding, &runner, &new, None, false, 600_002)
        .await
        .unwrap();
    let findings = fixed_member_findings(&store, 600_002);
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0]["samples"][0]["member"], "render_tags");
    refresh(&store, &binding, &runner, &new, None, false, 900_002)
        .await
        .unwrap();
    let findings = fixed_member_findings(&store, 900_002);
    assert_eq!(findings.len(), 2);
    assert_ne!(findings[0]["key"], findings[1]["key"]);
    let provider = findings
        .iter()
        .find(|finding| finding["samples"][0]["member"] == "compaction_item.provider")
        .unwrap();
    assert_eq!(provider["first_seen_ms"], 300_002);
    assert_eq!(provider["samples"][0]["new_value"], "third");
    assert!(store
        .inbox_listing("head", 900_002)
        .unwrap()
        .entries
        .is_empty());
    assert!(runner.calls.lock().unwrap().is_empty());
}
