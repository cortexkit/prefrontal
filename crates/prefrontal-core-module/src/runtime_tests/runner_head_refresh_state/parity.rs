use std::collections::BTreeMap;

use prefrontal_core_store::{
    runner_head_typed::{
        conversion::rehearsal::FrozenBinding, HeadDetails, HistoryPending, Policy,
    },
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub(super) fn sha(value: &Value) -> String {
    format!("{:x}", Sha256::digest(serde_json::to_vec(value).unwrap()))
}

pub(super) fn collect_plans(source: &FrozenBinding, plans: &mut BTreeMap<String, Value>) -> usize {
    let state = &source.document;
    let mut count = 0;
    for value in [
        &source.plan,
        &state["plan"],
        &state["applied_plan"],
        &state["first_send"]["plan"],
    ]
    .into_iter()
    .chain(
        state["accepted_plans"]
            .as_object()
            .into_iter()
            .flat_map(|map| map.values()),
    )
    .filter(|value| value.is_object())
    {
        count += 1;
        plans.entry(sha(value)).or_insert_with(|| value.clone());
    }
    count
}

pub(super) fn assert_wire_bytes(key: &str, expected: &Value, actual: &Value) {
    assert!(expected == actual, "plan Value differs for {key}");
    assert_eq!(sha(actual), key);
    let refresh = |plan: &Value| {
        let request = crate::runner_head_refresh::refresh_request(
            plan.as_object().unwrap().clone(),
            "on_prefix_rebuild",
            42,
        );
        serde_json::to_vec(&request).unwrap()
    };
    assert!(
        refresh(expected) == refresh(actual),
        "session.refresh bytes differ for {key}"
    );
}

pub(super) struct Comparison {
    pub mismatches: Vec<&'static str>,
    pub applied_unknown: bool,
}

pub(super) fn compare(store: &AlfonsoCoreStore, old: &FrozenBinding, status: &Value) -> Comparison {
    let agent = &old.agent;
    let state = &old.document;
    let binding = store.runner_head_binding(agent).unwrap().unwrap();
    let typed = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let current = state["generation"].as_i64();
    let head = &typed.state;
    let applied = state["baseline"]["applied_generation"]
        .as_i64()
        .or_else(|| state["applied_generation"].as_i64())
        .unwrap_or(0);
    let unknown = state["applied_plan_assumed"] == true
        || (current.is_some() && state["applied_plan"].is_null());
    let mut comparison = Comparison {
        mismatches: Vec::new(),
        applied_unknown: unknown,
    };
    let mut check = |field, equal: bool| {
        if !equal {
            comparison.mismatches.push(field);
        }
    };
    let expand_at = |generation| {
        store
            .typed_runner_head_journal(agent, generation)
            .unwrap()
            .and_then(|row| row.plan_key)
            .and_then(|key| store.expand_runner_head_plan(&key).unwrap())
    };
    check("inline plan", binding.plan == old.plan);
    check("generation high-water", typed.generation == old.generation);
    check(
        "observed applied generation",
        head.observed_applied_generation() == applied,
    );
    check(
        "applied unknown flag",
        head.details.applied_plan_unknown == unknown,
    );
    check(
        "reserved generation",
        head.reservation.as_ref().map(|row| row.generation) == current,
    );
    check(
        "reserved outcome",
        json!(head.reservation.as_ref().map(|row| row.outcome)) == state["outcome"],
    );
    if !unknown {
        let old_plan = state
            .get("applied_plan")
            .filter(|p| p.is_object())
            .unwrap_or(&old.plan);
        check(
            "applied plan",
            head.applied_ref.and_then(expand_at).as_ref() == Some(old_plan),
        );
    }
    let pending = state["baseline"]["pending"]["generation"]
        .as_i64()
        .filter(|n| *n > applied);
    if let Some(n) = pending {
        check(
            "baseline pending generation",
            status["pending_generation"] == n,
        );
        let old_plan = state["accepted_plans"].get(n.to_string()).or_else(|| {
            (current == Some(n) && state["plan"].is_object()).then_some(&state["plan"])
        });
        if let Some(old_plan) = old_plan {
            check("pending plan", expand_at(n).as_ref() == Some(old_plan));
        }
    }
    // Compare the stored metadata separately from plan reads; null and absent
    // fields were both treated as absent by the legacy state readers.
    let legacy_details: HeadDetails = serde_json::from_value(state.clone()).unwrap();
    let mut new_details = head.details.clone();
    new_details.applied_plan_unknown = false;
    let expected = serde_json::to_value(legacy_details).unwrap();
    let actual = serde_json::to_value(new_details).unwrap();
    for field in [
        "baseline",
        "observed_generation",
        "pending_failure",
        "applied_provider_fingerprints",
        "required_generation",
        "unapplied_since_ms",
        "system_text_deferred_since_ms",
        "returned_to_applied_generation",
        "catalog_change_generation",
        "catalog_change_since_ms",
        "checked_at_ms",
        "fixed_member",
        "fixed_member_since_ms",
        "fixed_member_changes",
        "fixed_member_outcome",
        "rejected_plan_identity",
        "system_text_fetch_failed",
        "system_text_fetch_error",
        "system_text_fetch_micros",
        "schema_change_attempts",
        "scope_park",
    ] {
        check(field, expected[field] == actual[field]);
    }
    check(
        "applied system text",
        store
            .read_runner_head_text(&head.applied_system_text)
            .unwrap()
            .as_ref()
            == state.get("applied_system_text"),
    );
    check(
        "app server",
        store
            .typed_runner_head_app_server::<Value>(&binding)
            .unwrap()
            .as_ref()
            == state.get("app_server").filter(|v| !v.is_null()),
    );

    let providers = store.typed_runner_head_provider_absence(agent).unwrap();
    let absences = providers
        .iter()
        .filter_map(|(key, row)| row.absent_since_ms.map(|since| (key, since)))
        .collect::<BTreeMap<_, _>>();
    let diagnostics = providers
        .iter()
        .filter_map(|(key, row)| row.diagnostics.as_ref().map(|d| (key, d)))
        .collect::<BTreeMap<_, _>>();
    for (field, actual) in [
        ("provider_absent_since_ms", json!(absences)),
        ("provider_refresh_diagnostics", json!(diagnostics)),
    ] {
        check(
            field,
            &actual
                == state
                    .get(field)
                    .filter(|v| !v.is_null())
                    .unwrap_or(&json!({})),
        );
    }
    let first = store.typed_runner_head_first_send(&binding).unwrap();
    let awaited = state["awaiting_first_send"]
        .as_str()
        .filter(|identity| *identity == binding.plan_identity);
    check(
        "awaiting first send",
        first.as_ref().and_then(|r| r.awaited_identity.as_deref()) == awaited,
    );
    let saved = state["first_send"]["send_id"].as_str();
    check(
        "saved first send id",
        first.as_ref().and_then(|r| r.send_id.as_deref()) == saved,
    );
    if let Some(send_id) = saved {
        let replay = store
            .replay_typed_runner_head_first_send(&binding, send_id)
            .unwrap()
            .unwrap();
        check(
            "first-send replay bytes",
            serde_json::to_vec(&replay).unwrap()
                == serde_json::to_vec(&state["first_send"]).unwrap(),
        );
    }
    if let Some(generation) = current {
        let replay = store
            .typed_runner_head_reserved_refresh(&binding, generation)
            .unwrap();
        check(
            "refresh replay eligibility",
            replay.is_some() == (state["outcome"] == "unknown"),
        );
        if let Some(replay) = replay {
            check("refresh replay plan", replay.plan == state["plan"]);
            let request = json!(replay.entry.request);
            for field in [
                "urgency",
                "urgency_cause",
                "system_note",
                "required",
                "newly_required",
                "refetch",
                "flush",
            ] {
                check(
                    field,
                    request.get(field) == state.get(field).filter(|v| !v.is_null()),
                );
            }
            check(
                "refresh replay policy",
                json!(replay.entry.policy) == state["policy"],
            );
        }
    }
    check_history(store, old, applied, &mut check);
    comparison
}

fn check_history(
    store: &AlfonsoCoreStore,
    old: &FrozenBinding,
    applied: i64,
    check: &mut impl FnMut(&'static str, bool),
) {
    let archive = store
        .typed_runner_head_history(
            &old.agent,
            None,
            u32::try_from(old.history.len() + 1).unwrap(),
        )
        .unwrap();
    check(
        "archived history length",
        archive.len() == old.history.len(),
    );
    for (typed, legacy) in archive.iter().zip(old.history.iter().rev()) {
        let row = &typed.projection;
        let snapshot = store.read_runner_head_text(&row.snapshot).unwrap();
        check(
            "archived history projection",
            json!({
                "generation":typed.generation, "plan_identity":row.plan_identity,
                "outcome":row.outcome, "policy":row.policy, "original_send_policy":row.original_send_policy,
                "immediate":i64::from(row.immediate), "requested_at_ms":row.requested_at_ms,
                "deferred_at_ms":row.deferred_at_ms, "snapshot":snapshot, "has_snapshot":i64::from(snapshot.is_some()),
            }) == *legacy,
        );
    }
    // Use the archived outcome and timestamp, not the active request's values
    // when both describe the same generation.
    let waiting: Vec<_> = old
        .history
        .iter()
        .filter(|row| {
            row["generation"].as_i64().unwrap() > applied
                && (row["outcome"] == "accepted" || row["outcome"] == "unknown")
        })
        .collect();
    let legacy = waiting.last().map(|row| HistoryPending {
        generation: row["generation"].as_i64().unwrap(),
        count: i64::try_from(waiting.len()).unwrap(),
        policy: if waiting.iter().any(|r| r["immediate"] == 1) {
            Policy::Immediately
        } else {
            Policy::OnPrefixRebuild
        },
        requested_at_ms: waiting
            .iter()
            .filter_map(|r| r["requested_at_ms"].as_i64())
            .min(),
        deferred_at_ms: waiting
            .iter()
            .filter_map(|r| r["deferred_at_ms"].as_i64())
            .min(),
    });
    check(
        "history_pending",
        store.typed_runner_head_history_pending(&old.agent).unwrap() == legacy,
    );
}
