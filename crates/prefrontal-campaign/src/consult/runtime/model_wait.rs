use super::*;
use prefrontal_base::routing_wait::{
    ReviewModelHold, RoutingWait, ACCOUNT_WAIT_RECHECK_MS, CATALOG_WITHDRAWN, PROJECT_SETTINGS,
    ROUTING_NOT_READY, ROUTING_OUTAGE,
};
use prefrontal_core::consult::ConsultRecord;
use prefrontal_core_store::inbox::{
    legacy_prompt_notice, CoreNoticeOutcome, CONSULT_COMPLETION, CONSULT_COMPLETION_TEMPLATE,
};

fn subject(consult: &ConsultRecord) -> &'static str {
    if consult.kind == ConsultKind::Spec {
        "Spec campaign"
    } else {
        "Athena consult"
    }
}

fn wait_reason(wait: &RoutingWait, hold: &ReviewModelHold) -> String {
    match wait.reason.as_str() {
        CATALOG_WITHDRAWN => "the model list isn't trusted right now, so no model can be chosen".into(),
        ROUTING_NOT_READY => "Routing is just starting and can't choose a model yet".into(),
        PROJECT_SETTINGS => "the project's settings can't be read right now, so no model can be chosen".into(),
        _ if !hold.blocked_models.is_empty() => format!("too few models for its panel are free right now. These would do, but their accounts have reached a usage limit or the share that's kept in reserve: {}", hold.blocked_models.join(", ")),
        _ => "no suitable model has quota left right now".into(),
    }
}

fn utc_time(at_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at_ms)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| at_ms.to_string())
}

/// What `work list` says about a campaign whose review waits for a model. The
/// next try is always in the future while the campaign is alive, so the agent
/// that started it can tell a long wait from one that got stuck.
pub(in crate::consult::runtime) fn review_model_wait_line(
    id: &str,
    stored: Option<&str>,
) -> String {
    let wait = RoutingWait::from_error_json(stored);
    let Some((wait, hold)) = wait
        .as_ref()
        .and_then(|wait| Some((wait, wait.review_hold.as_ref()?)))
    else {
        return format!("Spec campaign {id} is waiting for a free model.");
    };
    let why = match wait.reason.as_str() {
        CATALOG_WITHDRAWN | ROUTING_NOT_READY | PROJECT_SETTINGS => {
            format!(": {}", wait_reason(wait, hold))
        }
        _ if hold.blocked_models.is_empty() => " for a free model".into(),
        _ => format!(" for a free model ({})", hold.blocked_models.join(", ")),
    };
    let expected = hold
        .routing_expected_at_ms
        .filter(|&at| at > wait.retry_at)
        .map_or_else(String::new, |at| {
            format!("; Routing expects the first one at {}", utc_time(at))
        });
    format!(
        "Spec campaign {id} is waiting{why}. It asks again by itself, next at {}{expected}.",
        utc_time(wait.retry_at)
    )
}

pub(super) fn review_model_wait_text(
    consult: &ConsultRecord,
    wait: &RoutingWait,
) -> Option<String> {
    let hold = wait.review_hold.as_ref()?;
    if wait.reason == ROUTING_OUTAGE {
        return None;
    }
    let id = &consult.consult_id;
    let subject = subject(consult);
    let reason = wait_reason(wait, hold);
    let expected = hold
        .routing_expected_at_ms
        .map_or_else(String::new, |time| {
            format!("Routing expects the first one at {}. ", utc_time(time))
        });
    let cancel = if consult.kind == ConsultKind::Spec {
        format!("work(action=\"cancel\", id=\"{id}\")")
    } else {
        format!("athena(action=\"cancel\", consult_id=\"{id}\")")
    };
    Some(format!("{subject} {id} is waiting: {reason}. Prefrontal asks again at least every 15 minutes and continues by itself with any suitable model, also one from a newly added account. {expected}The work done so far is kept, so don't start it again. To stop waiting, cancel it with {cancel}."))
}

impl CampaignService {
    pub(super) fn review_model_wait_next_action(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        wait: &mut RoutingWait,
        now: i64,
    ) -> Result<i64, ManagerOpError> {
        let Some(hold) = &wait.review_hold else {
            return Ok(wait.retry_at);
        };
        if hold.owner_notified {
            return Ok(wait.retry_at);
        }
        let notice_at = hold.started_at_ms.saturating_add(ACCOUNT_WAIT_RECHECK_MS);
        let far_reset = hold
            .routing_expected_at_ms
            .is_some_and(|at| at.saturating_sub(now) >= ACCOUNT_WAIT_RECHECK_MS);
        if !far_reset && now < notice_at {
            return Ok(wait.retry_at.min(notice_at));
        }

        // A child's wait belongs to the parent for notification purposes. All
        // children share the parent's await-children epoch, not their clocks.
        let parent = if consult.role == ConsultRole::PartitionChild {
            let Some(parent_id) = consult.parent_consult_id.as_deref() else {
                return Ok(wait.retry_at);
            };
            let Some(parent) = ports
                .store()
                .get_consult(parent_id)
                .map_err(ManagerOpError::store)?
            else {
                return Ok(wait.retry_at);
            };
            if parent.phase != LifecyclePhase::AwaitChildren {
                return Ok(wait.retry_at);
            }
            Some(parent)
        } else {
            None
        };
        let target = parent.as_ref().unwrap_or(consult);
        let id = &target.consult_id;
        let title = format!("{} {id} is waiting for a free model.", subject(target));
        let text = review_model_wait_text(target, wait).expect("review model wait");
        let store = ports.store();
        let delivered = if target.kind == ConsultKind::Spec {
            let key = format!("notify-spec-review-model-wait-{id}-{}", hold.started_at_ms);
            if store
                .inbox_group_f_notice_exists("spec_caller_notice", &key)
                .map_err(ManagerOpError::store)?
            {
                true
            } else {
                let mut payload = crate::spec::runtime::campaign_notify_payload(
                    store,
                    target,
                    id,
                    "waiting_for_account",
                    "not_created",
                    None,
                    None,
                    &text,
                )?;
                payload["title"] = json!(title);
                matches!(
                    store
                        .inbox_group_f_notice(
                            "spec_caller_notice",
                            &key,
                            None,
                            target.caller_session.as_deref().unwrap_or(""),
                            &payload,
                            now,
                        )
                        .map_err(ManagerOpError::store)?,
                    CoreNoticeOutcome::Inserted { .. }
                )
            }
        } else {
            let key = parent.as_ref().map_or_else(
                || {
                    format!(
                        "notify-consult-review-model-wait-{id}-{}",
                        hold.started_at_ms
                    )
                },
                |parent| {
                    format!(
                        "notify-consult-partition-model-wait-{id}-{}",
                        parent.phase_epoch
                    )
                },
            );
            if store
                .inbox_core_notice_recorded(CONSULT_COMPLETION, &key)
                .map_err(ManagerOpError::store)?
            {
                true
            } else {
                let payload = json!({
                    "scope": store.consult_notify_scope(id).map_err(ManagerOpError::store)?,
                    "target_session_id": target.caller_session,
                    "consult_id": id,
                    "reason": "waiting_for_account",
                    "parts": [{"type": "text", "text": text}],
                });
                let notice = legacy_prompt_notice(
                    CONSULT_COMPLETION,
                    CONSULT_COMPLETION_TEMPLATE,
                    key.clone(),
                    &payload.to_string(),
                    title,
                    json!({"consult_id": id, "attempt": key}),
                );
                matches!(
                    store
                        .inbox_insert_consult_notice(
                            id,
                            target.caller_session.as_deref().unwrap_or(""),
                            &notice,
                            now,
                        )
                        .map_err(ManagerOpError::store)?,
                    CoreNoticeOutcome::Inserted { .. }
                )
            }
        };
        wait.review_hold
            .as_mut()
            .expect("review model hold")
            .owner_notified = delivered;
        Ok(wait.retry_at)
    }
}

#[cfg(test)]
#[test]
fn a_short_panel_says_which_models_it_waits_for() {
    let refusal = cortexkit_role_routing::errors::Refusal::no_route(
        cortexkit_role_routing::errors::NoRouteReason::QuotaOrCooldown,
        Some(1_800_000_000_000),
    );
    let reason = |models: &[String]| {
        let error = prefrontal_base::routing_wait::review_panel_shortfall_error(
            "quota_exhausted",
            Some(refusal.clone()),
            Some(1_800_000_000_000),
            None,
            models,
        )
        .unwrap();
        let wait = RoutingWait::select_for_review(&error, 0, None).unwrap();
        wait_reason(&wait, wait.review_hold.as_ref().unwrap())
    };
    assert_eq!(reason(&[]), "no suitable model has quota left right now");
    assert_eq!(
        reason(&["lab/one".into(), "lab/two".into()]),
        "too few models for its panel are free right now. These would do, but their accounts have reached a usage limit or the share that's kept in reserve: lab/one, lab/two"
    );
}

#[cfg(test)]
#[test]
fn the_list_line_names_the_model_and_the_next_try() {
    let stored = |reason: &str, models: &[&str], expected: Option<i64>| {
        json!({"message": "long text", "routingWait": {
            "deadline": i64::MAX, "provider_gave_no_reset": false, "reason": reason,
            "refused_probes": 55, "retry_at": 1_798_473_183_412_i64,
            "review_hold": {"blocked_models": models, "owner_notified": true,
                "routing_expected_at_ms": expected, "started_at_ms": 1_798_427_180_753_i64},
        }})
        .to_string()
    };
    let line = |stored: &str| review_model_wait_line("ct_a", Some(stored));
    assert_eq!(
        line(&stored("no_route", &["anthropic/claude-opus-5-6"], Some(1_798_480_800_000))),
        "Spec campaign ct_a is waiting for a free model (anthropic/claude-opus-5-6). It asks again by itself, next at 2026-12-28T15:53:03Z; Routing expects the first one at 2026-12-28T18:00:00Z."
    );
    // An expected time that has passed says nothing about the next try.
    assert_eq!(
        line(&stored("no_route", &[], Some(1))),
        "Spec campaign ct_a is waiting for a free model. It asks again by itself, next at 2026-12-28T15:53:03Z."
    );
    assert_eq!(
        line(&stored(CATALOG_WITHDRAWN, &["lab/one"], None)),
        "Spec campaign ct_a is waiting: the model list isn't trusted right now, so no model can be chosen. It asks again by itself, next at 2026-12-28T15:53:03Z."
    );
    assert_eq!(
        review_model_wait_line("ct_a", Some("{}")),
        "Spec campaign ct_a is waiting for a free model."
    );
}
