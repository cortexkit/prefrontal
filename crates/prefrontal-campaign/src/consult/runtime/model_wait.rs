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
            let time = chrono::DateTime::from_timestamp_millis(time)
                .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                .unwrap_or_else(|| time.to_string());
            format!("Routing expects the first one at {time}. ")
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
