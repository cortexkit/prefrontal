use super::*;
use crate::fetch_plan::head_selection::HeadSelection;
use crate::fetch_plan::mail;
use crate::fetch_plan::plan::CORE_PROVIDER;
use crate::fetch_plan::provider::{retain_items, ProviderObservation, ProviderObservations};
use crate::runner_head_tools::{
    cerebellum_head_observation, is_cerebellum_head_tool, is_plexus_head_search_capability,
    plexus_head_search_observation, CEREBELLUM_HEAD_PROVIDER, PLEXUS_HEAD_PROVIDER,
    PLEXUS_HEAD_SEARCH,
};
use prefrontal_core_store::runner_head_typed::ProviderDiagnostic;

const ABSENCE_GRACE_MS: i64 = crate::fetch_plan::app_server::ABSENCE_GRACE_MS;

#[derive(Clone, Copy)]
pub(super) struct PriorPlans<'a> {
    pub applied: &'a Value,
    pub accepted: &'a Value,
    pub applied_unknown: bool,
}

/// The agents whose session was started without a tool provider that hasn't
/// answered since, by provider.
pub fn started_without_providers(store: &AlfonsoCoreStore) -> BTreeMap<String, BTreeSet<String>> {
    store
        .runner_heads_started_without_providers()
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "could not read the tool providers that sessions were started without");
            BTreeMap::new()
        })
}

/// Every provider whose items or tool choices `plan` records. A provider whose
/// tools all run in programs can have a choice without having an item.
fn recorded_providers(plan: &Value) -> BTreeSet<String> {
    let mut providers = BTreeSet::new();
    for list in ["tool_items", "system_text_items", "step_transform_items"] {
        providers.extend(
            plan[list]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|item| item["provider"].as_str().map(str::to_owned)),
        );
    }
    if let Some(selection) = HeadSelection::from_plan(plan).ok().flatten() {
        providers.extend(
            selection
                .mail
                .keys()
                .map(|module| mail::observation_key(module)),
        );
        providers.extend(selection.providers.into_keys());
        providers.extend(
            selection
                .capabilities
                .into_values()
                .filter(|capability| !capability.tools.is_empty())
                .filter_map(|capability| capability.provider),
        );
    }
    providers
}

#[cfg(test)]
fn retain_unavailable(
    state: &mut BTreeMap<String, ProviderAbsence>,
    prior: PriorPlans<'_>,
    candidate: &Value,
    observations: &ProviderObservations,
    now: i64,
) -> Result<(Value, BTreeSet<String>), ErrorBody> {
    retain_composed(state, prior, candidate, observations, &BTreeSet::new(), now)
}

/// Absence needs repeated evidence; a respawn or failed probe is not an item
/// withdrawal. Only refreshes reuse old items: prepare and adopt still preflight.
/// `composed` names the providers whose accepted tools `candidate` already
/// carries with the head's current choices applied.
/// The returned provider set identifies retained items for system-text snapshot reuse.
pub(super) fn retain_composed(
    state: &mut BTreeMap<String, ProviderAbsence>,
    prior: PriorPlans<'_>,
    candidate: &Value,
    observations: &ProviderObservations,
    composed: &BTreeSet<String>,
    now: i64,
) -> Result<(Value, BTreeSet<String>), ErrorBody> {
    let mut retained = decide(state, prior, observations, composed, now, true);
    // A Mail grant belongs to the core text item's selection, not to an item
    // from the mail module. Composition already kept the grant where needed.
    retained.retain(|provider| !provider.starts_with(mail::OBSERVATION_PREFIX));
    // The runner may still be applying an accepted plan. A provider outage
    // must not turn its pending changes into a rollback to older applied items.
    let plan = retain_items(prior.accepted, candidate, &retained, composed).map_err(error)?;
    Ok((plan, retained))
}

/// The unavailable providers whose accepted items stay in the plan. `report` is
/// false while a plan is still being composed: the refresh that follows makes
/// the same decision and logs it.
pub(super) fn decide(
    state: &mut BTreeMap<String, ProviderAbsence>,
    prior: PriorPlans<'_>,
    observations: &ProviderObservations,
    composed: &BTreeSet<String>,
    now: i64,
    report: bool,
) -> BTreeSet<String> {
    let PriorPlans {
        applied,
        accepted: accepted_plan,
        applied_unknown,
    } = prior;
    let mut providers = recorded_providers(applied);
    providers.extend(recorded_providers(accepted_plan));
    // The current core observation also covers items in pre-rename plans.
    if matches!(
        observations.get(CORE_PROVIDER),
        Some(ProviderObservation::Available)
    ) {
        providers.remove(prefrontal_core::LEGACY_MODULE_ID);
        state.remove(prefrontal_core::LEGACY_MODULE_ID);
    }
    // An accepted plan used in place of unknown applied bytes cannot show
    // which withdrawals the runner's applied plan still needs. A provider that
    // the session was started without isn't in its plans, and its row stays
    // until it answers.
    state.retain(|provider, absence| {
        providers.contains(provider)
            || if absence.is_left_out() {
                observations
                    .get(provider)
                    .is_some_and(ProviderObservation::is_unanswered)
            } else {
                applied_unknown
            }
    });
    let mut retained = BTreeSet::new();
    let search_admission_known = PLEXUS_HEAD_SEARCH
        .iter()
        .any(|(name, _)| observations.contains_key(&plexus_head_search_observation(name)));
    for provider in providers {
        let mail_module = provider.strip_prefix(mail::OBSERVATION_PREFIX);
        if mail_module.is_some() && !observations.contains_key(&provider) {
            // The Fonso has no mail address from this module any more, so no catalog is awaited.
            state.remove(&provider);
            continue;
        }
        // The grace can end between composing the plan and this decision. The
        // plan already carries this provider's tools, so the next refresh
        // removes them.
        let in_grace = |since: i64| {
            now.saturating_sub(since) < ABSENCE_GRACE_MS || composed.contains(&provider)
        };
        if provider == PLEXUS_HEAD_PROVIDER
            && search_admission_known
            && !plexus_search_can_be_retained(accepted_plan, observations)
        {
            state.remove(&provider);
            continue;
        }
        if provider == CEREBELLUM_HEAD_PROVIDER
            && !cerebellum_can_be_retained(accepted_plan, observations)
        {
            state.remove(&provider);
            continue;
        }
        // Older head plans could include plugin tools. Even when Plexus is
        // down, provider retention must not restore those items over a newly
        // composed plan: plugin grants now belong only to program catalogs.
        if provider == PLEXUS_HEAD_PROVIDER
            && [applied, accepted_plan].into_iter().any(|plan| {
                plan["tool_items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|item| {
                        item["provider"] == provider
                            && item["params"]["tools"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .any(|tag| {
                                    tag.as_str().is_some_and(|tag| tag.starts_with("plugin:"))
                                })
                    })
            })
        {
            state.remove(&provider);
            continue;
        }
        let observation = observations
            .get(&provider)
            .unwrap_or(&ProviderObservation::Absent);
        let (keep, stage, reason) = match observation {
            ProviderObservation::Available => {
                state.remove(&provider);
                continue;
            }
            ProviderObservation::Absent => {
                let since = *state
                    .entry(provider.clone())
                    .or_default()
                    .absent_since_ms
                    .get_or_insert(now);
                (
                    in_grace(since),
                    "discovery",
                    "rule=daemon_absence_grace".to_owned(),
                )
            }
            ProviderObservation::DependencyAbsent { module } => {
                let since = *state
                    .entry(provider.clone())
                    .or_default()
                    .absent_since_ms
                    .get_or_insert(now);
                (
                    in_grace(since),
                    "relayed tool descriptors",
                    format!("rule=daemon_absence_grace dependency={module}"),
                )
            }
            ProviderObservation::Unavailable { stage, error } => {
                state.entry(provider.clone()).or_default().absent_since_ms = None;
                (
                    true,
                    *stage,
                    format!("rule=retain_on_inconclusive_probe {error}"),
                )
            }
            ProviderObservation::Refused { stage, error } => {
                state.entry(provider.clone()).or_default().absent_since_ms = None;
                (
                    false,
                    *stage,
                    format!("rule=definite_provider_withdrawal {error}"),
                )
            }
        };
        let action = if keep {
            "retain_previous"
        } else {
            "allow_removal"
        };
        let row = state.entry(provider.clone()).or_default();
        let diagnostic = ProviderDiagnostic {
            action: action.into(),
            stage: stage.into(),
            reason: reason.clone(),
        };
        if row.diagnostics.as_ref() != Some(&diagnostic) {
            if report {
                let module = mail_module.unwrap_or(&provider);
                tracing::warn!(%module, stage, action, reason = %reason, "runner_head_provider_refresh");
            }
            row.diagnostics = Some(diagnostic);
        }
        row.last_usable = [applied, accepted_plan]
            .into_iter()
            .flat_map(|plan| plan["tool_items"].as_array().into_iter().flatten())
            .find(|item| item["provider"] == provider)
            .cloned();
        if keep {
            retained.insert(provider);
        }
    }
    retained
}

#[cfg(test)]
#[test]
fn cerebellum_head_refresh_keeps_only_the_last_still_authorized_request() {
    let plan = |direct: &[&str]| {
        // The last platform catalog returned browser_use even when the head
        // also requested computer_use.
        json!({
            "tool_items":[{"provider":"cerebellum","params":{"direct":direct}}],
            "composition":{"providers":[{"provider":"cerebellum","tools":[{"name":"browser_use"}]}]},
            "step_transform_items":[],
        })
    };
    let prior = plan(&["browser_use", "computer_use"]);
    let narrowed = plan(&["browser_use"]);
    let candidate = json!({"tool_items":[],"composition":{"providers":[]}});
    let available = ProviderObservation::Available;
    let unavailable = ProviderObservation::Unavailable {
        stage: "tool.catalog",
        error: "timeout".into(),
    };
    let refused = ProviderObservation::Refused {
        stage: "tool.catalog",
        error: "selection mismatch".into(),
    };
    for (accepted, computer, provider, expected) in [
        (
            &prior,
            available.clone(),
            unavailable.clone(),
            head_tool_item(&prior, CEREBELLUM_HEAD_PROVIDER),
        ),
        (&prior, refused.clone(), unavailable.clone(), None),
        (&prior, available.clone(), refused.clone(), None),
        (
            &narrowed,
            refused.clone(),
            unavailable.clone(),
            head_tool_item(&narrowed, CEREBELLUM_HEAD_PROVIDER),
        ),
        (&candidate, available.clone(), unavailable, None),
    ] {
        let observations = BTreeMap::from([
            (
                cerebellum_head_observation("browser_use"),
                available.clone(),
            ),
            (cerebellum_head_observation("computer_use"), computer),
            (CEREBELLUM_HEAD_PROVIDER.into(), provider),
        ]);
        let plans = PriorPlans {
            applied: &prior,
            accepted,
            applied_unknown: false,
        };
        let (actual, _) =
            retain_unavailable(&mut BTreeMap::new(), plans, &candidate, &observations, 1).unwrap();
        assert_eq!(head_tool_item(&actual, CEREBELLUM_HEAD_PROVIDER), expected);
    }
}

pub(super) fn head_tool_item<'a>(plan: &'a Value, provider: &str) -> Option<&'a Value> {
    plan["tool_items"]
        .as_array()?
        .iter()
        .find(|item| item["provider"] == provider)
}

fn plexus_search_can_be_retained(plan: &Value, observations: &ProviderObservations) -> bool {
    let admitted = |capability: &str| {
        PLEXUS_HEAD_SEARCH.iter().any(|(name, tag)| {
            capability == *tag
                && matches!(
                    observations.get(&plexus_head_search_observation(name)),
                    Some(ProviderObservation::Available)
                )
        })
    };
    let Some(item) = head_tool_item(plan, PLEXUS_HEAD_PROVIDER) else {
        // Searches that only programs call have a recorded request but no item.
        return HeadSelection::from_plan(plan)
            .ok()
            .flatten()
            .is_some_and(|selection| {
                requests_any(&selection, PLEXUS_HEAD_PROVIDER, "capabilities", admitted)
            });
    };
    // An accepted withdrawal stays withdrawn even while the runner still
    // has the older item in its applied prompt. An unfiltered prior request
    // is not evidence that the runner can fetch the newly admitted set.
    let Some(capabilities) = item["params"]["capabilities"].as_array() else {
        return false;
    };
    capabilities
        .iter()
        .all(|capability| capability.as_str().is_some_and(admitted))
        && crate::fetch_plan::plan::composed_tools(plan, PLEXUS_HEAD_PROVIDER)
            .filter_map(|tool| tool["capabilities"].as_array())
            .flatten()
            .filter_map(Value::as_str)
            .filter(|tag| is_plexus_head_search_capability(tag))
            .all(admitted)
}

fn requests_any(
    selection: &HeadSelection,
    module: &str,
    filter: &str,
    admitted: impl Fn(&str) -> bool,
) -> bool {
    selection
        .runner_provider_request(module)
        .and_then(|request| request.params.get(filter)?.as_array())
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .any(admitted)
}

fn cerebellum_can_be_retained(plan: &Value, observations: &ProviderObservations) -> bool {
    // Validate the request, not just its last reply. A host on which only
    // browser_use was returned may now also return computer_use.
    let admitted = |name: &str| {
        is_cerebellum_head_tool(name)
            && matches!(
                observations.get(&cerebellum_head_observation(name)),
                Some(ProviderObservation::Available)
            )
    };
    let Some(item) = head_tool_item(plan, CEREBELLUM_HEAD_PROVIDER) else {
        // Tools that only programs call have a recorded request but no item.
        return HeadSelection::from_plan(plan)
            .ok()
            .flatten()
            .is_some_and(|selection| {
                requests_any(&selection, CEREBELLUM_HEAD_PROVIDER, "direct", admitted)
            });
    };
    let Some(direct) = item["params"]["direct"]
        .as_array()
        .filter(|names| !names.is_empty())
    else {
        return false;
    };
    direct
        .iter()
        .all(|tool| tool.as_str().is_some_and(admitted))
        && crate::fetch_plan::plan::composed_tool_names(plan, CEREBELLUM_HEAD_PROVIDER)
            .all(|name| direct.iter().any(|tool| tool == name))
}

pub(super) fn restores_removed_tools(row: Option<&JournalEntry>, old: &Value, new: &Value) -> bool {
    row.filter(|row| row.outcome == Some(Outcome::Accepted))
        .and_then(|row| row.removed_tools.as_ref())
        .is_some_and(|removed| {
            tools(new)
                .difference(&tools(old))
                .any(|tool| removed.contains(tool))
        })
}

/// Whether the runner's plan left out the tools that every head needs and the new one brings
/// them back: persona-base 1.4.0 took them from its heads (see `head_tool_groups`). Such a
/// head can't ask the person or delegate work, and nobody can shorten its wait, so the
/// change isn't left for the next prompt rebuild. The plan must list some tool of ours,
/// because an applied plan without a composition says nothing about its tools.
pub(super) fn restores_own_tools(applied: &Value, new: &Value) -> bool {
    const EVERY_HEAD: [&str; 3] = ["ask", "board", "work"];
    let own = |plan| -> BTreeSet<String> {
        crate::fetch_plan::plan::composed_tool_names(plan, CORE_PROVIDER)
            .map(str::to_owned)
            .collect()
    };
    let (applied, new) = (own(applied), own(new));
    !applied.is_empty()
        && EVERY_HEAD.iter().all(|tool| !applied.contains(*tool))
        && EVERY_HEAD.iter().all(|tool| new.contains(*tool))
}

#[cfg(test)]
mod core_identity_tests {
    use super::*;

    #[tokio::test]
    async fn catalog_state_recorded_drain_retains_plan_tools_past_absence_grace() {
        use crate::catalog_follower::raw_probe_fixture::{RawFallback, ACCEPTING, WARMING};
        use crate::fetch_plan::preflight::{missing_tool_provider_claim, MissingToolProviderClaim};

        let provider = "sample-reader";
        let item = json!({"provider":provider});
        let accepted = json!({"tool_items":[item], "system_text_items":[], "step_transform_items":[],
            "composition":{"providers":[{"provider":provider,"tools":[{"name":"read"}]}]}});
        let candidate = json!({"tool_items":[], "system_text_items":[], "step_transform_items":[],
            "composition":{"providers":[]}});
        let prior = PriorPlans {
            applied: &accepted,
            accepted: &accepted,
            applied_unknown: false,
        };
        let start = 1_000;
        let mut state = BTreeMap::new();
        retain_unavailable(&mut state, prior, &candidate, &Default::default(), start).unwrap();
        for body in [ACCEPTING, WARMING] {
            let modules = RawFallback::read_recorded_list(body).await;
            let missing = missing_tool_provider_claim(&modules, provider);
            // The recording includes a manifest tool role but no tool-provider/v1 capability.
            assert_eq!(missing, Some(MissingToolProviderClaim::Unready));
            let observations = [(provider.to_owned(), missing.unwrap().observation())].into();
            let (plan, retained) = retain_unavailable(
                &mut state,
                prior,
                &candidate,
                &observations,
                start + ABSENCE_GRACE_MS,
            )
            .unwrap();
            assert_eq!(plan["tool_items"], accepted["tool_items"]);
            assert_eq!(
                plan["composition"]["providers"],
                accepted["composition"]["providers"]
            );
            assert!(retained.contains(provider));
        }
    }

    fn core_plan(provider: &str) -> Value {
        json!({
            "tool_items":[{"provider":provider}],
            "system_text_items":[{"provider":provider}],
            "step_transform_items":[],
            "composition":{"providers":[{"provider":provider,"tools":[{"name":"example"}]}]}
        })
    }

    #[test]
    fn legacy_applied_core_does_not_duplicate_available_core() {
        let legacy = prefrontal_core::LEGACY_MODULE_ID;
        let applied = core_plan(legacy);
        let candidate = core_plan(CORE_PROVIDER);
        let mut state = [(
            legacy.into(),
            ProviderAbsence {
                absent_since_ms: Some(1),
                ..Default::default()
            },
        )]
        .into();
        let observations = [(CORE_PROVIDER.into(), ProviderObservation::Available)].into();
        let (fresh, retained) = retain_unavailable(
            &mut state,
            PriorPlans {
                applied: &applied,
                accepted: &candidate,
                applied_unknown: false,
            },
            &candidate,
            &observations,
            2,
        )
        .unwrap();
        assert_eq!(fresh["tool_items"], candidate["tool_items"]);
        assert_eq!(fresh["system_text_items"], candidate["system_text_items"]);
        assert!(retained.is_empty());
        assert!(state.is_empty());
    }

    #[test]
    fn unknown_applied_plan_preserves_withdrawal_but_clears_legacy_core() {
        let plan = core_plan(CORE_PROVIDER);
        let withdrawal = ProviderAbsence {
            absent_since_ms: Some(1),
            diagnostics: Some(ProviderDiagnostic {
                action: "allow_removal".into(),
                stage: "discovery".into(),
                reason: "rule=daemon_absence_grace".into(),
            }),
            ..Default::default()
        };
        let mut state = [
            ("withdrawn".into(), withdrawal.clone()),
            (prefrontal_core::LEGACY_MODULE_ID.into(), withdrawal.clone()),
        ]
        .into();
        let observations = [(CORE_PROVIDER.into(), ProviderObservation::Available)].into();
        retain_unavailable(
            &mut state,
            PriorPlans {
                applied: &plan,
                accepted: &plan,
                applied_unknown: true,
            },
            &plan,
            &observations,
            2,
        )
        .unwrap();
        assert_eq!(state, BTreeMap::from([("withdrawn".into(), withdrawal)]));
    }
}

#[cfg(test)]
mod codemode_tests {
    use super::*;

    #[test]
    fn runner_head_chat_gateway_item_uses_the_same_short_absence_grace() {
        let item =
            json!({"provider":"chat-provider", "params":{"capabilities":["chat-gateway/v1"]}});
        let accepted = json!({"tool_items":[item], "system_text_items":[], "step_transform_items":[],
            "composition":{"providers":[{"provider":"chat-provider","tools":[{"name":"chat_reply"}]}]}});
        let candidate = json!({"tool_items":[], "system_text_items":[], "step_transform_items":[],
            "composition":{"providers":[]}});
        let mut state = BTreeMap::new();
        let prior = PriorPlans {
            applied: &accepted,
            accepted: &accepted,
            applied_unknown: false,
        };
        for now in [1_000, 1_000 + ABSENCE_GRACE_MS - 1] {
            let (plan, _) =
                retain_unavailable(&mut state, prior, &candidate, &Default::default(), now)
                    .unwrap();
            assert_eq!(plan["tool_items"], json!([item]));
        }
        let (plan, _) = retain_unavailable(
            &mut state,
            prior,
            &candidate,
            &Default::default(),
            1_000 + ABSENCE_GRACE_MS,
        )
        .unwrap();
        assert_eq!(plan["tool_items"], json!([]));
        let observations = [(
            "chat-provider".into(),
            ProviderObservation::Refused {
                stage: "composition",
                error: "rule=multiple_capability_declarers".into(),
            },
        )]
        .into_iter()
        .collect();
        let (plan, _) =
            retain_unavailable(&mut state, prior, &candidate, &observations, 1_001).unwrap();
        assert_eq!(plan["tool_items"], json!([]));
    }

    #[test]
    fn runner_head_codemode_item_survives_short_absence_and_inconclusive_catalogs() {
        let item = json!({"provider":"replaceable-program-provider","optional":true,
            "params":{"capabilities":["basal:codemode/v1"]}});
        let accepted = json!({"tool_items":[item], "system_text_items":[item], "step_transform_items":[],
            "composition":{"providers":[{"provider":"replaceable-program-provider","tools":[{"name":"codemode"}]}]}});
        let candidate = json!({"tool_items":[], "system_text_items":[], "step_transform_items":[],
            "composition":{"providers":[]}});
        let mut state = BTreeMap::new();
        let start = 1_000;
        let prior = PriorPlans {
            applied: &accepted,
            accepted: &accepted,
            applied_unknown: false,
        };
        for now in [start, start + ABSENCE_GRACE_MS - 1] {
            let (retained, _) =
                retain_unavailable(&mut state, prior, &candidate, &Default::default(), now)
                    .unwrap();
            assert_eq!(retained["tool_items"], json!([item]));
            assert_eq!(retained["system_text_items"], json!([item]));
        }
        let (removed, _) = retain_unavailable(
            &mut state,
            prior,
            &candidate,
            &Default::default(),
            start + ABSENCE_GRACE_MS,
        )
        .unwrap();
        assert_eq!(removed["tool_items"], json!([]));
        assert_eq!(removed["system_text_items"], json!([]));
        let observations = [(
            "replaceable-program-provider".into(),
            ProviderObservation::Unavailable {
                stage: "tool.catalog",
                error: "module_warming".into(),
            },
        )]
        .into_iter()
        .collect();
        let (retained, _) = retain_unavailable(
            &mut state,
            prior,
            &candidate,
            &observations,
            start + ABSENCE_GRACE_MS + 1,
        )
        .unwrap();
        assert_eq!(retained["tool_items"], json!([item]));
        assert_eq!(retained["system_text_items"], json!([item]));
        assert!(retained["tool_items"][0].get("preset").is_none());
    }
}
