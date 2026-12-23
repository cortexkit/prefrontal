use super::{
    baseline, error, invalid_reply, record_baseline, refresh_policy_request,
    same_rendered_tool_items, FinishedPass, Pass, Policy, PolicyReply, RefreshAction, ReplyMode,
    RunnerHeadPort,
};
use prefrontal_core_store::runner_head_typed::{
    same_joined_system_text, Baseline, NextViewPolicy, NextViewState, Outcome, ToolDefinitions,
};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

const MS_PER_HOUR: f64 = 3_600_000.0;

#[derive(Clone, Copy, Default)]
pub enum PlanWait {
    #[default]
    FreePoints,
    AfterMs(i64),
    EndNow,
}

impl PlanWait {
    pub fn from_settings(settings: &Value) -> Self {
        if settings["plans"]["apply_at_next_view"] == false {
            return Self::FreePoints;
        }
        let hours = settings["plans"]["apply_at_next_view_after_hours"]
            .as_f64()
            .unwrap_or(6.0);
        Self::AfterMs((hours * MS_PER_HOUR).ceil() as i64)
    }

    pub(super) fn deadline(self, since: Option<i64>) -> Option<i64> {
        match self {
            Self::AfterMs(ms) => since.map(|since| since.saturating_add(ms)),
            _ => None,
        }
    }

    pub(super) fn starts_at_next_view(self) -> bool {
        matches!(self, Self::EndNow | Self::AfterMs(0))
    }
}

struct Surfaces {
    tools: bool,
    system_text: bool,
}

impl Surfaces {
    const ALL: Self = Self {
        tools: true,
        system_text: true,
    };
}

fn touched(
    pass: &Pass<'_>,
    applied: &Value,
    pending: &Value,
    tools: Option<(&ToolDefinitions, &ToolDefinitions)>,
    pending_text: Option<&Value>,
) -> Surfaces {
    if pass.head.details.applied_plan_unknown {
        return Surfaces::ALL;
    }
    let both_absent = |member: &str| {
        [applied, pending].iter().all(|plan| {
            let items = &plan[member];
            items.is_null() || items.as_array().is_some_and(Vec::is_empty)
        })
    };
    // Missing snapshots can't prove a surface is unchanged, even if the plan
    // still names the same providers (their catalogs may have changed).
    Surfaces {
        tools: !both_absent("tool_items")
            && !(tools.is_some_and(|(before, after)| before == after)
                && same_rendered_tool_items(&applied["tool_items"], &pending["tool_items"])),
        system_text: !both_absent("system_text_items")
            && pending_text.and_then(|text| same_joined_system_text(&pass.applied_text, text))
                != Some(true),
    }
}

fn next_view_rungs(baseline: &Baseline) -> Surfaces {
    let declares = |surface: &str| {
        baseline
            .extensions
            .get("rungs")
            .and_then(|rungs| rungs[surface].as_array())
            .is_some_and(|rungs| {
                rungs
                    .iter()
                    .any(|rung| rung == cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW)
            })
    };
    Surfaces {
        tools: declares("tools"),
        system_text: declares("system_text"),
    }
}

/// Whether the session takes plan changes only at once. Its runner refuses every
/// waiting policy, because the agent has no later point at which its prompt cache
/// is rebuilt anyway. An unread baseline proves nothing.
pub(super) fn only_at_once(baseline: Option<&Baseline>) -> bool {
    baseline
        .and_then(|baseline| baseline.extensions.get("rungs"))
        .and_then(Value::as_object)
        .is_some_and(|surfaces| {
            !surfaces.is_empty()
                && surfaces.values().all(|rungs| {
                    rungs.as_array().is_some_and(|rungs| {
                        !rungs.is_empty()
                            && rungs
                                .iter()
                                .all(|rung| rung == cortexkit_role_llm_runner::rungs::IMMEDIATELY)
                    })
                })
        })
}

pub(super) fn require_declared(baseline: &Baseline) -> Result<(), ErrorBody> {
    let rungs = next_view_rungs(baseline);
    if rungs.tools || rungs.system_text {
        Ok(())
    } else {
        Err(unsupported(false))
    }
}

pub(super) fn unsupported(runner_asked: bool) -> ErrorBody {
    let error = ErrorBody::new(
        "next_view_unsupported",
        "This runner can't apply a plan at the next context reduction right now, so the plan stays waiting. Use Apply now, or let it apply by itself when its wait ends.",
    );
    if runner_asked {
        error.with_detail(json!({"runner_asked":true}))
    } else {
        error
    }
}

fn check_policy(policy: Policy, reply: ReplyMode) -> Result<Policy, ErrorBody> {
    if reply.explicit_next_view() && policy != Policy::OnNextView {
        Err(unsupported(false))
    } else {
        Ok(policy)
    }
}

fn select_policy(baseline: &Baseline, surfaces: Surfaces) -> Policy {
    let rungs = next_view_rungs(baseline);
    if (rungs.tools || rungs.system_text)
        && (!surfaces.tools || rungs.tools)
        && (!surfaces.system_text || rungs.system_text)
    {
        Policy::OnNextView
    } else {
        Policy::Immediately
    }
}

pub(super) async fn initial_policy(
    pass: &mut Pass<'_>,
    port: &dyn RunnerHeadPort,
    applied: &Value,
    candidate: &Value,
    candidate_tools: Option<&ToolDefinitions>,
    candidate_text: Option<&Value>,
    reply: ReplyMode,
) -> Result<Policy, ErrorBody> {
    if !reply.explicit_next_view() && pass.head.reservation.is_none() {
        // A zero wait needs the session's supported policies even if this
        // is the first refresh and we haven't read its baseline before.
        record_baseline(pass, baseline(port).await?)?;
    }
    let before = pass
        .store
        .runner_head_tool_snapshot(
            &pass.binding.agent_id,
            pass.head.observed_applied_generation(),
        )
        .map_err(error)?;
    let surfaces = touched(
        pass,
        applied,
        candidate,
        before.as_ref().zip(candidate_tools),
        candidate_text,
    );
    let policy = pass
        .head
        .details
        .baseline
        .as_ref()
        .map_or(Policy::Immediately, |baseline| {
            select_policy(baseline, surfaces)
        });
    check_policy(policy, reply)
}

pub(super) fn reserved_supports_next_view(
    pass: &Pass<'_>,
    plan: &Value,
    generation: i64,
) -> Result<bool, ErrorBody> {
    let Some(base) = &pass.head.details.baseline else {
        return Ok(false);
    };
    Ok(select_policy(
        base,
        retained_surfaces(
            pass,
            base.applied_generation,
            plan,
            generation,
            Some(&pass.current_text),
        )?,
    ) == Policy::OnNextView)
}

fn retained_surfaces(
    pass: &Pass<'_>,
    applied_generation: i64,
    plan: &Value,
    generation: i64,
    text: Option<&Value>,
) -> Result<Surfaces, ErrorBody> {
    if pass.head.details.applied_plan_unknown {
        return Ok(Surfaces::ALL);
    }
    let applied = pass.applied_body()?;
    let tools = pass
        .store
        .runner_head_tool_snapshots(&pass.binding.agent_id, applied_generation, generation)
        .map_err(error)?;
    Ok(touched(
        pass,
        &applied,
        plan,
        tools.as_ref().map(|(before, after)| (before, after)),
        text,
    ))
}

pub(super) fn pending_supports_next_view(
    pass: &Pass<'_>,
    applied: &Value,
    pending: &Value,
    tools: Option<&(ToolDefinitions, ToolDefinitions)>,
    text: &Value,
) -> bool {
    pass.head.details.baseline.as_ref().is_some_and(|base| {
        let surfaces = touched(
            pass,
            applied,
            pending,
            tools.map(|(before, after)| (before, after)),
            Some(text),
        );
        select_policy(base, surfaces) == Policy::OnNextView
    })
}

/// Change only the runner's accepted generation, not a newer refused request.
pub(super) async fn promote(
    pass: &mut Pass<'_>,
    port: &dyn RunnerHeadPort,
    wait: PlanWait,
    reply: ReplyMode,
    now: i64,
) -> Result<Option<FinishedPass>, ErrorBody> {
    if matches!(wait, PlanWait::FreePoints)
        && !pass
            .head
            .details
            .next_view_policy
            .is_some_and(|change| change.state == NextViewState::RetryFallback)
    {
        return Ok(None);
    }
    let Some(base) = &pass.head.details.baseline else {
        return Ok(None);
    };
    let Some(pending) = &base.pending else {
        return Ok(None);
    };
    let generation = pending.generation;
    let attempted = pass
        .head
        .details
        .next_view_policy
        .filter(|change| change.generation == generation);
    if !pending.policy.known().is_some_and(Policy::is_free_point)
        || attempted.is_some_and(|change| change.state != NextViewState::RetryFallback)
        || generation <= base.applied_generation
        || base.accepted_generation != Some(generation)
    {
        return Ok(None);
    }
    let waiting = pass.visible_waiting()?;
    if waiting.newest() != Some(generation)
        || (attempted.is_none()
            && !matches!(wait, PlanWait::EndNow)
            && !wait
                .deadline(waiting.requested_since())
                .is_some_and(|at| now >= at))
    {
        return Ok(None);
    }
    let row = if let Some(row) = waiting.row {
        row.clone()
    } else {
        let Some(row) = pass
            .store
            .typed_runner_head_journal(&pass.binding.agent_id, generation)
            .map_err(error)?
        else {
            return Ok(None);
        };
        row
    };
    if row.outcome != Some(Outcome::Accepted) || !row.policy.is_some_and(Policy::is_free_point) {
        return Ok(None);
    }

    let mut policy = if let Some(attempted) = attempted {
        attempted.policy
    } else {
        let archived_text;
        let text = if let Some(archived) = &row.archived {
            archived_text = pass
                .store
                .read_runner_head_text(&archived.snapshot)
                .map_err(error)?;
            archived_text.as_ref()
        } else {
            Some(&pass.current_text)
        };
        let surfaces = retained_surfaces(
            pass,
            base.applied_generation,
            &pass.binding.plan,
            generation,
            text,
        )?;
        select_policy(base, surfaces)
    };
    check_policy(policy, reply)?;
    let mut result = send_policy(port, generation, policy).await;
    if policy == Policy::OnNextView && result.as_ref().is_err_and(rung_unsupported) {
        if reply.explicit_next_view() {
            // The runner did not promote the plan. Automatic expiry can still
            // try later, using the original waiting policy and deadline.
            return Err(unsupported(true));
        }
        policy = Policy::Immediately;
        pass.head.details.next_view_policy = Some(NextViewPolicy {
            generation,
            policy,
            state: NextViewState::RetryFallback,
        });
        pass.save(None, now)?;
        log_fallback(&pass.binding.agent_id, generation);
        result = send_policy(port, generation, policy).await;
    }
    if let Err(failure) = &result {
        if matches!(
            failure.code.as_str(),
            "rung_unsupported" | "pending_superseded" | "already_applied"
        ) {
            pass.head.details.next_view_policy = Some(NextViewPolicy {
                generation,
                policy,
                state: NextViewState::Refused,
            });
            pass.save(None, now)?;
        }
    }
    let raw = result?;
    pass.head.details.next_view_policy = Some(NextViewPolicy {
        generation,
        policy,
        state: NextViewState::Accepted,
    });
    let mut finished = pass.finish(reply, RefreshAction::Sent, None, None, now)?;
    if let Some(reply) = &mut finished.reply {
        reply.status["generation"] = json!(generation);
        reply.status["outcome"] = json!(Outcome::Accepted);
        reply.status["policy"] = json!(policy);
        reply.status["reply"] = raw;
        reply.status["reply"]["applies_from_next_run"] = json!(policy == Policy::Immediately);
    }
    Ok(Some(finished))
}

async fn send_policy(
    port: &dyn RunnerHeadPort,
    generation: i64,
    policy: Policy,
) -> Result<Value, ErrorBody> {
    let request = refresh_policy_request(
        generation as u64,
        policy.as_str(),
        format!("head-refresh-next-view:{generation}:{}", policy.as_str()),
    );
    let raw = port.call("session.refresh_policy", json!(request)).await?;
    let answer: PolicyReply = serde_json::from_value(raw.clone()).map_err(invalid_reply)?;
    if answer.pending.generation != request.generation || answer.pending.policy != request.policy {
        return Err(invalid_reply(
            "session.refresh_policy answered for a different generation or policy than the one sent",
        ));
    }
    Ok(raw)
}

pub(super) fn rung_unsupported(error: &ErrorBody) -> bool {
    error.code == "rung_unsupported"
}

pub(super) fn log_fallback(agent: &str, generation: i64) {
    tracing::warn!(
        agent,
        generation,
        "runner refused on_next_view although the session declared it; sending immediately instead"
    );
}
