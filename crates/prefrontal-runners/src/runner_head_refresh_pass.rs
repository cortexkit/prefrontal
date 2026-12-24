use super::*;
use prefrontal_core_store::runner_head_typed::{
    conversion::ConversionState, pending_policy, Waiting,
};

pub const CONVERSION_IN_PROGRESS: &str = "Prefrontal is still converting this agent's stored plan state after an upgrade. Try again in a few seconds.";
pub const CONVERSION_BLOCKED: &str = "This agent's stored plan state couldn't be converted after an upgrade, so its plan won't refresh. It keeps its current plan, and prefrontal's self-check reports the agent.";

/// How long a refresh waits for the startup converter to finish this agent before refusing.
/// The converter runs once at startup, so a longer wait means it stalled; polling it without
/// a bound would hold the caller forever and read the store many times a second.
const CONVERSION_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
const CONVERSION_POLL: std::time::Duration = std::time::Duration::from_millis(100);

pub(super) fn conversion_refusal(state: ConversionState) -> Option<ErrorBody> {
    let (code, message) = match state {
        ConversionState::Converted => return None,
        ConversionState::InProgress => {
            ("runner_head_conversion_in_progress", CONVERSION_IN_PROGRESS)
        }
        ConversionState::Blocked => ("runner_head_conversion_blocked", CONVERSION_BLOCKED),
    };
    Some(ErrorBody::new(code, message))
}

pub async fn require_converted(store: &AlfonsoCoreStore, agent: &str) -> Result<(), ErrorBody> {
    let deadline = tokio::time::Instant::now() + CONVERSION_WAIT;
    loop {
        match store.runner_head_conversion_state(agent).map_err(error)? {
            Some(ConversionState::InProgress) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(CONVERSION_POLL).await
            }
            Some(state) => return conversion_refusal(state).map_or(Ok(()), Err),
            None => return Err(stale_binding()),
        }
    }
}

pub(super) fn stale_binding() -> ErrorBody {
    ErrorBody::new(
        "runner_head_refresh_changed",
        "The agent's session or plan changed while this refresh was being prepared. Read the current state and try again.",
    )
}

pub(super) fn head_for(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
) -> Result<TypedHead, ErrorBody> {
    store
        .typed_runner_head_for(binding)
        .map_err(error)?
        .ok_or_else(stale_binding)
}

pub(super) struct Pass<'a> {
    pub store: &'a AlfonsoCoreStore,
    pub binding: RunnerHeadBinding,
    pub expected: TypedHead,
    pub head: HeadState,
    pub row: Option<JournalEntry>,
    pub applied_text: Value,
    pub current_text: Value,
}

impl<'a> Pass<'a> {
    pub fn load(
        store: &'a AlfonsoCoreStore,
        binding: &RunnerHeadBinding,
    ) -> Result<Self, ErrorBody> {
        let expected = head_for(store, binding)?;
        let head = expected.state.clone();
        let row = head
            .reservation
            .as_ref()
            .map(|r| store.typed_runner_head_journal(&binding.agent_id, r.generation))
            .transpose()
            .map_err(error)?
            .flatten();
        let applied_text = store
            .read_runner_head_text(&head.applied_system_text)
            .map_err(error)?
            .unwrap_or(Value::Null);
        let current_text = match &row {
            Some(row) if row.snapshot == head.applied_system_text => applied_text.clone(),
            Some(row) => store
                .read_runner_head_text(&row.snapshot)
                .map_err(error)?
                .unwrap_or(Value::Null),
            None => Value::Null,
        };
        Ok(Self {
            store,
            binding: binding.clone(),
            expected,
            head,
            row,
            applied_text,
            current_text,
        })
    }

    pub fn reload(&mut self) -> Result<(), ErrorBody> {
        *self = Self::load(self.store, &self.binding)?;
        Ok(())
    }

    /// A refused refresh does not change the text the runner last accepted.
    /// Its journal row can be newer than the accepted snapshot, which is then archived.
    pub fn last_sent_snapshot(&self) -> Result<TextSnapshot, ErrorBody> {
        let agent = &self.binding.agent_id;
        let generation = self
            .store
            .typed_runner_head_latest_accepted(agent)
            .map_err(error)?
            .max(self.head.details.observed_generation);
        let Some(generation) = generation.filter(|&g| g > self.head.observed_applied_generation())
        else {
            return Ok(self.head.applied_system_text.clone());
        };
        let archived;
        let row = match self.row.as_ref().filter(|row| row.generation == generation) {
            Some(row) => Some(row),
            None => {
                archived = self
                    .store
                    .typed_runner_head_journal(agent, generation)
                    .map_err(error)?;
                archived.as_ref()
            }
        };
        Ok(row.map_or(TextSnapshot::Unavailable, |row| {
            if let Some(archived) = &row.archived {
                archived.snapshot.clone()
            } else {
                row.snapshot.clone()
            }
        }))
    }

    pub fn save(&mut self, text: Option<&PreparedText>, now: i64) -> Result<(), ErrorBody> {
        if self.expected.state != self.head {
            if !self
                .store
                .record_typed_runner_head_state(
                    &self.binding,
                    &self.expected.state,
                    &self.head,
                    text,
                    now,
                )
                .map_err(error)?
            {
                // Baseline resolution can reduce a proposed state change to a no-op.
                if head_for(self.store, &self.binding)? != self.expected {
                    return Err(stale_binding());
                }
            }
            self.reload()?;
        }
        Ok(())
    }

    pub fn applied_body(&self) -> Result<Value, ErrorBody> {
        if let Some(key) = self.applied_key()? {
            if let Some(body) = self
                .store
                .runner_head_plan_comparison_body(&key)
                .map_err(error)?
            {
                return Ok(body);
            }
        }
        PreparedPlan::comparison_body(&self.binding.plan).map_err(error)
    }

    fn applied_key(&self) -> Result<Option<String>, ErrorBody> {
        let Some(generation) = self.head.applied_ref else {
            return Ok(None);
        };
        Ok(self
            .store
            .typed_runner_head_journal(&self.binding.agent_id, generation)
            .map_err(error)?
            .and_then(|row| row.plan_key))
    }

    pub fn matches_applied(&self, key: &str, identity: &str) -> Result<Option<bool>, ErrorBody> {
        self.store
            .runner_head_matches_applied(&self.binding.agent_id, &self.head, key, identity)
            .map_err(error)
    }

    pub fn pending_policy(&self) -> Option<&str> {
        pending_policy(&self.head, self.row.as_ref()?)
    }
}

impl Pass<'_> {
    pub fn waiting(&self) -> Result<Waiting<'_>, ErrorBody> {
        self.waiting_including_options(true)
    }

    // Configuration shows whether the runner accepted the saved options.
    // Refresh and flush still count those requests when deciding what to retry
    // and which accepted plans the runner still needs to apply.
    pub(super) fn visible_waiting(&self) -> Result<Waiting<'_>, ErrorBody> {
        self.waiting_including_options(false)
    }

    fn waiting_including_options(&self, include_options: bool) -> Result<Waiting<'_>, ErrorBody> {
        self.store
            .runner_head_waiting(
                &self.binding.agent_id,
                &self.head,
                self.row.as_ref(),
                &self.applied_text,
                &self.current_text,
                include_options,
            )
            .map_err(error)
    }

    pub fn observe_wait_clock(&mut self) -> Result<(), ErrorBody> {
        let waiting = self.waiting()?;
        self.head.details.unapplied_since_ms = waiting
            .since()
            .into_iter()
            .chain(self.head.details.system_text_deferred_since_ms)
            .min();
        Ok(())
    }

    pub fn acknowledge(
        &mut self,
        row: &JournalEntry,
        outcome: Outcome,
        plan: Option<&Value>,
        reply: Option<Value>,
        refused_runner_capabilities: Option<Value>,
        now: i64,
    ) -> Result<(), ErrorBody> {
        let prepared = plan
            .map(|plan| PreparedPlan::new(row.plan_identity.as_deref().unwrap_or_default(), plan))
            .transpose()
            .map_err(error)?;
        let runner_accepted = reply
            .as_ref()
            .filter(|_| outcome == Outcome::Refused)
            .and_then(stale_accepted_generation);
        if !self
            .store
            .acknowledge_typed_runner_head_refresh_above(
                &self.binding,
                row.generation,
                Acknowledgement {
                    outcome,
                    reply,
                    refused_runner_capabilities,
                    accepted_plan: prepared.as_ref(),
                    head_change: Some((&self.expected.state, &self.head)),
                },
                runner_accepted,
                now,
            )
            .map_err(error)?
        {
            return Err(stale_binding());
        }
        if let (Some(prepared), Some(plan)) = (prepared, plan) {
            self.binding.plan = plan.clone();
            self.binding.plan_identity = prepared.identity().to_owned();
        }
        self.reload()
    }
}

#[derive(Clone, Copy)]
pub(super) enum ReplyMode {
    Full,
    None,
    Flush(Policy),
}

impl ReplyMode {
    pub(super) fn explicit_next_view(self) -> bool {
        matches!(self, Self::Flush(Policy::OnNextView))
    }
}

#[derive(Debug)]
pub(super) struct FinishedPass {
    pub generation: Option<i64>,
    pub action: RefreshAction,
    pub reply: Option<RefreshOutcome>,
}

impl FinishedPass {
    pub(super) fn into_reply(self) -> RefreshOutcome {
        self.reply.expect("a full refresh reply was requested")
    }
}

impl Pass<'_> {
    pub(super) fn already_pending(
        &mut self,
        mode: ReplyMode,
        plan_key: &str,
        fingerprints: Option<&CatalogFingerprints>,
        now: i64,
    ) -> Result<Option<FinishedPass>, ErrorBody> {
        let ReplyMode::Flush(policy) = mode else {
            return Ok(None);
        };
        let Some(baseline) = &self.head.details.baseline else {
            return Ok(None);
        };
        let Some(pending) = baseline.pending.as_ref().filter(|pending| {
            pending.generation > baseline.applied_generation
                && Some(pending.generation) == baseline.accepted_generation
                && (pending.policy.known() == Some(policy)
                    || (mode.explicit_next_view()
                        && pending.policy.known() == Some(Policy::Immediately)))
        }) else {
            return Ok(None);
        };
        let generation = pending.generation;
        // A refusal can leave the preceding accepted generation pending at the runner.
        let archived;
        let row = if let Some(row) = self.row.as_ref().filter(|r| r.generation == generation) {
            Some(row)
        } else {
            archived = self
                .store
                .typed_runner_head_journal(&self.binding.agent_id, generation)
                .map_err(error)?;
            archived.as_ref()
        };
        let Some(row) = row.filter(|r| {
            r.outcome == Some(Outcome::Accepted)
                && r.plan_key.as_deref() == Some(plan_key)
                && !fingerprints_differ(r.fingerprints.as_ref(), fingerprints)
        }) else {
            return Ok(None);
        };
        let reply = row.effects.reply.as_ref().unwrap_or(&Value::Null);
        let run_in_progress = baseline
            .extensions
            .get("run_in_progress")
            .and_then(Value::as_bool)
            .or_else(|| reply["run_in_progress"].as_bool())
            .unwrap_or(false);
        let already_immediate =
            mode.explicit_next_view() && pending.policy.known() == Some(Policy::Immediately);
        let applies_from_next_run = if already_immediate {
            true
        } else if reply["pending"]["policy"] == policy.as_str() {
            reply["applies_from_next_run"]
                .as_bool()
                .unwrap_or(reply["pending"]["generation"].as_i64() == Some(generation))
        } else {
            policy == Policy::Immediately
        };
        let urgency_cause = if already_immediate && row.policy == Some(Policy::Immediately) {
            row.request.as_ref().and_then(|r| r.urgency_cause.clone())
        } else {
            None
        };
        let applied = baseline.applied_generation;
        let mut finished = self.finish(mode, RefreshAction::AlreadyPending, None, None, now)?;
        finished.generation = Some(generation);
        if let Some(reply) = &mut finished.reply {
            reply.status["generation"] = json!(generation);
            if mode.explicit_next_view() && applies_from_next_run {
                reply.status["urgency_cause"] = json!(urgency_cause);
            }
            reply.status["reply"] = json!({
                "applied_generation": applied,
                "run_in_progress": run_in_progress,
                "applies_from_next_run": applies_from_next_run,
            });
        }
        Ok(Some(finished))
    }

    pub(super) fn finish(
        &mut self,
        mode: ReplyMode,
        action: RefreshAction,
        owner_notice: Option<String>,
        text: Option<&PreparedText>,
        now: i64,
    ) -> Result<FinishedPass, ErrorBody> {
        self.save(text, now)?;
        let reply = match mode {
            ReplyMode::Full | ReplyMode::Flush(_) => Some(RefreshOutcome {
                status: self.status()?,
                owner_notice,
                action,
            }),
            ReplyMode::None => None,
        };
        Ok(FinishedPass {
            generation: self.row.as_ref().map(|row| row.generation),
            action,
            reply,
        })
    }

    // A replay still logs its result when nobody needs the refresh reply.
    pub(super) fn sent_log_fields(&self) -> Value {
        let details = &self.head.details;
        json!({
            "generation": self.row.as_ref().map(|row| row.generation),
            "policy": self.pending_policy(),
            "baseline": details.baseline,
            "urgency_cause": self.row.as_ref().and_then(|row| row.request.as_ref()?.urgency_cause.as_deref()),
            "unapplied_since_ms": details.unapplied_since_ms,
        })
    }

    // The refresh operation and watcher still use their existing response fields.
    // Project only for the response; all decisions and writes use the typed rows.
    pub fn status(&self) -> Result<Value, ErrorBody> {
        let mut status = serde_json::to_value(&self.head.details).map_err(error)?;
        if self.head.details.applied_plan_unknown {
            status["applied_plan_assumed"] = json!(true);
        }
        status["applied_generation"] = json!(self.head.applied_ref);
        status["applied_system_text"] = self.applied_text.clone();
        status["applied_plan"] = self.applied_body()?;
        status["history"] = json!(self.store.typed_runner_head_history(&self.binding.agent_id, None, HISTORY_LIMIT as u32).map_err(error)?.iter().rev().map(|entry| {
            let p = &entry.projection;
            json!({"generation":entry.generation,"requested_at_ms":p.requested_at_ms,"deferred_at_ms":p.deferred_at_ms,
                "outcome":p.outcome,"policy":p.policy,"original_send_policy":p.original_send_policy,"plan_identity":p.plan_identity})
        }).collect::<Vec<_>>());
        status["history_pending"] = self.waiting()?.history.map_or(Value::Null, |h| json!({"generation":h.generation,"outcome":"accepted","count":h.count,"policy":h.policy,"requested_at_ms":h.requested_at_ms,"deferred_at_ms":h.deferred_at_ms}));
        if let Some(row) = &self.row {
            status["generation"] = json!(row.generation);
            status["outcome"] = json!(row.outcome);
            status["plan_identity"] = json!(row.plan_identity);
            status["policy"] = json!(self.pending_policy());
            status["original_send_policy"] = json!(row.original_send_policy);
            if let Some(policy) = row.previous_policy {
                status["policy_escalation"] = json!({"previous_policy":policy});
            }
            status["provider_fingerprints"] = json!(row.fingerprints);
            status["requested_at_ms"] = json!(row.requested_at_ms);
            status["deferred_at_ms"] = json!(row.deferred_at_ms);
            status["removed_tools"] = json!(row.removed_tools);
            status["system_text"] = self.current_text.clone();
            if row.snapshot == TextSnapshot::Unavailable {
                status["system_text_unavailable"] = json!(true);
            }
            if row.outcome == Some(Outcome::Accepted)
                && row.plan_identity.as_deref() == Some(&self.binding.plan_identity)
            {
                status["plan"] = self.binding.plan.clone();
            }
            let object = status.as_object_mut().expect("head details are an object");
            if let Some(request) = &row.request {
                object.extend(
                    serde_json::to_value(request)
                        .map_err(error)?
                        .as_object()
                        .expect("request fields")
                        .clone(),
                );
            }
            object.extend(
                serde_json::to_value(&row.effects)
                    .map_err(error)?
                    .as_object()
                    .expect("reply fields")
                    .clone(),
            );
        }
        let providers = self
            .store
            .typed_runner_head_provider_absence(&self.binding.agent_id)
            .map_err(error)?;
        status["provider_absent_since_ms"] = json!(providers
            .iter()
            .filter(|(_, row)| row.removal().is_none())
            .filter_map(|(p, row)| Some((p, row.absent_since_ms?)))
            .collect::<BTreeMap<_, _>>());
        status["provider_refresh_diagnostics"] = json!(providers
            .iter()
            .filter_map(|(p, row)| Some((p, row.diagnostics.as_ref()?)))
            .collect::<BTreeMap<_, _>>());
        Ok(status)
    }
}
