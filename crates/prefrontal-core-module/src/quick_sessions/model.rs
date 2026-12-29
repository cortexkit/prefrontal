//! Changing the model of a quick session that already runs.
use super::*;
use prefrontal_base::runner_head::{declares_group, model_moment::ModelMoment};

use cortexkit_role_llm_runner::{
    capabilities::{HEAD_SELECTION, SESSION_CHANGE},
    rungs,
    session_change::RefreshRequest,
};

/// What a runner has to declare before it can take another model in a session.
pub(super) const CHANGE_GROUPS: &[&str] = &[HEAD_SELECTION, SESSION_CHANGE];

pub(super) enum ChangeError {
    /// The runner took nothing.
    Refused(ErrorBody),
    /// The runner already took a change with this generation or a later one.
    Stale(u64),
    /// Nobody knows whether the runner took it. The same request may go again.
    Uncertain,
}

/// The plan that a runner took, or may have taken.
pub(super) struct Sent {
    pub(super) plan_id: Option<String>,
    pub(super) generation: u64,
    pub(super) model_from: Option<String>,
}

/// The session `row` with another model.
pub(super) fn with_model(row: &StoredSession, model: &ModelRef) -> StoredSession {
    let mut next = row.clone();
    next.model_provider = model.provider.clone();
    next.model_id = model.model.clone();
    next.model_variant = model.variant.clone();
    next.model_service_tier = stored_tier(model);
    next
}

/// The number as the store keeps it.
fn stored_generation(generation: u64) -> i64 {
    i64::try_from(generation).unwrap_or(i64::MAX)
}

impl Service {
    /// The row changes only after the runner takes the new plan.
    pub(super) async fn set_model(&self, mut params: Value, port: &dyn SessionPort) -> Reply {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct SetModel {
            id: String,
            model: ModelRef,
        }
        let invalid_moment = || {
            ErrorBody::new("invalid_params", "Send id and model, and optionally model_from (next_step or next_run) and a non-empty model_basis only with next_step.")
        };
        let moment = ModelMoment::take(&mut params).map_err(|_| invalid_moment())?;
        let invalid = || {
            if moment.is_some() {
                invalid_moment()
            } else {
                refusal("invalid_params")
            }
        };
        let input: SetModel = serde_json::from_value(params).map_err(|_| invalid())?;
        if !input.model.is_valid() {
            return Err(invalid());
        }
        // A deletion takes the same lock, so it can't start in between.
        let _session = self.lock("session", &input.id).await;
        let shown = self.changeable(&input.id)?;
        let mut row = shown.clone();
        let open = self
            .store
            .open_quick_session_changes(Some(&input.id))
            .map_err(store_error)?;
        let mut after = None;
        let mut not_taken = Vec::new();
        for change in &open {
            match self.settle_change(&row, change, port).await? {
                ChangeFate::Taken(_) => {}
                ChangeFate::NotTaken
                    if port.now_ms().saturating_sub(change.generation)
                        >= lost_changes::BEFORE_BELIEVING_A_NO.as_millis() as i64 =>
                {
                    not_taken.push(change);
                }
                // A new choice that never reaches the runner can't prevent the
                // earlier one from arriving. Keep asking the runner about that
                // generation until its answer can be trusted.
                ChangeFate::NotTaken | ChangeFate::Unknown => {
                    return Err(refusal("change_unconfirmed"));
                }
            }
            after = Some(change.generation);
            row = self.changeable(&input.id)?;
        }
        let next = with_model(&row, &input.model);

        let refuse = |error| selection_facts(keeps_its_model(error), &next.harness, &next.model_id);
        port.offered(&next).await.map_err(refuse)?;
        // Nobody keeps the plan of an open session, so compose it anew. The
        // same model goes to the runner, too: a person can have picked another
        // one in the harness since.
        let plan = port.prepare(&next, CHANGE_GROUPS).await.map_err(refuse)?;
        let send_moment =
            if moment.is_some() && supports_model_moment(&row, port).await.unwrap_or(false) {
                moment.as_ref()
            } else {
                None
            };
        // Even after the grace period, send a higher generation so the runner
        // refuses an earlier choice that arrives after the new one.
        for change in not_taken {
            self.forget_change(&row, Some(&change.plan_id), port)?;
        }
        let sent = self
            .send_change(&next, plan, after, send_moment, port)
            .await?;
        self.finish_change(&row, &next, &sent, port)?;
        let changed = row_model(&shown).selection() != row_model(&next).selection();
        let mut reply = json!({"session": self.listed(&next.id, port)?, "changed": changed});
        if moment.is_some() {
            model_moment::write_reply(&mut reply, send_moment.and(sent.model_from.as_deref()));
        }
        Ok(reply)
    }

    pub(super) async fn model_change_costs(&self, params: Value, port: &dyn SessionPort) -> Reply {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Costs {
            id: String,
            model: ModelRef,
        }
        let input: Costs = serde_json::from_value(params).map_err(|_| refusal("invalid_params"))?;
        if !input.model.is_valid() {
            return Err(refusal("invalid_params"));
        }
        let row = self.changeable(&input.id)?;
        let mut reply = if supports_model_moment(&row, port).await? {
            port.model_change_read(
                &row,
                model_moment::COSTS,
                json!({"model": input.model.selection()}),
            )
            .await?
        } else {
            model_moment::unsupported_costs(&row_model(&row), &input.model)
        };
        if !reply.is_object() {
            return Err(refusal("host_unavailable"));
        }
        reply["id"] = json!(input.id);
        Ok(reply)
    }

    /// The session `id`, unless it's being deleted.
    fn changeable(&self, id: &str) -> Result<StoredSession, ErrorBody> {
        let row = self.store.quick_session(id).map_err(store_error)?;
        let deleting = self
            .store
            .quick_session_delete_step(id)
            .map_err(store_error)?
            .is_some();
        let row = row
            .filter(|_| !deleting)
            .ok_or_else(|| refusal("session_unknown"))?;
        if row.restore_folder.is_some() {
            return Err(refusal("folder_not_approved"));
        }
        Ok(row)
    }

    /// Send the plan with a number above `after` and the time. When this fails
    /// with `change_unconfirmed`, the plan's description stays open.
    async fn send_change(
        &self,
        row: &StoredSession,
        plan: Value,
        after: Option<i64>,
        moment: Option<&ModelMoment>,
        port: &dyn SessionPort,
    ) -> Result<Sent, ErrorBody> {
        let Value::Object(plan) = plan else {
            return Err(refusal("session_store_unavailable"));
        };
        // Generations only have to grow, and the time does that without a
        // counter. After a clock was set back, the runner names its last one.
        let now = port.now_ms();
        let now = after.map_or(now, |after| now.max(after.saturating_add(1)));
        let mut generation = u64::try_from(now).unwrap_or_default();
        let request = |generation| {
            let mut params = json!(RefreshRequest::new(
                plan.clone(),
                rungs::IMMEDIATELY,
                generation
            ));
            if let Some(moment) = moment {
                moment.write(&mut params);
            }
            params
        };
        let describe = |generation| {
            self.describe_plan(row, &request(generation), stored_generation(generation))
        };
        let mut plan_id = describe(generation)?;
        let mut lost = false;
        let mut renumbered = false;
        let error = loop {
            match port.change(row, request(generation)).await {
                Ok(model_from) => {
                    return Ok(Sent {
                        plan_id,
                        generation,
                        model_from,
                    })
                }
                Err(ChangeError::Uncertain) if !lost => lost = true,
                Err(ChangeError::Stale(accepted)) if !renumbered => {
                    // The runner knows a repeat of what it took, so it didn't
                    // take the same request before either.
                    lost = false;
                    renumbered = true;
                    generation = accepted.saturating_add(1);
                    self.forget_change(row, plan_id.as_deref(), port)?;
                    plan_id = describe(generation)?;
                }
                Err(ChangeError::Refused(error)) => break error,
                Err(ChangeError::Stale(_) | ChangeError::Uncertain) => {
                    break refusal("host_unavailable")
                }
            }
        };
        // Whatever became of the repeat, the runner can have taken the request
        // whose answer got lost.
        if lost {
            return Err(refusal("change_unconfirmed"));
        }
        self.forget_change(row, plan_id.as_deref(), port)?;
        Err(selection_facts(
            keeps_its_model(error),
            &row.harness,
            &row.model_id,
        ))
    }

    /// The runner has the plan `sent`, and with it the model that `next` names.
    pub(super) fn finish_change(
        &self,
        row: &StoredSession,
        next: &StoredSession,
        sent: &Sent,
        port: &dyn SessionPort,
    ) -> Result<(), ErrorBody> {
        let new_model = row_model(row).selection() != row_model(next).selection();
        // A number above the clock must not leave the description open.
        let now = port.now_ms().max(stored_generation(sent.generation));
        self.changed(&next.id, false, || {
            self.store
                .finish_quick_session_change(next, new_model, sent.plan_id.as_deref(), now)
        })
    }
}

async fn supports_model_moment(
    row: &StoredSession,
    port: &dyn SessionPort,
) -> Result<bool, ErrorBody> {
    let describe = port
        .model_change_read(row, "role.describe", json!({}))
        .await?;
    if !declares_group(&describe, model_moment::GROUP) {
        return Ok(false);
    }
    let baseline = port
        .model_change_read(row, model_moment::BASELINE, json!({}))
        .await?;
    Ok(model_moment::session_supports(&baseline))
}

/// The refusals of an opening say that no session started. Here the session
/// goes on, with the model it had.
fn keeps_its_model(error: ErrorBody) -> ErrorBody {
    if matches!(
        error.code.as_str(),
        "model_unavailable" | "session_persona_archive_missing" | "session_store_unavailable"
    ) {
        return error;
    }
    tracing::warn!(code = %error.code, message = %error.message, "a quick session kept its model");
    let mut kept = ErrorBody::new(
        "host_unavailable",
        "This session can't take another model right now, so it keeps the one it has. Try again after its next answer.",
    );
    kept.detail = error.detail;
    kept
}
