//! Changing the model of a quick session that already runs.
use super::*;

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

impl Service {
    /// Give a session another model from its next message on. The runner stays
    /// the authority: the row changes only after the runner took the change.
    pub(super) async fn set_model(&self, params: Value, port: &dyn SessionPort) -> Reply {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct SetModel {
            id: String,
            model: ModelRef,
        }
        let input: SetModel =
            serde_json::from_value(params).map_err(|_| refusal("invalid_params"))?;
        if !input.model.is_valid() {
            return Err(refusal("invalid_params"));
        }
        // A deletion takes the same lock, so it can't start in between.
        let _session = self.lock("session", &input.id).await;
        let row = self.store.quick_session(&input.id).map_err(store_error)?;
        let deleting = self
            .store
            .quick_session_delete_step(&input.id)
            .map_err(store_error)?
            .is_some();
        let Some(row) = row.filter(|_| !deleting) else {
            return Err(refusal("session_unknown"));
        };
        let mut next = row.clone();
        next.model_provider = input.model.provider.clone();
        next.model_id = input.model.model.clone();
        next.model_variant = input.model.variant.clone();
        next.model_service_tier = stored_tier(&input.model);

        port.offered(&next).await.map_err(keeps_its_model)?;
        // Nobody keeps the plan of an open session, so compose it anew. The
        // same model goes to the runner, too: after an answer that got lost,
        // the row can name the old model while the runner has the new one.
        let plan = port
            .prepare(&next, CHANGE_GROUPS)
            .await
            .map_err(keeps_its_model)?;
        self.send_change(&next, plan, port).await?;
        let changed = row_model(&row).selection() != row_model(&next).selection();
        if changed {
            self.changed(&next.id, false, || {
                self.store.set_quick_session_model(&next)
            })?;
        }
        let mut session = session_value(&next, &port.computer(&self.store)?);
        self.add_opened_activity(&mut session);
        Ok(json!({"session": session, "changed": changed}))
    }

    async fn send_change(
        &self,
        row: &StoredSession,
        plan: Value,
        port: &dyn SessionPort,
    ) -> Result<(), ErrorBody> {
        let Value::Object(plan) = plan else {
            return Err(refusal("session_store_unavailable"));
        };
        // Generations only have to grow, and the time does that without a
        // counter. After a clock was set back, the runner names its last one.
        let mut generation = u64::try_from(port.now_ms()).unwrap_or_default();
        let request = |generation| {
            json!(RefreshRequest::new(
                plan.clone(),
                rungs::IMMEDIATELY,
                generation
            ))
        };
        let plan_id = self.describe_plan(row, &request(generation), port.now_ms())?;
        let mut repeated = false;
        let mut renumbered = false;
        loop {
            match port.change(row, request(generation)).await {
                Ok(()) => break,
                Err(ChangeError::Uncertain) if !repeated => repeated = true,
                Err(ChangeError::Stale(accepted)) if !renumbered => {
                    renumbered = true;
                    generation = accepted.saturating_add(1);
                }
                Err(ChangeError::Refused(error)) => return Err(keeps_its_model(error)),
                Err(ChangeError::Stale(_)) => {
                    return Err(keeps_its_model(refusal("host_unavailable")))
                }
                Err(ChangeError::Uncertain) => return Err(refusal("session_store_unavailable")),
            }
        }
        if let Some(plan_id) = plan_id {
            self.store
                .mark_session_description_applied(&row.scope, &plan_id, port.now_ms())
                .map_err(store_error)?;
        }
        Ok(())
    }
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
