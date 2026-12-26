//! Changes of the model whose answer got lost. The runner may work with the new
//! model while the list still names the old one, so the runner is asked what
//! became of the change.
use super::*;

use cortexkit_role_llm_runner::{baseline::BaselineReply, read::HeadModel};
use prefrontal_core_store::quick_sessions::OpenModelChange;
use subc_client_rs::CallError;
use tokio::time::Instant;

/// What a runner says became of a change.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum ChangeFate {
    /// The runner took it, and this is the model of the session's next message.
    /// A person can have picked another one in the harness since.
    Taken(ModelRef),
    /// The runner took no change with this number or a later one.
    NotTaken,
    /// The runner gave no answer that tells.
    Unknown,
}

/// Whether the runner took a change with this number or a later one, by its
/// answer to `session.baseline`. `None` when the answer doesn't tell.
pub(super) fn read_accepted(answer: Result<Value, CallError>, generation: u64) -> Option<bool> {
    let reply = answer.ok()?.get("result")?.clone();
    let reply: BaselineReply = serde_json::from_value(reply).ok()?;
    if reply.is_not_yet() {
        return Some(false);
    }
    Some(reply.baseline?.accepted_generation >= generation)
}

/// The model of the session's next message, by the runner's answer to
/// `session.head`.
pub(super) fn read_model(answer: Result<Value, CallError>) -> Option<ModelRef> {
    let head = answer.ok()?.get("result")?.clone();
    let model: HeadModel = serde_json::from_value(head["model"].clone()).ok()?;
    // A runner that lets its owner choose the model leaves only the standard
    // tier out.
    let service_tier = serde_json::from_value(head["service_tier"].clone()).ok()?;
    let model = ModelRef {
        provider: model.provider,
        model: model.model,
        variant: model.variant,
        service_tier,
    };
    model.is_valid().then_some(model)
}

impl Service {
    /// Follow the open change of the session `id` until the runner tells what
    /// became of it. Without an open change this does nothing. A change that
    /// stays open is asked about again before the session's next one, and after
    /// the next start.
    pub(super) async fn follow_change(&self, id: &str, port: &dyn SessionPort) {
        // The lost message can still arrive for a while, so only the last "no" counts.
        const ASK_AFTER_SECONDS: [u64; 4] = [1, 3, 10, 30];
        let followed = match self.store.open_quick_session_changes(Some(id)) {
            Ok(open) => open.into_iter().next(),
            Err(error) => {
                store_error(error);
                return;
            }
        };
        let Some(followed) = followed else { return };
        let lost_at = Instant::now();
        for (asked, seconds) in ASK_AFTER_SECONDS.into_iter().enumerate() {
            tokio::time::sleep_until(lost_at + Duration::from_secs(seconds)).await;
            let last = asked + 1 == ASK_AFTER_SECONDS.len();
            match self.settle_followed(&followed, last, port).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(session_id = %id, code = %error.code, "a quick session's lost change couldn't be settled yet");
                }
            }
        }
        tracing::warn!(session_id = %id, "the runner doesn't tell whether a quick session has its new model");
    }

    async fn settle_followed(
        &self,
        followed: &OpenModelChange,
        believe_no: bool,
        port: &dyn SessionPort,
    ) -> Result<bool, ErrorBody> {
        // The runner's answer only counts while no other change of this session
        // can run.
        let _session = self.lock("session", &followed.session_id).await;
        let open = self
            .store
            .open_quick_session_changes(Some(&followed.session_id))
            .map_err(store_error)?;
        // Whoever made another change since then also follows that one.
        if !open.contains(followed) {
            return Ok(true);
        }
        let row = self.store.quick_session(&followed.session_id);
        let Some(row) = row.map_err(store_error)? else {
            return Ok(true);
        };
        self.settle_change(&row, followed, believe_no, port).await
    }

    /// Whether the change is settled now. The caller holds the session's lock.
    pub(super) async fn settle_change(
        &self,
        row: &StoredSession,
        change: &OpenModelChange,
        believe_no: bool,
        port: &dyn SessionPort,
    ) -> Result<bool, ErrorBody> {
        let generation = u64::try_from(change.generation).unwrap_or_default();
        match port.change_fate(row, generation).await {
            ChangeFate::Taken(model) => {
                let sent = model::Sent {
                    plan_id: Some(change.plan_id.clone()),
                    generation,
                };
                self.finish_change(row, &model::with_model(row, &model), &sent, port)?;
                Ok(true)
            }
            ChangeFate::NotTaken if believe_no => {
                self.forget_change(row, Some(&change.plan_id), port)?;
                Ok(true)
            }
            ChangeFate::NotTaken | ChangeFate::Unknown => Ok(false),
        }
    }

    /// The runner doesn't have the change, so nothing asks about it any more.
    pub(super) fn forget_change(
        &self,
        row: &StoredSession,
        plan_id: Option<&str>,
        port: &dyn SessionPort,
    ) -> Result<(), ErrorBody> {
        let Some(plan_id) = plan_id else {
            return Ok(());
        };
        self.store
            .forget_quick_session_change(&row.scope, plan_id, port.now_ms())
            .map_err(store_error)
    }
}
