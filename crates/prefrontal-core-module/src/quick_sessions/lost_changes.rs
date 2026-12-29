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

/// An earlier version read the clock once for the number that the runner got and
/// again for the time in the store, so the stored time can be a little higher.
const RECORDED_LATER_MS: i64 = 1_000;

// The lost message can still arrive after the runner first says it hasn't seen it.
pub(super) const BEFORE_BELIEVING_A_NO: Duration = Duration::from_secs(30);

/// The pauses between the questions about one session.
fn question_pauses() -> impl Iterator<Item = Duration> {
    const FIRST_PAUSES_SECONDS: [u64; 4] = [1, 2, 7, 20];
    const LONGEST_PAUSE: Duration = Duration::from_secs(600);
    let later = std::iter::successors(Some(Duration::from_secs(40)), |pause| {
        Some((*pause * 2).min(LONGEST_PAUSE))
    });
    FIRST_PAUSES_SECONDS
        .map(Duration::from_secs)
        .into_iter()
        .chain(later)
}

impl Service {
    /// Follow the open change of the session `id` until the runner tells what
    /// became of it. Without an open change this does nothing. The runner may be
    /// away for hours, for example while it's updated, so the questions go on
    /// with longer and longer pauses.
    pub(super) async fn follow_change(&self, id: &str, port: &dyn SessionPort) {
        self.follow(id, false, port).await;
    }

    /// Follow a change that the last process left open. The number that the
    /// runner got with it isn't certain, so a change is only given up when the
    /// runner also names the model that core's session list shows.
    pub(super) async fn follow_inherited_change(&self, id: &str, port: &dyn SessionPort) {
        self.follow(id, true, port).await;
    }

    /// Ask once which model the session `id` has, whose newest plan reached the
    /// runner, and save it. When the runner stays away, the next start asks again.
    pub(super) async fn check_changed_model(&self, id: &str, port: &dyn SessionPort) {
        const GIVE_UP_AFTER: Duration = Duration::from_secs(60 * 60);
        let started = Instant::now();
        for pause in question_pauses() {
            if started.elapsed() >= GIVE_UP_AFTER {
                return;
            }
            tokio::time::sleep(pause).await;
            match self.save_actual_model(id, port).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(session_id = %id, code = %error.code, "a quick session's model couldn't be checked yet");
                }
            }
        }
    }

    async fn save_actual_model(&self, id: &str, port: &dyn SessionPort) -> Result<bool, ErrorBody> {
        // A change of this session must not run between the answer and the write.
        let _session = self.lock("session", id).await;
        let open = self
            .store
            .open_quick_session_changes(Some(id))
            .map_err(store_error)?;
        // Whoever made another change since then settles the model, too.
        if !open.is_empty() {
            return Ok(true);
        }
        let Some(row) = self.store.quick_session(id).map_err(store_error)? else {
            return Ok(true);
        };
        let Some(model) = port.session_model(&row).await else {
            return Ok(false);
        };
        self.save_model(&row, &model, port)?;
        Ok(true)
    }

    /// Save the model that the runner names. No plan counts as taken by that.
    fn save_model(
        &self,
        row: &StoredSession,
        model: &ModelRef,
        port: &dyn SessionPort,
    ) -> Result<(), ErrorBody> {
        let sent = model::Sent {
            model_from: None,
            plan_id: None,
            generation: 0,
        };
        self.finish_change(row, &model::with_model(row, model), &sent, port)
    }

    async fn follow(&self, id: &str, inherited: bool, port: &dyn SessionPort) {
        let followed = match self.store.open_quick_session_changes(Some(id)) {
            Ok(open) => open.into_iter().next(),
            Err(error) => {
                store_error(error);
                return;
            }
        };
        let Some(followed) = followed else { return };
        // A refused repeat finds the same change open, and one task is enough for
        // it. A newer change of the session gets a task of its own at once, and
        // this one ends at its next question.
        let follower = format!("{id}:{}", followed.generation);
        let Ok(_guard) = self.lock_handle("follow", &follower).try_lock_owned() else {
            return;
        };
        let lost_at = Instant::now();
        let mut reported = false;
        for pause in question_pauses() {
            tokio::time::sleep(pause).await;
            let believe_no = lost_at.elapsed() >= BEFORE_BELIEVING_A_NO;
            match self
                .settle_followed(&followed, inherited, believe_no, port)
                .await
            {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(session_id = %id, code = %error.code, "a quick session's lost change couldn't be settled yet");
                }
            }
            if believe_no && !std::mem::replace(&mut reported, true) {
                tracing::warn!(session_id = %id, "the runner doesn't tell whether a quick session has its new model");
            }
        }
    }

    async fn settle_followed(
        &self,
        followed: &OpenModelChange,
        inherited: bool,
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
        let mut generation = followed.generation;
        if inherited {
            generation = generation.saturating_sub(RECORDED_LATER_MS);
        }
        let fate = self
            .settle_numbered(&row, followed, generation, port)
            .await?;
        if inherited && fate == ChangeFate::NotTaken {
            let Some(model) = port.session_model(&row).await else {
                return Ok(false);
            };
            if row_model(&row).selection() != model.selection() {
                self.save_model(&row, &model, port)?;
            }
        }
        match fate {
            ChangeFate::Taken(_) => Ok(true),
            ChangeFate::NotTaken if believe_no => {
                self.forget_change(&row, Some(&followed.plan_id), port)?;
                Ok(true)
            }
            ChangeFate::NotTaken | ChangeFate::Unknown => Ok(false),
        }
    }

    /// Ask the runner about the change, and save its model if the runner took it.
    /// The caller holds the session's lock, and decides whether a "no" counts yet.
    pub(super) async fn settle_change(
        &self,
        row: &StoredSession,
        change: &OpenModelChange,
        port: &dyn SessionPort,
    ) -> Result<ChangeFate, ErrorBody> {
        self.settle_numbered(row, change, change.generation, port)
            .await
    }

    /// [`Self::settle_change`], where the runner may have got the change with a
    /// number as low as `lowest`.
    async fn settle_numbered(
        &self,
        row: &StoredSession,
        change: &OpenModelChange,
        lowest: i64,
        port: &dyn SessionPort,
    ) -> Result<ChangeFate, ErrorBody> {
        let number = |generation| u64::try_from(generation).unwrap_or_default();
        let fate = port.change_fate(row, number(lowest)).await;
        if let ChangeFate::Taken(model) = &fate {
            let sent = model::Sent {
                model_from: None,
                plan_id: Some(change.plan_id.clone()),
                generation: number(change.generation),
            };
            self.finish_change(row, &model::with_model(row, model), &sent, port)?;
        }
        Ok(fate)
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
