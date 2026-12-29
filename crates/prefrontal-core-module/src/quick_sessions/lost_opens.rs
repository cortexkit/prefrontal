//! Opens whose answer got lost. The app may have quit and never repeat the
//! request, while the runner works on a chat that no list shows. So the runner
//! is asked what became of the first message.
use super::*;

use cortexkit_role_llm_runner::{errors::UNKNOWN_SEND, send::states};
use subc_client_rs::CallError;

/// What a runner says became of a first send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SendFate {
    /// The runner took the message, whatever became of the turn.
    Taken,
    /// The message isn't in the chat, and nothing at the runner will put it there.
    NotTaken,
    /// The runner gave no answer that tells.
    Unknown,
    /// The runner cannot prove delivery and will not come to a different answer.
    FinalUnknown,
}

pub(super) fn read_fate(answer: Result<Value, CallError>) -> SendFate {
    match answer {
        Ok(answer)
            if matches!(
                answer["result"]["delivered"]["as"].as_str(),
                Some("turn" | "step")
            ) =>
        {
            SendFate::Taken
        }
        Ok(answer) if spending_wait_pending(&answer["result"]).is_some() => SendFate::Unknown,
        Ok(answer) => match answer["result"]["state"].as_str() {
            Some(
                states::ACTIVE | states::FINISHED | states::PENDING | states::PAUSED | "error",
            ) => SendFate::Taken,
            Some(states::NOT_DELIVERED) => SendFate::NotTaken,
            _ => SendFate::Unknown,
        },
        Err(CallError::Module(error))
            if error.code == prefrontal_base::llm_runner_consumer::SEND_OUTCOME_UNKNOWN =>
        {
            SendFate::FinalUnknown
        }
        Err(CallError::Module(error))
            if matches!(error.code.as_str(), UNKNOWN_SEND | "unknown_session") =>
        {
            SendFate::NotTaken
        }
        Err(_) => SendFate::Unknown,
    }
}

pub(super) fn spending_wait_pending(
    result: &Value,
) -> Option<(
    SpendingWait,
    prefrontal_base::llm_runner_consumer::RunnerSendWait,
)> {
    if matches!(result["delivered"]["as"].as_str(), Some("turn" | "step")) {
        return None;
    }
    let wait = prefrontal_base::llm_runner_consumer::RunnerSendWait::from_pending(result)?;
    Some((wait.spending_wait()?, wait))
}

#[test]
fn spending_wait_pending_is_not_proof_the_quick_session_opened() {
    let answer = |result| Ok(json!({"result":result}));
    for (reason, code, deadline_ms) in [
        ("spend_check", "spend_check_unavailable", 60_123),
        ("spending_unsettled", "spending_unsettled", 30_123),
    ] {
        let wait = json!({"state":"pending", "send_awaits":{
        "party":"runner", "reason":reason, "since_ms":123, "deadline_ms":deadline_ms}});
        assert_eq!(read_fate(answer(wait)), SendFate::Unknown);
        assert_eq!(
            read_fate(answer(json!({"state":"not_delivered", "reason":code}))),
            SendFate::NotTaken
        );
        assert_eq!(
            read_fate(answer(
                json!({"state":"error", "delivered":{"as":"turn","ref":"run"}})
            )),
            SendFate::Taken
        );
    }
}

impl Service {
    /// Follow the pending open of request `key` until it has an outcome: the
    /// session is in the list, or nothing is left of it. Without a pending open
    /// this does nothing.
    pub(super) async fn settle_open(&self, key: &str, port: &dyn SessionPort) {
        const LONGEST_PAUSE: Duration = Duration::from_secs(600);
        // A send waits 20 seconds for its answer, so its message can still arrive that
        // long after the runner said that it has nothing.
        const BEFORE_BELIEVING_A_NO: Duration = Duration::from_secs(45);
        let Ok(_guard) = self.lock_handle("settle", key).try_lock_owned() else {
            return;
        };
        let mut pause = Duration::from_secs(15);
        let mut not_taken_at = None;
        loop {
            match self.settle_once(key, &mut not_taken_at, port).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(code = %error.code, "a quick session's lost open couldn't be settled yet");
                }
            }
            let shortest = not_taken_at.map_or(Duration::ZERO, |_| BEFORE_BELIEVING_A_NO);
            tokio::time::sleep(pause.max(shortest)).await;
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    /// Whether the open has an outcome now. `not_taken_at` holds how often the message
    /// had gone out when the runner last said that it doesn't have it.
    async fn settle_once(
        &self,
        key: &str,
        not_taken_at: &mut Option<u64>,
        port: &dyn SessionPort,
    ) -> Result<bool, ErrorBody> {
        // An app that repeats the request sends the message again, so the
        // runner's answer only counts while no repeat can run.
        let _request = self.lock("request", key).await;
        let pending = self.store.pending_quick_session_open(key);
        let Some(mut row) = pending.map_err(store_error)? else {
            return Ok(true);
        };
        if row.restore_folder.is_some() {
            return Ok(false);
        }
        let send = self
            .store
            .saved_quick_session_first_send(&row.id)
            .map_err(store_error)?;
        // The send is saved before it goes out. Without one the runner got nothing.
        let Some(send) = send else {
            self.drop_open(key, &row)?;
            return Ok(true);
        };
        let send: Value =
            serde_json::from_str(&send).map_err(|_| refusal("session_store_unavailable"))?;
        let send_id = send["send_id"].as_str().unwrap_or_default();
        let sends = self.first_sends().get(key).copied().unwrap_or_default();
        match port.first_send_fate(&row, send_id).await {
            SendFate::FinalUnknown => match self.finish_uncertain_open(key, &row.id) {
                Err(error) if error.code == OPEN_UNCONFIRMED => Ok(true),
                result => result.map(|_| true),
            },
            SendFate::Taken => {
                row.context_provider = Some(context_provider(&send)?);
                let plan_id = self.describe_plan(&row, &send, port.now_ms())?;
                self.finish_open(key, &row, plan_id, port)?;
                Ok(true)
            }
            // The message can still be on its way when the runner is asked for
            // the first time, so believe this only when it's said twice. If the app
            // repeated the request in between, a new message is on its way.
            SendFate::NotTaken if *not_taken_at == Some(sends) => {
                self.drop_open(key, &row)?;
                Ok(true)
            }
            fate => {
                *not_taken_at = (fate == SendFate::NotTaken).then_some(sends);
                Ok(false)
            }
        }
    }

    /// Say that the first message of request `key` goes out now, so that an earlier
    /// "not taken" says nothing about it. The caller holds the request's lock.
    pub(super) fn count_first_send(&self, key: &str) {
        *self.first_sends().entry(key.to_owned()).or_default() += 1;
    }

    pub(super) fn first_sends(&self) -> std::sync::MutexGuard<'_, HashMap<String, u64>> {
        self.first_sends.lock().expect("first sends poisoned")
    }

    /// Leave nothing of an open that started no chat. The request keeps no
    /// answer, so the app can still repeat it and start the session.
    pub(super) fn drop_open(&self, key: &str, row: &StoredSession) -> Result<(), ErrorBody> {
        own_folder::remove_empty(&self.store, row)?;
        self.forget_open(key, row, None)
    }
}
