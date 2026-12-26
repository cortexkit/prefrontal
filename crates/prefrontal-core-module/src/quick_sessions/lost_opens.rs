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
}

pub(super) fn read_fate(answer: Result<Value, CallError>) -> SendFate {
    match answer {
        Ok(answer) => match answer["result"]["state"].as_str() {
            Some(
                states::ACTIVE | states::FINISHED | states::PENDING | states::PAUSED | "error",
            ) => SendFate::Taken,
            Some(states::NOT_DELIVERED) => SendFate::NotTaken,
            _ => SendFate::Unknown,
        },
        Err(CallError::Module(error))
            if matches!(error.code.as_str(), UNKNOWN_SEND | "unknown_session") =>
        {
            SendFate::NotTaken
        }
        Err(_) => SendFate::Unknown,
    }
}

impl Service {
    /// Follow the pending open of request `key` until it has an outcome: the
    /// session is in the list, or nothing is left of it. Without a pending open
    /// this does nothing.
    pub(super) async fn settle_open(&self, key: &str, port: &dyn SessionPort) {
        const LONGEST_PAUSE: Duration = Duration::from_secs(600);
        let Ok(_guard) = self.lock_handle("settle", key).try_lock_owned() else {
            return;
        };
        let mut pause = Duration::from_secs(15);
        let mut not_taken_before = false;
        loop {
            match self.settle_once(key, &mut not_taken_before, port).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(code = %error.code, "a quick session's lost open couldn't be settled yet");
                }
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(LONGEST_PAUSE);
        }
    }

    /// Whether the open has an outcome now.
    async fn settle_once(
        &self,
        key: &str,
        not_taken_before: &mut bool,
        port: &dyn SessionPort,
    ) -> Result<bool, ErrorBody> {
        // An app that repeats the request sends the message again, so the
        // runner's answer only counts while no repeat can run.
        let _request = self.lock("request", key).await;
        let pending = self.store.pending_quick_session_open(key);
        let Some(mut row) = pending.map_err(store_error)? else {
            return Ok(true);
        };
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
        match port.first_send_fate(&row, send_id).await {
            SendFate::Taken => {
                row.context_provider = Some(context_provider(&send)?);
                let plan_id = self.describe_plan(&row, &send, port.now_ms())?;
                self.finish_open(key, &row, plan_id, port)?;
                Ok(true)
            }
            // The message can still be on its way when the runner is asked for
            // the first time, so believe this only when it's said twice.
            SendFate::NotTaken if *not_taken_before => {
                self.drop_open(key, &row)?;
                Ok(true)
            }
            fate => {
                *not_taken_before = fate == SendFate::NotTaken;
                Ok(false)
            }
        }
    }

    /// Leave nothing of an open that started no chat. The request keeps no
    /// answer, so the app can still repeat it and start the session.
    fn drop_open(&self, key: &str, row: &StoredSession) -> Result<(), ErrorBody> {
        own_folder::remove_empty(&self.store, row)?;
        self.forget_open(key, row, None)
    }
}
