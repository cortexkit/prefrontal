use std::collections::{hash_map::Entry, VecDeque};

use cortexkit_role_llm_runner::{ops, wire::read_reply};
use prefrontal_base::llm_runner_consumer::{
    call_failure_log::call_error_kind, LlmRunnerLineageRunState as RunState, LlmRunnerRunResult,
};
use prefrontal_core_module::{
    manager_runtime::ManagerRuntime,
    runner_head_runtime::{counts_as_failure, turn_failure_details},
};
use subc_client_rs::{async_trait, CallError};

use super::*;

#[async_trait]
pub(super) trait TurnReadPort: Send + Sync {
    async fn call(
        &self,
        row: &StoredSession,
        method: &str,
        params: Value,
    ) -> Result<Value, CallError>;
}

#[async_trait]
impl TurnReadPort for Weak<ManagerRuntime> {
    async fn call(
        &self,
        row: &StoredSession,
        method: &str,
        params: Value,
    ) -> Result<Value, CallError> {
        let manager = self
            .upgrade()
            .ok_or_else(|| CallError::NotSent("core stopped".into()))?;
        QuickRuntime(&manager)
            .call(
                row,
                &row.runner,
                json!({"method":method,"params":params}),
                true,
                false,
            )
            .await
    }
}

/// The end of a turn, as the runner's event tells it.
pub(super) struct TurnEnd {
    /// The run whose result is read. Without it the session's newest run is.
    pub(super) run_id: Option<String>,
    pub(super) at_ms: i64,
}

pub(super) struct TurnReads {
    port: Arc<dyn TurnReadPort>,
    runtime: tokio::runtime::Handle,
    // A session has an entry while its task is running, even if nothing else is queued.
    pending: Mutex<HashMap<String, VecDeque<TurnEnd>>>,
}

impl TurnReads {
    pub(super) fn new(port: Arc<dyn TurnReadPort>) -> Arc<Self> {
        Arc::new(Self {
            port,
            runtime: tokio::runtime::Handle::current(),
            pending: Mutex::default(),
        })
    }

    pub(super) fn enqueue(self: &Arc<Self>, service: &Arc<Service>, id: String, end: TurnEnd) {
        {
            let mut pending = self
                .pending
                .lock()
                .expect("quick session turn queue poisoned");
            match pending.entry(id.clone()) {
                Entry::Occupied(mut active) => {
                    active.get_mut().push_back(end);
                    return;
                }
                Entry::Vacant(slot) => {
                    slot.insert(VecDeque::new());
                }
            }
        }
        let reads = Arc::clone(self);
        let service = Arc::clone(service);
        self.runtime.spawn(async move {
            let mut end = end;
            loop {
                // An older Third-Party Harnesses doesn't name the run that ended,
                // so its newest run is read. If a later end already waits, that
                // one covers the newest run, and this one is skipped: at worst a
                // failure isn't counted. The newest run is the wrong one only if
                // another turn ends between this event and the read.
                if end.run_id.is_some() || !reads.another_waits(&id) {
                    reads.read(&service, &id, &end).await;
                }
                let mut pending = reads
                    .pending
                    .lock()
                    .expect("quick session turn queue poisoned");
                match pending.get_mut(&id).and_then(VecDeque::pop_front) {
                    Some(next) => end = next,
                    None => {
                        pending.remove(&id);
                        break;
                    }
                }
            }
        });
    }

    fn another_waits(&self, id: &str) -> bool {
        self.pending
            .lock()
            .expect("quick session turn queue poisoned")
            .get(id)
            .is_some_and(|waiting| !waiting.is_empty())
    }

    async fn read(&self, service: &Service, id: &str, end: &TurnEnd) {
        let row = match service.store.quick_session_for_turn_read(id) {
            Ok(Some(row)) => row,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(session_id = id, %error, "could not read a quick session's row");
                return;
            }
        };
        let outcome = match read_turn(self.port.as_ref(), &row, end.run_id.as_deref()).await {
            Ok(Some(outcome)) => outcome,
            Ok(None) => return,
            Err(code) => {
                tracing::warn!(session_id = id, %code, "could not read a quick session's turn outcome");
                return;
            }
        };
        let _guard = service
            .mutation
            .lock()
            .expect("quick session publication lock poisoned");
        let failure = outcome
            .failure
            .as_ref()
            .map(|(code, message)| (code.as_str(), message.as_str()));
        match service
            .store
            .record_quick_session_turn_end(id, &outcome.run_id, failure, end.at_ms)
        {
            Ok(Some(version)) => {
                let _ = service.changes.send(SessionChange {
                    version,
                    id: id.to_owned(),
                    deleted: false,
                });
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(session_id = id, %error, "could not record a quick session's turn outcome")
            }
        }
    }
}

#[derive(Deserialize)]
struct Head {
    last_run_state: Option<LastRun>,
    last_run_error: Option<Value>,
}

#[derive(Deserialize)]
struct LastRun {
    run_id: String,
    state: String,
}

struct Outcome {
    run_id: String,
    failure: Option<(String, String)>,
}

async fn request<T: serde::de::DeserializeOwned>(
    port: &dyn TurnReadPort,
    row: &StoredSession,
    method: &str,
    params: Value,
) -> Result<T, String> {
    let reply = port
        .call(row, method, params)
        .await
        .map_err(|error| match &error {
            CallError::Module(body) => body.code.clone(),
            CallError::RouteDead(body) => body.code.clone(),
            _ => prefrontal_base::route_open::refusal_body(&error)
                .map_or_else(|| call_error_kind(&error), |body| body.code.clone()),
        })?;
    read_reply(reply.to_string().as_bytes()).map_err(|_| "invalid_runner_reply".to_owned())
}

async fn read_turn(
    port: &dyn TurnReadPort,
    row: &StoredSession,
    run_id: Option<&str>,
) -> Result<Option<Outcome>, String> {
    let run_id = match run_id {
        Some(run_id) => run_id.to_owned(),
        None => {
            let head: Head = request(port, row, ops::SESSION_HEAD, json!({})).await?;
            let Some(last) = head.last_run_state else {
                return Ok(None);
            };
            if last.state == "completed" {
                return Ok(Some(Outcome {
                    run_id: last.run_id,
                    failure: None,
                }));
            }
            if !counts_as_failure(&last.state, head.last_run_error.as_ref()) {
                return Ok(None);
            }
            last.run_id
        }
    };

    let run: LlmRunnerRunResult =
        request(port, row, ops::RUN_RESULT, json!({"run_id":run_id})).await?;
    if run.run_id != run_id {
        return Err("invalid_runner_reply".to_owned());
    }
    let state = match run.state {
        RunState::Completed => {
            return Ok(Some(Outcome {
                run_id,
                failure: None,
            }))
        }
        RunState::Error => "error",
        RunState::ContextCeiling => "context_ceiling",
        // A result can report an interruption when the head still names an error.
        _ => return Ok(None),
    };
    Ok(
        turn_failure_details(state, run.error.as_ref(), run.context_ceiling.as_ref()).map(
            |(code, message)| Outcome {
                run_id,
                failure: Some((code.to_owned(), message.into_owned())),
            },
        ),
    )
}
