use super::{management_result, module_reader, BusClient, CredentialRoute, CORE_MODULE_ID};
use prefrontal_core_store::{bus_reader_position::ReaderStream, AlfonsoCoreStore};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{future::Future, path::PathBuf, time::Duration};
use tokio::time::{self, Instant};

#[cfg(test)]
mod tests;

const REWIND_CAPABILITY: &str = "module-reader-rewind/v1";
const REQUEST_LIMIT: Duration = Duration::from_secs(10);
pub(super) const START_LIMIT: Duration = Duration::from_secs(60);
const RETRY_FIRST: Duration = Duration::from_secs(10);
const RETRY_MAX: Duration = Duration::from_secs(5 * 60);

pub(crate) async fn confirmed_positions(bus: &BusClient) -> Vec<(ReaderStream, u64)> {
    futures_util::future::join_all(ReaderStream::ALL.map(|stream| async move {
        let names = bus.account.streams();
        let name = match stream {
            ReaderStream::Peer => &names.peer,
            ReaderStream::Wake => &names.wake,
            ReaderStream::Event => &names.event,
        };
        let consumer = module_reader(bus, name).await.ok()?;
        Some((stream, consumer.cached_info().ack_floor.stream_sequence))
    }))
    .await
    .into_iter()
    .flatten()
    .collect()
}

#[derive(Deserialize)]
pub(crate) struct RewindReply {
    pub outcome: String,
    pub previous_ack_floor: Option<u64>,
    pub from_seq: Option<u64>,
    #[serde(default)]
    pub lost: bool,
}

pub(crate) enum RewindError {
    Remote { code: String, message: String },
    Unanswered(String),
}

impl std::fmt::Display for RewindError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Remote { code, message } => write!(f, "{code}: {message}"),
            Self::Unanswered(message) => f.write_str(message),
        }
    }
}

pub(crate) trait RewindRoute: Sync {
    fn declared(&self) -> impl std::future::Future<Output = Result<bool, String>> + Send;

    fn rewind(
        &self,
        stream: ReaderStream,
        after_seq: u64,
    ) -> impl std::future::Future<Output = Result<RewindReply, RewindError>> + Send;
}

pub(crate) struct DaemonRewind(pub PathBuf);

fn rewind_declared(modules: &[Value]) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == "ckbus"
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|cap| cap == REWIND_CAPABILITY))
    })
}

impl RewindRoute for DaemonRewind {
    async fn declared(&self) -> Result<bool, String> {
        let reply = prefrontal_base::catalog_follower::read_daemon_catalog_reply(&self.0)
            .await
            .map_err(|error| error.message)?;
        Ok(rewind_declared(&reply.modules))
    }

    async fn rewind(
        &self,
        stream: ReaderStream,
        after_seq: u64,
    ) -> Result<RewindReply, RewindError> {
        let durable = super::AccountNames::module_consumer_name(CORE_MODULE_ID)
            .map_err(|error| RewindError::Unanswered(error.to_string()))?;
        let route = CredentialRoute::connect(self.0.clone())
            .await
            .map_err(RewindError::Unanswered)?;
        let reply = route
            .request(
                "ckbus.module_reader_rewind",
                json!({"stream": stream.as_str(), "durable": durable, "after_seq": after_seq}),
            )
            .await
            .map_err(|error| match error {
                subc_client_rs::CallError::Module(body) => RewindError::Remote {
                    code: body.code,
                    message: body.message,
                },
                error => RewindError::Unanswered(error.to_string()),
            })?;
        let result = management_result(&reply).map_err(RewindError::Unanswered)?;
        serde_json::from_value(result).map_err(|error| RewindError::Unanswered(error.to_string()))
    }
}

async fn declaration(route: &impl RewindRoute) -> Option<bool> {
    let result = tokio::time::timeout(REQUEST_LIMIT, route.declared()).await;
    let error = match result {
        Ok(Ok(declared)) => return Some(declared),
        Ok(Err(error)) => error,
        Err(error) => error.to_string(),
    };
    crate::log_throttle::throttled!(warn, "bus.rewind.declaration", error; %error, "the bus rewind declaration couldn't be read yet");
    None
}

fn discard(store: &AlfonsoCoreStore, stream: ReaderStream, after_seq: u64, reason: &str) -> bool {
    if finish(store, stream, after_seq) {
        tracing::warn!(
            stream = stream.as_str(),
            after_seq,
            reason,
            "the bus reader rewind won't be retried"
        );
        true
    } else {
        false
    }
}

fn finish(store: &AlfonsoCoreStore, stream: ReaderStream, after_seq: u64) -> bool {
    if let Err(error) = store.finish_bus_reader_rewind(stream, after_seq) {
        crate::log_throttle::throttled!(warn, "bus.rewind.finish", error.to_string(); stream = stream.as_str(), %error, "the bus reader rewind couldn't be marked done yet");
        false
    } else {
        true
    }
}

async fn attempt(
    store: &AlfonsoCoreStore,
    route: &impl RewindRoute,
    stream: ReaderStream,
    after_seq: u64,
) -> bool {
    let until = Instant::now() + REQUEST_LIMIT;
    let result = time::timeout_at(until, route.rewind(stream, after_seq)).await;
    let error = match result {
        Ok(Ok(reply)) => {
            eprintln!(
                "[prefrontal] bus reader rewind: stream={} outcome={} after_seq={} previous_ack_floor={:?} from_seq={:?} lost={}",
                stream.as_str(), reply.outcome, after_seq, reply.previous_ack_floor, reply.from_seq, reply.lost,
            );
            return finish(store, stream, after_seq);
        }
        Ok(Err(error)) => error,
        Err(error) => RewindError::Unanswered(error.to_string()),
    };
    if let RewindError::Remote { code, .. } = &error {
        match code.as_str() {
            "ckbus_bad_request" | "ckbus_caller_not_permitted" => {
                return discard(store, stream, after_seq, code);
            }
            "unknown_method" | "unknown_operation" | "method_not_found" => {
                if matches!(
                    time::timeout_at(until, declaration(route)).await,
                    Ok(Some(false))
                ) {
                    return discard(store, stream, after_seq, code);
                }
            }
            _ => {}
        }
    }
    crate::log_throttle::throttled!(warn, "bus.rewind.request", format!("{}: {error}", stream.as_str()); stream = stream.as_str(), after_seq, %error, "the bus reader rewind hasn't answered yet");
    false
}

fn pending(store: &AlfonsoCoreStore, stream: ReaderStream) -> Result<Option<u64>, ()> {
    // An empty list isn't final until startup has staged the rewind positions.
    if store.rollback_bus_rewinds_pending() {
        return Err(());
    }
    store
        .pending_bus_reader_rewinds()
        .map(|positions| positions.into_iter().find_map(|(kind, seq)| (kind == stream).then_some(seq)))
        .map_err(|error| {
            crate::log_throttle::throttled!(warn, "bus.rewind.positions", error.to_string(); %error, "the saved bus reader positions couldn't be read yet");
        })
}

/// Owns the reader future, so dropping it closes the cursor before sending a rewind.
/// After the startup deadline an unavailable route must leave time for ordinary reads.
pub(crate) async fn supervise<F: Future<Output = ()>>(
    store: &AlfonsoCoreStore,
    route: &impl RewindRoute,
    stream: ReaderStream,
    startup_deadline: Instant,
    mut read: impl FnMut() -> F,
    mut paused: impl FnMut(),
) {
    let mut next = Instant::now();
    let mut delay = RETRY_FIRST;
    let mut reader = None;
    loop {
        let probe = async {
            if Instant::now() < next {
                time::sleep_until(next).await;
            }
            let target = pending(store, stream)?;
            Ok::<_, ()>(match target {
                None => None,
                Some(seq) => Some((seq, declaration(route).await)),
            })
        };
        let late = Instant::now() >= startup_deadline;
        let decision = if late {
            let running = reader.get_or_insert_with(|| Box::pin(read()));
            tokio::select! {
                decision = probe => decision,
                () = running => return,
            }
        } else {
            match time::timeout_at(startup_deadline, probe).await {
                Ok(decision) if Instant::now() < startup_deadline => decision,
                _ => {
                    next = startup_deadline + RETRY_FIRST;
                    continue;
                }
            }
        };
        let done = match decision {
            Ok(None) => true,
            Ok(Some((seq, Some(false)))) => discard(
                store,
                stream,
                seq,
                "module-reader-rewind/v1 is not declared",
            ),
            Ok(Some((seq, Some(true)))) => {
                if let Some(running) = reader.take() {
                    drop(running);
                    paused();
                }
                let rewind = attempt(store, route, stream, seq);
                if late {
                    rewind.await
                } else {
                    time::timeout_at(startup_deadline, rewind)
                        .await
                        .unwrap_or(false)
                }
            }
            _ => false,
        };
        if done {
            return reader.unwrap_or_else(|| Box::pin(read())).await;
        }
        next = Instant::now() + delay;
        if late {
            delay = (delay * 2).min(RETRY_MAX);
        }
    }
}
