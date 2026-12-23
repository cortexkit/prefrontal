//! Moving Broca subscription frames off the shared subc connection.
//!
//! Every `session.subscribe` stream this module holds, including the task-lifecycle
//! hub's, is multiplexed over ONE subc connection. The subc daemon buffers at most 64
//! frames per client connection and closes the WHOLE connection, every stream on it,
//! when that buffer fills. Only this process draining the socket keeps it empty.
//!
//! subc-client-rs's socket reader never waits on a consumer: it `try_send`s each frame
//! into a 128-slot per-subscription channel and, when that channel is full, drops that
//! one subscription. So core can lose frames in two ways, and this module closes both:
//!
//! 1. The socket reader is an ordinary tokio task. On the module's main runtime it
//!    competes with every synchronous store write, git subprocess, and file read the
//!    module runs inside async code. While those hold every worker thread the reader is
//!    not scheduled, the socket is not read, and the daemon's 64-frame buffer fills. The
//!    subscription connection therefore lives on a small dedicated runtime that runs
//!    nothing but subc I/O and the drain tasks below.
//! 2. A consumer that awaits store writes or lock acquisitions per frame drains its
//!    128-slot channel slower than a burst of streamed deltas fills it. Each subscription
//!    therefore gets a nonblocking drain task on the same dedicated runtime. Its queue
//!    has a byte budget; saturation closes only this subscription, not the shared socket.
//!    Consumers exhaust the queued prefix before resuming after their last processed
//!    control cursor. Broca replays durable controls in order without restarting the run.
//!
//! Display deltas are live-only, unlike durable controls. The lifecycle hub marks their
//! discontinuity on reattachment; canonical text remains available through session.read.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

#[cfg(any(test, feature = "test-support"))]
use serde::Deserialize;
use subc_client_rs::{CallError, SubscribeOptions, Subscription};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};

#[cfg(any(test, feature = "test-support"))]
use super::LlmRunnerStreamCursor;
use super::{
    msg, normalize_scope_call_error, scope_refusal_reason, subscribe_params, LlmRunnerConsumer,
    LlmRunnerConsumerError, LlmRunnerSubscribeFrom, OP_SESSION_SUBSCRIBE,
};

impl LlmRunnerConsumer {
    pub async fn subscribe(
        &self,
        project_root: &Path,
        session: &str,
        from: LlmRunnerSubscribeFrom,
    ) -> Result<DrainedSubscription, LlmRunnerConsumerError> {
        if let Some(body) = self.session_open_refusal(session) {
            return Err(LlmRunnerConsumerError::Module {
                method: OP_SESSION_SUBSCRIBE.into(),
                code: body.code,
                message: body.message,
                detail: body.detail,
            });
        }
        let identity = self.route_identity(project_root, session).await;
        #[cfg(any(test, feature = "test-support"))]
        if let super::ConsumerConnections::RawCallTest(transport) = &self.connections {
            return transport
                .subscribe_for_test(identity, from)
                .ok_or_else(|| msg("no session.subscribe on this test runner"));
        }
        let body = serde_json::to_vec(&serde_json::json!({
            "method": OP_SESSION_SUBSCRIBE,
            "params": subscribe_params(from),
        }))
        .map_err(LlmRunnerConsumerError::Json)?;
        // A held-open stream uses a separate connection from ordinary requests.
        // Reconnects and the drain task must both run on that connection's runtime.
        let consumer = Arc::clone(self.subscription_consumer());
        let target = self.target.clone();
        let worker_store = self.worker_store.clone();
        let session_id = session.to_owned();
        let result = broca_stream_runtime()
            .spawn(async move {
                crate::route_open::subscribe(
                    &consumer,
                    target,
                    identity,
                    body,
                    SubscribeOptions::default(),
                )
                .await
                .map(|subscription| {
                    DrainedSubscription::spawn(subscription, worker_store, session_id)
                })
            })
            .await
            .map_err(|e| msg(format!("{OP_SESSION_SUBSCRIBE}: {e}")))?;
        let result = result.map_err(normalize_scope_call_error);
        self.note_call_result(session, OP_SESSION_SUBSCRIBE, &result);
        result.map_err(|e| {
            self.record_open_error(session, &e);
            match e {
                CallError::Module(body)
                    if body.code == "wal_newer_writer"
                        || scope_refusal_reason(&body.code, body.detail.as_ref()).is_some() =>
                {
                    LlmRunnerConsumerError::Module {
                        method: OP_SESSION_SUBSCRIBE.into(),
                        code: body.code,
                        message: body.message,
                        detail: body.detail,
                    }
                }
                other => msg(format!("{OP_SESSION_SUBSCRIBE}: {other}")),
            }
        })
    }

    /// Watch for the exact run's terminal control event. Replay from start so a
    /// run that already ended between admission and subscription is not missed.
    pub async fn wait_for_subscribed_run_end(&self, root: &Path, session: &str, run: &str) -> bool {
        let described = self.role_description(self.connection_epoch()).await;
        if !described.as_ref().is_some_and(|description| {
            description["majors"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|major| {
                    major["version"] == "llm-runner/v1"
                        && major["ops"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|op| op == OP_SESSION_SUBSCRIBE)
                })
        }) {
            return false;
        }
        let Ok(mut subscription) = self
            .subscribe(root, session, LlmRunnerSubscribeFrom::Start)
            .await
        else {
            return false;
        };
        while let Some(frame) = subscription.events().recv().await {
            let Ok(event) = super::parse_subscription_event(session, &frame, false) else {
                continue;
            };
            use prefrontal_core::harness::HarnessRunObservation as Observation;
            if event.run_id.as_deref() == Some(run)
                && matches!(
                    event.run_observation,
                    Some(
                        Observation::Interrupted
                            | Observation::Completed
                            | Observation::MaxSteps
                            | Observation::Cancelled
                            | Observation::Error
                            | Observation::TransformUnavailable
                    )
                )
            {
                return true;
            }
        }
        false
    }
}

/// Two threads: one would already serve the subc reader, the writer, and the drain
/// tasks, and the second keeps a reconnect handshake from ever pausing frame delivery.
const BROCA_STREAM_RUNTIME_THREADS: usize = 2;

/// Per-subscription backlog, including Vec capacity and per-frame queue metadata.
/// One larger frame may occupy the queue alone so replay can always make progress.
pub const BROCA_STREAM_BACKLOG_BYTES: u32 = 4 * 1024 * 1024;

struct BufferedFrame {
    bytes: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}

/// Arrival-order frames with byte permits released as the caller takes ownership.
/// Receiving moves the original Vec, without copying its payload.
pub struct StreamEvents {
    frames: mpsc::UnboundedReceiver<BufferedFrame>,
    budget: Arc<Semaphore>,
    overflowed: Arc<AtomicBool>,
}

impl StreamEvents {
    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        self.frames.recv().await.map(|frame| frame.bytes)
    }
}

fn frame_queue() -> (mpsc::UnboundedSender<BufferedFrame>, StreamEvents) {
    let (sender, frames) = mpsc::unbounded_channel();
    (
        sender,
        StreamEvents {
            frames,
            budget: Arc::new(Semaphore::new(BROCA_STREAM_BACKLOG_BYTES as usize)),
            overflowed: Arc::new(AtomicBool::new(false)),
        },
    )
}

fn buffer_frame(
    sender: &mpsc::UnboundedSender<BufferedFrame>,
    budget: &Arc<Semaphore>,
    bytes: Vec<u8>,
) -> Result<(), ()> {
    // Charge allocation capacity, not just the initialized length. Metadata also bounds
    // floods of empty frames. An oversized frame must acquire the entire budget alone.
    let charge = bytes
        .capacity()
        .saturating_add(std::mem::size_of::<BufferedFrame>())
        .min(BROCA_STREAM_BACKLOG_BYTES as usize) as u32;
    let permit = Arc::clone(budget)
        .try_acquire_many_owned(charge)
        .map_err(|_| ())?;
    sender
        .send(BufferedFrame {
            bytes,
            _permit: permit,
        })
        .map_err(|_| ())
}

static BROCA_STREAM_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

/// The runtime that owns the Broca subscription connection and every drain task.
///
/// A process-wide runtime that is never shut down: it lives exactly as long as the
/// module process, like the connection it serves.
pub fn broca_stream_runtime() -> tokio::runtime::Handle {
    BROCA_STREAM_RUNTIME
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(BROCA_STREAM_RUNTIME_THREADS)
                .thread_name("prefrontal-broca-stream")
                .enable_all()
                .build()
                .expect("build the Broca stream runtime")
        })
        .handle()
        .clone()
}

/// A Broca subscription whose frames a drain task has already moved off the connection.
///
/// Same shape as subc's `Subscription`: read [`DrainedSubscription::events`] until it
/// returns `None`, then await [`DrainedSubscription::closed`] for how the stream ended.
/// Dropping it ends the drain task, which drops the subc subscription and so sends the
/// provider a best-effort cancel.
pub struct DrainedSubscription {
    events: StreamEvents,
    closed: Option<oneshot::Receiver<Result<(), CallError>>>,
    _consumer: Option<std::sync::Arc<crate::catalog_follower::CatalogConsumer>>,
}

impl DrainedSubscription {
    #[cfg(any(test, feature = "test-support"))]
    pub fn from_test_channel_with_close(
        mut source: mpsc::UnboundedReceiver<Vec<u8>>,
        result: Result<(), CallError>,
    ) -> Self {
        let (sender, events) = frame_queue();
        let (closed_tx, closed) = oneshot::channel();
        let budget = Arc::clone(&events.budget);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = sender.closed() => break,
                    bytes = source.recv() => match bytes {
                        Some(bytes) => if buffer_frame(&sender, &budget, bytes).is_err() { break; },
                        None => break,
                    },
                }
            }
            let _ = closed_tx.send(result);
        });
        Self {
            events,
            closed: Some(closed),
            _consumer: None,
        }
    }

    /// Start draining `subscription` on the current runtime (the Broca stream runtime,
    /// when called from [`LlmRunnerConsumer::subscribe`]).
    pub fn spawn(
        subscription: Subscription,
        worker_store: Option<std::sync::Arc<prefrontal_core_store::AlfonsoCoreStore>>,
        session: String,
    ) -> Self {
        let (events_tx, events) = frame_queue();
        let (closed_tx, closed) = oneshot::channel();
        tokio::spawn(drain_subscription(
            subscription,
            events_tx,
            Arc::clone(&events.budget),
            Arc::clone(&events.overflowed),
            closed_tx,
            worker_store,
            session,
        ));
        Self {
            events,
            closed: Some(closed),
            _consumer: None,
        }
    }

    /// A scoped head opens a dedicated connection for its stream. Dropping a SubcConsumer
    /// closes that connection even while a Subscription exists, so retain it with the drain.
    pub fn with_consumer(
        mut self,
        consumer: impl Into<std::sync::Arc<crate::catalog_follower::CatalogConsumer>>,
    ) -> Self {
        self._consumer = Some(consumer.into());
        self
    }

    /// Frames in arrival order. `None` once the stream has ended and every frame it
    /// delivered has been read.
    pub fn events(&mut self) -> &mut StreamEvents {
        &mut self.events
    }

    pub fn overflowed(&self) -> bool {
        self.events.overflowed.load(Ordering::Acquire)
    }

    /// How the stream ended: `Ok(())` for a clean `StreamEnd`, otherwise subc's error
    /// (a provider Error frame, route teardown, connection loss). Await it after
    /// [`DrainedSubscription::events`] returned `None`; a second call reports an
    /// unknown outcome rather than blocking.
    pub async fn closed(&mut self) -> Result<(), CallError> {
        let Some(closed) = self.closed.take() else {
            return Err(outcome_unknown("subscription close result already taken"));
        };
        match closed.await {
            Ok(result) => result,
            Err(_) => Err(outcome_unknown(
                "subscription drain task ended without a close result",
            )),
        }
    }
}

fn outcome_unknown(reason: &str) -> CallError {
    CallError::OutcomeUnknown(Box::new(std::io::Error::other(reason.to_string())))
}

/// Never wait for backlog capacity: on saturation keep the ordered prefix and cancel
/// only the forwarding subscription. Its consumer resumes the remaining durable controls
/// from Broca after exhausting that prefix. Publish the close result before dropping the
/// sender so the consumer can immediately distinguish overflow from a provider refusal.
async fn drain_subscription(
    mut subscription: Subscription,
    events_tx: mpsc::UnboundedSender<BufferedFrame>,
    budget: Arc<Semaphore>,
    overflowed: Arc<AtomicBool>,
    closed_tx: oneshot::Sender<Result<(), CallError>>,
    worker_store: Option<std::sync::Arc<prefrontal_core_store::AlfonsoCoreStore>>,
    session: String,
) {
    loop {
        tokio::select! {
            biased;
            frame = subscription.events().recv() => match frame {
                Some(bytes) => {
                    if buffer_frame(&events_tx, &budget, bytes).is_err() {
                        overflowed.store(true, Ordering::Release);
                        let _ = closed_tx.send(Err(outcome_unknown("subscription byte backlog exceeded; resume durable controls (live display gap)")));
                        return;
                    }
                }
                None => break,
            },
            _ = events_tx.closed() => return,
        }
    }
    let result = subscription.closed().await;
    // Subscribe refusal arrives as the stream's close result, not its initial send result.
    if let Err(error) = &result {
        super::record_worker_open_error(worker_store.as_deref(), &session, error);
    }
    let _ = closed_tx.send(result);
    drop(events_tx);
}

/// A gather's subscription that survives one dropped stream.
///
/// Broca does not cancel a run when its subscriber goes away: a run ends only on its own
/// terminal or on an explicit `run.cancel` (broca `crates/broca-module/src/registry.rs`
/// `route_cancel`, reached only from the `run.cancel` op in
/// `crates/broca-module-serve/src/serve.rs`). A route or connection close tears down
/// just the forwarding task for that stream (`Routes::route_closed`,
/// `start_subscribe_stream`). So when the stream drops mid-run, the run is still going
/// and re-subscribing after the last processed control cursor picks up exactly where
/// the dropped stream stopped: nothing is replayed twice, nothing is re-run, and no
/// model or tool spend is repeated.
///
/// A stream that ends with a provider Error frame (a refusal) is final. A second close
/// with no control frame received since the previous re-subscribe is final too, so a
/// connection that cannot hold a stream at all still fails the gather as it did before.
#[cfg(any(test, feature = "test-support"))]
pub struct ResumableSubscription {
    subscription: DrainedSubscription,
    cursor: Option<LlmRunnerStreamCursor>,
    resumed_without_progress: bool,
}

/// Why a [`ResumableSubscription`] could not continue after its stream ended.
#[derive(Debug)]
#[cfg(any(test, feature = "test-support"))]
pub struct StreamCloseFinal {
    /// The close reason, worded like subc's own error text.
    pub reason: String,
}

#[derive(Deserialize)]
#[cfg(any(test, feature = "test-support"))]
struct ControlCursorProbe {
    kind: String,
    #[serde(default)]
    cursor: Option<LlmRunnerStreamCursor>,
}

#[cfg(any(test, feature = "test-support"))]
impl ResumableSubscription {
    pub fn new(subscription: DrainedSubscription) -> Self {
        Self {
            subscription,
            cursor: None,
            resumed_without_progress: false,
        }
    }

    pub fn events(&mut self) -> &mut StreamEvents {
        self.subscription.events()
    }

    /// Note a frame the caller has taken from [`ResumableSubscription::events`]. A
    /// control frame advances the resume cursor and counts as progress.
    pub fn observe(&mut self, bytes: &[u8]) {
        let Ok(probe) = serde_json::from_slice::<ControlCursorProbe>(bytes) else {
            return;
        };
        if probe.kind != "control" {
            return;
        }
        if let Some(cursor) = probe.cursor {
            self.cursor = Some(cursor);
        }
        self.resumed_without_progress = false;
    }

    /// Call once [`ResumableSubscription::events`] returned `None`. Re-subscribes after
    /// the last observed control cursor (or from the start of the session when none was
    /// seen yet) and returns the close reason it recovered from; returns
    /// [`StreamCloseFinal`] when the close is final.
    pub async fn resume_after_close(
        &mut self,
        consumer: &LlmRunnerConsumer,
        project_root: &Path,
        session: &str,
    ) -> Result<String, StreamCloseFinal> {
        let reason = match self.subscription.closed().await {
            Ok(()) => "stream ended".to_string(),
            Err(error @ CallError::Module(_)) => {
                return Err(StreamCloseFinal {
                    reason: match &error {
                        CallError::Module(body) => {
                            super::wal_newer_writer_reason(&body.code, body.detail.as_ref())
                                .unwrap_or_else(|| error.to_string())
                        }
                        _ => error.to_string(),
                    },
                });
            }
            Err(error) => error.to_string(),
        };
        // Local saturation is recoverable even if only live display frames filled the
        // queue. The no-progress limit still applies to repeated transport failures.
        if self.resumed_without_progress && !self.subscription.overflowed() {
            return Err(StreamCloseFinal { reason });
        }
        let from = self
            .cursor
            .clone()
            .map(LlmRunnerSubscribeFrom::After)
            .unwrap_or(LlmRunnerSubscribeFrom::Start);
        match consumer.subscribe(project_root, session, from).await {
            Ok(subscription) => {
                self.subscription = subscription;
                self.resumed_without_progress = true;
                Ok(reason)
            }
            Err(error) => Err(StreamCloseFinal {
                reason: format!("{reason}; re-subscribe failed: {error}"),
            }),
        }
    }
}

#[cfg(test)]
#[path = "stream_queue_tests.rs"]
mod queue_tests;
