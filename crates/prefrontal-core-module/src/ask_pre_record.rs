use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use subc_client_rs::{HandlerOutcome, RequestCtx};
use subc_protocol::{scope::ScopeKind, ErrorBody};
use tokio::time::Instant;

use crate::{codemode_head_runtime, DecodedRequest, RouteContext};

pub(crate) const PREPARE_LIMIT: Duration = Duration::from_secs(5);

pub(crate) struct AskPreRecord {
    deadline: Instant,
    is_cancelled: Box<dyn Fn() -> bool + Send + Sync>,
    recording: AtomicBool,
    protected_read_pending: Arc<AtomicBool>,
}

tokio::task_local! {
    static ACTIVE: Arc<AskPreRecord>;
}

impl AskPreRecord {
    #[cfg(test)]
    pub(crate) fn new() -> Arc<Self> {
        Self::with_cancellation(|| false)
    }

    fn with_cancellation(is_cancelled: impl Fn() -> bool + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            deadline: Instant::now() + PREPARE_LIMIT,
            is_cancelled: Box::new(is_cancelled),
            recording: AtomicBool::new(false),
            protected_read_pending: Arc::default(),
        })
    }

    pub(crate) fn for_request(
        request: &DecodedRequest,
        route: Option<&RouteContext>,
        ctx: &RequestCtx,
    ) -> Option<Arc<Self>> {
        let DecodedRequest::Tool(Ok(call)) = request else {
            return None;
        };
        let route = route?;
        let scope = route.scope.as_ref()?;
        (call.name == "ask"
            && matches!(
                call.arguments["action"].as_str().unwrap_or("create"),
                "create" | "update"
            )
            && matches!(scope.kind, ScopeKind::Head | ScopeKind::Ephemeral))
        .then(|| {
            let token = ctx.cancellation_token().clone();
            Self::with_cancellation(move || token.is_cancelled())
        })
    }

    /// Dropping the dispatch future before the write prevents a late read from
    /// recording an ask. Once recording starts, a deadline must not imply that
    /// the write didn't happen.
    pub(crate) async fn run(
        self: Arc<Self>,
        dispatch: impl Future<Output = HandlerOutcome>,
        cancelled: impl Future<Output = ()>,
    ) -> HandlerOutcome {
        let future = ACTIVE.scope(self.clone(), dispatch);
        tokio::pin!(future);
        let refusal = tokio::select! {
            biased;
            () = cancelled => cancelled_error(),
            () = tokio::time::sleep_until(self.deadline) => timeout_error(&self.protected_read_pending),
            outcome = &mut future => return outcome,
        };
        if self.recording.load(Ordering::Relaxed) {
            future.await
        } else {
            codemode_head_runtime::refusal(refusal)
        }
    }
}

pub(crate) fn pending_protected_read() -> Option<Arc<AtomicBool>> {
    ACTIVE
        .try_with(|state| state.protected_read_pending.clone())
        .ok()
}

/// A synchronous step can cross the cutoff or miss cancellation while it runs.
/// Check again immediately before dispatching the write, with no await between.
pub(crate) fn begin_recording() -> Result<(), ErrorBody> {
    ACTIVE
        .try_with(|state| {
            if (state.is_cancelled)() {
                return Err(cancelled_error());
            }
            if Instant::now() >= state.deadline {
                return Err(timeout_error(&state.protected_read_pending));
            }
            state.recording.store(true, Ordering::Relaxed);
            Ok(())
        })
        .unwrap_or(Ok(()))
}

fn cancelled_error() -> ErrorBody {
    ErrorBody::new(
        "ask_cancelled",
        "The call was cancelled before the ask was saved, so no ask was filed.",
    )
}

pub(crate) fn timeout_error(protected_read_pending: &AtomicBool) -> ErrorBody {
    if protected_read_pending.load(Ordering::Relaxed) {
        return ErrorBody::new(
            "ask_attachment_privacy_wait",
            "macOS is asking the user whether prefrontal may read the attachment's folder (Downloads, Desktop or Documents), so the ask wasn't filed and won't be filed later. Ask the user to answer that question on the Mac, or attach the file from another folder, then file the ask again.",
        );
    }
    ErrorBody::new(
        "ask_attachment_timeout",
        "Preparing the ask took longer than 5 seconds, so nothing was saved and nothing will be saved later. Send it again. If it has many large files, attach some of them now and the others with action \"update\", which takes the full list: name the earlier ones by their artifact id.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn ask_pre_record_checks_the_cutoff_at_the_write_boundary() {
        let state = AskPreRecord::new();
        ACTIVE
            .scope(state.clone(), async {
                // Mimic synchronous preparation crossing the deadline without the
                // outer timeout getting another poll before the write.
                tokio::time::advance(PREPARE_LIMIT).await;
                assert_eq!(
                    begin_recording().unwrap_err().code,
                    "ask_attachment_timeout"
                );
            })
            .await;
        assert!(!state.recording.load(Ordering::Relaxed));
    }

    #[tokio::test(start_paused = true)]
    async fn ask_pre_record_does_not_time_out_after_recording_starts() {
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        let outcome = AskPreRecord::new()
            .run(
                async {
                    begin_recording().unwrap();
                    cancel.send(()).unwrap();
                    tokio::time::sleep(PREPARE_LIMIT * 2).await;
                    HandlerOutcome::Streamed
                },
                async { cancelled.await.unwrap() },
            )
            .await;
        assert!(matches!(outcome, HandlerOutcome::Streamed));
    }

    #[tokio::test(start_paused = true)]
    async fn ask_pre_record_abandons_a_cancelled_write() {
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        let signalled = Arc::new(AtomicBool::new(false));
        let state = AskPreRecord::with_cancellation({
            let signalled = signalled.clone();
            move || signalled.load(Ordering::Relaxed)
        });
        let outcome = state
            .clone()
            .run(
                async {
                    signalled.store(true, Ordering::Relaxed);
                    cancel.send(()).unwrap();
                    assert_eq!(begin_recording().unwrap_err().code, "ask_cancelled");
                    std::future::pending().await
                },
                async { cancelled.await.unwrap() },
            )
            .await;
        let HandlerOutcome::Response(body) = outcome else {
            panic!("expected a typed tool result");
        };
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["errorCode"], "ask_cancelled", "{body}");
        assert!(!state.recording.load(Ordering::Relaxed));
    }
}
