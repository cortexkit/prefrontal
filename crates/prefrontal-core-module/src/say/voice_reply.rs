use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{json, Value};
use subc_client_rs::{
    CallError, CallOptions, ConsumerError, NotSentCause, RetryBackoff, SubcConsumer,
};
use subc_protocol::{BindIdentity, RouteTarget};
use subc_transport::AuthError;
use tokio::time::{sleep, timeout_at, Instant};

const ATTEMPTS: usize = 3;
const ATTEMPT_LIMIT: Duration = Duration::from_millis(1500);
const DELIVERY_LIMIT: Duration = Duration::from_secs(5);
const RETRY_DELAY: Duration = Duration::from_millis(75);

pub(super) async fn deliver(connection: PathBuf, module: String, args: Value) {
    let deadline = Instant::now() + DELIVERY_LIMIT;
    let body = serde_json::to_vec(&json!({"method":"voice_front.reply", "params":args}))
        .expect("voice reply JSON serializes");
    for attempt in 1..=ATTEMPTS {
        let limit = deadline.min(Instant::now() + ATTEMPT_LIMIT);
        let failure = match timeout_at(limit, call(&connection, &module, body.clone())).await {
            Ok(Ok(())) => return,
            Ok(Err(failure)) => failure,
            Err(_) => Failure::Transport,
        };
        if matches!(failure, Failure::Transport)
            && attempt < ATTEMPTS
            && Instant::now() + RETRY_DELAY < deadline
        {
            // Reuse the call key when a reply is lost: the voice front deduplicates it.
            sleep(RETRY_DELAY).await;
            continue;
        }
        tracing::warn!(
            module,
            call_key = args["call_key"].as_str(),
            attempt,
            reason = failure.kind(),
            "voice front reply dropped: the live call will not speak this say reply"
        );
        return;
    }
}

enum Failure {
    Transport,
    Refused,
    UnexpectedReply,
}

impl Failure {
    fn kind(&self) -> &'static str {
        match self {
            Self::Transport => "transport",
            Self::Refused => "refused",
            Self::UnexpectedReply => "unexpected_reply",
        }
    }
}

fn call_failure(error: CallError) -> Failure {
    match error {
        CallError::OutcomeUnknown(_) | CallError::StaleRouteHandle(_) | CallError::RouteDead(_) => {
            Failure::Transport
        }
        CallError::NotSent(_)
            if matches!(
                error.not_sent_cause(),
                Some(
                    NotSentCause::RouteOpenAbandoned
                        | NotSentCause::BeforeQueue
                        | NotSentCause::WriterCapacity
                        | NotSentCause::WriterRejected
                )
            ) =>
        {
            Failure::Transport
        }
        _ => Failure::Refused,
    }
}

async fn call(connection: &Path, module: &str, body: Vec<u8>) -> Result<(), Failure> {
    let consumer =
        SubcConsumer::connect(connection, Default::default())
            .await
            .map_err(|error| match error {
                ConsumerError::Connect { .. }
                | ConsumerError::Closed
                | ConsumerError::Auth {
                    source:
                        AuthError::Io { .. }
                        | AuthError::UnexpectedEof { .. }
                        | AuthError::Timeout { .. },
                    ..
                } => Failure::Transport,
                _ => Failure::Refused,
            })?;
    let options = CallOptions {
        timeout: ATTEMPT_LIMIT,
        route_retry: RetryBackoff {
            max_attempts: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    // This route belongs to prefrontal, not to the head or the runner session.
    // Use request on the opened handle so only the loop above resends the payload.
    let route = prefrontal_base::route_open::open_route(
        &consumer,
        RouteTarget::ManagementSurface {
            module_id: module.into(),
        },
        BindIdentity::new(prefrontal_core::MODULE_ID, "voice-front-reply"),
        options.clone(),
    )
    .await
    .map_err(call_failure)?;
    let reply = consumer
        .request(&route, body, options)
        .await
        .map_err(call_failure)?;
    let reply: Value = serde_json::from_slice(&reply).map_err(|_| Failure::UnexpectedReply)?;
    match reply.pointer("/result/outcome").and_then(Value::as_str) {
        Some("accepted" | "no_call" | "duplicate") => Ok(()),
        _ => Err(Failure::UnexpectedReply),
    }
}
