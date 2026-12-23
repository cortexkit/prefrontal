//! `sink.room.post`: a flow posts to a room as its agent.
//!
//! A post in a local room is answered by the transaction that writes it. A room
//! shared across computers gets its order from the hub, so the store only sends
//! the post there, and this waits a moment for it to come back with its
//! sequence number. When it takes longer, the flow gets the retryable storage
//! refusal; its next request with the same receipt finds the post it sent.
use super::*;
use crate::flow_approvals::RevokedInstalls;
use prefrontal_core_store::FlowRoomPost;

/// The longest one request waits for its post to come back from the hub.
const HUB_WAIT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoomPostRequest {
    stamp: prefrontal_core_store::flow_install::FlowBoardStamp,
    room_id: String,
    text: String,
    #[serde(default)]
    mentions: Vec<String>,
    receipt_key: String,
}

pub(super) enum Step {
    Answered(Value),
    Sent { key: String, replayed: bool },
}

pub(super) async fn dispatch(
    store: &Arc<AlfonsoCoreStore>,
    identity: basal_authority::FlowIdentity,
    revocations: Arc<RevokedInstalls>,
    params: Value,
    now: u64,
) -> Result<Value, SinkError> {
    let writer = Arc::clone(store);
    // The revocation check holds a lock while it runs the write, so the wait
    // starts only after this returns.
    let step = run_blocking(move || {
        identity.with_authority(&revocations, true, |authority| {
            admit(&writer, params, now, authority)
        })
    })
    .await?;
    match step {
        Step::Answered(reply) => Ok(reply),
        Step::Sent { key, replayed } => wait_for_hub(store, key, replayed, HUB_WAIT).await,
    }
}

pub(super) fn admit(
    store: &AlfonsoCoreStore,
    params: Value,
    now: u64,
    authority: FlowSinkAuthority<'_>,
) -> Result<Step, SinkError> {
    let digest = payload_digest(&params)?;
    let request: RoomPostRequest = decode(params)?;
    check_identity("stamp.", &request.stamp.flow_id, request.stamp.flow_version)?;
    if request.receipt_key.is_empty()
        || request.receipt_key.len() > 256
        || request.receipt_key.chars().any(char::is_control)
    {
        return Err(invalid(
            "receipt_key",
            "must be 1 to 256 bytes without control characters",
        ));
    }
    let now = i64::try_from(now).map_err(|_| invalid("now", "exceeds the signed 64-bit range"))?;
    let key = json!([ROOM_POST_OP, request.stamp.flow_id, request.receipt_key]).to_string();
    let post = store
        .commit_flow_room_post_with_authority(
            &request.stamp,
            &request.room_id,
            &request.text,
            &request.mentions,
            &key,
            &digest,
            now,
            authority,
        )
        .map_err(|error| {
            let retry = match &error {
                FlowBoardStoreError::Refusal {
                    code: "room_post_rate_limited",
                    detail: Some(ms),
                } => ms.parse::<i64>().ok(),
                _ => None,
            };
            let mut error = SinkError::from(error);
            if let Some(ms) = retry {
                error.detail = Some(json!({"retry_after_ms": ms}));
            }
            error
        })?;
    Ok(match post {
        FlowRoomPost::Answered(reply) => Step::Answered(reply),
        FlowRoomPost::Sent { replayed } => Step::Sent { key, replayed },
    })
}

/// Wait until the hub returns the post saved under `key`, reading the store
/// only after commits that may have settled it.
pub(super) async fn wait_for_hub(
    store: &Arc<AlfonsoCoreStore>,
    key: String,
    replayed: bool,
    limit: Duration,
) -> Result<Value, SinkError> {
    // Settling a post removes its pending row in the same commit. Subscribe
    // before the first read, so a commit in between still wakes this.
    let changes = store.change_feed().subscribe(Some(&["room_hub_pending"]));
    let wake = Arc::new(tokio::sync::Notify::new());
    let notify = Arc::clone(&wake);
    changes.set_waker(Arc::new(move || notify.notify_one()));
    let answer = tokio::time::timeout(limit, async {
        loop {
            let store = Arc::clone(store);
            let key = key.clone();
            let answer = run_blocking(move || Ok(store.flow_room_post_answer(&key)?)).await?;
            if let Some(answer) = answer {
                return Ok(answer);
            }
            wake.notified().await;
        }
    })
    .await;
    match answer {
        Ok(answer) => answer.map(|mut reply| {
            reply["replayed"] = json!(replayed);
            reply
        }),
        Err(_) => Err(still_on_its_way()),
    }
}

/// The storage refusal a flow retries with the same receipt.
pub(super) fn still_on_its_way() -> SinkError {
    FlowBoardStoreError::Storage(CoreStoreError::new(
        "the shared room post has not come back from the hub yet".into(),
    ))
    .into()
}
