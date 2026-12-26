use std::sync::Arc;

use prefrontal_core_store::{room_hub::RoomHubPass, AlfonsoCoreStore};
use tokio::time::Instant;

use super::RoomHubChanges;

/// Recipients handed to their inboxes between two waits, so a long queue never
/// holds a thread or the store's writer for its whole length.
const BATCH: usize = 64;

/// Hand queued room posts to their recipients' inboxes as soon as a commit
/// queues them. The recipients of a shared post are queued only once it is
/// known which computer each of them is on, which can be long after the post
/// was announced here, so the announcement can't start this.
///
/// The store takes one recipient at a time in the order they were queued, so
/// this may run beside a local post that delivers its own recipients.
pub async fn run_fanout(store: Arc<AlfonsoCoreStore>) {
    let changes = RoomHubChanges::new(&store, RoomHubPass::PostFanout);
    loop {
        changes.begin_pass();
        let queue = Arc::clone(&store);
        let drained = tokio::task::spawn_blocking(move || queue.drain_room_post_fanout(BATCH))
            .await
            .map_err(|error| error.to_string())
            .and_then(|drained| drained.map_err(|error| error.to_string()));
        match drained {
            Ok(BATCH) => continue,
            Ok(_) => {}
            // The failed recipient stays queued. Try again after the next commit
            // to the queue or at the deadline below.
            Err(error) => {
                crate::log_throttle::throttled!(warn, "rooms.fanout", error; %error, "rooms.fanout.retry");
            }
        }
        changes
            .wait_until(Instant::now() + RoomHubChanges::BACKSTOP)
            .await;
    }
}
