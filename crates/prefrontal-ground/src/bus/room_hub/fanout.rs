use std::sync::Arc;

use prefrontal_core_store::{
    background_pass::{with_own_pass_writes, PassOwner},
    AlfonsoCoreStore,
};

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
    crate::background_owner::serve(Arc::clone(&store), PassOwner::RoomFanout, move || {
        run_fanout_pass(Arc::clone(&store))
    })
    .await;
}

pub async fn run_fanout_pass(store: Arc<AlfonsoCoreStore>) -> Result<Option<i64>, String> {
    let drained = tokio::task::spawn_blocking(move || {
        with_own_pass_writes(PassOwner::RoomFanout, || {
            store.drain_room_post_fanout(BATCH)
        })
    })
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())?;
    let now = crate::relay_custody::now_ms();
    // A full batch may leave recipients queued. Otherwise retain the room
    // owner's existing repair interval for changes outside Core's writer.
    Ok(Some(if drained == BATCH {
        now
    } else {
        now.saturating_add(RoomHubChanges::BACKSTOP.as_millis() as i64)
    }))
}
