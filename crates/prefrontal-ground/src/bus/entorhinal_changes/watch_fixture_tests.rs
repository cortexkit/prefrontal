//! A register watch that a test feeds by hand.

use super::*;
use cortexkit_bus_trait::{Revision, Tombstone};
use tokio::sync::mpsc;

pub type Update = Result<NatsRegisterWatchChange, &'static str>;

pub fn snapshot() -> Update {
    Ok(NatsRegisterWatchChange::Event(WatchEvent::Snapshot {
        entries: vec![RegisterEntry {
            key: "registry".into(),
            revision: Revision(1),
            value: vec![],
        }],
        revision: Revision(2),
    }))
}

pub fn put(key: &str, revision: u64) -> Update {
    put_value(key, revision, b"")
}

pub fn put_value(key: &str, revision: u64, value: &[u8]) -> Update {
    Ok(NatsRegisterWatchChange::Event(WatchEvent::Update(
        RegisterUpdate::Put(RegisterEntry {
            key: key.into(),
            revision: Revision(revision),
            value: value.to_vec(),
        }),
    )))
}

pub fn delete(key: &str, revision: u64) -> Update {
    Ok(NatsRegisterWatchChange::Event(WatchEvent::Update(
        RegisterUpdate::Delete(Tombstone {
            key: key.into(),
            revision: Revision(revision),
        }),
    )))
}

pub async fn watch(
    changes: Arc<Changes>,
) -> (
    mpsc::UnboundedSender<Update>,
    tokio::task::JoinHandle<Result<(), String>>,
) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let updates = futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|update| (update, receiver))
    });
    let task = tokio::spawn(async move { consume(Box::pin(updates), &changes).await });
    sender.send(snapshot()).unwrap();
    tokio::task::yield_now().await;
    (sender, task)
}

pub async fn advance(seconds: u64) {
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::task::yield_now().await;
}
