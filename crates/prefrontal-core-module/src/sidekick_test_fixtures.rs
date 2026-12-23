//! Helpers for tests that need an owner-scoped sidekick item.

use prefrontal_core_store::awaited_work::sidekick::{
    FinishParams, Outcome, SidekickItem, SidekickRead,
};
use prefrontal_core_store::AlfonsoCoreStore;

pub fn seed_sidekick_item(store: &AlfonsoCoreStore, key: &str, session: &str, now: i64) {
    store
        .open_sidekick_item(key, session, None, now)
        .unwrap()
        .unwrap();
}

pub fn finish_sidekick_item(store: &AlfonsoCoreStore, key: &str, text: &str, now: i64) {
    assert!(store
        .finish_sidekick_item(
            &FinishParams::new("prefrontal", key, Outcome::Done, text),
            false,
            false,
            now
        )
        .unwrap()
        .unwrap());
}

pub fn owned_sidekick_item(store: &AlfonsoCoreStore, key: &str, session: &str) -> SidekickItem {
    match store.read_sidekick_item(key, session, None).unwrap().0 {
        SidekickRead::Owned(item) => item,
        _ => panic!("expected {session} to own sidekick item {key}"),
    }
}
