use std::sync::atomic::{AtomicBool, Ordering};

use prefrontal_core_store::change_journal::JournalConfig;

use super::*;

#[tokio::test]
async fn pending_asks_resume_resyncs_when_an_ask_commits_inside_the_journal_read() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    state.store.set_journal_config(JournalConfig {
        min_interval: Duration::from_secs(30),
        ..JournalConfig::default()
    });
    let journal = state.store.watch_journal(JournalOp::PendingAsks);
    journal.evaluate_now(|_| ()).unwrap();

    let phone = rig.phone(11).await;
    let method = "ask.watch_pending_for_user";
    let corr = rig.send(phone, method, json!({})).await;
    let first = rig.next(phone, corr).await.notice();
    let mut client = PhoneModel::default();
    let full = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    client.resync(&first, &full);
    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));

    // The pinned journal snapshot misses the commit; the served read sees it.
    let committed = Arc::new(AtomicBool::new(false));
    state
        .store
        .set_journal_snapshot_pause(JournalOp::PendingAsks, {
            let state = Arc::downgrade(&state);
            let committed = Arc::clone(&committed);
            Some(Arc::new(move || {
                if !committed.swap(true, Ordering::SeqCst) {
                    record_user_ask(&state.upgrade().unwrap(), "ask-during-replay", "ses_a");
                }
            }))
        });
    let corr = rig
        .send(phone, method, json!({"cursor": first["cursor"]}))
        .await;
    let resumed = rig.next(phone, corr).await.notice();
    state
        .store
        .set_journal_snapshot_pause(JournalOp::PendingAsks, None);
    assert!(committed.load(Ordering::SeqCst));
    assert_eq!(resumed["kind"], "resync", "{resumed}");
    let full = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    client.resync(&resumed, &full);
    assert!(client.pending().contains_key("ask-during-replay"));
    rig.module.shutdown().await;
}
