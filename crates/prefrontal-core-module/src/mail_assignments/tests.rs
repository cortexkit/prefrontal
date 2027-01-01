use std::collections::VecDeque;

use super::*;

const COMPUTER: &str = "01010101010101010101010101010101";
const AGENT: &str = "agent_0123456789abcdef";
const ONE: &str = include_str!("../../../../test-vectors/mail-assignments-v1/active-page-1.json");
const TWO: &str = include_str!("../../../../test-vectors/mail-assignments-v1/active-page-2.json");
const ACTIVE: &str = include_str!("../../../../test-vectors/mail-assignments-v1/active.json");
const REFUSED: [&str; 2] = [
    include_str!("../../../../test-vectors/mail-assignments-v1/active-refused-direct.json"),
    include_str!("../../../../test-vectors/mail-assignments-v1/active-refused-scoped.json"),
];

fn sample(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

#[tokio::test]
async fn mail_marker_during_read_invalidates_the_reply_and_is_seen_by_the_next_read() {
    use prefrontal_base::bus::entorhinal_changes::{watch_fixture, Changes};
    let changes = Arc::new(Changes::default());
    let marker = changes.mail();
    let (writer, watch) = watch_fixture::watch(changes).await;
    let first = marker.revision();
    let result = current_snapshot(
        |_| async {
            writer
                .send(watch_fixture::put_value("mail", 3, b"1"))
                .unwrap();
            tokio::task::yield_now().await;
            Ok(serde_json::from_value(sample(ACTIVE)["reply"].clone()).unwrap())
        },
        COMPUTER,
        || marker.revision() == first,
    )
    .await;
    assert_eq!(result, Err(ReadError::ChangedSnapshot));
    let next = marker.revision();
    let good = current_snapshot(
        |params| async move {
            assert_eq!(params, json!({}));
            Ok(serde_json::from_value(sample(ACTIVE)["reply"].clone()).unwrap())
        },
        COMPUTER,
        || marker.revision() == next,
    )
    .await
    .unwrap();
    assert_eq!(good.len(), 2);
    drop(writer);
    watch.await.unwrap().unwrap();
}

async fn replay(
    pages: impl IntoIterator<Item = Value>,
    computer: &str,
) -> Result<Vec<MailAssignment>, ReadError> {
    let mut pages: VecDeque<_> = pages.into_iter().collect();
    let result = read_all(
        |params| {
            let page = pages
                .pop_front()
                .expect("unexpected extra mail.active request");
            assert_eq!(
                params.get("cursor"),
                page["request"]["params"].get("cursor")
            );
            std::future::ready(
                serde_json::from_value(page["reply"].clone()).map_err(|_| ReadError::Unavailable),
            )
        },
        computer,
    )
    .await;
    assert!(pages.is_empty());
    result
}

#[tokio::test]
async fn mail_active_replays_exact_cursor_and_rejects_mixed_or_refused_snapshots() {
    let all = replay([sample(ACTIVE)], COMPUTER).await.unwrap();
    assert_eq!(
        all,
        replay([sample(ONE), sample(TWO)], COMPUTER).await.unwrap()
    );
    assert_eq!(all.len(), 2);
    let mut second = sample(TWO);
    for (field, changed) in [("log_position", "12"), ("residence_revision", "1")] {
        second["reply"]["result"][field] = json!(changed);
        assert_eq!(
            replay([sample(ONE), second.clone()], COMPUTER).await,
            Err(ReadError::ChangedSnapshot)
        );
        second = sample(TWO);
    }
    second["reply"]["result"]["sync_state"] = json!("stale");
    assert_eq!(
        replay([sample(ONE), second], COMPUTER).await,
        Err(ReadError::NotCurrent)
    );
    for refusal in REFUSED {
        assert_eq!(
            replay([sample(refusal)], COMPUTER).await,
            Err(ReadError::Unavailable)
        );
    }
    assert!(replay([sample(ACTIVE)], "different-computer")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn mail_local_head_registration_wakes_assignment_rechecks() {
    let manager = crate::manager_runtime::tests::runtime();
    let (feed, wake) = local_head_changes(&manager);
    manager
        .store
        .register_inbox_test_head(AGENT, "pi", "session")
        .unwrap();
    timeout(FIRST_RETRY, wake.notified()).await.unwrap();
    assert!(feed.take().is_some());
}

#[tokio::test]
async fn mail_refresh_filters_nonresident_and_replans_only_on_provider_set_changes() {
    let manager = crate::manager_runtime::tests::runtime();
    let store = &manager.store;
    store
        .register_inbox_test_head(AGENT, "pi", "session")
        .unwrap();
    let mut rows = replay([sample(ACTIVE)], COMPUTER).await.unwrap();
    let initial = store.refresh_mail_assignments(&rows, 100).unwrap();
    assert!(initial.changed);
    assert!(initial.pending_local);
    assert_eq!(initial.changed_providers, [AGENT.to_owned()].into());
    let other = rows.pop().unwrap();
    assert!(store.mail_tool_modules(&other.agent_id).unwrap().is_empty());
    assert_eq!(
        store.mail_tool_modules(AGENT).unwrap(),
        ["cerebellum".to_owned()].into()
    );
    let mut extra = rows.pop().unwrap();
    let first = extra.clone();
    extra.assignment_id = "extra".into();
    let doubled = store
        .refresh_mail_assignments(&[first.clone(), extra], 101)
        .unwrap();
    assert!(doubled.changed);
    assert!(!doubled.pending_local);
    assert!(doubled.changed_providers.is_empty());
    let halved = store
        .refresh_mail_assignments(std::slice::from_ref(&first), 102)
        .unwrap();
    assert!(halved.changed);
    assert!(halved.changed_providers.is_empty());
    store.mark_mail_assignments_unknown().unwrap();
    assert_eq!(
        store.mail_tool_modules(AGENT).unwrap(),
        ["cerebellum".to_owned()].into()
    );
    let mut gmail = other;
    gmail.agent_id = AGENT.into();
    let both = store
        .refresh_mail_assignments(&[first, gmail], 103)
        .unwrap();
    assert_eq!(both.changed_providers, [AGENT.to_owned()].into());
    assert_eq!(
        store.mail_tool_modules(AGENT).unwrap(),
        ["cerebellum".to_owned(), "plexus".to_owned()].into()
    );
}
