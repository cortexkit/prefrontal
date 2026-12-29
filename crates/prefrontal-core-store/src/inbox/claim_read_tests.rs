//! A claim holds the store's only writer, so it reads each item's body once.

use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::params;
use serde_json::json;

fn fixture() -> crate::AlfonsoCoreStore {
    fixture_in(crate::ScratchDir::new("inbox-claim-reads"))
}

fn fixture_in(dir: crate::ScratchDir) -> crate::AlfonsoCoreStore {
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-claim-reads",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store
        .register_inbox_test_head("head", "pi", "session")
        .unwrap();
    store
}

fn head() -> InboxTarget {
    InboxTarget::Head("head".into())
}

fn post(store: &crate::AlfonsoCoreStore, target: &InboxTarget, family: &str, key: &str) -> String {
    store
        .inbox_insert(
            &InboxContext::core(family, Attention::Wake)
                .with_source(json!({"detail": key.repeat(50)}), false),
            target,
            &Notice::new(key, Content::text(key.repeat(100)), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn observation(idle: bool) -> ActivityObservation {
    ActivityObservation {
        boot_id: "boot".into(),
        sequence: 1,
        idle,
        capabilities: json!({}),
    }
}

/// Every claimed item was read once in the claim, and equals its committed row.
fn assert_read_once(
    store: &crate::AlfonsoCoreStore,
    claimed: &ClaimedInbox,
    read: &std::collections::BTreeMap<String, usize>,
    expected: &[String],
) {
    assert_eq!(
        claimed
            .items
            .iter()
            .map(|item| item.item_id.clone())
            .collect::<Vec<_>>(),
        expected
    );
    for item in &claimed.items {
        let stored: i64 = store
            .with_read(|c| {
                c.query_row(
                    "SELECT length(CAST(source_json AS BLOB))+length(CAST(notice_json AS BLOB))
                     FROM inbox_item WHERE item_id=?1",
                    [&item.item_id],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(read.get(&item.item_id).copied(), Some(stored as usize));
        assert_eq!(
            store.inbox_get(&item.item_id).unwrap().as_ref(),
            Some(item),
            "the reply describes the committed row"
        );
    }
}

#[test]
fn a_claim_reads_each_winner_once_and_skips_an_item_withdrawn_after_planning() {
    let store = fixture();
    let ids = ["first", "withdrawn", "second"].map(|key| post(&store, &head(), "claim-test", key));
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state='retired',retired_reason='withdrawn',terminal_at_ms=2
                 WHERE item_id=?1",
                params![ids[1]],
            )
        })
        .unwrap();
    let request = InboxClaim {
        target: head(),
        candidate_ids: ids.to_vec(),
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: store
            .inbox_target_residence(&head())
            .unwrap()
            .unwrap()
            .epoch,
        observation: observation(false),
        ride_only_ids: vec![],
        now_ms: 10,
    };
    let (reply, read) =
        read_metrics::measure_inbox_body_reads(|| store.inbox_claim(&request).unwrap());
    let ClaimReply::Claimed(claimed) = reply else {
        panic!("expected a claim, found {reply:?}");
    };
    assert_read_once(&store, &claimed, &read, &[ids[0].clone(), ids[2].clone()]);
}

#[test]
fn a_release_claim_reads_each_member_once() {
    let store = fixture();
    let ids = ["first", "second"].map(|key| post(&store, &head(), "claim-test", key));
    let dnd = DndLayerKey::UserAgent("head".into());
    store.inbox_dnd_set(&dnd, 1_000, 101).unwrap().unwrap();
    store.inbox_dnd_clear(&dnd, 102).unwrap();
    let release = store.inbox_open_releases().unwrap().pop().unwrap();
    let request = ReleaseClaim {
        release_id: release.release_id,
        expected_residence_epoch: store
            .inbox_target_residence(&head())
            .unwrap()
            .unwrap()
            .epoch,
        observation: observation(true),
        now_ms: 103,
    };
    let (reply, read) =
        read_metrics::measure_inbox_body_reads(|| store.inbox_release_claim(&request).unwrap());
    let ReleaseClaimReply::Claimed(claimed) = reply else {
        panic!("expected a claim, found {reply:?}");
    };
    assert_read_once(&store, &claimed, &read, &ids);
}

#[test]
fn a_follow_up_claim_reads_each_winner_once() {
    let store = fixture();
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,
                    recovery_state,progress_json,row_version,time_created,time_updated)
                 VALUES('worker','worker-session','broca','completed','completed','live','{}',4,1,1)",
                [],
            )
        })
        .unwrap();
    store
        .register_inbox_test_worker_scope("worker", &"b".repeat(32), "broca", 1)
        .unwrap();
    let worker = InboxTarget::Worker("worker".into());
    let ids = ["first", "second"].map(|key| post(&store, &worker, "parent_answer_to_worker", key));
    let target = store.inbox_follow_up_targets().unwrap().pop().unwrap();
    let request = FollowUpClaim {
        task_id: "worker".into(),
        expected_row_version: target.row_version,
        expected_residence_epoch: target.residence.as_ref().map(|r| r.epoch),
        candidate_ids: ids.to_vec(),
        ride_only_ids: vec![],
        observation: observation(true),
        now_ms: 10,
    };
    let (reply, read) =
        read_metrics::measure_inbox_body_reads(|| store.inbox_follow_up_claim(&request).unwrap());
    let FollowUpReply::Claimed(claimed) = reply else {
        panic!("expected a claim, found {reply:?}");
    };
    assert_read_once(&store, &claimed, &read, &ids);
}

/// A runner recognizes a repeated send only by its ID.
#[test]
fn a_store_put_back_sends_the_same_bundle_under_the_same_id() {
    let dir = crate::ScratchDir::new("inbox-claim-restored");
    let path = dir.join("store.db");
    let restored = dir.join("restored").join("store.db");
    std::fs::create_dir(restored.parent().unwrap()).unwrap();
    let [on_its_way, taken_back] = ["on-its-way", "taken-back"].map(|name| {
        let folder = dir.join(name);
        std::fs::create_dir(&folder).unwrap();
        folder.join("store.db")
    });
    let store = fixture_in(dir);
    for key in ["first", "second"] {
        post(&store, &head(), "claim-test", key);
    }
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute("VACUUM INTO ?1", [restored.to_string_lossy()])
        .unwrap();
    let claim = |store: &crate::AlfonsoCoreStore, now_ms| {
        let candidate_ids = store
            .with_read(|c| {
                c.prepare(
                    "SELECT item_id FROM inbox_item WHERE state='pending' ORDER BY insert_seq",
                )?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()
            })
            .unwrap();
        let reply = store
            .inbox_claim(&InboxClaim {
                target: head(),
                candidate_ids,
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: observation(true),
                ride_only_ids: Vec::new(),
                now_ms,
            })
            .unwrap();
        let ClaimReply::Claimed(claimed) = reply else {
            panic!("{reply:?}")
        };
        assert_eq!(claimed.items.len(), 2);
        claimed.attempt
    };
    let sent = claim(&store, 10);
    let older = crate::AlfonsoCoreStore::open(&crate::dev_descriptor(
        "inbox-claim-reads",
        restored.to_string_lossy(),
    ))
    .unwrap();
    assert_eq!(claim(&older, 20).send_id, sent.send_id);

    // Taken back and sent again on purpose: the runner must not answer for the first send.
    // A store put back to before or after that arrives at the same new ID.
    let copy = |to: &std::path::Path| {
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute("VACUUM INTO ?1", [to.to_string_lossy()])
            .unwrap();
    };
    copy(&on_its_way);
    assert!(store.inbox_abandon(&sent.attempt_id, 30).unwrap());
    copy(&taken_back);
    let again = claim(&store, 1_000_000);
    assert_ne!(again.send_id, sent.send_id);
    for (path, open) in [(&on_its_way, true), (&taken_back, false)] {
        let store = crate::AlfonsoCoreStore::open(&crate::dev_descriptor(
            "inbox-claim-reads",
            path.to_string_lossy(),
        ))
        .unwrap();
        assert_eq!(store.inbox_abandon(&sent.attempt_id, 40).unwrap(), open);
        assert_eq!(claim(&store, 2_000_000).send_id, again.send_id);
    }
}
