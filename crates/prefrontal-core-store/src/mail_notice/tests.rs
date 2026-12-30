use super::*;
use crate::inbox::{
    ActivityObservation, BytesCommit, ClaimReply, ClaimTrigger, ClaimedInbox, DndLayerKey,
    InboxClaim, InboxReadOutcome, ReceiptOutcome, ReleaseClaim, ReleaseClaimReply, RenderedMember,
};
use cortexkit_role_agent_inbox::read::ItemState;

const HEAD: &str = "head";
const AT: i64 = 100;

fn open(dir: &crate::ScratchDir) -> AlfonsoCoreStore {
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "mail",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
}

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("mail-notice");
    let store = open(&dir);
    store
        .register_inbox_test_head(HEAD, "pi", "session")
        .unwrap();
    (dir, store)
}

fn about(revision: &str) -> MailNoticeAbout {
    MailNoticeAbout {
        assignment_id: "assigned".into(),
        revision: revision.into(),
        source: "apple_mail".into(),
        address: "billing@example.com".into(),
        count: 3,
        checked_at_ms: 88,
        reference: "ref-3".into(),
    }
}

fn assignment(revision: &str) -> MailAssignment {
    let about = about(revision);
    MailAssignment {
        agent_id: HEAD.into(),
        assignment_id: about.assignment_id,
        revision: about.revision,
        source: about.source,
        module_id: "cerebellum".into(),
        address: about.address,
    }
}

fn submit(
    store: &AlfonsoCoreStore,
    id: &str,
    about: &MailNoticeAbout,
    now: i64,
) -> Result<SubmitReply, SubmitRefusal> {
    store.submit_mail_notice(id, about, now).unwrap()
}

fn accept(store: &AlfonsoCoreStore, id: &str, about: &MailNoticeAbout) -> String {
    assert_eq!(
        submit(store, id, about, AT),
        Ok(SubmitReply::Accepted {
            accepted_at_ms: AT,
            replayed: false
        })
    );
    store
        .with_read(|c| {
            c.query_row(
                "SELECT item_id FROM mail_notice_batch WHERE batch_id=?1",
                [id],
                |r| r.get(0),
            )
        })
        .unwrap()
}

fn observation() -> ActivityObservation {
    ActivityObservation {
        boot_id: "boot".into(),
        sequence: 1,
        idle: true,
        capabilities: json!({}),
    }
}

fn claim(store: &AlfonsoCoreStore, ids: Vec<String>) -> ClaimReply {
    claim_at(store, ids, AT + 100)
}

fn claim_at(store: &AlfonsoCoreStore, ids: Vec<String>, now_ms: i64) -> ClaimReply {
    let target = InboxTarget::Head(HEAD.into());
    store
        .inbox_claim(&InboxClaim {
            expected_residence_epoch: store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .epoch,
            target,
            candidate_ids: ids,
            trigger: ClaimTrigger::Wake,
            observation: observation(),
            ride_only_ids: vec![],
            now_ms,
        })
        .unwrap()
}

#[test]
fn mail_notice_expires_at_thirty_days() {
    let (_dir, store) = fixture();
    let mut fresh = about("1");
    fresh.checked_at_ms = AT + 1;
    let aged = MailNoticeAbout {
        assignment_id: "assigned-aged".into(),
        address: "other@example.com".into(),
        checked_at_ms: AT,
        ..about("1")
    };
    let rows = [
        assignment("1"),
        MailAssignment {
            assignment_id: aged.assignment_id.clone(),
            address: aged.address.clone(),
            ..assignment("1")
        },
    ];
    store.replace_mail_assignments(&rows, AT).unwrap();
    let now = AT + 30 * 24 * 60 * 60 * 1000;
    let fresh_id = accept(&store, "fresh", &fresh);
    let aged_id = accept(&store, "aged", &aged);
    assert_eq!(store.inbox_listing(HEAD, now).unwrap().entries.len(), 1);
    let ClaimReply::Claimed(claimed) =
        claim_at(&store, vec![fresh_id.clone(), aged_id.clone()], now)
    else {
        panic!("a notice younger than 30 days should claim");
    };
    assert_eq!(
        claimed
            .items
            .iter()
            .map(|item| item.item_id.as_str())
            .collect::<Vec<_>>(),
        [fresh_id.as_str()]
    );

    let pulled_id = accept(&store, "pulled", &aged);
    assert_eq!(
        store.inbox_read_item(HEAD, &pulled_id, now).unwrap(),
        InboxReadOutcome::NotFound
    );
    let refreshed_id = accept(&store, "refreshed", &aged);
    assert!(
        store.replace_mail_assignments(&rows, now).unwrap(),
        "unchanged assignments can retire old notices"
    );
    for (batch, item) in [
        ("aged", aged_id),
        ("pulled", pulled_id),
        ("refreshed", refreshed_id),
    ] {
        assert_eq!(
            store
                .inbox_get(&item)
                .unwrap()
                .unwrap()
                .retired_reason
                .as_deref(),
            Some("mail_notice_expired")
        );
        assert_eq!(
            store.read_mail_notice(batch).unwrap(),
            BatchReply::Withdrawn { accepted_at_ms: AT }
        );
    }
}

fn peer(store: &AlfonsoCoreStore) -> String {
    store
        .inbox_insert(
            &InboxContext::core("peer_message", Attention::Wake),
            &InboxTarget::Head(HEAD.into()),
            &Notice::new("peer", Content::text("peer message"), Attention::Wake),
            &[],
            AT,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn send(store: &AlfonsoCoreStore, attempt: &ClaimedInbox) {
    let id = &attempt.attempt.attempt_id;
    store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: id.clone(),
            members: attempt
                .items
                .iter()
                .map(|item| RenderedMember {
                    item_id: item.item_id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes: b"notice".to_vec(),
            bytes_hash: "hash".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: 300,
        })
        .unwrap();
    assert!(store.inbox_mark_sending(id, 301).unwrap());
}

#[test]
fn mail_notice_replays_after_delivery_and_checks_all_members() {
    let (_dir, store) = fixture();
    store
        .replace_mail_assignments(&[assignment("1")], 90)
        .unwrap();
    let about = about("1");
    let item = accept(&store, "batch", &about);
    assert_eq!(
        submit(&store, "other", &about, 101),
        Ok(SubmitReply::EarlierWaiting {
            batch_id: "batch".into()
        })
    );
    let ClaimReply::Claimed(attempt) = claim(&store, vec![item]) else {
        panic!("mail should claim")
    };
    assert!(!store.withdraw_mail_notice("assigned", "1", 202).unwrap());
    assert_eq!(
        store.read_mail_notice("batch").unwrap(),
        BatchReply::Waiting { accepted_at_ms: AT }
    );
    send(&store, &attempt);
    assert_eq!(
        store
            .inbox_receipt(&attempt.attempt.attempt_id, &ReceiptOutcome::Landed, 302)
            .unwrap()
            .changed_items,
        1
    );
    store.replace_mail_assignments(&[], 400).unwrap();
    assert_eq!(
        store.read_mail_notice("batch").unwrap(),
        BatchReply::Delivered { accepted_at_ms: AT }
    );
    assert_eq!(
        store.close_mail_notice("batch", 401).unwrap(),
        BatchReply::Delivered { accepted_at_ms: AT }
    );
    assert_eq!(
        submit(&store, "batch", &about, 402),
        Ok(SubmitReply::Accepted {
            accepted_at_ms: AT,
            replayed: true
        })
    );
    let changed = MailNoticeAbout { count: 4, ..about };
    assert_eq!(
        submit(&store, "batch", &changed, 403),
        Err(SubmitRefusal::BatchConflict)
    );
    assert_eq!(
        store.read_mail_notice("other").unwrap(),
        BatchReply::Unknown
    );
}

#[test]
fn mail_notice_unconfirmed_delivery_still_blocks_the_next_batch() {
    let (_dir, store) = fixture();
    store
        .replace_mail_assignments(&[assignment("1")], 90)
        .unwrap();
    let about = about("1");
    let item = accept(&store, "batch", &about);
    let ClaimReply::Claimed(attempt) = claim(&store, vec![item.clone()]) else {
        panic!("mail should claim");
    };
    send(&store, &attempt);
    store
        .inbox_receipt(&attempt.attempt.attempt_id, &ReceiptOutcome::Unknown, 302)
        .unwrap();
    assert_eq!(
        store.inbox_get(&item).unwrap().unwrap().state,
        ItemState::Unconfirmed
    );
    assert_eq!(
        store.close_mail_notice("batch", 303).unwrap(),
        BatchReply::Waiting { accepted_at_ms: AT }
    );
    assert_eq!(
        submit(&store, "next", &about, 304),
        Ok(SubmitReply::EarlierWaiting {
            batch_id: "batch".into()
        })
    );
    assert!(!store.withdraw_mail_notice("assigned", "1", 305).unwrap());
}

#[test]
fn mail_notice_restarts_unknown_and_can_be_invalidated_again() {
    let (dir, store) = fixture();
    let about = about("1");
    assert_eq!(
        submit(&store, "mail", &about, 89),
        Err(SubmitRefusal::AssignmentsUnknown)
    );
    assert!(store
        .replace_mail_assignments(&[assignment("1")], 90)
        .unwrap());
    assert!(!store
        .replace_mail_assignments(&[assignment("1")], 91)
        .unwrap());
    let mail = accept(&store, "mail", &about);
    let peer = peer(&store);
    drop(store);
    let store = open(&dir);
    assert_eq!(
        submit(&store, "fresh", &about, 120),
        Err(SubmitRefusal::AssignmentsUnknown)
    );
    assert_eq!(store.inbox_listing(HEAD, 121).unwrap().entries.len(), 1);
    assert_eq!(
        store.inbox_read_item(HEAD, &mail, 122).unwrap(),
        InboxReadOutcome::NotFound
    );
    let ClaimReply::Claimed(claimed) = claim(&store, vec![mail.clone(), peer.clone()]) else {
        panic!("peer should claim")
    };
    assert_eq!(
        claimed
            .items
            .iter()
            .map(|i| i.item_id.as_str())
            .collect::<Vec<_>>(),
        [peer.as_str()]
    );
    assert_eq!(
        store.inbox_get(&mail).unwrap().unwrap().state,
        ItemState::Pending
    );
    assert!(store
        .replace_mail_assignments(&[assignment("1")], 300)
        .unwrap());
    assert_eq!(store.inbox_listing(HEAD, 301).unwrap().entries.len(), 2);
    store.mark_mail_assignments_unknown().unwrap();
    assert_eq!(
        submit(&store, "fresh", &about, 302),
        Err(SubmitRefusal::AssignmentsUnknown)
    );
    assert_eq!(store.inbox_listing(HEAD, 303).unwrap().entries.len(), 1);
    assert!(store
        .replace_mail_assignments(&[assignment("1")], 304)
        .unwrap());
    assert!(matches!(
        store.inbox_read_item(HEAD, &mail, 305).unwrap(),
        InboxReadOutcome::Read { .. }
    ));
    assert_eq!(
        store.read_mail_notice("mail").unwrap(),
        BatchReply::Delivered { accepted_at_ms: AT }
    );
}

#[test]
fn mail_notice_revision_change_retires_dnd_held_notice_and_preserves_receipt() {
    let (_dir, store) = fixture();
    store
        .replace_mail_assignments(&[assignment("1")], 90)
        .unwrap();
    let first = about("1");
    let second = about("2");
    let dnd = DndLayerKey::UserAgent(HEAD.into());
    store.inbox_dnd_set(&dnd, 1000, 99).unwrap().unwrap();
    let item = accept(&store, "first", &first);
    assert!(store.inbox_listing(HEAD, 101).unwrap().entries[0].held);
    assert!(matches!(
        claim(&store, vec![item.clone()]),
        ClaimReply::NothingClaimable
    ));
    assert_eq!(
        submit(&store, "second", &second, 201),
        Ok(SubmitReply::AssignmentNotCurrent)
    );
    assert_eq!(
        store.read_mail_notice("second").unwrap(),
        BatchReply::Unknown
    );
    store
        .replace_mail_assignments(&[assignment("2")], 202)
        .unwrap();
    assert_eq!(
        store
            .inbox_get(&item)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("mail_assignment_changed")
    );
    assert!(store.inbox_listing(HEAD, 203).unwrap().entries.is_empty());
    assert_eq!(
        store.read_mail_notice("first").unwrap(),
        BatchReply::Withdrawn { accepted_at_ms: AT }
    );
    assert_eq!(
        submit(&store, "first", &first, 204),
        Ok(SubmitReply::Accepted {
            accepted_at_ms: AT,
            replayed: true
        })
    );
    assert_eq!(
        submit(&store, "second", &second, 205),
        Ok(SubmitReply::Accepted {
            accepted_at_ms: 205,
            replayed: false
        })
    );
    store.mark_mail_assignments_unknown().unwrap();
    assert!(!store.withdraw_mail_notice("assigned", "1", 206).unwrap());
    assert!(store.withdraw_mail_notice("assigned", "2", 207).unwrap());
    assert!(!store.withdraw_mail_notice("assigned", "2", 208).unwrap());
    assert_eq!(
        store.read_mail_notice("second").unwrap(),
        BatchReply::Withdrawn {
            accepted_at_ms: 205
        }
    );
}

#[test]
fn mail_notice_claim_rechecks_assignment_without_blocking_a_peer() {
    let (_dir, store) = fixture();
    store
        .replace_mail_assignments(&[assignment("1")], 90)
        .unwrap();
    let mail = accept(&store, "batch", &about("1"));
    let peer = peer(&store);
    // Exercise the claim's own guard without the refresh's eager retirement.
    store
        .with_conn(|c| c.execute("DELETE FROM mail_assignment", []))
        .unwrap();
    assert_eq!(store.inbox_listing(HEAD, 101).unwrap().entries.len(), 1);
    let ClaimReply::Claimed(claimed) = claim(&store, vec![mail.clone(), peer.clone()]) else {
        panic!("peer should claim")
    };
    assert_eq!(
        claimed
            .items
            .iter()
            .map(|i| i.item_id.as_str())
            .collect::<Vec<_>>(),
        [peer.as_str()]
    );
    assert_eq!(
        store
            .inbox_get(&mail)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("mail_assignment_changed")
    );
    assert_eq!(
        store.read_mail_notice("batch").unwrap(),
        BatchReply::Withdrawn { accepted_at_ms: AT }
    );
}

#[test]
fn mail_notice_release_claim_withholds_only_unverified_mail() {
    let (_dir, store) = fixture();
    store
        .replace_mail_assignments(&[assignment("1")], 90)
        .unwrap();
    let dnd = DndLayerKey::UserAgent(HEAD.into());
    store.inbox_dnd_set(&dnd, 1000, 99).unwrap().unwrap();
    let mail = accept(&store, "batch", &about("1"));
    let peer = peer(&store);
    store.inbox_dnd_clear(&dnd, 102).unwrap();
    let release = store.inbox_open_releases().unwrap().pop().unwrap();
    assert!(release.members.contains(&mail) && release.members.contains(&peer));
    store.mark_mail_assignments_unknown().unwrap();
    let ReleaseClaimReply::Claimed(claimed) = store
        .inbox_release_claim(&ReleaseClaim {
            release_id: release.release_id,
            expected_residence_epoch: store
                .inbox_target_residence(&InboxTarget::Head(HEAD.into()))
                .unwrap()
                .unwrap()
                .epoch,
            observation: observation(),
            now_ms: 200,
        })
        .unwrap()
    else {
        panic!("peer should claim after DND")
    };
    assert_eq!(
        claimed
            .items
            .iter()
            .map(|i| i.item_id.as_str())
            .collect::<Vec<_>>(),
        [peer.as_str()]
    );
    assert_eq!(
        store.inbox_get(&mail).unwrap().unwrap().state,
        ItemState::Pending
    );
}

#[test]
fn mail_notice_concurrent_submit_and_close_agree_on_winner() {
    let (_dir, store) = fixture();
    store
        .replace_mail_assignments(&[assignment("1")], 90)
        .unwrap();
    let barrier = std::sync::Barrier::new(2);
    let (submitted, closed) = std::thread::scope(|s| {
        let submitter = s.spawn(|| {
            barrier.wait();
            submit(&store, "race", &about("1"), AT).unwrap()
        });
        barrier.wait();
        let closed = store.close_mail_notice("race", AT + 1).unwrap();
        (submitter.join().unwrap(), closed)
    });
    let pending = store
        .inbox_pending_items(&InboxTarget::Head(HEAD.into()))
        .unwrap();
    match (submitted, &closed) {
        (SubmitReply::Closed, BatchReply::Closed) => assert!(pending.is_empty()),
        (
            SubmitReply::Accepted {
                accepted_at_ms: AT,
                replayed: false,
            },
            BatchReply::Waiting { accepted_at_ms: AT },
        ) => assert_eq!(pending.len(), 1),
        other => panic!("submit and close disagreed: {other:?}"),
    }
    assert_eq!(store.read_mail_notice("race").unwrap(), closed);
    assert_eq!(store.close_mail_notice("race", AT + 2).unwrap(), closed);
}

#[test]
fn mail_notice_batch_retention_keeps_ninety_days_and_never_prunes_waiting() {
    let (_dir, store) = fixture();
    store
        .replace_mail_assignments(&[assignment("1")], 90)
        .unwrap();
    accept(&store, "old-accepted", &about("1"));
    assert!(store.withdraw_mail_notice("assigned", "1", AT + 1).unwrap());
    accept(&store, "still-waiting", &about("1"));
    store.mark_mail_assignments_unknown().unwrap();
    assert_eq!(
        store.close_mail_notice("old-closed", AT).unwrap(),
        BatchReply::Closed
    );
    assert_eq!(
        submit(&store, "old-closed", &about("2"), AT + 2),
        Ok(SubmitReply::Closed)
    );
    let boundary = AT + 90 * 24 * 60 * 60 * 1000;
    assert_eq!(store.prune_reply_receipts(boundary).unwrap(), 0);
    assert_eq!(store.prune_reply_receipts(boundary + 1).unwrap(), 2);
    assert_eq!(
        store.read_mail_notice("old-accepted").unwrap(),
        BatchReply::Unknown
    );
    assert_eq!(
        store.read_mail_notice("old-closed").unwrap(),
        BatchReply::Unknown
    );
    assert_eq!(
        store.read_mail_notice("still-waiting").unwrap(),
        BatchReply::Waiting { accepted_at_ms: AT }
    );
}

#[test]
fn the_notice_names_the_count_the_address_and_the_reading_call() {
    let mut about = MailNoticeAbout {
        assignment_id: "assignment-1".into(),
        revision: "7".into(),
        source: "gmail".into(),
        address: "billing@example.com".into(),
        count: 1,
        checked_at_ms: 100,
        reference: "batch-a".into(),
    };
    assert_eq!(
        super::mail_text(&about),
        "1 new mail to billing@example.com. List it in a codemode program: `await tools.mail_gmail({\"action\":\"list\",\"assignment_id\":\"assignment-1\",\"batch_ref\":\"batch-a\",\"revision\":\"7\"})`. Guide: knowhow(id=\"tool-mail-gmail-v1\")."
    );
    about.count = 3;
    about.source = "apple_mail".into();
    let text = super::mail_text(&about);
    assert!(text.starts_with("3 new mails to billing@example.com. List them in a"));
    assert!(text.contains("tools.mail_apple("));
    assert!(text.ends_with("knowhow(id=\"tool-mail-apple-v1\")."));
}
