use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use cortexkit_role_agent_inbox::withdraw::WithdrawRequest;
use rusqlite::{params, Connection};

/// Every claim-block kind the current schema accepts.
const ALL_KINDS: [&str; 6] = [
    "busy",
    "capability",
    "target_session_missing",
    "backoff",
    "activity_unknown",
    "no_adapter",
];

fn insert_block(c: &Connection, id: &str, state: &str, kind: &str) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
            family,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
         VALUES(?1,'test','test','head','head','test',?1,'{}','wake',0,?2,1)",
        params![id, state],
    )?;
    c.execute(
        "INSERT INTO inbox_claim_block(item_id,kind,boot_id,activity_seq,residence_epoch,
            capabilities_json,retry_at_ms,refusal_count,created_at_ms)
         VALUES(?1,?2,'boot',1,7,'{}',100,3,1)",
        params![id, kind],
    )?;
    Ok(())
}

fn block_count(c: &Connection, id: &str) -> rusqlite::Result<i64> {
    c.query_row(
        "SELECT count(*) FROM inbox_claim_block WHERE item_id=?1",
        [id],
        |r| r.get(0),
    )
}

#[test]
fn terminal_transitions_remove_every_block_kind_in_the_same_transaction() {
    let c = crate::baseline::test_connection();
    for from in ["pending", "in_flight", "unconfirmed"] {
        for to in ["landed", "retired"] {
            for kind in ALL_KINDS {
                let id = format!("{from}-{to}-{kind}");
                insert_block(&c, &id, from, kind).unwrap();
                let tx = c.unchecked_transaction().unwrap();
                tx.execute(
                    "UPDATE inbox_item SET state=?2 WHERE item_id=?1",
                    params![id, to],
                )
                .unwrap();
                assert_eq!(block_count(&tx, &id).unwrap(), 0, "{id}");
                tx.rollback().unwrap();
                assert_eq!(block_count(&c, &id).unwrap(), 1, "{id}");
                c.execute(
                    "UPDATE inbox_item SET state=?2 WHERE item_id=?1",
                    params![id, to],
                )
                .unwrap();
                assert_eq!(block_count(&c, &id).unwrap(), 0, "{id}");
            }
        }
    }
}

#[test]
fn deleting_an_item_removes_its_block_without_disabling_foreign_keys() {
    let c = crate::baseline::test_connection();
    c.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    insert_block(&c, "deleted", "pending", "busy").unwrap();
    c.execute("DELETE FROM inbox_item WHERE item_id='deleted'", [])
        .unwrap();
    assert_eq!(block_count(&c, "deleted").unwrap(), 0);
}

#[test]
fn undelivered_state_changes_preserve_claim_blocks() {
    let c = crate::baseline::test_connection();
    for kind in ALL_KINDS {
        insert_block(&c, kind, "pending", kind).unwrap();
        for state in ["in_flight", "unconfirmed", "pending"] {
            c.execute(
                "UPDATE inbox_item SET state=?2 WHERE item_id=?1",
                params![kind, state],
            )
            .unwrap();
            assert_eq!(block_count(&c, kind).unwrap(), 1, "{kind}: {state}");
        }
    }
}

#[test]
fn a_claim_ends_a_missing_adapter_hold() {
    let c = crate::baseline::test_connection();
    insert_block(&c, "no-adapter", "pending", "no_adapter").unwrap();
    let observation = ActivityObservation {
        boot_id: "boot".into(),
        sequence: 1,
        idle: false,
        capabilities: serde_json::json!({}),
    };
    assert!(!claim::blocked(&c, "no-adapter", 7, &observation, 50).unwrap());
}

#[test]
fn withdrawing_an_item_removes_its_claim_block() {
    let dir = crate::ScratchDir::new("inbox-claim-block-withdraw");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-claim-block-withdraw",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    let context = InboxContext::core("sender", Attention::Wake);
    let target = InboxTarget::Head("head".into());
    let id = store
        .inbox_insert(
            &context,
            &target,
            &Notice::new("withdraw", Content::text("withdraw"), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO inbox_claim_block(item_id,kind,created_at_ms) VALUES(?1,'busy',1)",
                [&id],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .inbox_withdraw(
            &context,
            &target,
            &WithdrawRequest::idempotency("withdraw"),
            2,
        )
        .unwrap();
    assert_eq!(
        store.inbox_get(&id).unwrap().unwrap().state,
        ItemState::Retired
    );
    assert_eq!(store.with_read(|c| block_count(c, &id)).unwrap(), 0);
}
