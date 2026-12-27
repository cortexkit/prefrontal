use prefrontal_core::attestation::VerifiedWords;

use super::*;
use crate::agent_move::accepted_handoffs::tests::{hand_over, message};
use crate::agent_move::chat_switches::tests::{computer, first_computer, End, FIRST_CUT};

#[test]
fn a_message_that_waits_can_be_read_and_answered_on_the_next_computer() {
    let a = first_computer();
    let long = PortablePeerMessage {
        reply_to_pmid: Some("pm_question".into()),
        verified_words: vec![VerifiedWords::UserMessage {
            message_id: "msg_1".into(),
            part_index: 0,
            text: "Yes, send it.".into(),
        }],
        ..message("pm_waits", &"The whole report. ".repeat(500))
    };
    hand_over(&a, "handoff_waits", 1, long.clone());
    hand_over(&a, "handoff_done", 1, message("pm_done", "Told already."));
    a.sql(
        "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=60
         WHERE idempotency_key='peer_message:handoff_done';",
    );

    let there = a.export(FIRST_CUT);
    assert_eq!(there.0.peer_messages, [long.clone()]);
    let b = computer("b");
    b.receive(&there, "/b");

    assert_eq!(b.list("SELECT id FROM peer_messages"), ["pm_waits"]);
    let read = b
        .store
        .get_peer_message_for_agent("pm_waits", "head", false);
    assert_eq!(read.unwrap().unwrap().body, long.body);
    assert_eq!(
        b.store.peer_message_agent_stamps("pm_waits").unwrap(),
        Some((Some("other".into()), Some("head".into()))),
        "an answer goes to the sender"
    );
    let stored = b
        .store
        .with_read(|c| fed_handoff::portable_peer_message(c, "head", "pm_waits"));
    assert_eq!(stored.unwrap().unwrap().0, long);
    assert_eq!(b.list("SELECT to_session_id FROM peer_messages"), ["ses_a"]);

    a.release(FIRST_CUT, End::Moved, 300);
    for computer in [&a, &b] {
        let kept = "SELECT cut_id FROM agent_move_cut WHERE header_json LIKE '%whole report%'";
        assert!(computer.list(kept).is_empty());
    }
}

#[test]
fn restored_peer_receipt_does_not_restart_when_the_notice_moves() {
    use crate::inbox::{InboxContext, InboxTarget};
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};

    let a = first_computer();
    a.sql("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id,last_error)
           VALUES('pm_restored','Other','Head','Old message',20,'head','computer_replaced');
           INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,state,
              accepted_disposition,committed_order,queued_at_ms,expires_at_ms)
           VALUES('head','pm_restored',lower(hex(zeroblob(32))),x'7b7d','normal','accepted_queued','queued',1,20,30);");
    let family = crate::restored::INBOX_FAMILY;
    a.store
        .with_conn(|c| {
            crate::inbox::item::insert_tx(
                c,
                &InboxContext::core(family, Attention::Wake),
                &InboxTarget::Head("head".into()),
                &Notice::new(
                    "computer-restored:example",
                    Content::text("Backup history"),
                    Attention::Wake,
                ),
                &[],
                25,
            )
        })
        .unwrap()
        .unwrap();

    let b = computer("b");
    b.receive(&a.export(FIRST_CUT), "/b");
    assert_eq!(b.list("SELECT family FROM inbox_item"), [family]);
    assert!(b
        .list("SELECT delivery_id FROM agent_delivery WHERE delivery_id='pm_restored'")
        .is_empty());
    assert_eq!(
        a.list("SELECT delivery_id FROM agent_delivery WHERE delivery_id='pm_restored'"),
        ["pm_restored"]
    );
}
