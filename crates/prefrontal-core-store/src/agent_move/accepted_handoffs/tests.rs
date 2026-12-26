use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core::peer_messages::types::PeerMessageUrgency;

use super::*;
use crate::agent_move::chat_switches::tests::{
    computer, first_computer, Computer, FIRST_CUT, SECOND_CUT,
};
use crate::fed_handoff::{Family, Frame, PortableItem, PortablePeerMessage, Receive};
use crate::inbox::{InboxContext, InboxTarget, PEER_MESSAGE};

const WAITING: &str =
    "SELECT item_id FROM inbox_item WHERE state='pending' AND family='peer_message'";

pub(in crate::agent_move) fn message(pmid: &str, body: &str) -> PortablePeerMessage {
    PortablePeerMessage {
        pmid: pmid.into(),
        reply_to_pmid: None,
        one_way: false,
        body: body.into(),
        sender_agent_id: Some("other".into()),
        sender_name: "Other".into(),
        urgency: PeerMessageUrgency::Medium,
        created_at_ms: 3,
        verified_words: Vec::new(),
    }
}

fn frame(delivery: &str, epoch: i64, message: PortablePeerMessage) -> Frame {
    Frame {
        v: 2,
        delivery_id: delivery.into(),
        agent_id: "head".into(),
        gen: epoch,
        family: Family::Peer,
        sender: None,
        item: PortableItem {
            kind: PEER_MESSAGE.into(),
            attention: Attention::Wake,
            title: None,
            text: String::new(),
            created_at_ms: message.created_at_ms,
        },
        peer_messages: Some(vec![message]),
        supervisor_ask: None,
        chat_message: None,
    }
}

/// A third computer hands a message for the Fonso over to `to`, which accepts it.
pub(in crate::agent_move) fn hand_over(
    to: &Computer,
    delivery: &str,
    epoch: i64,
    message: PortablePeerMessage,
) {
    to.store.set_entorhinal_residence_current(true);
    let received = to.store.fed_receive(
        "box_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        &frame(delivery, epoch, message),
        50,
    );
    assert_eq!(received.unwrap(), Receive::Ack);
}

fn finish_at(computer: &Computer, delivery: &str, at: i64) {
    computer.sql(&format!(
        "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms={at}
         WHERE idempotency_key='peer_message:{delivery}';"
    ));
}

/// The sender never hears that A accepted, and repeats its message to B.
#[test]
fn a_finished_request_does_not_wake_the_fonso_again_on_its_next_computer() {
    let a = first_computer();
    hand_over(&a, "handoff_done", 1, message("pm_done", "Do it."));
    hand_over(&a, "handoff_old", 1, message("pm_old", "Long ago."));
    finish_at(&a, "handoff_done", 60);
    finish_at(&a, "handoff_old", 100 - KEEP_MS - 1);
    assert_eq!(a.list("SELECT item_id FROM inbox_item").len(), 2);

    let there = a.export(FIRST_CUT);
    let carried = BTreeMap::from([("handoff_done".to_owned(), 60)]);
    assert_eq!(there.0.accepted_handoffs, carried);
    let b = computer("b");
    b.receive(&there, "/b");
    hand_over(&b, "handoff_done", 2, message("pm_done", "Do it."));
    assert!(b.list(WAITING).is_empty());
    assert_eq!(
        b.list("SELECT object_key FROM bus_outbox WHERE object_kind='custody'"),
        ["handoff_done"],
        "the sender hears that it can stop"
    );

    // B made no item of it, and still tells the next computer.
    assert_eq!(b.export(SECOND_CUT).0.accepted_handoffs, carried);
}

#[test]
fn a_message_sent_from_here_does_not_come_back_with_the_fonso() {
    let a = first_computer();
    hand_over(&a, "handoff_mine", 1, message("pm_mine", "Do it."));
    finish_at(&a, "handoff_mine", 60);

    let b = computer("b");
    let notice = Notice::new("mine", Content::text("Do it."), Attention::Wake);
    let context = InboxContext::core("fixture_notice", Attention::Wake);
    let target = InboxTarget::Head("head".into());
    let sent = b.store.inbox_insert(&context, &target, &notice, &[], 1);
    let sent = sent.unwrap().unwrap().item_id.unwrap();
    let waiting = frame("handoff_mine", 1, message("pm_mine", "Do it."));
    let waiting = serde_json::to_string(&waiting).unwrap();
    b.store
        .with_board_write_for_test(|c| {
            c.execute("UPDATE inbox_item SET state='handed_off' WHERE item_id=?1", [&sent])?;
            c.execute(
                "INSERT INTO fed_handoff(delivery_id,item_id,agent_id,gen,family,dest_box,state,
                    sent_at_ms,attempt,frame_json)
                 VALUES('handoff_mine',?1,'head',1,'peer','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','sent',2,1,?2)",
                [&sent, &waiting],
            )
        })
        .unwrap();

    b.receive(&a.export(FIRST_CUT), "/b");
    assert_eq!(
        b.list("SELECT state FROM inbox_item WHERE idempotency_key='mine'"),
        ["delivered_remote"]
    );
    assert_eq!(b.list("SELECT state FROM fed_handoff"), ["accepted"]);
}
