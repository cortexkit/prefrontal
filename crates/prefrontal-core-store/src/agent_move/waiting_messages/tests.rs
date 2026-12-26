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
