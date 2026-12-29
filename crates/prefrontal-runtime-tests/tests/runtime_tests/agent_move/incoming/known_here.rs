//! A Fonso comes to a computer that went on taking messages for it.

use super::*;
use prefrontal_core_store::fed_handoff::{Custody, CustodyOutcome, Frame, Receive};

const MESSAGE: &str = "pm_from_the_first_computer";
const BODY: &str = "Written after the Fonso left";

/// Put the Fonso on `box_id` in what both computers know from Entorhinal.
fn lives(a: &Rig, b: &Rig, box_id: &str, epoch: i64) {
    for (rig, own) in [(a, BOX_A), (b, BOX_B)] {
        rig.store.set_entorhinal_residence_current(true);
        rig.sql(&if own == box_id {
            format!("UPDATE entorhinal_residence SET status='held_here',holder_box=NULL,epoch={epoch} WHERE agent_id='head'")
        } else {
            format!("UPDATE entorhinal_residence SET status='held_elsewhere',holder_box='{box_id}',epoch={epoch} WHERE agent_id='head'")
        });
    }
}

async fn move_over(from: &Rig, to: &Rig, cut: &str, to_box: &str, arrived: impl FnOnce()) {
    let (_, door) = export(from, cut).await;
    let receiver = Receiver::new(to);
    receive(to, &door, &receiver, "agent_data.import", cut)
        .await
        .unwrap();
    arrived();
    receive(to, &door, &receiver, "agent_data.activate", cut)
        .await
        .unwrap();
    from.call(&door, "agent_data.release", &release_request(cut, to_box))
        .await
        .unwrap();
}

fn accept_message(rig: &Rig, id: &str, text: &str) {
    let body = json!({"kind":"peer_message","from_agent":"Other","content":text}).to_string();
    rig.store
        .queue_agent_delivery(
            AGENT,
            Some(id),
            &"a".repeat(64),
            body.as_bytes(),
            "normal",
            None,
            Some("other"),
            None,
            false,
        )
        .unwrap();
}

fn pass(rig: &Rig, box_id: &str) {
    let now = crate::clock::now_ms();
    prefrontal_base::bus::handoff::pass(rig.store.clone(), &format!("box_{box_id}"), 0, now)
        .unwrap();
}

/// The texts that wait for the Fonso.
fn waiting(rig: &Rig) -> Vec<String> {
    rig.conn()
        .prepare("SELECT json_extract(source_json,'$.full_text') FROM inbox_item WHERE target_id='head' AND state='pending' ORDER BY insert_seq")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// Each computer's daemon refuses an epoch of a scope that it has seen end, so
/// every arrival publishes the chat's scope above whatever either computer used.
#[tokio::test]
async fn a_fonso_keeps_its_scope_there_and_back_at_later_epochs() {
    let (a, b) = two_stores();
    a.store.register_head_session_scope(AGENT, 10).unwrap();
    let scope = |rig: &Rig| rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    let first = scope(&a);
    let mut last_epoch = first.scope_epoch;
    lives(&a, &b, BOX_A, 41);
    for (from, to, cut, to_box, epoch) in [(&a, &b, CUT, BOX_B, 42), (&b, &a, OTHER_CUT, BOX_A, 43)]
    {
        move_over(from, to, cut, to_box, || lives(&a, &b, to_box, epoch)).await;
        let arrived = scope(to);
        assert_eq!(arrived.scope_ref, first.scope_ref, "{cut}");
        assert!(arrived.removed_at.is_none(), "{cut}");
        assert!(arrived.scope_epoch > last_epoch, "{cut}");
        last_epoch = arrived.scope_epoch;
    }
}

/// The first computer numbers this message like one the Fonso carries, and the
/// hand-off to the second computer may be anywhere when the Fonso comes back.
#[tokio::test]
async fn a_message_from_the_first_computer_waits_once_after_the_fonso_came_back() {
    for (case, handed_over, copied, answered) in [
        ("not handed over yet", false, false, false),
        ("still under way", true, false, false),
        ("copied, answer under way", true, true, false),
        ("copied and answered", true, true, true),
    ] {
        let (a, b) = two_stores();
        accept_message(&a, "pm_before", "Written before it left");
        lives(&a, &b, BOX_A, 41);
        move_over(&a, &b, CUT, BOX_B, || lives(&a, &b, BOX_B, 42)).await;

        accept_message(&a, MESSAGE, BODY);
        let order = |rig: &Rig, id: &str| {
            let delivery = rig.store.get_agent_delivery(AGENT, id).unwrap().unwrap();
            delivery.committed_order.unwrap()
        };
        assert_eq!((order(&a, MESSAGE), order(&b, "pm_before")), (0, 0));
        let mut answer = None;
        if handed_over {
            pass(&a, BOX_A);
            let wire: String = a
                .conn()
                .query_row(
                    "SELECT frame_json FROM fed_handoff WHERE state='sent'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            let frame: Frame = serde_json::from_str(&wire).unwrap();
            if copied {
                let now = crate::clock::now_ms();
                let account = format!("box_{BOX_B}");
                let received = b.store.fed_receive(&account, BOX_A, &frame, now).unwrap();
                assert_eq!(received, Receive::Ack);
                let custody = Custody {
                    v: 1,
                    delivery_id: frame.delivery_id,
                    outcome: CustodyOutcome::Accepted,
                    holder: None,
                    gen: Some(frame.gen),
                };
                answer = Some(custody);
            }
        }
        let arrives = |answer: &Custody| {
            let account = format!("box_{BOX_A}");
            let now = crate::clock::now_ms();
            a.store.fed_custody(&account, BOX_B, answer, now).unwrap();
        };
        if answered {
            arrives(answer.as_ref().unwrap());
        }

        // Entorhinal names the first computer before that one has the rows, so
        // its hand-off pass can run in between.
        move_over(&b, &a, OTHER_CUT, BOX_A, || {
            lives(&a, &b, BOX_A, 43);
            pass(&a, BOX_A);
        })
        .await;
        pass(&a, BOX_A);
        for _ in 0..2 {
            let texts = waiting(&a);
            assert_eq!(texts.len(), 2, "{case}: {texts:?}");
            for text in [BODY, "Written before it left"] {
                let count = texts.iter().filter(|waiting| waiting.contains(text));
                assert_eq!(count.count(), 1, "{case}: {text}: {texts:?}");
            }
            // The answer that was under way settles nothing a second time.
            if let Some(answer) = &answer {
                arrives(answer);
            }
            pass(&a, BOX_A);
        }
        assert_eq!(order(&a, "pm_before"), 0, "{case}");
        assert!(order(&a, MESSAGE) > 0, "{case}");
        refcounts(&a, &b);
    }
}

#[tokio::test]
async fn a_peer_frame_after_the_return_snapshot_waits_for_the_new_residence() {
    let (a, b) = two_stores();
    lives(&a, &b, BOX_A, 41);
    move_over(&a, &b, CUT, BOX_B, || lives(&a, &b, BOX_B, 42)).await;
    let last = "pm_after_export";
    let text = "Peer sent during the return";
    for (pmid, body) in [(MESSAGE, BODY), (last, text)] {
        crate::agent_registry_ops::queue_peer_delivery(
            &a.store,
            AGENT,
            pmid,
            Some(pmid),
            None,
            false,
            "Other",
            None,
            Some(&prefrontal_core::rooms::RoomIdentity::new(
                "opencode",
                "external-session",
            )),
            body,
            "high",
        )
        .unwrap();
    }
    pass(&a, BOX_A);
    let frames: Vec<Frame> = a
        .conn()
        .prepare("SELECT frame_json FROM fed_handoff WHERE state='sent'")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|wire| serde_json::from_str(&wire.unwrap()).unwrap())
        .collect();
    let frame = |pmid| {
        frames
            .iter()
            .find(|frame| {
                frame
                    .peer_messages
                    .as_ref()
                    .is_some_and(|peers| peers.iter().any(|peer| peer.pmid == pmid))
            })
            .unwrap()
    };
    let accepted = frame(MESSAGE);
    let unseen = frame(last);
    assert_ne!(unseen.delivery_id, accepted.delivery_id);
    let account_a = format!("box_{BOX_A}");
    let account_b = format!("box_{BOX_B}");
    let receive_peer = |frame| {
        b.store
            .fed_receive(&account_b, BOX_A, frame, crate::clock::now_ms())
            .unwrap()
    };
    assert_eq!(receive_peer(accepted), Receive::Ack);
    let custody =
        |frame: &Frame| -> Custody {
            let payload: String = b.conn().query_row(
            "SELECT payload_json FROM bus_outbox WHERE object_kind='custody' AND object_key=?1",
            [&frame.delivery_id], |r| r.get(0),
        ).unwrap();
            serde_json::from_str(&payload).unwrap()
        };
    a.store
        .fed_custody(
            &account_a,
            BOX_B,
            &custody(accepted),
            crate::clock::now_ms(),
        )
        .unwrap();

    let (_, back) = export(&b, OTHER_CUT).await;
    assert_eq!(receive_peer(accepted), Receive::Ack);
    assert_eq!(receive_peer(unseen), Receive::Delay);
    assert_eq!(waiting(&b), [format!("Other ({MESSAGE}):\n{BODY}")]);
    let receiver = Receiver::new(&a);
    receive(&a, &back, &receiver, "agent_data.import", OTHER_CUT)
        .await
        .unwrap();
    lives(&a, &b, BOX_A, 43);
    receive(&a, &back, &receiver, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap();
    b.call(
        &back,
        "agent_data.release",
        &release_request(OTHER_CUT, BOX_A),
    )
    .await
    .unwrap();

    for _ in 0..2 {
        assert_eq!(receive_peer(unseen), Receive::Ack);
        let redirect = custody(unseen);
        assert_eq!(redirect.outcome, CustodyOutcome::AgentHeldElsewhere);
        a.store
            .fed_custody(&account_a, BOX_B, &redirect, crate::clock::now_ms())
            .unwrap();
        pass(&a, BOX_A);
        let waiting = waiting(&a);
        assert_eq!(waiting.iter().filter(|body| body.contains(text)).count(), 1);
    }
}
