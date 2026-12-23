use super::*;
use crate::flow_instance::{instance_flow_id, InstanceOp, InstanceReply, ReplyDisposition};

/// Run `write` and assert that it stamped no board and queued no
/// board-change outbox row. Flow-install changes still take a change sequence,
/// so the global sequence may move.
fn publishes_nothing<T>(store: &AlfonsoCoreStore, write: impl FnOnce() -> T) -> T {
    let board_rows = || {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM bus_outbox WHERE family='board'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    let (stamps, rows) = (store.board_change_snapshot().unwrap().1, board_rows());
    let result = write();
    assert_eq!(store.board_change_snapshot().unwrap().1, stamps);
    assert_eq!(board_rows(), rows);
    result
}

fn updated_at(store: &AlfonsoCoreStore, flow: &str) -> i64 {
    store.flow_instance(flow).unwrap().unwrap().updated_at_ms
}

#[test]
fn flow_instance_writes_publish_only_for_boards_waiting_on_that_flow() {
    let store = fixture();
    let [waiter, indirect, unrelated] =
        ["Waiter", "Indirect", "Unrelated"].map(|name| make_agent(&store, name, AgentRole::Head));
    let watched = instance_flow_id("dark-wake", &waiter);
    let other = instance_flow_id("dark-wake", &unrelated);
    write(&store, |tx| {
        add_board(tx, &waiter, Some(&format!("flow:{watched}")))?;
        add_board(tx, &indirect, Some(&format!("item:{waiter}/item")))?;
        add_board(tx, &unrelated, None)
    });

    // A new instance row can change how a waiting item shows its flow.
    let since = store.board_change_snapshot().unwrap().0;
    store
        .upsert_flow_instance("dark-wake", &waiter, None, None, 100)
        .unwrap();
    changed(&store, since, &[&waiter, &indirect]);

    // Nothing waits on the other flow, and markers and replies change no
    // column a board reads.
    publishes_nothing(&store, || {
        store
            .upsert_flow_instance("dark-wake", &unrelated, None, None, 110)
            .unwrap()
    });
    let marker = |at| {
        publishes_nothing(&store, || {
            store
                .commit_flow_instance_marker(&other, InstanceOp::Remove, at)
                .unwrap()
                .generation
        })
    };
    let reply = |generation, reply, at| {
        publishes_nothing(&store, || {
            store
                .record_flow_instance_reply(&other, generation, reply, at)
                .unwrap()
        })
    };
    let lost = |reason: &str| InstanceReply::TransportError {
        reason: reason.into(),
    };

    let generation = marker(111);
    assert_eq!(
        reply(generation, lost("lost_route"), 112),
        ReplyDisposition::Outstanding
    );
    assert_eq!(updated_at(&store, &other), 112);
    // The same failure again leaves the row untouched; a new reason is recorded.
    reply(generation, lost("lost_route"), 113);
    assert_eq!(updated_at(&store, &other), 112);
    reply(generation, lost("timeout"), 114);
    assert_eq!(updated_at(&store, &other), 114);
    assert_eq!(
        reply(generation, InstanceReply::AgentAway, 115),
        ReplyDisposition::Outstanding
    );
    assert_eq!(
        reply(generation, InstanceReply::Applied, 116),
        ReplyDisposition::Converged
    );
    let generation = marker(117);
    let refusal = InstanceReply::DefinitiveRefusal {
        reason: "agent_unknown".into(),
    };
    assert_eq!(reply(generation, refusal, 118), ReplyDisposition::Refused);
    let generation = marker(119);
    let stale = InstanceReply::GenerationStale {
        current: generation + 5,
    };
    assert_eq!(reply(generation, stale, 120), ReplyDisposition::Superseded);
    let generation = marker(121);
    assert_eq!(
        reply(generation, InstanceReply::GenerationConflict, 122),
        ReplyDisposition::Resend {
            generation: generation + 1
        }
    );
    assert_eq!(
        reply(generation + 1, InstanceReply::GenerationConflict, 123),
        ReplyDisposition::Parked
    );
}
