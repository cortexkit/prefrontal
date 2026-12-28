use crate::common;

use common::host_rig::{spawn_single_root_entorhinal_with_residence, HostState, Rig};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

fn created_agent_id(reply: &Value) -> String {
    reply
        .pointer("/agent/agent_id")
        .and_then(Value::as_str)
        .expect("agent.create returns an agent id")
        .to_owned()
}

async fn wait_for_post_echo(conn: &Connection, room: &str, after_seq: i64) -> i64 {
    let deadline = tokio::time::Instant::now() + common::head_runner::ROOM_CREATE_ECHO_TIMEOUT;
    loop {
        if let Some(seq) = conn
            .query_row(
                "SELECT min(seq) FROM room_events WHERE room_id=?1 AND kind='post' AND seq>?2",
                params![room, after_seq],
                |row| row.get::<_, Option<i64>>(0),
            )
            .unwrap()
        {
            return seq;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the hub did not echo the next post in {room} after {after_seq}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[tokio::test]
#[ignore]
async fn room_wake_keeps_the_room_wait_transcript_unconsumed() {
    let mut rig = Rig::start_capturing_logs(
        "room-wake-text",
        "prov-room-wake-text",
        HostState::default(),
    )
    .await;
    let target = "room-wake-target";
    let poster = "room-wake-poster";
    let conn = Connection::open(rig.core_store_path()).unwrap();
    let machine: String = conn
        .query_row(
            "SELECT machine_id FROM machine_binding WHERE binding_kind='local'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let agent = created_agent_id(&rig.register_head("opencode", target, json!({
        "role":"workspace_head", "name":"Room reader", "tag":"room-reader", "workspace_id":"room-wake-workspace",
        "residence":{"machine_id":machine,"harness":"opencode","address_json":{"version":1,"server":"test","session":target}}
    })).await);
    // The runner binding supplies the working directory. This registry-less rig
    // still needs a durable project key for room events with no project stamp.
    conn.execute(
        "UPDATE agent SET role='head', project_id='room-wake-project', workspace_id=NULL WHERE agent_id=?1",
        [&agent],
    )
    .unwrap();
    common::ensure_head(&rig.core_store_path(), "opencode", poster);
    let poster_agent: String = conn.query_row(
        "SELECT agent_id FROM agent WHERE json_extract(residence_address_json,'$.session')=?1 AND terminal_reason IS NULL",
        [poster], |row| row.get(0),
    ).unwrap();
    super::manager_llm_runner_substrate_e2e::init_git_project_at(&rig.project_root);
    let (_residence_stop, _) = spawn_single_root_entorhinal_with_residence(
        &rig.daemon.connection_file,
        &rig.project_root,
        machine,
        vec![agent.clone(), poster_agent.clone()],
    )
    .await;
    let created = rig
        .head_tool(
            target,
            "room",
            json!({
                "action":"create","title":"room wake text",
                "invitees":[{"agent_id":poster_agent,"role":"member"}]
            }),
        )
        .await;
    let room = common::head_runner::created_room_id(&created);
    // The create replies before the hub echo applies it; wait for the room.
    let deadline = tokio::time::Instant::now() + common::head_runner::ROOM_CREATE_ECHO_TIMEOUT;
    loop {
        let reply = rig
            .head_tool(target, "room_wait", json!({"room_id":room, "budget_ms":0}))
            .await;
        if !common::head_runner::room_still_creating(&reply, room) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the hub echo never applied the room create: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    for session in [target, poster] {
        let reply = rig
            .head_tool(session, "room_wait", json!({"room_id":room, "budget_ms":0}))
            .await;
        common::head_runner::tool_text(&reply);
    }
    let sent = rig
        .head_tool(
            target,
            "room",
            json!({"action":"post","room_id":room,"text":"question for the thread"}),
        )
        .await;
    common::head_runner::tool_text(&sent);
    // Like create, post can reply before the room hub's echo applies locally.
    let root = wait_for_post_echo(&conn, room, 0).await;
    let before: (i64, i64) = conn
        .query_row(
            "SELECT ack_cursor,served_seq FROM room_members WHERE room_id=?1 AND agent_id=?2",
            params![room, agent],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let body = format!("{}\nThe answer survives the digest.", "context ".repeat(25));
    let posted = rig
        .head_tool(
            poster,
            "room",
            json!({"action":"post","room_id":room,"text":body,"reply_to_seq":root}),
        )
        .await;
    common::head_runner::tool_text(&posted);
    let reply_seq = wait_for_post_echo(&conn, room, root).await;
    // The hub resolves the recipient's residence after the echo. Wait for the
    // specific inbox wake before checking that it leaves both cursors alone.
    let fold = format!("room_fold:{room}:{agent}:{reply_seq}");
    let deadline = tokio::time::Instant::now() + common::head_runner::ROOM_CREATE_ECHO_TIMEOUT;
    loop {
        let queued: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_item
                 WHERE delegated_source='room_post' AND idempotency_key=?1 AND attention='wake')",
                [&fold],
                |row| row.get(0),
            )
            .unwrap();
        if queued {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the thread reply did not queue a wake for {agent}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    rig.op("manager.run_inbox_pass", json!({})).await;
    let after: (i64, i64) = conn
        .query_row(
            "SELECT ack_cursor,served_seq FROM room_members WHERE room_id=?1 AND agent_id=?2",
            params![room, agent],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(after, before, "a queued wake must not move read cursors");
    let read = rig
        .head_tool(target, "room_wait", json!({"room_id":room, "budget_ms":0}))
        .await;
    let transcript = common::head_runner::tool_text(&read);
    assert!(
        transcript.contains("question for the thread"),
        "{transcript}"
    );
    assert!(
        transcript.contains("The answer survives the digest."),
        "{transcript}"
    );
}
