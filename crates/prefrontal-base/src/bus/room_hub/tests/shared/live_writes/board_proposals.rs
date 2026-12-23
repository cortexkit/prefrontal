use super::*;

#[tokio::test]
async fn room_board_proposals_are_queued_at_hub_echo_not_at_admission() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "board-proposal-origin");
    let b_db = Database::new(&dir, "board-proposal-replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let fleet = Fleet::new();
    let room = "rm_hub_board_proposals";
    let identity = RoomIdentity::new("opencode", "local-agent");
    bind_agent(&a_db, AGENT, &identity, BOX);
    let input = create_input(room, RoomKind::Channel, vec![invite(identity, Some(AGENT))]);
    a.mutate_operator_room(
        OperatorRoomMutationAction::Create(&input),
        None,
        &operator(),
    )
    .unwrap();
    settle(&fleet, &a, &a, &b).await;
    a.with_board_write_for_test(|c| {
        c.execute_batch(
            "INSERT OR IGNORE INTO board(agent) VALUES ('agent_aaaaaaaa');
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
            VALUES ('agent_aaaaaaaa','lane','Ship','',1,0,1,1);
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at)
             VALUES ('agent_aaaaaaaa','item','lane',0,'Check routing a123456','active',1);",
        )
    })
    .unwrap();
    pending_id(
        a.admit_room_post(
            room,
            &operator().device,
            &post_input("Committed striatum `a123456789`", 7_000),
            false,
            Some(&operator()),
            &[],
        )
        .unwrap(),
    );
    assert!(a.pending_room_board_posts(10).unwrap().is_empty());
    settle(&fleet, &a, &a, &b).await;
    let posts = a.pending_room_board_posts(10).unwrap();
    let [post] = posts.as_slice() else {
        panic!("expected one queued post at hub echo")
    };
    a.propose_room_board_updates(post, &[], 8_000).unwrap();
    assert_eq!(a_db.count("SELECT count(*) FROM inbox_item WHERE family='room_board_proposal' AND attention='ride'"), 1);
    assert_eq!(
        a_db.count("SELECT count(*) FROM room_board_proposal WHERE item_id='item'"),
        1
    );
}
