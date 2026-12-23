use super::runtime;

#[test]
fn nodark_primary_check_never_reads_room_history() {
    let rt = runtime();
    let session = "ses_nodark_metadata";
    rt.store
        .seed_board_boot_agent_for_tests(
            "ag_nodark",
            session,
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute_batch("ALTER TABLE room_events RENAME TO hidden_room_events")
        .unwrap();

    assert!(
        rt.rooms.board_room_is_primary_for_session(session),
        "primary eligibility must not read or fold any room events"
    );
    assert!(!rt.rooms.board_room_is_primary_for_session("ses_missing"));
    rt.store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET residence_address_json=json_set(residence_address_json,'$.session','ses_nodark_moved') WHERE agent_id='ag_nodark'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(
        !rt.rooms.board_room_is_primary_for_session(session),
        "the current residence must remain authoritative without room events"
    );
    assert!(rt
        .rooms
        .board_room_is_primary_for_session("ses_nodark_moved"));
}
