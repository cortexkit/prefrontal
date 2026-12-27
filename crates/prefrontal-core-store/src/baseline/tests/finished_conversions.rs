use super::*;
use rusqlite::OptionalExtension;

const REMOVED: &[&str] = &[
    "room_post_obligation",
    "campaign_spec_authorization",
    "campaign_publication_intent",
    "role_good_revision_legacy",
    "manager_task_first_send_backfill",
    "sidekick_journal_backfill",
    "ask_resolution_backfill",
    "attribution_backfill",
    "attribution_project_repair",
    "attribution_campaign_oneshot_repair",
    "catalog_cutover_adopted",
    "catalog_active_generation",
    "entorhinal_session_rekey",
    "agent_terminal_residence_repair",
    "manager_task_evaluation_pending_scorer",
    "harness_instance_transition",
    "work_execution_missing_origin_idx",
    "init_state",
    "entorhinal_user_seed",
    "effect_intent_group_f_open",
    "wake_fire_group_e_open",
    "wake_fire_peer_open",
];

#[test]
fn finished_conversions_drop_on_fresh_open_and_upgrade_without_losing_live_rows() {
    let scratch = ScratchDir::new("finished-conversions-migration");
    let upgraded = scratch.path().join("upgraded.db");
    let fresh = scratch.path().join("fresh.db");
    reconcile_only(&upgraded);
    let store =
        MigratingStore::for_open(cortexkit_store::open_sqlite(&descriptor(&upgraded)).unwrap());
    store
        .migrate(
            "dead_store_tables",
            &[Migration {
                version: 3,
                statements: include_str!("../../../migrations/921_retired_conversion_tables.sql"),
            }],
        )
        .unwrap();
    drop(store);
    let conn = Connection::open(&upgraded).unwrap();
    assert_eq!(
        recorded_versions(&conn).unwrap().get("dead_store_tables"),
        Some(&3)
    );
    conn.execute_batch(
        "PRAGMA foreign_keys=ON;
         INSERT INTO entorhinal_session_sync_pass VALUES
              ('runner_backfill',1),('ephemeral_backfill',2),('end_queue_sweep',3);
          INSERT INTO module_config(key,value_json,updated_at) VALUES
              ('seat_permission_backfill/v1','{}',1),('keep-test-config','{}',1);
         INSERT INTO room_members(room_id,member_key,harness,session_id,role,rsvp,created_at,updated_at)
             VALUES('room','member','broca','session','member','yes',1,1);
         INSERT INTO room_post_obligation(room_id,seq,agent_id,member_key,harness,session_id,
             posted_at,addressed,mention,chair_breakthrough)
             VALUES('room',1,'agent','member','broca','session',1,0,0,0);
         INSERT INTO persona_source_content VALUES('digest','source text');
         INSERT INTO role_good_revision(role_id,resolution_scope,source_revision_hash,tier_hashes_json,
             contract_hash,rendered_digest,composed_source_digest,served_at)
             VALUES('mason','scope','revision','[]','contract','rendered','digest',1);",
    ).unwrap();
    drop(conn);

    for path in [&fresh, &upgraded] {
        let store = AlfonsoCoreStore::open_cut_release(&descriptor(path)).unwrap();
        store.check_foreign_keys().unwrap();
        let conn = Connection::open(path).unwrap();
        assert_eq!(
            recorded_versions(&conn).unwrap().get("dead_store_tables"),
            Some(&6)
        );
        for name in REMOVED {
            let present: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema
                 WHERE name=?1 OR tbl_name=?1 OR instr(sql,?1)>0)",
                    [name],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(!present, "schema still refers to {name}");
        }
        assert!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='harness_instance')
                AND NOT EXISTS(SELECT 1 FROM sqlite_sequence WHERE name='harness_instance_transition')
                AND NOT EXISTS(SELECT 1 FROM module_config WHERE key='seat_permission_backfill/v1')",
            [],
            |row| row.get::<_, bool>(0),
        ).unwrap());
        conn.execute_batch(include_str!(
            "../../../migrations/944_retired_inbox_and_startup_objects.sql"
        ))
        .unwrap();
        let source: Option<String> = conn.query_row(
            "SELECT composed_source_snapshot FROM role_good_revision_resolved WHERE role_id='mason'",
            [],
            |row| row.get(0),
        ).optional().unwrap();
        if path == &upgraded {
            assert_eq!(source.as_deref(), Some("source text"));
            assert!(conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM module_config WHERE key='keep-test-config')",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap());
            let passes = conn
                .prepare("SELECT name, completed_at FROM entorhinal_session_sync_pass")
                .unwrap()
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(passes, [("end_queue_sweep".to_owned(), 3)]);
            assert!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM room_members WHERE room_id='room' AND member_key='member')",
                [], |row| row.get::<_, bool>(0),
            ).unwrap());
        } else {
            assert!(source.is_none());
        }
    }
}
