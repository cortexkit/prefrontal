use super::*;
use crate::agent_move::FORMAT_V3;
use crate::{dev_descriptor, open_cut_migrated_for_tests, ScratchDir};
use serde_json::json;

const BINDING_FRAME: &[u8] = br#"{"table":"runner_head_binding","row":{
    "agent_id":"head","runner_module":"runner","native_session":"session","harness":"broca"
}}"#;

pub(super) fn header() -> MoveHeader {
    MoveHeader {
        format: FORMAT_V3.into(),
        agent_id: "head".into(),
        cut_id: "cut".into(),
        origin_machine_id: "origin".into(),
        providers: vec![],
        generation: 1,
        project_id: Some("project".into()),
        workspace_id: None,
        runner_module: "runner".into(),
        harness: "broca".into(),
        native_session: "session".into(),
        residence_epoch: 1,
        residence_address: json!({}),
        entorhinal_epoch: 1,
        inbox_cutoff: 0,
        inbox_hold_started_at_ms: None,
        frozen_at_ms: None,
        counts: BTreeMap::from([("runner_head_binding".into(), 1)]),
        rooms_told: None,
        head_scope: None,
        chat_switches: vec![],
        accepted_handoffs: BTreeMap::new(),
        peer_messages: vec![],
        ask_extras: Default::default(),
        tools_chosen: None,
    }
}

#[test]
fn legacy_v3_configuration_rows_fit_the_migrated_schema() {
    let dir = ScratchDir::new("legacy-v3-config");
    let open = |name| {
        open_cut_migrated_for_tests(&dev_descriptor(
            name,
            dir.join(format!("{name}.sqlite")).to_string_lossy(),
        ))
        .unwrap()
    };
    let origin = open("legacy-origin");
    let binding = origin
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
                    project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
                 VALUES ('head','runner','broca','session','/origin','{}','{}','plan',1,1);",
            )?;
            let values = membership::project(
                conn,
                membership::table("runner_head_binding")?,
                r#"["head"]"#,
            )?;
            membership::encode_row("runner_head_binding", values)
        })
        .unwrap();
    let mut header = header();
    header.counts.insert("agent_configuration".into(), 1);
    header.counts.insert("agent_configuration_item".into(), 1);
    let content = MoveContent::decode(&header, [
        binding.as_slice(),
        br#"{"table":"agent_configuration","row":{"agent_id":"head","persona_id":"@example/persona",
             "persona_version":"1.0.0","revision":1,"updated_at_ms":1,"updated_by":"person"}}"#,
        br#"{"table":"agent_configuration_item","row":{"agent_id":"head","kind":"skill",
             "item_id":"fixture-extra","checked":1,"delivery":"search","served_by":null,
             "unticked_tools_json":null,"settings_json":null}}"#,
    ]).unwrap();
    assert_eq!(
        content.rows[2].values.get("legacy_catalog_flow"),
        Some(&json!(0))
    );

    let db = open("legacy-destination");
    db.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        assert!(content.check_import_collisions(&tx, false, &[])?.is_none());
        let plan = MoveBindingPlan {
            project_root: "/destination",
            plan_json: "{}",
            plan_identity: "plan",
        };
        content.apply(&tx, &plan, 5)?.unwrap();
        tx.commit()
    })
    .unwrap();
    let saved = db.agent_configuration("head").unwrap().unwrap();
    assert_eq!(saved.persona_id, "@example/persona");
    assert_eq!(saved.persona_incarnation, None);
    assert_eq!(saved.autonomy_level, None);
    assert!(!saved.autonomy_only);
    assert_eq!(saved.items[0].item_id, "fixture-extra");
    assert_eq!(saved.items[0].incarnation, None);
    assert!(db.agent_persona_options("head").unwrap().is_empty());
}

#[test]
fn carried_asks_restore_omitted_routing_fields_and_keep_escalation() {
    let dir = ScratchDir::new("carried-ask-routing");
    let open = |name| {
        open_cut_migrated_for_tests(&dev_descriptor(
            name,
            dir.join(format!("{name}.sqlite")).to_string_lossy(),
        ))
        .unwrap()
    };
    let origin = open("ask-routing-origin");
    let destination = open("ask-routing-destination");
    let mut header = header();
    header.counts.insert("ask_requests".into(), 2);
    let frames = origin
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
                    project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
                 VALUES ('head','runner','broca','session','/origin','{}','{}','plan',1,1);
                 INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,
                    question,asked_at,supervisor_agent_id,escalated_at)
                 VALUES ('ordinary','user','session','head','Continue?',2,NULL,NULL),
                        ('escalated','user','session','head','Continue?',2,'supervisor',3);",
            )?;
            [
                ("runner_head_binding", r#"["head"]"#),
                ("ask_requests", r#"["ordinary"]"#),
                ("ask_requests", r#"["escalated"]"#),
            ]
            .into_iter()
            .map(|(name, key)| {
                let values = membership::project(conn, membership::table(name)?, key)?;
                if key == r#"["ordinary"]"# {
                    assert!(!values.contains_key("supervisor_agent_id"));
                    assert!(!values.contains_key("escalated_at"));
                }
                membership::encode_row(name, values)
            })
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    let content = MoveContent::decode(&header, frames.iter().map(Vec::as_slice)).unwrap();
    destination
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let plan = MoveBindingPlan {
                project_root: "/destination",
                plan_json: "{}",
                plan_identity: "plan",
            };
            content.apply(&tx, &plan, 5)?.unwrap();
            let routing =
                |id: &str| {
                    tx.query_row(
                    "SELECT supervisor_agent_id,escalated_at FROM ask_requests WHERE request_id=?1",
                    [id],
                    |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<i64>>(1)?)),
                )
                };
            assert_eq!(routing("ordinary")?, (None, None));
            assert_eq!(routing("escalated")?, (Some("supervisor".into()), Some(3)));
            tx.commit()
        })
        .unwrap();
}

#[test]
fn v3_carries_flow_intent_outcomes_and_done_mark_without_a_configuration_row() {
    let dir = ScratchDir::new("v3-flow-configuration");
    let db = open_cut_migrated_for_tests(&dev_descriptor(
        "v3-flow-config",
        dir.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let mut header = header();
    db.with_conn(|conn| {
        conn.execute_batch(
            "INSERT INTO agent_catalog_flow_desired
                 (agent_id,package,desired,generation,answered,pending_request_key,pending_expected_revision)
                 VALUES ('head','@example/flow','on',5,0,'pending',0);
             INSERT INTO agent_catalog_flow_outcome VALUES
                 ('head','first','{\"code\":\"not_installed\"}'),
                 ('head','second','{\"code\":\"not_installed\"}'),
                 ('other','first','{}');
             INSERT INTO agent_legacy_flow_rewrite VALUES ('head');
             INSERT INTO agent_catalog_hire_fence VALUES ('head','hire','@example/persona','1.0.0',12);",
        )?;
        let selected = membership::select(conn, &header)?.unwrap();
        assert_eq!(selected, [
            ("agent_catalog_flow_desired", r#"["head","@example/flow"]"#.into()),
            ("agent_catalog_flow_outcome", r#"["head","first"]"#.into()),
            ("agent_catalog_flow_outcome", r#"["head","second"]"#.into()),
            ("agent_legacy_flow_rewrite", r#"["head"]"#.into()),
        ]);
        let mut frames = vec![BINDING_FRAME.to_vec()];
        for (name, key) in selected {
            let row = membership::project(conn, membership::table(name)?, &key)?;
            frames.push(membership::encode_row(name, row)?);
            *header.counts.entry(name.into()).or_insert(0) += 1;
        }
        let content = MoveContent::decode(&header, frames.iter().map(Vec::as_slice))?;
        assert_eq!(content.rows[1].values["pending_request_key"], "pending");
        assert_eq!(content.rows[1].values["generation"], 5);
        assert_eq!(content.rows[2].values["request_key"], "first");
        assert_eq!(content.rows[3].values["request_key"], "second");
        Ok(())
    }).unwrap();
}

/// The carried binding and persona of `head`, whose revision `fixture-persona`
/// was first stored at the origin at time 3.
fn carried_persona(dir: &ScratchDir) -> MoveContent {
    carried_persona_with_mark(dir, false)
}

fn carried_persona_with_mark(dir: &ScratchDir, mark: bool) -> MoveContent {
    let origin = open_cut_migrated_for_tests(&dev_descriptor(
        "persona-origin",
        dir.join("origin.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let mut header = header();
    header.counts.insert("persona_source_revision".into(), 1);
    header.counts.insert("persona_active_revision".into(), 1);
    if mark {
        header.counts.insert("agent_legacy_flow_rewrite".into(), 1);
    }
    let frames = origin
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
                    project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
                 VALUES ('head','runner','broca','session','/origin','{}','{}','plan',1,1);
                 INSERT INTO persona_source_content(digest,source_utf8) VALUES('fixture-template','{}');
                 INSERT INTO persona_source_revision(source_revision_hash,role,payload_json,template_bundle_digest,created_at)
                 VALUES('fixture-persona','head','{}','fixture-template',3);
                 INSERT INTO persona_activation_event(activation_id,actor_subject,actor_id,selector,created_at,reason)
                 VALUES('fixture-activation','operator','person','agent:head',4,'fixture');
                 INSERT INTO persona_active_revision(target,role,source_revision_hash,activation_id,updated_at)
                  VALUES('agent:head','head','fixture-persona','fixture-activation',4);
                 INSERT INTO runner_head_plan_persona VALUES ('head',7,'fixture-persona',5,NULL);",
            )?;
             assert!(membership::select_leftover(conn, &header)?
                 .iter().all(|(table, _)| *table != "runner_head_plan_persona"));
            conn.execute(
                "INSERT INTO agent_legacy_flow_rewrite SELECT 'head' WHERE ?1",
                [mark],
            )?;
            [
                ("runner_head_binding", r#"["head"]"#),
                ("persona_source_revision", r#"["fixture-persona"]"#),
                ("persona_active_revision", r#"["agent:head"]"#),
            ]
            .into_iter()
            .chain(mark.then_some(("agent_legacy_flow_rewrite", r#"["head"]"#)))
            .map(|(name, key)| {
                membership::encode_row(name, membership::project(conn, membership::table(name)?, key)?)
            })
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    MoveContent::decode(&header, frames.iter().map(Vec::as_slice)).unwrap()
}

/// A destination where another agent already uses revision `fixture-persona`,
/// stored here at time 99 with `payload`.
fn destination_with_revision(dir: &ScratchDir, payload: &str) -> crate::AlfonsoCoreStore {
    let destination = open_cut_migrated_for_tests(&dev_descriptor(
        "persona-destination",
        dir.join("destination.sqlite").to_string_lossy(),
    ))
    .unwrap();
    destination
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO persona_source_content(digest,source_utf8) VALUES('fixture-template','{}');
                 INSERT INTO persona_activation_event(activation_id,actor_subject,actor_id,selector,created_at,reason)
                 VALUES('other-activation','operator','person','agent:other',98,'fixture');",
            )?;
            conn.execute(
                "INSERT INTO persona_source_revision(source_revision_hash,role,payload_json,template_bundle_digest,created_at)
                 VALUES('fixture-persona','head',?1,'fixture-template',99)",
                [payload],
            )?;
            conn.execute_batch(
                "INSERT INTO persona_active_revision(target,role,source_revision_hash,activation_id,updated_at)
                 VALUES('agent:other','head','fixture-persona','other-activation',99);",
            )
        })
        .unwrap();
    destination
}

#[test]
fn shared_persona_revision_stored_at_another_time_does_not_collide_and_stays_local() {
    let dir = ScratchDir::new("persona-revision-created-at");
    let content = carried_persona(&dir);
    let destination = destination_with_revision(&dir, "{}");
    destination
        .with_conn(|conn| {
            assert_eq!(content.check_collisions(conn)?, None);
            let tx = conn.unchecked_transaction()?;
            let plan = MoveBindingPlan {
                project_root: "/destination",
                plan_json: "{}",
                plan_identity: "plan",
            };
            content.apply(&tx, &plan, 5)?.unwrap();
            let created_at: i64 = tx.query_row(
                "SELECT created_at FROM persona_source_revision WHERE source_revision_hash='fixture-persona'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(created_at, 99, "the local revision row is kept");
            let active: String = tx.query_row(
                "SELECT source_revision_hash FROM persona_active_revision WHERE target='agent:head'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(active, "fixture-persona");
            tx.commit()
        })
        .unwrap();
}

#[test]
fn a_move_in_records_its_own_generation_zero_persona() {
    let dir = ScratchDir::new("persona-move-generation");
    let content = carried_persona(&dir);
    let destination = destination_with_revision(&dir, "{}");
    destination.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        content.apply(&tx, &MoveBindingPlan {
            project_root: "/destination", plan_json: "null", plan_identity: "",
        }, 5)?.unwrap();
        tx.execute_batch(
            "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
             VALUES ('cut','head','[]','none',5);
             INSERT INTO agent_move_incoming(cut_id,agent_id,phase,plan_json,plan_identity,project_root,staged_name)
             VALUES ('cut','head','adopting','null','','/destination','stage');",
        )?;
        tx.commit()
    }).unwrap();
    let before = destination.runner_head_plan_personas("head").unwrap();
    assert!(before.in_effect.is_none() && before.waiting.is_none());
    let guard = crate::catalog_plan::Guard {
        inputs: destination.catalog_plan_inputs("head").unwrap(),
        projection: None,
        persona: Some(crate::PersonaRevisionWrite {
            source_revision_hash: "fixture-persona".into(),
            role: "head".into(),
            payload_json: "{}".into(),
            template_bundle_json: "{}".into(),
            created_at: 99,
        }),
        signature: Default::default(),
    };
    assert!(destination
        .pin_rechecked_move_runner_plan("cut", &json!({}), "local-plan", Some(&guard), 6, None)
        .unwrap());
    let after = destination.runner_head_plan_personas("head").unwrap();
    assert_eq!(after.in_effect.unwrap().role, "head");
    assert!(after.waiting.is_none());
}

#[test]
fn shared_persona_revision_hash_with_another_payload_collides() {
    let dir = ScratchDir::new("persona-revision-payload");
    let content = carried_persona(&dir);
    let destination = destination_with_revision(&dir, r#"{"tone":"other"}"#);
    let collision = destination
        .with_conn(|conn| content.check_collisions(conn))
        .unwrap();
    assert_eq!(
        collision,
        Some(MoveCollision {
            table: "persona_source_revision",
            key: r#"["fixture-persona"]"#.into(),
        })
    );
}

/// The second computer knows every Fonso of the shared registry and could mark its old
/// flow choices as handled before the Fonso ever lived there.
#[test]
fn a_mark_the_destination_set_for_itself_gives_way_to_the_carried_state() {
    for carried in [true, false] {
        let dir = ScratchDir::new("flow-rewrite-mark");
        let content = carried_persona_with_mark(&dir, carried);
        let destination = destination_with_revision(&dir, "{}");
        destination
            .with_conn(|conn| {
                conn.execute_batch(
                    "INSERT INTO agent_legacy_flow_rewrite VALUES ('head'),('other');",
                )?;
                assert_eq!(content.check_collisions(conn)?, None);
                let tx = conn.unchecked_transaction()?;
                let plan = MoveBindingPlan {
                    project_root: "/destination",
                    plan_json: "{}",
                    plan_identity: "plan",
                };
                content.apply(&tx, &plan, 5)?.unwrap();
                tx.commit()?;
                let marked = conn
                    .prepare("SELECT agent_id FROM agent_legacy_flow_rewrite ORDER BY agent_id")?
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let expected: &[&str] = if carried {
                    &["head", "other"]
                } else {
                    &["other"]
                };
                assert_eq!(marked, expected, "carried: {carried}");
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn a_cut_carries_only_mutes_of_the_head_and_its_own_flows() {
    use crate::{agent_move::FORMAT_V4, flow_instance::instance_flow_id};
    let decode = |format: &str, kind: &str, sender: &str| {
        let mut header = header();
        header.format = format.into();
        header.counts.insert("user_notice_mute".into(), 1);
        let mute = json!({"table": "user_notice_mute", "row": {"sender_kind": kind,
            "sender_id": sender, "scope": "sender", "prefix": null, "until": null}})
        .to_string();
        MoveContent::decode(&header, [BINDING_FRAME, mute.as_bytes()]).is_ok()
    };
    let own_flow = instance_flow_id("nightly_watch", "head");
    assert!(decode(FORMAT_V4, "agent", "head"));
    assert!(decode(FORMAT_V4, "flow", &own_flow));
    assert!(!decode(FORMAT_V3, "agent", "head"));
    assert!(!decode(FORMAT_V4, "agent", "other"));
    assert!(!decode(FORMAT_V4, "system", "system"));
    let foreign_flow = instance_flow_id("nightly_watch", "other");
    assert!(!decode(FORMAT_V4, "flow", &foreign_flow));
}

#[test]
fn imported_mute_cannot_reuse_a_deleted_local_id() {
    let mut header = header();
    header.format = crate::agent_move::FORMAT_V4.into();
    header.counts.insert("user_notice_mute".into(), 1);
    let mute = br#"{"table":"user_notice_mute","row":{"sender_kind":"agent",
        "sender_id":"head","scope":"sender","prefix":null,"until":null}}"#;
    let content = MoveContent::decode(&header, [BINDING_FRAME, mute.as_slice()]).unwrap();
    let row = &content.rows[1];
    let mut conn = crate::baseline::test_connection();
    conn.execute_batch(include_str!("../../../migrations/951_user_notice_push.sql"))
        .unwrap();
    conn.execute_batch(
        "INSERT INTO user_notice_mute(id,sender_kind,sender_id,scope)
        VALUES(42,'agent','former','sender'); DELETE FROM user_notice_mute;",
    )
    .unwrap();
    let tx = conn.transaction().unwrap();
    row.insert(&tx, &row.values).unwrap();
    tx.commit().unwrap();
    let id: i64 = conn
        .query_row("SELECT id FROM user_notice_mute", [], |row| row.get(0))
        .unwrap();
    assert!(id > 42);
}

/// A reader refuses a row with a column that it doesn't know, so a column added to one of
/// these tables stops every Fonso that has such a row from moving to a computer with an
/// older version, and an archive of the older version from being restored here. Leave a new
/// column out of the rows and carry it in the header, as `ask_extras` does.
#[test]
fn carried_rows_have_the_columns_that_published_versions_read() {
    let dir = ScratchDir::new("carried-columns");
    let store = open_cut_migrated_for_tests(&dev_descriptor(
        "carried-columns",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let columns = store
        .with_board_write_for_test(|c| {
            let mut lines = Vec::new();
            for table in super::super::membership::tables() {
                let columns: Vec<_> = super::wire_columns(c, table)?.into_iter().collect();
                lines.push(format!("{}: {}\n", table.name, columns.join(",")));
            }
            lines.sort();
            Ok(lines.concat())
        })
        .unwrap();
    if let Some(output) = std::env::var_os("UPDATE_CARRIED_COLUMNS") {
        std::fs::write(output, &columns).unwrap();
        return;
    }
    assert_eq!(columns, include_str!("carried_columns.txt"));
}
