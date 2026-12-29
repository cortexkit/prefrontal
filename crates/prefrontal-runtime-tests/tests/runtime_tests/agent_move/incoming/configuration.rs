use super::*;
use prefrontal_core_store::agent_configuration::{
    ApplyAgentConfiguration, ConfigurationActor, ConfigurationItemChange,
};

const CONFIGURATION_TABLES: [&str; 3] = [
    "agent_configuration",
    "agent_configuration_item",
    "agent_configuration_request",
];
const ASK_KEEP_TABLES: [&str; 2] = ["ask_kept_for_later", "ask_stale_nudge"];

pub(super) fn seed(rig: &Rig) {
    rig.sql(
        r#"INSERT INTO agent_configuration (agent_id,persona_id,revision,updated_at_ms,updated_by) VALUES
                ('head','persona',2,45,'person'),('other','other-persona',1,20,'system');
            INSERT INTO agent_configuration_item
                (agent_id,kind,item_id,checked,delivery,served_by,unticked_tools_json,settings_json) VALUES
                ('head','flow','daily',1,'pinned',NULL,NULL,'{"retries":2}'),
                ('head','capability','code.read/v1',0,'direct','provider','["outline"]',NULL),
                ('other','skill','notes',1,'search',NULL,NULL,NULL);
            INSERT INTO agent_configuration_request VALUES
                ('head','first','{"revision":1}',20),('head','second','{"revision":2}',45),
                ('other','keep','{"revision":1}',20);
            INSERT INTO ask_kept_for_later(request_id,at_ms,note) VALUES ('head-ask',40,'tomorrow'),('other-ask',30,NULL);
            UPDATE ask_kept_for_later SET by='asker' WHERE request_id='head-ask';
            UPDATE ask_requests SET attachments_revised_at_ms=39 WHERE request_id='head-ask';
            INSERT INTO ask_previous_outcome VALUES ('head-ask','dismissed',NULL,37,'Not needed yet','asker',38,2);
            INSERT INTO ask_stale_nudge VALUES ('head-ask','head','head',35),('other-ask','head','other',25);"#,
    );
}

pub(super) fn assert_empty(rig: &Rig) {
    assert!(rig.store.agent_configuration(AGENT).unwrap().is_none());
    for (column, id, tables) in [
        ("agent_id", AGENT, CONFIGURATION_TABLES.as_slice()),
        ("request_id", "head-ask", ASK_KEEP_TABLES.as_slice()),
    ] {
        for table in tables {
            let count: i64 = rig
                .conn()
                .query_row(
                    &format!("SELECT count(*) FROM {table} WHERE {column}=?1"),
                    [id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(count, 0, "{table}");
        }
    }
}

fn item_json(rig: &Rig) -> Vec<(Option<String>, Option<String>)> {
    rig.conn()
        .prepare(
            "SELECT unticked_tools_json,settings_json FROM agent_configuration_item
             WHERE agent_id=?1 ORDER BY kind,item_id",
        )
        .unwrap()
        .query_map([AGENT], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[tokio::test]
async fn configuration_and_keep_for_later_round_trip_in_format_three() {
    let (a, b) = two_stores();
    seed(&a);
    let original = a.store.agent_configuration(AGENT).unwrap().unwrap();
    let mut flow = original
        .items
        .into_iter()
        .find(|item| item.item_id == "daily")
        .unwrap();
    flow.settings = json!({"retries": 3, "days": ["Tue", "Thu"]})
        .as_object()
        .cloned();
    let outcome = a
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: AGENT,
            persona_id: &original.persona_id,
            persona_incarnation: original.persona_incarnation.as_deref(),
            expected_revision: original.revision,
            updated_at_ms: 50,
            updated_by: ConfigurationActor::Person,
            request_key: "third",
            changes: &[ConfigurationItemChange::Set(flow)],
        })
        .unwrap();
    assert_eq!(outcome.revision, 3);
    a.store
        .apply_agent_autonomy(
            ApplyAgentConfiguration {
                agent_id: AGENT,
                persona_id: &original.persona_id,
                persona_incarnation: original.persona_incarnation.as_deref(),
                expected_revision: 3,
                updated_at_ms: 51,
                updated_by: ConfigurationActor::Person,
                request_key: "autonomy",
                changes: &[],
            },
            Some(0.372_123_456_789_123_4),
            &|| Ok(()),
        )
        .unwrap();
    a.sql("UPDATE ask_requests SET filing_head_agent_id='head' WHERE request_id='head-ask'");
    let expected = a.store.agent_configuration(AGENT).unwrap().unwrap();
    let expected_json = item_json(&a);
    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.format, "prefrontal-agent/4");
    for (table, count) in CONFIGURATION_TABLES.into_iter().zip([1, 2, 4]) {
        assert_eq!(header.counts[table], count, "{table}");
    }
    for table in ASK_KEEP_TABLES {
        assert_eq!(header.counts[table], 1, "{table}");
    }
    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();

    assert_eq!(b.store.agent_configuration(AGENT).unwrap(), Some(expected));
    assert_eq!(
        b.store.agent_autonomy_level(AGENT).unwrap(),
        Some(0.372_123_456_789_123_4)
    );
    assert_eq!(
        b.store.ask_filing_head("head-ask").unwrap(),
        prefrontal_core_store::FilingHead::Trusted(AGENT.into())
    );
    assert_eq!(item_json(&b), expected_json);
    assert!(b.store.agent_configuration("other").unwrap().is_none());
    let conn = b.conn();
    let receipts = conn.prepare("SELECT request_key,outcome_json,created_at_ms FROM agent_configuration_request ORDER BY request_key")
        .unwrap().query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)))
        .unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        receipts,
        vec![
            ("autonomy".into(), r#"{"revision":4}"#.into(), 51),
            ("first".into(), r#"{"revision":1}"#.into(), 20),
            ("second".into(), r#"{"revision":2}"#.into(), 45),
            ("third".into(), r#"{"revision":3}"#.into(), 50),
        ]
    );
    assert_eq!(
        conn.query_row(
            "SELECT request_id,at_ms,note FROM ask_kept_for_later",
            [],
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?
            ))
        )
        .unwrap(),
        ("head-ask".into(), 40, "tomorrow".into())
    );
    assert_eq!(
        conn.query_row(
            "SELECT k.by,a.attachments_revised_at_ms,p.outcome,p.answer,p.at_ms,p.note,p.reopened_by,
                    p.reopened_at_ms,p.revision
             FROM ask_requests a JOIN ask_kept_for_later k USING(request_id)
             JOIN ask_previous_outcome p USING(request_id)",
            [],
            |r| Ok((
                (r.get::<_, String>(0)?, r.get::<_, i64>(1)?),
                (r.get::<_, String>(2)?, r.get::<_, Option<String>>(3)?, r.get::<_, i64>(4)?),
                (r.get::<_, String>(5)?, r.get::<_, String>(6)?),
                (r.get::<_, i64>(7)?, r.get::<_, i64>(8)?),
            ))
        )
        .unwrap(),
        (
            ("asker".into(), 39),
            ("dismissed".into(), None, 37),
            ("Not needed yet".into(), "asker".into()),
            (38, 2)
        )
    );
    assert_eq!(
        conn.query_row(
            "SELECT request_id,target_kind,target_id,at_ms FROM ask_stale_nudge",
            [],
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?
            ))
        )
        .unwrap(),
        ("head-ask".into(), "head".into(), AGENT.into(), 35)
    );
    assert_empty(&a);
    assert!(a.store.agent_configuration("other").unwrap().is_some());
}

#[tokio::test]
async fn moved_skill_save_replays_only_the_original_batch() {
    use prefrontal_core_store::agent_configuration::{
        AgentConfigurationItem, ConfigurationDelivery, ConfigurationFingerprint,
        ConfigurationItemKind, ConfigurationReplayOutcome, ConfigurationSkillReplay::Canonical,
    };

    let (a, b) = two_stores();
    seed(&a);
    let id = format!("skill/v1/{}", "a".repeat(64));
    let skill = AgentConfigurationItem {
        kind: ConfigurationItemKind::Skill,
        item_id: id.clone(),
        checked: true,
        delivery: Some(ConfigurationDelivery::Pinned),
        incarnation: None,
        served_by: None,
        unticked_tools: None,
        settings: None,
    };
    let batch = |delivery: &str| {
        ConfigurationFingerprint::new(
            AGENT,
            2,
            Some("inventory-before-move"),
            &[json!({"kind":"skill", "id":id, "delivery":delivery})],
        )
        .unwrap()
    };
    let saved = a
        .store
        .apply_agent_configuration_with_flows_and_options_bound(
            ApplyAgentConfiguration {
                agent_id: AGENT,
                persona_id: "persona",
                persona_incarnation: None,
                expected_revision: 2,
                updated_at_ms: 50,
                updated_by: ConfigurationActor::Person,
                request_key: "pin-skill",
                changes: &[ConfigurationItemChange::Set(skill.clone())],
            },
            &Default::default(),
            &|| Ok(()),
            &[],
            a.store.catalog_projection_version().1,
            &[],
            None,
            Canonical(&batch("pinned")),
        )
        .unwrap();
    assert_eq!(saved.revision, 3);
    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.counts["agent_configuration_request"], 3);
    let receiver = Receiver::new(&b);
    for action in ["agent_data.import", "agent_data.activate"] {
        receive(&b, &door, &receiver, action, CUT).await.unwrap();
    }
    let replay = |delivery| {
        b.store
            .agent_configuration_replay(AGENT, "pin-skill", Some(Canonical(&batch(delivery))))
    };
    assert_eq!(
        replay("pinned").unwrap(),
        Some(ConfigurationReplayOutcome::Configuration(saved))
    );
    assert_eq!(
        replay("off").unwrap_err().configuration_code(),
        "request_key_reused"
    );
    let actual = b.store.agent_configuration(AGENT).unwrap().unwrap();
    assert_eq!(actual.revision, 3);
    assert!(actual.items.contains(&skill));
}

#[tokio::test]
async fn configuration_and_keep_for_later_are_omitted_from_format_two() {
    let (a, b) = two_stores();
    seed(&a);
    a.freeze_in("prefrontal-agent/2");
    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.format, "prefrontal-agent/2");
    for table in CONFIGURATION_TABLES.into_iter().chain(ASK_KEEP_TABLES) {
        assert!(!header.counts.contains_key(table), "{table}");
    }
    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    assert_empty(&b);
}

#[test]
fn configuration_bundle_rejects_foreign_agents_and_asks() {
    let source = Rig::new();
    seed(&source);
    let header = source.freeze();
    let snapshot = source.store.agent_move_snapshot(&header).unwrap().unwrap();
    assert!(
        MoveContent::decode(&header, snapshot.records.iter().map(|r| r.json.as_slice())).is_ok()
    );

    for (column, foreign, tables) in [
        ("agent_id", "other", CONFIGURATION_TABLES.as_slice()),
        ("request_id", "other-ask", ASK_KEEP_TABLES.as_slice()),
    ] {
        for &table in tables {
            let mut rows = snapshot
                .records
                .iter()
                .map(|r| r.json.as_slice())
                .collect::<Vec<_>>();
            let index = snapshot
                .records
                .iter()
                .position(|row| row.table == table)
                .unwrap();
            let mut row: Value = serde_json::from_slice(rows[index]).unwrap();
            row["row"][column] = json!(foreign);
            let bytes = serde_json::to_vec(&row).unwrap();
            rows[index] = &bytes;
            let error = MoveContent::decode(&header, rows).err().expect(table);
            let expected = if column == "agent_id" {
                "outside the carried scope"
            } else {
                "has no carried ask_requests"
            };
            assert!(error.to_string().contains(expected), "{table}: {error}");
        }
    }
}
