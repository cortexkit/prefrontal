use super::*;
use prefrontal_core_store::local_persona::{LocalPersona, LocalPersonaBytes};

fn active_package(rig: &Rig, prompt: &str) -> LocalPersonaBytes {
    prefrontal_base::persona::private::compile(
        &crate::persona_selection_test_support::private_persona_layer(prompt, None),
        &Default::default(),
        &prefrontal_base::catalog_blob::BlobCache::for_database(&rig.dir.join("store.db")),
    )
    .unwrap()
}

#[tokio::test]
async fn move_import_preserves_private_bytes_and_uses_destination_lineage() {
    use prefrontal_base::agent_hire::persona::{resolve_private, Package};
    use prefrontal_base::persona::manifest::PersonaSkill;
    use prefrontal_base::persona::private;

    for reuse in [false, true] {
        let (source, target) = two_stores();
        let mut layer = crate::persona_selection_test_support::private_persona_layer(
            "The imported prompt.\n",
            None,
        );
        layer.body["skills"] = json!([{"skill":"release-notes", "need":"mandatory"}]);
        let moving = private::compile(
            &layer,
            &Default::default(),
            &prefrontal_base::catalog_blob::BlobCache::for_database(&source.dir.join("store.db")),
        )
        .unwrap();
        source
            .store
            .import_local_persona_pin_for_test(AGENT, &moving)
            .unwrap();
        let selector = Package {
            package: "local:persona-private-fixture".into(),
            version: Some(moving.digest.clone()),
        };
        assert_eq!(
            resolve_private(&target.store, &selector).unwrap_err().code,
            "private_persona_missing"
        );

        let first = active_package(&target, "Destination's first migrated lineage.\n");
        let second = active_package(&target, "Destination's second migrated lineage.\n");
        target
            .store
            .seed_disjoint_migrated_persona_for_test(&first)
            .unwrap();
        target
            .store
            .seed_disjoint_migrated_persona_for_test(&second)
            .unwrap();
        let tip = std::cmp::min(&first.digest, &second.digest);
        let expected = target.store.private_persona(tip).unwrap().unwrap();
        let reused = if reuse {
            target
                .store
                .import_local_persona_pin_for_test("other", &moving)
                .unwrap();
            target.store.private_persona(&moving.digest).unwrap()
        } else {
            None
        };

        let (header, door) = export(&source, CUT).await;
        assert_eq!(header.format, "prefrontal-agent/4");
        assert_eq!(header.counts["agent_local_persona"], 1);
        let receiver = Receiver::new(&target);
        receive(&target, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap();
        receive(&target, &door, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap();
        let imported = target
            .store
            .private_persona(&moving.digest)
            .unwrap()
            .unwrap();
        assert_eq!(imported.lineage, expected.lineage);
        assert_eq!(imported.version, 2);
        assert_eq!(imported.edited_from, None);
        assert!(imported.forked_from.is_none());
        if let Some(reused) = reused {
            assert_eq!(imported.created_at_ms, reused.created_at_ms);
            assert_eq!(imported.updated_at_ms, reused.updated_at_ms);
            assert_eq!(
                target
                    .store
                    .agent_local_persona("other")
                    .unwrap()
                    .unwrap()
                    .digest,
                moving.digest
            );
        }
        let pin = target.store.agent_local_persona(AGENT).unwrap().unwrap();
        assert_eq!(pin.package_json, moving.package_json);
        let (resolved, package) = resolve_private(&target.store, &selector).unwrap();
        assert_eq!(resolved.digest, moving.digest);
        assert_eq!(package.prompt, "The imported prompt.\n");
        // Render the imported persona without recompiling its body. The
        // previous version used this same reader for an already-pinned persona.
        let revision = private::revision(&package).unwrap();
        let skills: Vec<PersonaSkill> =
            serde_json::from_value(revision.payload.manifest["skill_settings"].clone()).unwrap();
        assert_eq!(skills[0].skill, "release-notes");
        assert_eq!(
            revision.templates.render(&json!({})).unwrap(),
            "The imported prompt."
        );
        assert!(target.store.open_persona_releases().unwrap().is_empty());
    }
}

pub(in super::super) fn seed(
    rig: &Rig,
    agent: &str,
    workspace: &str,
    prompt: &str,
) -> LocalPersonaBytes {
    rig.conn()
        .execute(
            "INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES ('project-head',?1,'[]')",
            [workspace],
        )
        .unwrap();
    let bytes = LocalPersonaBytes::from_package(&LocalPersona {
        name: "local:persona-ops".into(),
        title: "Ops".into(),
        summary: "Helps with operations".into(),
        prompt: prompt.into(),
        body: json!({"extends":"alfonso", "prompt":"prompt.md"}),
        closure: json!({}),
    })
    .unwrap();
    rig.store
        .import_local_persona_pin_for_test(agent, &bytes)
        .unwrap();
    bytes
}

#[tokio::test]
async fn local_persona_moves_and_preserves_a_same_name_package() {
    let (a, b) = two_stores();
    let moving = seed(&a, AGENT, "origin-workspace", "Prompt from origin");
    let preexisting = seed(&b, "other", "target-workspace", "Prompt from target");
    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.format, "prefrontal-agent/4");
    assert_eq!(header.counts["agent_local_persona"], 1);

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

    let read = |agent| b.store.agent_local_persona(agent).unwrap().unwrap();
    assert_eq!(read(AGENT).digest, moving.digest);
    assert_eq!(read(AGENT).package_json, moving.package_json);
    assert_eq!(read("other").digest, preexisting.digest);
    assert_eq!(read("other").package_json, preexisting.package_json);
    assert_eq!(b.store.retired_local_personas().unwrap().len(), 2);
    assert!(b.store.private_personas().unwrap().is_empty());
    assert!(a.store.agent_local_persona(AGENT).unwrap().is_none());
    assert_eq!(a.store.retired_local_personas().unwrap().len(), 1);
}

#[test]
fn local_persona_cannot_be_read_by_v2_or_with_mismatched_bytes() {
    let source = Rig::new();
    let package = seed(&source, AGENT, "workspace", "Original prompt");
    let header = source.freeze();
    let snapshot = source.store.agent_move_snapshot(&header).unwrap().unwrap();
    let mut rows: Vec<_> = snapshot.records.iter().map(|r| r.json.as_slice()).collect();
    let refusal = MoveContent::decode_v2_fixture(&header, rows.iter().copied())
        .err()
        .expect("a /2 reader must refuse that stream");
    assert!(refusal
        .to_string()
        .contains("cannot read that agent-data format"));
    assert_eq!(
        source
            .store
            .agent_local_persona(AGENT)
            .unwrap()
            .unwrap()
            .digest,
        package.digest
    );

    let index = snapshot
        .records
        .iter()
        .position(|r| r.table == "agent_local_persona")
        .unwrap();
    let mut row: Value = serde_json::from_slice(rows[index]).unwrap();
    row["row"]["package_json"] = json!(package
        .package_json
        .replace("Original prompt", "Tampered prompt"));
    let tampered = serde_json::to_vec(&row).unwrap();
    rows[index] = &tampered;
    let refusal = MoveContent::decode(&header, rows)
        .err()
        .expect("digest mismatch must not be staged");
    assert!(refusal.to_string().contains("outside the carried scope"));
}
