use rusqlite::params;
use serde_json::json;

use super::{
    hire_pin, import_pin, records, AuthoringRefusal, HireLocalPersonaRefusal, LocalPersona,
    LocalPersonaBytes, LocalPersonaOrigin, Renewal, RequestReceipt, SavePersona, SavedLayer,
};
use crate::AlfonsoCoreStore;

fn package(prompt: &str, extends: Option<&str>) -> LocalPersonaBytes {
    let mut body = json!({"options":[
        {"id":"style","values":[{"id":"short"},{"id":"long"}]},
        {"id":"reply","values":[{"id":"end","message_tool":"notify"},{"id":"now","message_tool":"say"}]}
    ]});
    if let Some(extends) = extends {
        body["extends"] = json!(extends);
    }
    let package = LocalPersona {
        name: "local:persona-notes".into(),
        title: "Notes".into(),
        summary: "Take notes".into(),
        prompt: prompt.into(),
        body,
        closure: json!({}),
    };
    // Whitespace makes it obvious if the store reserializes the package.
    let package_json = serde_json::to_string_pretty(&package).unwrap();
    LocalPersonaBytes {
        digest: super::digest(package_json.as_bytes()),
        package_json,
    }
}

fn add_revision(store: &AlfonsoCoreStore, base: &LocalPersonaBytes, revision: &LocalPersonaBytes) {
    store
        .save_private_persona(
            &revision.digest,
            &revision.digest,
            Ok::<_, ()>(SavePersona::Edit {
                digest: &base.digest,
            }),
            |_| {
                Ok(Some(SavedLayer {
                    bytes: revision.clone(),
                    forked_from: None,
                    message_tool_snapshot: None,
                    slot_eligible: false,
                }))
            },
        )
        .unwrap()
        .ok()
        .expect("seed a revision in the base package's lineage");
}

#[test]
fn hire_pin_does_not_import_a_selected_digest_or_compose_into_an_ambiguous_lineage() {
    let scratch = crate::ScratchDir::new("private-persona-hire-pin");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "private-persona-hire-pin",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let first = package("first", None);
    let other = package("other", None);
    store
        .seed_disjoint_migrated_persona_for_test(&first)
        .unwrap();
    store
        .seed_disjoint_migrated_persona_for_test(&other)
        .unwrap();
    let revision = package("first revision", None);
    add_revision(&store, &first, &revision);
    let mut tips = vec![revision.digest.clone(), other.digest.clone()];
    tips.sort();

    let mut new = package("fresh", None).checked_package().unwrap();
    new.body = json!({"extends":"swe-head"});
    let new = LocalPersonaBytes::from_package(&new).unwrap();
    store
        .with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            assert!(matches!(
                hire_pin(&tx, "missing", &new, false, 1)?,
                Err(HireLocalPersonaRefusal::Missing)
            ));
            assert!(matches!(
                hire_pin(&tx, "ambiguous", &new, true, 1)?,
                Err(HireLocalPersonaRefusal::Ambiguous(digests)) if digests == tips
            ));
            assert!(hire_pin(&tx, "select", &first, false, 2)?.is_ok());
            // Reuse is allowed even though this stored package's reply option picks a message tool.
            assert!(hire_pin(&tx, "reuse", &first, true, 2)?.is_ok());
            tx.commit()
        })
        .unwrap();

    assert!(store.private_persona(&new.digest).unwrap().is_none());
    for agent in ["missing", "ambiguous"] {
        assert!(!store.agent_has_local_persona(agent).unwrap());
    }
    for agent in ["select", "reuse"] {
        let pin = store.agent_local_persona(agent).unwrap().unwrap();
        assert_eq!(pin.digest, first.digest);
        assert_eq!(pin.package_json, first.package_json);
    }
    assert_eq!(
        store
            .private_persona_lineage_tips("local:persona-notes")
            .unwrap(),
        tips
    );
}

#[test]
fn import_uses_latest_lineage_breaks_ties_by_digest_and_never_resets_counters() {
    let scratch = crate::ScratchDir::new("private-persona-import-lineage");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "private-persona-import-lineage",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let roots = [package("one", None), package("two", None)];
    for root in &roots {
        store.seed_disjoint_migrated_persona_for_test(root).unwrap();
    }
    let row = |bytes: &LocalPersonaBytes| store.private_persona(&bytes.digest).unwrap().unwrap();
    let mut lineages = roots.each_ref().map(row);
    lineages.sort_by(|a, b| a.lineage.cmp(&b.lineage));
    let [other, preferred] = &lineages;
    let mut revisions = [
        package("revision one", None),
        package("revision two", None),
        package("incoming", None),
    ];
    revisions.sort_by(|a, b| a.digest.cmp(&b.digest));
    let [preferred_tip, other_tip, incoming] = &revisions;
    // At equal tip versions, the smaller digest is on the larger lineage ID.
    add_revision(&store, &preferred.bytes, preferred_tip);
    add_revision(&store, &other.bytes, other_tip);
    // Deleting a tip leaves its counter ahead of its latest stored version.
    let discarded = package("discarded", None);
    add_revision(&store, other_tip, &discarded);
    store
        .delete_private_persona("discard", &discarded.digest, Ok::<_, ()>(&discarded.digest))
        .unwrap()
        .ok()
        .expect("delete the competing lineage's third revision");
    assert_eq!(row(preferred_tip).version, 2);
    assert_eq!(row(other_tip).version, 2);

    let assert_counters = |other_counter, preferred_counter| {
        let counters = store
            .with_read(|conn| {
                let mut stmt =
                    conn.prepare("SELECT id,high_water FROM private_persona_lineage ORDER BY id")?;
                let rows =
                    stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert_eq!(
            counters,
            [
                (other.lineage.clone(), other_counter),
                (preferred.lineage.clone(), preferred_counter),
            ]
        );
    };
    let import = |agent, bytes: &LocalPersonaBytes, now| {
        store
            .with_conn_mut(|conn| {
                let tx = conn.transaction()?;
                import_pin(&tx, agent, bytes, now)?;
                tx.commit()
            })
            .unwrap();
        row(bytes)
    };
    assert_counters(3, 2);
    let first = import("first", incoming, 5);
    assert_eq!(
        (first.lineage, first.version),
        (preferred.lineage.clone(), 3)
    );

    // The new version 3 has a larger digest than the competing version 2.
    let next = import("second", &package("next", None), 7);
    assert_eq!((next.lineage, next.version), (preferred.lineage.clone(), 4));

    let origin = LocalPersonaOrigin {
        name: "@example/persona-notes".into(),
        version: "1.0.0".into(),
    };
    let origin_json = serde_json::to_string(&origin).unwrap();
    store
        .with_conn_mut(|conn| {
            conn.execute(
                "UPDATE private_persona SET forked_from_json=?2 WHERE digest=?1",
                params![incoming.digest, origin_json],
            )?;
            Ok(())
        })
        .unwrap();
    let reused = import("reused", incoming, 99);
    assert_eq!(
        (reused.lineage, reused.version),
        (preferred.lineage.clone(), 3)
    );
    assert_eq!((reused.created_at_ms, reused.updated_at_ms), (5, 5));
    assert_eq!(reused.forked_from, Some(origin));
    let pin = store.agent_local_persona("reused").unwrap().unwrap();
    assert_eq!(pin.digest, incoming.digest);
    assert_eq!(pin.package_json, incoming.package_json);
    assert_counters(3, 4);

    store
        .with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            tx.execute_batch("DELETE FROM private_persona_pin; DELETE FROM private_persona;")?;
            tx.commit()
        })
        .unwrap();
    assert!(store.private_personas().unwrap().is_empty());
    assert_counters(3, 4);
    let fresh = import("fresh", &package("fresh", None), 10);
    assert_eq!(
        (fresh.lineage, fresh.version),
        (preferred.lineage.clone(), 5)
    );
    assert_counters(3, 5);
}

#[test]
fn finishing_an_unpinned_retired_persona_joins_an_existing_lineage() {
    let scratch = crate::ScratchDir::new("private-persona-retired-upgrade");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "private-persona-retired-upgrade",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let existing = package("current", Some("swe-head"));
    let old = package("retired", Some("alfonso"));
    let new = package("retired", Some("swe-head"));
    store
        .with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            records::import_package(&tx, &existing, 1)?;
            records::import_package(&tx, &old, 1)?;
            tx.commit()
        })
        .unwrap();

    let retired = store.retired_local_personas().unwrap();
    assert_eq!(retired.len(), 1);
    assert!(store.private_persona(&old.digest).unwrap().is_none());
    assert!(store
        .local_persona_upgrade_pins(&retired[0])
        .unwrap()
        .is_empty());
    store
        .finish_local_persona_upgrade(&retired[0], &new)
        .unwrap();

    assert!(store.retired_local_personas().unwrap().is_empty());
    let existing = store.private_persona(&existing.digest).unwrap().unwrap();
    let replacement = store.private_persona(&new.digest).unwrap().unwrap();
    assert_eq!(replacement.lineage, existing.lineage);
    assert_eq!(replacement.version, 2);
    assert!(replacement.latest);
    assert!(!existing.latest);
    assert_eq!(replacement.bytes.package_json, new.package_json);
}

#[test]
fn request_status_reads_committed_receipts_without_reserving_keys() {
    const SAVE: &str = "persona.save";
    const DELETE: &str = "persona.delete";
    let scratch = crate::ScratchDir::new("private-persona-request-status");
    let descriptor = crate::dev_descriptor(
        "private-persona-request-status",
        scratch.path().join("core.sqlite").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let reader = AlfonsoCoreStore::open_read_only(&descriptor).unwrap();
    let status = |operation, key, digest| {
        reader
            .private_persona_request_status(operation, key, digest)
            .unwrap()
    };
    let key = "shared-key";
    let save_digest = "save-params";
    assert_eq!(status(SAVE, key, save_digest), RequestReceipt::NotRecorded);
    assert!(store.private_personas().unwrap().is_empty());

    let bytes = package("current", None);
    let intent = || {
        Ok::<_, ()>(SavePersona::New {
            name: "local:persona-notes",
            from_digest: None,
        })
    };
    let saved = store
        .save_private_persona(key, save_digest, intent(), |_| {
            assert_eq!(status(SAVE, key, save_digest), RequestReceipt::NotRecorded);
            Ok(Some(SavedLayer {
                bytes: bytes.clone(),
                forked_from: None,
                message_tool_snapshot: None,
                slot_eligible: false,
            }))
        })
        .unwrap()
        .ok()
        .unwrap();
    let RequestReceipt::Recorded(reply) = status(SAVE, key, save_digest) else {
        panic!("the committed save must have a receipt");
    };
    assert_eq!(reply.to_string(), saved.to_string());
    assert_eq!(
        status(SAVE, key, "different-params"),
        RequestReceipt::Conflict
    );
    assert!(matches!(
        store
            .save_private_persona("refused", save_digest, intent(), |_| unreachable!())
            .unwrap(),
        Err(AuthoringRefusal::NameTaken(_))
    ));
    assert_eq!(
        status(SAVE, "refused", save_digest),
        RequestReceipt::NotRecorded
    );

    let delete_digest = "delete-params";
    assert_eq!(
        status(DELETE, key, delete_digest),
        RequestReceipt::NotRecorded
    );
    let rows = store.private_personas().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].bytes.package_json, bytes.package_json);
    let deleted = store
        .delete_private_persona(key, delete_digest, Ok::<_, ()>(&bytes.digest))
        .unwrap()
        .ok()
        .unwrap();
    let RequestReceipt::Recorded(reply) = status(DELETE, key, delete_digest) else {
        panic!("the committed delete must have a receipt");
    };
    assert_eq!(reply.to_string(), deleted.to_string());
    assert_eq!(
        status(SAVE, key, save_digest),
        RequestReceipt::Recorded(saved)
    );
    assert!(store.private_personas().unwrap().is_empty());
}

#[test]
fn only_renewed_successors_let_an_older_version_be_edited() {
    let scratch = crate::ScratchDir::new("private-persona-renewal");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "private-persona-renewal",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap();
    let layer = |bytes: &LocalPersonaBytes| SavedLayer {
        bytes: bytes.clone(),
        forked_from: None,
        message_tool_snapshot: None,
        slot_eligible: true,
    };
    let row = |bytes: &LocalPersonaBytes| store.private_persona(&bytes.digest).unwrap().unwrap();
    let renew = |old: &LocalPersonaBytes, new: &LocalPersonaBytes| {
        store
            .renew_private_persona(&old.digest, layer(new))
            .unwrap()
    };
    let edit = |digest: &str, expected: &LocalPersonaBytes, new: &LocalPersonaBytes| {
        store
            .save_private_persona(
                &new.digest,
                "params",
                Ok::<_, ()>(SavePersona::Edit { digest }),
                |source| {
                    assert_eq!(source.unwrap().bytes.digest, expected.digest);
                    Ok(Some(layer(new)))
                },
            )
            .unwrap()
    };
    let [first, second, third, own, late] =
        ["first", "second", "third", "own", "late"].map(|prompt| package(prompt, None));
    store
        .seed_disjoint_migrated_persona_for_test(&first)
        .unwrap();

    assert_eq!(renew(&first, &second), Renewal::Saved);
    assert_eq!(renew(&second, &third), Renewal::Saved);
    assert_eq!(renew(&third, &first), Renewal::Refused, "it exists already");
    assert!(!row(&first).renewed);
    assert_eq!(
        (row(&third).renewed, row(&third).edited_from),
        (true, Some(second.digest.clone()))
    );

    let reply = edit(&first.digest, &third, &own).ok().unwrap();
    assert_eq!(reply["version"], 4);
    assert_eq!(row(&own).edited_from, Some(third.digest.clone()));
    assert!(!row(&own).renewed);

    // A person's text is the latest now. An update may not cover it, and the
    // versions before it are stale.
    assert_eq!(renew(&third, &late), Renewal::Refused);
    assert_eq!(renew(&own, &late), Renewal::Saved);
    for old in [&first, &second, &third] {
        let AuthoringRefusal::Stale {
            latest_digest,
            latest_version,
            ..
        } = edit(&old.digest, old, &package("never", None)).unwrap_err()
        else {
            panic!("an edit of version {} must be stale", row(old).version);
        };
        assert_eq!((latest_digest, latest_version), (late.digest.clone(), 5));
    }
}
