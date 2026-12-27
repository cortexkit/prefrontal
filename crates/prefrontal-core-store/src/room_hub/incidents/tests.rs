use super::*;
use crate::room_hub::{outbox, HubRoomPayload, HubRoomRecord};

const LOCAL: &str = "00000000000000000000000000000001";
const OTHER: &str = "00000000000000000000000000000002";

fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn write(store: &AlfonsoCoreStore, f: impl FnOnce(&Connection) -> rusqlite::Result<()>) {
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            f(&tx)?;
            tx.commit()
        })
        .unwrap();
}

fn alerts(store: &AlfonsoCoreStore) -> Vec<crate::UserNotice> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT * FROM user_notice WHERE sender_kind='module' AND sender_id='prefrontal'
                 AND key GLOB 'room_hub:*' ORDER BY id DESC",
            )?
            .query_map([], crate::user_notice::row_to_user_notice)?
            .collect()
        })
        .unwrap()
}

#[test]
fn a_cleared_room_fault_resolves_each_alert_episode_without_stacking() {
    let (_dir, store) = store("room-alert-cleared");
    for (episode, at) in [(1, 10), (2, 20)] {
        write(&store, |tx| {
            raise_incident(tx, "room-a", "residence", at)?;
            raise_incident(tx, "room-a", "residence", at + 1)
        });
        let rows = alerts(&store);
        assert_eq!(rows.len(), episode);
        let open = &rows[0];
        let words = open.person_words().unwrap();
        assert_eq!(
            words["title"],
            serde_json::json!({"code":"room_holds_posts","values":{"room":"room-a"}})
        );
        assert_eq!(words["body"]["code"], "room_holds_posts_more");
        assert!(words.get("resolution").is_none());
        assert_eq!(
            rows.iter().filter(|row| row.resolved_at.is_none()).count(),
            1
        );
        write(&store, |tx| {
            clear_incident(tx, "room-a", "residence", at + 2)
        });
        for row in alerts(&store) {
            assert_eq!(row.state, "resolved");
            assert_eq!(
                row.resolution.as_deref(),
                Some("Messages are flowing again.")
            );
            assert_eq!(
                row.person_words().unwrap()["resolution"]["code"],
                "room_flows_again"
            );
        }
    }
    assert_eq!(
        alerts(&store)
            .iter()
            .map(|row| row.resolved_at)
            .collect::<Vec<_>>(),
        [Some(22), Some(12)]
    );
}

#[test]
fn the_normal_wake_pass_resolves_legacy_room_alerts_and_keeps_current_episode_open() {
    let (_dir, store) = store("room-alerts-legacy");
    write(&store, |tx| {
        for room in ["room:with:colons", "room%3A123", "room-ç"] {
            raise_incident(tx, room, "residence", 10)?;
        }
        raise_incident(tx, "room-ç", "damaged", 10)?;
        tx.execute("UPDATE room_hub_incident SET active=0", [])?;
        tx.execute("UPDATE user_notice SET state='read'", [])?;
        tx.execute(
            "UPDATE user_notice SET state='dismissed' WHERE key=?1",
            [key("room-ç", "residence", 1)],
        )?;
        // The latest episode must survive the sweep even with an older one left open.
        raise_incident(tx, "room-ç", "damaged", 11)?;
        Ok(())
    });

    store.hub_room_check_unresolved_wakes(20).unwrap();
    let rows = alerts(&store);
    assert_eq!(rows.len(), 5);
    for row in rows {
        let k = row.key.as_deref().unwrap();
        if k == key("room-ç", "damaged", 2) {
            assert_eq!(row.resolved_at, None);
        } else {
            assert_eq!(row.resolved_at, Some(20));
            let expected = if k == key("room-ç", "residence", 1) {
                "dismissed"
            } else {
                "resolved"
            };
            assert_eq!(row.state, expected);
        }
    }
}

#[test]
fn a_computer_wide_fault_alert_does_not_name_an_empty_room() {
    let (_dir, store) = store("room-alert-box");
    store.adopt_daemon_machine_id(LOCAL, 1).unwrap();
    write(&store, |tx| {
        tx.execute("UPDATE room_hub_store SET box_id=?1", [OTHER])?;
        Ok(())
    });
    assert!(store.hub_room_box_id(10).unwrap().is_none());
    assert!(store.hub_room_box_id(11).unwrap().is_none());
    let rows = alerts(&store);
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].title.contains("Room \"\""), "{}", rows[0].title);

    write(&store, |tx| {
        tx.execute("UPDATE room_hub_store SET box_id=?1", [LOCAL])?;
        Ok(())
    });
    assert_eq!(store.hub_room_box_id(20).unwrap().as_deref(), Some(LOCAL));
    assert_eq!(alerts(&store)[0].resolved_at, Some(20));
}

#[test]
fn a_foreign_outbox_origin_opens_only_one_alert_until_the_head_is_removed() {
    let (_dir, store) = store("room-alert-origin");
    store.adopt_daemon_machine_id(LOCAL, 1).unwrap();
    let record = HubRoomRecord {
        room_id: "rm_origin".into(),
        event_id: "foreign-event".into(),
        origin_box: OTHER.into(),
        created_at: 10,
        payload: HubRoomPayload::Read {
            n: 1,
            event_id: None,
        },
        reseed: None,
    };
    // The public enqueue path already rejects mismatched origins; model an older row.
    write(&store, |tx| outbox::enqueue(tx, &record).map(|_| ()));
    for now in [11, 12, 13] {
        assert!(store.hub_room_outbox_head(now).unwrap().is_none());
        assert_eq!(store.hub_room_box_id(now).unwrap().as_deref(), Some(LOCAL));
        let rows = alerts(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].resolved_at, None);
    }
    write(&store, |tx| {
        tx.execute("DELETE FROM bus_outbox WHERE family='hub_room'", [])?;
        Ok(())
    });
    assert!(store.hub_room_outbox_head(20).unwrap().is_none());
    assert_eq!(alerts(&store)[0].resolved_at, Some(20));
}
