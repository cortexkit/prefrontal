use super::*;
use crate::{dev_descriptor, open_cut_migrated_for_tests, ScratchDir};
use rusqlite::params;

/// The same question asked from the waits' side: every blocked item, its lane
/// and its owner's residence.
const FROM_THE_WAITS: &str = "
    SELECT DISTINCT i.wait_ref, e.agent_id, e.holder_box, e.epoch
    FROM board_item i
    JOIN entorhinal_residence e ON e.agent_id = substr(i.wait_ref, 6, instr(substr(i.wait_ref, 6), '/') - 1)
    JOIN board_lane l ON l.agent=i.agent AND l.id=i.lane_id
    WHERE i.state='blocked' AND i.retired_at IS NULL AND l.retired_at IS NULL
      AND i.wait_ref >= 'item:' AND i.wait_ref < 'item;' AND e.status='held_elsewhere'
      AND (?1 IS NULL OR i.agent=?1)
    ORDER BY i.wait_ref";

fn misses(conn: &Connection) -> i32 {
    let (mut current, mut high) = (0, 0);
    // The borrowed connection owns this SQLite handle throughout the call.
    let code = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut current,
            &mut high,
            0,
        )
    };
    assert_eq!(code, rusqlite::ffi::SQLITE_OK);
    current
}

#[test]
fn remote_waits_are_found_from_the_agents_that_live_elsewhere() {
    let dir = ScratchDir::new("remote-board-waits");
    let store = open_cut_migrated_for_tests(&dev_descriptor(
        "remote-board-waits",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_board_write_for_test(|conn| {
            // 'agent_4' and 'agent_40' share a prefix; only one of them is elsewhere.
            for n in 0..50 {
                let agent = format!("agent_{n}");
                conn.execute("INSERT INTO board(agent) VALUES (?1)", [&agent])?;
                conn.execute(
                    "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms,holder_box)
                     VALUES (?1,?2,?3,1,?4)",
                    params![
                        agent,
                        if [4, 17].contains(&n) { "held_elsewhere" } else { "held_here" },
                        n,
                        format!("box-{n}")
                    ],
                )?;
                for (lane, retired) in [("live", None), ("old", Some(5))] {
                    conn.execute(
                        "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,retired_at)
                         VALUES (?1,?2,?2,'open',1,0,1,1,?3)",
                        params![agent, lane, retired],
                    )?;
                }
                for k in 0..40 {
                    let target = (n + k) % 50;
                    // One reference twice, one wait in a retired lane, one that ended.
                    let reference = format!("item:agent_{target}/it_{}", k % 39);
                    conn.execute(
                        "INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,
                                                wait_ref,wait_on,wait_since,retired_at)
                         VALUES (?1,?2,?3,?4,?5,'blocked',1,?6,'waiting',1,?7)",
                        params![
                            agent,
                            format!("it_{k}"),
                            if k == 7 { "old" } else { "live" },
                            k,
                            "x".repeat(200),
                            reference,
                            (k == 9).then_some(5)
                        ],
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();

    let expected = |owner: Option<&str>| -> Vec<ItemKey> {
        store
            .with_read(|conn| {
                conn.prepare(FROM_THE_WAITS)?
                    .query_map([owner], |row| {
                        let reference: String = row.get(0)?;
                        Ok(ItemKey {
                            owner_agent_id: row.get(1)?,
                            item_id: reference.split_once('/').unwrap().1.into(),
                            box_id: row.get(2)?,
                            epoch: row.get(3)?,
                        })
                    })?
                    .collect()
            })
            .unwrap()
    };
    let fleet = store.remote_board_waits(None).unwrap();
    assert!(fleet.len() > 40, "{}", fleet.len());
    assert!(fleet
        .iter()
        .all(|key| ["agent_4", "agent_17"].contains(&key.owner_agent_id.as_str())));
    assert_eq!(fleet, expected(None));
    for n in 0..50 {
        let owner = format!("agent_{n}");
        let waits = expected(Some(&owner));
        assert_eq!(store.remote_board_waits(Some(&owner)).unwrap(), waits);
        assert_eq!(
            store
                .with_read(|conn| has_remote_refs(conn, &owner))
                .unwrap(),
            !waits.is_empty()
        );
    }

    let cold_pages = |sql: &str| {
        store
            .with_read(|conn| {
                let mut statement = conn.prepare(sql)?;
                conn.execute_batch("PRAGMA shrink_memory")?;
                let before = misses(conn);
                let mut rows = statement.query([None::<&str>])?;
                while rows.next()?.is_some() {}
                drop(rows);
                Ok(misses(conn) - before)
            })
            .unwrap()
    };
    let from_agents = cold_pages(&format!(
        "{REMOTE_REFS} AND (?1 IS NULL OR i.agent=?1) ORDER BY i.wait_ref"
    ));
    let from_waits = cold_pages(FROM_THE_WAITS);
    assert!(
        from_agents * 2 < from_waits,
        "{from_agents} pages, but {from_waits} when it starts from the waits"
    );
}
