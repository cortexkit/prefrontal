use super::*;

fn work(store: &AlfonsoCoreStore, title: &str) -> String {
    store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, title))
        .unwrap()
        .id
}

fn rename(store: &AlfonsoCoreStore, work: &str) {
    write(store, |tx| {
        tx.execute(
            "UPDATE work_items SET title=title || '!' WHERE id=?1",
            [work],
        )?;
        Ok(())
    });
}

/// The objects whose change dirties `agent`'s board, without those that every board has.
fn references(store: &AlfonsoCoreStore, agent: &str) -> BTreeSet<(String, String)> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT kind,object_key FROM board_dependency
                 WHERE owner=?1 AND kind IN ('work','consult','item')",
            )?
            .query_map([agent], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .unwrap()
}

fn key(kind: &str, id: impl Into<String>) -> (String, String) {
    (kind.into(), id.into())
}

/// Add a retired lane with one attachment and `items` retired items that wait on `reference`.
fn retire_lane(
    conn: &Connection,
    agent: &str,
    items: i64,
    reference: &str,
    attachment: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,retired_at)
         VALUES(?1,'old-lane','Before','done',2,1,1,1,2)",
        [agent],
    )?;
    conn.execute(
        "INSERT INTO board_lane_attachment(agent,lane_id,position,attachment_id)
         VALUES(?1,'old-lane',0,?2)",
        params![agent, attachment],
    )?;
    conn.execute(
        "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i+1<?2)
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,retired_at,
             wait_ref,wait_on,wait_since)
         SELECT ?1,'old-'||i,'old-lane',i,'Before','blocked',1,2,?3,'waiting',1 FROM n",
        params![agent, items, reference],
    )?;
    Ok(())
}

#[test]
fn a_board_write_leaves_retired_lanes_alone_until_they_return() {
    let store = fixture();
    let owner = make_agent(&store, "Owner", AgentRole::Head);
    let [live, old] = ["live", "old"].map(|title| work(&store, title));
    write(&store, |tx| {
        add_board(tx, &owner, Some(&format!("work:{live}")))
    });
    let steps = || {
        store
            .with_read(|conn| {
                let mut statement = conn.prepare(LIVE_ITEMS_SQL)?;
                let items = statement
                    .query_map([&owner], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(items, ["item"]);
                Ok(statement.get_status(rusqlite::StatementStatus::VmStep))
            })
            .unwrap()
    };
    let without_history = steps();

    write(&store, |tx| {
        retire_lane(tx, &owner, 64, &format!("work:{old}"), "ct_old")
    });
    // Meeting the next lane's first row may cost a step or two, but not one per item.
    assert!(steps() < without_history + 64);
    assert_eq!(
        references(&store, &owner),
        BTreeSet::from([key("work", &live)])
    );
    let before = store.board_change_snapshot().unwrap();
    rename(&store, &old);
    assert_eq!(store.board_change_snapshot().unwrap(), before);

    write(&store, |tx| {
        tx.execute_batch(
            "UPDATE board_lane SET retired_at=NULL WHERE id='old-lane';
             UPDATE board_item SET retired_at=NULL WHERE id='old-0';",
        )
    });
    assert_eq!(
        references(&store, &owner),
        BTreeSet::from([
            key("work", &live),
            key("work", &old),
            key("consult", "ct_old")
        ])
    );
    let since = store.board_change_snapshot().unwrap().0;
    rename(&store, &old);
    changed(&store, since, &[&owner]);
}

#[test]
fn a_retired_item_that_a_live_one_waits_on_is_still_followed() {
    let store = fixture();
    let [owner, waiter] = ["Owner", "Waiter"].map(|name| make_agent(&store, name, AgentRole::Head));
    let old = work(&store, "old");
    let link = format!("item:{owner}/old-0");
    // One transaction writes both boards, so the live items of the board that
    // holds the retired one are already loaded when the wait is followed.
    write(&store, |tx| {
        add_board(tx, &owner, Some(&link))?;
        add_board(tx, &waiter, Some(&link))?;
        retire_lane(tx, &owner, 2, &format!("work:{old}"), "ct_old")
    });
    for agent in [&owner, &waiter] {
        assert_eq!(
            references(&store, agent),
            BTreeSet::from([key("item", format!("{owner}/old-0")), key("work", &old)])
        );
    }
    let since = store.board_change_snapshot().unwrap().0;
    rename(&store, &old);
    changed(&store, since, &[&owner, &waiter]);
}
