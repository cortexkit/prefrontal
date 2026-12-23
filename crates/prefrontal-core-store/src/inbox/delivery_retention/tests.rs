use super::*;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

const DAY: i64 = 24 * 60 * 60 * 1_000;
const NOW: i64 = 100 * DAY;
const OLD: i64 = NOW - 31 * DAY;

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let (dir, store) = unprepared_fixture();
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    (dir, store)
}

fn unprepared_fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("inbox-delivery-retention");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-delivery-retention",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn existing_indexes(store: &AlfonsoCoreStore) -> Vec<&'static str> {
    store
        .with_read(|conn| {
            let mut present = Vec::new();
            for (name, _) in INDEXES {
                if index_present(conn, name)? {
                    present.push(name);
                }
            }
            Ok(present)
        })
        .unwrap()
}

fn item(conn: &Connection, id: &str, family: &str, state: &str, at: i64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
           idempotency_key,notice_json,attention,deliver_after_ms,state,landing_kind,created_at_ms,terminal_at_ms)
         VALUES(?1,'core',?2,'head','head',?2,?1,'{}','wake',0,?3,'body',1,?4)",
        params![id, family, state, at],
    )?;
    conn.execute(
        "INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,
           idempotency_key,equality_hash,item_id,result_json)
         VALUES('core',?2,'head','head',?1,'hash',?1,'{}')",
        params![id, family],
    )?;
    Ok(())
}

fn attempt(conn: &Connection, id: &str, phase: &str, at: i64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                residence_epoch,delivery_mode,phase,bytes,bytes_hash,wire_request_json,created_at_ms,settled_at_ms)
         VALUES(?1,?1,'head','head','wake','pi','{}',1,'idle',?2,X'0102','hash','{}',1,?3)",
        params![id, phase, at],
    )?;
    Ok(())
}

fn prune_finished_items_until(store: &AlfonsoCoreStore, expected: usize) -> usize {
    prune_until(expected, || store.prune_inbox_finished_items(NOW).unwrap())
}

fn prune_sent_copies_until(store: &AlfonsoCoreStore, expected: usize) -> usize {
    prune_until(expected, || store.prune_inbox_sent_copies(NOW).unwrap())
}

/// On a busy machine a pass can use up its time limit before it changes
/// anything, so repeat it the way the retention timer does.
fn prune_until(expected: usize, mut pass: impl FnMut() -> usize) -> usize {
    let mut pruned = 0;
    for _ in 0..8 {
        pruned += pass();
        if pruned >= expected {
            break;
        }
    }
    pruned
}

#[test]
fn delivery_retention_skips_work_until_indexes_commit() {
    let (dir, store) = unprepared_fixture();
    assert!(existing_indexes(&store).is_empty());
    assert!(!store.finished_item_index_ready().unwrap());
    store
        .with_conn(|conn| {
            attempt(conn, "inbox-old", "settled", OLD)?;
            item(conn, "inbox-item", "regular", "landed", OLD)?;
            conn.execute(
                "INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal)
                 VALUES('inbox-old','inbox-item',0)",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let writers = store.writer_access_call_count();
    assert_eq!(store.prune_inbox_sent_copies(NOW).unwrap(), 0);
    assert_eq!(store.prune_inbox_finished_items(NOW).unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), writers);

    store.prepare_inbox_delivery_retention_indexes().unwrap();
    assert_eq!(existing_indexes(&store), INDEXES.map(|(name, _)| name));
    assert_eq!(prune_sent_copies_until(&store, 1), 1);
    assert_eq!(prune_finished_items_until(&store, 1), 1);

    drop(store);
    let reopened = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-delivery-retention",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    assert!(reopened.inbox_delivery_retention_indexes_ready().unwrap());
    assert!(reopened.finished_item_index_ready().unwrap());
    let writers = reopened.writer_access_call_count();
    assert_eq!(
        reopened.prepare_inbox_delivery_retention_indexes().unwrap(),
        Duration::ZERO
    );
    assert_eq!(reopened.writer_access_call_count(), writers);
}

#[test]
fn failed_delivery_retention_index_build_resumes_without_enabling_retention_early() {
    let (_dir, store) = unprepared_fixture();
    store
        .with_conn_mut(|conn| {
            conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::CreateIndex {
                    index_name: "inbox_attempt_release",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            Ok(())
        })
        .unwrap();
    assert!(store.prepare_inbox_delivery_retention_indexes().is_err());
    assert_eq!(
        existing_indexes(&store),
        [
            "inbox_attempt_sent_copy_retention",
            MEMBER_INDEX_NAME,
            "inbox_item_by_notice_attempt",
        ]
    );
    assert!(!store.inbox_delivery_retention_indexes_ready().unwrap());
    let writers = store.writer_access_call_count();
    assert_eq!(store.prune_inbox_finished_items(NOW).unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), writers);
    store
        .with_conn_mut(|conn| {
            conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            Ok(())
        })
        .unwrap();

    store.prepare_inbox_delivery_retention_indexes().unwrap();
    assert_eq!(existing_indexes(&store), INDEXES.map(|(name, _)| name));
    assert!(store.inbox_delivery_retention_indexes_ready().unwrap());
}

#[test]
fn failed_finished_item_index_build_keeps_fallback_available() {
    let (_dir, store) = unprepared_fixture();
    store
        .with_conn_mut(|conn| {
            item(conn, "old", "regular", "landed", OLD)?;
            item(conn, "room", "room_post", "retired", OLD)?;
            conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::CreateIndex {
                    index_name: items::CANDIDATE_INDEX,
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))?;
            Ok(())
        })
        .unwrap();
    assert!(store.prepare_inbox_delivery_retention_indexes().is_err());
    assert!(store.inbox_delivery_retention_indexes_ready().unwrap());
    assert!(!store.finished_item_index_ready().unwrap());
    assert_eq!(prune_finished_items_until(&store, 1), 1);

    store
        .with_conn_mut(|conn| {
            conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)?;
            Ok(())
        })
        .unwrap();
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    assert!(store.finished_item_index_ready().unwrap());
    assert_eq!(store.prune_inbox_finished_items(NOW).unwrap(), 0);
    store
        .with_read(|conn| {
            let remaining: String =
                conn.query_row("SELECT item_id FROM inbox_receipt", [], |row| row.get(0))?;
            assert_eq!(remaining, "room");
            Ok(())
        })
        .unwrap();
}

#[test]
fn delivery_cursors_resume_across_partial_writer_batches() {
    let (_dir, store) = fixture();
    let due = CHANGES_PER_PASS + 1;
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for i in 0..=due {
                let id = format!("inbox-delivery-{i:03}");
                let at = if i < due { OLD } else { NOW };
                attempt(&tx, &id, "settled", at)?;
                item(&tx, &id, "regular", "landed", at)?;
            }
            tx.commit()
        })
        .unwrap();

    let drain = |prune: &dyn Fn() -> usize| {
        let writers_before = store.writer_access_call_count();
        assert_eq!(prune(), CHANGES_PER_PASS);
        assert_eq!(prune(), due - CHANGES_PER_PASS);
        assert_eq!(store.writer_access_call_count() - writers_before, due);
    };
    // Keep the pass clock fixed but expire each batch's budget immediately.
    // Each writer still processes one candidate before checking its deadline.
    let fixed = Instant::now();
    let one_change_per_write = || DeliveryBudget {
        now: || fixed,
        write_time: Duration::ZERO,
    };
    drain(&|| {
        store
            .prune_inbox_delivery_page(
                "prune_sent_copies",
                NOW - SENT_COPY_RETENTION_MS,
                &store.inbox_delivery_retention.sent,
                &sent_copy_candidate_sql(),
                CLEAR_COPY,
                one_change_per_write(),
            )
            .unwrap()
    });
    drain(&|| {
        store
            .prune_inbox_delivery_page(
                "prune_finished_items",
                NOW - ITEM_RETENTION_MS,
                &store.inbox_delivery_retention.items,
                &store.finished_item_scan_sql().unwrap(),
                DELETE_ITEM,
                one_change_per_write(),
            )
            .unwrap()
    });
    store
        .with_read(|conn| {
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM inbox_attempt WHERE body_cleared=0",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                1
            );
            assert_eq!(
                conn.query_row("SELECT item_id FROM inbox_item", [], |r| r
                    .get::<_, String>(0))?,
                format!("inbox-delivery-{due:03}")
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn clears_only_old_settled_copies_and_preserves_delivery_identity() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| {
            for (id, phase, clock) in [
                ("inbox-old", "settled", OLD),
                ("inbox-exact-cutoff", "settled", NOW - 7 * DAY),
                ("inbox-open", "sending", OLD),
                ("inbox-unconfirmed", "settled", OLD),
                ("inbox-frozen-notice", "settled", OLD),
            ] {
                attempt(conn, id, phase, clock)?;
            }
            item(conn, "landed", "regular", "landed", OLD)?;
            item(conn, "unconfirmed", "regular", "unconfirmed", OLD)?;
            conn.execute_batch(
                "INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification)
            VALUES('inbox-old','landed',0,1,'body'),('inbox-unconfirmed','unconfirmed',0,1,'body');
            UPDATE inbox_item SET notice_state='frozen',notice_attempt_id='inbox-frozen-notice'
                WHERE item_id='unconfirmed';",
            )
        })
        .unwrap();
    assert_eq!(prune_sent_copies_until(&store, 1), 1);
    store.with_read(|conn| {
        let cleared = conn.query_row("SELECT bytes IS NULL AND wire_request_json IS NULL
             AND bytes_hash='hash' AND body_cleared=1 AND json_extract(body_stub_json,'$.original_bytes')=2
             AND EXISTS (SELECT 1 FROM inbox_attempt_member WHERE attempt_id='inbox-old')
             AND EXISTS (SELECT 1 FROM inbox_receipt WHERE item_id='landed')
             FROM inbox_attempt WHERE attempt_id='inbox-old'", [], |row| row.get::<_, bool>(0))?;
        assert!(cleared);
        assert_eq!(conn.query_row("SELECT count(*) FROM inbox_attempt WHERE bytes IS NOT NULL AND wire_request_json IS NOT NULL", [], |r| r.get::<_, i64>(0))?, 4);
        Ok(())
    }).unwrap();
}

#[test]
fn retention_reclaims_closed_release_and_its_last_attempt() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| {
            item(conn, "released-wake", "regular", "landed", OLD)?;
            attempt(conn, "inbox-release-attempt", "settled", OLD)?;
            conn.execute_batch(
                "INSERT INTO inbox_dnd_interval(episode_id,agent_id,started_at_ms,ended_at_ms)
              VALUES(1,'head',0,1);
            INSERT INTO inbox_release(release_id,agent_id,episode_id,episode_end_ms,state,
              attempt_id,created_at_ms,closed_at_ms)
              VALUES('release','head',1,1,'closed','inbox-release-attempt',1,1);
            UPDATE inbox_attempt SET trigger='release',release_id='release'
              WHERE attempt_id='inbox-release-attempt';
            UPDATE inbox_item SET attempt_id='inbox-release-attempt' WHERE item_id='released-wake';
            INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification)
              VALUES('inbox-release-attempt','released-wake',0,1,'body');
            INSERT INTO inbox_release_member VALUES('release','released-wake');",
            )
        })
        .unwrap();
    assert_eq!(prune_sent_copies_until(&store, 1), 1);
    assert_eq!(prune_finished_items_until(&store, 1), 1);
    let leftovers = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM inbox_release),
                               (SELECT count(*) FROM inbox_attempt)",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
        })
        .unwrap();
    assert_eq!(
        leftovers,
        (0, 0),
        "closed release and settled attempt outlived their last item"
    );
}

#[test]
fn finished_items_keep_open_releases_and_wait_for_the_last_closed_member() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| {
            item(conn, "old", "regular", "landed", OLD)?;
            item(conn, "recent", "regular", "landed", NOW)?;
            item(conn, "open-member", "regular", "landed", OLD)?;
            attempt(conn, "inbox-closed", "settled", OLD)?;
            attempt(conn, "inbox-retried", "abandoned", OLD)?;
            conn.execute_batch(
                "INSERT INTO inbox_dnd_interval(episode_id,agent_id,started_at_ms,ended_at_ms)
               VALUES(1,'head',0,1),(2,'head',2,3);
             INSERT INTO inbox_release(release_id,agent_id,episode_id,episode_end_ms,state,
               attempt_id,created_at_ms,closed_at_ms)
               VALUES('closed','head',1,1,'closed','inbox-closed',1,2),
                     ('open','head',2,3,'pending',NULL,3,NULL);
             UPDATE inbox_attempt SET trigger='release',release_id='closed';
             UPDATE inbox_item SET attempt_id='inbox-closed' WHERE item_id IN ('old','recent');
             INSERT INTO inbox_release_member VALUES
               ('closed','old'),('closed','recent'),('open','open-member');",
            )
        })
        .unwrap();

    assert_eq!(prune_finished_items_until(&store, 1), 1);
    store
        .with_read(|conn| {
            let members = conn
                .prepare("SELECT item_id FROM inbox_release_member ORDER BY item_id")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(members, ["open-member", "recent"]);
            let attempts = conn.query_row(
                "SELECT count(*) FROM inbox_attempt WHERE release_id='closed'",
                [],
                |row| row.get::<_, i64>(0),
            )?;
            assert_eq!(attempts, 2);
            Ok(())
        })
        .unwrap();

    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE inbox_item SET terminal_at_ms=?1 WHERE item_id='recent'",
                [OLD],
            )
        })
        .unwrap();
    assert_eq!(prune_finished_items_until(&store, 1), 1);
    store
        .with_read(|conn| {
            let releases = conn
                .prepare("SELECT release_id,state FROM inbox_release")?
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(releases, [("open".into(), "pending".into())]);
            assert_eq!(
                conn.query_row("SELECT count(*) FROM inbox_attempt", [], |row| row
                    .get::<_, i64>(0))?,
                0
            );
            assert!(!conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_check)",
                [],
                |row| row.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn finished_items_delete_exclusive_children_but_keep_shared_attempts_and_pins() {
    let (_dir, store) = fixture();
    store.with_conn(|conn| {
        attempt(conn, "inbox-exclusive", "settled", OLD)?;
        attempt(conn, "inbox-shared", "settled", OLD)?;
        attempt(conn, "inbox-open", "sending", OLD)?;
        for (id, family, state, at) in [
            ("delete", "regular", "retired", OLD),
            ("open-member", "regular", "landed", OLD),
            ("boundary", "regular", "landed", NOW - 30 * DAY),
            ("pending", "regular", "pending", OLD),
            ("recent-shared", "regular", "landed", NOW),
            ("moving", "regular", "landed", OLD),
            ("room", "room_post", "retired", OLD),
            ("lifecycle", "room_lifecycle", "landed", OLD),
            ("phone", "user_message", "retired", OLD),
        ] {
            item(conn, id, family, state, at)?;
        }
        conn.execute_batch("UPDATE inbox_item SET attempt_id='inbox-exclusive' WHERE item_id='delete';
            INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification) VALUES
                ('inbox-exclusive','delete',0,1,'body'),('inbox-shared','delete',0,1,'body'),
                ('inbox-shared','recent-shared',1,1,'body'),('inbox-open','open-member',0,0,'counted_only');
            INSERT INTO inbox_attempt_notice VALUES('inbox-exclusive','delete');
            INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
                VALUES('cut','head','{}','prepared',1);
            INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
                VALUES('head','cut',1,1);
            INSERT INTO agent_move_member(cut_id,table_name,row_key,ordinal)
                VALUES('cut','inbox_item',json_array('moving'),1);
            UPDATE inbox_item SET source_json=json_object('key','phone-effect') WHERE item_id='phone';
            INSERT INTO phone_message(session,client_message_id,content_digest,effect_id,outcome_json,created_at)
                VALUES('session','client','hash','phone-effect','{}',1);")
    }).unwrap();
    assert_eq!(prune_finished_items_until(&store, 1), 1);
    store
        .with_read(|conn| {
            for table in [
                "inbox_item",
                "inbox_receipt",
                "inbox_attempt_member",
                "inbox_attempt_notice",
            ] {
                assert!(
                    !conn.query_row(
                        &format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE item_id='delete')"),
                        [],
                        |row| row.get::<_, bool>(0)
                    )?,
                    "{table}"
                );
            }
            let ids = conn
                .prepare("SELECT attempt_id FROM inbox_attempt ORDER BY attempt_id")?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(ids, ["inbox-open", "inbox-shared"]);
            assert_eq!(
                conn.query_row("SELECT count(*) FROM inbox_item", [], |r| r
                    .get::<_, i64>(0))?,
                8
            );
            assert!(!conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_check)",
                [],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "DELETE FROM agent_move_freeze;
        UPDATE phone_message SET host_message_id='turn';",
            )
        })
        .unwrap();
    store.prune_inbox_receipts(NOW).unwrap();
    assert_eq!(prune_finished_items_until(&store, 2), 2);
}

#[test]
fn remote_custody_terminal_item_ages_out_with_local_terminal_items() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| {
            item(conn, "local", "regular", "landed", OLD)?;
            item(conn, "remote", "regular", "delivered_remote", OLD)?;
            item(
                conn,
                "remote-at-cutoff",
                "regular",
                "delivered_remote",
                NOW - 30 * DAY,
            )?;
            Ok(())
        })
        .unwrap();

    store.prune_inbox_receipts(NOW).unwrap();
    assert_eq!(prune_finished_items_until(&store, 2), 2);

    store
        .with_read(|conn| {
            let remaining = conn
                .prepare("SELECT item_id FROM inbox_item ORDER BY item_id")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(remaining, ["remote-at-cutoff"]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn finished_item_retention_seeks_both_ranges_through_the_terminal_index() {
    let (_dir, store) = fixture();
    store
        .with_read(|conn| {
            for (indexed, index) in [
                (false, "inbox_item_terminal"),
                (true, items::CANDIDATE_INDEX),
            ] {
                let plan = conn
                    .prepare(&format!(
                        "EXPLAIN QUERY PLAN {}",
                        finished_item_candidate_sql(indexed)
                    ))?
                    .query_map(
                        params![NOW - ITEM_RETENTION_MS, OLD, 1, PAGE as i64],
                        |row| row.get::<_, String>(3),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let seeks = plan
                    .iter()
                    .filter(|step| step.starts_with("SEARCH inbox_item ") && step.contains(index));
                assert_eq!(seeks.count(), 2, "{plan:#?}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn finished_item_traversal_skips_retained_room_history() {
    let (_dir, store) = unprepared_fixture();
    let cutoff = NOW - ITEM_RETENTION_MS;
    let regular = PAGE + 4;
    let rooms = regular * 8;
    let pinned = "regular-0000";
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            // Share a terminal clock across pages so the rowid tie-breaker
            // must resume correctly even with gaps for excluded room rows.
            for i in 0..rooms {
                let (family, state) = if i % 2 == 0 {
                    ("room_post", "retired")
                } else {
                    ("room_lifecycle", "landed")
                };
                item(&tx, &format!("room-{i:04}"), family, state, OLD)?;
                if i % 8 == 0 {
                    item(
                        &tx,
                        &format!("regular-{:04}", i / 8),
                        "regular",
                        "delivered_remote",
                        OLD,
                    )?;
                }
            }
            item(&tx, "boundary", "regular", "landed", cutoff)?;
            item(&tx, "pending", "regular", "pending", OLD)?;
            tx.execute(
                "UPDATE inbox_receipt SET delegated_source='room_post' WHERE item_id=?1",
                [pinned],
            )?;
            tx.commit()
        })
        .unwrap();

    let discover = || {
        let sql = store.finished_item_scan_sql().unwrap();
        store
            .with_read(|conn| {
                let mut key = (i64::MIN, 0_i64);
                let mut visited = Vec::new();
                let mut eligible = Vec::new();
                for _ in 0..=(rooms + regular + 1) / PAGE {
                    let page = read_page(conn, &sql, cutoff, &key)?;
                    if let Some(last) = page.last() {
                        key = last.key;
                    }
                    let drained = page.len() < PAGE;
                    for row in page {
                        if row.eligible {
                            eligible.push(row.id.clone());
                        }
                        visited.push(row.id);
                    }
                    if drained {
                        return Ok((visited, eligible));
                    }
                }
                panic!("candidate scan did not reach the cutoff");
            })
            .unwrap()
    };
    let (fallback_visits, fallback_eligible) = discover();
    assert_eq!(fallback_visits.len(), rooms + regular + 1);

    store.prepare_inbox_delivery_retention_indexes().unwrap();
    let (visits, eligible) = discover();
    let expected: Vec<_> = (0..regular).map(|i| format!("regular-{i:04}")).collect();
    assert_eq!(
        visits.len(),
        regular,
        "only the partial index's rows are visited"
    );
    assert_eq!(visits, expected);
    assert_eq!(eligible, expected[1..]);
    assert_eq!(eligible, fallback_eligible);
}

#[test]
fn linked_legacy_sources_keep_terminal_records_until_no_longer_needed() {
    let (_dir, store) = fixture();
    store.with_conn(|conn| {
        item(conn, "ask", "ask_wake", "landed", OLD)?;
        attempt(conn, "inbox-ask", "settled", OLD)?;
        conn.execute_batch("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,
                question,asked_at,answered_at,consumed_at,delivered_at)
            VALUES('question','parent_session','worker','session','Continue?',1,2,2,2);
            UPDATE inbox_attempt SET address_json=json_object('session','session'),sending_at_ms=1 WHERE attempt_id='inbox-ask';
            UPDATE inbox_item SET attempt_id='inbox-ask',source_json=json_object('key','question'),
                notice_json=json_object('content',json_object('text','Continue?')) WHERE item_id='ask';
            INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id)
                VALUES('message','sender','head','text',1,'head');
            INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,source_json,
                idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,terminal_at_ms)
            SELECT 'peer','core','peer_message','head','head','peer_message',
                json_object('recipient_agent_id','head','message_ids',json_array('message')),
                'peer','{}','wake',0,'retired',1,terminal_at_ms FROM inbox_item WHERE item_id='ask';")
    }).unwrap();
    let writers = store.writer_access_call_count();
    assert_eq!(store.prune_inbox_finished_items(NOW).unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), writers);

    store
        .with_conn(|conn| {
            conn.execute_batch(
                "DELETE FROM ask_requests WHERE request_id='question';
        UPDATE peer_messages SET delivered_at=1 WHERE id='message';",
            )
        })
        .unwrap();
    assert_eq!(prune_finished_items_until(&store, 2), 2);
}

#[test]
fn a_reader_candidate_is_rechecked_after_a_writer_changes_its_visibility() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| item(conn, "old", "regular", "landed", OLD))
        .unwrap();
    let cutoff = NOW - 30 * DAY;
    let page = store
        .with_read(|conn| {
            read_page(
                conn,
                &items::candidate_sql(true),
                cutoff,
                &(i64::MIN, 0_i64),
            )
        })
        .unwrap();
    assert_eq!(page.len(), 1);
    assert!(page[0].eligible);

    store
        .with_conn(|conn| {
            // Back to pending: no longer a finished item.
            conn.execute(
                "UPDATE inbox_item SET state='pending' WHERE item_id='old'",
                [],
            )?;
            let tx = conn.unchecked_transaction()?;
            assert_eq!(items::delete(&tx, &page[0].id, cutoff)?, 0);
            tx.commit()?;
            assert!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_receipt WHERE item_id='old')",
                [],
                |r| r.get::<_, bool>(0)
            )?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn attempt_delete_seeks_the_notice_parent_key_regardless_of_notice_state() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| {
            // A DELETE also checks the FK for historical notices outside the old
            // frozen-only index. A history scan here would hold the writer per item.
            let plan = conn
                .prepare("EXPLAIN QUERY PLAN DELETE FROM inbox_attempt WHERE attempt_id=?1")?
                .query_map(["inbox-test"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .join("\n");
            assert!(
                plan.contains("inbox_item_by_notice_attempt (notice_attempt_id=?)"),
                "{plan}"
            );
            assert!(!plan.contains("SCAN inbox_item"), "{plan}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn release_delete_and_detach_seek_the_release_key_without_reading_attempt_history() {
    const HISTORY: i64 = 4096;
    let (dir, store) = fixture();
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            item(&tx, "released-wake", "regular", "landed", OLD)?;
            attempt(&tx, "inbox-release-attempt", "settled", OLD)?;
            tx.execute_batch(
                "INSERT INTO inbox_dnd_interval(episode_id,agent_id,started_at_ms,ended_at_ms)
                 VALUES(1,'head',0,1);
                 INSERT INTO inbox_release(release_id,agent_id,episode_id,episode_end_ms,state,
                    attempt_id,created_at_ms,closed_at_ms)
                 VALUES('release','head',1,1,'closed','inbox-release-attempt',1,1);
                 UPDATE inbox_attempt SET trigger='release',release_id='release';
                 INSERT INTO inbox_release_member VALUES('release','released-wake');",
            )?;
            // Same target and phase as the linked attempt, with enough payload
            // to make either a target-index walk or a table scan cross many pages.
            tx.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,
                    adapter,address_json,residence_epoch,delivery_mode,phase,bytes,created_at_ms,settled_at_ms)
                 SELECT 'inbox-history-'||i,'send-history-'||i,'head','head','wake',
                    'pi','{}',1,'idle','settled',zeroblob(2700),1,2 FROM n",
                [HISTORY],
            )?;
            tx.commit()
        })
        .unwrap();

    let mut conn = Connection::open(dir.join("store.db")).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON; PRAGMA mmap_size=0; PRAGMA cache_size=512;")
        .unwrap();
    let cache_misses = |conn: &Connection| {
        let (mut value, mut high) = (0, 0);
        // The connection stays alive and both counters point to initialized integers.
        assert_eq!(
            unsafe {
                rusqlite::ffi::sqlite3_db_status(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                    &mut value,
                    &mut high,
                    0,
                )
            },
            rusqlite::ffi::SQLITE_OK
        );
        value
    };

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    tx.execute(
        "DELETE FROM inbox_release_member WHERE release_id='release'",
        [],
    )
    .unwrap();
    for (sql, args) in [
        (items::DETACH_RELEASE_ATTEMPTS, &["head", "release"][..]),
        (items::DELETE_RELEASE, &["release"][..]),
    ] {
        let plan = tx
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(rusqlite::params_from_iter(args), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.iter().any(|step| step.contains("SEARCH inbox_attempt")
                && step.contains("inbox_attempt_release (release_id=?)")),
            "{sql}: {plan:?}"
        );
        tx.execute_batch("PRAGMA shrink_memory").unwrap();
        let before = cache_misses(&tx);
        let mut stmt = tx.prepare(sql).unwrap();
        if sql == items::DETACH_RELEASE_ATTEMPTS {
            let detached = stmt
                .query_map(rusqlite::params_from_iter(args), |row| {
                    row.get::<_, String>(0)
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(detached, ["inbox-release-attempt"]);
        } else {
            assert_eq!(stmt.execute(rusqlite::params_from_iter(args)).unwrap(), 1);
        }
        let misses = cache_misses(&tx) - before;
        assert!(misses < 350, "{sql} read {misses} pages");
    }
    tx.rollback().unwrap();

    assert_eq!(prune_finished_items_until(&store, 1), 1);
    assert!(remaining_items(&store).is_empty());
    store
        .with_read(|conn| {
            let (releases, attempts, history): (i64, i64, i64) = conn.query_row(
                "SELECT (SELECT count(*) FROM inbox_release), count(*),
                   count(CASE WHEN attempt_id LIKE 'inbox-history-%' AND release_id IS NULL THEN 1 END)
                 FROM inbox_attempt",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            assert_eq!((releases, attempts, history), (0, HISTORY, HISTORY));
            Ok(())
        })
        .unwrap();
}

#[test]
fn equal_clock_backlog_drains_past_whole_pages_of_pinned_rows() {
    let (_dir, store) = fixture();
    let backlog = CHANGES_PER_PASS * 3 + 1;
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for n in 0..(PAGE * PAGES_PER_PASS + 1) {
                item(&tx, &format!("pinned-{n}"), "regular", "retired", OLD)?;
            }
            // A room receipt keeps its item even when the item is in the
            // non-room index; these pins must consume the first pass's pages.
            tx.execute("UPDATE inbox_receipt SET delegated_source='room_post'", [])?;
            for n in 0..backlog {
                item(&tx, &format!("old-{n}"), "regular", "retired", OLD)?;
                attempt(&tx, &format!("inbox-old-{n}"), "settled", OLD)?;
            }
            tx.commit()
        })
        .unwrap();
    let writers = store.writer_access_call_count();
    assert_eq!(store.prune_inbox_finished_items(NOW).unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), writers);
    let (mut items, mut copies) = (0, 0);
    for _ in 0..32 {
        let i = store.prune_inbox_finished_items(NOW).unwrap();
        let c = store.prune_inbox_sent_copies(NOW).unwrap();
        assert!(i <= CHANGES_PER_PASS && c <= CHANGES_PER_PASS);
        items += i;
        copies += c;
        if (items, copies) == (backlog, backlog) {
            break;
        }
    }
    assert_eq!((items, copies), (backlog, backlog));
}

/// The ids of the inbox items left, in id order.
fn remaining_items(store: &AlfonsoCoreStore) -> Vec<String> {
    store
        .with_read(|conn| {
            conn.prepare("SELECT item_id FROM inbox_item ORDER BY item_id")?
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
}

/// An unread landed summary ages out with every other finished item: unread
/// status must not retain an old summary that nobody will read.
#[test]
fn an_unread_landed_summary_ages_out_like_any_finished_item() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| {
            item(conn, "old-summary", "flow_digest", "landed", OLD)?;
            item(conn, "recent-summary", "flow_digest", "landed", NOW)?;
            conn.execute_batch("UPDATE inbox_item SET landing_kind='summary', read_at_ms=NULL;")
        })
        .unwrap();
    assert_eq!(prune_finished_items_until(&store, 1), 1);
    assert_eq!(remaining_items(&store), ["recent-summary"]);
}

/// A peer item the inbox retired as expired no longer holds for its
/// undelivered message: nothing will deliver the message through that item.
/// A peer item retired for another reason still waits, and so does an expired
/// one whose message was delivered by an effect that has not finished.
#[test]
fn an_expired_peer_item_stops_waiting_for_its_undelivered_message() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| {
            for (item_id, message, retired_reason) in [
                ("peer-expired", "message-expired", "expired"),
                ("peer-obsolete", "message-obsolete", "obsolete"),
                ("peer-expired-sending", "message-sending", "expired"),
            ] {
                conn.execute(
                    "INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id)
                     VALUES(?1,'sender','head','text',1,'head')",
                    [message],
                )?;
                conn.execute(
                    "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                       family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,
                       state,retired_reason,created_at_ms,terminal_at_ms)
                     VALUES(?1,'core','peer_message','head','head','peer_message',
                       json_object('recipient_agent_id','head','message_ids',json_array(?2)),
                       ?1,'{}','wake',0,'retired',?3,1,?4)",
                    params![item_id, message, retired_reason, OLD],
                )?;
            }
            conn.execute_batch(
                "UPDATE peer_messages SET delivered_at=2 WHERE id='message-sending';
                 INSERT INTO effect_intent(effect_id,effect_type,owner_provider,intent_epoch,
                   payload_json,status,created_at)
                 VALUES('peer-deliver-message-sending','prompt','provider',1,'{}','sent_pending',2);",
            )
        })
        .unwrap();
    assert_eq!(prune_finished_items_until(&store, 1), 1);
    assert_eq!(
        remaining_items(&store),
        ["peer-expired-sending", "peer-obsolete"]
    );
}

#[cfg(feature = "test-support")]
#[test]
#[ignore = "large disk-backed retention rehearsal"]
fn synthetic_store_writer_hold() {
    let (dir, store) = fixture();
    let items = 350_000_i64;
    let attempts = 150_000_i64;
    store.with_conn(|conn| {
        for start in (0..items).step_by(5_000) {
            let end = (start + 5_000).min(items);
            let tx = conn.unchecked_transaction()?;
            tx.execute("WITH RECURSIVE seq(n) AS (SELECT ?1 UNION ALL SELECT n+1 FROM seq WHERE n+1<?2)
                INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                   idempotency_key,notice_json,attention,deliver_after_ms,state,landing_kind,created_at_ms,terminal_at_ms)
                SELECT 'item-'||n,'core','regular','head','head',CASE WHEN n%3=0 THEN 'room_post' ELSE 'regular' END,
                   'item-'||n,json_object('text',printf('%01024d',n)),'wake',0,'landed','body',1,?3+n/100
                FROM seq", params![start,end,OLD])?;
            if start < attempts {
                let end = end.min(attempts);
                tx.execute("WITH RECURSIVE seq(n) AS (SELECT ?1 UNION ALL SELECT n+1 FROM seq WHERE n+1<?2)
                    INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                        residence_epoch,delivery_mode,phase,bytes,bytes_hash,wire_request_json,created_at_ms,settled_at_ms)
                    SELECT 'inbox-'||n,'send-'||n,'head','head','wake','pi','{}',1,'idle','settled',
                        zeroblob(2700),'hash',json_object('text',printf('%03400d',n)),1,?3+n/100 FROM seq", params![start,end,OLD])?;
                tx.execute("WITH RECURSIVE seq(n) AS (SELECT ?1 UNION ALL SELECT n+1 FROM seq WHERE n+1<?2)
                    INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification)
                    SELECT 'inbox-'||n,'item-'||n,0,1,'body' FROM seq", params![start,end])?;
            }
            tx.execute("WITH RECURSIVE seq(n) AS (SELECT ?1 UNION ALL SELECT n+1 FROM seq WHERE n+1<?2)
                INSERT INTO inbox_receipt(principal,delegated_source,target_kind,target_id,
                   idempotency_key,equality_hash,item_id,result_json)
                SELECT 'core','regular','head','head','item-'||n,'hash','item-'||n,'{}' FROM seq", params![start,end])?;
            tx.commit()?;
        }
        Ok(())
    }).unwrap();
    let bytes = std::fs::metadata(dir.join("store.db")).unwrap().len();
    println!(
        "synthetic retention rehearsal: items={items} attempts={attempts} store_bytes={bytes}"
    );
    for pass in 1..=5 {
        for (prune, label) in [
            (
                AlfonsoCoreStore::prune_inbox_sent_copies
                    as fn(&AlfonsoCoreStore, i64) -> Result<usize, CoreStoreError>,
                "sent",
            ),
            (AlfonsoCoreStore::prune_inbox_finished_items, "finished"),
        ] {
            store.take_max_writer_hold_for_rehearsal();
            let writers = store.writer_access_call_count();
            let started = Instant::now();
            let changed = prune(&store, NOW).unwrap();
            let elapsed = started.elapsed();
            let max_writer_hold = store.take_max_writer_hold_for_rehearsal();
            let writer_calls = store.writer_access_call_count() - writers;
            assert!((1..=CHANGES_PER_PASS).contains(&changed));
            assert!(max_writer_hold > Duration::ZERO);
            println!("pass={pass} kind={label} changed={changed} writer_calls={writer_calls} elapsed_us={} max_writer_hold_us={}", elapsed.as_micros(), max_writer_hold.as_micros());
        }
    }
}

/// The peer items carrying message `id`, oldest first: item id, state, retired
/// reason and expiry.
fn peer_items(
    store: &AlfonsoCoreStore,
    id: &str,
) -> Vec<(String, String, Option<String>, Option<i64>)> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT i.item_id,i.state,i.retired_reason,i.expires_at_ms
                 FROM inbox_peer_message m JOIN inbox_item i USING(item_id)
                 WHERE m.message_id=?1 ORDER BY i.insert_seq",
            )?
            .query_map([id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
}

/// Admit one undelivered direct peer message for `recipient` through the
/// start-up peer adoption, retire its item as expired at `OLD`, and let
/// finished-item retention delete it. Returns the message id.
fn expire_and_prune_peer_message(store: &AlfonsoCoreStore, recipient: &str) -> &'static str {
    let id = "message-expired";
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id)
                 VALUES(?1,'sender','recipient','text',1,?2)",
                params![id, recipient],
            )
        })
        .unwrap();
    // The first start that meets the message gives it its inbox item.
    store.inbox_adopt_group_c(1).unwrap();
    let first = peer_items(store, id);
    assert_eq!(first.len(), 1, "the message gets one item: {first:?}");
    // Its 48 hours pass undelivered; the inbox retires the item as expired.
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE inbox_item SET state='retired',retired_reason='expired',terminal_at_ms=?2
                 WHERE item_id=?1",
                params![first[0].0, OLD],
            )
        })
        .unwrap();
    assert_eq!(prune_finished_items_until(store, 1), 1);
    assert!(peer_items(store, id).is_empty());
    id
}

/// The start-up peer adoption (`inbox_adopt_group_c`, run on
/// every module start before the scheduler) admits every peer message that is
/// undelivered, unread and not discarded unless an inbox item still carries it.
/// The finished-item hold for such a message was what kept the expired item,
/// and with it that link. Once retention deletes an item retired as expired, the
/// next start admits the long-expired message again as a new pending item.
/// Expected: an expired message stays expired; no second item.
#[test]
fn an_expired_peer_message_is_admitted_again_after_its_item_is_pruned() {
    let (_dir, store) = fixture();
    store
        .register_inbox_test_head("head", "opencode", "head-session")
        .unwrap();
    let id = expire_and_prune_peer_message(&store, "head");
    // A later start.
    store.inbox_adopt_group_c(NOW).unwrap();
    let again = peer_items(&store, id);
    assert!(
        again.is_empty(),
        "the expired message was admitted again as {again:?}"
    );
}

/// Second effect: when the recipient's session belongs to a
/// worker that has finished, the re-admission is refused as `target_terminal`,
/// `insert_unit` turns the refusal into an error, and the whole peer adoption
/// fails. `adopt_legacy_inbox_notices` then leaves the inbox scheduler off
/// ("peer adoption failed; scheduler stays off"), on this start and every
/// later one. Expected: the start-up adoption succeeds.
#[test]
fn a_pruned_expired_peer_item_for_a_finished_worker_fails_startup_adoption() {
    let (_dir, store) = fixture();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,
                   status_snapshot,time_created,time_updated)
                 VALUES('worker','worker-session','broca','running','running',1,1)",
                [],
            )
        })
        .unwrap();
    store
        .register_inbox_test_head("worker-agent", "opencode", "worker-session")
        .unwrap();
    let id = expire_and_prune_peer_message(&store, "worker-agent");
    // The worker then finished. A trigger on the task's state writes a row
    // whose foreign key this bare fixture can't satisfy, so the fixture turns
    // foreign keys off for this one write; the state it reaches (a completed
    // worker task) is an ordinary one.
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "PRAGMA foreign_keys=OFF;
                 UPDATE manager_task SET task_state='completed',status_snapshot='completed'
                 WHERE background_task_id='worker';
                 PRAGMA foreign_keys=ON;",
            )
        })
        .unwrap();
    let adoption = store.inbox_adopt_group_c(NOW);
    assert!(
        adoption.is_ok(),
        "start-up peer adoption failed: {:?}",
        adoption.err()
    );
    assert!(peer_items(&store, id).is_empty());
}
