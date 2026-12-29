use super::*;

const ADD_ROOM: &str = "INSERT INTO rooms(room_id,mode,title,created_by_harness,
    created_by_session_id,state,min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,
    adjourn_deadline_ms,max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)";

fn change(store: &AlfonsoCoreStore, sql: &str) {
    store
        .with_conn(|conn| {
            let sql = sql.trim();
            if let Some(body) = sql
                .strip_prefix("BEGIN;")
                .and_then(|sql| sql.strip_suffix("COMMIT;"))
            {
                // Session and agent writes enqueue board generation work that
                // the store requires this transaction to finish before commit.
                let tx = crate::board_generations::transaction(conn)?;
                tx.execute_batch(body)?;
                tx.commit()
            } else {
                conn.execute_batch(sql)
            }
        })
        .unwrap_or_else(|error| panic!("{error}\n{sql}"));
}

fn seed(store: &AlfonsoCoreStore) {
    change(store, &format!(
        "BEGIN;
         INSERT INTO artifact_blob(digest,byte_count,refcount,created_at)
         VALUES(printf('%064d',1),10,1,1),(printf('%064d',2),11,1,1);
         INSERT INTO artifact(artifact_id,owner_agent_id,title,mime,kind,sealed,digest,byte_count,created_at,sealed_at)
         VALUES('art_0000000000000001','head','first','text/plain','file',1,printf('%064d',1),10,1,1),
               ('art_0000000000000002','head','second','text/plain','file',1,printf('%064d',2),11,1,1);
         {ADD_ROOM} VALUES
           ('channel-a','channel','A','opencode','seat','active',1,0,0,0,0,1000,'start_without',1,1,1),
           ('channel-b','channel','B','opencode','seat','active',1,0,0,0,0,1000,'start_without',1,1,1);
         COMMIT;"
    ));
    store
        .seed_board_boot_agent_for_tests("head", "seat", crate::agent_registry::AgentRole::Head)
        .unwrap();
    change(store,
        "BEGIN;
         INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional)
           VALUES ('seat','/fixture',1,'/fixture','head',0),
                  ('seat-old','/fixture',1,'/fixture','head',0);
         COMMIT;");
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
    label: u64,
    floor: Option<u64>,
    entries: Vec<(u64, JournalChange)>,
    rows: HashMap<String, Row>,
    listing: Vec<(String, String, blake3::Hash)>,
}

fn observed(watch: &JournalWatch, complete: bool) -> Observed {
    watch
        .evaluate_now(|evaluation| {
            let state = evaluation.writer.lock();
            let rows = state.baseline.clone().unwrap();
            if complete {
                assert_eq!(
                    rows,
                    served_rows(watch.op(), evaluation.snapshot())
                        .unwrap()
                        .unwrap()
                );
            }
            Observed {
                label: evaluation.label(),
                floor: state.journal.floor,
                entries: state
                    .journal
                    .entries
                    .iter()
                    .map(|entry| (entry.seq, entry.change.clone()))
                    .collect(),
                rows,
                listing: state.room_pass.as_ref().map_or_else(Vec::new, |pass| {
                    pass.rooms()
                        .map(|room| {
                            (
                                room.attribution.room_id.clone(),
                                room.mode.clone(),
                                room.fingerprint,
                            )
                        })
                        .collect()
                }),
            }
        })
        .unwrap()
}

fn passes(op: JournalOp, key: &JournalKey) -> bool {
    match op {
        JournalOp::PendingAsks => key.passes_pending_for_user(Some("seat")),
        JournalOp::RoomList => key.passes_room_kind(Some(RoomKind::Channel)),
        JournalOp::Notices => unreachable!(),
    }
}

fn app_rows(op: JournalOp, rows: &HashMap<String, Row>) -> HashMap<String, Row> {
    rows.iter()
        .filter(|(_, (_, key))| passes(op, key))
        .map(|(id, row)| (id.clone(), row.clone()))
        .collect()
}

fn resume(watch: &JournalWatch, cursor: u64, mut delivered: HashMap<String, Row>) {
    let op = watch.op();
    watch
        .evaluate_now(|evaluation| {
            let JournalReplay::Changes(replay) = evaluation.replay(cursor) else {
                panic!("the app's cursor is still inside the writer's retained history");
            };
            let complete = served_rows(op, evaluation.snapshot()).unwrap().unwrap();
            for change in replay {
                if change.keys.iter().any(|key| passes(op, key)) {
                    if let Some(row) = complete.get(&change.id).filter(|(_, key)| passes(op, key)) {
                        delivered.insert(change.id, row.clone());
                    } else {
                        delivered.remove(&change.id);
                    }
                }
            }
            assert_eq!(delivered, app_rows(op, &complete));
        })
        .unwrap();
}

#[test]
fn journal_app_history_matches_full_enumeration() {
    let keyed = Arc::new(crate::app_read_pages_tests::migrated_store());
    let reference = Arc::new(crate::app_read_pages_tests::migrated_store());
    let stores = [&keyed, &reference];
    for store in stores {
        seed(store);
    }
    // Both evaluators learn which questions were kept for later or cleared. The reference
    // still enumerates every row rather than using the IDs to choose which rows to read.
    let _capture_keeps = reference
        .change_feed()
        .capture_app_ids(JournalOp::PendingAsks);
    let ops = [JournalOp::PendingAsks, JournalOp::RoomList];
    let new_watches = || {
        ops.map(|op| {
            (
                keyed.watch_journal_manually(op),
                reference.watch_journal_manually_full_enumeration(op),
            )
        })
    };
    let clock = crate::InjectedClock::set(1_000);

    for seed in 0..256_u64 {
        let watches = new_watches();
        let check = |step: &str, complete| {
            for (fast, full) in &watches {
                assert_eq!(
                    observed(fast, complete),
                    observed(full, complete),
                    "seed {seed}, {step}, {:?}",
                    fast.op()
                );
            }
        };
        let apply = |name, sql: &str| {
            for store in stores {
                change(store, sql);
            }
            check(name, false);
        };

        check("initial state", true);
        apply("file and add candidate boards", &format!(
            "BEGIN;
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,question,asked_at)
             VALUES ('first','user','seat',NULL,'First',1),('second','parent_session','worker','seat','Second',2);
             INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,ask_request_id,created_at_ms,updated_at_ms)
             VALUES ('review','head','user','artifact','{{}}','first',1,1);
             {ADD_ROOM} VALUES
              ('board-a','board','A','opencode','seat','active',1,0,0,0,0,1000,'start_without',1,1,1),
              ('board-b','board','B','opencode','seat-old','active',1,0,0,0,0,1000,'start_without',1,1,1);
             COMMIT;"
        ));
        let detached = (seed % 16 == 0).then(|| {
            watches
                .iter()
                .map(|(watch, _)| {
                    let cursor = watch.store.change_feed().current_seq() + 1;
                    let state = watch.writer.lock();
                    (
                        cursor,
                        app_rows(watch.op(), state.baseline.as_ref().unwrap()),
                    )
                })
                .collect::<Vec<_>>()
        });
        // Mix the seed before picking the rooms, ordering, and mutation path.
        let bits = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let primary = if bits >> 63 == 0 {
            "channel-a"
        } else {
            "channel-b"
        };
        let other = if primary == "channel-a" {
            "channel-b"
        } else {
            "channel-a"
        };
        let order = (bits >> 16) & 255;
        apply("park, attach, join and post", &format!(
            "BEGIN;
             INSERT INTO ask_kept_for_later(request_id,at_ms,note) VALUES('first',2,'note {seed}');
             INSERT INTO ask_artifact(request_id,ordinal,artifact_id,added_revision)
                VALUES('first',0,'art_0000000000000001',1);
             INSERT INTO room_members(room_id,member_key,harness,session_id,role,rsvp,created_at,updated_at)
                VALUES('{primary}','seat','opencode','seat','chair','accepted',1,1);
             INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
                VALUES('{primary}',1,'post','member','opencode','seat','{{\"text\":\"post\"}}',2),
                       ('{primary}',2,'post','member','opencode','seat','{{\"text\":\"later\"}}',3);
             INSERT INTO room_person_mention(room_id,seq,names_json,mentions)
                 SELECT room_id,2,names_json,1 FROM room_person_mention_state WHERE room_id='{primary}';
             UPDATE rooms SET updated_at=2 WHERE room_id='{primary}';
             COMMIT;"
        ));
        apply("replace and rotate room membership", &format!(
            "BEGIN;
             UPDATE ask_artifact SET artifact_id='art_0000000000000002' WHERE request_id='first';
             INSERT INTO ask_artifact_replacement(request_id,replaced_artifact_id,replacing_artifact_id,revision,attached_at_ms)
              VALUES('first','art_0000000000000001','art_0000000000000002',2,1);
             UPDATE room_members SET room_id='{other}' WHERE room_id='{primary}';
             UPDATE rooms SET updated_at={order}+5 WHERE room_id IN ('{primary}', 'board-b');
             COMMIT;"
        ));
        apply("review round and read mark", &format!(
            "BEGIN;
             INSERT INTO review_round(review_id,number,version,sender_kind,snapshot_artifact_id,created_at_ms)
              VALUES('review',1,'v1','user','art_0000000000000002',5);
             INSERT INTO room_operator_read_position VALUES('{primary}',1,5);
             COMMIT;"
        ));
        if bits & 0x100 != 0 {
            apply("edit below the head", &format!(
                "BEGIN;
                 UPDATE room_events SET body_json='{{\"text\":\"edited\"}}' WHERE room_id='{primary}' AND seq=1;
                 UPDATE ask_requests SET context='edited' WHERE request_id='first';
                 COMMIT;"
            ));
        }
        let frame = |store: &AlfonsoCoreStore| {
            store
                .with_read(|conn| {
                    Ok(crate::effects::ask_reminder_framing_key(
                        &crate::ask::ask_by_id_in(conn, "second")?.unwrap(),
                        1,
                    ))
                })
                .unwrap()
        };
        for store in stores {
            let frame = frame(store);
            store.with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                tx.execute(
                    "INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,
                    intent_epoch,payload_json,status,created_at,settled_at)
                 VALUES ('landed','reminder','seat','provider',1,
                    json_object('ask_reminder',json_object('asks',json_array(
                       json_object('ask_id','second','framing_key',?1)))), 'completed',1,7)",
                    [frame],
                )?;
                if bits & 0x400 != 0 {
                    tx.execute("UPDATE ask_requests SET context='edited with receipt' WHERE request_id='first'", [])?;
                }
                tx.commit()
            }).unwrap();
        }
        check("receipt", false);
        for store in stores {
            change(
                store,
                &format!(
                    "BEGIN;
                 UPDATE ask_requests SET context='edited' WHERE request_id='second';
                 UPDATE rooms SET title='edited' WHERE room_id='{primary}';
                 COMMIT;"
                ),
            );
            change(store, &format!(
                "BEGIN;
                 UPDATE ask_requests SET context=NULL WHERE request_id='second';
                 UPDATE rooms SET title=CASE room_id WHEN 'channel-a' THEN 'A' ELSE 'B' END WHERE room_id='{primary}';
                 COMMIT;"
            ));
            change(
                store,
                &format!(
                    "BEGIN;
                 DELETE FROM room_members WHERE room_id='{other}';
                 UPDATE ask_requests SET canceled_at=42 WHERE request_id='second';
                 ROLLBACK;"
                ),
            );
        }
        check("net-zero and rollback", false);
        if bits & 0x200 != 0 {
            apply("rename an owner and repair a room", &format!(
                "BEGIN;
                 UPDATE agent_identity_replica_agent SET name='Head {seed}' WHERE agent_id='head';
                 UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.session','seat-old')
                     WHERE agent_id='head';
                 INSERT INTO room_hub_subject(room_id,subject) VALUES('{primary}','subject/{primary}');
                 INSERT INTO room_hub_repair(room_id,title,origin_box,generation,active,replay_through,live_through)
                     VALUES('{primary}','Repair','box',1,1,1,1);
                 COMMIT;"
            ));
        }
        apply(
            "finish two asks, delete below the head, and leave",
            &format!(
                "BEGIN;
             UPDATE ask_requests SET answered_at=10,answer='yes' WHERE request_id='first';
             UPDATE ask_requests SET canceled_at=10 WHERE request_id='second';
             DELETE FROM room_events WHERE room_id='{primary}' AND seq=1;
             DELETE FROM room_members WHERE room_id='{other}';
             COMMIT;"
            ),
        );
        if let Some(detached) = detached {
            for ((watch, reference), (cursor, delivered)) in watches.iter().zip(detached) {
                resume(watch, cursor, delivered.clone());
                resume(reference, cursor, delivered);
            }
        }
        apply("remove old fixtures",
            "BEGIN; DELETE FROM ask_requests; DELETE FROM review; DELETE FROM effect_intent;
             DELETE FROM room_hub_repair; DELETE FROM room_hub_subject;
             DELETE FROM room_person_mention;
             DELETE FROM room_events; DELETE FROM room_operator_read_position;
             DELETE FROM rooms WHERE mode='board'; UPDATE rooms SET updated_at=1;
             UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.session','seat')
               WHERE agent_id='head' AND json_extract(residence_address_json,'$.session')<>'seat';
             COMMIT;");
        // The safety-net checks below control time; don't let test runtime
        // decide whether a generated evaluation was a full read.
        clock.set_now(1_000);
    }

    let watches = new_watches();
    for (a, b) in &watches {
        assert_eq!(observed(a, true), observed(b, true));
    }
    for store in stores {
        change(
            store,
            "BEGIN;
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<257)
            INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
                 SELECT printf('overflow-%d',i), 'user', 'seat', 'Question', 1 FROM n;
             COMMIT;",
        );
    }
    let before = PENDING_SET_READS.with(std::cell::Cell::get);
    let overflow = observed(&watches[0].0, true);
    assert_eq!(overflow.rows.len(), 257);
    assert_eq!(PENDING_SET_READS.with(std::cell::Cell::get), before + 1);
    assert_eq!(overflow, observed(&watches[0].1, true));

    for store in stores {
        let path: String = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT file FROM pragma_database_list WHERE name='main'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        let raw = rusqlite::Connection::open(path).unwrap();
        let before = store.change_feed().current_seq();
        raw.execute_batch(
            "BEGIN;
             UPDATE ask_requests SET context='unreported' WHERE request_id='overflow-1';
             UPDATE rooms SET title='unreported' WHERE room_id='channel-b';
             COMMIT;",
        )
        .unwrap();
        assert_eq!(store.change_feed().current_seq(), before);
        change(
            store,
            "BEGIN;
             UPDATE ask_requests SET context='reported' WHERE request_id='overflow-2';
             UPDATE rooms SET title='reported' WHERE room_id='channel-a';
             COMMIT;",
        );
    }
    clock.set_now(1_000 + FULL_PASS_MS);
    for (a, b) in &watches {
        assert_eq!(
            observed(a, true),
            observed(b, true),
            "full pass after hidden writes"
        );
    }
}

#[test]
fn a_keep_without_a_captured_key_requires_resync() {
    let store = Arc::new(crate::app_read_pages_tests::migrated_store());
    let watch = store.watch_journal_manually_full_enumeration(JournalOp::PendingAsks);
    change(
        &store,
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
        VALUES ('first','user','seat','First',1)",
    );
    let before = watch.evaluate_now(|evaluation| evaluation.label()).unwrap();
    change(
        &store,
        "INSERT INTO ask_kept_for_later(request_id,at_ms) VALUES('first',2)",
    );
    change(
        &store,
        "DELETE FROM ask_kept_for_later WHERE request_id='first'",
    );
    watch
        .evaluate_now(|evaluation| {
            assert!(matches!(
                evaluation.replay(before + 1),
                JournalReplay::Resync(ResyncReason::Wildcard)
            ));
        })
        .unwrap();
}
