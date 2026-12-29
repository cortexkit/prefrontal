use super::*;

pub(super) fn named_rooms(wake: &ChangeWake) -> Option<&BTreeSet<String>> {
    (!wake.app_ids.all
        && !wake.app_ids.entities.is_empty()
        && wake.app_ids.reviews.is_empty()
        && wake
            .tables
            .iter()
            .all(|table| ROOM_LIST_KEYED_INPUTS.contains(&table.as_str())))
    .then_some(&wake.app_ids.entities)
}

impl JournalWriter {
    pub(super) fn warm_rooms_and_take_wake(
        &self,
        store: &AlfonsoCoreStore,
    ) -> Result<ChangeWake, CoreStoreError> {
        let ids = {
            let state = self.lock();
            if state.app_capture.is_some() && state.room_pass.is_some() && full_pass_recent(&state)
            {
                let mut pending = state.pending.clone();
                if let Some(wake) = self.subscription.peek() {
                    pending.merge(wake);
                }
                named_rooms(&pending).cloned()
            } else {
                None
            }
        };
        let mut budget = crate::rooms::ROOM_MENTION_WARMUP_CHUNKS;
        if let Some(ids) = ids {
            store.warm_named_room_person_mentions(&ids, &mut budget)?;
            // Both the warming writes and any concurrent writes are visible
            // now. New wakes for other rooms need the whole-store path.
            if let Ok(_writer) = store.write_ledger_gate.try_lock() {
                let mut state = self.lock();
                state.collect_wakes(&self.subscription);
                if full_pass_recent(&state)
                    && named_rooms(&state.pending).is_some_and(|pending| pending.is_subset(&ids))
                {
                    state.dirty = false;
                    return Ok(std::mem::take(&mut state.pending));
                }
            }
        }
        store.warm_all_room_person_mentions(&mut budget)?;
        Ok(self.take_evaluation_wake())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity};

    #[test]
    fn room_list_retries_failed_warmup_and_keeps_its_wake() {
        let scratch = crate::ScratchDir::new("room-list-retry");
        let path = scratch.join("store.db");
        let store = Arc::new(
            crate::open_migrated_for_tests(&crate::dev_descriptor(
                "room-list-retry",
                path.to_string_lossy(),
            ))
            .unwrap()
            .with_test_scratch(scratch),
        );
        let watch = store.watch_journal_manually(JournalOp::RoomList);
        watch.evaluate_now(|_| ()).unwrap();
        let raw = rusqlite::Connection::open(path).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER reject_mention_warmup BEFORE INSERT ON room_person_mention_state
             BEGIN SELECT RAISE(ABORT, 'warmup failed'); END;",
        )
        .unwrap();
        let mut input = CreateRoomInput::meeting("cold channel", vec![]);
        input.mode = RoomKind::Channel;
        store
            .create_room(&RoomIdentity::new("opencode", "seat"), &input)
            .unwrap();

        let before = Instant::now();
        assert!(watch.evaluate_now(|_| ()).is_err());
        {
            let mut state = watch.writer.lock();
            assert!(state.dirty);
            assert!(state.retry_at.unwrap() >= before + watch.writer.config.retry_after);
            state.collect_wakes(&watch.writer.subscription);
            assert!(state.pending.tables.contains("rooms"));
        }

        // Remove the failure outside the store so there is no new feed wake.
        raw.execute_batch("DROP TRIGGER reject_mention_warmup;")
            .unwrap();
        assert!(watch.writer.subscription.peek().is_none());
        watch.evaluate_now(|_| ()).unwrap();
        let state = watch.writer.lock();
        assert!(!state.dirty);
        assert!(state.retry_at.is_none());
    }

    #[test]
    fn cold_room_list_journal_does_not_warm_in_runtime_read_only_mode() {
        let scratch = crate::ScratchDir::new("room-list-read-only");
        let store = Arc::new(
            crate::open_migrated_for_tests(&crate::dev_descriptor(
                "room-list-read-only",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap()
            .with_test_scratch(scratch),
        );
        let mut input = CreateRoomInput::meeting("cold channel", vec![]);
        input.mode = RoomKind::Channel;
        store
            .create_room(&RoomIdentity::new("opencode", "seat"), &input)
            .unwrap();
        store.enter_read_only().unwrap();
        let watch = store.watch_journal_manually(JournalOp::RoomList);
        watch.evaluate_now(|_| ()).unwrap();
        let states: i64 = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM room_person_mention_state",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(states, 0);
    }

    #[test]
    fn room_list_warms_named_mentions_before_taking_the_wake() {
        let scratch = crate::ScratchDir::new("room-list-warm");
        let path = scratch.join("store.db");
        let store = Arc::new(
            crate::open_migrated_for_tests(&crate::dev_descriptor(
                "room-list-warm",
                path.to_string_lossy(),
            ))
            .unwrap()
            .with_test_scratch(scratch),
        );
        for id in ["rm_warm_named", "rm_warm_unreported"] {
            let mut input = CreateRoomInput::meeting(id, vec![]);
            input.mode = RoomKind::Channel;
            input.room_id = Some(id.to_owned());
            store
                .create_room(&RoomIdentity::new("opencode", "seat"), &input)
                .unwrap();
        }
        let clock = crate::InjectedClock::set(1_000);
        let watch = store.watch_journal_manually(JournalOp::RoomList);
        watch.evaluate_now(|_| ()).unwrap();
        let raw = rusqlite::Connection::open(path).unwrap();
        raw.execute(
            "UPDATE room_person_mention_state SET complete=0 WHERE room_id='rm_warm_unreported'",
            [],
        )
        .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE room_person_mention_state SET complete=0 WHERE room_id='rm_warm_named'",
                    [],
                )
            })
            .unwrap();
        let complete = |id: &str| {
            store
                .with_read(|conn| {
                    conn.query_row(
                        "SELECT complete FROM room_person_mention_state WHERE room_id=?1",
                        [id],
                        |row| row.get::<_, bool>(0),
                    )
                })
                .unwrap()
        };
        let before = store.change_feed().current_seq();
        let label = watch.evaluate_now(|evaluation| evaluation.label()).unwrap();
        assert!(
            label > before,
            "warming commits before the snapshot's label"
        );
        assert!(complete("rm_warm_named"));
        assert!(
            !complete("rm_warm_unreported"),
            "an unrelated room was warmed"
        );
        assert!(
            watch.writer.subscription.take().is_none(),
            "warming wakes are taken with their originating wake"
        );

        clock.set_now(1_000 + FULL_PASS_MS);
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE rooms SET updated_at=updated_at WHERE room_id='rm_warm_named'",
                    [],
                )
            })
            .unwrap();
        watch.evaluate_now(|_| ()).unwrap();
        assert!(complete("rm_warm_unreported"));
    }
}
