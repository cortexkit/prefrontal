//! The periodic retention pass: prunes finished records and runs the
//! bounded backfills, one bounded range per call.

use super::*;

const RUN_SCOPE_CATALOG_RETENTION_DAYS: i64 = 7;
const RUN_SCOPE_CATALOG_RETENTION_CHUNK: usize = 1024;

fn maintain_attribution(store: &AlfonsoCoreStore, now: i64) {
    match store.prune_scheduled_attribution_facts(now) {
        Ok(count) if count > 0 => eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: retention pass=attribution_fact deleted={count} days=30"),
        Ok(_) => {}
        Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: retention pass=attribution_fact failed: {error}"),
    }
}

fn age_run_scope_catalogs(
    store: &AlfonsoCoreStore,
    now: i64,
    mut log: impl FnMut(std::fmt::Arguments<'_>),
) {
    match store.age_terminal_run_scope_catalogs(
        now,
        RUN_SCOPE_CATALOG_RETENTION_DAYS,
        RUN_SCOPE_CATALOG_RETENTION_CHUNK,
    ) {
        Ok(count) if count > 0 => log(format_args!(
            "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=codemode_run_scope_catalog aged={count} days={RUN_SCOPE_CATALOG_RETENTION_DAYS}"
        )),
        Ok(_) => {}
        Err(error) => log(format_args!(
            "[{PREFRONTAL_MODULE_ID}] WARN: retention pass=codemode_run_scope_catalog failed: {error}"
        )),
    }
}

impl ManagerRuntime {
    /// Exercise a steady-state pass, including the receipt cleanup skipped at startup.
    #[cfg(any(test, feature = "test-support"))]
    pub fn run_retention_maintenance(&self, now: i64) {
        self.run_retention_passes(now, true);
    }

    /// `receipts` is false for the recovery loop's first pass after start,
    /// which leaves the inbox receipt prune for a later pass.
    pub(super) fn run_retention_passes(&self, now: i64, receipts: bool) {
        let aging = *self
            .aging_retention_config
            .lock()
            .expect("retention config poisoned");
        let was_enabled = self
            .last_retention_enabled
            .swap(aging.enabled, Ordering::Relaxed);
        if was_enabled != aging.enabled {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] INFO: retention {}",
                if aging.enabled { "enabled" } else { "disabled" }
            );
        }
        if aging.enabled {
            let last = self.last_aging_retention_at.load(Ordering::Relaxed);
            if last < 0 || now.saturating_sub(last) >= RETENTION_AGING_INTERVAL_MS {
                self.last_aging_retention_at.store(now, Ordering::Relaxed);
                if let Some(days) = aging.llm_attempt_payload_days {
                    match self
                    .store
                    .age_terminal_llm_attempt_payloads(now, days, RETENTION_CHUNK)
                {
                    Ok(count) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=llm_attempt_payload aged={count} days={days}"
                    ),
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: retention pass=llm_attempt_payload failed: {error}"
                    ),
                }
                } else {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: retention pass=llm_attempt_payload disabled");
                }
                if let Some(days) = aging.task_blob_days {
                    match self
                    .store
                    .age_terminal_manager_task_blobs(now, days, RETENTION_CHUNK)
                {
                    Ok(count) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=manager_task_blob aged={count} days={days}"
                    ),
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: retention pass=manager_task_blob failed: {error}"
                    ),
                }
                } else {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=manager_task_blob disabled"
                    );
                }
                if let Some(days) = aging.wake_fire_days {
                    match self
                        .store
                        .prune_wake_fire_history(now, days, RETENTION_CHUNK)
                    {
                        Ok(count) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=wake_fire deleted={count} days={days}"
                    ),
                        Err(error) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: retention pass=wake_fire failed: {error}"
                        ),
                    }
                } else {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: retention pass=wake_fire disabled");
                }
                match self.store.run_persona_retention(
                    PersonaRetentionConfig {
                        enabled: true,
                        served_material_days: aging.persona_served_material_days,
                        revision_days: aging.persona_revision_days,
                    },
                    now,
                ) {
                    Ok(report) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=persona served={} cache={} revisions={}",
                    report.served_material_deleted,
                    report.render_cache_deleted,
                    report.revisions_deleted
                ),
                    Err(error) => {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: retention pass=persona failed: {error}")
                    }
                }
            }
        }
        prefrontal_base::knowhow::prune_expired(&self.store, now);
        let long_cutoff = now.saturating_sub(THIRTY_DAYS_MS);
        match crate::page_bundle::expire(&self.store, now, RETENTION_CHUNK) {
            Ok(count) if count > 0 => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: retention pass=page_bundle deleted={count} days=30")
            }
            Ok(_) => {}
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: retention pass=page_bundle failed: {error}"
                )
            }
        }
        self.prune_replay_records(now, receipts);
        maintain_attribution(&self.store, now);
        age_run_scope_catalogs(&self.store, now, |line| eprintln!("{line}"));
        if let Err(error) = self.store.prune_digest_delivered_events(now) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: digest-delivered event retention failed: {error}"
            );
        }
        if let Err(error) = self.prune_awaited_work_and_answer_copies(now, RETENTION_CHUNK) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: awaited-work retention failed: {error}");
        }
        for (table, days, result) in [
            (
                "fed_handoff",
                30,
                self.store.prune_settled_fed_handoffs(now, RETENTION_CHUNK),
            ),
            (
                "fed_handoff_received",
                90,
                self.store.prune_received_fed_handoffs(now, RETENTION_CHUNK),
            ),
            (
                "agent_sidekick_work",
                30,
                self.store.prune_agent_sidekick_work(now, RETENTION_CHUNK),
            ),
            (
                "session_description",
                30,
                self.store.prune_session_descriptions(now, RETENTION_CHUNK),
            ),
            (
                "agent_registered_work_session",
                30,
                self.store.prune_agent_work_sessions(now, RETENTION_CHUNK),
            ),
            (
                "wake_pending_plan",
                7,
                self.store
                    .prune_expired_wake_pending_plans(now, RETENTION_CHUNK),
            ),
            (
                "head_reader_lease",
                7,
                self.store
                    .prune_ended_head_reader_leases(now, RETENTION_CHUNK),
            ),
        ] {
            match result {
                Ok(count) if count > 0 => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: retention pass={table} deleted={count} days={days}")
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: retention pass={table} failed: {error}"
                    )
                }
            }
        }
        let observe_cutoff = now.saturating_sub(FOURTEEN_DAYS_MS);
        if let Err(e) = self.store.prune_resolved_asks(long_cutoff, RETENTION_CHUNK) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: ask retention failed: {e}");
        }
        if let Err(e) = self
            .store
            .prune_settled_peer_messages(long_cutoff, RETENTION_CHUNK)
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: peer-message retention failed: {e}");
        }
        if let Err(e) = self
            .store
            .clear_settled_agent_delivery_bodies(long_cutoff, RETENTION_CHUNK)
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: agent-delivery body retention failed: {e}");
        }
        if let Err(e) = self
            .store
            .prune_removed_session_scopes(long_cutoff, RETENTION_CHUNK)
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: removed session-scope retention failed: {e}");
        }
        if let Err(e) = self
            .store
            .prune_checkout_role_good_revisions(RETENTION_CHUNK)
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: checkout role-history retention failed: {e}");
        }
        self.run_consult_retention_maintenance(now);
        if let Err(e) = self.store.repair_terminal_consult_pauses(RETENTION_CHUNK) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: terminal consult pause repair failed: {e}");
        }
        if let Err(e) = self
            .store
            .prune_terminal_consults(long_cutoff, RETENTION_CHUNK)
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: consult retention failed: {e}");
        }
        if let Err(e) = self
            .store
            .prune_observe_runs(observe_cutoff, RETENTION_CHUNK)
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: observe retention failed: {e}");
        }
        // A live worker is read far more often than this.
        self.work
            .worker_reads
            .drop_unread(std::time::Duration::from_secs(10 * 60));
        // This pass runs on a blocking thread, first when start-up's own work
        // is over and then every cadence period, so it also returns what
        // start-up and any large read since the last pass have freed.
        crate::freed_memory::trim();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_scope_catalog_logs_only_when_a_pass_ages_rows() {
        let rt = super::super::tests::runtime();
        let day_ms = 24 * 60 * 60 * 1_000;
        let now = 10 * day_ms;
        let mut lines = Vec::new();
        for at in [now, now + 30_000] {
            age_run_scope_catalogs(&rt.store, at, |line| lines.push(line.to_string()));
        }
        assert!(
            lines.is_empty(),
            "empty passes must not emit a line: {lines:?}"
        );

        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO codemode_run_scope(run_id,agent_id,invoking_ref,invoking_epoch,
                scope_ref,scope_epoch,expires_at_ms,catalog_json,lifecycle,end_settled,outer_call_key)
             VALUES('old','head','invoking',1,'run:old',1,?1,'[{}]','terminal',1,'outer')",
            [day_ms],
        ).unwrap();
        for at in [now, now + 30_000] {
            age_run_scope_catalogs(&rt.store, at, |line| lines.push(line.to_string()));
        }
        assert_eq!(
            lines,
            [format!(
            "[{PREFRONTAL_MODULE_ID}] INFO: retention pass=codemode_run_scope_catalog aged=1 days=7"
        )]
        );
    }

    #[test]
    fn retention_maintenance_prunes_expired_plans_and_ended_leases() {
        let rt = super::super::tests::runtime();
        let day_ms = 24 * 60 * 60 * 1_000;
        let now = 30 * day_ms;
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "INSERT INTO wake_pending_plan(plan_id, plan_json, created_by, created_at, expires_at)
             VALUES ('wp_0000000000000001', '{}', 'test', ?1, ?2)",
            [now - 9 * day_ms - 86_400_000, now - 9 * day_ms],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO wake_pending_plan(plan_id, plan_json, created_by, created_at, expires_at)
             VALUES ('wp_0000000000000002', '{}', 'test', ?1, ?2)",
            [now, now + 86_400_000],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO head_reader_lease(agent_id, reader_module, app_route, granted_at, expires_at, ended_at, end_reason, runner_module, native_session, residence_epoch)
             VALUES ('agent_old', 'reader', 'phone', 100, ?1, ?2, 'ended', 'runner', 'session', 1)",
            [now, now - 8 * day_ms],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO head_reader_lease(agent_id, reader_module, app_route, granted_at, expires_at, ended_at, end_reason, runner_module, native_session, residence_epoch)
             VALUES ('agent_live', 'reader', 'phone', 100, ?1, NULL, NULL, 'runner', 'session', 1)",
            [now + day_ms],
        )
        .unwrap();
        rt.run_retention_maintenance(now);
        let plans: Vec<String> = conn
            .prepare("SELECT plan_id FROM wake_pending_plan ORDER BY plan_id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(plans, vec!["wp_0000000000000002".to_string()]);
        let leases: Vec<String> = conn
            .prepare("SELECT agent_id FROM head_reader_lease ORDER BY agent_id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(leases, vec!["agent_live".to_string()]);
    }

    #[test]
    fn retention_maintenance_prunes_old_handoffs_in_bounded_batches() {
        use prefrontal_core_store::fed_handoff::{Family, Frame, PortableItem, Receive};

        const DAY: i64 = 86_400_000;
        const CHUNK: i64 = RETENTION_CHUNK as i64;
        let rt = super::super::tests::runtime();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        let start = now_ms();
        conn.execute(
            "WITH RECURSIVE seq(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM seq WHERE n<?1)
             INSERT INTO fed_handoff(delivery_id,item_id,agent_id,gen,family,dest_box,state,sent_at_ms,attempt)
             SELECT 'settled-'||n,'item','head',1,'wake','box','accepted',1,1 FROM seq",
            [CHUNK],
        ).unwrap();
        conn.execute_batch(
            "INSERT INTO fed_handoff(delivery_id,item_id,agent_id,gen,family,dest_box,state,sent_at_ms,attempt,frame_json)
             VALUES('in-flight','item','head',1,'wake','box','sent',1,1,'{}');
             INSERT INTO fed_handoff_received(delivery_id) VALUES('unused'),('replayed');
             INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
             VALUES('head','held_here',1,1);",
        ).unwrap();
        let count = |sql: &str| conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
        let settled = || count("SELECT count(*) FROM fed_handoff WHERE state='accepted'");
        let received = || count("SELECT count(*) FROM fed_handoff_received");

        rt.run_retention_maintenance(start + 29 * DAY);
        assert_eq!(settled(), CHUNK + 1);
        assert_eq!(received(), 2);
        rt.run_retention_maintenance(start + 31 * DAY);
        assert_eq!(settled(), 1);
        rt.run_retention_maintenance(start + 32 * DAY);
        assert_eq!(settled(), 0);

        let mut frame = Frame {
            v: 1,
            delivery_id: "replayed".into(),
            agent_id: "head".into(),
            gen: 1,
            family: Family::Wake,
            sender: None,
            item: PortableItem {
                kind: "ordinary".into(),
                attention: cortexkit_role_agent_inbox::post::Attention::Wake,
                title: None,
                text: "An already accepted wake".into(),
                created_at_ms: 1,
            },
            peer_messages: None,
            supervisor_ask: None,
            chat_message: None,
        };
        rt.store.set_entorhinal_residence_current(true);
        let accept = |frame: &Frame, at| {
            assert_eq!(
                rt.store
                    .fed_receive(
                        "box_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        frame,
                        at,
                    )
                    .unwrap(),
                Receive::Ack
            );
            conn.execute(
                "UPDATE bus_outbox SET published_at=?2,stream_seq=outbox_seq
                 WHERE object_kind='custody' AND object_key=?1",
                rusqlite::params![frame.delivery_id, at],
            )
            .unwrap();
        };
        accept(&frame, start + 89 * DAY);
        assert_eq!(
            count("SELECT count(*) FROM inbox_item WHERE family='handoff'"),
            0
        );
        frame.delivery_id = "still-open".into();
        accept(&frame, start + 89 * DAY);
        rt.run_retention_maintenance(start + 91 * DAY);
        assert_eq!(received(), 2);
        assert_eq!(
            count("SELECT count(*) FROM fed_handoff_received WHERE delivery_id='replayed'"),
            1
        );
        rt.run_retention_maintenance(start + 180 * DAY);
        assert_eq!(received(), 1);
        assert_eq!(
            count("SELECT count(*) FROM fed_handoff_received WHERE delivery_id='still-open'"),
            1
        );
        assert_eq!(count("SELECT count(*) FROM fed_handoff"), 1);
    }
}
