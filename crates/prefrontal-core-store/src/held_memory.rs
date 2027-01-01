//! The rows [`AlfonsoCoreStore`] adds to a report of what the process keeps in
//! memory.

use prefrontal_core::held_memory::HeldReport;

use crate::{inbox, AlfonsoCoreStore};

impl AlfonsoCoreStore {
    /// Every field is named, so that a new one doesn't compile until someone
    /// decides here whether it can grow. A field with `_` holds a counter, a
    /// flag, a cursor of one row, or something whose size has a fixed bound.
    pub fn held_memory(&self, report: &mut HeldReport) {
        let Self {
            head_availability: _,
            scan_path: _,
            runtime_read_only: _,
            phone_rings: _,
            follows_newest: _,
            entorhinal_residence_current: _,
            mail_assignments_current: _,
            pending_mail_assignments: _,
            automatic_work: _,
            #[cfg(feature = "test-support")]
                send_supervisor_v2_for_tests: _,
            routing_reads_route_facts_from_stream: _,
            hub_wake_deletions,
            foreign_key_background: _,
            scope_generation_leases,
            approval_observer: _,
            user_ask_observer: _,
            change_feed: _,
            board_review_cache,
            import_feed,
            background_passes: _,
            inbox_scheduler_revision_reader: _,
            inbox_readiness_cache,
            inbox_pending_cache,
            inbox_account_gate: _,
            deferred_index_readiness: _,
            #[cfg(any(test, feature = "test-support"))]
                board_watch_owners_cache: _,
            consult_snapshot_index_readiness: _,
            consult_read_cache,
            sidekick_progress_checkpoints,
            sidekick_journal_cursor: _,
            sidekick_journal_indexes_ready: _,
            instance_id: _,
            journals,
            store: _,
            _archive_keeper: _,
            archive_sweep: _,
            access_timing,
            #[cfg(feature = "test-support")]
                next_read_delay_ms: _,
            #[cfg(feature = "test-support")]
                next_read_delay_label: _,
            write_ledger_connection: _,
            write_ledger_gate: _,
            flow_template_lifecycle_gate: _,
            move_answers,
            catalog_selection,
            catalog_projection: _,
            write_ledger_fold: _,
            write_ledger_top: _,
            read_ledger: _,
            retry_tracking_installed: _,
            #[cfg(feature = "fault-seams")]
                read_fault: _,
            #[cfg(feature = "fault-seams")]
                fail_next_head_user_ask_activity_lookup: _,
            #[cfg(test)]
                legacy_reads_for_measurement: _,
            #[cfg(feature = "test-support")]
                connection_access_calls: _,
            #[cfg(feature = "test-support")]
                task_pause_read_calls: _,
            #[cfg(feature = "test-support")]
                task_recorded_plan_reads: _,
            #[cfg(feature = "test-support")]
                unsettled_context_reads: _,
            #[cfg(feature = "test-support")]
                ask_list_projected_rows: _,
            #[cfg(feature = "test-support")]
                ask_watch_page_reads: _,
            #[cfg(feature = "test-support")]
                writer_access_calls: _,
            #[cfg(feature = "test-support")]
                partition_assessment_body_reads: _,
            #[cfg(feature = "test-support")]
                runner_head_plan_body_decodes: _,
            #[cfg(feature = "test-support")]
                runner_head_bundle_rows_read: _,
            agent_identity_cut: _,
            test_scratch: _,
            room_snapshot_cache,
            room_mention_warmup_after: _,
            room_hub_link: _,
            #[cfg(any(test, feature = "test-support"))]
            board_state_cache,
            agent_board_state_cache,
            board_notice_settings: _,
            #[cfg(any(test, feature = "test-support"))]
                board_build_gates: _,
            board_subscription_rebuild: _,
            #[cfg(feature = "test-support")]
                board_build_delay_ms: _,
            ask_revival_cursor: _,
            ask_reminder_cursor: _,
            user_veto_cursor: _,
            rollback_veto_reset_pending: _,
            rollback_bus_rewinds_pending: _,
            card_push_cursors: _,
            stranded_repair_cursor: _,
            raw_attempt_prune_cursor: _,
            raw_attempt_diagnostics_at: _,
            knowhow_use_stamps,
            inbox_delivery_retention: _,
            waiting_review_indexes: _,
            waiting_review_counts,
            room_unread_index_built: _,
            mason_anchor_index_built: _,
            owned_stall_retention: _,
            spent_row_retention: _,
            delivery_scope_retention: _,
            role_good_revision_retention: _,
            runner_head_orphan_cursor: _,
            runner_head_attributed_bindings,
            runner_head_compositions,
            entorhinal_revival_verdicts,
            local_machine_id_source: _,
            reconciliation_agents,
            room_snapshot_cache_clock: _,
            room_read_full_event_loads: _,
            #[cfg(any(test, feature = "test-support"))]
                panel_round_history_reads: _,
            #[cfg(any(test, feature = "test-support"))]
                verdict_basis_reads: _,
            #[cfg(test)]
                room_get_room_body_json_parses: _,
            full_row_worktree_list_calls: _,
            pool_candidate_repo_list_calls: _,
            board_state_read_calls: _,
            fleet_board_waits,
            board_work_scope_query_calls: _,
            board_work_scope_rows_read: _,
            room_event_rows_read: _,
            retained_inbox_attachment_ids,
            attribution_walk: _,
        } = self;
        report.collection("store.hub_wake_memberships", hub_wake_deletions);
        report.collection("store.scope_generation_leases", scope_generation_leases);
        report.collection("store.board_review", board_review_cache);
        import_feed.held_memory(report);
        inbox::read_cache::held_readiness(inbox_readiness_cache, report);
        inbox::read_cache::held_pending(inbox_pending_cache, report);
        report.collection("store.consults", consult_read_cache);
        sidekick_progress_checkpoints.held_memory(report);
        journals.held_memory(report);
        access_timing.held_memory(report);
        report.collection("store.move_answers", move_answers);
        report.collection("store.catalog_selection", catalog_selection);
        report.collection("store.room_snapshots", room_snapshot_cache);
        #[cfg(any(test, feature = "test-support"))]
        report.collection("store.boards", board_state_cache);
        agent_board_state_cache.held_memory(report);
        report.collection("store.knowhow_uses", knowhow_use_stamps);
        report.collection("store.waiting_review_counts", waiting_review_counts);
        report.collection("store.attributed_bindings", runner_head_attributed_bindings);
        report.collection("store.runner_head_compositions", runner_head_compositions);
        report.collection("store.revival_verdicts", entorhinal_revival_verdicts);
        report.collection("store.agent_lists", reconciliation_agents);
        fleet_board_waits.held_memory(report);
        retained_inbox_attachment_ids.held_memory(report);
    }
}
