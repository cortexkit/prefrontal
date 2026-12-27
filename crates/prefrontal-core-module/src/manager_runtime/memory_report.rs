//! `diagnostics.memory`: what this process's memory consists of, in one reply.
//!
//! The numbers come from the program itself. Attaching a heap tool stops the
//! service, and a person's store may not leave their computer. The operation only
//! reads: it writes no row, calls no other module and never waits long for a lock.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use prefrontal_core::held_bytes;
use prefrontal_core::held_memory::{HeldReport, TryHold, LOCK_WAIT};
use prefrontal_process::ProcessMemory;
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use super::{BrocaStatusObservation, CachedModelFact, ManagerRuntime, PoolAuditState};
use crate::attachments::PinnedHarnessSession;
use crate::op_error::ManagerOpError;

pub const OP: &str = "diagnostics.memory";
const OPERATOR_REFUSAL: &str = "Only a program on this computer can read what Prefrontal's memory consists of. A Fonso's session, a phone or a paired computer can't";

pub fn refused() -> ManagerOpError {
    ManagerOpError {
        code: "not_permitted",
        message: OPERATOR_REFUSAL.into(),
    }
}

held_bytes!(BrocaStatusObservation { task_id, snapshot });
held_bytes!(CachedModelFact { fact });
held_bytes!(none: PoolAuditState);

/// The projections are shared with their readers, so each one's own lock is
/// tried only after the map is free again.
fn held_projections(
    sessions: &Mutex<HashMap<String, PinnedHarnessSession>>,
    report: &mut HeldReport,
) {
    let projections = sessions.try_hold(LOCK_WAIT, |sessions| {
        let projections = sessions
            .values()
            .filter_map(|pinned| pinned.projection.clone());
        projections.collect::<Vec<_>>()
    });
    match projections {
        Some(projections) => {
            for projection in projections {
                projection.held_memory(report);
            }
        }
        None => report.push("harness.projections", None),
    }
}

/// How the module's manifest lists the operation.
pub fn operation() -> ManagementOperation {
    ManagementOperation {
        name: OP.to_owned(),
        kind: ManagementOperationKind::Query,
        description: Some("Show what Prefrontal's memory consists of".to_owned()),
    }
}

impl ManagerRuntime {
    /// Serve `diagnostics.memory` for a caller that was already admitted.
    pub async fn memory_report(self: &Arc<Self>) -> Result<Value, ManagerOpError> {
        let runtime = Arc::clone(self);
        // Visiting every structure takes long enough to hold up other requests on
        // an executor thread.
        tokio::task::spawn_blocking(move || runtime.memory_report_blocking())
            .await
            .map_err(|error| ManagerOpError::executor(error.to_string()))
    }

    fn memory_report_blocking(&self) -> Value {
        let mut held = HeldReport::of_process();
        self.held_memory(&mut held);
        self.store.held_memory(&mut held);
        let rows = held.into_rows();
        let connections = self.store.connection_memory();
        let busy_connections = connections.iter().filter(|row| row.busy).count();
        let sqlite: u64 = connections
            .iter()
            .filter_map(|connection| connection.used)
            .map(|used| used.total())
            .sum();
        let process = ProcessMemory::now();
        let explained = sqlite + rows.iter().map(|row| row.bytes as u64).sum::<u64>();
        let rows: Vec<Value> = rows
            .iter()
            .map(|row| {
                if row.busy {
                    json!({"name": row.name, "busy": true})
                } else {
                    json!({"name": row.name, "entries": row.entries, "bytes": row.bytes})
                }
            })
            .collect();
        json!({
            "process": {
                "resident": process.resident,
                "footprint": process.footprint,
                "heap_in_use": process.heap_in_use,
                "heap_reserved": process.heap_reserved,
            },
            "sqlite": {
                "connections_total": sqlite,
                "busy_connections": busy_connections,
                "connections": connections,
            },
            "held": rows,
            // Heap in use minus `connections_total` and every row above. SQLite
            // memory outside the three categories a connection reports, and all of
            // a busy connection's, is therefore in here. Below zero, the estimates
            // add up to more than the allocator counted.
            "unexplained": process.heap_in_use.map(|used| used as i64 - explained as i64),
        })
    }

    /// The rows of the runtime and its services; the store adds its own. Every
    /// field is named, so that a new one doesn't compile until someone decides
    /// here whether it can grow. A field with `_` holds a flag, a time, a handle,
    /// a set of what runs right now, or something with a small fixed bound.
    fn held_memory(&self, report: &mut HeldReport) {
        let Self {
            core_ctx,
            work,
            campaign,
            inbox,
            catalog_policy: _,
            rooms,
            flows,
            persona,
            hydration_enrichment: _,
            #[cfg(any(test, feature = "test-support"))]
                test_head_sender: _,
            scope_kills: _,
            background_completion,
            page_provider: _,
            consent,
            store: _,
            #[cfg(any(test, feature = "test-support"))]
                work_view_test_clock: _,
            user_notice_attention_gate: _,
            say_calls,
            say_reply_tags,
            established_local_machine: _,
            shared_ctx: _,
            identity_relay: _,
            sidekick_artifact_sweep: _,
            operator_root: _,
            live_tool_catalog,
            tool_catalog_unavailable_logged: _,
            agent_details_runner_harnesses: _,
            runner_head_catalog_cache,
            remote_providers: _,
            fleet_share: _,
            runner_head_history_routes,
            runner_head_ports,
            session_holds: _,
            #[cfg(any(test, feature = "test-support"))]
                runner_head_history_factory: _,
            harness_sessions,
            broca_run_steps,
            broca_model_content_persisted_at,
            broca_run_status,
            fleet_view,
            display_projection_signals,
            facts_boot_at: _,
            wake_probe_failures,
            sidekick_inflight,
            #[cfg(any(test, feature = "test-support"))]
                scripted_session_ownership: _,
            #[cfg(any(test, feature = "test-support"))]
                llm_runner_resend_log: _,
            #[cfg(any(test, feature = "test-support"))]
                launch_reply_budget_ms: _,
            #[cfg(any(test, feature = "test-support"))]
                prompt_target_store_read_count: _,
            #[cfg(any(test, feature = "test-support"))]
                prompt_target_classification_skips: _,
            #[cfg(any(test, feature = "test-support"))]
                reconcile_tick_hold: _,
            push_sender,
            push_auth,
            confirmation_push_locks: _,
            confirmation_push_redispatch_in_flight: _,
            sender_key_care_in_flight: _,
            push_gates: _,
            push_redispatch_in_flight: _,
            ask_head_scope_reader: _,
            web_search_plexus: _,
            sidekick_web_search,
            sidekick_tools,
            bus_maintenance: _,
            event_cadence,
            entorhinal_changes: _,
            aging_retention_config: _,
            last_retention_enabled: _,
            last_aging_retention_at: _,
            pool_slot_guards: _,
            pool_acquire_claims: _,
            pool_fill_lane: _,
            pool_audit_state,
            pool_maintenance: _,
            unbound_launch_timeout_ms: _,
            request_liveness,
            model_fact_cache,
            session_liveness_emitter,
            window_canaries: _,
            projects_registry_config: _,
            startup_projects_registry_config: _,
            wake_external_events,
            product_recovery_schedule: _,
            product_recovery_in_flight: _,
            product_recovery_completed: _,
            cadence_panics: _,
            first_recovery_pass: _,
            #[cfg(any(test, feature = "test-support"))]
                recovery_cadence_probe: _,
            last_worktree_reclaim_at: _,
            artifact_prune_schedule: _,
            terminal_cache_state: _,
            delivery_backfill_due: _,
            delivery_backfill_rearmed,
            last_delivery_backfill_at: _,
            delivery_backfill_in_flight: _,
            last_gate_off_warn_at: _,
            worktree_ops_in_flight: _,
            #[cfg(windows)]
                pool_load_probe: _,
            worktree_preparations,
            health_store_snapshot: _,
            unshipped_settled_work_in_flight: _,
            credential_resolver: _,
        } = self;
        core_ctx.held_memory(report);
        work.held_memory(report);
        campaign.held_memory(report);
        inbox.held_memory(report);
        rooms.held_memory(report);
        flows.held_memory(report);
        persona.held_memory(report);
        background_completion.held_memory(report);
        say_calls.held_memory(report);
        say_reply_tags.held_memory(report);
        report.collection("persona.host_tools", live_tool_catalog);
        runner_head_catalog_cache.held_memory(report);
        runner_head_history_routes.held_memory(report);
        runner_head_ports.held_memory(report);
        held_projections(harness_sessions, report);
        report.collection("work.run_steps", broca_run_steps);
        report.collection(
            "work.model_content_writes",
            broca_model_content_persisted_at,
        );
        report.collection("work.run_statuses", broca_run_status);
        if let Some(consent) = consent {
            consent.client.held_memory(report);
        }
        if let Some(view) = fleet_view.get() {
            view.held_memory(report);
        }
        display_projection_signals.held_memory(report);
        report.collection("wake.probe_failures", wake_probe_failures);
        sidekick_inflight.held_memory(report);
        push_sender.held_memory(report);
        push_auth.held_memory(report);
        sidekick_web_search.held_memory(report);
        sidekick_tools.held_memory(report);
        event_cadence.held_memory(report);
        report.collection("worktree.pool_audits", pool_audit_state);
        request_liveness.held_memory(report);
        report.collection("routing.model_facts", model_fact_cache);
        let emitter = session_liveness_emitter.try_hold(LOCK_WAIT, Arc::clone);
        match emitter {
            Some(emitter) => emitter.held_memory(report),
            None => report.push("session.liveness", None),
        }
        wake_external_events.held_memory(report);
        report.collection("work.delivery_backfills", delivery_backfill_rearmed);
        report.collection("worktree.preparations", worktree_preparations);
    }
}

#[cfg(test)]
mod tests;
