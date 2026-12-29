use std::collections::BTreeSet;

use super::tests::fixture;

#[derive(Clone, Copy)]
enum Class {
    Follows,
    LiveWork,
    History,
    Own,
}

use Class::{Follows, History, LiveWork, Own};

// Folder-facing columns, including JSON whose keys are read as working paths.
// The reasons distinguish admission and display paths from execution provenance.
// Project policy_domain_rule scope_id and project-keyed module_config settings
// already follow the stable id. Root-keyed settings have no such id and stay put.
const COLUMNS: &[(&str, Class, &str)] = &[
    (
        "agent_identity_create_continuation.local_fields_json",
        History,
        "Registration root in the admitted hire",
    ),
    (
        "agent_identity_import_enrollment.snapshot_path",
        Own,
        "Import snapshot file",
    ),
    (
        "agent_move_incoming.project_root",
        History,
        "Root in the incoming move envelope",
    ),
    (
        "agent_sidekick_task_session.resume_json",
        History,
        "Root used to find the runner session on restart",
    ),
    ("agent_placement.rootless", Own, "Registry flag, not a path"),
    (
        "agent_placement.roots_json",
        Own,
        "Authoritative placement feed replaces the cache",
    ),
    (
        "agent_residence.residence_address_json",
        Follows,
        "Live Fonso address keeps its session and changes project_root",
    ),
    (
        "artifact.source_path",
        History,
        "Provenance of the recorded artifact",
    ),
    (
        "awaited_work.caller_directory",
        History,
        "Caller recorded when the wait was filed",
    ),
    (
        "campaign.spec_draft_path",
        History,
        "Input file of the recorded draft",
    ),
    (
        "consult.caller_directory",
        Follows,
        "Folder used by the work list",
    ),
    (
        "consult.caller_origin_dir",
        History,
        "Admitted caller origin, not list location",
    ),
    (
        "consult.effective_config_json",
        History,
        "Config snapshot of the admitted consult",
    ),
    (
        "consult.resolved_scope_json",
        LiveWork,
        "Root chosen for active consult and settlement",
    ),
    (
        "consult_follow_up_scope.workdir",
        History,
        "Directory fixed for the previously admitted follow-up scope",
    ),
    (
        "delivery_snapshot.changed_paths_json",
        History,
        "Paths relative to the delivered commit",
    ),
    (
        "delivery_snapshot.file_fence_json",
        History,
        "Recorded fence on the delivery",
    ),
    (
        "effect_intent.owner_held_directory",
        History,
        "Folder of the already scheduled delivery",
    ),
    (
        "entorhinal_head_registration.project_root",
        Follows,
        "Root to reregister for the live chat",
    ),
    (
        "folder_change.from_root",
        History,
        "Original root of this relocation",
    ),
    (
        "folder_change.to_root",
        History,
        "Destination of this relocation",
    ),
    (
        "folder_change_chat.old_path",
        History,
        "One held chat's original spelling",
    ),
    (
        "folder_change_checkout.checkout_path",
        Own,
        "Recorded checkout whose Git pointer still needs verification",
    ),
    (
        "harness_instance.session_directory_ref",
        Own,
        "Harness-owned session locator",
    ),
    (
        "harness_instance.work_directory",
        History,
        "Folder used by that harness instance",
    ),
    (
        "hire_requests.bound_folder",
        History,
        "Root of the recorded hire request",
    ),
    (
        "inbox_attempt.address_json",
        History,
        "Address used for that send attempt",
    ),
    (
        "runner_head_delivery_refusals.account_binding_json",
        History,
        "Runner address recorded for the queued send",
    ),
    (
        "knowhow_vector.directory",
        Own,
        "Scope of the indexed know-how; not project identity",
    ),
    (
        "manager_pool_repo.repo_root",
        Own,
        "Local worktree pool inventory key",
    ),
    (
        "manager_task.output_file_path",
        History,
        "Location of the recorded worker output",
    ),
    (
        "manager_task.parent_directory",
        Follows,
        "Folder used by work reads; unlinked finished rows without project identity may keep it",
    ),
    (
        "manager_task.parent_origin_dir",
        History,
        "Admitted origin of the caller",
    ),
    (
        "manager_task.progress_json",
        History,
        "Captured run artifacts and cancellation provenance",
    ),
    (
        "manager_task.root_session_id",
        Own,
        "Session identity, not a path",
    ),
    (
        "manager_task.substrate_run_json",
        History,
        "Run and last-send address journal",
    ),
    (
        "manager_task.substrate_run_scan_json",
        History,
        "Queryable last-send address from the run journal",
    ),
    (
        "manager_task.worktree_json",
        LiveWork,
        "Checkout and same-clone binding used for unsettled execution",
    ),
    (
        "manager_task.worktree_reclaimed_at",
        Own,
        "Reclamation timestamp, not a path",
    ),
    (
        "manager_task.worktree_version",
        Own,
        "Checkout change counter, not a path",
    ),
    (
        "manager_task_result.execution_worktree_json",
        LiveWork,
        "Latest declaration can supply the unsettled checkout when task metadata is absent",
    ),
    (
        "manager_task_result.output_file_path",
        History,
        "Location of the snapshotted output",
    ),
    (
        "observe_runs.project_root",
        History,
        "Location the observation measured",
    ),
    (
        "page_bundle_file.path",
        History,
        "File named by a recorded bundle",
    ),
    (
        "peer_messages.recipient_origin_dir",
        History,
        "Admitted recipient origin; not an agent's current scope",
    ),
    (
        "peer_messages.to_directory",
        History,
        "Original message routing evidence",
    ),
    (
        "policy_parked_ask.project_root",
        LiveWork,
        "No project id; only a pending question linked to rewritten work follows",
    ),
    (
        "primary_session_evidence.directory",
        Follows,
        "Folder used by work reads; old evidence not linked to the project can keep it",
    ),
    (
        "primary_session_evidence.origin_dir",
        History,
        "Original session origin",
    ),
    (
        "quick_sessions.folder",
        Follows,
        "Project chat folder, excluding private workspaces",
    ),
    (
        "quick_sessions.own_folder",
        Own,
        "Private workspace flag, not a path",
    ),
    (
        "quick_sessions.restore_folder",
        Own,
        "Wait state, not a path",
    ),
    (
        "residence_flip.destination_address_json",
        History,
        "Destination carried by the recorded residence flip",
    ),
    (
        "residence_flip.source_address_json",
        History,
        "Source carried by the recorded residence flip",
    ),
    (
        "review.file_path",
        History,
        "File the person asked to review, not the work-list folder",
    ),
    (
        "review.subject_json",
        History,
        "Recorded review subject and file anchors",
    ),
    (
        "runner_head_binding.project_root",
        Follows,
        "Live binding used when publishing a Fonso scope",
    ),
    (
        "runner_head_harness_switch.destination_binding_json",
        History,
        "Recorded destination harness address",
    ),
    (
        "runner_head_harness_switch.source_binding_json",
        History,
        "Recorded source harness address",
    ),
    (
        "runner_session_release.project_root",
        History,
        "Runner lookup key for the session being released",
    ),
    (
        "session_scope.workdir",
        History,
        "Directory fixed on an admitted non-head scope; heads derive it from their binding",
    ),
    (
        "sidekick_session_binding.binding_root",
        History,
        "Runner lookup key of that sidekick session",
    ),
    (
        "spec_draft_snapshot.draft_path",
        History,
        "Source path of the draft snapshot",
    ),
    (
        "wake_fire.delivery_directory",
        History,
        "Recorded wake delivery, not the head's live folder",
    ),
    (
        "work_dispatch_intent.launch_payload_json",
        History,
        "Payload and hash fixed at dispatch",
    ),
    (
        "work_item_executions.origin_directory",
        Follows,
        "Work-list folder; unlinked adopted history has no full folder index",
    ),
    (
        "work_item_fence_waits.shared_paths_json",
        History,
        "Paths of the original shared-file conflicts",
    ),
    (
        "work_items.file_fence_json",
        History,
        "Paths relative to the planned worktree",
    ),
    (
        "work_items.origin_directory",
        Follows,
        "Folder used by the work list",
    ),
    (
        "work_items.run_defaults_json",
        LiveWork,
        "Root for future attempts of unsettled work",
    ),
    (
        "work_settlement_saga.execution_worktree_json",
        History,
        "Checkout recorded in settlement provenance",
    ),
    (
        "worker_escape_request.folder",
        LiveWork,
        "No project id; only an open question linked to rewritten work follows",
    ),
    ("worktree_pool.path", Own, "Our checkout pool directory"),
    (
        "worktree_pool.repo_root",
        Own,
        "Local checkout pool registration; not a task's binding",
    ),
];

fn speaks_of_folder(column: &str) -> bool {
    column.split('_').any(|word| {
        matches!(
            word,
            "folder"
                | "directory"
                | "dir"
                | "path"
                | "paths"
                | "root"
                | "roots"
                | "rootless"
                | "workdir"
                | "worktree"
        )
    }) || column.ends_with("address_json")
        || matches!(
            column,
            "resolved_scope_json" | "run_defaults_json" | "launch_payload_json" | "file_fence_json"
        )
}

#[test]
fn folder_columns_match_the_migrated_store() {
    let (_scratch, store) = fixture();
    let decided = COLUMNS
        .iter()
        .map(|(name, _, reason)| {
            assert!(!reason.is_empty(), "{name} needs a reason");
            name.to_string()
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(decided.len(), COLUMNS.len(), "duplicate folder column");
    let actual = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT s.name, p.name FROM sqlite_schema s JOIN pragma_table_xinfo(s.name) p
                    WHERE s.type='table' AND s.name NOT LIKE 'sqlite_%'",
            )?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .filter_map(|row| match row {
                Ok((table, column)) => {
                    let name = format!("{table}.{column}");
                    (speaks_of_folder(&column) || decided.contains(&name)).then_some(Ok(name))
                }
                Err(error) => Some(Err(error)),
            })
            .collect::<rusqlite::Result<BTreeSet<String>>>()
        })
        .unwrap();
    let unclassified = actual.difference(&decided).collect::<Vec<_>>();
    let missing = decided.difference(&actual).collect::<Vec<_>>();
    assert!(
        unclassified.is_empty() && missing.is_empty(),
        "unclassified: {unclassified:?}; no such column: {missing:?}"
    );
}
