//! Read-only schema-version inspection for the module's doctor command.
//!
//! Migration files are ordered within independent namespaces. Comparing a stored
//! version with the largest file number would therefore miss most rollbacks, so
//! this inventory records the end of each namespace's actual migration chain.

use std::{collections::BTreeMap, path::Path};

use rusqlite::{Connection, OpenFlags};

/// A store opened by the doctor without leases, migrations, or writable sidecars.
/// Keeping the connection here makes every SQLite operation a store-crate API.
pub struct DoctorStore {
    connection: Connection,
}

/// Open a SQLite file through a read-only, immutable URI. The caller checks for
/// WAL sidecars first; immutable mode then keeps the check from creating them.
pub fn open_immutable(path: &Path) -> rusqlite::Result<DoctorStore> {
    open_read_only(path, "&immutable=1")
}

/// Open a SQLite file whose last program left WAL sidecars behind. An ordinary
/// read-only connection also reads what is only in the `-wal` file. The caller
/// makes sure first that no program holds the store.
pub fn open_with_sidecars(path: &Path) -> rusqlite::Result<DoctorStore> {
    open_read_only(path, "")
}

fn open_read_only(path: &Path, options: &str) -> rusqlite::Result<DoctorStore> {
    use std::fmt::Write as _;

    let mut uri = String::from("file:");
    for &byte in path.as_os_str().as_encoded_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b':' | b'.' | b'_' | b'-') {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}").expect("writing to a String cannot fail");
        }
    }
    uri.push_str("?mode=ro");
    uri.push_str(options);
    let connection = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    Ok(DoctorStore { connection })
}

/// A recorded migration version this binary cannot serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewerSchema {
    pub namespace: String,
    pub recorded: i64,
    pub known: i64,
}

/// The end of every migration chain the serving open knows.
///
/// The fresh-store test below pins this inventory to the versions written by a
/// complete open. A new migration or namespace must update the inventory in the
/// same change, before the doctor can recognize a later rollback.
pub fn expected_schema_versions() -> BTreeMap<&'static str, i64> {
    // Keep sorted by namespace; the complete-open test enforces freshness.
    [
        ("agent_ability_flow", 1),
        ("agent_configuration", 17),
        ("agent_delivery_handoff_expiry", 1),
        ("agent_delivery_queued_facts", 1),
        ("agent_details", 12),
        ("agent_inbox", 32),
        ("agent_move", 16),
        ("agent_move_board", 1),
        ("agent_move_runtime", 3),
        ("agent_placement", 3),
        ("agent_purpose", 1),
        ("agent_registry", 28),
        ("agent_registry_ceremony_cleanup", 1),
        ("agent_runtime_idle_policy_retirement", 1),
        ("agent_runtime_sleep_retirement", 1),
        ("agent_terminal_residence_repair", 1),
        ("antigravity_head_harness", 1),
        ("artifact", 5),
        ("ask", 55),
        ("ask_agent_attribution", 2),
        ("ask_delivery_intent", 6),
        ("ask_engine_answer_delivery", 1),
        ("ask_head_placement_backfill", 1),
        ("attachments", 1),
        ("attribution", 8),
        ("awaited_work", 9),
        // The schema baseline's own version row, which every open records.
        (crate::baseline::NAMESPACE, crate::baseline::VERSION as i64),
        ("board_boot", 1),
        ("board_item_tracking", 1),
        ("board_native_read_indexes", 3),
        ("board_owner_generation", 10),
        ("board_versions", 2),
        ("bus", 12),
        ("catalog_flow_pack", 4),
        ("catalog_generation", 1),
        ("change_seq", 2),
        ("claude_code_residence", 1),
        ("codemode_run_scope", 7),
        ("codemode_runs", 1),
        ("codemode_schema_cache", 1),
        ("confirmation_push", 1),
        ("consult", 107),
        ("consult_stall", 1),
        ("content_lists", 1),
        ("core_idle_io", 1),
        ("dead_store_tables", 2),
        ("delivery_currentness", 1),
        ("delivery_internal_docs", 1),
        ("delivery_snapshot", 3),
        ("drop_proof_replay", 1),
        ("effect_account_wait_hold", 3),
        ("effects", 15),
        ("elicitation", 5),
        ("ended_ask_resolutions", 1),
        ("entorhinal_residence", 1),
        ("entorhinal_session_sync", 12),
        ("external_events", 9),
        ("fed_handoff", 4),
        ("flow_digest_replace_key", 1),
        ("flow_digest_withdraw", 1),
        ("flow_install_retirement", 1),
        ("flow_packages", 10),
        ("flow_templates", 6),
        ("flow_version_identity", 1),
        ("flows", 20),
        ("github_wake_retirement", 1),
        ("group_e_inbox_adoption", 2),
        ("group_f_inbox_adoption", 1),
        ("harness_lifecycle", 4),
        ("harness_spelling", 1),
        ("head_catalog_hold", 1),
        ("head_persona_options", 1),
        ("head_reader", 4),
        ("head_relay_cutover", 1),
        ("head_tool_snapshot", 1),
        ("held_worker_ask", 1),
        ("hire_requests", 4),
        ("hires", 6),
        ("idle_checkin_retirement", 2),
        ("import_run", 3),
        ("inbox_ask_adoption", 3),
        ("inbox_delivery_retention", 1),
        ("inbox_invalid_head_target_retirement", 1),
        ("inbox_receipt_prune_floor", 1),
        ("initiation", 3),
        ("knowhow_recording", 1),
        ("knowhow_vectors", 2),
        ("manager", 64),
        ("manager_first_start", 1),
        ("mason_anchor_repair", 1),
        ("module_config_cleanup", 4),
        ("module_config_push_retirement", 1),
        ("module_hook_permission", 1),
        ("module_sidekick_work", 2),
        ("observe", 3),
        ("opencode2_residence", 1),
        ("owned_execution_stall", 8),
        ("page_bundle", 2),
        ("payload_archive", 9),
        ("peer_inbox_adoption", 1),
        ("peer_inbox_name_index_cleanup", 1),
        ("peer_messages", 7),
        ("peer_read", 1),
        ("peer_thread_index", 1),
        ("peers_retirement", 1),
        ("persona_ledger", 5),
        ("persona_material", 3),
        ("persona_seat", 2),
        ("persona_source_content", 1),
        ("phone_message", 2),
        ("planner_statistics", 1),
        ("plugin_access_notice", 1),
        ("plugin_session", 1),
        ("policy_domain", 2),
        ("presence_delivery", 4),
        ("private_persona", 1),
        ("project_files_watch", 1),
        ("project_removal", 1),
        ("project_root_safety", 1),
        ("proof_replay", 2),
        ("provisional_identity", 2),
        ("push_phone_note", 1),
        ("quick_sessions", 4),
        ("read_input_revision", 1),
        ("relay_record", 6),
        ("retired_campaign_tables", 1),
        ("reviews", 5),
        ("room_cadence_recovery", 3),
        ("room_hub", 20),
        ("room_inbox_adoption", 1),
        ("room_residence_identity", 5),
        ("room_wake_reads", 2),
        ("rooms", 25),
        ("rooms_operator", 2),
        ("routing_report_delivery", 3),
        ("runner_head", 28),
        ("runner_head_restart_prompt", 1),
        ("runner_session_release", 6),
        ("scope_inputs_replica", 2),
        ("session_description", 1),
        ("session_scope", 15),
        ("sidekick_classify", 12),
        ("sidekick_model_wait", 1),
        ("spec_v2", 9),
        ("spend_limit_notices", 2),
        ("stored_work_ownership", 4),
        ("unshipped_work_told", 1),
        ("user_notice", 11),
        ("wake_external_event_item", 2),
        ("wake_policy", 26),
        ("work_graph", 42),
        ("work_parent_lookup", 1),
        ("work_settlement_claim_fences", 1),
        ("worker_escape", 1),
        ("worker_prompt", 1),
        ("worker_scope_harness", 1),
        ("write_ledger", 2),
    ]
    .into_iter()
    .collect()
}

/// Read each namespace's highest marker from an already opened immutable store.
/// Missing migration metadata describes an old or empty store, not a newer one.
/// A name this build doesn't know isn't newer either: an older store keeps the
/// names of parts that were removed since, and the open accepts them.
pub fn newer_schema_versions(store: &DoctorStore) -> rusqlite::Result<Vec<NewerSchema>> {
    let connection = &store.connection;
    let has_markers: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='cortexkit_schema_version')",
        [],
        |row| row.get(0),
    )?;
    if !has_markers {
        return Ok(Vec::new());
    }
    let expected = expected_schema_versions();
    let mut statement = connection.prepare(
        "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace ORDER BY namespace",
    )?;
    let recorded = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(recorded
        .into_iter()
        .filter_map(|(namespace, recorded)| {
            let known = *expected.get(namespace.as_str())?;
            (recorded > known).then_some(NewerSchema {
                namespace,
                recorded,
                known,
            })
        })
        .collect())
}

/// Run SQLite's quick integrity check. Any error or non-ok row means the store
/// did not pass; an empty result is not a successful integrity proof.
pub fn quick_check_failed(store: &DoctorStore) -> rusqlite::Result<bool> {
    let rows = store
        .connection
        .prepare("PRAGMA quick_check")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows.is_empty() || rows.iter().any(|row| row != "ok"))
}

/// Count every row SQLite's foreign-key checker returns, without retaining table
/// names, keys, or other stored values for the diagnostic document.
pub fn foreign_key_violations(store: &DoctorStore) -> rusqlite::Result<u64> {
    let mut statement = store.connection.prepare("PRAGMA foreign_key_check")?;
    let mut rows = statement.query([])?;
    let mut count = 0_u64;
    while rows.next()?.is_some() {
        count = count.saturating_add(1);
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, AlfonsoCoreStore};
    use prefrontal_test_support::ScratchDir;

    #[test]
    fn inventory_matches_a_complete_production_open() {
        let scratch = ScratchDir::new("doctor-schema-inventory");
        let store = AlfonsoCoreStore::open_cut_release(&dev_descriptor(
            "doctor-schema-inventory",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let actual = store
            .with_conn(|connection| {
                let mut statement = connection.prepare(
                    "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace ORDER BY namespace",
                )?;
                let versions = statement
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                    })?
                    .collect::<rusqlite::Result<BTreeMap<_, _>>>();
                versions
            })
            .unwrap();
        let expected = expected_schema_versions()
            .into_iter()
            .map(|(namespace, version)| (namespace.to_owned(), version))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual, expected);
    }
}
