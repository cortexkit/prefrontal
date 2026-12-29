use crate::engram_catalog::write_catalog_at;
use crate::engram_catalog::CATALOG_BYTES;
use crate::engram_catalog::CATALOG_FILE_NAME;
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::Path;

const EXPECTED_CATALOG: &str = r#"{
  "schema_version": 1,
  "module_id": "prefrontal-core",
  "entries": [
    {
      "entry_id": "prefrontal-core/store",
      "class": "portable",
      "mechanism": "page-db",
      "path": "store.db",
      "writer_interaction": "read-transaction-live",
      "exclude_tables": [
        "persona_assembly_record",
        "write_ledger_minutes",
        "write_ledger_process_minutes",
        "agent_placement",
        "agent_placement_state",
        "board_owner_generation",
        "board_generation_state",
        "board_dependency",
        "board_generation_dirty_owner",
        "board_generation_pending",
        "push_sender_key_ack",
        "push_phone_seal_key",
        "push_phone_absence"
      ]
    },
    {
      "entry_id": "prefrontal-core/archive",
      "class": "portable",
      "mechanism": "page-db",
      "path": "archive.db",
      "writer_interaction": "read-transaction-live"
    },
    {
      "entry_id": "prefrontal-core/artifact-cas",
      "class": "portable",
      "mechanism": "filetree",
      "path": "artifacts",
      "capture": "after_databases"
    },
    {
      "entry_id": "prefrontal-core/attachments",
      "class": "portable",
      "mechanism": "filetree",
      "path": "attachments",
      "capture": "after_databases"
    },
    {
      "entry_id": "prefrontal-core/preserved-artifacts",
      "class": "device-local",
      "mechanism": "filetree",
      "path": "preserved-artifacts",
      "reason": "Preserved files and manifests refer to local worktree paths."
    },
    {
      "entry_id": "prefrontal-core/controller-spool",
      "class": "device-local",
      "mechanism": "filetree",
      "path": ".alfonso-controller",
      "reason": "Active campaign recovery files refer to local processes and worktrees."
    },
    {
      "entry_id": "prefrontal-core/sidekick-answers",
      "class": "portable",
      "mechanism": "filetree",
      "path": "sidekick-answers",
      "capture": "after_databases"
    },
    {
      "entry_id": "prefrontal-core/agent-files",
      "class": "portable",
      "mechanism": "filetree",
      "path": "agents",
      "filled_by_people": true
    },
    {
      "entry_id": "prefrontal-core/boot-strikes",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "boot-strikes.json",
      "reason": "Machine-specific boot-breaker diagnostics are checked by deployment and are not user data."
    },
    {
      "entry_id": "prefrontal-core/build-slots",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "build-slots",
      "reason": "Build-slot locks are machine-local coordination state that is recreated on demand."
    },
    {
      "entry_id": "prefrontal-core/daemon-log",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "daemon.log",
      "reason": "Rotating diagnostic logs can contain sensitive operational details and are not backup state."
    },
    {
      "entry_id": "prefrontal-core/daemon-log-1",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "daemon.log.1",
      "reason": "Rotating diagnostic logs can contain sensitive operational details and are not backup state."
    },
    {
      "entry_id": "prefrontal-core/daemon-log-2",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "daemon.log.2",
      "reason": "Rotating diagnostic logs can contain sensitive operational details and are not backup state."
    },
    {
      "entry_id": "prefrontal-core/daemon-log-3",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "daemon.log.3",
      "reason": "Rotating diagnostic logs can contain sensitive operational details and are not backup state."
    },
    {
      "entry_id": "prefrontal-core/daemon-log-4",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "daemon.log.4",
      "reason": "Rotating diagnostic logs can contain sensitive operational details and are not backup state."
    },
    {
      "entry_id": "prefrontal-core/daemon-log-5",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "daemon.log.5",
      "reason": "Rotating diagnostic logs can contain sensitive operational details and are not backup state."
    },
    {
      "entry_id": "prefrontal-core/diagnostics",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "diagnostics",
      "reason": "CPU profiles are diagnostic captures that can be regenerated."
    },
    {
      "entry_id": "prefrontal-core/engram-catalog",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "engram-catalog.json",
      "reason": "The module regenerates this catalog from its bundled crate source at startup."
    },
    {
      "entry_id": "prefrontal-core/hooks",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "hooks",
      "reason": "Content-addressed Git hooks are rebuilt from the current core binary when needed."
    },
    {
      "entry_id": "prefrontal-core/notice-vocabulary",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "notice-vocabulary.json",
      "reason": "This host-notice vocabulary is a cache refreshed from the module."
    },
    {
      "entry_id": "prefrontal-core/sidekick-traces",
      "class": "excluded",
      "mechanism": "filetree",
      "path": "sidekick-traces",
      "reason": "Research traces are explicitly diagnostic output and can be regenerated."
    }
  ]
}
"#;

fn entries(bytes: &[u8]) -> Vec<(String, String)> {
    let catalog: Value = serde_json::from_slice(bytes).expect("valid catalog JSON");
    catalog["entries"]
        .as_array()
        .expect("entries array")
        .iter()
        .map(|entry| {
            (
                entry["entry_id"].as_str().expect("entry id").to_owned(),
                entry["path"].as_str().expect("entry path").to_owned(),
            )
        })
        .collect()
}

fn excluded_tables(bytes: &[u8]) -> Vec<String> {
    let catalog: Value = serde_json::from_slice(bytes).expect("valid catalog JSON");
    catalog["entries"]
        .as_array()
        .expect("entries array")
        .iter()
        .flat_map(|entry| {
            entry["exclude_tables"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|table| table.as_str().expect("excluded table name").to_owned())
        })
        .collect()
}

fn path_for(bytes: &[u8], entry_id: &str) -> String {
    entries(bytes)
        .into_iter()
        .find_map(|(id, path)| (id == entry_id).then_some(path))
        .unwrap_or_else(|| panic!("missing catalog entry {entry_id}"))
}

fn assert_engram_catalog_valid(bytes: &[u8], expected_module_id: &str) {
    let catalog: Value = serde_json::from_slice(bytes).expect("catalog JSON");
    assert_eq!(catalog["schema_version"], 1);
    assert_eq!(catalog["module_id"], expected_module_id);
    let entries = catalog["entries"].as_array().expect("entries array");
    let mut ids = std::collections::HashSet::new();
    for entry in entries {
        let id = entry["entry_id"].as_str().expect("entry id");
        assert!(
            id.starts_with(&format!("{expected_module_id}/")),
            "entry belongs to another module: {id}"
        );
        assert!(ids.insert(id), "duplicate entry id {id}");
        let class = entry["class"].as_str().expect("entry class");
        assert!(
            matches!(class, "portable" | "device-local" | "excluded"),
            "unsupported class {class}"
        );
        let mechanism = entry["mechanism"].as_str().expect("mechanism");
        assert!(
            matches!(mechanism, "whole-db" | "page-db" | "filetree"),
            "unsupported mechanism {mechanism}"
        );
        let path = entry["path"].as_str().expect("entry path");
        assert!(
            !path.is_empty() && !Path::new(path).is_absolute(),
            "empty or absolute path {path}"
        );
        assert!(
            path.split('/').all(|part| !matches!(part, "" | "." | ".."))
                && !path.contains('\\')
                && !path.contains(':'),
            "non-canonical path {path}"
        );
        if class == "excluded" {
            assert!(
                entry["reason"]
                    .as_str()
                    .is_some_and(|reason| !reason.trim().is_empty()),
                "excluded entry {id} must have a reason"
            );
        }
        if class == "portable" && mechanism == "page-db" {
            assert_eq!(entry["writer_interaction"], "read-transaction-live");
        }
    }
}

#[test]
fn catalog_bytes_are_pinned() {
    assert_eq!(
        CATALOG_BYTES,
        EXPECTED_CATALOG
            .replace(
                prefrontal_core::LEGACY_MODULE_ID,
                prefrontal_core::MODULE_ID
            )
            .as_bytes()
    );
}

// The module rename moved the entry IDs once, causing one fresh upload.
// Old backups remain restorable under prefrontal-core/...; the new IDs must
// not change again, because Engram keeps page-by-page state per entry ID.
#[test]
fn store_entry_keeps_its_published_id() {
    assert_eq!(
        path_for(CATALOG_BYTES, prefrontal_core::module_name!("/store")),
        "store.db"
    );
}

/// The store names the files in these folders. A backup reads folders before
/// large databases unless an entry says otherwise, and a file that was made in
/// between would be missing from it.
#[test]
fn files_the_store_names_are_backed_up_after_it() {
    let catalog: Value = serde_json::from_slice(CATALOG_BYTES).unwrap();
    for entry in catalog["entries"].as_array().unwrap() {
        // A Fonso's own folder holds files that the store doesn't name.
        if entry["class"] == "portable"
            && entry["mechanism"] == "filetree"
            && entry["filled_by_people"] != true
        {
            assert_eq!(entry["capture"], "after_databases", "{}", entry["entry_id"]);
        }
    }
}

#[test]
fn committed_catalog_passes_engram_catalog_validation_contract() {
    assert_engram_catalog_valid(CATALOG_BYTES, prefrontal_core::MODULE_ID);
}

#[test]
fn catalog_excluded_tables_exist_in_the_migrated_core_store_schema() {
    let scratch = prefrontal_core_store::ScratchDir::new("engram-catalog-schema");
    let database = scratch.path().join("store.db");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "engram-catalog-schema",
            database.to_string_lossy().into_owned(),
        ))
        .expect("open store after migrations");
    drop(store);

    let connection = rusqlite::Connection::open_with_flags(
        &database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .expect("open migrated store read-only");
    let excluded = excluded_tables(CATALOG_BYTES);
    for table in &excluded {
        let exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
                [table],
                |row| row.get(0),
            )
            .expect("query migrated schema");
        assert!(exists, "catalog excludes missing core table {table}");
    }

    let tables: Vec<String> = connection
        .prepare(
            "SELECT name FROM sqlite_schema WHERE type = 'table' \
                 AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )
        .expect("prepare migrated tables query")
        .query_map([], |row| row.get(0))
        .expect("query migrated tables")
        .collect::<rusqlite::Result<_>>()
        .expect("read migrated table names");
    for table in tables {
        if excluded.contains(&table) {
            continue;
        }
        let parents: Vec<String> = connection
            .prepare("SELECT \"table\" FROM pragma_foreign_key_list(?1)")
            .expect("prepare foreign key query")
            .query_map([&table], |row| row.get(0))
            .expect("query foreign keys")
            .collect::<rusqlite::Result<_>>()
            .expect("read foreign keys");
        for parent in parents {
            assert!(
                !excluded.contains(&parent),
                "retained core table {table} references excluded table {parent}"
            );
        }
    }
}

#[test]
fn board_generation_tables_are_excluded_and_identity_replicas_never_are() {
    let excluded = excluded_tables(CATALOG_BYTES);
    // Core rebuilds these tables on restore, so only the native generation tables may be omitted.
    let generation_tables = BTreeSet::from([
        "board_dependency",
        "board_generation_dirty_owner",
        "board_generation_pending",
        "board_generation_state",
        "board_owner_generation",
    ]);
    let excluded_board_tables = excluded
        .iter()
        .map(String::as_str)
        .filter(|table| table.starts_with("board_"))
        .collect::<BTreeSet<_>>();
    assert_eq!(excluded_board_tables, generation_tables);
    // An empty identity replica stops identity sync and drops live head
    // scopes, so those tables must always be restored with the store.
    assert!(
        !excluded
            .iter()
            .any(|table| table.starts_with("agent_identity_replica")),
        "{excluded:?}"
    );
}

#[test]
fn catalog_paths_match_the_runtime_openers() {
    let primary_path = path_for(CATALOG_BYTES, prefrontal_core::module_name!("/store"));
    assert_eq!(primary_path, "store.db");
    // The archive sits beside the store, and Engram captures a module's entries
    // in catalog order, so the archive entry must follow the store's: a restore
    // then pairs a store with an archive at least as new as its references.
    assert_eq!(
        path_for(CATALOG_BYTES, prefrontal_core::module_name!("/archive")),
        "archive.db"
    );
    assert!(
        include_str!("../../../../prefrontal-core-store/src/payload_archive.rs")
            .contains(".with_file_name(\"archive.db\")")
    );
    let order: Vec<String> = entries(CATALOG_BYTES)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let store_at = order
        .iter()
        .position(|id| id == prefrontal_core::module_name!("/store"))
        .unwrap();
    assert_eq!(
        order[store_at + 1],
        prefrontal_core::module_name!("/archive")
    );
    let deploy_source = include_str!("../../../../../script/deploy-module.sh");
    // The deploy script names core's data folder once and builds the store
    // path from it; `$MODULE` is `prefrontal` when that path is used.
    assert!(deploy_source.contains("DATA_DIR=\"$HOME/.local/share/cortexkit/$MODULE\""));
    assert!(deploy_source.contains("STORE=\"$DATA_DIR/store.db\""));

    let artifact_path = path_for(
        CATALOG_BYTES,
        prefrontal_core::module_name!("/artifact-cas"),
    );
    assert_eq!(artifact_path, crate::artifacts_v2::ARTIFACT_STORE_DIRECTORY);
    let attachment_path = path_for(CATALOG_BYTES, prefrontal_core::module_name!("/attachments"));
    assert_eq!(
        attachment_path,
        crate::attachments::ATTACHMENT_SPOOL_DIRECTORY
    );
    assert_eq!(
        path_for(
            CATALOG_BYTES,
            prefrontal_core::module_name!("/sidekick-answers")
        ),
        crate::manager_runtime::sidekick_detach::SIDEKICK_ANSWER_DIRECTORY
    );
    let preserved_path = path_for(
        CATALOG_BYTES,
        prefrontal_core::module_name!("/preserved-artifacts"),
    );
    assert_eq!(
        crate::artifact_preservation::preserved_artifacts_root()
            .file_name()
            .unwrap()
            .to_string_lossy(),
        preserved_path
    );
    let controller_path = path_for(
        CATALOG_BYTES,
        prefrontal_core::module_name!("/controller-spool"),
    );
    assert_eq!(controller_path, ".alfonso-controller");
    assert!(
        include_str!("../../../../prefrontal-core-module/src/manager_runtime.rs")
            .contains("persistent_parent.join(\".alfonso-controller\")")
    );
    let boot_strike_path = path_for(
        CATALOG_BYTES,
        prefrontal_core::module_name!("/boot-strikes"),
    );
    let actual_boot_path = crate::boot_breaker::ledger_path_for_store(Path::new("store.db"));
    assert_eq!(
        actual_boot_path.file_name().unwrap().to_string_lossy(),
        boot_strike_path
    );
    assert_eq!(
        path_for(
            CATALOG_BYTES,
            prefrontal_core::module_name!("/engram-catalog")
        ),
        CATALOG_FILE_NAME
    );
    for (entry_id, expected_path) in [
        (prefrontal_core::module_name!("/daemon-log"), "daemon.log"),
        (
            prefrontal_core::module_name!("/daemon-log-1"),
            "daemon.log.1",
        ),
        (
            prefrontal_core::module_name!("/daemon-log-2"),
            "daemon.log.2",
        ),
        (
            prefrontal_core::module_name!("/daemon-log-3"),
            "daemon.log.3",
        ),
        (
            prefrontal_core::module_name!("/daemon-log-4"),
            "daemon.log.4",
        ),
        (
            prefrontal_core::module_name!("/daemon-log-5"),
            "daemon.log.5",
        ),
    ] {
        assert_eq!(path_for(CATALOG_BYTES, entry_id), expected_path);
    }
    assert!(
        include_str!("../../../../prefrontal-ground/src/daemon_log.rs")
            .contains("const LOG_FILE_NAME: &str = \"daemon.log\";")
    );
    assert!(
        include_str!("../../../../prefrontal-core-module/src/sidekick_detach.rs")
            .contains(".join(\"sidekick-traces\")")
    );
    assert!(
        include_str!("../../../../prefrontal-ground/src/worktree_push_protection.rs")
            .contains("join(prefrontal_core::DATA_DIRECTORY)")
    );
    assert!(
        include_str!("../../../../prefrontal-ground/src/artifacts_v2.rs")
            .contains("join(prefrontal_core::DATA_DIRECTORY)")
    );
    assert!(
        include_str!("../../../../prefrontal-ground/src/attachments/queries.rs")
            .contains("join(prefrontal_core::DATA_DIRECTORY)")
    );
    assert!(
        include_str!("../../../../prefrontal-ground/src/engram_catalog.rs")
            .contains("join(prefrontal_core::DATA_DIRECTORY)")
    );
}

#[test]
fn plugin_store_is_not_claimed_outside_the_core_catalog_root() {
    assert!(!entries(CATALOG_BYTES)
        .iter()
        .any(
            |(entry_id, path)| entry_id == prefrontal_core::module_name!("/plugin-store")
                || path == "data.db"
        ));
}

#[test]
fn second_startup_preserves_committed_bytes_without_rewriting_the_file() {
    let directory = prefrontal_core_store::scratch_root().join(format!(
        "engram-catalog-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos()
    ));
    let committed = include_bytes!("../../../../prefrontal-core-module/engram-catalog.json");
    assert_eq!(CATALOG_BYTES, committed);
    assert!(write_catalog_at(&directory, CATALOG_BYTES).expect("first catalog write"));
    let destination = directory.join(CATALOG_FILE_NAME);
    assert_eq!(
        std::fs::read(&destination).expect("read first catalog"),
        committed
    );
    let before = std::fs::metadata(&destination).expect("stat first catalog");
    let rewrote = write_catalog_at(&directory, committed).expect("second catalog write");
    assert_eq!(
        std::fs::read(&destination).expect("read second catalog"),
        committed
    );
    let after = std::fs::metadata(&destination).expect("stat second catalog");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(before.ino(), after.ino(), "identical catalog was replaced");
    }
    assert_eq!(before.modified().unwrap(), after.modified().unwrap());
    assert!(!rewrote, "identical catalog reported a write");
    std::fs::remove_dir_all(directory).expect("remove catalog test directory");
}
