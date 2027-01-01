use std::{fs, io::Write, path::Path};

use cortexkit_doctor::FixClass;
use prefrontal_test_support::ScratchDir;
use rusqlite::Connection;

use super::*;

struct Fixture {
    _scratch: ScratchDir,
    paths: DoctorPaths,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let scratch = ScratchDir::new(&format!("doctor-{label}"));
        let paths = DoctorPaths::new(&scratch.join("data"), &scratch.join("config"));
        fs::create_dir_all(paths.store.parent().unwrap()).unwrap();
        fs::create_dir_all(paths.settings.parent().unwrap()).unwrap();
        Self {
            _scratch: scratch,
            paths,
        }
    }

    fn with_store(label: &str) -> Self {
        let fixture = Self::new(label);
        fixture.create_database(&fixture.paths.store);
        fixture
    }

    fn create_database(&self, path: &Path) {
        Connection::open(path)
            .unwrap()
            .execute_batch(
                "CREATE TABLE doctor_seed(value TEXT); INSERT INTO doctor_seed VALUES('seed');",
            )
            .unwrap();
    }

    fn check(&self, mode: Mode) -> Vec<Finding> {
        checks::check_at(&self.paths, mode)
    }

    fn trip_breaker(&self) {
        fs::write(
            &self.paths.boot_strikes,
            r#"{"attempts":[{"at_ms":10,"phase":"breaker","error":"fixture boot failure","first_failure_at_ms":10,"store_damaged":true}],"breaker_tripped_at_ms":20}"#,
        )
        .unwrap();
    }
}

fn ids(findings: &[Finding]) -> Vec<&str> {
    findings
        .iter()
        .map(|finding| finding.id().as_str())
        .collect()
}

fn only<'a>(findings: &'a [Finding], id: &str) -> &'a Finding {
    let matches = findings
        .iter()
        .filter(|finding| finding.id().as_str() == id)
        .collect::<Vec<_>>();
    assert_eq!(matches.len(), 1, "expected one {id}: {findings:?}");
    matches[0]
}

#[test]
fn canonical_data_home_finds_the_boot_ledger_beside_the_store() {
    let scratch = ScratchDir::new("doctor-canonical-home");
    // On Windows a canonical root uses a verbatim prefix, so '/' is not a separator.
    let data = scratch.path().canonicalize().unwrap();
    let module = data.join("cortexkit").join(prefrontal_core::MODULE_ID);
    fs::create_dir_all(&module).unwrap();
    let paths = DoctorPaths::new(&data, &data.join("config"));
    assert_eq!(paths.store, module.join("store.db"));
    assert_eq!(paths.boot_strikes, module.join("boot-strikes.json"));
    boot_breaker::trip_after_start(&module.join("boot-strikes.json"), "fixture failure", 10);
    let findings = checks::check_at(&paths, Mode::Quick);
    assert!(only(&findings, BOOT_TRIPPED).fix().plan().is_some());
}

#[test]
fn invalid_settings_are_quick_findings_without_rewriting_the_file() {
    let fixture = Fixture::new("settings");
    for invalid in [
        r#"{"plans":{"apply_at_next_view":"old"}}"#,
        r#"{"disabled_tools":["board"],"autonomy":{"preset":"checkpoint"}}"#,
    ] {
        fs::write(&fixture.paths.settings, invalid).unwrap();

        let findings = fixture.check(Mode::Quick);
        assert_eq!(ids(&findings), vec![SETTINGS_INVALID]);
        assert_eq!(
            only(&findings, SETTINGS_INVALID).severity(),
            Severity::Error
        );
        assert_eq!(
            fs::read_to_string(&fixture.paths.settings).unwrap(),
            invalid
        );
    }

    fs::write(&fixture.paths.settings, "{}").unwrap();
    assert!(fixture.check(Mode::Quick).is_empty());
}

#[test]
fn a_recorded_namespace_above_the_known_chain_is_a_rollback() {
    let fixture = Fixture::with_store("newer-schema");
    let known = prefrontal_core_store::doctor_schema::expected_schema_versions()["work_graph"];
    let connection = Connection::open(&fixture.paths.store).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE cortexkit_schema_version(namespace TEXT NOT NULL, version INTEGER NOT NULL, applied_at_unix INTEGER NOT NULL);",
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO cortexkit_schema_version VALUES('work_graph', ?1, 0)",
            [known + 1],
        )
        .unwrap();
    drop(connection);

    let findings = fixture.check(Mode::Quick);
    assert_eq!(ids(&findings), vec![STORE_NEWER]);
    let finding = only(&findings, STORE_NEWER);
    assert!(finding.evidence().iter().any(|item| {
        item.name() == "store_version"
            && item.value() == &EvidenceValue::Version((known + 1).to_string())
    }));
}

/// Parts that were removed leave their migration names in older stores, and the
/// program opens those stores.
#[test]
fn names_of_removed_parts_dont_make_a_store_newer() {
    let fixture = Fixture::new("removed-parts");
    drop(open_store(&fixture.paths));
    let connection = Connection::open(&fixture.paths.store).unwrap();
    for name in [
        "gh_route_speech_receipt",
        "org_ask",
        "org_bundle",
        "org_effect_ledger",
        "org_snapshot",
    ] {
        connection
            .execute(
                "INSERT INTO cortexkit_schema_version VALUES(?1, 1, 0)",
                [name],
            )
            .unwrap();
    }
    drop(connection);
    for mode in [Mode::Quick, Mode::Full] {
        assert!(fixture.check(mode).is_empty(), "{:?}", fixture.check(mode));
    }
    drop(open_store(&fixture.paths));
}

#[test]
fn tripped_breaker_has_a_confirmed_stop_fix_that_clears_only_its_ledger() {
    let fixture = Fixture::with_store("breaker-fix");
    fixture.trip_breaker();
    let store_before = fs::read(&fixture.paths.store).unwrap();

    let findings = fixture.check(Mode::Quick);
    let finding = only(&findings, BOOT_TRIPPED).clone();
    assert_eq!(finding.fix().class(), FixClass::Risky);
    assert!(finding.fix().needs_stop());
    assert_eq!(
        finding.fix().plan().unwrap().steps(),
        &[BOOT_REPAIR_STEP.to_owned(), BOOT_CLEAR_STEP.to_owned()]
    );

    let _result = fixes::apply_at(&fixture.paths, finding);
    assert_eq!(fs::read(&fixture.paths.store).unwrap(), store_before);
    assert!(!fixture
        .check(Mode::Quick)
        .iter()
        .any(|finding| finding.id().as_str() == BOOT_TRIPPED));
    let ledger: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture.paths.boot_strikes).unwrap()).unwrap();
    assert_eq!(ledger["attempts"], serde_json::json!([]));
    assert_eq!(ledger["breaker_tripped_at_ms"], serde_json::Value::Null);
}

#[test]
fn a_held_store_lease_prevents_clearing_the_breaker() {
    let fixture = Fixture::with_store("breaker-running");
    fixture.trip_breaker();
    let finding = only(&fixture.check(Mode::Quick), BOOT_TRIPPED).clone();
    let before = fs::read(&fixture.paths.boot_strikes).unwrap();
    let descriptor =
        prefrontal_core_store::production_descriptor(fixture.paths.store.to_string_lossy());
    let lease = cortexkit_store::acquire_store_lease(&descriptor).unwrap();
    assert_eq!(
        fixes::probe_store_lease(&fixture.paths.store),
        Err(fixes::LeaseProbe::Running)
    );

    let _refused = fixes::apply_at(&fixture.paths, finding);

    assert_eq!(fs::read(&fixture.paths.boot_strikes).unwrap(), before);
    drop(lease);
    assert_eq!(fixes::probe_store_lease(&fixture.paths.store), Ok(()));
}

#[test]
fn unreadable_lease_is_not_evidence_of_a_running_module() {
    let fixture = Fixture::with_store("breaker-inaccessible");
    fs::create_dir(fixture.paths.store.with_extension("lease")).unwrap();
    assert_eq!(
        fixes::probe_store_lease(&fixture.paths.store),
        Err(fixes::LeaseProbe::Failed)
    );
}

#[test]
fn a_held_store_with_sidecars_is_never_read() {
    let fixture = Fixture::with_store("in-use");
    let _lease = cortexkit_store::acquire_store_lease(
        &prefrontal_core_store::production_descriptor(fixture.paths.store.to_string_lossy()),
    )
    .unwrap();
    fs::write(
        super::checks::sidecar(&fixture.paths.store, "-wal"),
        b"active",
    )
    .unwrap();
    // If the doctor opened this file, these probes would report more than in-use.
    fs::write(&fixture.paths.store, b"not a sqlite store").unwrap();

    for mode in [Mode::Quick, Mode::Full] {
        assert_eq!(ids(&fixture.check(mode)), vec![STORE_IN_USE]);
    }
}

#[test]
fn full_check_finds_live_and_archive_integrity_damage() {
    for database in ["store", "archive"] {
        let fixture = Fixture::with_store(&format!("corrupt-{database}"));
        let path = if database == "store" {
            fixture.paths.store.clone()
        } else {
            fixture.paths.archive.clone()
        };
        if database == "archive" {
            fixture.create_database(&path);
        }
        corrupt_payload_page(&path);

        assert!(!ids(&fixture.check(Mode::Quick)).contains(&STORE_CORRUPT));
        assert!(
            ids(&fixture.check(Mode::Full)).contains(&STORE_CORRUPT),
            "{database} integrity damage must be reported"
        );
    }
}

fn corrupt_payload_page(path: &Path) {
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE doctor_payload(payload TEXT);
             WITH RECURSIVE n(value) AS (
                 VALUES(1) UNION ALL SELECT value + 1 FROM n WHERE value < 200
             )
             INSERT INTO doctor_payload SELECT printf('%0512d', value) FROM n;",
        )
        .unwrap();
    let page_size: i64 = connection
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .unwrap();
    let payload_leaf: i64 = connection
        .query_row(
            "SELECT pageno FROM dbstat WHERE name='doctor_payload' AND pagetype='leaf' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    drop(connection);

    let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
    std::io::Seek::seek(
        &mut file,
        std::io::SeekFrom::Start(u64::try_from((payload_leaf - 1) * page_size).unwrap()),
    )
    .unwrap();
    file.write_all(&[0xff; 32]).unwrap();
}

#[test]
fn full_check_finds_live_and_archive_foreign_key_rows() {
    for database in ["store", "archive"] {
        let fixture = Fixture::with_store(&format!("foreign-keys-{database}"));
        let path = if database == "store" {
            fixture.paths.store.clone()
        } else {
            fixture.paths.archive.clone()
        };
        Connection::open(path)
            .unwrap()
            .execute_batch(
                "PRAGMA foreign_keys=OFF;
                 CREATE TABLE doctor_parent(id INTEGER PRIMARY KEY);
                 CREATE TABLE doctor_child(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES doctor_parent(id));
                 INSERT INTO doctor_child VALUES(1, 999);",
            )
            .unwrap();

        assert!(!ids(&fixture.check(Mode::Quick)).contains(&STORE_FOREIGN_KEYS));
        let full = fixture.check(Mode::Full);
        let finding = only(&full, STORE_FOREIGN_KEYS);
        assert!(finding.evidence().iter().any(|item| {
            item.name() == "database" && item.value() == &EvidenceValue::Code(database.to_owned())
        }));
    }
}

#[test]
fn checks_leave_store_settings_and_sidecars_byte_for_byte_unchanged() {
    let fixture = Fixture::with_store("read-only");
    fs::write(&fixture.paths.settings, "{}").unwrap();
    fixture.trip_breaker();
    let store = fs::read(&fixture.paths.store).unwrap();
    let settings = fs::read(&fixture.paths.settings).unwrap();
    let strikes = fs::read(&fixture.paths.boot_strikes).unwrap();

    let _ = fixture.check(Mode::Quick);
    let _ = fixture.check(Mode::Full);

    assert_eq!(fs::read(&fixture.paths.store).unwrap(), store);
    assert_eq!(fs::read(&fixture.paths.settings).unwrap(), settings);
    assert_eq!(fs::read(&fixture.paths.boot_strikes).unwrap(), strikes);
    for suffix in ["-wal", "-shm"] {
        assert!(!super::checks::sidecar(&fixture.paths.store, suffix).exists());
        assert!(!super::checks::sidecar(&fixture.paths.archive, suffix).exists());
    }
}

#[test]
fn doctor_manifest_is_fresh() {
    let metadata = cortexkit_log_manifest::ManifestMetadata::new(
        cortexkit_doctor::ModuleId::new("prefrontal").unwrap(),
        "https://github.com/cortexkit/prefrontal",
        vec![cortexkit_doctor::LogSource::new("logs/*.log").unwrap()],
    );
    // Every crate whose lines end up in the module's log. A report that a person
    // sends shows only lines that this list knows.
    let crates: Vec<_> = [
        "prefrontal-core",
        "prefrontal-process",
        "prefrontal-core-store",
        "prefrontal-ground",
        "prefrontal-runners",
        "prefrontal-base",
        "prefrontal-campaign",
        "prefrontal-core-module",
    ]
    .iter()
    .map(|name| Path::new(env!("CARGO_MANIFEST_DIR")).with_file_name(name))
    .collect();
    let (generated, _diagnostics) =
        cortexkit_log_manifest::generate_many(&crates, &metadata).unwrap();
    let expected = generated.to_canonical_bytes().unwrap();
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("doctor-manifest.json");
    if std::env::var_os("CK_PREFRONTAL_WRITE_DOCTOR_MANIFEST").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        fs::write(&path, &expected).unwrap();
    }
    assert_eq!(
        fs::read(&path).unwrap(),
        expected,
        "doctor-manifest.json is stale; regenerate with CK_PREFRONTAL_WRITE_DOCTOR_MANIFEST=1 and this exact test"
    );
}

#[test]
fn sqlite_uri_escaping_preserves_real_path_delimiters() {
    let fixture = Fixture::with_store("uri space#%");
    assert!(fixture.check(Mode::Quick).is_empty());
    assert!(fixture.check(Mode::Full).is_empty());
}

fn open_store(paths: &DoctorPaths) -> prefrontal_core_store::AlfonsoCoreStore {
    prefrontal_core_store::open_cut_migrated_for_tests(
        &prefrontal_core_store::production_descriptor(paths.store.to_string_lossy()),
    )
    .unwrap()
}

fn sidecar_files(paths: &DoctorPaths) -> usize {
    [&paths.store, &paths.archive]
        .into_iter()
        .flat_map(|path| ["-wal", "-shm"].map(|suffix| checks::sidecar(path, suffix)))
        .filter(|path| path.exists())
        .count()
}

/// A process that is killed or ends without closing its store leaves the WAL
/// sidecars of both databases, and its lease is free.
#[test]
fn a_store_whose_program_ended_is_read_with_its_sidecars() {
    let running = Fixture::new("left-running");
    let store = open_store(&running.paths);
    let left = Fixture::new("left-files");
    for entry in fs::read_dir(running.paths.store.parent().unwrap()).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            fs::copy(
                entry.path(),
                left.paths.store.with_file_name(entry.file_name()),
            )
            .unwrap();
        }
    }
    assert_eq!(sidecar_files(&left.paths), 4);
    for mode in [Mode::Quick, Mode::Full] {
        assert_eq!(ids(&running.check(mode)), vec![STORE_IN_USE]);
        assert!(left.check(mode).is_empty(), "{:?}", left.check(mode));
    }

    // Damage that only the store itself shows is found although the files are there.
    let mut file = fs::OpenOptions::new()
        .write(true)
        .open(&left.paths.store)
        .unwrap();
    let length = file.metadata().unwrap().len();
    std::io::Seek::seek(
        &mut file,
        std::io::SeekFrom::Start(length / 2 / 4096 * 4096),
    )
    .unwrap();
    file.write_all(&vec![0xa5; 64 * 4096]).unwrap();
    drop(file);
    assert_eq!(ids(&left.check(Mode::Full)), vec![STORE_CORRUPT]);
    drop(store);
}

#[test]
fn a_damaged_archive_is_found_after_a_clean_stop() {
    let fixture = Fixture::new("stopped-archive");
    drop(open_store(&fixture.paths));
    assert!(fixture.check(Mode::Full).is_empty());
    corrupt_payload_page(&fixture.paths.archive);
    drop(open_store(&fixture.paths));
    assert_eq!(ids(&fixture.check(Mode::Full)), vec![STORE_CORRUPT]);
}

#[test]
fn a_database_that_lost_its_main_file_is_damaged_and_an_absent_one_is_not() {
    for archive in [false, true] {
        let fixture = Fixture::new("lost-main-file");
        let lost = if archive {
            fixture.create_database(&fixture.paths.store);
            &fixture.paths.archive
        } else {
            &fixture.paths.store
        };
        assert!(fixture.check(Mode::Full).is_empty());
        let wal = checks::sidecar(lost, "-wal");
        fs::write(&wal, "").unwrap();
        assert!(fixture.check(Mode::Full).is_empty());
        fs::write(&wal, "the newest data").unwrap();
        assert_eq!(ids(&fixture.check(Mode::Full)), vec![STORE_CORRUPT]);
        assert_eq!(fs::read(&wal).unwrap(), b"the newest data");
    }
}
