use std::{
    fs::{self, File},
    io::Read,
    path::Path,
};

use prefrontal_core_store::doctor_schema::DoctorStore;

use super::*;

pub(super) fn check(mode: Mode) -> Result<Vec<Finding>, CheckError> {
    Ok(check_at(&DoctorPaths::resolved(), mode))
}

pub(super) fn check_at(paths: &DoctorPaths, mode: Mode) -> Vec<Finding> {
    let mut findings = Vec::new();
    check_settings(paths, &mut findings);

    let live = readable_store(&paths.store);
    if live.in_use {
        findings.push(store_in_use());
    } else if live.exists {
        if let Some(connection) = &live.connection {
            match prefrontal_core_store::doctor_schema::newer_schema_versions(connection) {
                Ok(newer) if !newer.is_empty() => {
                    let first = &newer[0];
                    let evidence = [
                        evidence("namespace_count", EvidenceValue::Count(newer.len() as u64)),
                        evidence(
                            "store_version",
                            EvidenceValue::Version(first.recorded.to_string()),
                        ),
                        evidence(
                            "build_version",
                            EvidenceValue::Version(first.known.to_string()),
                        ),
                    ]
                    .into_iter()
                    .flatten()
                    .collect();
                    findings.push(no_fix_finding(
                        STORE_NEWER,
                        Severity::Error,
                        STORE_NEWER_SUMMARY,
                        evidence,
                    ));
                }
                Ok(_) => {}
                Err(_) if mode == Mode::Quick => {}
                Err(_) => findings.push(no_fix_finding(
                    STORE_CORRUPT,
                    Severity::Error,
                    STORE_CORRUPT_SUMMARY,
                    database_evidence("store", true),
                )),
            }
        } else if mode == Mode::Full {
            findings.push(no_fix_finding(
                STORE_CORRUPT,
                Severity::Error,
                STORE_CORRUPT_SUMMARY,
                database_evidence("store", true),
            ));
        }
    }

    check_boot_breaker(paths, &mut findings);

    if mode == Mode::Full {
        let archive = readable_store(&paths.archive);
        if archive.in_use && !live.in_use {
            findings.push(store_in_use());
        }
        let mut corrupt = live.exists && !live.in_use && live.connection.is_none();
        let mut foreign_keys = 0_u64;
        let mut foreign_key_errors = 0_u64;
        let mut foreign_key_stores = Vec::new();
        for (database, store) in [("store", &live), ("archive", &archive)] {
            if !store.exists || store.in_use {
                continue;
            }
            let Some(connection) = &store.connection else {
                corrupt = true;
                continue;
            };
            match prefrontal_core_store::doctor_schema::quick_check_failed(connection) {
                Ok(false) => {
                    match prefrontal_core_store::doctor_schema::foreign_key_violations(connection) {
                        Ok(count) if count > 0 => {
                            foreign_keys = foreign_keys.saturating_add(count);
                            foreign_key_stores.push(database);
                        }
                        Ok(_) => {}
                        Err(_) => {
                            foreign_key_errors = foreign_key_errors.saturating_add(1);
                            foreign_key_stores.push(database);
                        }
                    }
                }
                Ok(true) | Err(_) => corrupt = true,
            }
        }
        // The quick schema query above can already have added this finding.
        if corrupt
            && !findings
                .iter()
                .any(|finding| finding.id().as_str() == STORE_CORRUPT)
        {
            findings.push(no_fix_finding(
                STORE_CORRUPT,
                Severity::Error,
                STORE_CORRUPT_SUMMARY,
                Vec::new(),
            ));
        }
        if !foreign_key_stores.is_empty() {
            let mut evidence_items = numeric_evidence("violation_count", foreign_keys);
            evidence_items.extend(numeric_evidence("check_error_count", foreign_key_errors));
            if foreign_key_stores.len() == 1 {
                evidence_items.extend(evidence(
                    "database",
                    EvidenceValue::Code(foreign_key_stores[0].to_owned()),
                ));
            }
            findings.push(no_fix_finding(
                STORE_FOREIGN_KEYS,
                Severity::Error,
                STORE_FOREIGN_KEYS_SUMMARY,
                evidence_items,
            ));
        }
    }
    findings
}

fn check_settings(paths: &DoctorPaths, findings: &mut Vec<Finding>) {
    let invalid = match fs::read_to_string(&paths.settings) {
        Ok(text) => {
            crate::managed_settings::check_core_config_text(&paths.settings, &text).is_err()
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => true,
    };
    if invalid {
        findings.push(no_fix_finding(
            SETTINGS_INVALID,
            Severity::Error,
            SETTINGS_INVALID_SUMMARY,
            path_evidence(
                "settings_path",
                &paths.settings,
                cortexkit_doctor::PathCategory::Config,
            ),
        ));
    }
}

fn check_boot_breaker(paths: &DoctorPaths, findings: &mut Vec<Finding>) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64);
    let Some(evidence) = boot_breaker::inspect(&paths.boot_strikes, now) else {
        return;
    };
    let fix = Fix::risky(
        &finding_id(BOOT_TRIPPED),
        true,
        vec![BOOT_REPAIR_STEP.to_owned(), BOOT_CLEAR_STEP.to_owned()],
        10_000,
    )
    .expect("the boot-strikes fix plan is valid");
    let mut values = numeric_evidence("failed_boots", evidence.attempts as u64);
    values.extend(numeric_evidence(
        "first_failure_at_ms",
        evidence.first_failure_at_ms,
    ));
    findings.push(
        Finding::new(
            finding_id(BOOT_TRIPPED),
            Severity::Error,
            BOOT_TRIPPED_SUMMARY,
            values,
            fix,
        )
        .expect("the boot-strikes finding is valid"),
    );
}

struct ReadableStore {
    exists: bool,
    in_use: bool,
    connection: Option<DoctorStore>,
}

fn readable_store(path: &Path) -> ReadableStore {
    let exists = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata.is_file(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => true,
    };
    if !exists {
        // The newest data can stand in the -wal alone. Agent Coordination doesn't start then,
        // so that it makes no empty database over it, and here it counts as a damaged one.
        return ReadableStore {
            exists: fs::metadata(sidecar(path, "-wal")).is_ok_and(|wal| wal.len() > 0),
            in_use: false,
            connection: None,
        };
    }
    let sidecars = [sidecar(path, "-wal"), sidecar(path, "-shm")]
        .iter()
        .any(|path| match fs::symlink_metadata(path) {
            Ok(_) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(_) => true,
        });
    // Even a mode=ro SQLite reader can write a read mark into -shm, so leave the
    // files alone while a program holds the store. A stopped or killed one can
    // leave them behind too; then nobody holds the lease and the store is read.
    let in_use = sidecars && super::fixes::probe_store_lease(path).is_err();
    let connection = if in_use || sqlite_header(path).is_none() {
        None
    } else if sidecars {
        prefrontal_core_store::doctor_schema::open_with_sidecars(path).ok()
    } else {
        prefrontal_core_store::doctor_schema::open_immutable(path).ok()
    };
    ReadableStore {
        exists,
        in_use,
        connection,
    }
}

pub(super) fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

/// Validate the SQLite signature and read the header's user_version bytes 60–63.
/// The version is not the migration namespace marker; the immutable connection
/// reads those markers separately.
fn sqlite_header(path: &Path) -> Option<u32> {
    let mut header = [0_u8; 100];
    File::open(path)
        .and_then(|mut file| file.read_exact(&mut header))
        .ok()?;
    (header[..16] == b"SQLite format 3\0"[..])
        .then(|| u32::from_be_bytes(header[60..64].try_into().expect("four header bytes")))
}

fn store_in_use() -> Finding {
    no_fix_finding(
        STORE_IN_USE,
        Severity::Info,
        STORE_IN_USE_SUMMARY,
        Vec::new(),
    )
}

fn database_evidence(database: &str, affected: bool) -> Vec<Evidence> {
    evidence(database, EvidenceValue::Bool(affected))
        .into_iter()
        .collect()
}

fn numeric_evidence(name: &str, value: u64) -> Vec<Evidence> {
    evidence(name, EvidenceValue::Count(value))
        .into_iter()
        .collect()
}
