//! Offline `doctor/v1` checks for Agent Coordination.
//!
//! Dispatch this entry point before logging, launch-nonce reads, daemon access,
//! or store initialization. The shared helper owns stdout and all confirmation.

use std::{ffi::OsString, path::PathBuf, process::ExitCode};

use cortexkit_doctor::{
    module::{self, CheckError},
    Evidence, EvidenceValue, Finding, FindingId, Fix, Mode, Severity,
};
use prefrontal_core_module::boot_breaker;

mod checks;
mod fixes;

const DOCTOR_MANIFEST: &str = include_str!("../doctor-manifest.json");
const SETTINGS_INVALID: &str = "settings.invalid";
const STORE_NEWER: &str = "store.newer_than_program";
const STORE_IN_USE: &str = "store.in_use";
const BOOT_TRIPPED: &str = "boot.strikes_tripped";
const STORE_CORRUPT: &str = "store.corrupt";
const STORE_FOREIGN_KEYS: &str = "store.foreign_keys";

const SETTINGS_INVALID_SUMMARY: &str = "Agent Coordination's settings file can't be read or has invalid values. Fix the file named below, or remove it to go back to the defaults.";
const STORE_NEWER_SUMMARY: &str = "The store was written by a newer Agent Coordination than this one. Install that newer version again, or restore the store copy made before it was installed.";
const STORE_IN_USE_SUMMARY: &str = "Agent Coordination is running, or didn't shut down cleanly, so its store wasn't opened. Stop it, then run the check again.";
const BOOT_TRIPPED_SUMMARY: &str = "Agent Coordination failed to start several times in a row and now starts read-only. Fix what made it fail before you clear the failed starts.";
const STORE_CORRUPT_SUMMARY: &str = "Agent Coordination's database or its archive is damaged, or the main file of one of them is gone. Bring back the latest copy, and don't delete or edit any of its files before that.";
const STORE_FOREIGN_KEYS_SUMMARY: &str = "Agent Coordination's store has rows that point at rows that no longer exist. After two failed starts this makes it read-only. Restore the latest store copy, or repair those rows before you restart it.";
const BOOT_REPAIR_STEP: &str =
    "First fix what made Agent Coordination fail to start. Its daemon log names the error.";
const BOOT_CLEAR_STEP: &str =
    "Then clear boot-strikes.json and restart Agent Coordination, so it starts normally again.";

#[derive(Debug, Clone)]
struct DoctorPaths {
    store: PathBuf,
    archive: PathBuf,
    settings: PathBuf,
    boot_strikes: PathBuf,
}

impl DoctorPaths {
    fn new(data_home: &std::path::Path, config_home: &std::path::Path) -> Self {
        let store = PathBuf::from(cortexkit_store_types::sqlite_store_path(
            data_home.to_string_lossy().as_ref(),
            prefrontal_core::MODULE_ID,
        ));
        let archive = store.with_file_name("archive.db");
        let boot_strikes = boot_breaker::ledger_path_for_store(&store);
        let settings = config_home
            .join("cortexkit")
            .join(prefrontal_core_module::core_config::paths::config_file_name());
        Self {
            store,
            archive,
            settings,
            boot_strikes,
        }
    }

    fn resolved() -> Self {
        Self::new(
            std::path::Path::new(&cortexkit_store_types::resolve_data_home()),
            std::path::Path::new(&cortexkit_store_types::resolve_config_home()),
        )
    }
}

/// Run the arguments after `doctor` through the shared process helper.
pub(super) fn run(args: &[OsString]) -> ExitCode {
    #[cfg(feature = "fault-seams")]
    if let Some(exit) = run_with_conformance_presence(args) {
        return exit;
    }
    module::run(
        args,
        checks::check,
        fixes::preflight,
        fixes::apply,
        DOCTOR_MANIFEST,
    )
}

/// The conformance runner supplies these markers only to fix invocations. The
/// existing fault-seams feature keeps this non-prompting hook out of releases.
#[cfg(feature = "fault-seams")]
fn run_with_conformance_presence(args: &[OsString]) -> Option<ExitCode> {
    if std::env::var_os("CORTEXKIT_DOCTOR_CONFORMANCE").as_deref()
        != Some(std::ffi::OsStr::new("1"))
        || std::env::var_os("CORTEXKIT_DOCTOR_TEST_PRESENCE").as_deref()
            != Some(std::ffi::OsStr::new("no_presence"))
    {
        return None;
    }
    let hooks = module::Hooks {
        presence: std::sync::Arc::new(|_, _| module::Outcome::NoPresence),
        ..module::Hooks::default()
    };
    Some(module::run_with(
        args,
        checks::check,
        fixes::preflight,
        fixes::apply,
        DOCTOR_MANIFEST,
        hooks,
    ))
}

fn finding_id(id: &str) -> FindingId {
    FindingId::new(id).expect("static doctor finding ids are valid")
}

fn evidence(name: &str, value: EvidenceValue) -> Option<Evidence> {
    Evidence::new(name, value).ok()
}

fn path_evidence(
    name: &str,
    path: &std::path::Path,
    category: cortexkit_doctor::PathCategory,
) -> Vec<Evidence> {
    evidence(
        name,
        EvidenceValue::Path {
            category,
            path: path.to_string_lossy().into_owned(),
        },
    )
    .into_iter()
    .collect()
}

fn no_fix_finding(id: &str, severity: Severity, summary: &str, evidence: Vec<Evidence>) -> Finding {
    Finding::new(
        finding_id(id),
        severity,
        summary,
        evidence,
        Fix::none(false),
    )
    .expect("static doctor finding is valid")
}

#[cfg(test)]
#[path = "doctor/tests.rs"]
mod tests;
