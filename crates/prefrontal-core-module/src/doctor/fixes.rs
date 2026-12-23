use std::{fs, path::Path};

use cortexkit_doctor::module::{FixOutcome, FixRefusal, PreflightError};
use fs2::FileExt;

use super::*;

pub(super) fn preflight(finding: &Finding) -> Result<(), PreflightError> {
    if finding.id().as_str() != BOOT_TRIPPED {
        return Err(PreflightError::Failed);
    }
    let paths = DoctorPaths::resolved();
    probe_store_lease(&paths.store).map_err(|error| match error {
        LeaseProbe::Running => PreflightError::ModuleRunning,
        LeaseProbe::Failed => PreflightError::Failed,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LeaseProbe {
    Running,
    Failed,
}

/// Probe the same advisory lock as the store lease without incrementing its
/// epoch. A successful `acquire_store_lease` would write on every preflight,
/// including a fix that confirmation later refuses.
pub(super) fn probe_store_lease(store: &Path) -> Result<(), LeaseProbe> {
    let directory = store.parent().unwrap_or_else(|| Path::new("."));
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(LeaseProbe::Failed),
    };
    for entry in entries {
        let entry = entry.map_err(|_| LeaseProbe::Failed)?;
        let path = entry.path();
        if path.extension().and_then(|extension| extension.to_str()) != Some("lease") {
            continue;
        }
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|_| LeaseProbe::Failed)?;
        match file.try_lock_exclusive() {
            Ok(()) => file.unlock().map_err(|_| LeaseProbe::Failed)?,
            // Windows reports ERROR_LOCK_VIOLATION, not WouldBlock. Compare
            // the platform lock error without misclassifying other I/O failures.
            Err(error)
                if error.raw_os_error().is_some_and(|code| {
                    Some(code) == fs2::lock_contended_error().raw_os_error()
                }) =>
            {
                return Err(LeaseProbe::Running)
            }
            Err(_) => return Err(LeaseProbe::Failed),
        }
    }
    Ok(())
}

pub(super) fn apply(finding: Finding) -> FixOutcome {
    apply_at(&DoctorPaths::resolved(), finding)
}

pub(super) fn apply_at(paths: &DoctorPaths, finding: Finding) -> FixOutcome {
    if finding.id().as_str() != BOOT_TRIPPED {
        return FixOutcome::refused(FixRefusal::PlanChanged);
    }
    let descriptor = prefrontal_core_store::production_descriptor(paths.store.to_string_lossy());
    let _lease = match cortexkit_store::acquire_store_lease(&descriptor) {
        Ok(lease) => lease,
        Err(cortexkit_store::StoreError::Lease(_)) => {
            return FixOutcome::refused(FixRefusal::ModuleRunning)
        }
        Err(_) => {
            return FixOutcome::failed("lease_unavailable", Vec::new())
                .expect("the static fix failure is valid")
        }
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64);
    if boot_breaker::inspect(&paths.boot_strikes, now).is_none() {
        return FixOutcome::refused(FixRefusal::PlanChanged);
    }
    match boot_breaker::clear(&paths.boot_strikes) {
        Ok(()) => FixOutcome::fixed(path_evidence(
            "boot_strikes_path",
            &paths.boot_strikes,
            cortexkit_doctor::PathCategory::Data,
        ))
        .expect("the boot-strikes fix result is valid"),
        Err(_) => FixOutcome::failed(
            "clear_failed",
            path_evidence(
                "boot_strikes_path",
                &paths.boot_strikes,
                cortexkit_doctor::PathCategory::Data,
            ),
        )
        .expect("the static fix failure is valid"),
    }
}
