//! OS crash evidence and durable parent-review holds for interrupted workers.

use std::time::{SystemTime, UNIX_EPOCH};

pub use crate::host_boot::boot_at;

// Keep the persisted key readable for existing crash holds. Fleet resume-cap holds
// also use it, with their own notice kind and message rather than a crash claim.
pub const HOLD_KEY: &str = "hostCrashHold";
pub const WINDOW_MS: i64 = 60_000;

pub fn is_parked(task: &prefrontal_core::manager::task_record::ManagerTaskRecord) -> bool {
    if task.task_state.as_deref() != Some("detached_running") {
        return false;
    }
    let progress: serde_json::Value = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    progress[HOLD_KEY]["runStartedAt"].as_i64()
        == Some(task.started_at.unwrap_or(task.time_created))
}

pub fn panic_after(directory: &std::path::Path, started: i64, now: i64) -> Option<i64> {
    std::fs::read_dir(directory)
        .ok()?
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().to_ascii_lowercase();
            if !name.ends_with(".panic") && !(name.contains("panic") && name.ends_with(".ips")) {
                return None;
            }
            let at = entry
                .metadata()
                .ok()?
                .modified()
                .ok()?
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_millis() as i64;
            (at > started && at <= now).then_some(at)
        })
        .max()
}

pub fn os_evidence(started: i64, now: i64) -> Option<(i64, String)> {
    if let Some(at) = boot_at().filter(|at| *at > started && *at <= now) {
        return Some((at, "the host booted after the worker run started".into()));
    }
    if cfg!(target_os = "macos") {
        if let Some(at) = panic_after(
            std::path::Path::new("/Library/Logs/DiagnosticReports"),
            started,
            now,
        ) {
            return Some((
                at,
                "a macOS panic report is newer than the worker run".into(),
            ));
        }
    }
    None
}

pub fn notice(at: i64) -> String {
    let seconds = SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(at.max(0) as u64);
    let at = chrono::DateTime::<chrono::Utc>::from(seconds).to_rfc3339();
    format!("interrupted by host crash at {at}; check before resuming: the preserved work may contain the cause. Core parked the worker without spending its interruption budget. Resume only with an explicit head prompt or run.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn panic_evidence_uses_only_reports_newer_than_the_run() {
        let root = prefrontal_test_support::scratch_root()
            .join(format!("host-panic-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let panic = root.join("Kernel.panic");
        std::fs::write(&panic, "panic report").unwrap();
        std::fs::write(root.join("ordinary.ips"), "not a panic").unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        assert!(panic_after(&root, now - 10_000, now + 1000).is_some());
        assert_eq!(panic_after(&root, now + 1000, now + 2000), None);
        std::fs::remove_dir_all(root).unwrap();
    }
}
