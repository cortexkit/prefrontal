//! Finds the processes whose working directory lies inside a worker checkout.

use std::path::{Path, PathBuf};

#[cfg(target_os = "macos")]
pub const PS: &str = "/bin/ps";

#[cfg(target_os = "linux")]
pub const PS: &str = "ps";

/// Without `a`, `ps` leaves out the processes of other people on this computer, whose
/// command lines are none of our business.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub const OWN_PROCESSES: &str = "-xo";

/// Most bytes of `ps` output read; far more than any process table.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub const PS_OUTPUT_CAP: usize = 16 * 1024 * 1024;

#[cfg(any(target_os = "linux", target_os = "macos", test))]
pub fn complete_ps_output(
    output: crate::bounded_process::BoundedOutput,
) -> Result<Vec<u8>, crate::bounded_process::BoundedOutput> {
    match output {
        crate::bounded_process::BoundedOutput::Exited {
            success: true,
            stdout,
            truncated: false,
        } => Ok(stdout),
        other => Err(other),
    }
}

/// One row of `ps -xo pid=,ppid=,pcpu=,etime=,command=`.
#[derive(Debug, Clone, PartialEq)]
pub struct ProcessRow {
    pub pid: u32,
    pub ppid: u32,
    pub cpu_percent: f64,
    pub elapsed_ms: i64,
    pub command: String,
}

pub fn parse_ps(text: &str) -> Vec<ProcessRow> {
    text.lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let pid = fields.next()?.parse().ok()?;
            let ppid = fields.next()?.parse().ok()?;
            let cpu_percent = fields.next()?.replace(',', ".").parse().ok()?;
            let elapsed_ms = parse_etime(fields.next()?)?;
            let command = fields.collect::<Vec<_>>().join(" ");
            Some(ProcessRow {
                pid,
                ppid,
                cpu_percent,
                elapsed_ms,
                command,
            })
        })
        .collect()
}

/// `ps` elapsed time: `[[dd-]hh:]mm:ss`.
pub fn parse_etime(text: &str) -> Option<i64> {
    let (days, clock) = match text.split_once('-') {
        Some((days, clock)) => (days.parse::<i64>().ok()?, clock),
        None => (0, text),
    };
    let fields = clock
        .split(':')
        .map(|field| field.parse::<i64>().ok())
        .collect::<Option<Vec<_>>>()?;
    let (hours, minutes, seconds) = match fields.as_slice() {
        [minutes, seconds] => (0, *minutes, *seconds),
        [hours, minutes, seconds] => (*hours, *minutes, *seconds),
        _ => return None,
    };
    Some((((days * 24 + hours) * 60 + minutes) * 60 + seconds) * 1000)
}

/// Longest the watchdog waits for one process probe.
pub const PROCESS_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Reclaim must account for heads verifying a finished worker's checkout, not just for worker
/// sessions. Sample the whole process table and reuse the watchdog's native cwd query.
/// Test builds answer the cleanup guard through its path-scoped seam instead of this probe.
#[cfg_attr(test, allow(dead_code))]
pub fn live_process_in_worktree(worktree: &Path) -> Result<Option<u32>, String> {
    live_checkout_process(worktree, false)
}

pub fn checkout_process_commands(worktree: &Path) -> Result<Vec<(u32, String)>, String> {
    #[cfg(windows)]
    let mut commands = programs_in_checkout(worktree)?;
    #[cfg(not(windows))]
    let mut commands = {
        let deadline = std::time::Instant::now() + PROCESS_PROBE_TIMEOUT;
        let rows = list_process_rows(deadline)?;
        let holders = worktree_processes(worktree, &rows, deadline)?;
        rows.into_iter()
            .filter(|row| holders.contains(&row.pid))
            .map(|row| {
                // Use the executable name rather than forwarding command-line arguments,
                // which can contain credentials or other private input.
                (
                    row.pid,
                    row.command
                        .split_whitespace()
                        .next()
                        .unwrap_or("unknown")
                        .to_owned(),
                )
            })
            .collect::<Vec<_>>()
    };
    commands.sort_unstable_by_key(|(pid, _)| *pid);
    Ok(commands)
}

/// Find Cargo or compiler processes with a working directory under the checkout.
/// Copying build artifacts must exclude those writers, not idle shells or
/// editors that the general checkout-cleanup process probe also detects.
pub fn live_cargo_in_checkout(worktree: &Path) -> Result<Option<u32>, String> {
    live_checkout_process(worktree, true)
}

#[cfg(windows)]
fn live_checkout_process(worktree: &Path, cargo_only: bool) -> Result<Option<u32>, String> {
    Ok(programs_in_checkout(worktree)?
        .into_iter()
        .filter(|(_, program)| {
            let name = Path::new(program).file_stem().unwrap_or_default();
            !cargo_only
                || ["cargo", "rustc", "rustdoc"]
                    .iter()
                    .any(|tool| name.eq_ignore_ascii_case(tool))
        })
        .map(|(pid, _)| pid)
        .min())
}

/// The PID and name of every program with a working folder inside the checkout.
#[cfg(windows)]
fn programs_in_checkout(worktree: &Path) -> Result<Vec<(u32, String)>, String> {
    let root = worktree
        .canonicalize()
        .unwrap_or_else(|_| worktree.to_path_buf());
    Ok(working_folders()?
        .into_iter()
        .filter(|found| prefrontal_process::path_starts_with(&found.folder, &root))
        .map(|found| (found.pid, found.program))
        .collect())
}

#[cfg(windows)]
fn working_folders() -> Result<Vec<prefrontal_process::WorkingFolder>, String> {
    prefrontal_process::windows_working_folders(std::time::Instant::now() + PROCESS_PROBE_TIMEOUT)
        .map_err(|error| error.to_string())
}

#[cfg(not(windows))]
fn live_checkout_process(worktree: &Path, cargo_only: bool) -> Result<Option<u32>, String> {
    let deadline = std::time::Instant::now() + PROCESS_PROBE_TIMEOUT;
    let mut rows = list_process_rows(deadline)?;
    if cargo_only {
        rows.retain(|row| {
            row.command
                .split_whitespace()
                .next()
                .is_some_and(|program| {
                    matches!(
                        Path::new(program)
                            .file_name()
                            .and_then(|name| name.to_str()),
                        Some("cargo" | "rustc" | "rustdoc")
                    )
                })
        });
    }
    Ok(worktree_processes(worktree, &rows, deadline)?
        .into_iter()
        .min())
}

/// All of this user's processes, listed once by a bounded `ps`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn list_process_rows(deadline: std::time::Instant) -> Result<Vec<ProcessRow>, String> {
    use crate::bounded_process::{run_bounded, unreaped_children, BoundedOutput};
    if unreaped_children() > 0 {
        return Err("an earlier process probe has not exited".into());
    }
    let mut ps = prefrontal_process::Command::new(PS);
    ps.args([OWN_PROCESSES, "pid=,ppid=,pcpu=,etime=,command="]);
    let listing = match complete_ps_output(run_bounded(ps, deadline, PS_OUTPUT_CAP)) {
        Ok(stdout) => stdout,
        Err(BoundedOutput::TimedOut) => return Err("process listing timed out".into()),
        Err(BoundedOutput::Exited {
            truncated: true, ..
        }) => return Err("process listing exceeded output cap".into()),
        Err(BoundedOutput::Exited { .. }) => return Err("process listing failed".into()),
        Err(BoundedOutput::Failed(error)) => {
            return Err(format!("process listing failed: {error}"))
        }
    };
    let rows = parse_ps(&String::from_utf8_lossy(&listing));
    if rows.is_empty() {
        return Err("process listing was empty".into());
    }
    Ok(rows)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub const PROCESS_CWD_UNSUPPORTED: &str = "process cwd probe unsupported on this platform";

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn list_process_rows(_deadline: std::time::Instant) -> Result<Vec<ProcessRow>, String> {
    Err(PROCESS_CWD_UNSUPPORTED.into())
}

/// Every process's pid and working directory, from one process listing. A cleanup pass that
/// checks many checkouts samples this once and matches each checkout against it, instead of
/// listing the whole process table once per checkout. Processes that exit or deny access between
/// the listing and the cwd query are left out. In test builds the cleanup guard in
/// `worktree::activity` answers from per-path simulations (`cwd_probe`) instead, so this
/// function is unused there.
#[cfg_attr(test, allow(dead_code))]
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn process_cwd_snapshot() -> Result<Vec<(u32, PathBuf)>, String> {
    let deadline = std::time::Instant::now() + PROCESS_PROBE_TIMEOUT;
    let rows = list_process_rows(deadline)?;
    let mut cwds = Vec::with_capacity(rows.len());
    for row in &rows {
        if std::time::Instant::now() >= deadline {
            return Err("process cwd probe timed out".into());
        }
        #[cfg(target_os = "linux")]
        let cwd = std::fs::read_link(format!("/proc/{}/cwd", row.pid)).ok();
        #[cfg(target_os = "macos")]
        let cwd = super::native_process::cwd(row.pid);
        if let Some(cwd) = cwd {
            cwds.push((row.pid, cwd));
        }
    }
    Ok(cwds)
}

#[cfg(windows)]
pub fn process_cwd_snapshot() -> Result<Vec<(u32, PathBuf)>, String> {
    Ok(working_folders()?
        .into_iter()
        .map(|found| (found.pid, found.folder))
        .collect())
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub fn process_cwd_snapshot() -> Result<Vec<(u32, PathBuf)>, String> {
    Err(PROCESS_CWD_UNSUPPORTED.into())
}

/// Read cwd records directly from the kernel, without launching a whole-machine lsof. Path component
/// matching rejects sibling worktrees with a shared prefix. Canonicalization handles /private
/// aliases on macOS, where lsof may spell the scratch root differently from the task row.
#[cfg(not(windows))]
pub fn worktree_processes(
    worktree: &Path,
    rows: &[ProcessRow],
    deadline: std::time::Instant,
) -> Result<std::collections::HashSet<u32>, String> {
    let root = worktree
        .canonicalize()
        .unwrap_or_else(|_| worktree.to_path_buf());
    #[cfg(target_os = "linux")]
    {
        let mut pids = std::collections::HashSet::new();
        for row in rows {
            if std::time::Instant::now() >= deadline {
                return Err("process cwd probe timed out".into());
            }
            if std::fs::read_link(format!("/proc/{}/cwd", row.pid))
                .is_ok_and(|cwd| cwd.starts_with(&root))
            {
                pids.insert(row.pid);
            }
        }
        Ok(pids)
    }
    #[cfg(target_os = "macos")]
    {
        let mut pids = std::collections::HashSet::new();
        for row in rows {
            if std::time::Instant::now() >= deadline {
                return Err("process cwd probe timed out".into());
            }
            if super::native_process::cwd(row.pid).is_some_and(|cwd| cwd.starts_with(&root)) {
                pids.insert(row.pid);
            }
        }
        Ok(pids)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (root, rows, deadline);
        Err(PROCESS_CWD_UNSUPPORTED.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn only_this_users_processes_are_listed() {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let rows = list_process_rows(deadline).unwrap();
        assert!(rows.iter().any(|row| row.pid == std::process::id()));
        let me = unsafe { libc::geteuid() };
        // Every process of a container can belong to this user, the first one too, so
        // the kernel says whose each one is.
        #[cfg(target_os = "linux")]
        for row in &rows {
            let Ok(status) = std::fs::read_to_string(format!("/proc/{}/status", row.pid)) else {
                continue; // It ended meanwhile.
            };
            let uids = status.lines().find_map(|line| line.strip_prefix("Uid:"));
            let effective = uids.and_then(|uids| uids.split_whitespace().nth(1));
            assert_eq!(effective, Some(me.to_string().as_str()), "{}", row.pid);
        }
        #[cfg(target_os = "macos")]
        assert!(
            me == 0 || rows.iter().all(|row| row.pid != 1),
            "launchd is root's"
        );
    }

    #[test]
    fn truncated_process_listing_is_unavailable() {
        let output = crate::bounded_process::BoundedOutput::Exited {
            success: true,
            stdout: b"partial process table".to_vec(),
            truncated: true,
        };

        assert_eq!(
            complete_ps_output(output),
            Err(crate::bounded_process::BoundedOutput::Exited {
                success: true,
                stdout: b"partial process table".to_vec(),
                truncated: true,
            })
        );
    }

    #[test]
    fn ps_rows_and_elapsed_times_parse() {
        assert_eq!(parse_etime("05:07"), Some((5 * 60 + 7) * 1000));
        assert_eq!(parse_etime("01:11:00"), Some(71 * 60 * 1000));
        assert_eq!(parse_etime("2-00:00:01"), Some((48 * 3600 + 1) * 1000));
        assert_eq!(parse_etime("x"), None);
        let rows = parse_ps("  10     1  0.0 01:11:00 /bin/zsh -c bun test -t provider-proven\n  11    10 95.3 01:10:59 bun test -t provider-proven\n");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].pid, 11);
        assert_eq!(rows[1].ppid, 10);
        assert!((rows[1].cpu_percent - 95.3).abs() < 1e-9);
        assert_eq!(rows[0].command, "/bin/zsh -c bun test -t provider-proven");
    }
}
