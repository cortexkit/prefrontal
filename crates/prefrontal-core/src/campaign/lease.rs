//! Local core process identities used by campaign lease recovery.

/// Read a kernel start-time identity without spawning a process. Failure means
/// unknown, not dead. The format tag prevents comparison with older ps timestamps.
pub fn process_start(pid: u32) -> Option<String> {
    if pid == 0 {
        return None;
    }
    #[cfg(not(windows))]
    let pid = i32::try_from(pid).ok()?;
    platform_process_start(pid)
}

#[cfg(target_os = "macos")]
fn platform_process_start(pid: i32) -> Option<String> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as i32;
    // SAFETY: the buffer is writable for exactly the size passed to proc_pidinfo.
    let read = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if read != size {
        return None;
    }
    // SAFETY: proc_pidinfo returned a complete initialized proc_bsdinfo.
    let info = unsafe { info.assume_init() };
    Some(format!(
        "macos-v1-{}-{}",
        info.pbi_start_tvsec, info.pbi_start_tvusec
    ))
}

#[cfg(target_os = "linux")]
fn platform_process_start(pid: i32) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name can contain spaces and parentheses. Field 3 starts after
    // the final closing parenthesis; starttime is field 22.
    let fields = stat.rsplit_once(')')?.1;
    let ticks = fields.split_whitespace().nth(19)?.parse::<u64>().ok()?;
    Some(format!("linux-v1-{ticks}"))
}

#[cfg(windows)]
fn platform_process_start(pid: u32) -> Option<String> {
    let creation = prefrontal_process::windows_process_start_time(pid).ok()?;
    Some(format!("windows-v1-{creation}"))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn platform_process_start(_pid: i32) -> Option<String> {
    None
}

pub fn core_lease_owner() -> String {
    static OWNER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    OWNER
        .get_or_init(|| {
            let pid = std::process::id();
            format!(
                "{}:{pid}:{}",
                crate::MODULE_ID,
                process_start(pid).unwrap_or_else(|| "unknown".into())
            )
        })
        .clone()
}

/// Unknown owners and failed probes remain protected. Legacy PID-only or ps
/// timestamp owners can be recovered only when the PID is absent.
pub fn core_lease_owner_is_dead(owner: &str) -> bool {
    #[cfg(all(test, unix))]
    use unix_kill_probe::{libc, std};

    let Some((module, identity)) = owner.split_once(':') else {
        return false;
    };
    if !crate::is_self(module) {
        return false;
    }
    let (pid, recorded_start) = identity
        .split_once(':')
        .map_or((identity, None), |(pid, start)| (pid, Some(start)));
    let Ok(owner_pid) = pid.parse::<u32>() else {
        return false;
    };
    if owner_pid == 0 {
        return false;
    }
    #[cfg(unix)]
    let Ok(pid) = i32::try_from(owner_pid) else {
        return false;
    };
    #[cfg(unix)]
    {
        // SAFETY: signal zero only checks existence/permission; it sends no signal.
        if unsafe { libc::kill(pid, 0) } != 0 {
            return std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
        }
    }
    #[cfg(windows)]
    if !prefrontal_process::process_is_alive(owner_pid) {
        return true;
    }
    let Some(recorded) = recorded_start else {
        return false;
    };
    let Some(current) = process_start(owner_pid) else {
        return false;
    };
    // Different timestamp encodings are not evidence of PID reuse. In particular,
    // a live owner written by an older binary must remain protected after upgrade.
    let compatible = (recorded.starts_with("macos-v1-") && current.starts_with("macos-v1-"))
        || (recorded.starts_with("linux-v1-") && current.starts_with("linux-v1-"))
        || (recorded.starts_with("windows-v1-") && current.starts_with("windows-v1-"));
    compatible && current != recorded
}

#[cfg(all(test, unix))]
mod unix_kill_probe {
    use ::std::cell::Cell;

    // Simulate EPERM and other errnos that a test cannot reliably produce
    // without privileges. Uninjected probes use the real syscall and errno.
    thread_local! {
        static OUTCOME: Cell<Option<Result<(), i32>>> = const { Cell::new(None) };
    }

    pub(super) fn owner_is_dead(owner: &str, outcome: Result<(), i32>) -> bool {
        OUTCOME.set(Some(outcome));
        let dead = super::core_lease_owner_is_dead(owner);
        OUTCOME.set(None);
        dead
    }

    pub(super) mod libc {
        pub use ::libc::ESRCH;

        pub unsafe fn kill(pid: i32, signal: i32) -> i32 {
            match super::OUTCOME.get() {
                Some(Ok(())) => 0,
                Some(Err(_)) => -1,
                // SAFETY: the caller must meet the real syscall's requirements.
                None => unsafe { ::libc::kill(pid, signal) },
            }
        }
    }

    pub(super) mod std {
        pub mod io {
            pub struct Error;

            impl Error {
                pub fn last_os_error() -> ::std::io::Error {
                    match super::super::OUTCOME.get() {
                        Some(Err(errno)) => ::std::io::Error::from_raw_os_error(errno),
                        _ => ::std::io::Error::last_os_error(),
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_pid_with_matching_start_is_protected() {
        assert!(process_start(std::process::id()).is_some());
        assert!(!core_lease_owner_is_dead(&core_lease_owner()));
    }

    #[test]
    fn unknown_and_legacy_owners_are_protected() {
        for owner in [
            "other:123",
            "prefrontal-core:0",
            "prefrontal-core:-1",
            "prefrontal-core:invalid",
            &format!("prefrontal-core:{}", std::process::id()),
            &format!("prefrontal-core:{}:old-ps-timestamp", std::process::id()),
            &format!("prefrontal-core:{}:unknown", std::process::id()),
        ] {
            assert!(!core_lease_owner_is_dead(owner), "{owner}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_kill_outcomes_preserve_lease_recovery_rules() {
        let matching = core_lease_owner();
        let reused = format!("{matching}-reused");
        let legacy = format!("{}:{}", crate::MODULE_ID, std::process::id());
        for (outcome, expected) in [
            (Ok(()), [false, true, false]),
            (Err(libc::ESRCH), [true, true, true]),
            (Err(libc::EPERM), [false, false, false]),
            (Err(libc::EINVAL), [false, false, false]),
        ] {
            for (owner, dead) in [&matching, &reused, &legacy].into_iter().zip(expected) {
                assert_eq!(
                    unix_kill_probe::owner_is_dead(owner, outcome),
                    dead,
                    "kill outcome {outcome:?} for owner {owner}"
                );
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_start_identity_detects_pid_reuse() {
        let pid = std::process::id();
        let creation = prefrontal_process::windows_process_start_time(pid).unwrap();
        assert_eq!(process_start(pid), Some(format!("windows-v1-{creation}")));
        let owner = format!("{}:{pid}:windows-v1-{}", crate::MODULE_ID, creation - 1);
        assert!(core_lease_owner_is_dead(&owner));
    }

    #[cfg(windows)]
    #[test]
    fn windows_lease_with_exited_owner_is_recoverable() {
        use std::process::{Command, Stdio};
        use std::time::{Duration, Instant};

        // Any short-lived process will do; cmd.exe is always present on Windows.
        let mut child = Command::new("cmd")
            .args(["/C", "exit", "0"])
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let owner = format!("{}:{}", crate::MODULE_ID, child.id());
        assert!(child.wait().unwrap().success());
        // Closing the child handle releases the exited process's PID.
        drop(child);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !core_lease_owner_is_dead(&owner) {
            assert!(Instant::now() < deadline, "lease stayed held by {owner}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}
