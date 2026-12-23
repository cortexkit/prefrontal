//! The legacy internal shell provider is bounded even when a consumer drops its route.

use crate::bounded_process::run_bounded_capture_checked;
use prefrontal_process::Command;
use serde::Serialize;
use serde_json::Value;
use std::path::Path;
use std::time::{Duration, Instant};

// Two minutes covers ordinary checkout commands without tying up core's blocking
// pool for a whole worker run. Builds can opt into at most thirty minutes, matching
// the worker wait budget; neither zero nor a larger value is an unbounded escape.
pub const DEFAULT_TIMEOUT_MS: u64 = 120_000;
pub const MAX_TIMEOUT_MS: u64 = 1_800_000;
// Keep enough build diagnostics to be useful, but bound raw output per call even
// for a command that floods both pipes. UTF-8 replacement can expand text by 3x.
pub const OUTPUT_CAP_BYTES: usize = 256 * 1024;

pub fn timeout_ms(arguments: &serde_json::Map<String, Value>) -> Result<u64, String> {
    match arguments.get("timeout_ms") {
        None => Ok(DEFAULT_TIMEOUT_MS),
        Some(value) => value
            .as_u64()
            .filter(|ms| (1..=MAX_TIMEOUT_MS).contains(ms))
            .ok_or_else(|| {
                format!("bash timeout_ms must be an integer from 1 to {MAX_TIMEOUT_MS}")
            }),
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BashResult {
    pub output: String,
    pub exit_code: Option<i32>,
    pub success: bool,
    pub timed_out: bool,
    pub truncated: bool,
    pub timeout_ms: u64,
    pub output_cap_bytes: usize,
    pub observed_bytes: u64,
}

pub fn run(
    command: &str,
    workdir: &Path,
    timeout_ms: u64,
    deadline: Instant,
) -> Result<BashResult, String> {
    run_checked(command, workdir, timeout_ms, deadline, || true)
}

pub fn run_checked(
    command: &str,
    workdir: &Path,
    timeout_ms: u64,
    deadline: Instant,
    continue_work: impl FnMut() -> bool,
) -> Result<BashResult, String> {
    run_checked_with_shell(
        command,
        workdir,
        timeout_ms,
        deadline,
        continue_work,
        crate::shell_command::bash,
    )
}

fn run_checked_with_shell(
    command: &str,
    workdir: &Path,
    timeout_ms: u64,
    deadline: Instant,
    continue_work: impl FnMut() -> bool,
    shell: impl FnOnce() -> std::io::Result<Command>,
) -> Result<BashResult, String> {
    // Defend the Rust entry point as well as the wire decoder: all callers have
    // the same finite maximum, including any future non-ToolProvider caller.
    if !(1..=MAX_TIMEOUT_MS).contains(&timeout_ms) {
        return Err(format!(
            "bash timeout_ms must be an integer from 1 to {MAX_TIMEOUT_MS}"
        ));
    }
    let deadline = deadline.min(Instant::now() + Duration::from_millis(timeout_ms));
    let mut bash = shell().map_err(|error| error.to_string())?;
    // The internal provider also serves embedded Broca workers, without a
    // separate harness process from which to inherit installer skip switches.
    bash.envs(ck_prefrontal_harness::executor::HOOK_INSTALLER_ENV);
    // Agent commands must not inherit core's daemon launch nonce and impersonate it.
    for var in ck_prefrontal_harness::executor::DAEMON_CREDENTIAL_ENV {
        bash.env_remove(var);
    }
    crate::shell_command::script(&mut bash, "-lc", command)
        .current_dir(prefrontal_process::strip_windows_verbatim_prefix(workdir).as_ref());
    let captured = run_bounded_capture_checked(bash, deadline, OUTPUT_CAP_BYTES, continue_work)?;
    Ok(BashResult {
        output: String::from_utf8_lossy(&captured.output).into_owned(),
        exit_code: captured.exit_code,
        success: captured.success,
        timed_out: captured.timed_out,
        truncated: captured.truncated,
        timeout_ms,
        output_cap_bytes: OUTPUT_CAP_BYTES,
        observed_bytes: captured.observed_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bounded_process::OUTPUT_TRUNCATION_MARKER;
    use serde_json::json;

    #[cfg(windows)]
    #[test]
    fn windows_bash_receives_a_quoted_case_script_unchanged() {
        let scratch = prefrontal_test_support::ScratchDir::new("module-bash-quoting");
        let result = run(
            r#"case '$cash\path' in '$cash\path') printf '%s' 'a "quote", $cash\path';; *) exit 8;; esac"#,
            scratch.path(),
            10_000,
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap();
        assert!(result.success, "{result:?}");
        assert_eq!(result.output, r#"a "quote", $cash\path"#);
    }

    #[test]
    fn embedded_worker_shell_environment_disables_hook_installers() {
        let result = run(
            "printf '%s/%s' \"$LEFTHOOK\" \"$HUSKY\"",
            Path::new("."),
            10_000,
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap();
        assert!(result.success, "{result:?}");
        assert_eq!(result.output, "0/0");
    }

    #[test]
    fn timeout_default_and_explicit_build_override_are_bounded() {
        assert_eq!(timeout_ms(json!({}).as_object().unwrap()).unwrap(), 120_000);
        assert_eq!(
            timeout_ms(json!({"timeout_ms": 1_800_000}).as_object().unwrap()).unwrap(),
            1_800_000
        );
        for value in [
            json!(0),
            json!(1_800_001),
            json!(-1),
            json!(1.5),
            json!("1000"),
            Value::Null,
        ] {
            assert!(timeout_ms(json!({"timeout_ms": value}).as_object().unwrap()).is_err());
        }
    }

    #[test]
    fn normal_stdout_stderr_and_nonzero_exit_are_unchanged() {
        let result = run(
            "printf hello; printf error >&2; exit 7",
            Path::new("."),
            10_000,
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap();
        assert_eq!(result.output, "helloerror");
        assert_eq!(result.exit_code, Some(7));
        assert!(!result.success);
        assert!(!result.timed_out);
        assert!(!result.truncated);
        let result = run(
            "printf ok",
            Path::new("."),
            10_000,
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap();
        assert_eq!(result.output, "ok");
        assert!(result.success);
        assert_eq!(result.exit_code, Some(0));
    }

    #[test]
    fn excess_output_keeps_head_and_tail_with_the_named_marker() {
        let result = run("printf START; i=0; while [ $i -lt 20000 ]; do printf abcdefgh; printf ijklmnop >&2; i=$((i+1)); done; printf END >&2", Path::new("."), 10_000, Instant::now() + Duration::from_secs(10)).unwrap();
        assert!(result.success, "{result:?}");
        assert!(!result.timed_out);
        assert!(result.truncated);
        assert_eq!(result.observed_bytes, 320_008);
        assert_eq!(result.output.len(), OUTPUT_CAP_BYTES);
        assert!(result.output.starts_with("STARTabcdefgh"));
        assert!(result.output.ends_with("ijklmnopEND"));
        assert_eq!(result.output.matches(OUTPUT_TRUNCATION_MARKER).count(), 1);
    }

    #[cfg(unix)] // Used by the Unix SIGTERM-ignoring fixture below.
    fn alive(pid: u32) -> bool {
        if !prefrontal_process::process_is_alive(pid) {
            return false;
        }
        // Linux container init may leave killed orphans as zombies. A zombie
        // cannot run or hold pipes and is not a surviving command.
        #[cfg(target_os = "linux")]
        if std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|stat| {
                stat.rsplit_once(')')
                    .map(|(_, state)| state.trim_start().starts_with('Z'))
            })
            == Some(true)
        {
            return false;
        }
        true
    }

    #[cfg(unix)] // The fixture ignores Unix SIGTERM and checks group stop.
    #[test]
    fn timeout_kills_shell_and_sigterm_ignoring_child() {
        let marker = prefrontal_test_support::scratch_root().join(format!(
            "bash-timeout-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let shell_marker = marker.with_extension("shell");
        let command = format!("trap '' TERM; printf ready; sh -c 'trap \"\" TERM; echo $$ > \"{}\"; exec sleep 30' & echo $$ > \"{}\"; wait", marker.display(), shell_marker.display());
        let started = Instant::now();
        let result = run(
            &command,
            Path::new("."),
            1000,
            started + Duration::from_secs(1),
        )
        .unwrap();
        assert!(result.timed_out);
        assert!(!result.success);
        assert_eq!(
            result.output, "ready",
            "timeout retains output produced before expiry"
        );
        assert!(started.elapsed() < Duration::from_secs(3));
        let shell: u32 = std::fs::read_to_string(&shell_marker)
            .expect("shell started")
            .trim()
            .parse()
            .unwrap();
        let child: u32 = std::fs::read_to_string(&marker)
            .expect("child started")
            .trim()
            .parse()
            .unwrap();
        let gone_by = Instant::now() + Duration::from_secs(2);
        while (alive(shell) || alive(child)) && Instant::now() < gone_by {
            std::thread::sleep(Duration::from_millis(10));
        }
        let survivors = (alive(shell), alive(child));
        // Clean up even when the kill is deliberately removed in a regression
        // proof, so a failing test never leaves its sleeping process tree behind.
        unsafe {
            libc::kill(-(shell as libc::pid_t), libc::SIGKILL);
            libc::kill(child as libc::pid_t, libc::SIGKILL);
            libc::waitpid(shell as libc::pid_t, std::ptr::null_mut(), 0);
        }
        let _ = std::fs::remove_file(marker);
        let _ = std::fs::remove_file(shell_marker);
        assert_eq!(
            survivors,
            (false, false),
            "timeout must kill the shell and its SIGTERM-ignoring child"
        );
    }

    #[cfg(windows)]
    #[test]
    fn git_bash_runs_in_the_workdir_and_runs_pipes_and_and_lists() {
        let scratch = prefrontal_test_support::ScratchDir::new("bash workdir");
        let result = run(
            "printf '%s\\n' \"$(cygpath -am \"$PWD\")\" && printf pipe | tr a-z A-Z && exit 7",
            scratch.path(),
            10_000,
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap();
        let (pwd, output) = result.output.split_once('\n').unwrap();
        assert!(prefrontal_process::paths_equal(
            Path::new(pwd.trim_end_matches('\r')),
            scratch.path(),
        ));
        assert_eq!(output, "PIPE");
        assert_eq!(result.exit_code, Some(7));
        assert!(!result.timed_out);
    }

    #[cfg(windows)]
    #[test]
    fn refuses_without_git_on_path() {
        let scratch = prefrontal_test_support::ScratchDir::new("no-git-on-path");
        let path = std::env::join_paths([scratch.path()]).unwrap();
        let error = run_checked_with_shell(
            "exit 0",
            scratch.path(),
            10_000,
            Instant::now() + Duration::from_secs(10),
            || true,
            || crate::shell_command::windows_bash(prefrontal_process::git_shells_with_path(&path)),
        )
        .unwrap_err();
        assert!(error.contains("Git for Windows"), "{error}");
        assert!(error.contains("bin\\bash.exe"), "{error}");
        assert!(error.contains("PATH"), "{error}");
    }
}
