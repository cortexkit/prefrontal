use prefrontal_process::{ChildTree, Command, StopPolicy};
use std::io;
use std::path::Path;
use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

pub(super) fn command(root: &Path, script: &str, path: Option<&str>) -> io::Result<Command> {
    let mut command = crate::shell_command::sh("/bin/sh")?;
    command.current_dir(prefrontal_process::strip_windows_verbatim_prefix(root).as_ref());
    crate::shell_command::script(&mut command, "-c", script);
    if let Some(path) = path {
        command.env("PATH", path);
    }
    Ok(command)
}

pub(super) fn wait(
    mut child: ChildTree<Child>,
    deadline: Instant,
) -> io::Result<(ExitStatus, bool)> {
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok((status, false));
        }
        if Instant::now() >= deadline {
            let status = child.stop(StopPolicy::WORKTREE_PREPARE)?.ok_or_else(|| {
                io::Error::other("prepare command was stopped without an exit status")
            })?;
            return Ok((status, true));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_test_support::ScratchDir;

    // Unix reports group SIGKILL in the root shell's exit status.
    #[cfg(unix)]
    #[test]
    fn prepare_timeout_kills_and_reaps_the_shell() {
        use std::os::unix::process::ExitStatusExt;

        let scratch = ScratchDir::new("prepare-timeout");
        let child = command(scratch.path(), "sleep 30 & wait", None)
            .unwrap()
            .spawn_tree()
            .unwrap();
        let (status, timed_out) = wait(child, Instant::now() + Duration::from_millis(100)).unwrap();
        assert!(timed_out);
        assert_eq!(status.signal(), Some(libc::SIGKILL));
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepare_shell_refuses_a_path_without_git() {
        let scratch = ScratchDir::new("prepare-no-git");
        let error = crate::shell_command::windows_sh(prefrontal_process::git_shells_with_path(
            scratch.path().as_os_str(),
        ))
        .unwrap_err();
        assert!(error.to_string().contains("Git for Windows"), "{error}");
        assert!(error.to_string().contains("sh.exe"), "{error}");
    }

    #[cfg(windows)]
    #[test]
    fn windows_prepare_runs_git_sh_with_cwd_noglob_and_native_path_conversion() {
        let scratch = ScratchDir::new("prepare-git-sh");
        let root = scratch.path().join("checkout with spaces");
        std::fs::create_dir(&root).unwrap();
        let script = concat!(
            "case \" $MSYS \" in *' noglob '*) ;; *) exit 7;; esac; ",
            "cygpath -w \"$PWD\" > cwd && ",
            "printf 'hello\\n' | (read -r word; printf '%s' \"$word\") > pipeline && ",
            "printf '%s' 'a \"quote\" and \\slash' > quoted && ",
            "cygpath -w /x > expected && ",
            "MSYS2_ARG_CONV_EXCL=/C \"$PREFRONTAL_TEST_COMSPEC\" /C echo /x > native && exit 42"
        );
        let mut shell = command(&root, script, None).unwrap();
        assert_eq!(
            Path::new(shell.get_program()).file_name().unwrap(),
            "sh.exe"
        );
        shell.env(
            "PREFRONTAL_TEST_COMSPEC",
            std::env::var_os("COMSPEC").unwrap(),
        );
        let child = shell.spawn_tree().unwrap();
        let (status, timed_out) = wait(child, Instant::now() + Duration::from_secs(10)).unwrap();
        assert!(!timed_out);
        assert_eq!(status.code(), Some(42));
        let read = |name| std::fs::read_to_string(root.join(name)).unwrap();
        assert!(prefrontal_process::paths_equal(
            Path::new(read("cwd").trim()),
            &root
        ));
        assert_eq!(read("pipeline"), "hello");
        assert_eq!(read("quoted"), "a \"quote\" and \\slash");
        let native = read("native");
        assert_ne!(native.trim().trim_matches('"'), "/x");
        assert!(
            prefrontal_process::paths_equal(
                Path::new(native.trim().trim_matches('"')),
                Path::new(read("expected").trim())
            ),
            "native path: {native:?}"
        );
    }
}
