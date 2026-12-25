//! Harden Git commands used to check task instructions, read repository evidence,
//! and replay declared tests. Reject unapproved options and isolate inherited Git
//! configuration so evidence reads cannot select another repository or run helpers.

use prefrontal_process::Command;
use std::{ffi::OsStr, path::Path};

pub mod execution_root;
pub mod quoted_path;
pub mod work_list_git;
pub mod worker;

/// Refuse option-looking revision and path names supplied in task or tool inputs.
/// Check these names before building Git expressions such as `revision:path`;
/// once interpolated, a leading dash can be mistaken for a generated Git option.
pub fn positional(value: &str, kind: &str) -> Result<(), String> {
    crate::git_input::refuse_option(value, kind)
}

fn allowed_option(op: &str, arg: &str) -> bool {
    match op {
        "ls-files" => matches!(
            arg,
            "--cached" | "--others" | "--exclude-standard" | "--unmerged" | "-z"
        ),
        "rev-parse" => {
            matches!(
                arg,
                "--verify"
                    | "--end-of-options"
                    | "--symbolic-full-name"
                    | "--path-format=absolute"
                    | "--git-common-dir"
                    | "--show-toplevel"
            ) || arg
                .strip_prefix("--disambiguate=")
                .is_some_and(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_hexdigit()))
        }
        "ls-tree" => matches!(arg, "-r" | "-z" | "--full-tree" | "--name-only"),
        "cat-file" => matches!(arg, "-e" | "-t" | "-s" | "--batch-check=%(objecttype)"),
        "grep" => matches!(
            arg,
            "-F" | "-q"
                | "-l"
                | "-w"
                | "-a"
                | "-h"
                | "--no-textconv"
                | "--no-color"
                | "--no-line-number"
                | "--no-column"
        ),
        "for-each-ref" => matches!(arg, "--format=%(refname)" | "--format=%(upstream)"),
        "rev-list" => matches!(arg, "--count" | "--left-right" | "--max-count=1000"),
        "check-ref-format" => false,
        "show" | "log" | "diff" => {
            matches!(
                arg,
                "--no-ext-diff" | "--no-textconv" | "--no-color" | "--stat"
            ) || (op == "diff"
                && matches!(
                    arg,
                    "--name-only"
                        | "--name-status"
                        | "--cached"
                        | "-R"
                        | "--binary"
                        | "--full-index"
                        | "--raw"
                        | "-z"
                        | "--no-abbrev"
                        | "--no-renames"
                        | "-M"
                ))
                || (op == "log"
                    && (matches!(arg, "--no-walk=unsorted" | "--stdin")
                        || arg.starts_with("-S")
                        || arg.starts_with("--grep=")
                        || arg.strip_prefix('-').is_some_and(|v| {
                            !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit())
                        })))
        }
        "worktree" => matches!(arg, "--detach" | "--force"),
        "merge-base" => arg == "--is-ancestor",
        "reset" => arg == "--hard",
        "apply" => matches!(arg, "--check" | "--index"),
        "clean" => arg == "-fd",
        "init" | "commit" | "rm" => arg == "-q",
        "add" => arg == "-A",
        _ => false,
    }
}

fn validate_args<'a>(args: &[&'a str]) -> Result<&'a str, String> {
    let mut args = args.iter().copied().peekable();
    // Fixture commits need identity, but may never override the safety settings.
    while args.peek() == Some(&"-c") {
        args.next();
        let value = args.next().ok_or("missing Git config value")?;
        if !(value.starts_with("user.name=")
            || value.starts_with("user.email=")
            || value == "commit.gpgsign=false")
        {
            return Err(format!("Git config override refused: {value}"));
        }
    }
    let op = args.next().unwrap_or("");
    if !matches!(
        op,
        "" | "rev-parse"
            | "ls-files"
            | "ls-tree"
            | "cat-file"
            | "grep"
            | "for-each-ref"
            | "rev-list"
            | "check-ref-format"
            | "show"
            | "log"
            | "diff"
            | "worktree"
            | "merge-base"
            | "reset"
            | "apply"
            | "clean"
            | "init"
            | "add"
            | "commit"
            | "rm"
    ) {
        return Err(format!("Git operation refused: {op}"));
    }
    let mut options = true;
    while let Some(arg) = args.next() {
        if arg == "--" || (options && arg == "--end-of-options") {
            options = false;
        } else if options && op == "grep" && arg == "-f" {
            if args.next() != Some("-") {
                return Err("Git grep patterns must be supplied on stdin".into());
            }
        } else if options
            && ((op == "grep" && arg == "-e") || (op == "commit" && matches!(arg, "-m" | "-qm")))
        {
            // These switches consume a pattern or message, not another option.
            args.next()
                .ok_or_else(|| format!("missing Git value for {arg}"))?;
        } else if arg.starts_with('-') && (!options || !allowed_option(op, arg)) {
            return Err(format!("Git argument refused: {arg}"));
        }
    }
    Ok(op)
}

pub fn command(
    root: &Path,
    executable: &OsStr,
    bare: bool,
    args: &[&str],
) -> Result<Command, String> {
    if let Some(worker) = worker::lookup(root)? {
        return worker.evidence_command(root, executable, args);
    }
    let op = validate_args(args)?;
    let mut command = internal_command(root, executable);
    if bare {
        // The process already starts in the bare repository. On Windows, an
        // absolute --git-dir can hit Git's argument length check during setup.
        #[cfg(windows)]
        command.arg("--git-dir=.");
        #[cfg(not(windows))]
        command.arg(format!("--git-dir={}", root.display()));
    }
    append_evidence_args(&mut command, op, args);
    Ok(command)
}

fn append_evidence_args(command: &mut Command, op: &str, args: &[&str]) {
    // Never execute repository-configured diff or text-conversion programs while
    // collecting evidence. Keep this at the shared boundary, including snapshots.
    if matches!(op, "diff" | "show" | "log") {
        // Insert before caller arguments so the operation's option fence still wins.
        let prefix_len = args.iter().position(|arg| *arg == op).unwrap();
        let mut safe_args = args[..=prefix_len].to_vec();
        safe_args.extend(["--no-ext-diff", "--no-textconv", "--no-color"]);
        safe_args.extend_from_slice(&args[prefix_len + 1..]);
        command.args(safe_args);
    } else if op == "commit" {
        let prefix_len = args.iter().position(|arg| *arg == op).unwrap() + 1;
        command
            .args(&args[..prefix_len])
            .arg("--no-gpg-sign")
            .args(&args[prefix_len..]);
    } else {
        command.args(args);
    }
}

/// Harden internally constructed Git workflows that need plumbing or mutation commands.
/// Caller-supplied Git arguments must use `command` and its argument fence instead.
pub fn internal_command(root: &Path, executable: &OsStr) -> Command {
    internal_command_with_pathspecs(root, executable, true)
}

fn internal_command_with_pathspecs(root: &Path, executable: &OsStr, literal: bool) -> Command {
    let mut command = core_command(root, executable);
    command.args(["--no-optional-locks", "--no-pager"]);
    if literal {
        command.arg("--literal-pathspecs");
    } else {
        for key in [
            "GIT_LITERAL_PATHSPECS",
            "GIT_GLOB_PATHSPECS",
            "GIT_NOGLOB_PATHSPECS",
            "GIT_ICASE_PATHSPECS",
        ] {
            command.env_remove(key);
        }
    }
    // Scrub all indexed config entries, including ones beyond KEY_0/VALUE_0.
    // Clearing COUNT alone leaves other Git config injection mechanisms active.
    for (key, _) in std::env::vars_os() {
        if key == "GIT_CONFIG" || key.to_string_lossy().starts_with("GIT_CONFIG_") {
            command.env_remove(key);
        }
    }
    for key in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
        "GIT_EXTERNAL_DIFF",
        "GIT_DIFF_OPTS",
        "GIT_PAGER",
        "GIT_ATTR_SOURCE",
        "PAGER",
    ] {
        command.env_remove(key);
    }
    command.env("GIT_CONFIG_NOSYSTEM", "1");
    command
}

pub(crate) fn core_command(root: &Path, executable: &OsStr) -> Command {
    let mut command = Command::git_with_executable(executable);
    command
        .current_dir(root)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
        ])
        .env("GIT_TERMINAL_PROMPT", "0");
    command
}

fn disallow_worker_programs(command: &mut Command) {
    for value in [
        "commit.gpgSign=false",
        "tag.gpgSign=false",
        "log.showSignature=false",
        "gpg.program=false",
        "core.sshCommand=false",
        "credential.helper=",
        "diff.external=",
        "core.alternateRefsCommand=",
    ] {
        command.args(["-c", value]);
    }
}

pub fn operation_command(root: &Path, executable: &OsStr, op: &OsStr) -> Result<Command, String> {
    match worker::lookup(root)? {
        Some(worker) => worker.command_at(root, executable, op),
        None => Ok(internal_command_with_pathspecs(
            root,
            executable,
            op != "check-ignore",
        )),
    }
}

pub fn add_internal_args<'a>(command: &mut Command, mut args: impl Iterator<Item = &'a OsStr>) {
    if let Some(op) = args.next() {
        command.arg(op);
        if op == "commit" {
            command.arg("--no-gpg-sign");
        } else if op == "diff" {
            command.args(["--no-ext-diff", "--no-textconv"]);
        }
        command.args(args);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod tests {
    use super::*;
    use std::{fs, io::Write, path::PathBuf, process::Command as TestCommand};

    pub fn probe_root(test: &str) -> Option<PathBuf> {
        (std::env::var("PREFRONTAL_GIT_POLICY_TEST").as_deref() == Ok(test))
            .then(|| PathBuf::from(std::env::var_os("PREFRONTAL_GIT_POLICY_ROOT").unwrap()))
    }

    /// Isolate hostile inherited variables in a child test process; mutating the
    /// parent's environment would race other tests and corrupt their Git fixtures.
    pub fn run_poisoned(test: &str, root: &Path) {
        let output = TestCommand::new(prefrontal_test_support::current_test_exe().unwrap())
            .args([
                "--exact",
                test.strip_prefix("prefrontal_core_module::")
                    .or_else(|| test.strip_prefix("prefrontal_base::"))
                    .or_else(|| test.strip_prefix("prefrontal_runners::"))
                    .or_else(|| test.strip_prefix("prefrontal_ground::"))
                    .or_else(|| test.strip_prefix("lifecycle::"))
                    .unwrap_or(test),
                "--nocapture",
            ])
            .env("PREFRONTAL_GIT_POLICY_TEST", test)
            .env("PREFRONTAL_GIT_POLICY_ROOT", root)
            .env("GIT_CONFIG_COUNT", "2")
            .env("GIT_CONFIG_KEY_0", "core.fsmonitor")
            .env("GIT_CONFIG_VALUE_0", "false")
            .env("GIT_CONFIG_KEY_1", "core.repositoryformatversion")
            .env("GIT_CONFIG_VALUE_1", "not-a-number")
            .env("GIT_CONFIG_KEY_42", "core.hooksPath")
            .env("GIT_CONFIG_VALUE_42", "/missing-hooks")
            .env("GIT_CONFIG_PARAMETERS", "invalid config injection")
            .env("GIT_CONFIG", "/missing-config")
            .env("GIT_CONFIG_GLOBAL", "/missing-global-config")
            .env("GIT_CONFIG_SYSTEM", "/missing-system-config")
            .env("GIT_DIR", root.join("missing-repository"))
            .env("GIT_WORK_TREE", root.join("missing-worktree"))
            .env("GIT_INDEX_FILE", root.join("missing-index"))
            .env("GIT_COMMON_DIR", root.join("missing-common"))
            .env("GIT_OBJECT_DIRECTORY", root.join("missing-objects"))
            .env(
                "GIT_ALTERNATE_OBJECT_DIRECTORIES",
                root.join("missing-alternates"),
            )
            .env("GIT_NAMESPACE", "missing-namespace")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "isolated policy test failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "child did not run its policy test"
        );
    }

    pub fn checkout() -> prefrontal_test_support::TestCheckout {
        let checkout = prefrontal_test_support::TestCheckout::new();
        let root = checkout.path();
        let run = |args: &[&str]| {
            let output = command(root, OsStr::new("git"), false, args)
                .unwrap()
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        run(&["init", "-q"]);
        fs::write(root.join("tracked[1].rs"), "fn PolicyNeedle() {}\n").unwrap();
        fs::write(root.join("tracked1.rs"), "fn OtherNeedle() {}\n").unwrap();
        fs::write(root.join("notes.md"), "DocumentationOnlyNeedle\n").unwrap();
        fs::write(root.join(".gitattributes"), "tracked* diff=unsafe\n").unwrap();
        run(&["add", "."]);
        run(&[
            "-c",
            "user.name=Policy",
            "-c",
            "user.email=policy@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            "fixture",
        ]);
        let source = "#!/bin/sh\ntouch external-ran\necho converted-by-external-tool\n";
        let script =
            prefrontal_test_support::write_fake_tool(root, "external-tool", source).unwrap();
        let hooks = root.join("hooks");
        fs::create_dir(&hooks).unwrap();
        let hook = hooks.join("post-index-change");
        fs::write(&hook, source).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let script = format!("./{}", script.file_name().unwrap().to_string_lossy());
        writeln!(fs::OpenOptions::new().append(true).open(root.join(".git/config")).unwrap(), "\n[core]\n\tfsmonitor = {script}\n\thooksPath = hooks\n\tpager = {script}\n[diff]\n\texternal = {script}\n[diff \"unsafe\"]\n\ttextconv = {script}").unwrap();
        fs::write(root.join("tracked[1].rs"), "fn ChangedNeedle() {}\n").unwrap();
        checkout
    }

    #[cfg(test)]
    #[test]
    fn git_policy_refuses_config_pager_and_external_tool_arguments() {
        let root = Path::new(".");
        for args in [
            vec!["-c", "core.hooksPath=/tmp/hooks", "log"],
            vec!["--config-env=core.pager=EVIL", "log"],
            vec!["--paginate", "log"],
            vec!["show", "--ext-diff", "HEAD"],
            vec!["diff", "--textconv"],
            vec!["cat-file", "-e", "--batch"],
            vec!["rev-parse", "--verify", "--end-of-options", "-HEAD"],
        ] {
            assert!(
                command(root, OsStr::new("git"), false, &args).is_err(),
                "unsafe args accepted: {args:?}"
            );
        }
        assert!(command(
            root,
            OsStr::new("git"),
            false,
            &[
                "ls-files",
                "--cached",
                "--others",
                "--exclude-standard",
                "-z",
                "--",
                ".",
            ]
        )
        .is_ok());
        assert!(command(
            root,
            OsStr::new("git"),
            false,
            &[
                "diff",
                "--cached",
                "--name-status",
                "-z",
                "--no-renames",
                "--",
                "."
            ]
        )
        .is_ok());
        assert!(command(
            root,
            OsStr::new("git"),
            false,
            &["ls-files", "--unmerged", "-z", "--", "."]
        )
        .is_ok());
        assert!(command(
            root,
            OsStr::new("git"),
            false,
            &["diff", "--cached", "--raw", "-M", "-z", "--", "."]
        )
        .is_ok());
        assert!(command(
            root,
            OsStr::new("git"),
            false,
            &["ls-files", "--stage", "-z", "--", "."]
        )
        .is_err());
        assert!(command(
            root,
            OsStr::new("git"),
            false,
            &["grep", "-F", "-e", "-needle", "HEAD", "--"]
        )
        .is_ok());
        assert!(command(
            root,
            OsStr::new("git"),
            false,
            &["log", "--grep=--ext-diff", "--end-of-options", "HEAD", "--"]
        )
        .is_ok());
    }
}
