//! Git-level push containment shared by every worker substrate.
//!
//! This prevents accidental pushes from worker checkouts through Git config:
//! remote push URLs (`pushurl`), a pre-push hook, and a credential helper. It is
//! not a security boundary against an agent overriding config with `git -c …`
//! or calling the operator's authenticated `gh` directly. That gap closes when
//! agents run under their own account, without the operator's credentials.
use super::{launch_memo, WorktreeError};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_process::{git_path, paths_equal, strip_windows_verbatim_prefix, Command};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

static CONFIG_LOCK: Mutex<HydrationConfigMemo> = Mutex::new(HydrationConfigMemo {
    enabled: BTreeMap::new(),
    matched: BTreeMap::new(),
});

type ConfirmedConfig = BTreeMap<PathBuf, launch_memo::Stamp>;

struct HydrationConfigMemo {
    enabled: ConfirmedConfig,
    matched: ConfirmedConfig,
}

fn confirmed(config: &ConfirmedConfig, path: &Path) -> bool {
    config
        .get(path)
        .is_some_and(|seen| launch_memo::stamp(path).as_ref() == Some(seen))
}

fn confirm(
    config: &mut ConfirmedConfig,
    path: PathBuf,
    check: impl FnOnce() -> Result<bool, String>,
) -> Result<bool, String> {
    if confirmed(config, &path) {
        return Ok(true);
    }
    let before = launch_memo::stamp(&path);
    let matches = check()?;
    if let Some(before) = before {
        if matches && launch_memo::stamp(&path).as_ref() == Some(&before) {
            if config.len() >= 512 {
                config.clear();
            }
            config.insert(path, before);
        }
    }
    Ok(matches)
}

pub(super) const HYDRATION_EXCLUDE_MAX_BYTES: usize = 1024 * 1024;
pub(super) const HYDRATION_EXCLUDE_MARKER: &str = "# Core-hydrated leaves (worktree only)\n";
const REFUSAL: &str = "mason worktrees cannot push; commit on your task branch and the head merges";
const FORWARD_HOOK: &str = "#!/bin/sh\noriginal=$(git config --worktree --get mason.originalHooksPath) || exit 1\nhook=\"$original/${0##*/}\"\nif test -x \"$hook\"; then exec \"$hook\" \"$@\"; fi\nexit 0\n";
const PRE_COMMIT_HOOK: &str = r##"#!/bin/sh
staged_paths=$(git diff --cached --name-only --diff-filter=ACR -- .cortexkit/) || exit 1
if [ -n "$staged_paths" ]; then
    ignored_paths=$(printf '%s\n' "$staged_paths" | git check-ignore --no-index --stdin)
    check_status=$?
    if [ "$check_status" -gt 1 ]; then
        printf '%s\n' 'Could not check staged .cortexkit paths against the repository ignore rules.' >&2
        exit "$check_status"
    fi
    if [ "$check_status" -eq 0 ]; then
        printf '%s\n' 'Refusing to commit ignored .cortexkit paths:' "$ignored_paths" >&2
        printf '%s\n' 'Files under .cortexkit/internal-docs/ and .cortexkit/scripts/ are carried at delivery without committing.' >&2
        printf '%s\n' 'Unstage each path with: git rm --cached <path>' >&2
        exit 1
    fi
fi
original=$(git config --worktree --get mason.originalHooksPath) || exit 1
hook="$original/${0##*/}"
if test -x "$hook"; then exec "$hook" "$@"; fi
exit 0
"##;

// Include hooks that are absent today so adding a repository hook later still works.
const HOOKS: &[&str] = &[
    "applypatch-msg",
    "pre-applypatch",
    "post-applypatch",
    "pre-commit",
    "pre-merge-commit",
    "prepare-commit-msg",
    "commit-msg",
    "post-commit",
    "pre-rebase",
    "post-checkout",
    "post-merge",
    "pre-receive",
    "update",
    "proc-receive",
    "post-receive",
    "post-update",
    "reference-transaction",
    "push-to-checkout",
    "pre-auto-gc",
    "post-rewrite",
    "sendemail-validate",
    "fsmonitor-watchman",
    "p4-changelist",
    "p4-prepare-changelist",
    "p4-post-changelist",
    "p4-pre-submit",
    "post-index-change",
];

#[derive(Default)]
struct Git {
    worker: Option<crate::git_policy::worker::WorkerGit>,
    #[cfg(test)]
    extra_env: Vec<(String, String)>,
}

const MAINTENANCE_AUTO: &str = "maintenance.auto";
const GC_AUTO: &str = "gc.auto";
const ORIGINAL_HOOKS_PATH: &str = "mason.originalhookspath";
const HOOKS_PATH: &str = "core.hookspath";
const CREDENTIAL_HELPER: &str = "credential.helper";
const EXCLUDES_FILE: &str = "core.excludesfile";
const REMOTE_PREFIX: &str = "remote.";
const PUSHURL_SUFFIX: &str = ".pushurl";
/// A path that can't be a repository, because the hook before it is a file.
const REFUSED_PATH: &str = "pre-push/mason-worktrees-cannot-push";

/// Who a worker's commits name when nobody has told Git who they are, as on most new
/// computers. Git refuses to commit without a name, or invents an address from the
/// computer's name. `.invalid` is reserved, so the address can't belong to anybody.
pub(crate) const FALLBACK_COMMIT_IDENTITY: [(&str, &str); 2] = [
    ("user.name", "Alfonso worker"),
    ("user.email", "worker@alfonso.invalid"),
];

pub(crate) fn push_protection_key(key: &str) -> bool {
    matches!(
        key,
        MAINTENANCE_AUTO
            | GC_AUTO
            | ORIGINAL_HOOKS_PATH
            | HOOKS_PATH
            | CREDENTIAL_HELPER
            | EXCLUDES_FILE
    ) || (key.starts_with(REMOTE_PREFIX) && key.ends_with(PUSHURL_SUFFIX))
        || key
            .strip_prefix("url.")
            .and_then(|key| key.strip_suffix(".insteadof"))
            .is_some_and(|url| url.ends_with(REFUSED_PATH))
        || (key.starts_with("credential.") && key.ends_with(".helper"))
        || FALLBACK_COMMIT_IDENTITY
            .iter()
            .any(|(name, _)| *name == key)
}

impl Git {
    /// Push protection reads and writes stored configuration, so it runs under the core
    /// Git policy and bound: its `config`, `rev-parse` and `remote` commands never need a
    /// repository hook, and the global config lock it runs under must not wait forever.
    fn command(&self, cwd: &str, args: &[&str]) -> Result<Command, String> {
        let mut command = if let Some(worker) = &self.worker {
            let mut command = worker.command("git".as_ref(), args[0].as_ref())?;
            // Push protection inspects persisted operator configuration as well as
            // repository configuration, but never inherits command-scope overrides.
            for key in [
                "GIT_CONFIG_GLOBAL",
                "GIT_CONFIG_SYSTEM",
                "GIT_CONFIG_NOSYSTEM",
            ] {
                if let Some(value) = std::env::var_os(key) {
                    command.env(key, value);
                } else {
                    command.env_remove(key);
                }
            }
            command
        } else {
            super::core_git_command(cwd)
        };
        #[cfg(test)]
        command.envs(self.extra_env.iter().cloned());
        // Caller-injected command-scope config is not repository configuration.
        // Strip it for every read and write, while retaining persistent-scope
        // selectors such as GIT_CONFIG_GLOBAL and GIT_CONFIG_NOSYSTEM.
        let keys: Vec<_> = std::env::vars_os()
            .map(|(key, _)| key)
            .chain(command.get_envs().map(|(key, _)| key.to_owned()))
            .collect();
        for key in keys {
            let name = key.to_string_lossy();
            if name == "GIT_CONFIG_COUNT"
                || name == "GIT_CONFIG_PARAMETERS"
                || name.starts_with("GIT_CONFIG_KEY_")
                || name.starts_with("GIT_CONFIG_VALUE_")
            {
                command.env_remove(key);
            }
        }
        command.args(args);
        Ok(command)
    }

    fn output(&self, cwd: &str, args: &[&str]) -> Result<std::process::Output, String> {
        super::run_core_git(
            self.command(cwd, args)?,
            None,
            std::time::Instant::now() + super::CORE_GIT_TIMEOUT,
        )
    }

    fn run(&self, cwd: &str, args: &[&str]) -> Result<String, String> {
        #[cfg(test)]
        if args.starts_with(&["config", "--worktree"]) {
            super::launch_memo::note_work("worktree_config_write");
        }
        let output = self.output(cwd, args)?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).trim().into());
        }
        // Config reads use config_value. Successful writes here already hold CONFIG_LOCK
        // and passed the old seal before Git updated config.worktree.
        if args.starts_with(&["config", "--worktree"]) {
            if let Some(worker) = &self.worker {
                worker.config_written_by_core()?;
            }
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().into())
    }

    fn config_value(&self, cwd: &str, args: &[&str]) -> Result<Option<String>, String> {
        let output = self.output(cwd, args)?;
        match output.status.code() {
            Some(0) => Ok(Some(
                String::from_utf8_lossy(&output.stdout)
                    .trim_end_matches('\n')
                    .into(),
            )),
            Some(1) => Ok(None),
            _ => Err(String::from_utf8_lossy(&output.stderr).trim().into()),
        }
    }
}

fn absolute_git_path(git: &Git, cwd: &str, flag: &str) -> Result<PathBuf, String> {
    git.run(cwd, &["rev-parse", "--path-format=absolute", flag])
        .map(PathBuf::from)
}

fn original_hooks_path(git: &Git, worktree: &str, common: &Path) -> Result<String, String> {
    for scope in ["--worktree", "--local", "--global", "--system"] {
        if let Some(path) = git.config_value(
            worktree,
            &["config", scope, "--path", "--get", "core.hooksPath"],
        )? {
            return Ok(path);
        }
    }
    Ok(strip_windows_verbatim_prefix(&common.join("hooks"))
        .to_string_lossy()
        .into_owned())
}

/// Enable Git's special worktreeConfig extension without upgrading the repository
/// format: Git supports this extension even at format version 0. Moving the two
/// primary-only keys is required by `git worktree`; otherwise linked worktrees
/// inherit the primary's worktree path or bare status when the extension is enabled.
fn worktree_config_enabled(git: &Git, repo: &str) -> Result<bool, String> {
    Ok(git
        .config_value(
            repo,
            &[
                "config",
                "--local",
                "--type=bool",
                "--get",
                "extensions.worktreeConfig",
            ],
        )?
        .as_deref()
        == Some("true"))
}

fn enable_worktree_config(git: &Git, repo: &str, common: &Path) -> Result<(), String> {
    if worktree_config_enabled(git, repo)? {
        return finish_interrupted_move(git, repo, common);
    }
    write_worktree_config_extension(git, repo, common)
}

/// A setting that only counts for the primary checkout, as the shared configuration has it.
struct PrimaryOnly {
    key: &'static str,
    /// Every value as it's written there. Exactly these may be removed.
    written: Vec<String>,
    /// The value that applies, for the primary's own file.
    value: String,
}

fn primary_only_settings(git: &Git, repo: &str) -> Result<Vec<PrimaryOnly>, String> {
    let mut found = Vec::new();
    for key in ["core.worktree", "core.bare"] {
        let bare = key == "core.bare";
        if bare {
            let set =
                git.config_value(repo, &["config", "--local", "--type=bool", "--get", key])?;
            if set.as_deref() != Some("true") {
                continue;
            }
        }
        let listed = git.config_value(repo, &["config", "--local", "--null", "--get-all", key])?;
        let written: Vec<String> = listed
            .unwrap_or_default()
            .split_terminator('\0')
            .map(str::to_owned)
            .collect();
        let Some(last) = written.last() else {
            continue;
        };
        let value = if bare { "true".into() } else { last.clone() };
        found.push(PrimaryOnly {
            key,
            written,
            value,
        });
    }
    Ok(found)
}

/// Remove the values that were read, and no other. Another Git client doesn't take our lock, so
/// it may have written a new value since.
fn remove_read_values(git: &Git, repo: &str, setting: &PrimaryOnly) -> Result<(), String> {
    for value in &setting.written {
        let mut args = vec!["config", "--local", "--unset-all"];
        if value.is_empty() {
            // A key without a value counts as true, and Git can't match it by its value.
            args.push(setting.key);
        } else {
            args.extend(["--fixed-value", setting.key, value.as_str()]);
        }
        let output = git.output(repo, &args)?;
        // Git exits with 5 when there is nothing to remove.
        if !matches!(output.status.code(), Some(0 | 5)) {
            return Err(String::from_utf8_lossy(&output.stderr).trim().into());
        }
    }
    Ok(())
}

/// The settings in the primary's own file, each as `key`, a line break and the value.
fn primary_file_entries(
    git: &Git,
    repo: &str,
    primary_config: &Path,
) -> Result<Vec<String>, String> {
    let file = strip_windows_verbatim_prefix(primary_config);
    let listed = git.config_value(
        repo,
        &[
            "config",
            "--file",
            &file.to_string_lossy(),
            "--null",
            "--list",
        ],
    )?;
    Ok(listed
        .unwrap_or_default()
        .split_terminator('\0')
        .map(str::to_owned)
        .collect())
}

/// A stop right after the extension was switched on leaves the primary-only settings in both
/// places, and every linked worktree inherits them. Where both still agree, the shared one goes.
fn finish_interrupted_move(git: &Git, repo: &str, common: &Path) -> Result<(), String> {
    let primary_config = common.join("config.worktree");
    if !primary_config.try_exists().map_err(|e| e.to_string())? {
        return Ok(());
    }
    let settings = primary_only_settings(git, repo)?;
    if settings.is_empty() {
        return Ok(());
    }
    let entries = primary_file_entries(git, repo, &primary_config)?;
    for setting in settings {
        if entries.contains(&format!("{}\n{}", setting.key, setting.value)) {
            remove_read_values(git, repo, &setting)?;
        }
    }
    Ok(())
}

const MOVE_ATTEMPTS: usize = 3;

fn write_worktree_config_extension(git: &Git, repo: &str, common: &Path) -> Result<(), String> {
    let primary_config = common.join("config.worktree");
    let mut settings = primary_only_settings(git, repo)?;
    // Previously ignored worktree config must not become operator configuration
    // as a side effect of launching a worker. A file that only repeats what is about to be
    // written there is no such thing: an earlier run was stopped before it switched the
    // extension on.
    let mut dormant = Vec::new();
    if primary_config.try_exists().map_err(|e| e.to_string())? {
        let entries = primary_file_entries(git, repo, &primary_config)?;
        let ours = !entries.is_empty()
            && entries.iter().all(|entry| {
                settings
                    .iter()
                    .any(|setting| *entry == format!("{}\n{}", setting.key, setting.value))
            });
        if !ours {
            dormant.push(primary_config.clone());
        }
    }
    let linked_admin = common.join("worktrees");
    if linked_admin.try_exists().map_err(|e| e.to_string())? {
        for entry in std::fs::read_dir(&linked_admin).map_err(|e| e.to_string())? {
            dormant.push(
                entry
                    .map_err(|e| e.to_string())?
                    .path()
                    .join("config.worktree"),
            );
        }
    }
    for path in dormant {
        if path.try_exists().map_err(|e| e.to_string())? {
            return Err(format!(
                "cannot enable worktreeConfig with dormant {}",
                path.display()
            ));
        }
    }
    let mut moved = Vec::new();
    // A value that somebody changes while this runs is a new one to move: left behind, it would
    // reach every linked worktree while the primary kept using the old one.
    for _ in 0..MOVE_ATTEMPTS {
        for setting in &settings {
            git.run(
                repo,
                &[
                    "config",
                    "--file",
                    &strip_windows_verbatim_prefix(&primary_config).to_string_lossy(),
                    setting.key,
                    &setting.value,
                ],
            )?;
        }
        // Activate the primary's copy before removing the shared value so the
        // primary remains usable even if a later config command fails.
        git.run(
            repo,
            &["config", "--local", "extensions.worktreeConfig", "true"],
        )?;
        for setting in &settings {
            remove_read_values(git, repo, setting)?;
            if !moved.contains(&setting.key) {
                moved.push(setting.key);
            }
        }
        if settings.is_empty() {
            break;
        }
        settings = primary_only_settings(git, repo)?;
    }
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] enabled extensions.worktreeConfig in {}; moved primary-only keys to {}: {}",
        common.display(),
        primary_config.display(),
        if moved.is_empty() {
            "(none)".into()
        } else {
            moved.join(", ")
        }
    );
    Ok(())
}

/// Keep hydration ignores in the linked worktree's admin directory. `info/exclude`
/// belongs to the common repository and would hide the operator's files too.
#[cfg(all(unix, test))]
pub(super) fn hydration_excludes(
    worktree: &str,
    paths: impl Iterator<Item = String>,
    directories: impl Iterator<Item = String>,
) -> Result<(), String> {
    hydration_excludes_with(worktree, HydrationExcludesCheck::Always, |_| {
        Ok((paths.collect(), directories.collect()))
    })
}

#[derive(Clone, Copy)]
pub(super) enum HydrationExcludesCheck {
    Always,
    BeforePass,
    AfterPass,
}

pub(super) fn hydration_excludes_with(
    worktree: &str,
    check: HydrationExcludesCheck,
    plan: impl FnOnce(usize) -> Result<(BTreeSet<String>, BTreeSet<String>), String>,
) -> Result<(), String> {
    let git = Git {
        worker: crate::git_policy::worker::lookup(Path::new(worktree))?,
        ..Git::default()
    };
    if let Some(worker) = &git.worker {
        worker.validate()?;
    }
    let mut memo = CONFIG_LOCK.lock().map_err(|e| e.to_string())?;
    let (common, admin) = if let Some(worker) = &git.worker {
        (worker.common().to_owned(), worker.admin().to_owned())
    } else {
        (
            absolute_git_path(&git, worktree, "--git-common-dir")?,
            absolute_git_path(&git, worktree, "--git-dir")?,
        )
    };
    let exclude = admin.join("alfonso-hydration-exclude");
    let local_config = common.join("config");
    let worktree_config = admin.join("config.worktree");
    let witness = || {
        launch_memo::hydration_excludes_witness(
            &super::hydration_manifest_path(worktree),
            [&local_config, &worktree_config, &exclude],
        )
    };
    if git.worker.is_some()
        && matches!(check, HydrationExcludesCheck::BeforePass)
        && launch_memo::take_hydration_excludes(worktree)
            .is_some_and(|seen| witness() == Some(seen))
    {
        return Ok(());
    }
    let sealed = git.worker.is_some();
    if !sealed {
        enable_worktree_config(&git, worktree, &common)?;
    } else if !confirm(&mut memo.enabled, local_config.clone(), || {
        worktree_config_enabled(&git, worktree)
    })? {
        // The worktree-scoped key is only meaningful with the extension enabled.
        memo.matched.remove(&worktree_config);
        write_worktree_config_extension(&git, worktree, &common)?;
        confirm(&mut memo.enabled, local_config.clone(), || {
            worktree_config_enabled(&git, worktree)
        })?;
    }
    let original = if exclude.exists() {
        // Stream only the user's prefix. A legacy generated section can be
        // larger than Git's 100 MB pattern-file ceiling; it is discarded, not
        // loaded or appended on retry/revival.
        read_user_excludes(&exclude, true)?
    } else {
        // core.excludesFile replaces the user's ignore file, rather than adding
        // another one. Preserve its rules before adding exact hydrated leaves.
        let configured = git.config_value(
            worktree,
            &["config", "--path", "--get", "core.excludesFile"],
        )?;
        let user_file = configured.map(PathBuf::from).or_else(|| {
            std::env::var_os("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .or_else(|| crate::user_home().map(|home| home.join(".config")))
                .map(|config| config.join("git/ignore"))
        });
        match user_file {
            Some(path) => match read_user_excludes(
                &if path.is_absolute() {
                    path.clone()
                } else {
                    Path::new(worktree).join(&path)
                },
                // Some older repositories inherited another worktree's
                // generated excludesFile as their shared setting. Preserve
                // its user prefix, not its enormous hydration section.
                path.file_name()
                    .is_some_and(|name| name == "alfonso-hydration-exclude"),
            ) {
                Ok(text) => text,
                Err(e) => return Err(e),
            },
            None => String::new(),
        }
    };
    let mut contents = format!(
        "{}\n{HYDRATION_EXCLUDE_MARKER}",
        original.trim_end_matches('\n')
    );
    launch_memo::note_work("hydration_excludes_plan");
    let (paths, directories) = plan(HYDRATION_EXCLUDE_MAX_BYTES.saturating_sub(contents.len()))?;
    for (path, directory) in directories
        .into_iter()
        .map(|path| (path, true))
        .chain(paths.into_iter().map(|path| (path, false)))
    {
        contents.push_str(&hydration_exclude_rule(&path, directory)?);
    }
    if !installed_excludes_match(&exclude, contents.as_bytes()).map_err(|e| e.to_string())? {
        publish_hydration_excludes(&exclude, &contents).map_err(|e| e.to_string())?;
    }

    // Git for Windows cannot open this file with a `\\?\` prefix. Compare the
    // stored value to Git's spelling so older entries with the prefix are replaced.
    let git_exclude = git_path(&exclude);
    let target = git_exclude.to_string_lossy();
    let matches = || matches_worktree_excludes(&git, worktree, &target);
    let matched = if sealed {
        confirm(&mut memo.matched, worktree_config.clone(), matches)?
    } else {
        matches()?
    };
    if !matched {
        git.run(worktree, &["config", "--worktree", EXCLUDES_FILE, &target])?;
        // Don't memoize a post-write stamp without checking what Git now reads.
        if sealed {
            confirm(&mut memo.matched, worktree_config.clone(), matches)?;
        }
    }
    if sealed && matches!(check, HydrationExcludesCheck::AfterPass) {
        if let Some(seen) = witness() {
            if confirmed(&memo.enabled, &local_config) && confirmed(&memo.matched, &worktree_config)
            {
                launch_memo::record_hydration_excludes(worktree, seen);
            }
        }
    }
    Ok(())
}

fn matches_worktree_excludes(git: &Git, worktree: &str, target: &str) -> Result<bool, String> {
    let configured = git.output(
        worktree,
        &["config", "--worktree", "--null", "--get", EXCLUDES_FILE],
    )?;
    match configured.status.code() {
        Some(0) => Ok(configured.stdout.strip_suffix(b"\0") == Some(target.as_bytes())),
        Some(1) => Ok(false),
        _ => Err(String::from_utf8_lossy(&configured.stderr).trim().into()),
    }
}

fn installed_excludes_match(path: &Path, expected: &[u8]) -> std::io::Result<bool> {
    let compare = || -> std::io::Result<bool> {
        let length = expected.len() as u64;
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.is_file() || metadata.len() != length {
            return Ok(false);
        }
        // Bound the read even if another publisher replaces the file after the size check.
        let mut installed = Vec::with_capacity(expected.len() + 1);
        std::fs::File::open(path)?
            .take(length + 1)
            .read_to_end(&mut installed)?;
        Ok(installed == expected)
    };
    match compare() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        result => result,
    }
}

fn publish_hydration_excludes(exclude: &Path, contents: &str) -> std::io::Result<()> {
    // CONFIG_LOCK is process-local. Give each publisher its own exclusively
    // created sibling so another core process cannot truncate or rename its bytes.
    let (temporary, mut file) = loop {
        let path = exclude.with_extension(format!(
            "{}-{}.tmp",
            std::process::id(),
            super::next_hydrate_nonce()
        ));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(file) => break (path, file),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    };
    let published = (|| {
        file.write_all(contents.as_bytes())?;
        crate::tracked_io::credit(
            prefrontal_core::write_ledger::Domain::WorktreeHydration,
            "",
            contents.len() as u64,
            contents.len() as u64,
        );
        drop(file);
        std::fs::rename(&temporary, exclude)
    })();
    if published.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    published
}

pub(super) fn hydration_exclude_rule(path: &str, directory: bool) -> Result<String, String> {
    if !super::is_safe_relative_path(path) || path.contains(['\n', '\r', '\0']) {
        return Err(format!("unsafe hydration exclude: {path:?}"));
    }
    let mut rule = String::from("/");
    for character in path.chars() {
        if matches!(character, '\\' | '*' | '?' | '[' | ']' | '!' | '#' | ' ') {
            rule.push('\\');
        }
        rule.push(character);
    }
    if directory {
        rule.push_str("/*");
    }
    rule.push('\n');
    Ok(rule)
}

pub(super) fn read_user_excludes(path: &Path, stop_at_marker: bool) -> Result<String, String> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(String::new()),
        Err(error) => return Err(error.to_string()),
    };
    let mut reader = BufReader::new(file);
    let mut original = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).map_err(|e| e.to_string())? == 0 {
            return Ok(original);
        }
        if stop_at_marker && line == HYDRATION_EXCLUDE_MARKER {
            return Ok(original);
        }
        original.push_str(&line);
    }
}

pub(super) fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn write_hook(path: &Path, contents: &str) -> Result<(), String> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o700);
    }
    let mut file = options.open(path).map_err(|e| e.to_string())?;
    file.write_all(contents.as_bytes())
        .map_err(|e| e.to_string())?;
    crate::tracked_io::credit(
        prefrontal_core::write_ledger::Domain::WorktreeHydration,
        "",
        contents.len() as u64,
        contents.len() as u64,
    );
    file.sync_all().map_err(|e| e.to_string())?;
    Ok(())
}

fn hooks_root() -> PathBuf {
    // The same fence covers unit tests and integration-test dependencies. A
    // supervised production binary instead inherits its rig's fenced XDG home.
    crate::test_paths::shared_scratch_path("mason-hooks").unwrap_or_else(|| {
        assert!(
            !crate::test_mode::active(),
            "tests must not resolve the production hooks root"
        );
        super::data_dir()
            .join(prefrontal_core::DATA_DIRECTORY)
            .join("hooks")
    })
}

fn validate_owned_path(path: &Path, directory: bool) -> Result<(), String> {
    let metadata = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
    if metadata.is_symlink()
        || metadata.is_dir() != directory
        || (!directory && !metadata.is_file())
    {
        return Err(format!("invalid core hooks path: {}", path.display()));
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(format!("invalid core hooks path: {}", path.display()));
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // Hooks execute as the core user, so do not trust another uid's cache.
        if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o077 != 0 {
            return Err(format!(
                "core hooks path is not owner-only: {}",
                path.display()
            ));
        }
    }
    Ok(())
}

fn validate_hooks(path: &Path, scripts: &BTreeMap<String, String>) -> Result<(), String> {
    validate_owned_path(path, true)?;
    validate_read_only_hook(path)?;
    if std::fs::read_dir(path).map_err(|e| e.to_string())?.count() != scripts.len() {
        return Err(format!(
            "incomplete core hooks directory: {}",
            path.display()
        ));
    }
    for (name, contents) in scripts {
        let file = path.join(name);
        validate_owned_path(&file, false)?;
        validate_read_only_hook(&file)?;
        if std::fs::read(&file).map_err(|e| e.to_string())? != contents.as_bytes() {
            return Err(format!("modified core hook: {}", file.display()));
        }
    }
    Ok(())
}

fn validate_read_only_hook(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if std::fs::symlink_metadata(path)
            .map_err(|e| e.to_string())?
            .permissions()
            .mode()
            & 0o7777
            != 0o500
        {
            return Err(format!(
                "core hooks path is not read-only executable: {}",
                path.display()
            ));
        }
    }
    #[cfg(windows)]
    {
        let metadata = std::fs::symlink_metadata(path).map_err(|e| e.to_string())?;
        // FILE_ATTRIBUTE_READONLY applies to the scripts, not the containing directory.
        if !metadata.is_dir() && !metadata.permissions().readonly() {
            return Err(format!(
                "core's Git hook is not read-only, so it may have been changed; refusing to run Git with it: {}",
                strip_windows_verbatim_prefix(path).display()
            ));
        }
    }
    Ok(())
}

fn seal_hooks(path: &Path, scripts: &BTreeMap<String, String>) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for name in scripts.keys() {
            std::fs::set_permissions(path.join(name), std::fs::Permissions::from_mode(0o500))
                .map_err(|e| e.to_string())?;
        }
        // Same-uid modes guard against accidental hook installers, not a security
        // boundary: the owner can chmod them back. Seal before publishing so neither
        // overwriting a file nor renaming it aside works for ordinary installers.
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o500))
            .map_err(|e| e.to_string())?;
    }
    #[cfg(windows)]
    for name in scripts.keys() {
        let file = path.join(name);
        let mut permissions = std::fs::metadata(&file)
            .map_err(|e| e.to_string())?
            .permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(file, permissions).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// macOS 15 refuses to rename a folder that its owner can't write, so the folder
/// is open while it moves. The publish lock keeps other launches from checking it
/// then. A crash before the last step leaves a generation that fails its check,
/// and the next launch publishes a new one.
fn move_sealed(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(from, std::fs::Permissions::from_mode(0o700))?;
        std::fs::rename(from, to)?;
        std::fs::set_permissions(to, std::fs::Permissions::from_mode(0o500))
    }
    #[cfg(not(unix))]
    std::fs::rename(from, to)
}

fn foreign_hook_names(path: &Path, scripts: &BTreeMap<String, String>) -> Vec<String> {
    let mut names = std::collections::BTreeSet::new();
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let file = entry.path();
            if !scripts.contains_key(&name)
                || validate_owned_path(&file, false).is_err()
                || validate_read_only_hook(&file).is_err()
                || std::fs::read(&file).ok().as_deref()
                    != scripts.get(&name).map(|body| body.as_bytes())
            {
                names.insert(name);
            }
        }
    }
    for name in scripts.keys() {
        if std::fs::symlink_metadata(path.join(name)).is_err() {
            names.insert(format!("{name} (missing)"));
        }
    }
    names.into_iter().collect()
}

/// Publish immutable scripts as a set, then let Git atomically repoint its
/// worktree config. A damaged generation is never repaired or executed in place.
/// The content hash identifies the bytes; a numeric suffix identifies a repair.
fn publish_hooks(root: &Path, scripts: &BTreeMap<String, String>) -> Result<PathBuf, String> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let mut hash = Sha256::new();
    for (name, contents) in scripts {
        for bytes in [name.as_bytes(), contents.as_bytes()] {
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        }
    }
    crate::private_state::create_private_dir(root).map_err(|e| e.to_string())?;
    validate_owned_path(root, true)?;
    let root = root.canonicalize().map_err(|e| e.to_string())?;
    // Serialize publishers across processes, including repair. This keeps every
    // launch on the same verified generation and logs each damaged path only when
    // its replacement is published, rather than on every subsequent launch.
    let _lock = {
        let lock = crate::private_state::open_private_file(&root.join(".publish-lock"))
            .map_err(|e| e.to_string())?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) } != 0 {
                return Err(std::io::Error::last_os_error().to_string());
            }
        }
        #[cfg(windows)]
        lock.lock().map_err(|e| e.to_string())?;
        lock
    };
    let address = format!("{:x}", hash.finalize());
    let mut damaged = Vec::new();
    let hooks = (0u64..)
        .find_map(|generation| {
            let name = if generation == 0 {
                address.clone()
            } else {
                format!("{address}-{generation}")
            };
            let candidate = root.join(name);
            match std::fs::symlink_metadata(&candidate) {
                Ok(_) => match validate_hooks(&candidate, scripts) {
                    Ok(()) => Some(Ok((candidate, true))),
                    Err(error) => {
                        damaged.push((
                            candidate.clone(),
                            error,
                            foreign_hook_names(&candidate, scripts),
                        ));
                        None
                    }
                },
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    Some(Ok((candidate, false)))
                }
                Err(error) => Some(Err(error.to_string())),
            }
        })
        .ok_or("core hooks generations exhausted")??;
    let (hooks, existing) = hooks;
    if existing {
        return Ok(hooks);
    }
    let temporary = loop {
        let candidate = root.join(format!(
            ".install-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        #[cfg(unix)]
        let created = {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new().mode(0o700).create(&candidate)
        };
        #[cfg(windows)]
        let created = std::fs::create_dir(&candidate);
        match created {
            Ok(()) => break candidate,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.to_string()),
        }
    };
    let result = (|| {
        for (name, contents) in scripts {
            write_hook(&temporary.join(name), contents)?;
        }
        seal_hooks(&temporary, scripts)?;
        validate_hooks(&temporary, scripts)?;
        match move_sealed(&temporary, &hooks) {
            Ok(()) => Ok(()),
            Err(_) if hooks.try_exists().map_err(|e| e.to_string())? => {
                validate_hooks(&hooks, scripts)
            }
            Err(e) => Err(e.to_string()),
        }
    })();
    // Only the unpublished staging directory may be made writable for cleanup.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(windows)]
    let _ = super::removal::prepare_checkout_removal(&temporary);
    let _ = std::fs::remove_dir_all(&temporary);
    result?;
    if let Some((path, reason, foreign)) = damaged.last() {
        eprintln!("[{PREFRONTAL_MODULE_ID}] core hooks tamper: {}: {reason}; foreign or missing files: {foreign:?}; published {}", path.display(), hooks.display());
    }
    Ok(hooks)
}

/// Fail closed before prerequisite scripts or a worker can run. Immutable hooks
/// live in core's private cache; per-worktree configuration lives in Git's admin
/// directory. Neither reset/clean nor hydration can discard the push guards.
///
/// A launch calls this when it creates the checkout and again before its
/// prepare commands. Inside one launch the second call installs nothing when
/// none of the files the first install wrote or read has changed since.
pub(crate) fn ensure_registered(
    repo: &str,
    worktree: &str,
    id: Option<&str>,
) -> Result<(), WorktreeError> {
    if super::launch_memo::push_protection_current(repo, worktree) {
        return Ok(());
    }
    super::launch_memo::note_work("push_protection_install");
    let inputs = install_registered(&Git::default(), repo, worktree, id)
        .map_err(|e| WorktreeError::Git(format!("mason push protection: {e}")))?;
    super::launch_memo::record_push_protection(repo, worktree, inputs);
    Ok(())
}

pub(crate) fn with_git_config_lock<T>(
    run: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    let _lock = CONFIG_LOCK.lock().map_err(|error| error.to_string())?;
    run()
}

pub(crate) fn seal_git_metadata(
    worker: &crate::git_policy::worker::WorkerGit,
) -> Result<(), String> {
    with_git_config_lock(|| worker.publish_seal())
}

/// Git configuration files outside the repository that can define remotes or
/// credential helpers for this worktree: the global files and the system file.
fn user_config_files() -> Vec<PathBuf> {
    let mut files = Vec::new();
    let home = crate::user_home();
    match std::env::var_os("GIT_CONFIG_GLOBAL") {
        Some(global) => files.push(PathBuf::from(global)),
        None => {
            let xdg = std::env::var_os("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .or_else(|| home.as_ref().map(|home| home.join(".config")));
            files.extend(xdg.map(|config| config.join("git/config")));
            files.extend(home.map(|home| home.join(".gitconfig")));
        }
    }
    files.push(
        std::env::var_os("GIT_CONFIG_SYSTEM")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/etc/gitconfig")),
    );
    files
}

/// Installs the protection and returns the files it depends on: the worktree's
/// `.git` link, the worktree and repository config, the recorded and resolved
/// original hooks, the published hooks, and the user and system config files.
/// A change to any of them means the next call must install again.
fn install_registered(
    git: &Git,
    repo: &str,
    worktree: &str,
    id: Option<&str>,
) -> Result<Vec<PathBuf>, String> {
    install_with_hooks_root(git, repo, worktree, id, &hooks_root())
}

/// Gives the checkout a commit identity of its own if Git has none for it, or only
/// half of one. The project's folder can have a name that its checkouts don't:
/// settings of that folder alone, or an `includeIf` that matches only it.
fn settle_commit_identity(
    project: &Git,
    repo: &str,
    git: &Git,
    worktree: &str,
) -> Result<(), String> {
    let mut complete = true;
    let mut fallbacks = Vec::new();
    for (key, fallback) in FALLBACK_COMMIT_IDENTITY {
        // Git lists last the value that it uses. A fallback from an earlier install
        // doesn't count, because the person may have told Git a name since.
        let listed = git
            .config_value(worktree, &["config", "--show-scope", "--get-all", key])?
            .unwrap_or_default();
        let ours = format!("worktree\t{fallback}");
        if listed.lines().any(|line| line == ours) {
            fallbacks.push(key);
        }
        complete &= listed
            .lines()
            .rfind(|line| *line != ours)
            .and_then(|line| line.split_once('\t'))
            .is_some_and(|(_, value)| !value.trim().is_empty());
    }
    if complete {
        for key in fallbacks {
            git.run(worktree, &["config", "--worktree", "--unset-all", key])?;
        }
        return Ok(());
    }
    let identity = super::RepositoryCommitIdentity::resolve(|key| {
        Ok(project
            .config_value(repo, &["config", "--get", key])?
            .unwrap_or_default())
    })?;
    for (key, value) in [("user.name", identity.name), ("user.email", identity.email)] {
        git.run(
            worktree,
            &["config", "--worktree", "--replace-all", key, &value],
        )?;
    }
    Ok(())
}

fn install_with_hooks_root(
    git: &Git,
    repo: &str,
    worktree: &str,
    id: Option<&str>,
    hooks_root: &Path,
) -> Result<Vec<PathBuf>, String> {
    // These Git-level guards contain accidental direct/script pushes, not a
    // hostile worker: an explicit URL combined with --no-verify or an overridden
    // hooksPath can bypass them. Preventing deliberate overrides requires OS
    // credential/process/network isolation, not additional Git configuration.
    let path = Path::new(worktree);
    let worker = match crate::git_policy::worker::current(path)
        .filter(|worker| path.canonicalize().as_deref().ok() == Some(worker.checkout()))
    {
        Some(worker) => worker,
        None => crate::git_policy::worker::WorkerGit::in_common(
            &absolute_git_path(git, repo, "--git-common-dir")?,
            path,
            id,
            None,
            worktree,
        )?
        .with_source(Path::new(repo))?,
    };
    // A legacy checkout may need to acquire the config lock to establish its
    // seal. Do that before holding the lock for Git's config writes.
    worker.validate()?;
    let _lock = CONFIG_LOCK.lock().map_err(|error| error.to_string())?;
    enable_worktree_config(git, repo, worker.common())?;
    let common = worker.common().to_owned();
    let admin = worker.admin().to_owned();
    let project = git;
    let git = &Git {
        worker: Some(worker),
        #[cfg(test)]
        extra_env: git.extra_env.clone(),
    };
    // Worker commits must not trigger automatic maintenance against the shared repository.
    git.run(
        worktree,
        &[
            "config",
            "--worktree",
            "--replace-all",
            MAINTENANCE_AUTO,
            "false",
        ],
    )?;
    git.run(
        worktree,
        &["config", "--worktree", "--replace-all", GC_AUTO, "0"],
    )?;
    settle_commit_identity(project, repo, git, worktree)?;
    // Remember the original hooks path before overriding it. An adoption or
    // continuation refresh must not chain back into our own wrappers.
    let original_path_file = admin.join("mason-original-hooks-path");
    let original = if original_path_file.exists() {
        std::fs::read_to_string(&original_path_file).map_err(|e| e.to_string())?
    } else {
        let original = original_hooks_path(git, worktree, &common)?;
        let resolved = Path::new(worktree).join(&original);
        let root = hooks_root
            .canonicalize()
            .unwrap_or_else(|_| hooks_root.into());
        if paths_equal(&resolved, &admin.join("mason-hooks"))
            || resolved.ancestors().any(|path| paths_equal(path, &root))
        {
            return Err("worker hooks path has no recorded repository hooks path".into());
        }
        crate::tracked_io::write(
            prefrontal_core::write_ledger::Domain::WorktreeHydration,
            "",
            &original_path_file,
            &original,
        )
        .map_err(|e| e.to_string())?;
        original
    };
    let mut scripts = BTreeMap::from([(
        "pre-push".into(),
        format!(
            "#!/bin/sh\nprintf '%s\\n' {} >&2\nexit 1\n",
            shell_quote(REFUSAL)
        ),
    )]);
    let mut hook_names: std::collections::BTreeSet<String> =
        HOOKS.iter().map(|name| (*name).into()).collect();
    // Preserve repository-specific hooks too, including hooks added by newer Git.
    match std::fs::read_dir(Path::new(worktree).join(&original)) {
        Ok(entries) => {
            for entry in entries {
                let name = entry.map_err(|e| e.to_string())?.file_name();
                let name = name.to_str().ok_or("repository hook name is not UTF-8")?;
                if name != "pre-push" {
                    hook_names.insert(name.into());
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.to_string()),
    }
    for hook in hook_names {
        let contents = if hook == "pre-commit" {
            PRE_COMMIT_HOOK
        } else {
            FORWARD_HOOK
        };
        scripts.insert(hook, contents.into());
    }
    let hooks = publish_hooks(hooks_root, &scripts)?;
    let git_hooks = strip_windows_verbatim_prefix(&hooks);
    // Repository paths differ across worktrees, but executable bytes must not:
    // otherwise each checkout pays macOS's first-execution assessment again.
    git.run(
        worktree,
        &["config", "--worktree", ORIGINAL_HOOKS_PATH, &original],
    )?;

    // An empty pushurl resets inherited multi-valued push URLs. Simply adding a
    // refused URL would still push to the operator's explicit pushurl first.
    // A path below a regular file is unconditionally not a Git repository and
    // cannot invoke a remote transport helper or the operator's credentials.
    let refused = format!("{}/{REFUSED_PATH}", git_hooks.to_string_lossy());
    let rewrites_push_urls = !prefrontal_process::git_at_least(2, 46);
    if rewrites_push_urls {
        // An earlier installation named another hook directory, and Git would
        // have two rewrites of the same length to choose from.
        let names = git.config_value(
            worktree,
            &[
                "config",
                "--worktree",
                "--name-only",
                "--get-regexp",
                r"^url\..*\.insteadof$",
            ],
        )?;
        let names: std::collections::BTreeSet<_> = names.iter().flat_map(|n| n.lines()).collect();
        for name in names.into_iter().filter(|name| push_protection_key(name)) {
            git.run(worktree, &["config", "--worktree", "--unset-all", name])?;
        }
    }
    let mut kept_push_urls = std::collections::BTreeSet::new();
    let remotes = git.run(worktree, &["remote"])?;
    for remote in remotes.lines() {
        let key = format!("{REMOTE_PREFIX}{remote}{PUSHURL_SUFFIX}");
        git.run(
            worktree,
            &["config", "--worktree", "--replace-all", &key, ""],
        )?;
        git.run(worktree, &["config", "--worktree", "--add", &key, &refused])?;
        if rewrites_push_urls {
            let urls = git.config_value(worktree, &["config", "--get-all", &key])?;
            kept_push_urls.extend(
                urls.unwrap_or_default()
                    .lines()
                    .filter(|url| !url.is_empty() && *url != refused)
                    .map(str::to_owned),
            );
        }
    }
    // Git before 2.46 doesn't take the empty value as a reset and keeps the
    // operator's own push URLs. Rewrite each of them to the refused one. A worker
    // then can't fetch from a remote whose push URL is also its fetch URL.
    let rewrite = format!("url.{refused}.insteadOf");
    for (index, url) in kept_push_urls.iter().enumerate() {
        let mode = if index == 0 { "--replace-all" } else { "--add" };
        git.run(worktree, &["config", "--worktree", mode, &rewrite, url])?;
    }
    for remote in remotes.lines() {
        // Fail closed when an inherited push URL is still there.
        let push_urls = git.run(worktree, &["remote", "get-url", "--push", "--all", remote])?;
        let mut named = push_urls.lines().filter(|url| !url.is_empty()).peekable();
        if named.peek().is_none() || named.any(|url| url != refused) {
            return Err(format!(
                "Git did not isolate push URLs for remote {remote}: it reports {push_urls:?}"
            ));
        }
    }
    // Empty helper entries reset the helpers inherited from global/local config,
    // including URL-specific helpers, rather than appending another helper.
    if let Some(keys) = git.config_value(
        worktree,
        &[
            "config",
            "--worktree",
            "--name-only",
            "--get-regexp",
            "^credential(\\..*)?\\.helper$",
        ],
    )? {
        for key in keys.lines() {
            git.run(
                worktree,
                &["config", "--worktree", "--replace-all", key, ""],
            )?;
        }
    }
    git.run(
        worktree,
        &[
            "config",
            "--worktree",
            "--replace-all",
            CREDENTIAL_HELPER,
            "",
        ],
    )?;
    // AFT, the tool provider that runs workers' shell commands, may inject
    // core.hooksPath through GIT_CONFIG_COUNT at command scope, which outranks
    // this worktree setting. Its injected hooks directory must honor this path
    // or chain to this pre-push hook; Git config alone cannot enforce the hook
    // against that override.
    git.run(
        worktree,
        &[
            "config",
            "--worktree",
            HOOKS_PATH,
            &git_hooks.to_string_lossy(),
        ],
    )?;
    let mut inputs = vec![
        Path::new(worktree).join(".git"),
        admin.join("config.worktree"),
        common.join("config"),
        original_path_file,
        Path::new(worktree).join(&original),
        hooks.clone(),
        hooks.join("pre-push"),
    ];
    inputs.extend(user_config_files());
    Ok(inputs)
}

// The Unix fixtures use executable mode bits and Unix hook scripts on PATH.
#[cfg(all(test, unix))]
#[path = "worktree_push_protection_tests.rs"]
mod tests;

#[cfg(all(test, windows))]
#[path = "worktree/push_protection_windows_tests.rs"]
mod windows_tests;
