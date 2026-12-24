//! Checkout facts and explicit workspace-root admission for lane tasks.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(super) const CHECKOUT_TIMEOUT: Duration = Duration::from_secs(20);
const CHECKOUT_OUTPUT_CAP: usize = 64 * 1024;
const CHECKOUT_STDERR_CAP: usize = 4 * 1024;
const CHECKOUT_RETRY_DELAY: Duration = Duration::from_millis(500);
const CHECKOUT_LOOKUP_FAILED: &str = "sidekick checkout resolution failed or exceeded its limits";

/// Git facts shared by startup, workspace selection and task admission for
/// one call. A linked worktree's toplevel stays distinct from its primary root.
#[derive(Debug)]
pub struct CheckoutResolver {
    git: PathBuf,
    paths: HashMap<(PathBuf, &'static str), Option<PathBuf>>,
}

impl Default for CheckoutResolver {
    fn default() -> Self {
        Self {
            git: "git".into(),
            paths: HashMap::new(),
        }
    }
}

impl CheckoutResolver {
    pub fn checkout_deadline() -> Instant {
        Instant::now() + CHECKOUT_TIMEOUT
    }

    pub fn deadline(call_deadline: Instant) -> Instant {
        call_deadline.min(Self::checkout_deadline())
    }

    fn git_path(
        &mut self,
        directory: &Path,
        query: &'static str,
        deadline: Instant,
    ) -> Result<Option<PathBuf>, String> {
        if Instant::now() >= deadline {
            return Err("sidekick checkout resolution exceeded its deadline".into());
        }
        let key = (directory.to_path_buf(), query);
        if let Some(path) = self.paths.get(&key) {
            return Ok(path.clone());
        }
        if !directory.is_dir() {
            return Ok(None);
        }
        let mut retried = false;
        let path = loop {
            let mut command = crate::git_policy::operation_command(
                directory,
                self.git.as_os_str(),
                "rev-parse".as_ref(),
            )?;
            command.args([
                "--no-optional-locks",
                "rev-parse",
                "--path-format=absolute",
                query,
            ]);
            let output = crate::bounded_process::run_bounded_output(
                command,
                None,
                deadline,
                CHECKOUT_OUTPUT_CAP,
                CHECKOUT_STDERR_CAP,
            )
            .map_err(|error| {
                tracing::warn!(directory = %directory.display(), query, %error, "sidekick couldn't run git to check whether a folder is a checkout");
                CHECKOUT_LOOKUP_FAILED.to_owned()
            })?;
            if output.status.is_some_and(|status| status.success()) {
                break Some(PathBuf::from(
                    String::from_utf8_lossy(&output.stdout).trim(),
                ))
                .filter(|path| !path.as_os_str().is_empty());
            }
            let stderr = String::from_utf8_lossy(&output.stderr);
            tracing::warn!(directory = %directory.display(), query, %stderr, "git rev-parse failed while checking a sidekick root");
            let cause = stderr
                .lines()
                .next()
                .filter(|line| !line.is_empty())
                .unwrap_or(CHECKOUT_LOOKUP_FAILED);
            if output.status.is_none() || retried {
                return Err(cause.into());
            }
            // Git can fail to read a new worktree even after its .git file appears.
            if !has_git_marker(directory) {
                return Ok(None);
            }
            if Instant::now() + CHECKOUT_RETRY_DELAY >= deadline {
                return Err(cause.into());
            }
            std::thread::sleep(CHECKOUT_RETRY_DELAY);
            retried = true;
        };
        // A directory can become a checkout while this call is running.
        if path.is_some() {
            self.paths.insert(key, path.clone());
        }
        // Queries from a checkout's subdirectory and its toplevel share the
        // same toplevel, so later phases need not probe the root again.
        if query == "--show-toplevel" {
            if let Some(root) = &path {
                self.paths.insert((root.clone(), query), path.clone());
            }
        }
        Ok(path)
    }

    /// The Git top level, if the directory is in a checkout.
    pub fn checkout(
        &mut self,
        directory: &Path,
        deadline: Instant,
    ) -> Result<Option<PathBuf>, String> {
        self.git_path(directory, "--show-toplevel", deadline)
            .map(|root| root.map(|root| root.canonicalize().unwrap_or(root)))
    }

    pub fn binding(&mut self, directory: &Path, deadline: Instant) -> Result<PathBuf, String> {
        let root = self
            .git_path(directory, "--show-toplevel", deadline)?
            .unwrap_or_else(|| directory.to_path_buf());
        Ok(root.canonicalize().unwrap_or(root))
    }

    pub fn primary(&mut self, directory: &Path, deadline: Instant) -> Result<PathBuf, String> {
        let root = self.binding(directory, deadline)?;
        let common = self.git_path(&root, "--git-common-dir", deadline)?;
        Ok(common
            .filter(|path| path.file_name().is_some_and(|name| name == ".git"))
            .and_then(|path| path.parent().map(Path::to_path_buf))
            .unwrap_or(root))
    }
}

fn has_git_marker(directory: &Path) -> bool {
    const GITDIR_PREFIX: &[u8; 7] = b"gitdir:";
    let directory = directory
        .canonicalize()
        .unwrap_or_else(|_| directory.to_path_buf());
    directory.ancestors().any(|ancestor| {
        let marker = ancestor.join(".git");
        let Ok(metadata) = fs::metadata(&marker) else {
            return false;
        };
        let mut prefix = [0; GITDIR_PREFIX.len()];
        metadata.is_dir()
            || (metadata.is_file()
                && File::open(marker)
                    .and_then(|mut file| file.read_exact(&mut prefix))
                    .is_ok()
                && prefix == *GITDIR_PREFIX)
    })
}

/// A registered project checkout the caller's workspace holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RosterEntry {
    pub name: String,
    pub root: PathBuf,
}

/// The admission check that refused an explicit task root. A roster miss keeps
/// both checkout identities so registry diagnostics also recognize worktrees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionRefusal {
    InvalidDirectory,
    NotCheckout,
    TooWide,
    Subdirectory { checkout: PathBuf },
    CheckoutLookupFailed(String),
    NotInRoster { checkout: PathBuf, primary: PathBuf },
}

impl AdmissionRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotCheckout => "root_not_checkout",
            Self::CheckoutLookupFailed(_) => "root_lookup_unavailable",
            _ => "root_not_admitted",
        }
    }
}

/// The default caller binding and registered roots an explicit task may select.
#[derive(Debug, Clone)]
pub struct Admission {
    caller_directory: PathBuf,
    registered: Vec<PathBuf>,
    home: Option<PathBuf>,
    resolver: Arc<Mutex<CheckoutResolver>>,
    deadline: Option<Instant>,
}

impl Admission {
    /// Resolve the caller binding without interpreting task text.
    pub fn new(caller_directory: &Path, roster: &[RosterEntry], home: Option<PathBuf>) -> Self {
        let mut admission = Self::with_resolver(
            caller_directory,
            roster,
            home,
            Arc::new(Mutex::new(CheckoutResolver::default())),
            Instant::now() + CHECKOUT_TIMEOUT,
        );
        admission.deadline = None;
        admission
    }

    pub fn with_resolver(
        caller_directory: &Path,
        roster: &[RosterEntry],
        home: Option<PathBuf>,
        resolver: Arc<Mutex<CheckoutResolver>>,
        call_deadline: Instant,
    ) -> Self {
        let deadline = CheckoutResolver::deadline(call_deadline);
        let mut facts = resolver.lock().unwrap_or_else(|e| e.into_inner());
        let caller_directory = facts
            .binding(caller_directory, deadline)
            .unwrap_or_else(|_| caller_directory.to_path_buf());
        let mut unique: Vec<PathBuf> = Vec::new();
        for checkout in roster
            .iter()
            .filter_map(|entry| entry.root.canonicalize().ok())
        {
            if !unique.iter().any(|seen| same_directory(seen, &checkout)) {
                unique.push(checkout);
            }
        }
        drop(facts);
        Self {
            caller_directory,
            registered: unique,
            home,
            resolver,
            deadline: Some(call_deadline),
        }
    }

    /// An explicit root must be a whole registered checkout or its linked
    /// worktree. A subdirectory never widens or silently changes the binding.
    pub fn admit(&self, root: Option<&str>) -> Result<PathBuf, AdmissionRefusal> {
        let Some(root) = root else {
            return Ok(self.caller_directory.clone());
        };
        let path = Path::new(root);
        if !path.is_absolute() || !path.is_dir() {
            return Err(AdmissionRefusal::InvalidDirectory);
        }
        let path = path
            .canonicalize()
            .map_err(|_| AdmissionRefusal::InvalidDirectory)?;
        if super::caller_directory_refusal(&path, self.home.as_deref()).is_some() {
            return Err(AdmissionRefusal::TooWide);
        }
        let deadline = self
            .deadline
            .map(CheckoutResolver::deadline)
            .unwrap_or_else(|| Instant::now() + CHECKOUT_TIMEOUT);
        let mut resolver = self.resolver.lock().unwrap_or_else(|e| e.into_inner());
        let checkout = resolver
            .checkout(&path, deadline)
            .map_err(AdmissionRefusal::CheckoutLookupFailed)?
            .ok_or(AdmissionRefusal::NotCheckout)?;
        if !same_directory(&path, &checkout) {
            return Err(AdmissionRefusal::Subdirectory { checkout });
        }
        let primary = resolver
            .primary(&checkout, deadline)
            .map_err(AdmissionRefusal::CheckoutLookupFailed)?;
        if self.registered.iter().any(|admitted| {
            registered_checkout_matches(admitted, &checkout, |root, _| {
                same_directory(root, &primary)
            })
        }) {
            Ok(checkout)
        } else {
            Err(AdmissionRefusal::NotInRoster { checkout, primary })
        }
    }
}

/// A task reads only the checkout it is bound at. When its reader was refused
/// paths that lie in another registered checkout of the caller's workspace,
/// the note names each such checkout and how to resend the task there, so the
/// caller can fix the request in one step. Paths outside every registered
/// checkout, and paths inside the bound checkout, give no note.
pub fn sibling_root_note(
    binding: &Path,
    refused: &[PathBuf],
    roster: &[RosterEntry],
) -> Option<String> {
    let binding = binding
        .canonicalize()
        .unwrap_or_else(|_| binding.to_path_buf());
    let roots: Vec<(PathBuf, &RosterEntry)> = roster
        .iter()
        .filter_map(|entry| Some((entry.root.canonicalize().ok()?, entry)))
        .collect();
    let mut found: Vec<(&RosterEntry, &Path, Option<&Path>)> = Vec::new();
    for path in refused {
        let physical = physical_path(path);
        if physical.starts_with(&binding) {
            continue;
        }
        // The deepest registered checkout holding the path: a checkout may
        // sit inside another one's directory.
        let Some((_, entry)) = roots
            .iter()
            .filter(|(root, _)| physical.starts_with(root))
            .max_by_key(|(root, _)| root.components().count())
        else {
            continue;
        };
        let local = local_path_for_sibling(&binding, path);
        if let Some((_, seen, seen_local)) =
            found.iter_mut().find(|(seen, ..)| seen.root == entry.root)
        {
            if seen_local.is_none() && local.is_some() {
                *seen = path;
                *seen_local = local;
            }
        } else {
            found.push((entry, path, local));
        }
    }
    if found.is_empty() {
        return None;
    }
    let lines: Vec<String> = found
        .iter()
        .map(|(entry, path, local)| {
            let mut note = format!(
                "Not settled from this checkout: this task reads only {}, so its reader was refused {}, which is in the registered checkout {} ({}). Resend the task with root: \"{}\" to read it.",
                binding.display(),
                path.display(),
                entry.root.display(),
                entry.name,
                entry.root.display()
            );
            if let Some(local) = local {
                note.push_str(&format!(
                    " This checkout also has `{}`. If that is the file you meant, ask for it by that relative path.",
                    local.display()
                ));
            }
            note
        })
        .collect();
    Some(lines.join("\n"))
}

/// A worktree's parent can contain a symlink to a sibling checkout. Check
/// whether the same relative path names a regular file inside the worktree.
fn local_path_for_sibling<'a>(binding: &Path, refused: &'a Path) -> Option<&'a Path> {
    let relative = refused.strip_prefix(binding.parent()?).ok()?;
    let local = binding.join(relative).canonicalize().ok()?;
    (local.starts_with(binding) && local.is_file()).then_some(relative)
}

/// `path` with its longest existing ancestor resolved through symlinks, so a
/// missing file still compares against canonical checkout roots.
fn physical_path(path: &Path) -> PathBuf {
    let mut probe = path;
    loop {
        if let Ok(resolved) = probe.canonicalize() {
            return match path.strip_prefix(probe) {
                Ok(rest) if !rest.as_os_str().is_empty() => resolved.join(rest),
                _ => resolved,
            };
        }
        match probe.parent() {
            Some(parent) => probe = parent,
            None => return path.to_path_buf(),
        }
    }
}

/// Whether two paths name the same directory, looking through symlinks when
/// both exist (`/var` and `/private/var` on macOS).
pub fn same_directory(left: &Path, right: &Path) -> bool {
    prefrontal_process::paths_equal(left, right)
        || matches!(
            (left.canonicalize(), right.canonicalize()),
            (Ok(left), Ok(right)) if prefrontal_process::paths_equal(&left, &right)
        )
}

/// Match a whole checkout to a registered root or a verified linked checkout.
/// Callers choose how to verify links: dispatch must do it without running Git.
pub fn registered_checkout_matches(
    registered: &Path,
    checkout: &Path,
    linked: impl FnOnce(&Path, &Path) -> bool,
) -> bool {
    same_directory(registered, checkout) || linked(registered, checkout)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_test_support::ScratchDir;

    fn fake_git(scratch: &ScratchDir, script: &str) -> CheckoutResolver {
        let directory = scratch.path().canonicalize().unwrap();
        let git = prefrontal_test_support::write_fake_tool(
            &directory,
            "fake-git",
            format!("#!/bin/sh\nprintf '%s\\n' \"$*\" >> git-calls\n{script}\n"),
        )
        .unwrap();
        CheckoutResolver {
            git,
            ..Default::default()
        }
    }

    fn admission(caller: &ScratchDir, root: &Path, git: CheckoutResolver) -> Admission {
        Admission::with_resolver(
            caller.path(),
            &[RosterEntry {
                name: "checkout".into(),
                root: root.to_path_buf(),
            }],
            None,
            Arc::new(Mutex::new(git)),
            Instant::now() + CHECKOUT_TIMEOUT,
        )
    }

    const FAILING_GIT: &str = r#"
        printf 'fatal: could not read worktree metadata\nmore details\n' >&2
        exit 128
    "#;

    #[test]
    fn admission_retries_a_transient_worktree_lookup() {
        let caller = ScratchDir::new("sidekick-checkout-caller");
        let target = ScratchDir::new("sidekick-fresh-worktree");
        let root = target.path().canonicalize().unwrap();
        fs::write(root.join(".git"), "gitdir: /worktrees/linked\n").unwrap();
        let git = fake_git(
            &caller,
            r#"
                case "$*" in
                    *--git-common-dir) printf '%s/.git\n' "$(pwd -W 2>/dev/null || pwd)"; exit ;;
                esac
                if [ ! -f .git ] || [ ! -f attempted ]; then
                    : > attempted
                    printf 'fatal: could not read worktree metadata\n' >&2
                    exit 128
                fi
                pwd -W 2>/dev/null || pwd
            "#,
        );
        let admission = admission(&caller, &root, git);
        assert_eq!(admission.admit(root.to_str()), Ok(root.clone()));
        let calls = fs::read_to_string(root.join("git-calls")).unwrap();
        assert_eq!(
            calls
                .lines()
                .filter(|line| line.ends_with("--show-toplevel"))
                .count(),
            2
        );
    }

    #[test]
    fn admission_reports_stderr_when_both_checkout_lookups_fail() {
        let caller = ScratchDir::new("sidekick-checkout-caller");
        let target = ScratchDir::new("sidekick-unreadable-checkout");
        let root = target.path();
        fs::create_dir(root.join(".git")).unwrap();
        let admission = admission(&caller, root, fake_git(&caller, FAILING_GIT));
        assert_eq!(
            admission.admit(root.to_str()),
            Err(AdmissionRefusal::CheckoutLookupFailed(
                "fatal: could not read worktree metadata".into()
            ))
        );
        let calls = fs::read_to_string(root.join("git-calls")).unwrap();
        assert_eq!(calls.lines().count(), 2);
    }

    #[test]
    fn admission_does_not_retry_without_a_git_marker() {
        let caller = ScratchDir::new("sidekick-checkout-caller");
        let target = ScratchDir::new("sidekick-not-a-checkout");
        let root = target.path();
        let admission = admission(&caller, root, fake_git(&caller, FAILING_GIT));
        assert_eq!(
            admission.admit(root.to_str()),
            Err(AdmissionRefusal::NotCheckout)
        );
        let calls = fs::read_to_string(root.join("git-calls")).unwrap();
        assert_eq!(calls.lines().count(), 1);
    }

    #[test]
    fn caller_binding_retries_when_an_ancestor_has_a_worktree_marker() {
        let target = ScratchDir::new("sidekick-caller-worktree");
        let root = target.path().canonicalize().unwrap();
        fs::write(root.join(".git"), "gitdir: /worktrees/linked\n").unwrap();
        let subdirectory = root.join("subdirectory");
        fs::create_dir(&subdirectory).unwrap();
        let mut git = fake_git(
            &target,
            r#"
                if [ ! -f attempted ]; then
                    : > attempted
                    printf 'fatal: could not read worktree metadata\n' >&2
                    exit 128
                fi
                cd .. && (pwd -W 2>/dev/null || pwd)
            "#,
        );
        assert_eq!(
            git.binding(&subdirectory, Instant::now() + CHECKOUT_TIMEOUT),
            Ok(root)
        );
        let calls = fs::read_to_string(subdirectory.join("git-calls")).unwrap();
        assert_eq!(calls.lines().count(), 2);
    }
}
