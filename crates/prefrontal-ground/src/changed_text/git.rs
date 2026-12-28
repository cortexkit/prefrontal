use super::*;
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

pub(super) struct Git<'a>(pub &'a Path);

#[cfg(any(test, feature = "test-support"))]
type ListingHook = Box<dyn FnOnce(&[u8]) + Send>;

#[cfg(any(test, feature = "test-support"))]
static UNTRACKED_LISTING_HOOKS: std::sync::Mutex<BTreeMap<PathBuf, ListingHook>> =
    std::sync::Mutex::new(BTreeMap::new());

#[cfg(any(test, feature = "test-support"))]
pub fn after_untracked_listing(root: &Path, hook: impl FnOnce(&[u8]) + Send + 'static) {
    let replaced = UNTRACKED_LISTING_HOOKS
        .lock()
        .unwrap()
        .insert(root.canonicalize().unwrap(), Box::new(hook));
    assert!(replaced.is_none());
}

#[cfg(test)]
pub(super) struct PathQuery {
    pub args: Vec<String>,
    pub entries: usize,
}

#[cfg(test)]
thread_local! {
    pub(super) static PATH_QUERIES: std::cell::RefCell<Vec<PathQuery>> = const { std::cell::RefCell::new(Vec::new()) };
    /// Runs once, right after the next index listing on this thread.
    pub(super) static AFTER_INDEX_LISTING: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    pub(super) static OBJECT_READS: std::cell::RefCell<Vec<Vec<String>>> = const { std::cell::RefCell::new(Vec::new()) };
}

impl Git<'_> {
    pub(super) fn command(&self, subcommand: &str) -> Result<prefrontal_process::Command, Refusal> {
        crate::git_policy::operation_command(self.0, OsStr::new("git"), OsStr::new(subcommand))
            .map_err(|error| Refusal::new("git_read", error))
    }

    // All capture plumbing uses the same read-only command boundary, including
    // revision resolution and no-index probes for untracked binary files.
    pub fn output(&self, args: &[&str]) -> Result<std::process::Output, Refusal> {
        #[cfg(test)]
        if matches!(
            args.first(),
            Some(&"ls-tree" | &"cat-file" | &"hash-object")
        ) || args.contains(&"--no-index")
        {
            OBJECT_READS.with(|reads| {
                reads
                    .borrow_mut()
                    .push(args.iter().map(|arg| (*arg).into()).collect())
            });
        }
        self.output_with_pathspec_magic(args, false)
    }

    fn output_with_pathspec_magic(
        &self,
        args: &[&str],
        pathspec_magic: bool,
    ) -> Result<std::process::Output, Refusal> {
        let mut command = self.command(args[0])?;
        if pathspec_magic {
            // The command policy defaults to literal paths. Scoped listings
            // need Git to interpret the pathspecs we generate.
            command.arg("--no-literal-pathspecs");
            for key in [
                "GIT_GLOB_PATHSPECS",
                "GIT_NOGLOB_PATHSPECS",
                "GIT_ICASE_PATHSPECS",
            ] {
                command.env_remove(key);
            }
        }
        command
            // diff's porcelain refresh is independent of optional locking on
            // some Git versions; a capture must leave stale stat data alone.
            .args(["-c", "diff.autoRefreshIndex=false"])
            .args(["-c", "core.quotePath=false"]);
        crate::git_policy::add_internal_args(&mut command, args.iter().map(OsStr::new));
        crate::call_keepalive::blocking::output(command)
            .map_err(|e| Refusal::new("git_read", format!("{}: {e}", self.0.display())))
    }

    pub fn bytes(&self, args: &[&str]) -> Result<Vec<u8>, Refusal> {
        Self::checked_stdout(args, self.output(args)?)
    }

    fn checked_stdout(args: &[&str], output: std::process::Output) -> Result<Vec<u8>, Refusal> {
        if !output.status.success() {
            return Err(Refusal::new(
                "git_read",
                format!(
                    "git {}: {}",
                    args.join(" "),
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            ));
        }
        Ok(output.stdout)
    }

    pub fn text(&self, args: &[&str]) -> Result<String, Refusal> {
        String::from_utf8(self.bytes(args)?)
            .map(|s| s.trim_end_matches('\n').to_owned())
            .map_err(|_| Refusal::new("non_utf8_path", "Git returned non-UTF-8 text"))
    }

    pub fn object(&self, revision: &str) -> Result<ObjectPin, Refusal> {
        let object = crate::git_input::resolve_treeish(self.0, revision)
            .map_err(|e| Refusal::new("revision", e))?;
        Ok(ObjectPin {
            id: object.id,
            kind: match object.kind {
                crate::git_input::GitObjectKind::Commit => ObjectKind::Commit,
                crate::git_input::GitObjectKind::Tree => ObjectKind::Tree,
                _ => unreachable!(),
            },
        })
    }

    pub fn tree(&self, pin: Option<&ObjectPin>) -> Result<BTreeMap<String, FileIdentity>, Refusal> {
        self.tree_matching(pin, None)
    }

    pub fn tree_matching(
        &self,
        pin: Option<&ObjectPin>,
        selected: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<BTreeMap<String, FileIdentity>, Refusal> {
        let Some(pin) = pin else {
            return Ok(BTreeMap::new());
        };
        let raw = if selected.is_some() {
            // Do not ask ls-tree for the size of blobs outside the review scope.
            self.bytes(&["ls-tree", "-r", "-z", &pin.id])?
        } else {
            self.bytes(&["ls-tree", "-r", "-l", "-z", &pin.id])?
        };
        let mut entries = BTreeMap::new();
        for record in raw.split(|b| *b == 0).filter(|r| !r.is_empty()) {
            checkpoint()?;
            let tab = record
                .iter()
                .position(|b| *b == b'\t')
                .ok_or_else(|| Refusal::new("git_parse", "ls-tree row lacks path"))?;
            let fields = std::str::from_utf8(&record[..tab])
                .unwrap_or("")
                .split_whitespace()
                .collect::<Vec<_>>();
            if fields.len() != if selected.is_some() { 3 } else { 4 } {
                return Err(Refusal::new("git_parse", "invalid ls-tree row"));
            }
            let Some(path) = matching_path(&record[tab + 1..], selected)? else {
                continue;
            };
            entries.insert(
                path,
                FileIdentity {
                    mode: fields[0].into(),
                    id: fields[2].into(),
                    size: fields.get(3).and_then(|s| s.parse().ok()).unwrap_or(0),
                },
            );
        }
        if selected.is_some() {
            let blobs = entries.values().filter(|e| e.mode != "160000");
            let sizes = self.blob_sizes(&blobs.map(|e| e.id.as_str()).collect::<Vec<_>>())?;
            for entry in entries.values_mut().filter(|e| e.mode != "160000") {
                entry.size = *sizes.get(&entry.id).ok_or_else(|| {
                    Refusal::new("git_parse", format!("no size for blob {}", entry.id))
                })?;
            }
        }
        Ok(entries)
    }

    pub fn index(
        &self,
        pathspecs: Option<&std::collections::BTreeSet<String>>,
        selected: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<BTreeMap<String, FileIdentity>, Refusal> {
        let raw = self
            .listing_bytes(vec!["ls-files", "-s", "-z"], pathspecs)?
            .1;
        #[cfg(test)]
        if let Some(hook) = AFTER_INDEX_LISTING.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        let mut rows = Vec::new();
        let mut conflicts = Vec::new();
        for record in raw.split(|b| *b == 0).filter(|r| !r.is_empty()) {
            checkpoint()?;
            let tab = record
                .iter()
                .position(|b| *b == b'\t')
                .ok_or_else(|| Refusal::new("git_parse", "ls-files row lacks path"))?;
            let fields = std::str::from_utf8(&record[..tab])
                .unwrap_or("")
                .split_whitespace()
                .collect::<Vec<_>>();
            if fields.len() != 3 {
                return Err(Refusal::new("git_parse", "invalid index row"));
            }
            let Some(path) = matching_path(&record[tab + 1..], selected)? else {
                continue;
            };
            if fields[2] != "0" {
                conflicts.push(path);
                continue;
            }
            rows.push((path, fields[0].to_owned(), fields[1].to_owned()));
        }
        conflicts.sort();
        conflicts.dedup();
        if !conflicts.is_empty() {
            return Err(Refusal::new(
                "unmerged_index",
                format!("unmerged paths: {}", conflicts.join(", ")),
            ));
        }
        let blobs = rows
            .iter()
            .filter(|(_, mode, _)| mode != "160000")
            .map(|(_, _, id)| id.as_str())
            .collect::<Vec<_>>();
        let sizes = self.blob_sizes(&blobs)?;
        rows.into_iter()
            .map(|(path, mode, id)| {
                let size = if mode == "160000" {
                    0
                } else {
                    *sizes.get(&id).ok_or_else(|| {
                        Refusal::new("git_parse", format!("no size for blob {id}"))
                    })?
                };
                Ok((path, FileIdentity { mode, id, size }))
            })
            .collect()
    }

    /// Sizes of many blobs from one `cat-file --batch-check` process. A
    /// process per blob costs milliseconds each, which on a large index made
    /// a single capture take minutes.
    fn blob_sizes(&self, ids: &[&str]) -> Result<BTreeMap<String, u64>, Refusal> {
        use std::io::Write;
        if ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let refusal =
            |e: std::io::Error| Refusal::new("git_read", format!("{}: {e}", self.0.display()));
        let mut command = self.command("cat-file")?;
        command.args(["cat-file", "--batch-check=%(objectname) %(objectsize)"]);
        let input = ids.iter().map(|id| format!("{id}\n")).collect::<String>();
        let output = match crate::call_keepalive::blocking::deadline() {
            Some(deadline) => crate::call_keepalive::blocking::supervised_output(
                command,
                Some(input.as_bytes()),
                Some(deadline),
            )
            .map_err(refusal)?,
            None => {
                let mut child = command
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .map_err(refusal)?;
                let mut stdin = child.stdin.take().expect("stdin is piped");
                // Git answers while it reads, so drain stdout while feeding stdin.
                let writer = std::thread::spawn(move || stdin.write_all(input.as_bytes()));
                let output = child.wait_with_output().map_err(refusal)?;
                writer
                    .join()
                    .map_err(|_| Refusal::new("git_read", "cat-file input writer panicked"))?
                    .map_err(refusal)?;
                output
            }
        };
        if !output.status.success() {
            return Err(Refusal::new(
                "git_read",
                format!(
                    "git cat-file --batch-check: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            ));
        }
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| {
                let (id, size) = line.split_once(' ').ok_or_else(|| {
                    Refusal::new("git_parse", format!("invalid batch-check row: {line}"))
                })?;
                let size = size
                    .parse()
                    .map_err(|_| Refusal::new("git_parse", format!("invalid blob size: {line}")))?;
                Ok((id.to_owned(), size))
            })
            .collect()
    }

    pub fn paths(&self, args: &[&str]) -> Result<Vec<String>, Refusal> {
        Self::listed_paths(args, &self.bytes(args)?)
    }

    pub fn other_paths(
        &self,
        ignored: bool,
        pathspecs: Option<&std::collections::BTreeSet<String>>,
        selected: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<String>, Refusal> {
        let mut args = vec!["ls-files", "--others", "--exclude-standard", "-z"];
        if ignored {
            args.insert(2, "--ignored");
        }
        let (args, bytes) = self.listing_bytes(args, pathspecs)?;
        #[cfg(any(test, feature = "test-support"))]
        if !ignored {
            let hook = UNTRACKED_LISTING_HOOKS.lock().unwrap().remove(self.0);
            if let Some(hook) = hook {
                hook(&bytes);
            }
        }
        Self::path_records(&args, &bytes)
            .filter_map(|path| matching_path(path, selected).transpose())
            .collect()
    }

    fn listing_bytes<'a>(
        &self,
        mut args: Vec<&'a str>,
        pathspecs: Option<&'a std::collections::BTreeSet<String>>,
    ) -> Result<(Vec<&'a str>, Vec<u8>), Refusal> {
        if let Some(pathspecs) = pathspecs {
            if pathspecs.is_empty() {
                return Ok((args, Vec::new()));
            }
            args.push("--");
            args.extend(pathspecs.iter().map(String::as_str));
        }
        let output = self.output_with_pathspec_magic(&args, pathspecs.is_some())?;
        let bytes = Self::checked_stdout(&args, output)?;
        Ok((args, bytes))
    }

    fn listed_paths(args: &[&str], bytes: &[u8]) -> Result<Vec<String>, Refusal> {
        Self::path_records(args, bytes).map(path_text).collect()
    }

    fn path_records<'a>(_args: &[&str], bytes: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
        let entries = bytes.split(|b| *b == 0).filter(|r| !r.is_empty());
        #[cfg(test)]
        PATH_QUERIES.with(|queries| {
            queries.borrow_mut().push(PathQuery {
                args: _args.iter().map(|arg| (*arg).to_owned()).collect(),
                entries: entries.clone().count(),
            });
        });
        entries
    }

    pub fn worktree_identity(&self, path: &str) -> Result<Option<FileIdentity>, Refusal> {
        let full = self.0.join(path);
        let meta = match std::fs::symlink_metadata(&full) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(Refusal::new("file_read", format!("{path}: {e}"))),
        };
        let mode = if meta.file_type().is_symlink() {
            "120000"
        } else if meta.is_dir() {
            "160000"
        } else if executable(&meta) {
            "100755"
        } else {
            "100644"
        };
        let id = if mode == "160000" {
            String::new()
        } else if mode == "120000" {
            // Never follow a symlink outside the selected checkout.
            let target =
                std::fs::read_link(&full).map_err(|e| Refusal::new("file_read", e.to_string()))?;
            format!(
                "blake3:{}",
                blake3::hash(target.as_os_str().as_encoded_bytes())
            )
        } else {
            self.text(&["hash-object", "--no-filters", "--", path])?
        };
        Ok(Some(FileIdentity {
            id,
            size: meta.len(),
            mode: mode.into(),
        }))
    }

    pub fn generated(
        &self,
        path: &str,
        subject: &Subject,
        tip: Option<&ObjectPin>,
    ) -> Result<bool, Refusal> {
        let mut args = vec!["check-attr".to_owned(), "-z".into()];
        match subject {
            Subject::Staged => args.push("--cached".into()),
            // Git before 2.40 can't read the attributes of a revision. The index
            // has nearly always the same ones.
            Subject::Commit { .. }
            | Subject::Range { .. }
            | Subject::Files { revision: Some(_) }
                if !prefrontal_process::git_at_least(2, 40) =>
            {
                args.push("--cached".into())
            }
            Subject::Commit { .. }
            | Subject::Range { .. }
            | Subject::Files { revision: Some(_) } => {
                args.push(format!(
                    "--source={}",
                    tip.expect("revision subject has a tip").id
                ));
            }
            _ => {}
        }
        args.extend(["linguist-generated".into(), "--".into(), path.into()]);
        let raw = self.bytes(&args.iter().map(String::as_str).collect::<Vec<_>>())?;
        let value = raw.split(|b| *b == 0).nth(2).unwrap_or_default();
        Ok(is_generated(value))
    }

    pub fn untracked_attributes(&self, path: &str) -> Result<(Option<bool>, bool), Refusal> {
        let raw = self.bytes(&["check-attr", "-z", "diff", "linguist-generated", "--", path])?;
        let mut fields = raw.split(|b| *b == 0);
        let binary = match fields.nth(2).unwrap_or_default() {
            b"set" => Some(false),
            b"unset" => Some(true),
            b"unspecified" | b"" => None,
            driver => {
                let key = format!("diff.{}.binary", String::from_utf8_lossy(driver));
                let args = ["config", "--type=bool", "--get", &key];
                let output = self.output(&args)?;
                if output.status.code() == Some(1) {
                    None
                } else {
                    Some(Self::checked_stdout(&args, output)? == b"true\n")
                }
            }
        };
        Ok((binary, is_generated(fields.nth(2).unwrap_or_default())))
    }
}

fn is_generated(value: &[u8]) -> bool {
    !matches!(value, b"unspecified" | b"unset" | b"false" | b"")
}

fn matching_path(
    path: &[u8],
    selected: Option<&dyn Fn(&str) -> bool>,
) -> Result<Option<String>, Refusal> {
    if let Some(selected) = selected {
        Ok(std::str::from_utf8(path)
            .ok()
            .filter(|p| selected(p))
            .map(str::to_owned))
    } else {
        path_text(path).map(Some)
    }
}

pub(super) fn checkpoint() -> Result<(), Refusal> {
    crate::call_keepalive::blocking::check()
        .map_err(|e| Refusal::new("changed_text_interrupted", e.to_string()))
}

pub(super) fn executable(metadata: &std::fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        false
    }
}

pub(super) fn repository(input: &str) -> Result<Repository, Refusal> {
    let expanded = if input == "~" || input.starts_with("~/") {
        let home = crate::user_home()
            .ok_or_else(|| Refusal::new("repo", "The home directory is unavailable"))?;
        home.join(input.strip_prefix("~/").unwrap_or(""))
    } else {
        PathBuf::from(input)
    };
    if !expanded.is_absolute() {
        return Err(Refusal::new(
            "repo",
            format!("repo must be absolute: {input:?}"),
        ));
    }
    let mut candidate = expanded;
    let mut normalization = None;
    if !candidate.exists() {
        let text = candidate.to_string_lossy();
        if text.ends_with(['.', ',', ';', ':', ')']) {
            candidate = PathBuf::from(&text[..text.len() - 1]);
            normalization = Some(format!(
                "repo normalized {input:?} to {}",
                candidate.display()
            ));
        }
    }
    let real = candidate.canonicalize().map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            missing_repository(input, &candidate)
        } else {
            Refusal::new("missing_path", format!("repo {input:?}: {e}"))
        }
    })?;
    let directory = if real.is_file() {
        real.parent().unwrap()
    } else {
        real.as_path()
    };
    let git = Git(directory);
    let top = git.text(&["rev-parse", "--show-toplevel"]).map_err(|e| {
        Refusal::new(
            "non_checkout",
            format!("repo {input:?} is not a checkout: {e}"),
        )
    })?;
    let toplevel = PathBuf::from(top)
        .canonicalize()
        .map_err(|e| Refusal::new("repo", e.to_string()))?;
    let git = Git(&toplevel);
    let git_dir = git.text(&["rev-parse", "--absolute-git-dir"])?;
    let common_dir = git.text(&["rev-parse", "--path-format=absolute", "--git-common-dir"])?;
    let linked_worktree =
        PathBuf::from(git_dir).canonicalize().ok() != PathBuf::from(common_dir).canonicalize().ok();
    let id = git.output(&["rev-parse", "--verify", "HEAD"])?;
    let id = id
        .status
        .success()
        .then(|| String::from_utf8_lossy(&id.stdout).trim().to_owned());
    let branch = git.output(&["symbolic-ref", "--quiet", "--short", "HEAD"])?;
    let branch = if branch.status.success() {
        String::from_utf8_lossy(&branch.stdout).trim().to_owned()
    } else {
        "detached".into()
    };
    Ok(Repository {
        toplevel,
        linked_worktree,
        head: Head { id, branch },
        normalization,
    })
}

/// Most missing repo paths are a real checkout path with its tail cut off or
/// mistyped. Naming the sibling directories that start with the missing
/// component lets the caller retry with the full path. None is chosen
/// automatically: reviewing the wrong checkout costs more than one retry.
fn missing_repository(input: &str, path: &Path) -> Refusal {
    const LIMIT: usize = 5;
    let mut candidates = Vec::new();
    let mut missing = path;
    while let Some(parent) = missing.parent() {
        if parent.is_dir() {
            let prefix = missing
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            if let Ok(entries) = std::fs::read_dir(parent) {
                candidates = entries
                    .filter_map(Result::ok)
                    .filter(|entry| entry.path().is_dir())
                    .filter_map(|entry| entry.file_name().into_string().ok())
                    .filter(|name| !prefix.is_empty() && name.starts_with(&prefix))
                    .map(|name| parent.join(name).to_string_lossy().into_owned())
                    .collect();
            }
            break;
        }
        missing = parent;
    }
    candidates.sort();
    candidates.truncate(LIMIT);
    let found = if candidates.is_empty() {
        "no directory there starts with it".to_owned()
    } else {
        format!(
            "existing directories that start with it: {}",
            candidates.join(", ")
        )
    };
    Refusal::new(
        "missing_path",
        format!("{input:?} doesn't exist: {found}. Give the repository's full path in `root`."),
    )
}

pub(super) fn path_text(raw: &[u8]) -> Result<String, Refusal> {
    std::str::from_utf8(raw).map(str::to_owned).map_err(|_| {
        Refusal::new(
            "non_utf8_path",
            "The path of a changed file isn't valid UTF-8, so this change can't be reviewed.",
        )
    })
}
