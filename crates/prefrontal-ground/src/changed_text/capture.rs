use super::git::Git;
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

#[cfg(test)]
mod tests;
mod worktree;

struct Plan {
    base: Option<ObjectPin>,
    tip: Option<ObjectPin>,
    tip_tree_id: Option<String>,
    diff: Vec<String>,
    whole: bool,
    worktree: bool,
    notes: Vec<String>,
}

fn plan(git: &Git<'_>, repo: &Repository, request: &Request) -> Result<Plan, Refusal> {
    let head = repo.head.id.as_ref().map(|id| ObjectPin {
        id: id.clone(),
        kind: ObjectKind::Commit,
    });
    let mut plan = Plan {
        base: head.clone(),
        tip: None,
        tip_tree_id: None,
        diff: vec!["diff".into()],
        whole: false,
        worktree: false,
        notes: Vec::new(),
    };
    match &request.subject {
        Subject::Staged => {
            plan.diff.push("--cached".into());
            if let Some(head) = head {
                plan.diff.push(head.id);
            }
        }
        Subject::Uncommitted => {
            plan.worktree = true;
            if let Some(head) = head {
                plan.diff.push(head.id);
            } else {
                plan.whole = true;
            }
        }
        Subject::Commit { revision, parent } => {
            let tip = git.object(revision)?;
            if tip.kind != ObjectKind::Commit {
                return Err(Refusal::new(
                    "commit_requires_commit",
                    format!("commit {revision:?} is a tree, not a commit"),
                ));
            }
            let listing =
                git.text(&["rev-list", "--parents", "--format=%T", "-n", "1", &tip.id])?;
            let mut lines = listing.lines();
            let parents = lines
                .next()
                .unwrap_or_default()
                .split_whitespace()
                .skip(2)
                .collect::<Vec<_>>();
            plan.tip_tree_id = lines.next().map(str::to_owned);
            let number = parent.unwrap_or(1);
            if number == 0 || (number > parents.len() && (!parents.is_empty() || number != 1)) {
                return Err(Refusal::new(
                    "parent",
                    format!("commit {revision:?} has no parent {number}"),
                ));
            }
            plan.base = parents.get(number - 1).map(|id| ObjectPin {
                id: (*id).into(),
                kind: ObjectKind::Commit,
            });
            if let Some(base) = &plan.base {
                plan.diff.extend([base.id.clone(), tip.id.clone()]);
            } else {
                plan.diff = vec![
                    "diff-tree".into(),
                    "--root".into(),
                    "--no-commit-id".into(),
                    "-r".into(),
                    tip.id.clone(),
                ];
            }
            plan.tip = Some(tip);
        }
        Subject::Range {
            from,
            to,
            merge_base,
        } => {
            let mut base = git.object(from)?;
            let tip = git.object(to)?;
            let commits = base.kind == ObjectKind::Commit && tip.kind == ObjectKind::Commit;
            if *merge_base && !commits {
                return Err(Refusal::new(
                    "merge_base_requires_commits",
                    format!("range {from}...{to} requires commits; a named endpoint is a tree"),
                ));
            }
            if commits {
                let ancestor = git.output(&["merge-base", "--is-ancestor", &base.id, &tip.id])?;
                if ancestor.status.code().is_none_or(|c| c > 1) {
                    return Err(Refusal::new("merge_base", "could not test range ancestry"));
                }
                if *merge_base || !ancestor.status.success() {
                    let merge = git.text(&["merge-base", &base.id, &tip.id]).map_err(|e| {
                        Refusal::new("merge_base", format!("range {from} and {to}: {e}"))
                    })?;
                    if *merge_base {
                        base = ObjectPin {
                            id: merge,
                            kind: ObjectKind::Commit,
                        };
                    } else {
                        plan.notes.push(format!(
                            "range from {from:?} is not an ancestor of {to:?}; merge base {merge}"
                        ));
                    }
                }
            }
            plan.diff.extend([base.id.clone(), tip.id.clone()]);
            plan.base = Some(base);
            plan.tip = Some(tip);
        }
        Subject::Files { revision } => {
            if request.paths.is_empty() {
                return Err(Refusal::new(
                    "paths_required",
                    "files subject requires non-empty paths",
                ));
            }
            plan.base = None;
            plan.whole = true;
            if let Some(revision) = revision {
                plan.tip = Some(git.object(revision)?);
            } else {
                plan.worktree = true;
            }
        }
    }
    if let Some(expect) = &request.expect {
        let tip = plan.tip.as_ref().ok_or_else(|| {
            Refusal::new(
                "expect_requires_commit",
                "expect.subject_line requires a commit tip",
            )
        })?;
        if tip.kind != ObjectKind::Commit {
            return Err(Refusal::new(
                "expect_requires_commit",
                "expect.subject_line is not valid with a tree tip",
            ));
        }
        let title = git.text(&["show", "--no-patch", "--format=%s", &tip.id])?;
        if title != expect.subject_line {
            return Err(Refusal::new(
                "subject_line_mismatch",
                format!("expected {:?}; actual {:?}", expect.subject_line, title),
            ));
        }
    }
    Ok(plan)
}

#[derive(Debug)]
struct Change {
    path: String,
    old_path: Option<String>,
    status: Status,
    binary: bool,
    additions: u64,
    deletions: u64,
    whole: bool,
}

fn diff(git: &Git<'_>, plan: &Plan, extra: &[&str]) -> Result<Vec<u8>, Refusal> {
    let mut args = plan.diff.iter().map(String::as_str).collect::<Vec<_>>();
    args.extend([
        "--no-ext-diff",
        "--no-textconv",
        "--no-color",
        "--no-relative",
        "--src-prefix=a/",
        "--dst-prefix=b/",
        "--ignore-submodules=none",
        "-M",
    ]);
    args.extend_from_slice(extra);
    git.bytes(&args)
}

fn scoped_diff(
    git: &Git<'_>,
    plan: &Plan,
    options: &[&str],
    scope: Option<&[&str]>,
) -> Result<Vec<u8>, Refusal> {
    match scope {
        None => diff(git, plan, options),
        Some([]) => Ok(Vec::new()),
        Some(paths) => {
            let mut args = options.to_vec();
            args.push("--");
            args.extend_from_slice(paths);
            diff(git, plan, &args)
        }
    }
}

/// The length of the raw rows (`:<modes> <ids> <status>`, then one path, or two of a rename)
/// that stand before the numstat rows in the output of `git diff --raw --numstat -z`.
fn raw_length(both: &[u8]) -> usize {
    let mut end = 0;
    while both.get(end) == Some(&b':') {
        let mut fields = both[end..].split_inclusive(|byte| *byte == 0);
        let header = fields.next().unwrap_or_default();
        let status = header.rsplit(|byte| *byte == b' ').next();
        let paths = if status.is_some_and(|status| status.starts_with(b"R")) {
            2
        } else {
            1
        };
        end += header.len() + fields.take(paths).map(<[u8]>::len).sum::<usize>();
    }
    end
}

fn changes(git: &Git<'_>, plan: &Plan, scope: Option<&[&str]>) -> Result<Vec<Change>, Refusal> {
    // One Git process gives both lists. With two, a `git add` in between put a new file
    // into the second list that the first one didn't have.
    let both = scoped_diff(
        git,
        plan,
        &["--raw", "--no-abbrev", "--numstat", "-z"],
        scope,
    )?;
    let (raw, numstat) = both.split_at(raw_length(&both));
    let stats = crate::git_numstat::parse(numstat)
        .map_err(|e| Refusal::new("git_parse", e))?
        .into_iter()
        .map(|s| (s.path.clone(), s))
        .collect::<BTreeMap<_, _>>();
    let mut fields = raw.split(|b| *b == 0).filter(|f| !f.is_empty());
    let mut result = Vec::new();
    while let Some(header) = fields.next() {
        let header = std::str::from_utf8(header).unwrap_or("");
        let status = header.split_whitespace().last().unwrap_or("");
        let first = super::git::path_text(
            fields
                .next()
                .ok_or_else(|| Refusal::new("git_parse", "raw diff lacks path"))?,
        )?;
        let (path, old_path) = if status.starts_with('R') {
            (
                super::git::path_text(
                    fields
                        .next()
                        .ok_or_else(|| Refusal::new("git_parse", "rename lacks destination"))?,
                )?,
                Some(first),
            )
        } else {
            (first, None)
        };
        let status = match status.as_bytes().first() {
            Some(b'A') => Status::A,
            Some(b'M') => Status::M,
            Some(b'D') => Status::D,
            Some(b'R') => Status::R,
            Some(b'T') => Status::T,
            _ => {
                return Err(Refusal::new(
                    "git_parse",
                    format!("unsupported diff status {status:?} at {path}"),
                ))
            }
        };
        let Some(stat) = stats.get(&path) else {
            // Without an index stat refresh, raw diff can report a worktree
            // modification whose content-aware numstat is actually unchanged.
            if status == Status::M {
                continue;
            }
            return Err(Refusal::new("git_parse", format!("no numstat for {path}")));
        };
        result.push(Change {
            path,
            old_path,
            status,
            binary: stat.binary,
            additions: stat.additions,
            deletions: stat.deletions,
            whole: false,
        });
    }
    Ok(result)
}

struct PathFilter<'a> {
    entry: &'a str,
    pattern: &'a str,
    glob: Option<glob::Pattern>,
}

impl<'a> PathFilter<'a> {
    fn new(entry: &'a str) -> Self {
        let pattern = entry.trim_end_matches('/').trim_start_matches("./");
        #[cfg(test)]
        tests::GLOB_COMPILATIONS.with(|count| count.set(count.get() + 1));
        Self {
            entry,
            pattern,
            glob: glob::Pattern::new(pattern).ok(),
        }
    }

    fn matches_all(&self) -> bool {
        self.pattern.is_empty() || self.pattern == "."
    }

    fn literal_matches(&self, path: &str) -> bool {
        path == self.pattern
            || path
                .strip_prefix(self.pattern)
                .is_some_and(|tail| tail.starts_with('/'))
    }

    fn matches(&self, path: &str) -> bool {
        self.matches_all()
            || self.literal_matches(path)
            || self.glob.as_ref().is_some_and(|p| {
                p.matches_with(
                    path,
                    glob::MatchOptions {
                        require_literal_separator: true,
                        require_literal_leading_dot: false,
                        case_sensitive: true,
                    },
                )
            })
    }
}

fn selected(filters: &[PathFilter<'_>], path: &str) -> bool {
    filters.is_empty() || filters.iter().any(|filter| filter.matches(path))
}

fn listing_pathspecs(filters: &[PathFilter<'_>]) -> BTreeSet<String> {
    let mut pathspecs = BTreeSet::new();
    for filter in filters {
        if filter.matches_all() {
            return BTreeSet::from([":(glob)**".into()]);
        }
        let pattern = filter.pattern;
        // Removing a leading "./" can expose a slash in a spelling like ".//file".
        // A rooted pattern cannot match the repository-relative paths from Git.
        if pattern.starts_with('/') {
            continue;
        }
        // A glob entry can also name a literal path or directory with metacharacters.
        if !pattern.contains('\0') {
            pathspecs.insert(format!(":(literal){pattern}"));
        }
        if filter.glob.is_none() || !pattern.contains(['*', '?', '[']) {
            continue;
        }
        if pattern.contains(['?', '[', '\\', '\0']) {
            // Git globs match bytes, not characters, and handle brackets and
            // backslashes differently. Search the literal directory prefix and
            // let the Rust matcher decide which of its files actually match.
            let prefix = pattern.split(['*', '?', '[', '\0']).next().unwrap();
            let Some((dir, _)) = prefix.rsplit_once('/') else {
                return BTreeSet::from([":(glob)**".into()]);
            };
            pathspecs.insert(format!(":(literal){dir}/"));
        } else {
            pathspecs.insert(format!(":(glob){pattern}"));
        }
    }
    pathspecs
}

fn capturable_path(path: &str) -> bool {
    // Saved sidekick answers are output, not review input, even when explicitly named.
    !path.starts_with(".cortexkit/sidekick-answers/")
}

fn whole_change(
    git: &Git<'_>,
    path: String,
    status: Status,
    worktree: bool,
    tip: Option<&FileIdentity>,
    tree: Option<&ObjectPin>,
) -> Result<Change, Refusal> {
    let mut binary = false;
    let mut additions = 0;
    if tip.is_some_and(|e| e.mode.starts_with("100")) {
        let args = if worktree {
            vec![
                "diff",
                "--no-index",
                "--no-ext-diff",
                "--no-textconv",
                "--numstat",
                "-z",
                "--",
                "/dev/null",
                &path,
            ]
        } else {
            Vec::new()
        };
        if worktree {
            let out = git.output(&args)?;
            if !matches!(out.status.code(), Some(0 | 1)) {
                return Err(Refusal::new(
                    "file_read",
                    format!("{path}: {}", String::from_utf8_lossy(&out.stderr)),
                ));
            }
            let stats =
                crate::git_numstat::parse(&out.stdout).map_err(|e| Refusal::new("git_parse", e))?;
            if let Some(stat) = stats.first() {
                binary = stat.binary;
                additions = stat.additions;
            }
        } else {
            // The empty tree is understood by Git without writing an object.
            // Numstat classifies binary content before core reads any bytes.
            let out = git.bytes(&[
                "diff",
                "--no-ext-diff",
                "--no-textconv",
                "--numstat",
                "-z",
                &empty_tree(git)?,
                &tree.unwrap().id,
                "--",
                &path,
            ])?;
            let stats =
                crate::git_numstat::parse(&out).map_err(|e| Refusal::new("git_parse", e))?;
            if let Some(stat) = stats.first() {
                binary = stat.binary;
                additions = stat.additions;
            }
        }
    }
    Ok(Change {
        path,
        old_path: None,
        status,
        binary,
        additions,
        deletions: 0,
        whole: true,
    })
}

fn empty_tree(git: &Git<'_>) -> Result<String, Refusal> {
    git.text(&["hash-object", "-t", "tree", "--stdin"])
}

/// Create a single immutable subject. No Git command here writes the index or
/// object database; even worktree identities use hash-object without `-w`.
pub fn capture(request: &Request, limits: CaptureLimits) -> Result<Capture, Refusal> {
    capture_impl(request, limits, None).map(|result| result.capture)
}

mod parts;
pub use parts::{ReviewCapture, ReviewPartLimits};

#[derive(Default)]
pub struct ReviewCaptureCache {
    // Adjacent commits share the previous tip as their first parent; retain one tree.
    tree: Option<(
        std::path::PathBuf,
        String,
        String,
        Arc<BTreeMap<String, FileIdentity>>,
    )>,
}

impl ReviewCaptureCache {
    fn trees(
        &mut self,
        git: &Git<'_>,
        plan: &Plan,
    ) -> Result<
        (
            Arc<BTreeMap<String, FileIdentity>>,
            Arc<BTreeMap<String, FileIdentity>>,
        ),
        Refusal,
    > {
        let base = match (&self.tree, &plan.base) {
            (Some((repo, _, commit, tree)), Some(pin)) if repo == git.0 && commit == &pin.id => {
                Arc::clone(tree)
            }
            _ => Arc::new(git.tree(plan.base.as_ref())?),
        };
        let tip = match (&self.tree, &plan.tip_tree_id) {
            (Some((repo, id, _, tree)), Some(tip_id)) if repo == git.0 && id == tip_id => {
                Arc::clone(tree)
            }
            _ => Arc::new(git.tree(plan.tip.as_ref())?),
        };
        if let (Some(pin), Some(id)) = (&plan.tip, &plan.tip_tree_id) {
            self.tree = Some((
                git.0.to_owned(),
                id.clone(),
                pin.id.clone(),
                Arc::clone(&tip),
            ));
        }
        Ok((base, tip))
    }
}

pub fn capture_for_review(
    request: &Request,
    limits: CaptureLimits,
    cache: &Mutex<ReviewCaptureCache>,
    parts: ReviewPartLimits,
) -> Result<ReviewCapture, Refusal> {
    capture_impl(request, limits, Some((cache, parts)))
}

fn capture_impl(
    request: &Request,
    limits: CaptureLimits,
    review_config: Option<(&Mutex<ReviewCaptureCache>, ReviewPartLimits)>,
) -> Result<ReviewCapture, Refusal> {
    super::git::checkpoint()?;
    let repository = super::git::repository(&request.repo)?;
    for path in &request.paths {
        if matches!(request.subject, Subject::Files { .. }) {
            let full = repository.toplevel.join(path);
            if full.exists() && !path.contains(['*', '?', '[']) {
                let owner = super::git::repository(&full.to_string_lossy())?;
                if owner.toplevel != repository.toplevel {
                    return Err(Refusal::new("path_repository_mismatch", format!(
                        "named file {path:?} belongs to repository {}, not {}; use its containing repository as repo and a path relative to that root",
                        owner.toplevel.display(), repository.toplevel.display()
                    )));
                }
            }
        }
        if path.is_empty()
            || std::path::Path::new(path).is_absolute()
            || std::path::Path::new(path)
                .components()
                .any(|p| matches!(p, std::path::Component::ParentDir))
        {
            return Err(Refusal::new(
                "paths",
                format!("paths entry must be toplevel-relative: {path:?}"),
            ));
        }
    }
    let filters = request
        .paths
        .iter()
        .map(|p| PathFilter::new(p))
        .collect::<Vec<_>>();
    let git = Git(&repository.toplevel);
    let mut plan = plan(&git, &repository, request)?;
    let review = review_config.is_some();
    let worktree_review = review && plan.worktree;
    let named_review = worktree_review && !filters.is_empty();
    let narrow_review = named_review && !filters.iter().any(PathFilter::matches_all);
    let in_scope = |p: &str| capturable_path(p) && selected(&filters, p);
    let select = narrow_review.then_some(&in_scope as &dyn Fn(&str) -> bool);
    let listing_scope = (!filters.is_empty() && plan.worktree).then(|| listing_pathspecs(&filters));
    let staged = matches!(request.subject, Subject::Staged);
    // Somebody may stage a file while this runs. Listing the untracked files
    // before the index shows it in at least one of the two; the other order
    // can miss it in both.
    let untracked = if plan.worktree || staged {
        git.other_paths(
            false,
            if named_review {
                listing_scope.as_ref()
            } else {
                None
            },
            select,
        )?
        .into_iter()
        .filter(|p| capturable_path(p))
        .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let ignored = if let Some(pathspecs) = &listing_scope {
        git.other_paths(true, Some(pathspecs), Some(&in_scope))?
    } else {
        Vec::new()
    };
    let index = if matches!(request.subject, Subject::Staged | Subject::Uncommitted) {
        let pathspecs = if narrow_review {
            listing_scope.as_ref()
        } else {
            None
        };
        git.index(pathspecs, select)?
    } else {
        BTreeMap::new()
    };
    let (base_tree, revision_tree) = if narrow_review {
        (
            Arc::new(git.tree_matching(plan.base.as_ref(), select)?),
            Arc::new(BTreeMap::new()),
        )
    } else if let Some((cache, _)) = review_config {
        let mut cache = cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.trees(&git, &plan)?
    } else {
        (
            Arc::new(git.tree(plan.base.as_ref())?),
            Arc::new(git.tree(plan.tip.as_ref())?),
        )
    };
    let tip_tree = if staged { &index } else { &*revision_tree };
    let mut tip_paths = BTreeSet::new();
    if plan.whole || !filters.is_empty() {
        tip_paths.extend(tip_tree.keys().cloned());
        if plan.worktree {
            if narrow_review {
                tip_paths.extend(index.keys().cloned());
            } else {
                tip_paths.extend(git.paths(&["ls-files", "--cached", "-z"])?);
            }
            tip_paths.extend(untracked.iter().chain(&ignored).cloned());
        }
        tip_paths.retain(|p| capturable_path(p));
    }
    // Expand globs to exact tracked paths for content-aware diffs. Git and the
    // Rust matcher disagree on some patterns. Literal directories can stay as
    // one argument instead of passing every descendant to Git.
    let tracked_scope = narrow_review.then(|| {
        base_tree
            .keys()
            .chain(index.keys())
            .map(String::as_str)
            .map(|path| {
                filters
                    .iter()
                    .find(|f| f.literal_matches(path))
                    .map_or(path, |f| f.pattern)
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    });
    let scope = tracked_scope.as_deref();
    let mut changes = if plan.whole {
        Vec::new()
    } else {
        changes(&git, &plan, scope)?
    };
    changes.retain(|c| capturable_path(&c.path));
    if plan.whole {
        for path in &tip_paths {
            super::git::checkpoint()?;
            if !selected(&filters, path) {
                continue;
            }
            let status = if ignored.contains(path) {
                Status::IgnoredNamed
            } else if untracked.contains(path) {
                Status::Untracked
            } else {
                Status::A
            };
            if worktree_review && matches!(status, Status::Untracked | Status::IgnoredNamed) {
                changes.push(worktree::untracked_change(path.clone(), status));
                continue;
            }
            let identity = if plan.worktree {
                git.worktree_identity(path)?
            } else {
                tip_tree.get(path).cloned()
            };
            if identity.is_none() {
                continue;
            }
            changes.push(whole_change(
                &git,
                path.clone(),
                status,
                plan.worktree,
                identity.as_ref(),
                plan.tip.as_ref(),
            )?);
        }
    } else if plan.worktree {
        for (paths, status) in [
            (&untracked, Status::Untracked),
            (&ignored, Status::IgnoredNamed),
        ] {
            for path in paths {
                super::git::checkpoint()?;
                if changes.iter().any(|c| c.path == *path) {
                    continue;
                }
                if worktree_review {
                    changes.push(worktree::untracked_change(path.clone(), status));
                    continue;
                }
                let identity = git.worktree_identity(path)?;
                changes.push(whole_change(
                    &git,
                    path.clone(),
                    status,
                    true,
                    identity.as_ref(),
                    None,
                )?);
            }
        }
    }
    changes.sort_by(|a, b| a.path.cmp(&b.path));
    let base_pin = if plan.base.is_none() && !matches!(request.subject, Subject::Files { .. }) {
        Some(ObjectPin {
            id: empty_tree(&git)?,
            kind: ObjectKind::Tree,
        })
    } else {
        plan.base.clone()
    };
    let mut result = Capture {
        pins: Pins {
            base: base_pin,
            tip: plan.tip.clone(),
            index: index
                .iter()
                .map(|(p, e)| (p.clone(), e.id.clone()))
                .collect(),
        },
        repository: repository.clone(),
        subject: request.subject.clone(),
        files: Vec::new(),
        named_paths: Vec::new(),
        unmatched_paths: Vec::new(),
        notes: Vec::new(),
        skipped_untracked: Vec::new(),
        unstaged_files: 0,
        staged_files: 0,
        untracked_files: untracked.len(),
        staged_differs: Vec::new(),
        kept_bytes: 0,
    };
    if let Some(note) = &result.repository.normalization {
        result.notes.push(note.clone());
    }
    result.notes.append(&mut plan.notes);
    if matches!(request.subject, Subject::Staged | Subject::Uncommitted) {
        let mut unstaged = vec!["diff", "--no-ext-diff", "--no-textconv", "--numstat", "-z"];
        if let Some(paths) = scope {
            unstaged.push("--");
            unstaged.extend_from_slice(paths);
        }
        if !matches!(scope, Some([])) {
            result.unstaged_files = crate::git_numstat::parse(&git.bytes(&unstaged)?)
                .map_err(|e| Refusal::new("git_parse", e))?
                .len();
        }
        let mut staged_plan = Plan {
            base: plan.base.clone(),
            tip: None,
            tip_tree_id: None,
            diff: vec!["diff".into(), "--cached".into()],
            whole: false,
            worktree: false,
            notes: Vec::new(),
        };
        if let Some(base) = &staged_plan.base {
            staged_plan.diff.push(base.id.clone());
        }
        let staged_changes = changes_for_counts(&git, &staged_plan, scope)?;
        result.staged_files = staged_changes.len();
        if matches!(request.subject, Subject::Uncommitted) {
            for path in staged_changes {
                let index_id = index.get(&path).map(|e| e.id.as_str());
                let base_id = base_tree.get(&path).map(|e| e.id.as_str());
                if worktree_review && index_id == base_id {
                    continue;
                }
                if worktree_review && index_id.is_none() {
                    if repository.toplevel.join(&path).symlink_metadata().is_ok() {
                        result.staged_differs.push(path);
                    }
                    continue;
                }
                let worktree = git.worktree_identity(&path)?;
                let work_id = worktree.as_ref().map(|e| e.id.as_str());
                if index_id != base_id && index_id != work_id {
                    result.staged_differs.push(path);
                }
            }
            if !result.staged_differs.is_empty() {
                result.notes.push(format!(
                    "staged_differs: {}",
                    result.staged_differs.join(", ")
                ));
            }
        }
    }
    let mut named_paths = BTreeSet::new();
    for filter in &filters {
        let selected = tip_paths
            .iter()
            .chain(changes.iter().map(|change| &change.path))
            .filter(|path| filter.matches(path))
            .cloned()
            .collect::<BTreeSet<_>>();
        if selected.is_empty() {
            named_paths.insert(filter.entry.to_owned());
        } else {
            named_paths.extend(selected);
        }
    }
    result.named_paths = named_paths.into_iter().collect();
    // Each literal entry is reported at most once, even when the caller repeats it.
    let mut reported = BTreeSet::new();
    for filter in &filters {
        let pattern = filter.entry;
        if !reported.insert(pattern) {
            continue;
        }
        if !changes.iter().any(|c| filter.matches(&c.path)) {
            let basename = pattern.rsplit('/').next().unwrap_or(pattern);
            result.unmatched_paths.push(UnmatchedPath {
                path: pattern.to_owned(),
                exists_at_tip: tip_paths.iter().any(|p| {
                    filter.matches(p)
                        && (!plan.worktree || result.repository.toplevel.join(p).exists())
                }),
                candidates: changes
                    .iter()
                    .filter(|c| c.path.rsplit('/').next() == Some(basename))
                    .map(|c| c.path.clone())
                    .collect(),
            });
        }
    }
    // Blob sizes do not determine review eligibility: a small edit in a large
    // file needs only its immutable hunk context retained.
    let git = Git(&repository.toplevel);
    let mut identities = Vec::new();
    for change in &changes {
        super::git::checkpoint()?;
        let old = change.old_path.as_deref().unwrap_or(&change.path);
        let base = base_tree.get(old).cloned();
        let tip = if worktree_review
            && matches!(change.status, Status::Untracked | Status::IgnoredNamed)
        {
            None
        } else if plan.worktree {
            let identity = git.worktree_identity(&change.path);
            if named_review
                && change.status != Status::D
                && match &identity {
                    Ok(tip) => tip.is_none(),
                    Err(_) => repository
                        .toplevel
                        .join(&change.path)
                        .symlink_metadata()
                        .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
                }
            {
                return Err(worktree::named_disappeared(&change.path));
            }
            identity?
        } else {
            tip_tree.get(&change.path).cloned()
        };
        let scoped = selected(&filters, &change.path);
        identities.push((base, tip, scoped));
    }
    let mut review_parts = review_config.map(|(_, parts)| parts::Collector::new(limits, parts));
    for (change, (base, tip, scoped)) in changes.into_iter().zip(identities) {
        super::git::checkpoint()?;
        let untracked = if worktree_review
            && matches!(change.status, Status::Untracked | Status::IgnoredNamed)
        {
            match worktree::Untracked::open(git.0, &change.path) {
                Ok(source) => Some(source),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if named_review {
                        return Err(worktree::named_disappeared(&change.path));
                    }
                    result.skipped_untracked.push(change.path);
                    continue;
                }
                Err(e) => return Err(Refusal::new("file_read", format!("{}: {e}", change.path))),
            }
        } else {
            None
        };
        let mut file = capture_file(
            &git,
            request,
            &plan,
            change,
            base,
            tip,
            scoped,
            limits.per_file_bytes,
            review,
            untracked,
            named_review,
        )?;
        if file.capture == CaptureState::IdOnly
            && file.disposition == Disposition::HasCommentOrProseHunks
        {
            result.notes.push(format!("{}: changed hunks and enclosing context exceed the {}-byte per-file budget or the {}-byte single-line limit", file.path, limits.per_file_bytes, MAX_CAPTURE_LINE_BYTES));
        }
        if let Some(parts) = &mut review_parts {
            parts.push(&mut result, file);
            continue;
        }
        if result.kept_bytes.saturating_add(file.retained_bytes()) > limits.total_bytes {
            // Complete file copies are optional lookup conveniences. When the
            // total text cap is reached, keep changed hunks and their context
            // before refusing the file.
            file.compact();
            for earlier in &mut result.files {
                earlier.compact();
            }
            result.kept_bytes = result.files.iter().map(CapturedFile::retained_bytes).sum();
        }
        result.kept_bytes = result.kept_bytes.saturating_add(file.retained_bytes());
        if result.kept_bytes > limits.total_bytes {
            return Err(Refusal::new(
                "total_capture_limit",
                format!(
                    "total capture bytes {} exceed cap {}; retained files: {}; narrow paths or split the subject",
                    result.kept_bytes, limits.total_bytes,
                    result.files.iter().map(|f| f.path.as_str()).chain(std::iter::once(file.path.as_str())).collect::<Vec<_>>().join(", ")
                ),
            ));
        }
        result.files.push(file);
    }
    if result.files.is_empty() {
        result.notes.push(if staged {
            format!(
                "index empty; {} unstaged files differ from the index; {} untracked files; HEAD={}",
                result.unstaged_files,
                result.untracked_files,
                result.repository.head.id.as_deref().unwrap_or("unborn")
            )
        } else {
            "subject has no changed files".into()
        });
    }
    Ok(match review_parts {
        Some(parts) => parts.finish(result),
        None => ReviewCapture {
            capture: result,
            parts: Vec::new(),
            byte_overflow: None,
        },
    })
}

#[derive(Default)]
struct ReviewOverflow {
    bytes: u64,
    contributors: usize,
    largest: Vec<(std::cmp::Reverse<u64>, String)>,
}

impl ReviewOverflow {
    fn record(&mut self, path: &str, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        self.contributors += 1;
        let entry = (std::cmp::Reverse(bytes), path.to_owned());
        let index = self.largest.partition_point(|other| other < &entry);
        if index < 20 {
            self.largest.insert(index, entry);
            self.largest.truncate(20);
        }
    }

    fn refuse(self, cap: u64) -> Refusal {
        let rows = self
            .largest
            .iter()
            .map(|(bytes, path)| format!("{path:?}: {} bytes", bytes.0))
            .collect::<Vec<_>>()
            .join("\n");
        let others = self.contributors - self.largest.len();
        let more = if others == 0 {
            String::new()
        } else {
            format!("\nand {others} more.")
        };
        Refusal::new(
            "total_capture_limit",
            format!(
                "the changed files add up to {} bytes, over the {cap}-byte review limit. Largest files:\n{rows}{more}\nNarrow the review with `files: [...]`, or send one review per directory.",
                self.bytes,
            ),
        )
    }
}

fn changes_for_counts(
    git: &Git<'_>,
    plan: &Plan,
    scope: Option<&[&str]>,
) -> Result<Vec<String>, Refusal> {
    Ok(scoped_diff(git, plan, &["--name-only", "-z"], scope)?
        .split(|b| *b == 0)
        .filter(|s| !s.is_empty())
        .map(super::git::path_text)
        .collect::<Result<_, _>>()?)
}

fn capture_file(
    git: &Git<'_>,
    request: &Request,
    plan: &Plan,
    mut change: Change,
    base: Option<FileIdentity>,
    mut tip: Option<FileIdentity>,
    scoped: bool,
    per_file_cap: u64,
    review: bool,
    untracked: Option<worktree::Untracked>,
    named_review: bool,
) -> Result<CapturedFile, Refusal> {
    let prefix = untracked.as_ref().map(|source| source.prefix.as_slice());
    let mut untracked_generated = None;
    if let Some(source) = &untracked {
        tip = Some(source.identity.clone());
        if source.identity.mode.starts_with("100") {
            let (binary, generated) = git.untracked_attributes(&change.path)?;
            change.binary = binary.unwrap_or_else(|| source.prefix.contains(&0));
            untracked_generated = Some(generated);
        }
    }
    let named = matches!(request.subject, Subject::Files { .. });
    let fast_data = !named
        && if review {
            super::detect::review_data_path(&change.path)
        } else {
            super::detect::named_data(&change.path)
        };
    let regular = tip.as_ref().is_none_or(|e| e.mode.starts_with("100"));
    let generated = if !named
        && scoped
        && !change.binary
        && change.status != Status::D
        && !(review && fast_data)
    {
        match untracked_generated {
            Some(generated) => generated,
            None => git.generated(&change.path, &request.subject, plan.tip.as_ref())?,
        }
    } else {
        false
    };
    let needs_detection = change.status != Status::D && scoped && !change.binary && regular;
    let prefix_marker = !named && prefix.is_some_and(super::detect::generated_marker);
    let prefix_supported = prefix.is_none_or(|bytes| super::detect::supported(&change.path, bytes));
    let keep = !change.binary
        && scoped
        && !(review && (fast_data || generated))
        && prefix.is_none_or(|_| prefix_supported && !fast_data && !generated && !prefix_marker)
        && [base.as_ref(), tip.as_ref()]
            .into_iter()
            .flatten()
            .all(|e| e.mode.starts_with("100"));
    // Detection reads eligible text once. Only the bounded hunk payload needs
    // to survive capture; lockfiles and binaries need no full text scan.
    let complete_versions_fit = base
        .as_ref()
        .map_or(0, |e| e.size)
        .saturating_add(tip.as_ref().map_or(0, |e| e.size))
        <= per_file_cap;
    let whole_untracked = untracked.is_some();
    let mut bytes = if let Some(source) = untracked {
        if keep {
            let bytes = source.read(&change.path)?;
            change.additions = bytes.split_inclusive(|b| *b == b'\n').count() as u64;
            Some(bytes)
        } else {
            None
        }
    } else if (keep && complete_versions_fit) || (needs_detection && !fast_data && !generated) {
        if let Some(identity) = &tip {
            Some(if plan.worktree {
                std::fs::read(git.0.join(&change.path)).map_err(|e| {
                    if named_review && e.kind() == std::io::ErrorKind::NotFound {
                        worktree::named_disappeared(&change.path)
                    } else {
                        Refusal::new("file_read", format!("{}: {e}", change.path))
                    }
                })?
            } else {
                git.bytes(&["cat-file", "blob", &identity.id])?
            })
        } else {
            None
        }
    } else {
        None
    };
    if plan.worktree {
        if let (Some(identity), Some(bytes)) = (&mut tip, &bytes) {
            identity.id = format!("blake3:{}", blake3::hash(bytes));
            identity.size = bytes.len() as u64;
        }
    }
    let complete_size = base.as_ref().map_or(0, |e| e.size).saturating_add(
        bytes
            .as_ref()
            .map_or_else(|| tip.as_ref().map_or(0, |e| e.size), |b| b.len() as u64),
    );
    let mut omitted_base_bytes = if review && keep && complete_size <= per_file_cap {
        base.as_ref()
            .filter(|e| e.mode.starts_with("100"))
            .map_or(0, |e| e.size)
    } else {
        0
    };
    let mut base_bytes = if !review && keep && complete_size <= per_file_cap {
        base.as_ref()
            .filter(|e| e.mode.starts_with("100"))
            .map(|e| git.bytes(&["cat-file", "blob", &e.id]))
            .transpose()?
    } else {
        None
    };
    let marker = if named || !needs_detection || (review && (fast_data || generated)) {
        false
    } else if let Some(bytes) = &bytes {
        super::detect::generated_marker(bytes)
    } else if !whole_untracked {
        generated_prefix(git, &change.path, plan.worktree, tip.as_ref())?
    } else {
        prefix_marker
    };
    let disposition;
    let mut hunks = Vec::new();
    let mut comment_lines = 0;
    if change.status == Status::D {
        disposition = Disposition::Deleted;
    } else if change.binary {
        disposition = Disposition::Binary;
    } else if !scoped {
        disposition = Disposition::OutsidePathsLimit;
    } else if !named && (generated || marker) {
        disposition = Disposition::Generated;
    } else if !named
        && (fast_data
            || super::detect::lock_or_data(&change.path, bytes.as_deref().unwrap_or_default()))
    {
        disposition = Disposition::LockOrData;
    } else if !regular
        || !super::detect::supported(&change.path, bytes.as_deref().unwrap_or_default())
    {
        disposition = if review && regular && complete_size > per_file_cap {
            Disposition::LockOrData
        } else {
            Disposition::UnsupportedType
        };
    } else {
        let text = bytes.as_deref().unwrap_or_default();
        let lines = if change.whole {
            (1..=text.split_inclusive(|b| *b == b'\n').count()).collect::<BTreeSet<_>>()
        } else {
            let old = change.old_path.as_deref().unwrap_or(&change.path);
            changed_lines(
                &diff(git, plan, &["--unified=0", "--", &change.path, old])?,
                &change.path,
            )?
        };
        let (spans, only_body_lines) = if review {
            super::detect::scan_changed(&change.path, text, request.include_strings, &lines)
        } else {
            (
                super::detect::scan(&change.path, text, request.include_strings),
                false,
            )
        };
        let comment_rows = spans.iter().map(|s| s.line).collect::<BTreeSet<_>>();
        let spans = spans
            .into_iter()
            .filter(|s| lines.contains(&s.line))
            .collect::<Vec<_>>();
        comment_lines = spans.iter().map(|s| s.line).collect::<BTreeSet<_>>().len();
        hunks = kept_hunks(&change.path, text, &lines, &comment_rows, spans);
        disposition = if !hunks.is_empty() {
            Disposition::HasCommentOrProseHunks
        } else if only_body_lines {
            Disposition::StringOrHeredocBodyOnly
        } else {
            Disposition::NoCommentOrProseChange
        };
    }
    let actual_size = bytes
        .as_ref()
        .map_or(0, |b| b.len() as u64)
        .saturating_add(base_bytes.as_ref().map_or(0, |b| b.len() as u64))
        .saturating_add(omitted_base_bytes);
    let lines = super::targets::lines(bytes.as_deref().unwrap_or_default());
    let rows = hunks
        .iter()
        .flat_map(|h| (h.start..=h.end).chain(h.heading))
        .collect::<BTreeSet<_>>();
    let payload_bytes = rows.iter().map(|n| lines[n - 1].len() as u64).sum::<u64>();
    let prose = super::detect::prose(&change.path, bytes.as_deref().unwrap_or_default());
    let line_limit = rows
        .iter()
        .all(|n| lines[n - 1].len() <= MAX_CAPTURE_LINE_BYTES);
    let excluded_review_data_bytes = (review
        && scoped
        && (fast_data
            || change.binary
            || matches!(
                disposition,
                Disposition::Generated | Disposition::LockOrData
            )))
    .then(|| {
        tip.as_ref()
            .or(base.as_ref())
            .map_or(0, |identity| identity.size)
    });
    let keep = keep
        && excluded_review_data_bytes.is_none()
        && line_limit
        && payload_bytes <= per_file_cap
        && (complete_size <= per_file_cap || !hunks.is_empty());
    // A reviewer reads only the changed comment and prose spans, so they set
    // the review size, not the context retained around them.
    let comment_bytes = hunks
        .iter()
        .flat_map(|h| &h.spans)
        .map(|s| s.end.saturating_sub(s.start) as u64)
        .sum::<u64>();
    let est_tokens = if keep { comment_bytes.div_ceil(4) } else { 0 };
    let mut context = BTreeMap::new();
    if keep && actual_size > per_file_cap {
        context = rows
            .into_iter()
            .map(|n| (n, lines[n - 1].to_vec()))
            .collect();
        bytes = None;
        base_bytes = None;
        omitted_base_bytes = 0;
    }
    let kept_hunks = hunks.len();
    if !keep {
        bytes = None;
        base_bytes = None;
        omitted_base_bytes = 0;
        hunks.clear();
    }
    Ok(CapturedFile {
        path: change.path,
        old_path: change.old_path,
        status: change.status,
        binary: change.binary,
        additions: change.additions,
        deletions: change.deletions,
        kept_hunks,
        comment_lines,
        est_tokens,
        capture: if keep {
            CaptureState::Kept
        } else {
            CaptureState::IdOnly
        },
        disposition,
        base,
        tip,
        hunks,
        excluded_review_data_bytes,
        base_bytes,
        omitted_base_bytes,
        bytes,
        context,
        prose,
    })
}

fn generated_prefix(
    git: &Git<'_>,
    path: &str,
    worktree: bool,
    tip: Option<&FileIdentity>,
) -> Result<bool, Refusal> {
    use std::io::{BufRead, BufReader};
    fn scan(reader: &mut impl BufRead) -> std::io::Result<bool> {
        let mut lines = 0;
        let mut matched = 0;
        let marker = b"@generated";
        loop {
            crate::call_keepalive::blocking::check()?;
            let buf = match reader.fill_buf() {
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                    ) =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                    continue;
                }
                result => result?,
            };
            if buf.is_empty() {
                return Ok(false);
            }
            let mut consumed = 0;
            for b in buf {
                consumed += 1;
                if *b == marker[matched] {
                    matched += 1;
                } else {
                    matched = usize::from(*b == b'@');
                }
                if matched == marker.len() {
                    return Ok(true);
                }
                if *b == b'\n' {
                    lines += 1;
                    if lines == 5 {
                        return Ok(false);
                    }
                }
            }
            reader.consume(consumed);
        }
    }
    if tip.is_none_or(|e| !e.mode.starts_with("100")) {
        return Ok(false);
    }
    if worktree {
        let file = std::fs::File::open(git.0.join(path))
            .map_err(|e| Refusal::new("file_read", e.to_string()))?;
        scan(&mut BufReader::new(file)).map_err(|e| Refusal::new("file_read", e.to_string()))
    } else {
        let mut child = git
            .command("cat-file")?
            .args(["cat-file", "blob", &tip.unwrap().id])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn_tree()
            .map_err(|e| Refusal::new("git_read", e.to_string()))?;
        let stdout = child.stdout().take().expect("piped git stdout");
        let result = crate::bounded_process::polling_reader(stdout)
            .and_then(|stdout| scan(&mut BufReader::new(stdout)))
            .map_err(|e| Refusal::new("git_read", e.to_string()));
        // The prefix is enough; do not drain a huge generated blob into memory.
        crate::bounded_process::kill_and_reap(child);
        result
    }
}

fn changed_lines(patch: &[u8], path: &str) -> Result<BTreeSet<usize>, Refusal> {
    let mut lines = BTreeSet::new();
    let mut next = None;
    let mut selected = false;
    let path_header = quoted_patch_path(path);
    for line in patch.split(|b| *b == b'\n') {
        if line.starts_with(b"diff --git ") {
            selected = false;
            next = None;
        } else if next.is_none() && line.starts_with(b"+++ ") {
            selected = line[4..].strip_suffix(b"\t").unwrap_or(&line[4..]) == path_header;
        } else if selected && line.starts_with(b"@@ ") {
            let header = std::str::from_utf8(line).unwrap_or("");
            let new = header
                .split_whitespace()
                .nth(2)
                .and_then(|s| s.strip_prefix('+'))
                .and_then(|s| s.split(',').next())
                .and_then(|s| s.parse::<usize>().ok())
                .ok_or_else(|| Refusal::new("git_parse", "invalid unified diff hunk"))?;
            next = Some(new);
        } else if let Some(number) = &mut next {
            if line.starts_with(b"+") {
                lines.insert(*number);
                *number += 1;
            } else if line.starts_with(b" ") {
                *number += 1;
            } else if line.starts_with(b"diff ") {
                next = None;
            }
        }
    }
    Ok(lines)
}

fn quoted_patch_path(path: &str) -> Vec<u8> {
    let bytes = format!("b/{path}").into_bytes();
    if !bytes
        .iter()
        .any(|b| *b < 32 || *b == 127 || matches!(*b, b'"' | b'\\'))
    {
        return bytes;
    }
    let mut result = vec![b'"'];
    for b in bytes {
        match b {
            b'"' | b'\\' => result.extend([b'\\', b]),
            7 => result.extend(b"\\a"),
            8 => result.extend(b"\\b"),
            b'\t' => result.extend(b"\\t"),
            b'\n' => result.extend(b"\\n"),
            11 => result.extend(b"\\v"),
            12 => result.extend(b"\\f"),
            b'\r' => result.extend(b"\\r"),
            0..=31 | 127 => result.extend(format!("\\{b:03o}").bytes()),
            _ => result.push(b),
        }
    }
    result.push(b'"');
    result
}

/// Lines of code context kept on either side of a changed comment line.
const CONTEXT_LINES: usize = 40;

/// Build kept hunks around the changed comment and prose spans. Overlapping or
/// adjacent context windows merge into one hunk.
fn kept_hunks(
    path: &str,
    bytes: &[u8],
    changed: &BTreeSet<usize>,
    comment_rows: &BTreeSet<usize>,
    spans: Vec<Span>,
) -> Vec<Hunk> {
    let lines = super::targets::lines(bytes);
    let prose = super::detect::prose(path, bytes);
    let headings = if prose {
        super::targets::markdown_headings(&lines)
    } else {
        BTreeSet::new()
    };
    // Each hunk also remembers the full context region it was clamped from.
    let mut hunks: Vec<(Hunk, usize, usize)> = Vec::new();
    for span in spans {
        let (start, end, region_start, region_end) = if prose {
            let (start, end) = paragraph(&lines, span.line, &headings);
            (start, end, start, end)
        } else {
            function_window(&lines, span.line, comment_rows)
        };
        if let Some((last, last_region_start, last_region_end)) = hunks.last_mut() {
            if start <= last.end + 1 {
                last.end = last.end.max(end);
                *last_region_start = (*last_region_start).min(region_start);
                *last_region_end = (*last_region_end).max(region_end);
                last.spans.push(span);
                continue;
            }
        }
        hunks.push((
            Hunk {
                start,
                end,
                heading: None,
                elided_before: 0,
                elided_after: 0,
                changed_lines: Vec::new(),
                spans: vec![span],
            },
            region_start,
            region_end,
        ));
    }
    hunks
        .into_iter()
        .map(|(mut hunk, region_start, region_end)| {
            hunk.changed_lines = changed.range(hunk.start..=hunk.end).copied().collect();
            hunk.elided_before = hunk.start - region_start.min(hunk.start);
            hunk.elided_after = region_end.max(hunk.end) - hunk.end;
            if prose && !headings.contains(&hunk.start) {
                hunk.heading = headings.range(..hunk.start).next_back().copied();
            }
            hunk
        })
        .collect()
}

fn blank(line: &[u8]) -> bool {
    line.iter().all(u8::is_ascii_whitespace)
}

/// The paragraph around `line`: the run of non-blank lines containing it. A
/// Markdown heading starts a new run, so a paragraph never swallows the next
/// section's heading.
fn paragraph(lines: &[&[u8]], line: usize, headings: &BTreeSet<usize>) -> (usize, usize) {
    let mut start = line;
    while start > 1 && !blank(lines[start - 2]) && !headings.contains(&start) {
        start -= 1;
    }
    let mut end = line;
    while end < lines.len() && !blank(lines[end]) && !headings.contains(&(end + 1)) {
        end += 1;
    }
    (start, end)
}

/// Git's default function-name rule (`diff -W` without a diff driver): a line
/// that begins with a letter, `_` or `$` starts a function.
fn function_line(line: &[u8]) -> bool {
    line.first()
        .is_some_and(|b| b.is_ascii_alphabetic() || matches!(*b, b'_' | b'$'))
}

/// Function context for the comment on `line`, clamped to `CONTEXT_LINES`
/// either side. Returns the clamped window and the unclamped function region.
///
/// A comment block sitting directly above a function line documents that
/// function, so its region is the comment block plus the following function
/// rather than the tail of the function before it.
fn function_window(
    lines: &[&[u8]],
    line: usize,
    comment_rows: &BTreeSet<usize>,
) -> (usize, usize, usize, usize) {
    let count = lines.len();
    let is_function = |l: usize| function_line(lines[l - 1]);
    let next = (line + 1..=count).find(|l| is_function(*l));
    let leads_function = next.is_some_and(|n| {
        (line + 1..n).all(|l| comment_rows.contains(&l) || blank(lines[l - 1]))
            && !is_function(line)
    });
    let (region_start, region_end) = if leads_function {
        let next = next.unwrap();
        let mut start = line;
        while start > 1 && comment_rows.contains(&(start - 1)) {
            start -= 1;
        }
        let end = (next + 1..=count)
            .find(|l| is_function(*l))
            .map_or(count, |l| l - 1);
        (start, end)
    } else {
        let start = (1..=line).rev().find(|l| is_function(*l)).unwrap_or(1);
        (start, next.map_or(count, |l| l - 1))
    };
    let start = region_start.max(line.saturating_sub(CONTEXT_LINES).max(1));
    let end = region_end.min(line + CONTEXT_LINES).max(line);
    (start, end, region_start, region_end.max(line))
}
