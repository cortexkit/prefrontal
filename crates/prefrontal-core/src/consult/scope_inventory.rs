//! The scope the partition feasibility pass sizes.
//!
//! A consult is sized over what it asks about, never over the whole repository:
//! the commits of a range it names (`build_splitter_input_for_git_range`) or the
//! files it names (`build_splitter_input_for_named_files`). A consult that names
//! neither is not sized at all (`no_scope_named_decision`); its gatherer chooses
//! evidence within the package ceiling. The splitter never walks the filesystem
//! itself, and every builder here reads fixed inputs (commits, recorded sizes),
//! so the same scope yields the same plan digest across restarts.

use prefrontal_process::Command;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use super::splitter::{
    ChangedFileEdge, MonolithicAssessmentV1, MustLink, MustLinkReason, PartitionBackground,
    PartitionFileInput, PartitionFileStatus, PartitionPlanningDecision, PartitionScope,
    PartitionTunables, PathFamily, SplitterInput,
};

/// Default soft threshold fraction of the class package budget that triggers a split.
pub const DEFAULT_PARTITION_THRESHOLD: f64 = 0.85;
/// Plan-level partition cap; overridable via athena.partitioning.max_partitions.
pub const DEFAULT_MAX_PARTITIONS: usize = 4;
/// Hard per-partition file count before the splitter refuses a must-link closure.
pub const DEFAULT_MAX_FILES_PER_PARTITION: usize = 200;

/// A file a consult names for review, with its size and an identity for its
/// content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedScopeFile {
    pub path: String,
    pub bytes: u64,
    pub content_identity: String,
}

/// Build a splitter input over the files `base_sha..head_sha` changes, with
/// their real statuses. Ordinarily they count whole (deleted files at base).
/// With explicit includes, attachments count at their frozen sizes and other
/// changes count at their patch sizes, capped at the whole-file size. Unchanged
/// attachments are returned separately because every part receives them.
pub fn build_splitter_input_for_git_range(
    root: &Path,
    base_sha: &str,
    head_sha: &str,
    attachments: &[NamedScopeFile],
    use_patch_sizes: bool,
    max_estimated_input_tokens: u64,
    max_partitions: usize,
) -> Result<(SplitterInput, PartitionBackground), String> {
    let changes = git_range_changes(root, base_sha, head_sha)?;
    let sizes = git_blob_sizes(
        root,
        &changes
            .iter()
            .map(|change| change.sized_blob.clone())
            .collect::<Vec<_>>(),
    )?;
    let mut remaining = BTreeMap::new();
    for file in attachments {
        remaining.entry(file.path.as_str()).or_insert(file);
    }
    let mut files = Vec::with_capacity(changes.len());
    for change in &changes {
        let attachment = remaining.remove(change.path.as_str());
        let whole_bytes = sizes.get(&change.sized_blob).copied().unwrap_or(0);
        let (bytes, identity) = match (use_patch_sizes, attachment) {
            (true, Some(file)) => (file.bytes, file.content_identity.clone()),
            (true, None) => (
                whole_bytes.min(git_patch_bytes(root, base_sha, head_sha, change)?),
                format!("blob:{}", change.sized_blob),
            ),
            (false, _) => (whole_bytes, format!("blob:{}", change.sized_blob)),
        };
        files.push(PartitionFileInput {
            path: change.path.clone(),
            status: change.status,
            estimated_input_tokens: estimate_tokens_from_bytes(bytes),
            content_identity: identity,
        });
    }
    let background = PartitionBackground {
        files: remaining.keys().map(|path| (*path).to_string()).collect(),
        estimated_input_tokens: remaining
            .values()
            .map(|file| estimate_tokens_from_bytes(file.bytes))
            .sum(),
    };
    let import_sources = changes
        .iter()
        .filter(|change| change.status != PartitionFileStatus::Deleted)
        .filter(|change| has_import_syntax(&change.path))
        .map(|change| change.sized_blob.clone())
        .collect::<Vec<_>>();
    let texts = git_blob_texts(root, &import_sources)?;
    let blob_of = changes
        .iter()
        .filter(|change| change.status != PartitionFileStatus::Deleted)
        .map(|change| (change.path.as_str(), change.sized_blob.as_str()))
        .collect::<BTreeMap<_, _>>();
    let changed_file_edges = import_edges(&files, |path| {
        blob_of.get(path).and_then(|blob| texts.get(*blob)).cloned()
    });
    let input = splitter_input(
        PartitionScope::GitRange {
            base_sha: base_sha.to_string(),
            head_sha: head_sha.to_string(),
        },
        files,
        changed_file_edges,
        max_estimated_input_tokens,
        max_partitions,
    );
    Ok((input, background))
}

/// Build a splitter input over the files a consult names (`evidence.include`
/// and files its prompt mentions), sized as recorded when the consult was
/// fired. They are not changes, so each is labelled modified. A path named
/// twice is sized once.
pub fn build_splitter_input_for_named_files(
    root: &Path,
    files: Vec<NamedScopeFile>,
    max_estimated_input_tokens: u64,
    max_partitions: usize,
) -> SplitterInput {
    let mut by_path = BTreeMap::new();
    for file in files {
        by_path.entry(file.path.clone()).or_insert(file);
    }
    let files = by_path
        .into_values()
        .map(|file| PartitionFileInput {
            path: file.path,
            status: PartitionFileStatus::Modified,
            estimated_input_tokens: estimate_tokens_from_bytes(file.bytes),
            content_identity: file.content_identity,
        })
        .collect::<Vec<_>>();
    let changed_file_edges =
        import_edges(&files, |path| std::fs::read_to_string(root.join(path)).ok());
    splitter_input(
        PartitionScope::FileList {
            paths: files.iter().map(|file| file.path.clone()).collect(),
        },
        files,
        changed_file_edges,
        max_estimated_input_tokens,
        max_partitions,
    )
}

/// Build a splitter input from an explicit file list (tests and diagnostic
/// callers that already know the fence).
pub fn build_splitter_input_from_files(
    files: Vec<PartitionFileInput>,
    max_estimated_input_tokens: u64,
    max_partitions: usize,
) -> SplitterInput {
    splitter_input(
        PartitionScope::FileList {
            paths: files.iter().map(|file| file.path.clone()).collect(),
        },
        files,
        Vec::new(),
        max_estimated_input_tokens,
        max_partitions,
    )
}

/// The planning decision for a consult that names neither a commit range nor
/// files: monolithic, with nothing sized. Splitting on the size of the whole
/// repository would fan a question about one change out into panels over
/// hundreds of unrelated files.
pub fn no_scope_named_decision(max_estimated_input_tokens: u64) -> PartitionPlanningDecision {
    PartitionPlanningDecision::Monolithic {
        assessment: MonolithicAssessmentV1::no_scope_named(
            ((max_estimated_input_tokens.max(1) as f64) * DEFAULT_PARTITION_THRESHOLD).floor()
                as u64,
        ),
    }
}

fn splitter_input(
    scope: PartitionScope,
    files: Vec<PartitionFileInput>,
    changed_file_edges: Vec<ChangedFileEdge>,
    max_estimated_input_tokens: u64,
    max_partitions: usize,
) -> SplitterInput {
    let path_families = path_families_from_paths(files.iter().map(|file| file.path.as_str()));
    let must_links = must_links_from_paths(files.iter().map(|file| file.path.as_str()));
    SplitterInput {
        scope,
        files,
        changed_file_edges,
        path_families,
        must_links,
        smallest_usable_capacity_tokens: max_estimated_input_tokens.max(1),
        tunables: PartitionTunables {
            partition_threshold: DEFAULT_PARTITION_THRESHOLD,
            max_partitions: max_partitions.max(2),
            max_files_per_partition: DEFAULT_MAX_FILES_PER_PARTITION,
            max_estimated_input_tokens: max_estimated_input_tokens.max(1),
        },
    }
}

/// One file a commit range changes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RangeChange {
    path: String,
    previous_path: Option<String>,
    status: PartitionFileStatus,
    /// The blob the file is sized from: its content at head, or at base for a
    /// deleted file.
    sized_blob: String,
}

/// The files `base..head` changes, from `git diff --raw`, which carries each
/// file's status and blob ids in one call. Renames are detected so a moved file
/// is one renamed entry, not a deletion plus an addition.
fn git_range_changes(root: &Path, base: &str, head: &str) -> Result<Vec<RangeChange>, String> {
    for (name, value) in [("base", base), ("head", head)] {
        if value.is_empty() || value.starts_with('-') {
            return Err(format!("invalid {name} commit {value:?}"));
        }
    }
    let output = run_git(
        root,
        &[
            "-c",
            "core.quotepath=false",
            "diff",
            "--raw",
            "-z",
            "--no-abbrev",
            "--no-ext-diff",
            "-M",
            base,
            head,
            "--",
        ],
        None,
    )?;
    parse_raw_diff(&output)
}

fn parse_raw_diff(output: &[u8]) -> Result<Vec<RangeChange>, String> {
    let mut fields = output
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty())
        .map(|field| String::from_utf8_lossy(field).into_owned());
    let mut changes = BTreeMap::new();
    while let Some(header) = fields.next() {
        let header = header
            .strip_prefix(':')
            .ok_or_else(|| format!("unexpected git diff --raw record {header:?}"))?;
        let parts = header.split_whitespace().collect::<Vec<_>>();
        let [_, _, old_blob, new_blob, status] = parts[..] else {
            return Err(format!("unexpected git diff --raw header {header:?}"));
        };
        let letter = status.chars().next().unwrap_or('M');
        let mut path = fields
            .next()
            .ok_or_else(|| format!("git diff --raw record {header:?} has no path"))?;
        let previous_path = if matches!(letter, 'R' | 'C') {
            let destination = fields
                .next()
                .ok_or_else(|| format!("git diff --raw rename {header:?} has no new path"))?;
            Some(std::mem::replace(&mut path, destination))
        } else {
            None
        };
        let status = match letter {
            'A' | 'C' => PartitionFileStatus::Added,
            'D' => PartitionFileStatus::Deleted,
            'R' => PartitionFileStatus::Renamed,
            _ => PartitionFileStatus::Modified,
        };
        let sized_blob = if status == PartitionFileStatus::Deleted {
            old_blob
        } else {
            new_blob
        };
        changes.insert(
            path.clone(),
            RangeChange {
                path,
                previous_path,
                status,
                sized_blob: sized_blob.to_string(),
            },
        );
    }
    Ok(changes.into_values().collect())
}

fn git_patch_bytes(
    root: &Path,
    base: &str,
    head: &str,
    change: &RangeChange,
) -> Result<u64, String> {
    let mut args = vec![
        "--literal-pathspecs",
        "diff",
        "--patch",
        "--unified=3",
        "--no-color",
        "--no-ext-diff",
        "--no-textconv",
        "-M",
        base,
        head,
        "--",
        &change.path,
    ];
    // Both names are needed for Git to emit a rename instead of an addition.
    args.extend(change.previous_path.as_deref());
    Ok(run_git(root, &args, None)?.len() as u64)
}

/// Each blob's size in bytes. A blob git does not have (a submodule commit)
/// is left out and counts as empty.
fn git_blob_sizes(root: &Path, blobs: &[String]) -> Result<BTreeMap<String, u64>, String> {
    if blobs.is_empty() {
        return Ok(BTreeMap::new());
    }
    let input = blobs
        .iter()
        .map(|blob| format!("{blob}\n"))
        .collect::<String>();
    let output = run_git(root, &["cat-file", "--batch-check"], Some(input.as_bytes()))?;
    Ok(String::from_utf8_lossy(&output)
        .lines()
        .filter_map(|line| {
            let parts = line.split_whitespace().collect::<Vec<_>>();
            match parts[..] {
                [blob, "blob", size] => Some((blob.to_string(), size.parse().ok()?)),
                _ => None,
            }
        })
        .collect())
}

/// The text of each blob, read in one `git cat-file --batch` call.
fn git_blob_texts(root: &Path, blobs: &[String]) -> Result<BTreeMap<String, String>, String> {
    if blobs.is_empty() {
        return Ok(BTreeMap::new());
    }
    let input = blobs
        .iter()
        .map(|blob| format!("{blob}\n"))
        .collect::<String>();
    let output = run_git(root, &["cat-file", "--batch"], Some(input.as_bytes()))?;
    let mut texts = BTreeMap::new();
    let mut rest = output.as_slice();
    while let Some(newline) = rest.iter().position(|byte| *byte == b'\n') {
        let header = String::from_utf8_lossy(&rest[..newline]).into_owned();
        rest = &rest[newline + 1..];
        let parts = header.split_whitespace().collect::<Vec<_>>();
        let [blob, _, size] = parts[..] else {
            // `<id> missing` carries no content.
            continue;
        };
        let size = size
            .parse::<usize>()
            .map_err(|error| format!("git cat-file --batch size {size:?}: {error}"))?;
        if rest.len() < size {
            return Err("git cat-file --batch output ended inside a blob".into());
        }
        texts.insert(
            blob.to_string(),
            String::from_utf8_lossy(&rest[..size]).into_owned(),
        );
        rest = rest.get(size + 1..).unwrap_or_default();
    }
    Ok(texts)
}

fn run_git(root: &Path, args: &[&str], stdin: Option<&[u8]>) -> Result<Vec<u8>, String> {
    let mut child = Command::git()
        .args(args)
        .current_dir(root)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("git {} failed to start: {error}", args.join(" ")))?;
    // Write stdin from its own thread: git writes output while it reads input,
    // and a full stdout pipe would otherwise block both sides.
    let writer = match (stdin, child.stdin.take()) {
        (Some(bytes), Some(mut pipe)) => {
            let bytes = bytes.to_vec();
            Some(std::thread::spawn(move || pipe.write_all(&bytes)))
        }
        _ => None,
    };
    let output = child
        .wait_with_output()
        .map_err(|error| format!("git {} failed: {error}", args.join(" ")))?;
    if let Some(writer) = writer {
        writer
            .join()
            .map_err(|_| format!("git {} stdin writer panicked", args.join(" ")))?
            .map_err(|error| format!("git {} stdin: {error}", args.join(" ")))?;
    }
    if !output.status.success() {
        return Err(format!(
            "git {} exited {}: {}",
            args.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(output.stdout)
}

fn estimate_tokens_from_bytes(bytes: u64) -> u64 {
    // Floor of bytes/4 with a one-token minimum for empty tracked files so the
    // splitter still sees them in the fence.
    (bytes / 4).max(1)
}

fn path_families_from_paths<'a>(paths: impl Iterator<Item = &'a str>) -> Vec<PathFamily> {
    let mut families: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for path in paths {
        let family = path
            .split('/')
            .next()
            .filter(|segment| !segment.is_empty())
            .unwrap_or(".")
            .to_string();
        families.entry(family).or_default().insert(path.to_string());
    }
    families
        .into_iter()
        .map(|(family, paths)| PathFamily {
            family,
            paths: paths.into_iter().collect(),
        })
        .collect()
}

fn must_links_from_paths<'a>(paths: impl Iterator<Item = &'a str>) -> Vec<MustLink> {
    let set = paths.map(str::to_string).collect::<BTreeSet<_>>();
    let pairs = [
        ("Cargo.toml", "Cargo.lock"),
        ("package.json", "package-lock.json"),
        ("go.mod", "go.sum"),
    ];
    let mut links = Vec::new();
    for (left_name, right_name) in pairs {
        let lefts = set
            .iter()
            .filter(|path| path.as_str() == left_name || path.ends_with(&format!("/{left_name}")))
            .cloned()
            .collect::<Vec<_>>();
        for left in lefts {
            let parent = Path::new(&left)
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from(""));
            let right = if parent.as_os_str().is_empty() {
                right_name.to_string()
            } else {
                parent.join(right_name).to_string_lossy().replace('\\', "/")
            };
            if set.contains(&right) {
                let (left, right) = if left <= right {
                    (left, right)
                } else {
                    (right, left)
                };
                links.push(MustLink {
                    left,
                    right,
                    reason: MustLinkReason::ManifestLockfile,
                });
            }
        }
    }
    links.sort();
    links.dedup();
    links
}

/// Whether `import_edges` reads a file: Rust and TypeScript sources.
fn has_import_syntax(path: &str) -> bool {
    let lower = path.to_ascii_lowercase();
    lower.ends_with(".rs") || lower.ends_with(".ts") || lower.ends_with(".tsx")
}

/// Cheap import/use edges for Rust and TypeScript so the graph basis can fire
/// when coverage is good enough; sparse graphs fall back to path families.
/// `text_of` returns a scoped file's text, or None when it cannot be read.
fn import_edges(
    files: &[PartitionFileInput],
    text_of: impl Fn(&str) -> Option<String>,
) -> Vec<ChangedFileEdge> {
    let path_set = files
        .iter()
        .map(|file| file.path.clone())
        .collect::<BTreeSet<_>>();
    let mut edges = BTreeSet::new();
    for file in files {
        if !has_import_syntax(&file.path) {
            continue;
        }
        let Some(text) = text_of(&file.path) else {
            continue;
        };
        for line in text.lines().take(200) {
            let trimmed = line.trim();
            if let Some(target) = rust_mod_target(trimmed, &file.path) {
                if path_set.contains(&target) {
                    edges.insert(ordered_edge(&file.path, &target));
                }
            }
            if let Some(target) = ts_relative_import_target(trimmed, &file.path) {
                for candidate in ts_candidates(&target) {
                    if path_set.contains(&candidate) {
                        edges.insert(ordered_edge(&file.path, &candidate));
                    }
                }
            }
        }
    }
    edges.into_iter().collect()
}

fn ordered_edge(left: &str, right: &str) -> ChangedFileEdge {
    if left <= right {
        ChangedFileEdge {
            left: left.to_string(),
            right: right.to_string(),
        }
    } else {
        ChangedFileEdge {
            left: right.to_string(),
            right: left.to_string(),
        }
    }
}

fn rust_mod_target(line: &str, from: &str) -> Option<String> {
    let name = line
        .strip_prefix("mod ")
        .or_else(|| line.strip_prefix("pub mod "))?
        .trim()
        .trim_end_matches(';')
        .trim();
    if name.is_empty() || name.contains('{') || name.contains(' ') {
        return None;
    }
    let parent = Path::new(from).parent().unwrap_or_else(|| Path::new(""));
    let candidate = if parent.as_os_str().is_empty() {
        format!("{name}.rs")
    } else {
        parent
            .join(format!("{name}.rs"))
            .to_string_lossy()
            .replace('\\', "/")
    };
    Some(candidate)
}

fn ts_relative_import_target(line: &str, from: &str) -> Option<String> {
    let marker = if let Some(rest) = line.strip_prefix("import ") {
        rest
    } else {
        line.strip_prefix("export ")?
    };
    let start = marker.find("from \"")?;
    let after = &marker[start + 6..];
    let end = after.find('"')?;
    let spec = &after[..end];
    if !spec.starts_with('.') {
        return None;
    }
    let parent = Path::new(from).parent().unwrap_or_else(|| Path::new(""));
    let joined = parent.join(spec);
    let mut normalized = PathBuf::new();
    for component in joined.components() {
        match component {
            std::path::Component::ParentDir => {
                normalized.pop();
            }
            std::path::Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    Some(normalized.to_string_lossy().replace('\\', "/"))
}

fn ts_candidates(base: &str) -> Vec<String> {
    if base.ends_with(".ts") || base.ends_with(".tsx") || base.ends_with(".js") {
        return vec![base.to_string()];
    }
    vec![
        format!("{base}.ts"),
        format!("{base}.tsx"),
        format!("{base}.js"),
        format!("{base}/index.ts"),
        format!("{base}/index.tsx"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consult::splitter::{split_partition_scope, SplitterDecision};

    #[test]
    fn raw_diff_records_carry_status_and_the_blob_to_size() {
        let (old, new, zero) = ("a".repeat(40), "b".repeat(40), "0".repeat(40));
        let raw = format!(
            ":100644 100644 {old} {new} M\0src/kept.rs\0\
             :000000 100644 {zero} {new} A\0src/new.rs\0\
             :100644 000000 {old} {zero} D\0src/gone.rs\0\
             :100644 100644 {old} {new} R087\0src/was.rs\0src/is.rs\0"
        );
        let changes = parse_raw_diff(raw.as_bytes()).unwrap();
        let summary = changes
            .iter()
            .map(|change| {
                (
                    change.path.as_str(),
                    change.status,
                    change.sized_blob.as_str(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            summary,
            vec![
                ("src/gone.rs", PartitionFileStatus::Deleted, old.as_str()),
                ("src/is.rs", PartitionFileStatus::Renamed, new.as_str()),
                ("src/kept.rs", PartitionFileStatus::Modified, new.as_str()),
                ("src/new.rs", PartitionFileStatus::Added, new.as_str()),
            ]
        );
    }

    #[test]
    fn no_scope_named_is_monolithic_and_sizes_nothing() {
        let decision = no_scope_named_decision(40_000);
        let PartitionPlanningDecision::Monolithic { assessment } = &decision else {
            panic!("expected monolithic");
        };
        assert_eq!(
            assessment.reason,
            crate::consult::splitter::MonolithicReasonV1::NoScopeNamed
        );
        assert_eq!(assessment.estimated_input_tokens, 0);
        assert_eq!(assessment.threshold_input_tokens, 34_000);
        assert_eq!(
            decision.scope_summary(),
            "not partitioned: no scope named; the gatherer selects evidence"
        );
    }

    #[test]
    fn path_families_group_by_top_level_segment() {
        let families =
            path_families_from_paths(["src/a.rs", "src/b.rs", "crates/x.rs"].into_iter());
        assert_eq!(families.len(), 2);
        assert_eq!(families[0].family, "crates");
        assert_eq!(families[1].family, "src");
    }

    #[test]
    fn must_links_pair_manifest_and_lockfile() {
        let links = must_links_from_paths(["Cargo.toml", "Cargo.lock", "src/lib.rs"].into_iter());
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].left, "Cargo.lock");
        assert_eq!(links[0].right, "Cargo.toml");
    }

    #[test]
    fn oversized_inventory_promotes_when_budget_is_tight() {
        let files = (0..8)
            .map(|index| PartitionFileInput {
                path: format!("pkg{index}/mod.rs"),
                status: PartitionFileStatus::Modified,
                estimated_input_tokens: 40,
                content_identity: format!("blob:{index}"),
            })
            .collect::<Vec<_>>();
        let input = build_splitter_input_from_files(files, 80, 4);
        let decision = split_partition_scope(&input).unwrap();
        assert!(matches!(decision, SplitterDecision::Promoted(_)));
    }

    #[test]
    fn unknown_roster_seat_threshold_is_85_percent_of_its_package_ceiling() {
        let ceiling = crate::consult::seat_package_ceiling("mock/member", None, None);
        assert_eq!(ceiling.tokens, 40_000);
        let files = |second_tokens| {
            [17_000, second_tokens]
                .into_iter()
                .enumerate()
                .map(|(index, tokens)| PartitionFileInput {
                    path: format!("pkg{index}/mod.rs"),
                    status: PartitionFileStatus::Modified,
                    estimated_input_tokens: tokens,
                    content_identity: format!("blob:{index}"),
                })
                .collect::<Vec<_>>()
        };
        let at_threshold = build_splitter_input_from_files(files(17_000), ceiling.tokens as u64, 4);
        let below = split_partition_scope(&at_threshold).unwrap();
        assert!(matches!(below, SplitterDecision::Monolithic(ref assessment)
            if assessment.threshold_input_tokens == 34_000));

        let over_threshold =
            build_splitter_input_from_files(files(17_001), ceiling.tokens as u64, 4);
        assert!(matches!(
            split_partition_scope(&over_threshold).unwrap(),
            SplitterDecision::Promoted(ref plan) if plan.partitions.len() == 2
        ));
    }

    #[test]
    fn small_inventory_stays_monolithic() {
        let files = vec![PartitionFileInput {
            path: "src/small.rs".into(),
            status: PartitionFileStatus::Modified,
            estimated_input_tokens: 10,
            content_identity: "blob:small".into(),
        }];
        let input = build_splitter_input_from_files(files, 10_000, 4);
        let decision = split_partition_scope(&input).unwrap();
        assert!(matches!(decision, SplitterDecision::Monolithic(_)));
    }
}
