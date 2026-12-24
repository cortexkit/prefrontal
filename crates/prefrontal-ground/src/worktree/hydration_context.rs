//! Select standing project inputs and launch-named files, not entire working-state trees.
use super::carried_paths::{prompt_words, quoted_literal_path, resolve_spaced_path, SpacedPath};
use super::HydrationOmission;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

// Configuration governs project tools; active rules govern worker policy.
// Plans, prompts, context, evidence, reports, probes, internal documents, and helper scripts
// are task-specific and copied only when a launch names a concrete file. A named
// directory under the internal-docs or scripts root is copied file by file within
// the per-directory caps below and the named-input budget. A bare file name
// or relative path in the launch text is looked up only in the folders of the
// internal documents the launch names. New subtrees default to not copied, rather
// than silently joining every worktree.
const PROJECT_INPUTS: &[&str] = &[".cortexkit/prefrontal.jsonc", ".cortexkit/prefrontal/rules"];

/// A named directory holding more files or bytes than this is copied not at
/// all: a folder that large is usually a working-state tree, not an input, and
/// the launcher is told to name the files it means instead.
const DIRECTORY_FILE_CAP: usize = 512;
const DIRECTORY_BYTE_CAP: u64 = crate::internal_docs::TOTAL_CAP as u64;
const FOLLOW_UP_DIRECTORY_CAP_REASON: &str =
    "folder is over 512 files or 8 MiB, so it isn't copied whole; name the files you need";
// A folder is copied whole only under its own limits; files the brief names
// inside it get the larger per-file launch limits.
const LAUNCH_DIRECTORY_CAP_REASON: &str = "folder over 512 files or 8 MiB; name the files you need (named files: up to 64 MiB each, 128 MiB per launch)";

pub(super) fn follow_up_folder_reason(reason: &str) -> &str {
    if reason == LAUNCH_DIRECTORY_CAP_REASON {
        FOLLOW_UP_DIRECTORY_CAP_REASON
    } else {
        reason
    }
}

pub(super) fn is_context(relative: &str) -> bool {
    relative == ".cortexkit/prefrontal.jsonc"
        || relative == super::PARTIALLY_TRACKED_HYDRATE_DIR
        || relative.starts_with(".cortexkit/prefrontal/")
        || relative.starts_with(".cortexkit/internal-docs/")
        || relative.starts_with(".cortexkit/scripts/")
}

pub(super) fn expand_copy_paths(paths: &[String]) -> Vec<String> {
    let mut selected = BTreeSet::new();
    for path in paths {
        let translated = prefrontal_core::stored_path::resolve_stored_path(path);
        let native = translated.to_string_lossy();
        let path = prefrontal_process::git_relative_key(&native);
        if path == super::PARTIALLY_TRACKED_HYDRATE_DIR {
            selected.extend(PROJECT_INPUTS.iter().map(|path| path.to_string()));
        } else {
            selected.insert(path.into_owned());
        }
    }
    selected.into_iter().collect()
}

pub(super) fn excluded_directory(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|name| name == "implementation-worktrees" || name == ".git")
        || path.join(".git").symlink_metadata().is_ok()
}

pub(super) fn inside_nested_worktree(root: &Path, path: &Path) -> bool {
    let Ok(relative) = path.strip_prefix(root) else {
        return true;
    };
    let mut current = root.to_path_buf();
    // Inspect parents before children: lstat of link/.git still follows link.
    for component in relative.components() {
        if !matches!(component, std::path::Component::Normal(_)) {
            return true;
        }
        current.push(component);
        let metadata = match current.symlink_metadata() {
            Ok(metadata) => metadata,
            // A missing named document can be supplied by a retry's prior worktree;
            // stop walking once the source path no longer has filesystem components.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return false,
            Err(_) => return true,
        };
        if metadata.file_type().is_symlink() {
            eprintln!("INFO: skipping checkout symlink {}", current.display());
            return true;
        }
        if metadata.is_dir() && excluded_directory(&current) {
            return true;
        }
    }
    false
}

// A missing path may be an output destination, not a missing input.
fn is_missing_doc_reason(reason: &str) -> bool {
    matches!(
        reason,
        "internal-docs root does not exist" | "internal document does not exist"
    )
}

/// What a launch's text selects for copying into the worker's checkout, and the
/// named inputs that were left out, with sizes and reasons
/// for the launch reply's bounded summary.
pub(super) struct LaunchPaths {
    pub(super) copy: Vec<String>,
    pub(super) skipped: Vec<HydrationOmission>,
    pub(super) explicit: BTreeSet<String>,
    /// Every regular file this launch's text selects for copying, with its
    /// size. Standing project inputs copied into every checkout (the project
    /// configuration and rules) are not listed unless the launch names them.
    pub(super) named_files: Vec<(String, u64)>,
}

pub(super) fn folder_omission_heading(skipped: &[HydrationOmission]) -> Option<&'static str> {
    let folders = skipped
        .iter()
        .filter(|entry| {
            matches!(
                entry.reason.as_str(),
                FOLLOW_UP_DIRECTORY_CAP_REASON | LAUNCH_DIRECTORY_CAP_REASON
            )
        })
        .count();
    match folders {
        0 => None,
        count if count == skipped.len() => Some("Folders too large to copy whole (files the brief names inside them were copied one by one)"),
        _ => Some("Not copied (named files, or folders too large to copy whole; files the brief names inside those folders were copied one by one)"),
    }
}

/// Collect the regular files below a directory the launch named, without
/// following symbolic links. Nested repositories and build or scratch
/// directories are left out whole; every left-out entry is recorded by name.
fn directory_files(
    root: &Path,
    relative: &str,
    supplied: &BTreeSet<PathBuf>,
    files: &mut Vec<(String, u64)>,
    skipped: &mut Vec<HydrationOmission>,
) {
    let entries = match std::fs::read_dir(root.join(relative)) {
        Ok(entries) => entries,
        Err(error) => {
            skipped.push(HydrationOmission::new(
                format!("{relative}/"),
                None,
                format!("unreadable directory: {error}"),
            ));
            return;
        }
    };
    let mut names = entries
        .filter_map(|entry| entry.ok().map(|entry| entry.file_name()))
        .collect::<Vec<_>>();
    names.sort();
    for name in names {
        let Some(name) = name.to_str() else {
            skipped.push(HydrationOmission::new(
                format!("{relative}/{}", name.to_string_lossy()),
                None,
                "file name is not UTF-8",
            ));
            continue;
        };
        let child = format!("{relative}/{name}");
        if supplied.contains(Path::new(&child)) {
            continue;
        }
        let path = root.join(&child);
        let metadata = match path.symlink_metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                skipped.push(HydrationOmission::new(
                    child,
                    None,
                    format!("unreadable: {error}"),
                ));
                continue;
            }
        };
        if metadata.file_type().is_symlink() {
            skipped.push(HydrationOmission::new(
                child,
                Some(metadata.len()),
                "symbolic link, not copied",
            ));
        } else if metadata.is_dir() {
            if excluded_directory(&path) {
                skipped.push(HydrationOmission::new(
                    format!("{child}/"),
                    None,
                    "nested git repository or worktree, not copied",
                ));
            } else if crate::internal_docs::is_regenerable_scratch_directory(name) {
                skipped.push(HydrationOmission::new(
                    format!("{child}/"),
                    None,
                    "build or scratch directory",
                ));
            } else {
                directory_files(root, &child, supplied, files, skipped);
            }
        } else if metadata.is_file() {
            files.push((child, metadata.len()));
        } else {
            skipped.push(HydrationOmission::new(
                child,
                Some(metadata.len()),
                "not a regular file, not copied",
            ));
        }
    }
}

/// Expand one comma-separated group in a file name, never a directory pattern.
fn brace_files(word: &str) -> Option<impl Iterator<Item = Cow<'_, str>>> {
    let (prefix, rest) = word.split_once('{')?;
    let (alternatives, suffix) = rest.split_once('}')?;
    let choices = alternatives.split(',');
    if !alternatives.contains(',')
        || alternatives.contains(['/', '{'])
        || suffix.contains(['/', '{', '}'])
        || prefix.contains('}')
        || choices.clone().take(65).count() > 64
        || choices.clone().any(str::is_empty)
    {
        return None;
    }
    Some(choices.map(move |choice| Cow::Owned(format!("{prefix}{choice}{suffix}"))))
}

fn hydration_tokens(root: &Path, text: &str) -> Vec<(String, bool, bool, bool)> {
    let mut tokens = Vec::new();
    let mut skip_until = 0;
    for word in prompt_words(text) {
        if word.offset < skip_until {
            continue;
        }
        if word.quoted_space {
            if !quoted_literal_path(word.text)
                && relative_context_path(word.text, root)
                    .0
                    .is_some_and(|path| crate::internal_docs::is_carried_path(&path))
            {
                continue;
            }
            tokens.push((word.text.to_owned(), false, true, false));
            continue;
        }

        // Only a single literal word, not a brace alternative, line reference,
        // or comma-separated element, can start an unquoted spaced basename.
        let literal_prefix = word.path_prefix();
        if let Some((spelling, relative)) = literal_prefix.and_then(|spelling| {
            relative_context_path(spelling, root)
                .0
                .map(|relative| (spelling, relative))
        }) {
            let following = word.path_lookahead();
            let resolution = resolve_spaced_path(root, &relative, following);
            let consumed = match resolution {
                SpacedPath::Unchanged => 0,
                SpacedPath::Exact(len) => {
                    tokens.push((
                        format!("{spelling}{}", &following[..len]),
                        false,
                        true,
                        false,
                    ));
                    len
                }
                SpacedPath::Omitted(len) => {
                    tokens.push((spelling.to_owned(), false, false, true));
                    len
                }
            };
            skip_until = word.offset + word.text.len() + consumed;
            if matches!(resolution, SpacedPath::Exact(_) | SpacedPath::Omitted(_)) {
                continue;
            }
        }

        tokens.extend({
            // Expand before stripping punctuation so a filename may end at `}`.
            let expanded = brace_files(word.text);
            let files_only = expanded.is_some();
            expanded
                .into_iter()
                .flatten()
                .chain((!files_only).then_some(Cow::Borrowed(word.text)))
                .flat_map(move |word| {
                    crate::prompt_path_tokens::prompt_tokens(&word)
                        .into_iter()
                        .map(move |token| {
                            // Preserve the prefix omission when normal token
                            // handling stripped punctuation, but do not use
                            // the stripped spelling to infer a longer path.
                            let omitted = !files_only
                                && Some(token.as_str()) != literal_prefix
                                && token.contains(".cortexkit")
                                && relative_context_path(&token, root)
                                    .0
                                    .is_some_and(|relative| {
                                        matches!(
                                            resolve_spaced_path(root, &relative, ""),
                                            SpacedPath::Omitted(_)
                                        )
                                    });
                            (token, files_only, false, omitted)
                        })
                })
        });
    }
    tokens
}

fn relative_context_path(token: &str, root: &Path) -> (Option<String>, PathBuf) {
    let path = prefrontal_core::stored_path::resolve_stored_path(token);
    let relative = if path.is_absolute() {
        absolute_context_path(&path, root)
    } else {
        Some(
            prefrontal_process::git_relative_key(&path.to_string_lossy())
                .trim_start_matches("./")
                .to_string(),
        )
    };
    (relative, path)
}
fn absolute_context_path(path: &Path, root: &Path) -> Option<String> {
    let relative = |relative: &Path| {
        prefrontal_process::git_relative_key(&relative.to_string_lossy()).into_owned()
    };
    let path = prefrontal_process::strip_windows_verbatim_prefix(path);
    let ordinary_root = prefrontal_process::strip_windows_verbatim_prefix(root);
    if let Ok(suffix) = path.strip_prefix(ordinary_root.as_ref()) {
        return Some(relative(suffix));
    }
    // Resolve only the alias of the checkout itself. The suffix still goes
    // through the normal checks for symlinks and nested worktrees.
    for ancestor in path.ancestors().skip(1) {
        let suffix = relative(path.strip_prefix(ancestor).ok()?);
        if is_context(suffix.trim_end_matches('/')) {
            let physical_checkout = root.canonicalize().ok()?;
            if ancestor.canonicalize().is_ok_and(|candidate| {
                prefrontal_process::paths_equal(&candidate, &physical_checkout)
            }) {
                return Some(suffix);
            }
        }
    }
    None
}

pub(super) fn named_paths(repo: &str, prompt: Option<&str>, addendum: Option<&str>) -> Vec<String> {
    brief_paths(repo, prompt, addendum, true).named
}

pub(super) struct BriefPaths {
    pub(super) named: Vec<String>,
    /// Brief spellings and the repository paths that could satisfy each one.
    pub(super) mentions: BTreeMap<String, BTreeSet<String>>,
    pub(super) spaced_prefixes: BTreeSet<String>,
}

fn file_like(token: &str, path: &Path, quoted_space: bool) -> bool {
    // The question mark in a canonical Windows drive or UNC prefix is not a glob.
    // Keep the original spelling for the notice and for file access.
    let ordinary = prefrontal_process::strip_windows_verbatim_prefix(Path::new(token));
    !token.ends_with(['/', '\\'])
        && !ordinary.to_string_lossy().contains(['*', '?', '{', '}'])
        && crate::prompt_path_tokens::non_path_reason(&if quoted_space {
            token.replace(' ', "")
        } else {
            token.to_owned()
        })
        .is_none()
        && path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| {
                ext.bytes().all(|byte| byte.is_ascii_alphanumeric())
                    && ext.bytes().any(|byte| byte.is_ascii_alphabetic())
            })
}

/// Whether the path lies below a folder whose files a launch copies.
fn is_below_carried_root(path: &str) -> bool {
    (path.starts_with(".cortexkit/internal-docs/") || path.starts_with(".cortexkit/scripts/"))
        && super::is_safe_relative_path(path)
}

fn regular_file(root: &Path, relative: &str) -> bool {
    let path = root.join(relative);
    path.symlink_metadata()
        .is_ok_and(|metadata| metadata.is_file())
        && !inside_nested_worktree(root, &path)
}

fn shorthand_sibling(previous: &str, token: &str) -> Option<String> {
    let (folder, filename) = previous.rsplit_once('/')?;
    let stem = Path::new(filename).file_stem()?.to_str()?;
    // Replace from the last literal anchor, such as `-review-` in `-review-2.md`.
    let tail = token.strip_prefix('-')?;
    let end = tail.find('-')? + 2;
    let anchor = &token[..end];
    if anchor == "--" || anchor.contains('.') {
        return None;
    }
    let start = stem.rfind(anchor)?;
    let candidate = format!("{folder}/{}{token}", &stem[..start]);
    is_below_carried_root(&candidate).then_some(candidate)
}

pub(super) fn brief_paths(
    repo: &str,
    prompt: Option<&str>,
    addendum: Option<&str>,
    launch: bool,
) -> BriefPaths {
    fn text_values(value: &serde_json::Value, output: &mut Vec<String>) {
        match value {
            serde_json::Value::String(text) => output.push(text.clone()),
            serde_json::Value::Array(values) => {
                values.iter().for_each(|value| text_values(value, output))
            }
            serde_json::Value::Object(values) => {
                values.values().for_each(|value| text_values(value, output))
            }
            _ => {}
        }
    }
    let root = Path::new(repo);
    let mut named = BTreeSet::new();
    let mut shorthand = BTreeSet::new();
    let mut mentions = BTreeMap::<String, BTreeSet<String>>::new();
    let mut spaced_prefixes = BTreeSet::new();
    // Relative tokens outside the carried roots, such as `README.md` or
    // `reports/area-01.md`, resolved below against the named documents' folders.
    let mut bare = BTreeSet::new();
    for brief in [prompt, addendum].into_iter().flatten() {
        let mut text = Vec::new();
        match serde_json::from_str(brief) {
            Ok(serde_json::Value::Object(mut object)) => {
                object.remove(super::HYDRATION_FROZEN_INPUTS);
                object
                    .values()
                    .for_each(|value| text_values(value, &mut text));
            }
            Ok(value) => text_values(&value, &mut text),
            Err(_) => text.push(brief.to_string()),
        }
        let mut previous = None::<String>;
        for (token, files_only, quoted_space, spaced_prefix) in
            text.iter().flat_map(|text| hydration_tokens(root, text))
        {
            if spaced_prefix {
                if launch {
                    spaced_prefixes.insert(token);
                }
                continue;
            }
            // Check URL forms before removing a line-reference suffix: in an SCP
            // address the colon belongs to the address, not a local filename.
            let reportable = launch
                && crate::prompt_path_tokens::non_path_reason(&if quoted_space {
                    token.replace(' ', "")
                } else {
                    token.clone()
                })
                .is_none();
            // A Windows drive prefix contains a colon that is part of the path,
            // not the start of its line reference.
            let prefix_len = match Path::new(&token).components().next() {
                Some(std::path::Component::Prefix(prefix)) => prefix.as_os_str().len(),
                _ => 0,
            };
            let (token, files_only) = token[prefix_len..]
                .find(':')
                .map_or((token.as_str(), files_only), |end| {
                    (&token[..prefix_len + end], true)
                });
            let (relative, path) = relative_context_path(token, root);
            let has_folder = path
                .parent()
                .is_some_and(|parent| !parent.as_os_str().is_empty());
            let is_shorthand = token.starts_with('-') && !token.contains(['/', '\\']);
            // Bare code filenames in a brief need not be hydration requests.
            if reportable && (has_folder || is_shorthand) && file_like(token, &path, quoted_space) {
                let candidates = mentions.entry(token.to_owned()).or_default();
                if let Some(relative) = relative
                    .as_ref()
                    .filter(|path| super::is_safe_relative_path(path))
                {
                    candidates.insert(relative.clone());
                    // Backticks can also hold a command, such as
                    // `python3 scripts/check.py`. Its last word is then the file.
                    if let Some((_, file)) = relative.rsplit_once(' ').filter(|_| quoted_space) {
                        candidates.insert(file.trim_start_matches("./").to_owned());
                    }
                }
                if is_shorthand {
                    if let Some(candidate) = previous
                        .as_deref()
                        .and_then(|previous| shorthand_sibling(previous, token))
                    {
                        if regular_file(root, &candidate) {
                            shorthand.insert(candidate.clone());
                        }
                        candidates.insert(candidate);
                    }
                    continue;
                }
                previous = relative
                    .as_ref()
                    .filter(|path| is_below_carried_root(path))
                    .cloned();
            }
            let Some(relative) = relative else {
                continue;
            };
            // A folder that is there is copied, or listed with the reason why not.
            // One that isn't would otherwise be missing without a word.
            let folder = relative.trim_end_matches('/');
            if reportable
                && relative.ends_with('/')
                && is_below_carried_root(folder)
                && root.join(folder).symlink_metadata().is_err()
            {
                mentions
                    .entry(token.to_owned())
                    .or_default()
                    .insert(folder.to_owned());
            }
            if !path.is_absolute() {
                // A trailing slash names a directory, and only files are looked up by
                // bare name; a URL or package spelling is never a file name.
                if !is_context(relative.trim_end_matches('/'))
                    && !relative.ends_with('/')
                    && crate::prompt_path_tokens::non_path_reason(&relative).is_none()
                    && super::is_safe_relative_path(&relative)
                {
                    bare.insert(relative.clone());
                }
            }
            // A directory is often written with a trailing slash; it names the same path.
            let relative = relative.trim_end_matches('/').to_string();
            if !is_context(&relative) {
                continue;
            }
            // A folder is a whole input only when it has its own path token, not
            // when it happens to match a filename alternative or a line reference.
            if files_only
                && super::is_safe_relative_path(&relative)
                && !inside_nested_worktree(root, &root.join(&relative))
                && root
                    .join(&relative)
                    .symlink_metadata()
                    .is_ok_and(|metadata| metadata.is_dir())
            {
                continue;
            }
            named.insert(relative);
        }
    }
    let siblings = sibling_documents(root, &named, &bare);
    for candidates in mentions.values_mut() {
        let resolved = candidates
            .iter()
            .filter_map(|path| siblings.get(path.as_str()).cloned())
            .collect::<Vec<_>>();
        candidates.extend(resolved);
    }
    named.extend(siblings.into_values());
    named.extend(shorthand);
    BriefPaths {
        named: named.into_iter().collect(),
        mentions,
        spaced_prefixes,
    }
}

/// Resolve bare file names and relative paths from the launch text against the
/// folder of each existing internal document the text names, and against each
/// internal-docs folder the text names directly. So "read wave3-brief.md, then
/// README.md in the same folder" carries both, and so does "the specs, all in
/// .cortexkit/internal-docs/designs/: plan.md, spec/01.md", even when that
/// folder is too large to copy whole. A name is carried only when exactly one
/// of those folders holds a regular file by that name; an ambiguous name, or
/// one found in no such folder, is not carried, and nothing outside those
/// folders is searched.
fn sibling_documents<'a>(
    root: &Path,
    named: &BTreeSet<String>,
    bare: &'a BTreeSet<String>,
) -> BTreeMap<&'a str, String> {
    let directory = |relative: &str| {
        let path = root.join(relative);
        path.symlink_metadata()
            .is_ok_and(|metadata| metadata.is_dir())
            && !inside_nested_worktree(root, &path)
    };
    let folders = named
        .iter()
        .filter(|path| {
            Path::new(path.as_str()).starts_with(crate::internal_docs::ROOT)
                && super::is_safe_relative_path(path)
        })
        .filter_map(|path| {
            if regular_file(root, path) {
                path.rsplit_once('/').map(|(folder, _)| folder.to_string())
            } else if directory(path) {
                Some(path.clone())
            } else {
                None
            }
        })
        .collect::<BTreeSet<_>>();
    if folders.is_empty() {
        return BTreeMap::new();
    }
    bare.iter()
        .filter_map(|name| {
            let mut found = folders
                .iter()
                .map(|folder| format!("{folder}/{name}"))
                .filter(|candidate| regular_file(root, candidate));
            let first = found.next()?;
            found.next().is_none().then_some((name.as_str(), first))
        })
        .collect()
}

/// Count regular files beside copied internal documents without selecting more
/// inputs or counting omissions already reported by name.
pub(super) fn uncopied_siblings(
    repo: &str,
    copied: &BTreeMap<String, u64>,
    skipped: &[HydrationOmission],
) -> (usize, usize) {
    let root = Path::new(repo);
    let folders = copied
        .keys()
        .filter(|path| path.starts_with(".cortexkit/internal-docs/"))
        .filter_map(|path| path.rsplit_once('/').map(|(folder, _)| folder))
        .collect::<BTreeSet<_>>();
    let omitted = skipped
        .iter()
        .map(|entry| entry.path.as_str())
        .collect::<BTreeSet<_>>();
    let mut siblings = 0;
    let mut folders_with_siblings = 0;
    for folder in folders {
        if inside_nested_worktree(root, &root.join(folder)) {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(root.join(folder)) else {
            continue;
        };
        let mut count = 0;
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let path = format!("{folder}/{name}");
            if !copied.contains_key(&path)
                && !omitted.contains(path.as_str())
                && entry.file_type().is_ok_and(|kind| kind.is_file())
            {
                count += 1;
            }
        }
        siblings += count;
        folders_with_siblings += usize::from(count > 0);
    }
    (siblings, folders_with_siblings)
}

pub(super) fn launch_paths(
    repo: &str,
    prompt: Option<&str>,
    addendum: Option<&str>,
    supplied: &BTreeSet<PathBuf>,
    launch_budget: Option<u64>,
) -> Result<LaunchPaths, String> {
    launch_paths_from_named(
        repo,
        brief_paths(repo, prompt, addendum, launch_budget.is_some()).named,
        supplied,
        launch_budget,
    )
}

pub(super) fn launch_paths_from_named(
    repo: &str,
    names: Vec<String>,
    supplied: &BTreeSet<PathBuf>,
    launch_budget: Option<u64>,
) -> Result<LaunchPaths, String> {
    let root = Path::new(repo);
    let mut paths: BTreeSet<String> = PROJECT_INPUTS.iter().map(|path| path.to_string()).collect();
    let mut internal_docs = BTreeSet::new();
    let mut directory_entries: Vec<(String, u64)> = Vec::new();
    let mut skipped = Vec::new();
    // Paths selected because the launch named them, as opposed to the standing
    // project inputs seeded into `paths` above.
    let mut named = BTreeMap::new();
    let mut other_named_files = Vec::new();
    let explicit = names.into_iter().collect::<BTreeSet<_>>();
    let total_cap = launch_budget.unwrap_or(super::LAUNCH_INPUT_TOTAL_CAP);
    for relative in explicit.iter().cloned() {
        // Other launch inputs already supply these paths. In particular, never
        // use the live checkout in place of frozen evidence.
        if supplied.contains(Path::new(&relative)) {
            continue;
        }
        let internal_doc_path = relative.starts_with(".cortexkit/internal-docs/");
        if !super::is_safe_relative_path(&relative) {
            if internal_doc_path {
                internal_docs.insert(relative);
            }
            continue;
        }
        let source = root.join(&relative);
        if inside_nested_worktree(root, &source) {
            return Err(format!(
                "worktree_hydration_nested_worktree: refusing referenced path {relative}; use a readable regular file inside this repository, outside nested checkouts and without symbolic-link path components"
            ));
        }
        let metadata = std::fs::symlink_metadata(&source);
        if metadata.as_ref().is_ok_and(|metadata| metadata.is_dir()) {
            // A named directory under the internal-docs or scripts root is an
            // input as a whole: its files are copied, subject to the same caps
            // and to the per-directory file and byte caps.
            // Other context directories (reports/, probes/) stay mentions only;
            // naming them is not permission to clone a working-state tree.
            if relative.starts_with(".cortexkit/internal-docs/")
                || relative.starts_with(".cortexkit/scripts/")
            {
                let mut files = Vec::new();
                let mut left_out = Vec::new();
                directory_files(root, &relative, supplied, &mut files, &mut left_out);
                let bytes = files
                    .iter()
                    .fold(0u64, |total, (_, size)| total.saturating_add(*size));
                if files.len() > DIRECTORY_FILE_CAP || bytes > DIRECTORY_BYTE_CAP {
                    // Listed as one entry: the folder, its total size and the remedy.
                    skipped.push(HydrationOmission::new(
                        format!("{relative}/"),
                        Some(bytes),
                        if launch_budget.is_some() {
                            LAUNCH_DIRECTORY_CAP_REASON
                        } else {
                            FOLLOW_UP_DIRECTORY_CAP_REASON
                        },
                    ));
                } else {
                    directory_entries.extend(files);
                    skipped.extend(left_out);
                }
            }
            continue;
        }
        match metadata {
            Ok(meta) if meta.is_file() => {
                if internal_doc_path {
                    internal_docs.insert(relative);
                } else {
                    other_named_files.push((relative, meta.len()));
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ if internal_doc_path => {
                // Pass unsafe or unreadable named documents to inspect_prompt_docs
                // so its refusal blocks launch; skip only truly absent output paths.
                internal_docs.insert(relative);
            }
            _ => {}
        }
    }
    let mut refused = Vec::new();
    let mut used = 0u64;
    let explicit_docs = internal_docs.iter().cloned().collect::<Vec<_>>();
    let docs = crate::internal_docs::inspect_launch_docs(root, &explicit_docs, total_cap);
    for doc in docs {
        match doc.reason {
            None => {
                used = used.saturating_add(doc.size.unwrap_or(0));
                named.insert(doc.path.clone(), doc.size.unwrap_or(0));
                paths.insert(doc.path);
            }
            Some(reason) if super::is_launch_input_cap_reason(&reason) => {
                skipped.push(HydrationOmission::new(doc.path, doc.size, reason));
            }
            Some(reason) if is_missing_doc_reason(&reason) => {}
            Some(reason) => refused.push(HydrationOmission::new(doc.path, doc.size, reason)),
        }
    }
    if !refused.is_empty() {
        // Unlike optional omissions, a refusal must show every failed rule and path.
        let facts = refused
            .iter()
            .map(|entry| {
                let size = entry.size.map_or_else(
                    || "size unavailable".to_owned(),
                    |size| format!("{size} bytes"),
                );
                format!("{}: {} ({size})", entry.reason, entry.path).replace(['\n', '\r'], " ")
            })
            .collect::<Vec<_>>()
            .join("\n");
        let refusal = if launch_budget.is_some() {
            "The named internal documents couldn't be copied into the new checkout, so nothing was launched. To fix: fix unsafe, unreadable, or non-regular paths; keep named internal documents and attach files at or below 64 MiB each and 128 MiB per launch in total (up to 20 attach files)."
        } else {
            "None of the named files could be copied. Fix the paths above and send the prompt again."
        };
        return Err(format!("internal_doc_input_refused: {facts}\n{refusal}"));
    }
    // Explicitly named files take the total budget first; files from named
    // directories share what is left, and any that do not fit are skipped by
    // name rather than refusing the launch.
    for (path, size) in other_named_files {
        if let Some(reason) = super::launch_input_cap_reason(size, total_cap - used) {
            skipped.push(HydrationOmission::new(path, Some(size), reason));
            continue;
        }
        used += size;
        named.insert(path.clone(), size);
        paths.insert(path);
    }
    let (directory_docs, directory_scripts): (Vec<_>, Vec<_>) = directory_entries
        .into_iter()
        .filter(|(path, _)| !explicit.contains(path) && !paths.contains(path))
        .collect::<std::collections::BTreeMap<_, _>>()
        .into_iter()
        .partition(|(path, _)| path.starts_with(".cortexkit/internal-docs/"));
    let budget = total_cap.saturating_sub(used);
    let directory_docs = directory_docs
        .into_iter()
        .map(|(path, _)| path)
        .collect::<Vec<_>>();
    let docs = crate::internal_docs::inspect_launch_docs(root, &directory_docs, budget);
    for doc in docs {
        match doc.reason {
            None => {
                used = used.saturating_add(doc.size.unwrap_or(0));
                named.insert(doc.path.clone(), doc.size.unwrap_or(0));
                paths.insert(doc.path);
            }
            Some(reason) => skipped.push(HydrationOmission::new(doc.path, doc.size, reason)),
        }
    }
    // Scripts from a named directory obey the same per-file and total caps.
    for (path, size) in directory_scripts {
        if let Some(reason) = super::launch_input_cap_reason(size, total_cap - used) {
            skipped.push(HydrationOmission::new(path, Some(size), reason));
        } else {
            used += size;
            named.insert(path.clone(), size);
            paths.insert(path);
        }
    }
    let copy = paths.into_iter().collect::<Vec<_>>();
    Ok(LaunchPaths {
        copy,
        skipped,
        explicit,
        named_files: named.into_iter().collect(),
    })
}
