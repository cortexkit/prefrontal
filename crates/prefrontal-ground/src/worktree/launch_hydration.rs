//! Select and copy the inputs an owner sends into a worker checkout at launch.

use super::*;

pub const LAUNCH_INPUT_TOTAL_CAP: u64 = 128 * 1024 * 1024;
pub(super) const LAUNCH_INPUT_FILE_CAP: u64 = 64 * 1024 * 1024;
pub(super) const LAUNCH_INPUT_FILE_LIMIT: &str = "over the 64 MiB limit per file";
pub(super) const LAUNCH_INPUT_TOTAL_LIMIT: &str =
    "over the 128 MiB limit for all files one launch copies";
const LAUNCH_INPUT_GREW: &str = "grew past the launch limits while it was being copied";

pub fn launch_input_cap_reason(size: u64, remaining: u64) -> Option<&'static str> {
    if size > LAUNCH_INPUT_FILE_CAP {
        Some(LAUNCH_INPUT_FILE_LIMIT)
    } else if size > remaining {
        Some(LAUNCH_INPUT_TOTAL_LIMIT)
    } else {
        None
    }
}

pub(super) fn is_launch_input_cap_reason(reason: &str) -> bool {
    matches!(
        reason,
        LAUNCH_INPUT_FILE_LIMIT | LAUNCH_INPUT_TOTAL_LIMIT | LAUNCH_INPUT_GREW
    )
}

pub fn launch_input_growth_reason(size: u64) -> &'static str {
    launch_input_cap_reason(size, LAUNCH_INPUT_TOTAL_CAP).unwrap_or(LAUNCH_INPUT_GREW)
}

/// Copy exact context files named in both durable launch text sources. A retry
/// keeps its addendum in `prompt`, outside the structured initial-prompt body,
/// so scanning only that body would omit files the worker was asked to read.
/// Absent paths may be output destinations and are left for the worker to create.
/// Oversized named internal documents and omissions from named directories are
/// returned with their sizes and reasons instead of blocking launch.
pub fn hydrate_task_context(
    worktree: &mut TaskWorktree,
    prompt: Option<&str>,
    addendum: Option<&str>,
) -> Result<Vec<HydrationOmission>, String> {
    hydrate_task_context_with_frozen_inputs(worktree, prompt, addendum, &BTreeSet::new())
}

pub fn hydrate_task_context_with_frozen_inputs(
    worktree: &mut TaskWorktree,
    prompt: Option<&str>,
    addendum: Option<&str>,
    frozen: &BTreeSet<String>,
) -> Result<Vec<HydrationOmission>, String> {
    let _attribution = crate::tracked_io::scope(worktree.project_id_hint.as_deref().unwrap_or(""));
    let attached = hydration_attached_inputs(&worktree.repo_root, prompt);
    let remaining = LAUNCH_INPUT_TOTAL_CAP.saturating_sub(hydration_attached_bytes(prompt));
    let selected = select_launch_inputs(
        &worktree.repo_root,
        prompt,
        addendum,
        &attached,
        frozen,
        remaining,
    )?;
    let selected_sizes = selected.named_files.into_iter().collect();
    let mut config = WorktreesConfig {
        hydrate_copy: selected.copy,
        hydrate_exclude: Vec::new(),
        ..Default::default()
    };
    prepare::exclude_worker_dependencies(worktree, &mut config);
    let mut omissions = selected.skipped;
    let (paths, errors) = hydrate_worktree_with_refresh(
        &worktree.repo_root,
        &worktree.path,
        Some(worktree),
        &config,
        None,
        false,
        // A revived worker may still use its existing dependencies.
        ExistingDependencies::Keep,
        &mut Default::default(),
        Some(&mut omissions),
        false,
        Some(&selected_sizes),
        &mut || true,
    );
    worktree.hydrated_paths.extend(paths);
    worktree.hydrated_paths.sort();
    worktree.hydrated_paths.dedup();
    if errors.is_empty() {
        Ok(omissions)
    } else {
        Err(format!(
            "worktree_hydration_context_failed: {}",
            errors.join("; ")
        ))
    }
}

/// Core's durable input selection is separate from the rendered first message.
/// A later readiness pass must not interpret preparation diagnostics or a worker
/// guide as requests to hydrate additional files.
pub const HYDRATION_NAMED_INPUTS: &str = "_core_hydration_named_inputs";
pub const HYDRATION_ATTACHED_INPUTS: &str = "_core_hydration_attached_inputs";
pub const HYDRATION_ATTACHED_BYTES: &str = "_core_hydration_attached_bytes";
pub const HYDRATION_CARRIED_INPUTS: &str = "_core_hydration_carried_inputs";
pub const HYDRATION_FROZEN_INPUTS: &str = "_core_hydration_frozen_inputs";

fn frozen_inputs(body: &serde_json::Value) -> Option<BTreeSet<String>> {
    let paths = body.get(HYDRATION_FROZEN_INPUTS)?.as_array()?;
    Some(
        paths
            .iter()
            .filter_map(|path| path.as_str())
            .filter(|path| is_safe_relative_path(path))
            .map(|path| git_relative_key(path).into_owned())
            .collect(),
    )
}

pub fn recorded_frozen_inputs(prompt: Option<&str>) -> Option<BTreeSet<String>> {
    frozen_inputs(&serde_json::from_str(prompt?).ok()?)
}

fn hydration_attached_bytes(prompt: Option<&str>) -> u64 {
    prompt
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|body| body[HYDRATION_ATTACHED_BYTES].as_u64())
        .unwrap_or(0)
}

/// Prefer the actual attachment destinations recorded at launch. Older launch
/// records keep only absolute source paths, which must be resolved like attach
/// itself so aliases of the repository root select the same destination.
pub fn hydration_attached_inputs(
    repo: &str,
    prompt: Option<&str>,
) -> std::collections::BTreeSet<String> {
    let Some(body) = prompt.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
    else {
        return Default::default();
    };
    if let Some(paths) = body
        .get(HYDRATION_ATTACHED_INPUTS)
        .and_then(|value| value.as_array())
    {
        return paths
            .iter()
            .filter_map(|path| path.as_str())
            .filter(|path| is_safe_relative_path(path))
            .map(|path| git_relative_key(path).into_owned())
            .collect();
    }
    let Some(paths) = body
        .get("workAttachments")
        .and_then(|value| value.as_array())
    else {
        return Default::default();
    };
    let Ok(root) = Path::new(repo).canonicalize() else {
        return Default::default();
    };
    paths
        .iter()
        .filter_map(|path| {
            let source = prefrontal_core::stored_path::resolve_stored_path(path.as_str()?)
                .canonicalize()
                .ok()?;
            let relative = source
                .strip_prefix(&root)
                .ok()?
                .to_string_lossy()
                .into_owned();
            is_safe_relative_path(&relative).then(|| git_relative_key(&relative).into_owned())
        })
        .collect()
}

pub fn record_hydration_inputs(repo: &str, prompt: &str, addendum: Option<&str>) -> String {
    let Ok(mut body) = serde_json::from_str::<serde_json::Value>(prompt) else {
        return prompt.to_string();
    };
    if body.is_object() && body.get(HYDRATION_NAMED_INPUTS).is_none() {
        body[HYDRATION_NAMED_INPUTS] =
            serde_json::json!(hydration_context::named_paths(repo, Some(prompt), addendum));
    }
    if body.is_object() && body.get(HYDRATION_ATTACHED_INPUTS).is_none() {
        body[HYDRATION_ATTACHED_INPUTS] =
            serde_json::json!(hydration_attached_inputs(repo, Some(prompt)));
    }
    body.to_string()
}

/// Select brief-named files before allocating space to explicit attachments.
pub fn launch_named_inputs(
    repo: &str,
    prompt: Option<&str>,
    addendum: Option<&str>,
    carried: &BTreeSet<String>,
) -> BTreeMap<PathBuf, u64> {
    let Ok(selected) = select_launch_inputs(
        repo,
        prompt,
        addendum,
        carried,
        &BTreeSet::new(),
        LAUNCH_INPUT_TOTAL_CAP,
    ) else {
        return Default::default();
    };
    selected
        .named_files
        .into_iter()
        .map(|(path, size)| (path.into(), size))
        .collect()
}

fn select_launch_inputs(
    repo: &str,
    prompt: Option<&str>,
    addendum: Option<&str>,
    attached: &BTreeSet<String>,
    frozen: &BTreeSet<String>,
    budget: u64,
) -> Result<hydration_context::LaunchPaths, String> {
    let body = prompt.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
    let mut supplied: BTreeSet<PathBuf> = attached.iter().map(PathBuf::from).collect();
    let recorded_frozen = body.as_ref().and_then(frozen_inputs);
    supplied.extend(
        frozen
            .iter()
            .chain(recorded_frozen.iter().flatten())
            .map(prefrontal_core::stored_path::resolve_stored_path),
    );
    supplied.extend(
        body.as_ref()
            .and_then(|body| body[HYDRATION_CARRIED_INPUTS].as_array())
            .into_iter()
            .flatten()
            .filter_map(|path| path.as_str().map(PathBuf::from)),
    );
    let recorded = body
        .and_then(|mut body| {
            body.get_mut(HYDRATION_NAMED_INPUTS)
                .map(serde_json::Value::take)
        })
        .and_then(|names| serde_json::from_value::<Vec<String>>(names).ok());
    match recorded {
        Some(names) => {
            hydration_context::launch_paths_from_named(repo, names, &supplied, Some(budget))
        }
        None => hydration_context::launch_paths(repo, prompt, addendum, &supplied, Some(budget)),
    }
}

pub fn continued_doc_notice(
    repo: &str,
    prompt: Option<&str>,
    addendum: Option<&str>,
    carried: &crate::internal_docs::LaunchDocs,
) -> Option<String> {
    if carried.is_empty() {
        return None;
    }
    let root = Path::new(repo);
    let names = hydration_context::named_paths(repo, prompt, addendum);
    let lines: Vec<_> = carried
        .iter()
        .filter_map(|(path, doc)| {
            let relative = Path::new(path);
            let named = names.iter().any(|name| {
                path == name || (relative.starts_with(name) && root.join(name).is_dir())
            });
            if !named || hydration_context::inside_nested_worktree(root, &root.join(relative)) {
                return None;
            }
            let main_size = doc.differing_size(root, relative).ok()??;
            Some(format!(
                "{}: kept the continued worker's copy ({} bytes); skipped the main checkout's different copy ({main_size} bytes)",
                path.replace(['\n', '\r'], " "), doc.size(),
            ))
        })
        .collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// Format the launch reply line for the files core places into the worker's
/// checkout before the worker starts. Two mechanisms feed it: `attached`, the
/// repository-relative paths and sizes the `attach` list already copied, and
/// the files the launch text names (internal documents, scripts and other
/// `.cortexkit/` context, including whole named directories), which hydration
/// copies next. A file reached both ways is one file in the count. The reply
/// lists filename tokens that neither hydration nor the checkout's commit
/// supplies. Other internal documents beside copied files are counted, not named.
pub fn launch_hydration_notice(
    repo_root: &str,
    prompt: Option<&str>,
    addendum: Option<&str>,
    attached: &[(String, u64)],
) -> Option<String> {
    launch_hydration_notice_with_skips(
        repo_root,
        "HEAD",
        prompt,
        addendum,
        attached,
        Vec::new(),
        &Default::default(),
        &serde_json::json!([]),
    )
}

pub fn launch_hydration_notice_with_skips(
    repo_root: &str,
    checkout_commit: &str,
    prompt: Option<&str>,
    addendum: Option<&str>,
    attached: &[(String, u64)],
    mut skipped: Vec<HydrationOmission>,
    carried: &crate::internal_docs::LaunchDocs,
    allow_paths: &serde_json::Value,
) -> Option<String> {
    // A launch text that hydration would refuse fails the launch later; the
    // attached files are still in the checkout, so they are still reported.
    let supplied_paths = attached
        .iter()
        .map(|(path, _)| PathBuf::from(path))
        .chain(carried.keys().map(PathBuf::from))
        .chain(
            recorded_frozen_inputs(prompt)
                .into_iter()
                .flatten()
                .map(prefrontal_core::stored_path::resolve_stored_path),
        )
        .collect();
    let remaining =
        LAUNCH_INPUT_TOTAL_CAP.saturating_sub(attached.iter().map(|(_, size)| size).sum());
    let brief = hydration_context::brief_paths(repo_root, prompt, addendum, true);
    let named_files = match hydration_context::launch_paths_from_named(
        repo_root,
        brief.named,
        &supplied_paths,
        Some(remaining),
    ) {
        Ok(selected) => {
            for entry in selected.skipped {
                if !skipped.iter().any(|other| other.path == entry.path) {
                    skipped.push(entry);
                }
            }
            selected.named_files
        }
        Err(_) => Vec::new(),
    };
    let copied_files = attached
        .iter()
        .cloned()
        .chain(named_files)
        .collect::<std::collections::BTreeMap<String, u64>>();
    let unmatched = unmatched_filename_tokens(
        repo_root,
        checkout_commit,
        brief.mentions,
        &copied_files,
        &supplied_paths,
        &skipped,
    );
    let root = Path::new(repo_root).canonicalize().ok();
    let grants: Vec<_> = allow_paths
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.get("path")?.as_str())
        .filter_map(|path| Path::new(path).canonicalize().ok())
        .collect();
    let mut missing = Vec::new();
    let mut ungranted = Vec::new();
    for token in unmatched {
        if token
            .split_once('<')
            .is_some_and(|(_, rest)| rest.contains('>'))
        {
            continue;
        }
        let in_home = token
            .strip_prefix("~/")
            .and_then(|rest| Some(crate::user_home()?.join(rest)));
        let path = in_home.as_deref().unwrap_or(Path::new(&token));
        let external = path
            .is_absolute()
            .then(|| path.canonicalize().ok())
            .flatten()
            .filter(|path| root.as_ref().is_some_and(|root| !path.starts_with(root)));
        match external {
            Some(path)
                if grants
                    .iter()
                    .any(|grant| path == *grant || (grant.is_dir() && path.starts_with(grant))) => {
            }
            Some(_) => ungranted.push(token),
            None => missing.push(token),
        }
    }
    missing.extend(brief.spaced_prefixes.into_iter().map(|token| {
        format!(
            "{token} ({})",
            super::carried_paths::SPACED_PATH_OMISSION_REASON
        )
    }));
    let mut lines: Vec<_> = render_hydration_notice(repo_root, copied_files, &skipped, None)
        .into_iter()
        .collect();
    for (heading, tokens) in [
        ("Named in the brief but not found, so not copied:", missing),
        ("Named in the brief but outside the repository and not in allow_paths, so the worker can't read them:", ungranted),
    ] {
        if !tokens.is_empty() {
            lines.push(heading.to_string());
            lines.extend(tokens.into_iter().map(|token| format!("- {token}")));
        }
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

fn unmatched_filename_tokens(
    repo_root: &str,
    checkout_commit: &str,
    mut mentions: BTreeMap<String, BTreeSet<String>>,
    copied_files: &BTreeMap<String, u64>,
    supplied: &BTreeSet<PathBuf>,
    skipped: &[HydrationOmission],
) -> Vec<String> {
    let omitted = skipped
        .iter()
        .map(HydrationOmission::path)
        .collect::<BTreeSet<_>>();
    mentions.retain(|_, paths| {
        !paths.iter().any(|path| {
            copied_files.contains_key(path)
                || supplied.contains(Path::new(path))
                || omitted.contains(path.as_str())
        })
    });
    let paths = mentions
        .values()
        .flatten()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if !paths.is_empty() {
        // The source checkout's index can hold staged files that aren't in the worker's commit.
        let mut args = vec![
            "--literal-pathspecs",
            "ls-tree",
            "-rz",
            "--full-tree",
            "--name-only",
            checkout_commit,
            "--",
        ];
        args.extend(paths);
        let stdout = git(repo_root, &args).unwrap_or_default();
        let tracked = stdout.split('\0').collect::<BTreeSet<_>>();
        let in_commit = |path: &str| {
            let folder = format!("{path}/");
            let inside = tracked.range(folder.as_str()..).next();
            tracked.contains(path) || inside.is_some_and(|found| found.starts_with(&folder))
        };
        mentions.retain(|_, paths| !paths.iter().any(|path| in_commit(path)));
    }
    mentions.into_keys().collect()
}

pub(super) fn render_hydration_notice(
    repo_root: &str,
    copied_files: BTreeMap<String, u64>,
    skipped: &[HydrationOmission],
    follow_up_names: Option<&BTreeSet<String>>,
) -> Option<String> {
    let siblings = hydration_context::uncopied_siblings(repo_root, &copied_files, skipped);
    let mut copied = if copied_files.is_empty() {
        None
    } else {
        let quantity = if copied_files.len() == 1 {
            "1 file".to_string()
        } else {
            format!("{} files", copied_files.len())
        };
        let bytes = copied_files
            .values()
            .fold(0u64, |total, size| total.saturating_add(*size));
        Some(format!(
            "Copied into the worker's checkout: {quantity} ({}).",
            human_bytes(bytes)
        ))
    };
    if let Some(copied) = &mut copied {
        match (follow_up_names.is_some(), siblings) {
            (_, (0, _)) => {}
            (true, (1, _)) => copied.push_str(" 1 unnamed file in that folder wasn't copied."),
            (true, (count, 1)) => copied.push_str(&format!(
                " {count} unnamed files in that folder weren't copied."
            )),
            (true, (count, _)) => copied.push_str(&format!(
                " {count} unnamed files in those folders weren't copied."
            )),
            (false, (1, _)) => copied.push_str(" 1 other file in that folder wasn't copied."),
            (false, (count, 1)) => copied.push_str(&format!(
                " {count} other files in that folder weren't copied."
            )),
            (false, (count, _)) => copied.push_str(&format!(
                " {count} other files in those folders weren't copied."
            )),
        }
    }
    if skipped.is_empty() {
        return copied;
    }

    if let Some(explicit) = follow_up_names {
        let (named, other): (Vec<_>, Vec<_>) = skipped
            .iter()
            .partition(|entry| explicit.contains(entry.path.trim_end_matches('/')));
        let mut lines: Vec<_> = copied.into_iter().collect();
        if !named.is_empty() {
            lines.push("Named inputs not copied:".into());
            lines.extend(
                named
                    .into_iter()
                    .map(|entry| format!("- {}", format_hydration_omission(entry, true))),
            );
        }
        if !other.is_empty() {
            lines.push(format!(
                "Also not copied: {}.",
                summarize_hydration_omissions(other.into_iter(), true)
            ));
        }
        return Some(lines.join("\n"));
    }

    let omitted = summarize_hydration_omissions(skipped.iter(), false);
    let heading = if let Some(heading) = hydration_context::folder_omission_heading(skipped) {
        heading
    } else if copied.is_some() {
        "Not copied"
    } else {
        "Named inputs not copied"
    };
    let mut omitted = format!("{heading}: {omitted}.");
    if skipped
        .iter()
        .any(|entry| is_launch_input_cap_reason(&entry.reason))
    {
        // The worker can't read the head's checkout, so only the head can fix this.
        omitted.push_str(" The worker can't read your checkout, so it won't see these files: split them below the limits, or leave them out of the brief.");
    }
    Some(match copied {
        Some(copied) => format!("{copied} {omitted}"),
        None => omitted,
    })
}

fn summarize_hydration_omissions<'a>(
    entries: impl ExactSizeIterator<Item = &'a HydrationOmission>,
    follow_up: bool,
) -> String {
    const SHOWN_OMISSIONS: usize = 3;
    let remaining = entries.len().saturating_sub(SHOWN_OMISSIONS);
    let mut omitted = entries
        .take(SHOWN_OMISSIONS)
        .map(|entry| format_hydration_omission(entry, follow_up))
        .collect::<Vec<_>>();
    if remaining > 0 {
        omitted.push(format!("and {remaining} more"));
    }
    omitted.join(", ")
}

fn format_hydration_omission(entry: &HydrationOmission, follow_up: bool) -> String {
    let path = entry.path.replace(['\n', '\r'], " ");
    if is_launch_input_cap_reason(&entry.reason) {
        let reason = match (follow_up, entry.reason.as_str()) {
            (true, LAUNCH_INPUT_TOTAL_LIMIT) => "over the 128 MiB total for one prompt",
            (true, LAUNCH_INPUT_GREW) => "grew while it was being copied; name it again",
            (_, reason) => reason,
        };
        return format!(
            "{path} ({}): {reason}",
            human_bytes(entry.size.unwrap_or(0))
        );
    }
    let reason = entry
        .reason
        .strip_suffix(", not copied")
        .unwrap_or(&entry.reason);
    let reason = crate::internal_docs::reason_label(reason).replace(['\n', '\r'], " ");
    format!("{path} ({reason})")
}

/// The worker's prompt lists omitted named inputs with their sizes and reasons.
pub fn hydration_skips_notice(skipped: &[HydrationOmission]) -> Option<String> {
    (!skipped.is_empty()).then(|| {
        let heading = hydration_context::folder_omission_heading(skipped).unwrap_or(
            "These files your brief names weren't copied into your checkout. Ask your parent if you need one",
        );
        format!("{heading}:\n{}", render_hydration_omissions(skipped))
    })
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HydrationOmission {
    pub(super) path: String,
    pub(super) size: Option<u64>,
    pub(super) reason: String,
}

impl HydrationOmission {
    pub fn new(path: impl Into<String>, size: Option<u64>, reason: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            size,
            reason: reason.into(),
        }
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn for_checkout_report(&self) -> Self {
        let mut entry = self.clone();
        entry.reason = hydration_context::follow_up_folder_reason(&entry.reason).to_owned();
        entry
    }
}

/// Keep launch text and recovery logs bounded even when a named directory contains
/// thousands of files. Sizes stay structured so truncation cannot change the totals.
pub fn render_hydration_omissions(entries: &[HydrationOmission]) -> String {
    const SHOWN: usize = 20;
    const LINE_BYTES: usize = 512;
    let mut sorted: Vec<_> = entries.iter().collect();
    sorted.sort_by(|a, b| b.size.cmp(&a.size).then_with(|| a.path.cmp(&b.path)));
    let mut lines = Vec::new();
    for entry in sorted.iter().take(SHOWN) {
        let size = entry
            .size
            .map_or_else(|| "size unavailable".into(), |size| format!("{size} bytes"));
        let mut line =
            format!("{} ({size}): {}", entry.path, entry.reason).replace(['\n', '\r'], " ");
        if line.len() > LINE_BYTES {
            let mut end = LINE_BYTES - 3;
            while !line.is_char_boundary(end) {
                end -= 1;
            }
            line.truncate(end);
            line.push_str("...");
        }
        lines.push(format!("- {line}"));
    }
    let total: u64 = entries.iter().filter_map(|entry| entry.size).sum();
    let hidden = &sorted[sorted.len().min(SHOWN)..];
    if !hidden.is_empty() {
        let bytes: u64 = hidden.iter().filter_map(|entry| entry.size).sum();
        lines.push(format!(
            "+{} more ({:.2} MiB)",
            hidden.len(),
            bytes as f64 / 1048576.0
        ));
    }
    lines.push(format!(
        "Total: {} entries ({:.2} MiB); {} sizes unavailable",
        entries.len(),
        total as f64 / 1048576.0,
        entries.iter().filter(|entry| entry.size.is_none()).count()
    ));
    lines.join("\n")
}

pub fn copy_launch_attachment(
    source: &Path,
    destination: &Path,
    relative: &Path,
    size: u64,
) -> std::io::Result<Option<u64>> {
    let src = hydration_fs::Root::open(source)?;
    let dst = hydration_fs::Root::open(destination)?;
    match hydration_fs::copy(
        &src,
        relative,
        &dst,
        relative,
        HydrationStrategy::CopyOnWrite,
        None,
        hydration_fs::FileCopy::Bounded {
            limit: size,
            replace: true,
        },
        &mut Vec::new(),
    ) {
        Ok(()) => Ok(None),
        Err(err) => hydration_fs::over_limit_size(&err).map(Some).ok_or(err),
    }
}

/// What the hydration record says about the input files copied into a worker's checkout.
#[derive(Default)]
pub struct HydratedInputs {
    pub content_digests: BTreeMap<String, String>,
    /// Whether the owner could execute each copied script. A script is missing here if its
    /// record holds no mode.
    pub script_owner_execute: BTreeMap<String, bool>,
}

pub fn hydrated_inputs(worktree_path: &str) -> HydratedInputs {
    let Some(manifest) = read_hydration_manifest(worktree_path) else {
        return HydratedInputs::default();
    };
    HydratedInputs {
        script_owner_execute: manifest
            .files
            .into_iter()
            .filter(|(path, _)| crate::internal_docs::is_script(path))
            .filter_map(|(path, recorded)| {
                Some((path, hydration_fs::recorded_owner_execute(&recorded)?))
            })
            .collect(),
        content_digests: manifest.content_digests,
    }
}

/// Keep Git's worktree-local ignores aligned with the provenance manifest.
pub fn ensure_hydration_excludes(worktree_path: &str) -> Result<(), String> {
    check_hydration_excludes(
        worktree_path,
        push_protection::HydrationExcludesCheck::Always,
    )
}

pub(super) fn check_hydration_excludes(
    worktree_path: &str,
    check: push_protection::HydrationExcludesCheck,
) -> Result<(), String> {
    if crate::test_mode::active() && !Path::new(worktree_path).join(".git").exists() {
        return Ok(());
    }
    push_protection::hydration_excludes_with(worktree_path, check, |budget| {
        let Some(mut manifest) = read_hydration_manifest(worktree_path) else {
            // A fresh checkout can still inherit a legacy pattern file.
            return Ok(Default::default());
        };
        let mut plan = hydration_exclude::plan(Path::new(worktree_path), &manifest, budget)?;
        if !plan.fallback_hidden_files.is_empty() {
            // Tracked files remain visible even underneath an ignore rule.
            let tracked = git(worktree_path, &["ls-files", "-z"])?;
            for path in tracked.split('\0') {
                plan.fallback_hidden_files.remove(path);
            }
        }
        if manifest.fallback_ignored_directories != plan.fallback_ignored_directories
            || manifest.fallback_hidden_files != plan.fallback_hidden_files
        {
            manifest.fallback_ignored_directories = plan.fallback_ignored_directories;
            manifest.fallback_hidden_files = plan.fallback_hidden_files;
            // Publish the inventory before installing rules which conceal it.
            write_hydration_manifest(worktree_path, &manifest)?;
        }
        Ok((plan.leaves, plan.directories))
    })
}

pub(super) fn record_hydrated_leaf(
    manifest: &mut HydrationManifest,
    worktree_root: &hydration_fs::Root,
    relative: &str,
    fingerprint: String,
) -> Result<(), String> {
    let path = worktree_root.path().join(relative);
    let leaf = hydration_fs::inspect_leaf(worktree_root, &path);
    record_hydrated_inspection(manifest, relative, fingerprint, leaf)
}

pub(super) fn record_hydrated_inspection(
    manifest: &mut HydrationManifest,
    relative: &str,
    fingerprint: String,
    leaf: Option<hydration_fs::LeafInspection>,
) -> Result<(), String> {
    let leaf = leaf.ok_or_else(|| format!("cannot digest hydrated file: {relative}"))?;
    manifest
        .content_digests
        .insert(relative.to_string(), leaf.digest);
    manifest.files.insert(relative.to_string(), fingerprint);
    if let Some(stamp) = leaf.stamp {
        manifest.file_stamps.insert(relative.to_string(), stamp);
    }
    if let Some(target) = leaf.target {
        manifest.link_targets.insert(relative.to_string(), target);
    }
    Ok(())
}
