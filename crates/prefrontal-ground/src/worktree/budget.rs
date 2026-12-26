//! Converge Rust budgets in the worker container without editing the checkout.

use super::{ensure_sibling_links, git_at_checkout_root, is_within, TaskWorktree, WorktreesConfig};
use crate::build_budget::{self, Limits};
use crate::internal_docs::{inspect_child, open_directory, open_root};
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;
use std::sync::Mutex;

mod files;
mod intent;
#[cfg(test)]
mod tests;

const HEADER: &str = "# Written by Alfonso for task worktrees";
const FRESH_CONFIG: &str =
    "# Written by Alfonso for task worktrees (worktree-scoped, NEVER committed, so\n\
# it does not reach committed-tree release builds e.g. Docker `cross`).\n\
[build]\n\
incremental = false\n";
const CONFIG: &str = "config.toml";
const MARKER: &str = "alfonso-test-threads";
const THREAD_KEYS: [&str; 2] = ["RUST_TEST_THREADS", "NEXTEST_TEST_THREADS"];

// Sibling worker checkouts share one config and marker. Serialize their updates.
static CONVERGE: Mutex<()> = Mutex::new(());

pub(super) fn toml_basic_string_escape(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if c <= '\u{1f}' || c == '\u{7f}' => out.push_str(&format!("\\u{:04X}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

pub fn cargo_config_wrapper(contents: &str) -> Option<String> {
    contents.lines().find_map(|line| {
        line.trim()
            .strip_prefix("rustc-wrapper = \"")
            .and_then(|value| value.strip_suffix('"'))
            .map(str::to_string)
    })
}

/// True when Cargo in `checkout` starts its compilers through the installed launcher, which
/// takes a machine-wide slot for each of them. Whoever holds a slot while such a Cargo runs
/// can wait for its own slot.
///
/// This follows Cargo's order: the environment, the checkout's own configuration, then the
/// one of its container. An empty wrapper means that Cargo uses none. The checkout's files
/// come from the project, so a configuration that is a link, no regular file or too large
/// isn't read and counts as one that sets no wrapper.
pub(super) fn compilers_take_slots(checkout: &Path) -> bool {
    let Ok(launcher) = build_budget::launcher_path() else {
        return false;
    };
    for name in ["RUSTC_WRAPPER", "CARGO_BUILD_RUSTC_WRAPPER"] {
        if let Some(wrapper) = std::env::var_os(name) {
            return Path::new(&wrapper) == launcher;
        }
    }
    // Cargo starts from the physical folder, also when the container's path is a link.
    let Ok(checkout) = checkout.canonicalize() else {
        return false;
    };
    for directory in checkout.ancestors().take(2) {
        // Cargo may well read a file that is refused here, and most often it sets no wrapper.
        // Assuming the launcher then costs one place too many at worst. Assuming none could make
        // the compilers wait for the slot of the command that started them.
        if let Ok(Some(wrapper)) = configured_wrapper(directory) {
            return wrapper.as_str().map(Path::new) == Some(launcher.as_path());
        }
    }
    false
}

fn configured_wrapper(directory: &Path) -> Result<Option<toml::Value>, String> {
    let directory = open_root(directory).map_err(|error| error.to_string())?;
    let Some(cargo) = optional(open_directory(&directory, ".cargo".as_ref()))? else {
        return Ok(None);
    };
    // Cargo prefers the older file name when both exist.
    let Some(text) =
        read(&cargo, "config")?.map_or_else(|| read(&cargo, CONFIG), |text| Ok(Some(text)))?
    else {
        return Ok(None);
    };
    let config = toml::from_str::<toml::Table>(&text).map_err(|error| error.to_string())?;
    Ok(config
        .get("build")
        .and_then(|build| build.get("rustc-wrapper"))
        .cloned())
}

/// Shared readiness gate for OpenCode, Pi and Broca, including resumed worktrees.
pub fn ensure_worktree_build_budget(
    worktree: &TaskWorktree,
    config: &WorktreesConfig,
) -> Result<(), String> {
    let path = Path::new(&worktree.path);
    let repo = Path::new(&worktree.repo_root);
    let refusal = |reason: &str| format!("worktree build budget for {:?}: {reason}", worktree.path);
    if !path.is_absolute() {
        return Err(refusal("requires an explicit absolute worktree path"));
    }
    let parent = path
        .parent()
        .filter(|parent| parent.parent().is_some())
        .ok_or_else(|| refusal("worktree parent must not be the filesystem root"))?;
    if !repo.is_absolute() {
        return Err(refusal("requires an explicit absolute repository path"));
    }
    // Direct Git metadata distinguishes a prepared checkout from an existing
    // directory or a subdirectory of someone else's checkout.
    let inside = git_at_checkout_root(path, &["rev-parse", "--is-inside-work-tree"])
        .map_err(|error| refusal(&format!("worktree is not prepared: {error}")))?;
    if inside != "true" {
        return Err(refusal("worktree is not prepared"));
    }
    // Legacy checkout records can name an alias for the container. Use the
    // physical parent only after Git's registration points back to this checkout.
    // Never follow a link at the checkout itself or within the budget directory.
    let resolved;
    let parent = if parent.is_symlink() {
        open_root(path).map_err(|error| refusal(&error.to_string()))?;
        resolved = super::linked_registration::registration(repo, path)
            .map(|(checkout, _)| checkout)
            .ok_or_else(|| refusal("unregistered checkout under a container alias"))?;
        resolved
            .parent()
            .ok_or_else(|| refusal("missing container"))?
    } else {
        parent
    };
    converge(repo, parent, Some((worktree, config))).map_err(|error| refusal(&error))?;
    // A resumed checkout may predate links to sibling repositories its build needs.
    ensure_sibling_links(&worktree.repo_root, parent);
    Ok(())
}

pub(super) fn maybe_write_worktree_cargo_config(repo_root: &str, parent: &Path) {
    if parent.is_symlink() {
        // Wait until Git creates the checkout. Its registration lets
        // ensure_worktree_build_budget verify where this link points.
        return;
    }
    if let Err(error) = converge(Path::new(repo_root), parent, None) {
        eprintln!(
            "[{}] worktree build budget: {error}",
            super::PREFRONTAL_MODULE_ID
        );
    }
}

fn verified_container(
    worktree: &TaskWorktree,
    config: &WorktreesConfig,
    parent: &Path,
) -> Result<(), String> {
    let repo = Path::new(&worktree.repo_root);
    let root = config
        .root
        .as_deref()
        .filter(|root| *root != "auto")
        .map_or_else(super::default_worktree_root, |root| repo.join(root));
    // Planning resolves the configured root to a physical path. For cleanup,
    // also verify that the configured root itself is not a link.
    open_root(&root).map_err(|error| error.to_string())?;
    let standard =
        super::pool_path_prefix(config, &worktree.repo_root).map_err(|error| error.to_string())?;
    let binding = worktree.recorded_execution_binding();
    let bound = binding
        .map(|binding| crate::git_policy::execution_root::binding_container(config, binding));
    let same_parent = |expected: &Path| {
        open_root(expected).is_ok() && super::task_checkout::same_filesystem_path(expected, parent)
    };
    let standard_match = same_parent(&standard)
        && standard
            .parent()
            .is_some_and(|root| open_root(root).is_ok());
    let bound_match = bound.as_deref().is_some_and(|expected| {
        same_parent(expected)
            && expected.parent().is_some_and(|hash| {
                open_root(hash).is_ok() && hash.parent().is_some_and(|root| open_root(root).is_ok())
            })
    });
    let path = Path::new(&worktree.path);
    let registered_to_source = open_root(path).is_ok()
        && (super::is_linked_worktree_of(repo, path)
            || super::discover_git_common_directory(repo)
                .is_ok_and(|common| super::is_linked_worktree_of(Path::new(&common), path)));
    if !registered_to_source
        || !(standard_match
            || bound_match
                && binding.is_some_and(|binding| {
                    crate::git_policy::execution_root::verify_git_identity(
                        &worktree.repo_root,
                        binding,
                    )
                    .is_ok()
                }))
    {
        return Err("unverified worker container for existing Cargo budget".into());
    }
    Ok(())
}

fn optional<T>(result: io::Result<T>) -> Result<Option<T>, String> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

fn read(dir: &File, name: &str) -> Result<Option<String>, String> {
    let Some(file) = optional(inspect_child(dir, name.as_ref()))? else {
        return Ok(None);
    };
    // These files are tiny; do not read arbitrarily large foreign content.
    const LIMIT: u64 = 1024 * 1024;
    let metadata = file.metadata().map_err(|error| error.to_string())?;
    if !metadata.is_file() || metadata.len() > LIMIT {
        return Err(format!("unsafe Cargo budget entry: {name}"));
    }
    let mut text = String::new();
    file.take(LIMIT + 1)
        .read_to_string(&mut text)
        .map_err(|error| error.to_string())?;
    if text.len() as u64 > LIMIT {
        return Err(format!("unsafe Cargo budget entry: {name}"));
    }
    Ok(Some(text))
}

fn old_threads(marker: &str) -> Option<&str> {
    let raw = marker.strip_suffix('\n')?;
    let threads: u64 = raw.parse().ok()?;
    // Older versions accepted 1024 and wrote an unpadded positive decimal line.
    ((1..=1024).contains(&threads) && threads.to_string() == raw).then_some(raw)
}

fn converge(
    repo: &Path,
    parent: &Path,
    ready: Option<(&TaskWorktree, &WorktreesConfig)>,
) -> Result<(), String> {
    if !repo.is_absolute() || !parent.is_absolute() || parent.parent().is_none() {
        return Err(format!("worktree budget container must be an explicit absolute path below the filesystem root: {}", parent.display()));
    }
    let parent_dir = open_root(parent).map_err(|error| error.to_string())?;
    let resolved_parent = parent.canonicalize().map_err(|error| error.to_string())?;
    let resolved_repo = repo.canonicalize().map_err(|error| error.to_string())?;
    if resolved_parent.parent().is_none() || is_within(&resolved_repo, &resolved_parent) {
        return Err("build budget requires a worktree root outside the source repository".into());
    }
    if optional(inspect_child(&parent_dir, ".git".as_ref()))?.is_some() {
        return Err("worker budgets must not be written into a checkout".into());
    }

    let _guard = CONVERGE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let cargo_dir = optional(open_directory(&parent_dir, ".cargo".as_ref()))?;
    let mut verified = false;
    if let Some(dir) = &cargo_dir {
        if let Some(pending) = optional(files::open_intent(dir))? {
            let Some((worktree, config)) = ready else {
                // Pre-Git creation cannot verify a checkout or recover an intent.
                return Ok(());
            };
            verified_container(worktree, config, parent)?;
            verified = true;
            intent::recover(dir, parent, pending)?;
        }
    }
    let (existing, marker) = match &cargo_dir {
        Some(dir) => (read(dir, CONFIG)?, read(dir, MARKER)?),
        None => (None, None),
    };
    // Before Git creates the checkout, only initialize a fresh container.
    // Editing an existing budget requires the checkout and its configured container.
    if ready.is_none() && (existing.is_some() || marker.is_some()) {
        return Ok(());
    }

    let limits = Limits::applied()?;
    let rust = repo.join("Cargo.toml").exists();
    let jobs = if rust { limits.build_jobs } else { None };
    let launcher = jobs.map(|_| build_budget::launcher_path()).transpose()?;
    let wrapper = launcher.as_ref().map(|path| path.to_string_lossy());
    let threads = limits.test_threads.map(|threads| threads.to_string());
    // The worker shell reads the marker for nextest's scheduler, even
    // for a worker that tests a Rust subdirectory of a non-Rust root.
    let desired_marker = threads.as_ref().map(|threads| format!("{threads}\n"));
    let owned_threads = marker
        .as_deref()
        .map(|marker| old_threads(marker).ok_or("unrecognized Cargo test thread marker"))
        .transpose()?;

    let mut existing_budget = marker.is_some();
    let desired_config = match existing.as_deref() {
        Some(config) if generated_config(config) => {
            let (new, had_budget) = update_config(
                config,
                parent,
                owned_threads,
                wrapper.as_deref(),
                threads.as_deref().filter(|_| rust),
            )?;
            existing_budget |= had_budget;
            Some(new)
        }
        Some(_) if rust && threads.is_some() => {
            return Err("worktree Cargo configuration does not carry the worker budget".into());
        }
        Some(config) => Some(config.to_owned()),
        None if rust => Some(
            update_config(
                FRESH_CONFIG,
                parent,
                None,
                wrapper.as_deref(),
                threads.as_deref(),
            )?
            .0,
        ),
        None => None,
    };
    let changes = (existing != desired_config, marker != desired_marker);
    if !verified
        && (existing_budget && (changes.0 || changes.1)
            || changes.0 && changes.1 && ready.is_some())
    {
        let (worktree, config) =
            ready.ok_or("unverified worker container for existing Cargo budget")?;
        verified_container(worktree, config, parent)?;
    }
    if let Some(jobs) = jobs {
        build_budget::install(jobs)?;
    }
    if !changes.0 && !changes.1 {
        return Ok(());
    }
    let cargo_dir = match cargo_dir {
        Some(dir) => dir,
        None => {
            files::mkdir(&parent_dir, ".cargo".as_ref()).map_err(|error| error.to_string())?;
            open_directory(&parent_dir, ".cargo".as_ref()).map_err(|error| error.to_string())?
        }
    };
    if let (true, true, Some(config)) = (changes.0, changes.1, desired_config.as_deref()) {
        return intent::publish_pair(
            &cargo_dir,
            (existing.as_deref(), marker.as_deref()),
            (config, desired_marker.as_deref()),
        );
    }
    if changes.0 {
        files::update(
            &cargo_dir,
            CONFIG,
            existing.as_deref(),
            desired_config.as_deref(),
        )?;
    }
    if changes.1 {
        files::update(
            &cargo_dir,
            MARKER,
            marker.as_deref(),
            desired_marker.as_deref(),
        )?;
    }
    // Do not remove retired launcher files or shared locks. A build may have
    // read their paths before this Cargo config was published.
    Ok(())
}

fn generated_config(config: &str) -> bool {
    config.lines().next().is_some_and(|line| {
        line == HEADER
            || line
                .strip_prefix(HEADER)
                .is_some_and(|line| line.starts_with(" (worktree-scoped,"))
    })
}

fn update_config(
    config: &str,
    parent: &Path,
    owned_threads: Option<&str>,
    wrapper: Option<&str>,
    threads: Option<&str>,
) -> Result<(String, bool), String> {
    let mut expected = toml::from_str::<toml::Table>(config).map_err(|error| error.to_string())?;
    let mut text = config.to_owned();
    let mut had_budget = false;
    for (table, key, desired) in [
        ("build", "rustc-wrapper", wrapper),
        ("env", THREAD_KEYS[0], threads),
        ("env", THREAD_KEYS[1], threads),
    ] {
        let old = expected.get(table).and_then(|table| table.get(key));
        let old = match old {
            Some(value) => {
                had_budget = true;
                let value = value
                    .as_str()
                    .filter(|value| {
                        if table == "build" {
                            build_budget::owns_launcher(parent, Path::new(value))
                        } else {
                            Some(*value) == owned_threads
                        }
                    })
                    .ok_or_else(|| {
                        format!("unrecognized worktree Cargo budget assignment: {table}.{key}")
                    })?;
                Some(value)
            }
            None => None,
        };
        if old == desired {
            continue;
        }
        text = rewrite_assignment(&text, table, key, old, desired)?;
        let entries = expected
            .entry(table.to_string())
            .or_insert_with(|| toml::Value::Table(toml::Table::new()));
        let entries = entries
            .as_table_mut()
            .ok_or_else(|| format!("invalid Cargo [{table}] table"))?;
        if let Some(value) = desired {
            entries.insert(key.to_string(), toml::Value::String(value.to_owned()));
        } else {
            entries.remove(key);
        }
    }
    // A literal header/assignment can occur inside an unrelated multiline TOML
    // value. Verify the edits only changed the intended settings before writing.
    if toml::from_str::<toml::Table>(&text).ok().as_ref() != Some(&expected) {
        return Err("could not isolate generated worktree Cargo budget assignments".into());
    }
    Ok((text, had_budget))
}

fn rewrite_assignment(
    text: &str,
    table: &str,
    key: &str,
    old: Option<&str>,
    desired: Option<&str>,
) -> Result<String, String> {
    let assignment = |value: &str| format!("{key} = \"{}\"\n", toml_basic_string_escape(value));
    let desired = desired.map(assignment);
    let header = format!("[{table}]");
    if let Some(old) = old {
        let line = assignment(old);
        let mut matches = text
            .split_inclusive('\n')
            .scan((0, false), |(offset, in_table), candidate| {
                let start = *offset;
                *offset += candidate.len();
                let plain = candidate.split('#').next().unwrap_or_default().trim();
                if plain.starts_with('[') {
                    *in_table = plain == header;
                }
                Some((start, *in_table && candidate == line))
            })
            .filter(|(_, matches)| *matches);
        let (start, _) = matches
            .next()
            .filter(|_| matches.next().is_none())
            .ok_or_else(|| {
                format!(
                    "could not isolate generated worktree Cargo budget assignment: {table}.{key}"
                )
            })?;
        let mut next = text.to_owned();
        next.replace_range(start..start + line.len(), desired.as_deref().unwrap_or(""));
        return Ok(next);
    }

    let Some(desired) = desired else {
        return Ok(text.to_owned());
    };
    let mut next = String::new();
    let mut in_table = false;
    let mut desired = Some(desired);
    for line in text.split_inclusive('\n') {
        let plain = line.split('#').next().unwrap_or_default().trim();
        if plain.starts_with('[') {
            if in_table {
                next.push_str(desired.take().as_deref().unwrap_or(""));
            }
            in_table = plain == header;
        }
        next.push_str(line);
    }
    if let Some(desired) = desired {
        if !next.ends_with('\n') {
            next.push('\n');
        }
        if !in_table {
            next.push_str(&header);
            next.push('\n');
        }
        next.push_str(&desired);
    }
    Ok(next)
}
