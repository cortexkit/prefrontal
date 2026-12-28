//! Validate worker instructions against the committed tree, with carried inputs and declared dependencies as read-only context.
//! Ordinary launches treat paths, gates and prose refs as advisory. Campaign dispatch
//! uses the same scanner with a strict policy and holds unavailable local references.
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    rc::Rc,
};

mod committed_tree;
mod git_references;
#[cfg(test)]
mod tests;
use committed_tree::CommittedTree;
use git_references::{find_commits, find_fingerprints, ReferenceUses};

#[derive(Debug, Serialize)]
pub struct BriefRefusal {
    pub code: &'static str,
    pub paths: Vec<String>,
    pub gates: Vec<String>,
    pub refs: Vec<String>,
    pub symbols: Vec<String>,
    pub wire_ops: Vec<String>,
    pub checks: Vec<String>,
    pub warnings: Vec<String>,
    pub suggestion: String,
}
impl BriefRefusal {
    pub fn value(&self) -> Value {
        json!({"ok": false, "code": self.code, "error": format!("Brief references are unavailable in the worker's repository/base: paths={:?}; gates={:?}; refs={:?}; symbols={:?}; wire ops={:?}. {}. {}{}", self.paths, self.gates, self.refs, self.symbols, self.wire_ops, self.checks.join("; "), self.suggestion, warning(&self.warnings)), "offending": {"code": self.code, "paths": self.paths, "gates": self.gates, "refs": self.refs, "symbols": self.symbols, "wire_ops": self.wire_ops, "checks": self.checks, "suggestion": self.suggestion}, "warnings": self.warnings, "suggestion": self.suggestion})
    }
}

pub fn git(root: &Path, args: &[&str]) -> Option<String> {
    let output = git_output(root, args, None)?;
    Some(String::from_utf8_lossy(&output).trim().to_owned())
}

fn git_output(root: &Path, args: &[&str], stdin: Option<&[u8]>) -> Option<Vec<u8>> {
    let command =
        crate::git_policy::command(root, std::ffi::OsStr::new("git"), false, args).ok()?;
    #[cfg(test)]
    tests::record_git_call(args);
    let output = crate::command_deadline::run_command_with_wall_clock_deadline(
        command,
        stdin,
        std::time::Duration::from_secs(5),
        || {},
    )
    .ok()?;
    output.status.success().then_some(output.stdout)
}
pub fn at_base(root: &Path, base: &str, path: &str) -> bool {
    if crate::git_policy::positional(base, "base").is_err() {
        return false;
    }
    git(root, &["ls-tree", "--name-only", base, "--", path]).is_some_and(|s| !s.is_empty())
}

/// Named internal documents and helper scripts are copied into the worker even
/// when they are absent from the committed base tree. A named directory under
/// those roots is copied file by file, so it exists for the worker too; naming
/// a root itself copies nothing.
fn carried_input_exists(root: &Path, path: &str) -> bool {
    let path = path
        .strip_prefix("./")
        .unwrap_or(path)
        .trim_end_matches('/');
    if !crate::internal_docs::is_carried_path(path)
        || crate::internal_docs::CARRIED_ROOTS.contains(&path)
        || !Path::new(path)
            .components()
            .all(|component| matches!(component, std::path::Component::Normal(_)))
    {
        return false;
    }
    std::fs::symlink_metadata(root.join(path))
        .is_ok_and(|metadata| metadata.is_file() || metadata.is_dir())
}

pub fn commit_resolves(root: &Path, reference: &str) -> bool {
    if crate::git_policy::positional(reference, "reference").is_err() {
        return false;
    }
    git(
        root,
        &["cat-file", "-e", &format!("{reference}^{{commit}}")],
    )
    .is_some()
}

struct BaseManifests {
    cargo: Option<String>,
    lock: Option<String>,
    package: Option<String>,
}

impl BaseManifests {
    fn read(root: &Path, base: &str) -> Self {
        Self {
            cargo: read_base(root, base, "Cargo.toml"),
            lock: read_base(root, base, "Cargo.lock"),
            package: read_base(root, base, "package.json"),
        }
    }

    fn contents(&self) -> impl Iterator<Item = &str> {
        [
            self.cargo.as_deref(),
            self.lock.as_deref(),
            self.package.as_deref(),
        ]
        .into_iter()
        .flatten()
    }

    fn declares_commit_pin(&self, reference: &str) -> bool {
        self.contents().any(|manifest| {
            manifest.contains(reference)
                && (manifest.contains("git+") || manifest.contains("git ="))
        })
    }
}

/// These roots are read-only resolution context, not authority to launch or edit there.
#[derive(Default)]
pub struct DispatchReferenceContext {
    pub repository_roots: Vec<PathBuf>,
    pub workspace_roots: Vec<PathBuf>,
    pub named_repository_roots: Vec<(String, PathBuf)>,
    /// Planned paths by slice id, restricted to the campaign being dispatched.
    /// These resolve brief references, not edit authority or dependency readiness.
    pub campaign_paths: BTreeMap<String, Vec<String>>,
}

impl DispatchReferenceContext {
    pub fn from_registry(
        root: &Path,
        brief: &str,
        registry: &crate::projects_consumer::ProjectsEnumerateResult,
    ) -> Self {
        let owns_root = |project: &crate::projects_consumer::EnumeratedProject| {
            project
                .roots
                .iter()
                .any(|candidate| Path::new(candidate) == root)
                || project
                    .root_records
                    .iter()
                    .flatten()
                    .any(|record| Path::new(&record.root) == root)
        };
        let workspace_ids = registry
            .projects
            .iter()
            .filter(|project| owns_root(project))
            .filter_map(|project| project.workspace_id.as_deref())
            .collect::<BTreeSet<_>>();
        let lower = brief.to_ascii_lowercase();
        let projects = registry.projects.iter().filter(|project| {
            owns_root(project)
                || project
                    .workspace_id
                    .as_deref()
                    .is_some_and(|id| workspace_ids.contains(id))
                || (!project.name.is_empty() && lower.contains(&project.name.to_ascii_lowercase()))
        });
        Self {
            repository_roots: projects
                .flat_map(|project| {
                    project.roots.iter().map(PathBuf::from).chain(
                        project
                            .root_records
                            .iter()
                            .flatten()
                            .map(|record| PathBuf::from(&record.root)),
                    )
                })
                .collect(),
            workspace_roots: registry
                .workspaces
                .iter()
                .filter(|workspace| workspace_ids.contains(workspace.workspace_id.as_str()))
                .filter_map(|workspace| workspace.root.as_ref().map(PathBuf::from))
                .collect(),
            named_repository_roots: registry
                .projects
                .iter()
                .flat_map(|project| {
                    project
                        .roots
                        .iter()
                        .map(|root| (project.name.to_ascii_lowercase(), PathBuf::from(root)))
                        .chain(project.root_records.iter().flatten().map(|record| {
                            (
                                project.name.to_ascii_lowercase(),
                                PathBuf::from(&record.root),
                            )
                        }))
                })
                .collect(),
            campaign_paths: BTreeMap::new(),
        }
    }
}

fn reference_repositories(
    root: &Path,
    brief: &str,
    context: &DispatchReferenceContext,
    manifests: &BaseManifests,
) -> BTreeSet<PathBuf> {
    let mut roots = BTreeSet::from([root.to_path_buf()]);
    roots.extend(context.repository_roots.iter().cloned());
    let mut workspaces = context.workspace_roots.clone();
    if let Some(parent) = root.parent() {
        workspaces.push(parent.to_path_buf());
    }
    // Linked worktrees are not usually beside the other workspace repositories.
    if let Some(common) = git(
        root,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    ) {
        if let Some(parent) = Path::new(&common).parent().and_then(Path::parent) {
            workspaces.push(parent.to_path_buf());
        }
    }
    for workspace in workspaces {
        if let Ok(entries) = std::fs::read_dir(workspace) {
            roots.extend(
                entries
                    .flatten()
                    .map(|entry| entry.path())
                    .filter(|path| path.join(".git").exists()),
            );
        }
    }
    // Local Git dependencies may live outside the workspace. Never fetch a URL:
    // resolve its repository name among local roots, or its file:// checkout.
    let manifests = manifests.contents().collect::<Vec<_>>().join("\n");
    let context_text = format!("{brief}\n{manifests}");
    let lower = context_text.to_ascii_lowercase();
    roots.extend(
        context
            .named_repository_roots
            .iter()
            .filter(|(name, _)| !name.is_empty() && lower.contains(name))
            .map(|(_, root)| root.clone()),
    );
    for token in context_text.split(|ch: char| ch.is_whitespace() || "`\"'()[]{},;=".contains(ch)) {
        if let Some(path) = token.strip_prefix("file://") {
            roots.insert(PathBuf::from(path));
        } else if Path::new(token).is_absolute() && Path::new(token).join(".git").exists() {
            roots.insert(PathBuf::from(token));
        }
    }
    roots
        .into_iter()
        .map(|path| path.canonicalize().unwrap_or(path))
        .collect()
}

struct SiblingDependency {
    repository: PathBuf,
    directory: PathBuf,
}

#[derive(Default)]
struct DependencyReferences {
    siblings: Vec<SiblingDependency>,
    cargo: BTreeMap<String, String>,
}

impl DependencyReferences {
    fn note(&self, reference: &str) -> Option<String> {
        if Path::new(reference)
            .components()
            .any(|part| part == std::path::Component::ParentDir)
        {
            return None;
        }
        if let Some(sibling) = self
            .siblings
            .iter()
            .find(|sibling| sibling.resolves(reference))
        {
            return Some(sibling.note(reference));
        }
        let mut components = reference.strip_prefix("./").unwrap_or(reference).split('/');
        let first = components.next()?;
        let name = if first == "crates" {
            components.next()?
        } else {
            first
        };
        let version = self.cargo.get(name)?;
        // A dependency's source layout need not exist in the campaign checkout.
        Some(format!(
            "Brief path note: {reference}: external (dependency {name} {version})"
        ))
    }
}

impl SiblingDependency {
    fn resolves(&self, reference: &str) -> bool {
        // A declared crate does not make unrelated files in its repository available.
        let reference = Path::new(reference);
        !reference.is_absolute()
            && !reference
                .components()
                .any(|part| part == std::path::Component::ParentDir)
            && self
                .repository
                .join(reference)
                .canonicalize()
                .is_ok_and(|path| path.starts_with(&self.directory))
    }

    fn note(&self, reference: &str) -> String {
        format!(
            "Brief path note: {reference}: external (sibling {}) at {}",
            self.repository
                .file_name()
                .unwrap_or_default()
                .to_string_lossy(),
            self.repository.join(reference).display()
        )
    }
}

fn node_workspace_paths(package: &Value) -> Vec<String> {
    package
        .get("workspaces")
        .and_then(|value| {
            value
                .as_array()
                .or_else(|| value.get("packages")?.as_array())
        })
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn dependency_references(
    root: &Path,
    base: &str,
    existing: &CommittedTree<'_>,
    base_manifests: &BaseManifests,
) -> DependencyReferences {
    let mut references = DependencyReferences::default();
    let cargo_workspace = base_manifests
        .cargo
        .as_deref()
        .and_then(|text| toml::from_str::<toml::Value>(text).ok());
    let package = base_manifests
        .package
        .as_deref()
        .and_then(|text| serde_json::from_str::<Value>(text).ok());
    let cargo_members = cargo_workspace
        .as_ref()
        .and_then(|value| value.get("workspace")?.get("members")?.as_array())
        .into_iter()
        .flatten()
        .filter_map(toml::Value::as_str)
        .collect::<Vec<_>>();
    let cargo_excludes = cargo_workspace
        .as_ref()
        .and_then(|value| value.get("workspace")?.get("exclude")?.as_array())
        .into_iter()
        .flatten()
        .filter_map(toml::Value::as_str)
        .collect::<Vec<_>>();
    let node_members = package
        .as_ref()
        .map(node_workspace_paths)
        .unwrap_or_default();
    let mut paths = Vec::new();
    // Dirty manifests must not supply dependencies absent from the checked base.
    let manifests: BTreeSet<_> = existing
        .files_with_suffix("Cargo.toml")
        .iter()
        .chain(existing.files_with_suffix("package.json"))
        .copied()
        .collect();
    for manifest in manifests.into_iter().filter(|&path| {
        if matches!(path, "Cargo.toml" | "package.json") {
            return true;
        }
        let Some((directory, name)) = path.rsplit_once('/') else {
            return false;
        };
        let members = match name {
            "Cargo.toml" => cargo_members.clone(),
            "package.json" => node_members.iter().map(String::as_str).collect(),
            _ => return false,
        };
        let matches_directory = |member: &&str| {
            glob::Pattern::new(member.trim_end_matches('/')).is_ok_and(|pattern| {
                pattern.matches_with(
                    directory,
                    glob::MatchOptions {
                        require_literal_separator: true,
                        ..Default::default()
                    },
                )
            })
        };
        members.iter().any(matches_directory)
            && !(name == "Cargo.toml" && cargo_excludes.iter().any(matches_directory))
    }) {
        let member_manifest;
        let text = match manifest {
            "Cargo.toml" => base_manifests.cargo.as_deref(),
            "package.json" => base_manifests.package.as_deref(),
            _ => {
                member_manifest = read_base(root, base, manifest);
                member_manifest.as_deref()
            }
        };
        let Some(text) = text else {
            continue;
        };
        let directory = Path::new(manifest).parent().unwrap_or(Path::new(""));
        if manifest.ends_with("Cargo.toml") {
            for (alias, spec) in crate::worktree::cargo_dependency_specs(text) {
                if let Some(path) = spec.get("path").and_then(toml::Value::as_str) {
                    paths.push(directory.join(path));
                }
                if spec.get("workspace").and_then(toml::Value::as_bool) == Some(true) {
                    continue;
                }
                let name = spec
                    .get("package")
                    .and_then(toml::Value::as_str)
                    .unwrap_or(&alias);
                let version = spec
                    .as_str()
                    .or_else(|| spec.get("version")?.as_str())
                    .unwrap_or("*");
                references.cargo.insert(name.to_owned(), version.to_owned());
            }
        } else if let Ok(package) = serde_json::from_str::<Value>(text) {
            for section in [
                "dependencies",
                "devDependencies",
                "optionalDependencies",
                "peerDependencies",
            ] {
                for spec in package
                    .get(section)
                    .and_then(Value::as_object)
                    .into_iter()
                    .flat_map(|entries| entries.values())
                    .filter_map(Value::as_str)
                {
                    if let Some(path) = spec
                        .strip_prefix("file:")
                        .or_else(|| spec.strip_prefix("link:"))
                        .or_else(|| spec.strip_prefix("workspace:"))
                        .filter(|path| path.starts_with('.') || Path::new(path).is_absolute())
                    {
                        paths.push(directory.join(path));
                    }
                }
            }
            paths.extend(
                node_workspace_paths(&package)
                    .into_iter()
                    .map(|path| directory.join(path)),
            );
        }
    }
    if paths.is_empty() {
        return references;
    }
    let mut roots = BTreeSet::from([root.to_path_buf()]);
    // Task worktrees can live away from the checkout whose sibling paths Cargo uses.
    if let Some(common) = git(
        root,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    ) {
        if let Some(primary) = Path::new(&common).parent() {
            roots.insert(primary.to_path_buf());
        }
    }
    let mut dependencies = BTreeMap::new();
    for root in roots
        .into_iter()
        .filter_map(|root| root.canonicalize().ok())
    {
        let Some(parent) = root.parent() else {
            continue;
        };
        for path in &paths {
            let pattern = root.join(path).to_string_lossy().into_owned();
            let Ok(entries) = glob::glob(&pattern) else {
                continue;
            };
            for directory in entries
                .flatten()
                .filter_map(|path| path.canonicalize().ok())
            {
                let Some(name) = directory
                    .strip_prefix(parent)
                    .ok()
                    .and_then(|path| path.components().next())
                else {
                    continue;
                };
                let repository = parent.join(name);
                if repository != root && directory.is_dir() {
                    dependencies.insert(directory, repository);
                }
            }
        }
    }
    references.siblings = dependencies
        .into_iter()
        .map(|(directory, repository)| SiblingDependency {
            repository,
            directory,
        })
        .collect();
    references
}

fn structured_references(brief: &str) -> String {
    fn collect(value: &Value, key: &str, output: &mut String) {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields {
                    collect(value, key, output);
                }
            }
            Value::Array(values) => {
                for value in values {
                    collect(value, key, output);
                }
            }
            Value::String(value) if !value.contains(['`', '\n', '\r']) => {
                let verb = match key {
                    "outputs" | "declared_outputs" | "generated_outputs" | "new_files" => {
                        "Create output"
                    }
                    "symbols" => "Read symbol",
                    "method" | "wire_ops" => "Read op",
                    "rev" | "commit" | "dependency_commit" | "dependency_commits"
                    | "dependency-commit" | "dependency-commits" => "Read commit",
                    "path" | "paths" | "refs" => "Read",
                    _ => return,
                };
                output.push_str(&format!("\n{verb} `{value}`."));
            }
            _ => {}
        }
    }
    let mut output = String::new();
    let mut fenced = false;
    let mut example_block = false;
    let mut previous = "";
    for line in brief.lines() {
        if line.trim_start().starts_with("```") {
            if !fenced {
                example_block =
                    previous.to_ascii_lowercase().contains("example") || line.contains("output");
            }
            fenced = !fenced;
            continue;
        }
        if fenced && example_block {
            continue;
        }
        if !line.trim().is_empty() {
            previous = line;
        }
        if let Some(start) = line.find('{') {
            let object = line[start..].trim().trim_end_matches(['`', '.', '!', '?']);
            if let Ok(value) = serde_json::from_str::<Value>(object) {
                collect(&value, "", &mut output);
            }
        }
    }
    output
}

#[derive(Debug, PartialEq, Eq)]
pub enum ReferenceKind {
    Path,
    Symbol,
    Field,
    Dotted,
    WireOp,
    Commit,
    Prose,
}

fn identifier(token: &str) -> bool {
    token
        .chars()
        .next()
        .is_some_and(|ch| ch.is_ascii_alphabetic() || ch == '_')
        && token
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

fn known_extension(token: &str) -> bool {
    token.rsplit_once('.').is_some_and(|(_, ext)| {
        [
            "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "json", "jsonc", "jcs", "sha256", "toml",
            "yaml", "yml", "md", "txt", "sh", "py", "go", "c", "h", "cpp", "hpp", "java", "kt",
            "swift", "proto", "sql", "html", "css", "scss", "xml", "lock", "wasm",
        ]
        .contains(&ext)
    })
}

pub fn classify(
    token: &str,
    explicit: bool,
    symbol_context: bool,
    wire_context: bool,
    top_level: &BTreeSet<&str>,
    crate_relative: bool,
) -> ReferenceKind {
    if crate::revision_token::is_candidate(token, true, false) {
        return ReferenceKind::Commit;
    }
    // A path written from a crate root names no top-level entry in its first
    // segment, so a resolved crate-relative candidate stands in for it, just
    // as the full repository path would.
    if is_path(token, top_level, crate_relative) && (token.contains('/') || explicit) {
        return ReferenceKind::Path;
    }
    if explicit && !token.contains('/') {
        if token.contains('.') && token.split('.').all(identifier) {
            return if symbol_context {
                ReferenceKind::Field
            } else if wire_context {
                ReferenceKind::WireOp
            } else {
                ReferenceKind::Dotted
            };
        }
        if symbol_context && identifier(token) {
            return ReferenceKind::Symbol;
        }
    }
    ReferenceKind::Prose
}

fn slash_ref_context(tokens: &[&str], words: &[&str], i: usize) -> bool {
    // The wording must introduce this token, not another reference elsewhere
    // in the sentence. For example, "merge the contract `tool-provider/v1`"
    // names a contract, not a branch.
    let mut before = (0..i)
        .rev()
        .take_while(|&j| !words[j].ends_with(['.', '!', '?', ';', ',']))
        .map(|j| tokens[j].to_ascii_lowercase())
        .filter(|word| !matches!(word.as_str(), "a" | "an" | "the" | "="));
    match before.next().as_deref() {
        Some(
            "branch" | "ref" | "tag" | "commit" | "base" | "merge" | "rebase" | "cherry-pick"
            | "checkout",
        ) => true,
        Some("onto") => matches!(before.next().as_deref(), Some("settle" | "rebase")),
        Some("into") => before.next().as_deref() == Some("merge"),
        _ => false,
    }
}

fn is_format_version_tag(reference: &str) -> bool {
    let Some((name, version)) = reference.split_once("/v") else {
        return false;
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        && match version.split_once('.') {
            Some((major, minor)) => digits(major) && digits(minor),
            None => digits(version),
        }
}

fn wire_context(tokens: &[&str], words: &[&str], i: usize) -> bool {
    let operation_word = |token: &str| {
        matches!(
            token.to_ascii_lowercase().as_str(),
            "op" | "ops"
                | "operation"
                | "operations"
                | "method"
                | "call"
                | "rpc"
                | "wire"
                | "request"
                | "reply"
                | "refusal"
        )
    };
    let ends_clause = |word: &str| word.ends_with(['.', '!', '?', ';', ',']);
    // Accept "call the `name`", but don't let a label apply to the next clause
    // or to an unrelated identifier somewhere else on the line.
    let before = (0..i)
        .rev()
        .take_while(|&j| !ends_clause(words[j]))
        .map(|j| tokens[j])
        .find(|word| {
            !matches!(
                word.to_ascii_lowercase().as_str(),
                "a" | "an" | "the" | "existing"
            )
        });
    before.is_some_and(operation_word)
        || (!ends_clause(words[i]) && tokens.get(i + 1).is_some_and(|word| operation_word(word)))
}

pub fn source_identifier_resolves(
    root: &Path,
    base: &str,
    token: &str,
    kind: &ReferenceKind,
) -> bool {
    if crate::git_policy::positional(base, "base").is_err() {
        return false;
    }
    let source_extensions = [
        "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "py", "go", "c", "h", "cpp", "hpp", "java",
        "kt", "swift", "proto",
    ];
    let config_extensions = ["yaml", "yml", "json", "toml", "plist"];
    let prefix = format!("{base}:");
    let matching_files = |needle: &str, whole_word: bool, paths: &[String]| -> Vec<String> {
        let mut args = vec!["grep", "-l", "-F"];
        if whole_word {
            args.push("-w");
        }
        args.extend(["-e", needle, base, "--"]);
        args.extend(paths.iter().map(String::as_str));
        git(root, &args)
            .unwrap_or_default()
            .lines()
            .filter_map(|file| file.strip_prefix(&prefix))
            .filter(|path| {
                Path::new(path)
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .is_some_and(|ext| {
                        source_extensions.contains(&ext)
                            || (kind == &ReferenceKind::Dotted && config_extensions.contains(&ext))
                    })
            })
            .map(str::to_owned)
            .collect()
    };
    if kind == &ReferenceKind::WireOp && !matching_files(token, false, &[]).is_empty() {
        return true;
    }
    // Keep narrowing the set of files so all parts appear in the same file.
    // Wire ops keep their existing module/member fallback.
    let part_limit = if kind == &ReferenceKind::WireOp {
        2
    } else {
        usize::MAX
    };
    let mut parts = token.splitn(part_limit, '.');
    let mut paths = matching_files(parts.next().unwrap_or(token), true, &[]);
    for part in parts {
        if paths.is_empty() {
            return false;
        }
        paths = matching_files(part, true, &paths);
    }
    !paths.is_empty()
}
pub fn read_base(root: &Path, base: &str, path: &str) -> Option<String> {
    crate::git_policy::positional(base, "base").ok()?;
    git(root, &["show", &format!("{base}:{path}")])
}
/// The body of the first heading that names gates ("Required gates", "Gates", "Local
/// gates"; repositories title it differently). With `nested`, subheadings stay inside
/// the section and only a heading at the same or a higher level ends it, so a guide can
/// group its gates under "### Lint" or "### Tests".
fn gate_section(contents: &str, nested: bool) -> Option<String> {
    let mut active: Option<usize> = None;
    let mut lines = Vec::new();
    for line in contents.lines() {
        if line.starts_with('#') {
            let level = line.chars().take_while(|c| *c == '#').count();
            if let Some(open) = active {
                if !nested || level <= open {
                    break;
                }
                lines.push(line);
                continue;
            }
            let names_gates = line
                .trim_start_matches('#')
                .trim()
                .to_ascii_lowercase()
                .split_whitespace()
                .any(|word| word == "gate" || word == "gates");
            active = names_gates.then_some(level);
        } else if active.is_some() {
            lines.push(line);
        }
    }
    let section = lines.join("\n");
    (!section.trim().is_empty()).then(|| section.trim().to_owned())
}

pub fn documented_gate(root: &Path, base: &str) -> String {
    // The repository's worker guide is written for workers and names the exact commands,
    // so its gate section outranks STRUCTURE.md's.
    if let Some(section) = read_base(root, base, crate::worktree::worker_guide::WORKER_GUIDE_PATH)
        .and_then(|contents| gate_section(&contents, true))
    {
        return section;
    }
    if let Some(section) =
        read_base(root, base, "STRUCTURE.md").and_then(|contents| gate_section(&contents, false))
    {
        return section;
    }
    // A repository's own gate script outranks generic package scripts: a Rust repository
    // may carry a package.json for tooling while its real gate is the script.
    for script in ["scripts/local-gates.sh", "scripts/rust-test-gate.sh"] {
        if at_base(root, base, script) {
            return format!("bash {script}");
        }
    }
    if let Some(package) =
        read_base(root, base, "package.json").and_then(|s| serde_json::from_str::<Value>(&s).ok())
    {
        if let Some(scripts) = package.get("scripts").and_then(Value::as_object) {
            let gates: Vec<_> = ["test", "build", "typecheck", "lint", "check", "test:ci"]
                .into_iter()
                .filter(|key| scripts.contains_key(*key))
                .map(|key| format!("npm run {key}"))
                .collect();
            if !gates.is_empty() {
                return gates.join("; ");
            }
        }
    }
    if at_base(root, base, "Cargo.toml") {
        return "cargo fmt --all --check; cargo test --workspace".into();
    }
    "No documented gate at this base; correct the brief before launching.".into()
}

pub fn slice_verification(root: &Path, base: &str, gate: &str) -> String {
    let has_guide = at_base(root, base, crate::worktree::worker_guide::WORKER_GUIDE_PATH);
    let instruction = if has_guide {
        "follow the worker guide, .cortexkit/WORKER.md, included in this brief. It says what you run before you deliver."
    } else {
        "run the tests that cover what you changed, plus the typecheck."
    };
    let mut verification = format!("Verification (from {base}): {instruction} The repository's full gates are the head's to run on the merged batch, not yours: {gate}");
    // A guide says how its repository formats and builds. A general rule beside
    // it can contradict it, and the worker then has to stop and ask.
    if !has_guide && at_base(root, base, "Cargo.toml") {
        verification.push_str("\nRun cargo fmt --all in your checkout before committing, not as a remote job. Serialize cargo invocations (never parallel cargo).");
    }
    verification
}

fn markdown_token(mut token: &str) -> (&str, bool) {
    let mut explicit = false;
    loop {
        token = token.trim_end_matches([',', ';', '.', ':', '?', '!']);
        let mut unwrapped = false;
        for (open, close) in [
            ("**", "**"),
            ("__", "__"),
            ("*", "*"),
            ("_", "_"),
            ("`", "`"),
            ("\"", "\""),
            ("'", "'"),
            ("(", ")"),
            ("[", "]"),
            ("{", "}"),
        ] {
            if let Some(inner) = token.strip_prefix(open).and_then(|s| s.strip_suffix(close)) {
                token = inner;
                explicit |= open == "`";
                unwrapped = true;
                break;
            }
        }
        if unwrapped {
            continue;
        }
        // A Markdown link cites its destination, not the label before it.
        if let Some(destination) = token
            .rsplit_once("](")
            .and_then(|(_, destination)| destination.strip_suffix(')'))
        {
            explicit = true;
            token = destination
                .strip_prefix('<')
                .and_then(|s| s.strip_suffix('>'))
                .unwrap_or(destination);
            continue;
        }
        return (token, explicit);
    }
}

fn strip_spanning_emphasis(words: &mut [&str]) {
    let mut openers = BTreeMap::new();
    let mut code_ticks = None;
    for i in 0..words.len() {
        let word = words[i];
        let starts_in_code = code_ticks.is_some();
        for run in word.as_bytes().split(|&byte| byte != b'`') {
            if !run.is_empty() {
                match code_ticks {
                    None => code_ticks = Some(run.len()),
                    Some(ticks) if ticks == run.len() => code_ticks = None,
                    _ => {}
                }
            }
        }
        let word = word
            .trim_start_matches(['"', '\'', '(', '[', '{'])
            .trim_end_matches(['"', '\'', ')', ']', '}', ',', ';', '.', ':', '?', '!']);
        let after_open = word.trim_start_matches(if word.starts_with('*') { '*' } else { '_' });
        let open = &word[..word.len() - after_open.len()];
        let before_close = word.trim_end_matches(if word.ends_with('*') { '*' } else { '_' });
        let close = &word[before_close.len()..];
        // Single-token wrappers are handled by markdown_token. Unpaired runs
        // stay literal, so a path such as _private/module.rs keeps its prefix.
        if open == close {
            continue;
        }
        // A trailing wildcard after a slash is part of a path, not Markdown.
        if !close.is_empty()
            && code_ticks.is_none()
            && !(close.starts_with('*') && before_close.ends_with('/'))
        {
            if let Some((start, after_open)) = openers.remove(close) {
                words[start] = after_open;
                words[i] = before_close;
                continue;
            }
        }
        if !open.is_empty() && !starts_in_code {
            openers.entry(open).or_insert((i, after_open));
        }
    }
}

pub fn tokens(line: &str) -> Vec<&str> {
    let mut words: Vec<_> = line
        .split_whitespace()
        .map(|s| {
            // Briefs embedded in JSON can carry literal whitespace escapes.
            // They delimit prose, not filenames; trim closing punctuation only
            // after cutting the escape so `main.rs)\nfence` names `main.rs`.
            ["\\n", "\\r", "\\t"]
                .iter()
                .filter_map(|escape| s.find(escape))
                .min()
                .map(|end| &s[..end])
                .unwrap_or(s)
        })
        .collect();
    strip_spanning_emphasis(&mut words);
    for word in &mut words {
        let (s, _) = markdown_token(word);
        let s = s
            .strip_prefix('`')
            .map(|s| s.split('`').next().unwrap_or(s))
            .unwrap_or(s);
        // A placeholder keeps its angle brackets (`<sha>` is judged as
        // `<sha>`), but the Markdown and prose punctuation around it is not
        // part of the ref: without this trim a wrapped placeholder keeps a
        // stray backtick in the `Brief ref note` naming it.
        *word = if s.contains(['<', '>']) {
            s.trim_start_matches(|c: char| "`\"'()[]{},;".contains(c))
                .trim_end_matches(|c: char| "`\"'()[]{},;.:".contains(c))
        } else {
            s.trim_start_matches(|c: char| "`\"'()[]{},;<>".contains(c))
                .trim_end_matches(|c: char| "`\"'()[]{},;<>.:".contains(c))
        };
    }
    words
}

/// Reduce a brief token to the bare reference it names: drop a `:line`
/// (or `<rev>:<path>`) suffix and the sentence punctuation prose leaves
/// around it, so `head_tools?`, `file.rs:42.` and `<sha>;` are judged as
/// `head_tools`, `file.rs` and `<sha>`. Path and Git-ref checks share this so
/// a token is stripped the same way whichever check reads it.
pub fn bare_reference(token: &str) -> &str {
    token
        .split(':')
        .next()
        .unwrap_or(token)
        .trim_start_matches(|c: char| "`\"'()[]{},;".contains(c))
        .trim_end_matches(['?', '!', '.', ',', ';', ':', ')', ']', '"', '\'', '`'])
}

/// Name the committed full paths a token resolves to. A candidate that is a
/// directory inside a crate names the directory itself, not the first file
/// below it, so a reader can open the reference it was given.
fn location_note(root: &Path, token: &str, found: &[String]) -> Option<String> {
    let named = found
        .iter()
        .map(|entry| {
            if entry.ends_with(&format!("/{token}")) && root.join(entry).is_dir() {
                format!("{entry} (directory)")
            } else {
                entry.clone()
            }
        })
        .collect::<Vec<_>>();
    location_note_naming(token, &named)
}

fn location_note_naming(token: &str, found: &[String]) -> Option<String> {
    Some(match found {
        [] => return None,
        [only] => format!("Brief location note: {token} found at {only}"),
        [first, second] => format!("Brief location note: {token} matches {first} and {second}"),
        [first, second, third] => {
            format!("Brief location note: {token} matches {first}, {second} and {third}")
        }
        _ => format!(
            "Brief location note: {token} matches {} files; the brief doesn't say which.",
            found.len()
        ),
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MarkupTagKind {
    Opening,
    Closing,
    SelfClosing,
}

fn markup_tag(token: &str) -> Option<(&str, MarkupTagKind)> {
    let token = token.trim_matches('`');
    let body = token.strip_prefix('<')?;
    let (closing, body) = if let Some(body) = body.strip_prefix('/') {
        (true, body)
    } else {
        (false, body)
    };
    let name_end = body
        .find(|ch: char| !(ch.is_ascii_alphanumeric() || "-_:".contains(ch)))
        .unwrap_or(body.len());
    let name = &body[..name_end];
    if !name
        .chars()
        .next()
        .is_some_and(|ch| ch.is_ascii_alphabetic())
    {
        return None;
    }
    let suffix = &body[name_end..];
    let kind = if closing && suffix == ">" {
        MarkupTagKind::Closing
    } else if !closing && suffix == "/>" {
        MarkupTagKind::SelfClosing
    } else if !closing && (suffix.is_empty() || suffix == ">") {
        MarkupTagKind::Opening
    } else {
        return None;
    };
    Some((name, kind))
}

/// Pair markup across lines so placeholders such as `git show <rev>` stay references.
fn paired_markup_tags(brief: &str) -> BTreeSet<String> {
    let mut opening = BTreeSet::new();
    let mut closing = BTreeSet::new();
    let mut self_closing = BTreeSet::new();
    for token in brief.split_whitespace() {
        let Some((name, kind)) = markup_tag(token) else {
            continue;
        };
        match kind {
            MarkupTagKind::Opening => {
                opening.insert(name.to_owned());
            }
            MarkupTagKind::Closing => {
                closing.insert(name.to_owned());
            }
            MarkupTagKind::SelfClosing => {
                self_closing.insert(name.to_owned());
            }
        }
    }
    opening
        .intersection(&closing)
        .cloned()
        .chain(self_closing)
        .collect()
}

fn is_markup_tag_token(token: &str, tags: &BTreeSet<String>) -> bool {
    match markup_tag(token) {
        Some((_, MarkupTagKind::Closing | MarkupTagKind::SelfClosing)) => true,
        Some((name, MarkupTagKind::Opening)) => tags.contains(name),
        None => false,
    }
}

pub fn is_path(token: &str, top_level: &BTreeSet<&str>, crate_relative: bool) -> bool {
    let (parent, name) = token
        .strip_suffix('/')
        .unwrap_or(token)
        .rsplit_once('/')
        .unwrap_or(("", token));
    let versioned_name = name
        .rsplit_once('@')
        .is_some_and(|(unversioned, version)| unversioned.contains('.') && !version.is_empty());
    !token.starts_with(['/', '~', '$', '-'])
        && !token.chars().any(char::is_whitespace)
        && !token.contains("://")
        && !token.contains("..")
        && !token.contains(['<', '>', ':', '=', '{', '}', '\'', '"', ',', '$', '|', ';'])
        && (name.rsplit_once('.').is_some_and(|(stem, ext)| {
                if token.ends_with('/') {
                    identifier(parent) && identifier(stem) && identifier(ext)
                } else {
                    !stem.is_empty()
                        && match parent {
                            "" => known_extension(token),
                            // Keep version-qualified names eligible for the separate version check.
                            _ if token.starts_with("./") || versioned_name => {
                                ext.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
                            }
                            // Slash-separated names can be API operations, so require a
                            // recognized file extension when there is no other path evidence.
                            _ => [
                                "rs", "ts", "tsx", "js", "mjs", "json", "jsonc", "md", "toml",
                                "yaml", "yml", "sql", "sh", "py", "swift", "kt", "go", "txt",
                                "lock", "html", "css", "svg", "png",
                            ]
                            .iter()
                            .any(|known| ext.eq_ignore_ascii_case(known)),
                        }
                }
            })
            || token
                .strip_prefix("./")
                .unwrap_or(token)
                .split('/')
                .next()
                .is_some_and(|first| top_level.contains(first))
            // A directory inside a crate, such as `tests/it/fixtures`, starts
            // with a word that is also plain prose, so a directory the base
            // already holds is judged as a path rather than as prose.
            || (token.contains('/') && crate_relative))
}

enum DirectoryPrefixResolution {
    Resolved { path: String, rule: &'static str },
    Ambiguous(Vec<String>),
}

/// Resolve a numbered or abbreviated filename only within its committed parent directory.
fn directory_prefix_resolution(
    existing: &CommittedTree<'_>,
    path: &str,
) -> Option<DirectoryPrefixResolution> {
    let path = path.strip_prefix("./").unwrap_or(path);
    if path.contains(['*', '?', '[', ']']) {
        return None;
    }
    let (directory, prefix) = path.rsplit_once('/').unwrap_or(("", path));
    if prefix.is_empty() {
        return None;
    }
    let directory_prefix = if directory.is_empty() {
        String::new()
    } else {
        format!("{directory}/")
    };
    let search_prefix = format!("{directory_prefix}{prefix}");
    let candidates: BTreeSet<String> = existing
        .files_with_prefix(&search_prefix)
        .filter_map(|entry| {
            let remainder = entry.strip_prefix(&directory_prefix)?;
            let child = remainder.split('/').next()?;
            (child.starts_with(prefix) && child != prefix).then(|| {
                if directory.is_empty() {
                    child.to_owned()
                } else {
                    format!("{directory}/{child}")
                }
            })
        })
        .collect();
    if candidates.is_empty() {
        return None;
    }

    let boundary_matches: Vec<_> = candidates
        .iter()
        .filter(|candidate| {
            let child = candidate.rsplit('/').next().unwrap_or(candidate);
            let Some(next) = child[prefix.len()..].chars().next() else {
                return false;
            };
            matches!(next, '-' | '_' | '.')
                || prefix
                    .chars()
                    .next_back()
                    .is_some_and(|previous| previous.is_ascii_digit() != next.is_ascii_digit())
        })
        .cloned()
        .collect();
    match boundary_matches.as_slice() {
        [matched] => Some(DirectoryPrefixResolution::Resolved {
            path: matched.clone(),
            rule: "directory-prefix-token-boundary",
        }),
        [_, _, ..] => Some(DirectoryPrefixResolution::Ambiguous(boundary_matches)),
        [] if candidates.len() == 1 && prefix.chars().count() >= 3 => {
            Some(DirectoryPrefixResolution::Resolved {
                path: candidates.into_iter().next().unwrap(),
                rule: "unique-directory-prefix-at-least-three-characters",
            })
        }
        [] if candidates.len() > 1 => Some(DirectoryPrefixResolution::Ambiguous(
            candidates.into_iter().collect(),
        )),
        [] => None,
    }
}

/// Full repository paths a brief token resolves to at the checked base.
///
/// Beyond an exact path and a path suffix, a path may be written relative to
/// the root of a workspace crate: `tests/persona_material_contract.rs` and
/// `tests/it/fixtures` are how a worker names files inside
/// `crates/prefrontal-core-module/`. A directory resolves when any committed
/// file lives under it, and a glob resolves when it matches a committed path.
/// Distinct candidates are retained so location notes can show ambiguity
/// without choosing a path.
fn crate_relative_candidates(
    existing: &CommittedTree<'_>,
    crate_roots: &BTreeSet<String>,
    path: &str,
) -> Vec<String> {
    let path = path
        .strip_prefix("./")
        .unwrap_or(path)
        .trim_end_matches('/');
    if path.is_empty() || path.split('/').any(|part| part == "..") {
        return Vec::new();
    }
    let mut candidates = BTreeSet::new();
    for crate_root in std::iter::once("").chain(crate_roots.iter().map(String::as_str)) {
        if let Some(candidate) = crate_relative_path(existing, crate_root, path) {
            candidates.insert(candidate);
        }
    }
    candidates.extend(
        existing
            .files_with_suffix(path)
            .iter()
            .map(|&entry| entry.to_owned()),
    );
    candidates.into_iter().collect()
}

/// The committed path `path` names when it is read from `crate_root`, which
/// is empty for the repository root or one crate directory such as
/// `crates/prefrontal-core-module/`. A directory counts when a committed file
/// lives below it.
fn crate_relative_path(
    existing: &CommittedTree<'_>,
    crate_root: &str,
    path: &str,
) -> Option<String> {
    let container = format!("{crate_root}{path}");
    if path.contains(['*', '?', '[', ']']) {
        let pattern = glob::Pattern::new(&container).ok()?;
        let literal_prefix = container.split(['*', '?', '[', ']']).next().unwrap();
        return existing
            .files_with_prefix(literal_prefix)
            .find(|entry| {
                pattern.matches_with(
                    entry,
                    glob::MatchOptions {
                        require_literal_separator: true,
                        ..Default::default()
                    },
                )
            })
            .map(str::to_owned);
    }
    (existing.contains_file(&container) || existing.contains_directory(&container))
        .then_some(container)
}

/// The full path of a directory named from a crate root, when the base holds
/// files below it and no committed file is already that exact path.
fn directory_candidate(
    existing: &CommittedTree<'_>,
    crate_roots: &BTreeSet<String>,
    path: &str,
) -> Option<String> {
    let path = path
        .strip_prefix("./")
        .unwrap_or(path)
        .trim_end_matches('/');
    if path.is_empty()
        || path.contains(['*', '?', '[', ']'])
        || existing.contains_file(path)
        || existing.contains_directory(path)
    {
        return None;
    }
    let mut found = crate_roots
        .iter()
        .map(|crate_root| format!("{crate_root}{path}"))
        .filter(|directory| existing.contains_directory(directory));
    let only = found.next()?;
    found.next().is_none().then_some(only)
}

/// Whether `path` matches a directory at any component boundary below the root.
fn directory_below(existing: &CommittedTree<'_>, path: &str) -> bool {
    let path = path
        .strip_prefix("./")
        .unwrap_or(path)
        .trim_end_matches('/');
    if path.is_empty() || path.contains(['*', '?', '[', ']']) {
        return false;
    }
    existing.contains_nested_directory(path)
}

/// The workspace members named by the base `Cargo.toml`, as committed
/// directories with their trailing slash. `members` globs are expanded against
/// the committed tree and `exclude` entries are removed, the way Cargo reads
/// the workspace. A repository without a workspace section has no crate roots
/// beyond the repository root itself.
fn cargo_workspace_roots(cargo: Option<&str>, existing: &CommittedTree<'_>) -> BTreeSet<String> {
    let workspace = cargo.and_then(|text| toml::from_str::<toml::Value>(text).ok());
    let patterns: Vec<String> = workspace
        .as_ref()
        .and_then(|value| value.get("workspace")?.get("members")?.as_array())
        .into_iter()
        .flatten()
        .filter_map(toml::Value::as_str)
        .map(|member| member.trim().trim_end_matches('/').to_owned())
        .filter(|member| !member.is_empty())
        .collect();
    if patterns.is_empty() {
        return BTreeSet::new();
    }
    let excluded: Vec<glob::Pattern> = workspace
        .as_ref()
        .and_then(|value| value.get("workspace")?.get("exclude")?.as_array())
        .into_iter()
        .flatten()
        .filter_map(toml::Value::as_str)
        .filter_map(|member| glob::Pattern::new(member.trim().trim_end_matches('/')).ok())
        .collect();
    let members: Vec<glob::Pattern> = patterns
        .iter()
        .filter_map(|member| glob::Pattern::new(member).ok())
        .collect();
    let literal_members: BTreeSet<&str> = patterns
        .iter()
        .filter(|member| !member.contains(['*', '?', '[', ']']))
        .map(String::as_str)
        .collect();
    // Every committed directory is a candidate, including the ancestors of
    // the files below it, so a member such as `app` counts even when its
    // files sit in `app/src/`.
    let mut roots = BTreeSet::new();
    for directory in existing.directories() {
        let is_member = literal_members.contains(directory)
            || members.iter().any(|pattern| {
                pattern.matches_with(
                    directory,
                    glob::MatchOptions {
                        require_literal_separator: true,
                        ..Default::default()
                    },
                )
            });
        if is_member
            && !excluded
                .iter()
                .any(|pattern| pattern.matches_with(directory, glob::MatchOptions::default()))
        {
            roots.insert(format!("{directory}/"));
        }
    }
    roots
}

fn created(line: &str, path: &str, new_section: bool) -> bool {
    let lower = line.to_ascii_lowercase();
    let before = lower.split(&path.to_ascii_lowercase()).next().unwrap_or("");
    new_section
        || lower
            .split(&path.to_ascii_lowercase())
            .nth(1)
            .is_some_and(|after| after.contains("new file") || after.contains("to create"))
        || [
            "create", "new file", "add file", "write", "output", "generate",
        ]
        .iter()
        .any(|word| before.contains(word))
}

fn introduced_identifiers(brief: &str) -> BTreeSet<String> {
    let mut introduced = BTreeSet::new();
    let mut collect = |prose: &str, new_section: bool| {
        let ts = tokens(prose);
        let words: Vec<_> = prose.split_whitespace().collect();
        let lower: Vec<_> = ts.iter().map(|token| token.to_ascii_lowercase()).collect();
        let mut start = 0;
        for end in 0..ts.len() {
            let sentence_end = words[end]
                .trim_end_matches(['`', '"', '\'', ')', ']', '}', '*', '_'])
                .ends_with(['.', '!', '?', ';']);
            if end + 1 != ts.len() && !sentence_end {
                continue;
            }
            let mut before_introduces = new_section;
            for i in start..=end {
                // A trailing predicate describes this identifier, not a later new file
                // or type elsewhere in the sentence.
                let mut after = lower[i + 1..end + 1].iter().map(String::as_str);
                let followed_by_new = matches!(
                    (after.next(), after.next(), after.next()),
                    (Some("is"), Some("new"), _)
                        | (Some("is"), Some("a"), Some("new"))
                        | (Some("a"), Some("new"), _)
                );
                let token = ts[i];
                let is_identifier = token.split('.').all(identifier);
                if is_identifier && (before_introduces || followed_by_new) {
                    introduced.insert(token.to_owned());
                }
                if !words[i].contains('`')
                    && matches!(
                        lower[i].as_str(),
                        "new"
                            | "add"
                            | "adds"
                            | "introduce"
                            | "introduces"
                            | "create"
                            | "creates"
                            | "define"
                            | "defines"
                            | "declare"
                            | "declares"
                    )
                {
                    before_introduces = true;
                }
            }
            start = end + 1;
        }
    };
    let mut new_section = false;
    let mut fenced = false;
    let mut example_block = false;
    let mut previous = "";
    let mut paragraph = String::new();
    for line in brief.lines() {
        let trimmed = line.trim_start();
        let fence = trimmed.starts_with("```");
        let heading = line.starts_with('#') || line.trim_end().ends_with(':');
        let list_item = ["- ", "* ", "+ "]
            .iter()
            .any(|prefix| trimmed.starts_with(prefix))
            || trimmed.split_once(". ").is_some_and(|(number, _)| {
                !number.is_empty() && number.chars().all(|ch| ch.is_ascii_digit())
            });
        // Soft-wrapped prose is one sentence; headings, paragraphs and list items
        // must not let an introduction leak into an unrelated instruction.
        if fence || heading || list_item || line.trim().is_empty() {
            collect(&paragraph, new_section);
            paragraph.clear();
        }
        if fence {
            if !fenced {
                example_block =
                    previous.to_ascii_lowercase().contains("example") || line.contains("output");
            }
            fenced = !fenced;
            continue;
        }
        if fenced && example_block {
            continue;
        }
        if heading {
            let lower = line.to_ascii_lowercase();
            new_section = lower.contains("new files")
                || lower.contains("files to create")
                || lower.contains("outputs");
        }
        if !line.trim().is_empty() {
            previous = line;
        }
        paragraph.push_str(line);
        paragraph.push(' ');
        if heading {
            collect(&paragraph, new_section);
            paragraph.clear();
        }
    }
    collect(&paragraph, new_section);
    introduced
}

fn outside_checkout(root: &Path, path: &str) -> bool {
    let expanded = path
        .strip_prefix("~/")
        .and_then(|tail| crate::user_home().map(|home| home.join(tail)));
    let path = expanded.as_deref().unwrap_or_else(|| Path::new(path));
    path.is_absolute() && !path.starts_with(root)
}

fn directory_outside_checkout(root: &Path, directory: &str) -> bool {
    if directory.starts_with(['/', '~']) {
        return outside_checkout(root, directory);
    }
    let mut resolved = std::path::PathBuf::new();
    for component in root.join(directory).components() {
        match component {
            std::path::Component::ParentDir => {
                resolved.pop();
            }
            std::path::Component::CurDir => {}
            other => resolved.push(other.as_os_str()),
        }
    }
    !resolved.starts_with(root)
}

fn has_version_suffix(token: &str) -> bool {
    token
        .rsplit('/')
        .next()
        .and_then(|segment| segment.rsplit_once('@'))
        .is_some_and(|(name, version)| {
            !name.is_empty()
                && !version.is_empty()
                && (version.bytes().all(|byte| byte.is_ascii_digit())
                    || semver::Version::parse(version).is_ok())
        })
}

fn is_package_spec(token: &str) -> bool {
    let Some((name, version)) = token.rsplit_once('@') else {
        return false;
    };
    let name_part = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    };
    let named = match name.strip_prefix('@') {
        Some(scoped) => scoped
            .split_once('/')
            .is_some_and(|(scope, package)| name_part(scope) && name_part(package)),
        None => name_part(name),
    };
    named
        && !version.is_empty()
        && version
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.+~^*=".contains(&byte))
}

/// An npm scoped package name, `@scope/name` with an optional `@version`
/// (`@cortexkit/persona-base`, `@cortexkit/persona-base@1.4.0`). Briefs cite
/// catalog packages this way, so the token never names a Git ref, even after
/// a word such as "base" or "merge" that otherwise introduces a slash ref.
fn is_scoped_package_name(token: &str) -> bool {
    let Some((scope, package)) = token
        .strip_prefix('@')
        .and_then(|rest| rest.split_once('/'))
    else {
        return false;
    };
    let name_part = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    };
    if package.contains('@') {
        is_package_spec(token)
    } else {
        name_part(scope) && name_part(package)
    }
}

fn external_context(root: &Path, words: &[&str]) -> (bool, bool) {
    let external = words.iter().any(|word| outside_checkout(root, word));
    let command = words.windows(3).any(|args| {
        args[0] == "git" && args[1] == "-C" && directory_outside_checkout(root, args[2])
    }) || words
        .windows(2)
        .any(|args| args[0] == "cd" && directory_outside_checkout(root, args[1]));
    (external || command, command)
}

/// Missing files and executable scripts are advisory: the task may create them.
/// Git refs in instructions are advisory too; only the explicit base must resolve.
pub fn validate(root: &Path, base: &str, brief: &str) -> Result<Vec<String>, BriefRefusal> {
    validate_impl(
        root,
        base,
        brief,
        false,
        &[],
        &DispatchReferenceContext::default(),
        None,
    )
}

/// Strict reference validation without a slice's frozen read scope.
pub fn validate_dispatch(
    root: &Path,
    base: &str,
    brief: &str,
    file_fence: &[String],
    context: &DispatchReferenceContext,
) -> Result<Vec<String>, BriefRefusal> {
    validate_impl(root, base, brief, true, file_fence, context, None)
}

/// Validate only fenced paths and repository-local frozen reads as slice paths.
/// Return the other citations separately, even if a required input holds dispatch.
pub fn validate_spec_dispatch(
    root: &Path,
    base: &str,
    brief: &str,
    file_fence: &[String],
    frozen_reads: &BTreeSet<String>,
    context: &DispatchReferenceContext,
) -> (Result<Vec<String>, BriefRefusal>, BTreeSet<String>) {
    let mut scope = SlicePathScope {
        frozen_reads,
        context_paths: BTreeSet::new(),
    };
    let result = validate_impl(
        root,
        base,
        brief,
        true,
        file_fence,
        context,
        Some(&mut scope),
    );
    (result, scope.context_paths)
}

struct SlicePathScope<'a> {
    frozen_reads: &'a BTreeSet<String>,
    context_paths: BTreeSet<String>,
}

fn slice_relative_path<'a>(root: &Path, path: &'a str) -> Option<&'a str> {
    let path = Path::new(path);
    let relative = if path.is_absolute() {
        path.strip_prefix(root).ok()?
    } else {
        path
    };
    let relative = relative.to_str()?.trim_start_matches("./");
    (!relative.starts_with('~') && !relative.split('/').any(|part| part == ".."))
        .then_some(relative)
}

fn pin_in_campaign(
    root: &Path,
    pin: &pinned_references::PinnedReference,
    context: &DispatchReferenceContext,
) -> bool {
    let Some(hint) = pin.root_hint.as_ref() else {
        return true;
    };
    if Path::new(hint).is_absolute() {
        return Path::new(hint) == root;
    }
    let mut named = context
        .named_repository_roots
        .iter()
        .filter(|(name, _)| name == hint)
        .peekable();
    if named.peek().is_some() {
        return named.all(|(_, path)| path == root);
    }
    !pin.explicit_root_hint
        || root
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.eq_ignore_ascii_case(hint))
}

pub fn inside_file_fence(path: &str, file_fence: &[String]) -> bool {
    let path = path.strip_prefix("./").unwrap_or(path);
    let entries: Vec<_> = file_fence
        .iter()
        .filter_map(|entry| {
            let entry = entry.trim().strip_prefix("./").unwrap_or(entry.trim());
            (!entry.is_empty()
                && !entry.starts_with('/')
                && !entry.split('/').any(|part| part == ".."))
            .then_some(entry)
        })
        .collect();

    // A slash boundary prevents a directory fence from admitting siblings
    // such as crates/x-extra when the slice owns only crates/x/.
    if entries.iter().any(|entry| {
        let prefix = entry
            .strip_suffix("/**")
            .map(|directory| format!("{directory}/"));
        match prefix
            .as_deref()
            .or_else(|| entry.ends_with('/').then_some(*entry))
        {
            Some(prefix) => {
                !prefix.contains(['*', '?', '[', ']'])
                    && (path.trim_end_matches('/') == prefix.trim_end_matches('/')
                        || path.starts_with(prefix))
            }
            None => {
                path == *entry
                    || (!path.contains(['*', '?', '[', ']'])
                        && glob::Pattern::new(entry).is_ok_and(|pattern| {
                            pattern.matches_with(
                                path,
                                glob::MatchOptions {
                                    require_literal_separator: true,
                                    ..Default::default()
                                },
                            )
                        }))
            }
        }
    }) {
        return true;
    }

    if path.contains(['*', '?', '[', ']']) {
        return false;
    }
    let suffix = format!("/{path}");
    // Each rule below names the full path it would resolve the short path to;
    // the path is inside the fence only when exactly one full path results.
    let mut owners: BTreeSet<String> = entries
        .iter()
        .filter(|entry| {
            !entry.contains(['*', '?', '[', ']'])
                && !entry.ends_with('/')
                && (entry.ends_with(&suffix) || **entry == path)
        })
        .map(|entry| entry.to_string())
        .collect();
    // A short relative path may name a file inside a fenced directory that a
    // long brief refers to by its tail alone: `rich_ui/schema.rs` is inside a
    // fence of `crates/aft/src/rich_ui/`. Only the directory part of the path
    // is matched, and only at a slash boundary, so a fence of
    // `crates/xrich_ui/` does not own `rich_ui/schema.rs`. A bare file name
    // has no directory part to match and stays with the suffix rule above.
    // A fenced file and its fenced directory resolve to the same full path, so
    // they count once.
    if let Some((directory, file_name)) = path.rsplit_once('/') {
        let tail = format!("/{directory}");
        owners.extend(entries.iter().filter_map(|entry| {
            let fence_directory = entry
                .strip_suffix("/**")
                .or_else(|| entry.strip_suffix('/'))?;
            (!fence_directory.is_empty()
                && !fence_directory.contains(['*', '?', '[', ']'])
                && (fence_directory == directory || fence_directory.ends_with(&tail)))
            .then(|| format!("{fence_directory}/{file_name}"))
        }));
    }
    if owners.len() == 1 {
        return true;
    }

    // A directory reference may name the root of a directory fence, the
    // literal directory containing a fenced file, or a glob's fixed root.
    // Keeping the match at that root prevents a fence rooted at
    // crates/worker-example-winagent from implicitly claiming the broader crates tree.
    entries.iter().any(|entry| {
        let root = if let Some(root) = entry.strip_suffix("/**") {
            Some(root)
        } else if entry.ends_with('/') {
            Some(entry.trim_end_matches('/'))
        } else if let Some(wildcard) = entry.find(['*', '?', '[', ']']) {
            let fixed_prefix = &entry[..wildcard];
            fixed_prefix
                .rsplit_once('/')
                .map(|(directory, _)| directory)
        } else {
            entry.rsplit_once('/').map(|(directory, _)| directory)
        };
        root.is_some_and(|root| {
            !root.is_empty()
                && !root.contains(['*', '?', '[', ']'])
                && path.trim_end_matches('/') == root.trim_end_matches('/')
        })
    })
}

fn inside_fence_relative_directory(
    path: &str,
    file_fence: &[String],
    existing: &CommittedTree<'_>,
) -> bool {
    let path = path.strip_prefix("./").unwrap_or(path);
    let Some((first, _)) = path.split_once('/') else {
        return false;
    };
    if first.is_empty() || first == "." || path.split('/').any(|part| part == "..") {
        return false;
    }

    // A committed child directory anchors a crate-relative output without
    // inventing a new location for an unrelated repository-relative path.
    let owners = file_fence.iter().filter(|entry| {
        let entry = entry.trim().strip_prefix("./").unwrap_or(entry.trim());
        if entry.starts_with('/') || entry.split('/').any(|part| part == "..") {
            return false;
        }
        let directory = entry
            .strip_suffix("/**")
            .or_else(|| entry.strip_suffix("/*"))
            .or_else(|| entry.strip_suffix('/'))
            .or_else(|| {
                entry
                    .contains(['*', '?', '[', ']'])
                    .then(|| entry.rsplit_once('/').map(|(directory, _)| directory))
                    .flatten()
            });
        let Some(directory) = directory else {
            return false;
        };
        if directory.is_empty() || directory.contains(['*', '?', '[', ']']) {
            return false;
        }
        existing.contains_directory(&format!("{directory}/{first}"))
            && inside_file_fence(&format!("{directory}/{path}"), &[entry.into()])
    });
    owners.take(2).count() == 1
}

pub fn ancestor_of_file_fence(path: &str, file_fence: &[String]) -> bool {
    let path = path
        .strip_prefix("./")
        .unwrap_or(path)
        .trim_end_matches('/');
    if path.is_empty()
        || path.starts_with('/')
        || path.contains(['*', '?', '[', ']'])
        || path.split('/').any(|part| part == "..")
    {
        return false;
    }
    let prefix = format!("{path}/");
    file_fence.iter().any(|entry| {
        let entry = entry.trim().strip_prefix("./").unwrap_or(entry.trim());
        if entry.starts_with('/') || entry.split('/').any(|part| part == "..") {
            return false;
        }
        // Creating a fenced descendant also creates its missing directories.
        // A glob guarantees only the complete directories before its wildcard,
        // not a partial directory name such as crates/worker-example- in crates/worker-example-*.
        let descendant = entry.find(['*', '?', '[', ']']).map_or(entry, |wildcard| {
            entry[..wildcard]
                .rsplit_once('/')
                .map_or("", |(root, _)| root)
        });
        descendant.starts_with(&prefix)
    })
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// `planned_paths` calls made on the calling thread, for tests that bound how
    /// often a drive pass scans slice briefs.
    pub static PLANNED_PATHS_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Combine a slice's fence with outputs explicitly declared in its own brief.
pub fn planned_paths(file_fence: &[String], brief: &str) -> Vec<String> {
    #[cfg(any(test, feature = "test-support"))]
    PLANNED_PATHS_CALLS.with(|calls| calls.set(calls.get() + 1));
    let expanded = format!("{brief}{}", structured_references(brief));
    file_fence
        .iter()
        .cloned()
        .chain(declared_outputs(&expanded))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn declared_outputs(brief: &str) -> BTreeSet<String> {
    let markup_tags = paired_markup_tags(brief);
    let mut outputs = BTreeSet::new();
    let mut new_files = false;
    for line in brief.lines() {
        if line.starts_with('#') || line.trim_end().ends_with(':') {
            let lower = line.to_ascii_lowercase();
            new_files = lower.contains("new files")
                || lower.contains("files to create")
                || lower.contains("outputs");
        }
        for token in tokens(line) {
            if is_markup_tag_token(token, &markup_tags) {
                continue;
            }
            let before = line.split(token).next().unwrap_or("").to_ascii_lowercase();
            if created(line, token, new_files)
                || before.split_whitespace().any(|word| word == "new")
            {
                outputs.insert(bare_reference(token).to_owned());
            }
        }
    }
    outputs
}

// Model-facing wording; placeholders are filled with the planned path and owner.
const CAMPAIGN_PATH_NOTE: &str = "{path} does not exist at this base yet: campaign slice {slice} creates it. It's listed for reference only; don't create or edit it unless your own fence includes it.";

fn validate_impl(
    root: &Path,
    base: &str,
    brief: &str,
    strict: bool,
    file_fence: &[String],
    context: &DispatchReferenceContext,
    mut scope: Option<&mut SlicePathScope<'_>>,
) -> Result<Vec<String>, BriefRefusal> {
    let expanded_brief = format!("{brief}{}", structured_references(brief));
    let brief = expanded_brief.as_str();
    let markup_tags = paired_markup_tags(brief);
    if crate::git_policy::positional(base, "base").is_err()
        || git(
            root,
            &[
                "rev-parse",
                "--verify",
                "--end-of-options",
                &format!("{base}^{{commit}}"),
            ],
        )
        .is_none()
    {
        return Err(BriefRefusal {
            code: "brief_references_missing",
            paths: vec![],
            gates: vec![],
            refs: vec![base.into()],
            symbols: vec![],
            wire_ops: vec![],
            checks: vec!["commit: tried git rev-parse in the worker repository".into()],
            warnings: vec![],
            suggestion: "Select a base commit resolvable in the worker repository.".into(),
        });
    }
    let tree = git(root, &["ls-tree", "-r", "--full-tree", "--name-only", base]);
    if strict && tree.is_none() {
        return Err(BriefRefusal {
            code: "brief_base_unreadable", paths: vec![], gates: vec![], refs: vec![base.into()],
            symbols: vec![], wire_ops: vec![], checks: vec![],
            warnings: vec![], suggestion: "The committed tree could not be read within the Git deadline; cancel or retry the slice after repository recovery.".into(),
        });
    }
    let existing = CommittedTree::new(tree.as_deref().unwrap_or_default());
    let manifests = strict.then(|| BaseManifests::read(root, base));
    let mut manifest_pins = HashMap::new();
    let mut declared_commit_pin = |reference| {
        manifests.as_ref().is_some_and(|manifests| {
            *manifest_pins
                .entry(reference)
                .or_insert_with(|| manifests.declares_commit_pin(reference))
        })
    };
    // Slash-separated prose is not a file reference. Extensionless paths count
    // only when their first segment belongs to the committed repository, not
    // when an uncommitted directory happens to exist in the checkout.
    let dependencies = if let Some(manifests) = &manifests {
        dependency_references(root, base, &existing, manifests)
    } else {
        DependencyReferences::default()
    };
    let mut top_level = existing.top_level.clone();
    top_level.extend(dependencies.cargo.keys().map(String::as_str));
    // A directory held by a crate is named from the crate root, so the gate
    // that decides whether a token needs a location note counts only a file
    // the base already holds at that spelling.
    let file_exists = |path: &str| {
        let path = path
            .strip_prefix("./")
            .unwrap_or(path)
            .trim_end_matches('/');
        existing.contains_file(path) || carried_input_exists(root, path)
    };
    let exact_exists = |path: &str| {
        #[cfg(test)]
        tests::record_exact_lookup();
        let path = path
            .strip_prefix("./")
            .unwrap_or(path)
            .trim_end_matches('/');
        existing.contains_file(path)
            || existing.contains_directory(path)
            || directory_below(&existing, path)
            || carried_input_exists(root, path)
    };
    // Only campaign dispatch resolves a path from a crate root. An ordinary
    // launch keeps judging references against the repository root alone, so a
    // same-spelling file elsewhere cannot capture a short reference.
    let crate_roots = if let Some(manifests) = &manifests {
        cargo_workspace_roots(manifests.cargo.as_deref(), &existing)
    } else {
        BTreeSet::new()
    };
    let match_cache = RefCell::new(HashMap::<String, Rc<[String]>>::new());
    let matches = |path: &str| {
        if let Some(candidates) = match_cache.borrow().get(path) {
            return Rc::clone(candidates);
        }
        let candidates = Rc::from(crate_relative_candidates(&existing, &crate_roots, path));
        match_cache
            .borrow_mut()
            .insert(path.to_owned(), Rc::clone(&candidates));
        candidates
    };
    let committed_match = |path: &str| match matches(path).len() {
        0 => false,
        1 => true,
        // Multiple literal matches establish existence without choosing a file.
        // Globs still require a single candidate across the repository and crate roots.
        _ => !path.contains(['*', '?', '[', ']']),
    };
    let inside_fence = |path: &str, fence: &[String]| {
        inside_file_fence(path, fence)
            // A short name can refer to a file the worker will create in an
            // allowed directory only if the committed tree has no match.
            || (matches(path).is_empty()
                && inside_fence_relative_directory(path, fence, &existing))
    };
    let local_cache = RefCell::new(HashMap::<String, bool>::new());
    let local_exists = |path: &str| {
        // Carried inputs are read from disk, not cached with committed matches.
        if exact_exists(path) {
            return true;
        }
        if !strict {
            return !matches(path).is_empty();
        }
        if let Some(&exists) = local_cache.borrow().get(path) {
            return exists;
        }
        // A slice may create its fenced paths, including checks it adds.
        let exists = inside_fence(path, file_fence)
            || ancestor_of_file_fence(path, file_fence)
            || context
                .campaign_paths
                .values()
                .any(|paths| inside_fence(path, paths))
            || committed_match(path)
            || matches!(
                directory_prefix_resolution(&existing, path),
                Some(DirectoryPrefixResolution::Resolved { .. })
            );
        local_cache.borrow_mut().insert(path.to_owned(), exists);
        exists
    };
    let exists = |path: &str| local_exists(path) || dependencies.note(path).is_some();
    let package_citation = |token: &str| {
        is_package_spec(token) && !(strict && has_version_suffix(token) && local_exists(token))
    };
    let outside = |path: &str| outside_checkout(root, path);
    let mut locations = BTreeSet::new();
    let mut paths = BTreeSet::new();
    let mut gates = BTreeSet::new();
    let mut refs = BTreeSet::new();
    let mut symbols = BTreeSet::new();
    let mut wire_ops = BTreeSet::new();
    let mut checks = BTreeSet::new();
    let frozen_reads = scope.as_ref().map(|scope| scope.frozen_reads);
    let required_path = |path: &str| {
        slice_relative_path(root, path).is_some_and(|path| {
            inside_fence(path, file_fence)
                || matches(path)
                    .iter()
                    .any(|candidate| inside_file_fence(candidate, file_fence))
                || frozen_reads.is_some_and(|reads| {
                    reads.contains(path)
                        || matches(path)
                            .iter()
                            .any(|candidate| reads.contains(candidate))
                })
        })
    };
    let frozen_missing: BTreeSet<_> = frozen_reads
        .into_iter()
        .flatten()
        .filter(|path| !file_exists(path))
        .map(String::as_str)
        .collect();
    for path in &frozen_missing {
        paths.insert((*path).to_owned());
        checks.insert(format!(
            "frozen read {path}: missing from the integration tree"
        ));
    }
    let repositories = manifests
        .as_ref()
        .map(|manifests| reference_repositories(root, brief, context, manifests));
    let ref_prefixes = pinned_references::RefPrefixes::new(root);
    let mut pin_spans = BTreeMap::<usize, usize>::new();
    let mut pinned = BTreeSet::new();
    if strict {
        // Parse pins with the evidence citation grammar, so every documented
        // pin form gets the same commit check: `repo@commit:path`, a path
        // followed by "at <repo> commit <sha>", and a "Pinned at <repo>
        // commit <sha>:" line with the paths listed under it.
        for citation in pinned_references::spanned_citations(brief, &ref_prefixes) {
            let pin = citation.reference;
            if let Some(scope) = scope.as_deref_mut() {
                for span in [citation.path_span, citation.revision_span] {
                    pin_spans.insert(span.start, span.end);
                }
                if !pin_in_campaign(root, &pin, context)
                    || !(required_path(&pin.path)
                        || pin
                            .context_dir
                            .as_ref()
                            .is_some_and(|dir| required_path(&format!("{dir}/{}", pin.path))))
                {
                    scope.context_paths.insert(pin.path);
                    continue;
                }
            }
            pinned.insert(match pin.revision {
                pinned_references::Revision::Commit(reference)
                | pinned_references::Revision::Unpinned(reference) => reference,
            });
        }
    }
    let mut reference_uses = HashMap::<&str, ReferenceUses>::new();
    let mut new_section = false;
    let mut example_block = false;
    let mut fenced = false;
    let mut previous = String::new();
    let declared_new = if strict {
        declared_outputs(brief)
    } else {
        BTreeSet::new()
    };
    // A declaration can follow an earlier use, including in acceptance criteria.
    // Keep the spelling intact so declaring one identifier never exempts another.
    let introduced = if strict {
        introduced_identifiers(brief)
    } else {
        BTreeSet::new()
    };
    for line in brief.lines() {
        if line.trim_start().starts_with("```") {
            if !fenced {
                example_block =
                    previous.to_ascii_lowercase().contains("example") || line.contains("output");
            }
            fenced = !fenced;
            continue;
        }
        if fenced && example_block {
            continue;
        }
        if line.starts_with('#') || line.trim_end().ends_with(':') {
            let lower = line.to_ascii_lowercase();
            new_section = lower.contains("new files") || lower.contains("files to create");
        }
        if !line.trim().is_empty() {
            previous = line.to_owned();
        }
        let ts = tokens(line);
        // `tokens` strips trailing punctuation; the raw words keep it so a sentence that
        // ends on "branch." does not make the next sentence's first word a ref name.
        let words: Vec<&str> = line.split_whitespace().collect();
        // Git commands must stay inside one code span (or one fenced line).
        // A mention of Git elsewhere in prose does not turn "show" into a command.
        let mut span = None;
        let mut next_span = 1;
        let command_spans: Vec<Option<usize>> = words
            .iter()
            .map(|word| {
                if fenced {
                    return Some(0);
                }
                let mut word_span = None;
                for ch in word.chars() {
                    if ch == '`' {
                        if span.is_some() {
                            span = None;
                        } else {
                            span = Some(next_span);
                            next_span += 1;
                        }
                    } else if span.is_some() {
                        word_span = span;
                    }
                }
                word_span
            })
            .collect();
        // A sentence naming another checkout describes files that need not exist
        // in the worker's repository. Keep that exemption local to the sentence so
        // a later sentence can still receive a missing-path or gate note.
        let mut contexts = vec![(false, false); ts.len()];
        let mut start = 0;
        for end in 0..ts.len() {
            if end + 1 == ts.len() || words[end].ends_with(['.', '!', '?', ';']) {
                let context = external_context(root, &ts[start..=end]);
                contexts[start..=end].fill(context);
                start = end + 1;
            }
        }
        for (i, raw) in ts.iter().enumerate() {
            let word_offset = words[i].as_ptr() as usize - brief.as_ptr() as usize;
            if is_markup_tag_token(raw, &markup_tags)
                || pin_spans
                    .range(..word_offset + words[i].len())
                    .next_back()
                    .is_some_and(|(_, end)| *end > word_offset)
            {
                continue;
            }
            let (external_reference, external_command) = contexts[i];
            let token = raw.trim_end_matches('.');
            let path_token = bare_reference(token);
            // Dotted words in prose can name products or domains, not files.
            // Require an explicit code span or Markdown link for slash-free file references.
            let explicit = line.contains(&format!("`{token}`")) || markdown_token(words[i]).1;
            let symbol_context = i > 0
                && [
                    "symbol", "type", "struct", "enum", "trait", "function", "field",
                ]
                .contains(&ts[i - 1]);
            // A crate-relative path such as `tests/it/fixtures` starts with a
            // word that also appears in ordinary prose, so it counts as a path
            // only when the base holds that file or directory inside a crate.
            let crate_relative = path_token.contains('/') && !matches(path_token).is_empty();
            let kind = classify(
                path_token,
                explicit,
                symbol_context,
                explicit && path_token.contains('.') && wire_context(&ts, &words, i),
                &top_level,
                crate_relative,
            );
            // Versioned IDs such as `prefrontal/worker.swe@1` look like paths.
            // Keep checking them as paths when a local path candidate exists.
            let path_candidate = kind == ReferenceKind::Path
                && (!strict
                    || !has_version_suffix(path_token)
                    || crate_relative
                    || local_exists(path_token));
            let scoped_candidate = path_candidate
                || (scope.is_some()
                    && (path_token.starts_with(['/', '~']) || path_token.starts_with("../"))
                    && (explicit || path_token.rsplit('/').next().is_some_and(known_extension)));
            // Package-qualified paths belong to the package archive, not the
            // worker's tree. Other references on the same line still need checks.
            if package_citation(path_token)
                || (path_candidate
                    && i > 0
                    && package_citation(ts[i - 1])
                    && !words[i - 1].ends_with(['.', '!', '?', ';']))
            {
                continue;
            }
            let path_required =
                scope.is_none() || (!external_reference && required_path(path_token));
            if scoped_candidate && !path_required {
                if let Some(scope) = scope.as_deref_mut() {
                    scope.context_paths.insert(path_token.to_owned());
                }
            }
            if path_candidate && !external_reference && !local_exists(path_token) {
                if let Some(note) = dependencies.note(path_token) {
                    locations.insert(note);
                }
            }
            if strict
                && !external_reference
                && matches!(
                    kind,
                    ReferenceKind::Symbol
                        | ReferenceKind::Field
                        | ReferenceKind::Dotted
                        | ReferenceKind::WireOp
                )
                && !introduced.contains(token)
                && !source_identifier_resolves(root, base, token, &kind)
            {
                if kind == ReferenceKind::Dotted {
                    locations.insert(format!(
                        "Brief note: `{token}` is not in committed source or configuration at the worker's base {base}. If the worker must find it, name the file that holds it."
                    ));
                } else {
                    let resolvers = if kind == ReferenceKind::WireOp {
                        wire_ops.insert(token.to_owned());
                        "literal wire op and word-boundary module/member search in committed source"
                    } else {
                        symbols.insert(token.to_owned());
                        "word-boundary type/symbol and field search in committed source"
                    };
                    checks.insert(format!("{kind:?} {token}: tried {resolvers}"));
                }
            }
            if !external_reference && path_candidate && !file_exists(path_token) {
                if strict && !context.campaign_paths.is_empty() && !at_base(root, base, path_token)
                {
                    for (slice, planned) in &context.campaign_paths {
                        if inside_fence(path_token, planned) {
                            let note = CAMPAIGN_PATH_NOTE
                                .replace("{path}", path_token)
                                .replace("{slice}", slice);
                            locations.insert(note.clone());
                            // Retain the owner in hold text when another reference still refuses.
                            checks.insert(note);
                        }
                    }
                }
                // A directory written from a crate root is named by its own
                // full path; the first file below it would mislead a reader.
                let candidates = match directory_candidate(&existing, &crate_roots, path_token) {
                    Some(directory) => Rc::from(vec![directory]),
                    None => matches(path_token),
                };
                // A directory the brief already names by its full repository
                // path needs no note telling the worker where it is.
                let named_in_full = candidates.iter().any(|candidate| {
                    candidate.trim_end_matches('/') == path_token.trim_end_matches('/')
                });
                if !named_in_full {
                    if let Some(note) = location_note(root, path_token, &candidates) {
                        locations.insert(note);
                    }
                }
            }
            if strict
                && !external_reference
                && path_candidate
                && !exact_exists(path_token)
                && !inside_fence(path_token, file_fence)
                && !committed_match(path_token)
            {
                if let Some(DirectoryPrefixResolution::Resolved { path, rule }) =
                    directory_prefix_resolution(&existing, path_token)
                {
                    locations.insert(format!(
                        "Brief path note: {path_token} resolved by {rule} to {path}"
                    ));
                }
            }
            if !external_reference
                && path_required
                && path_candidate
                && !token.contains("://")
                && !path_token.starts_with(".cortexkit/prefrontal/")
                // A brief naming a carried root itself (`.cortexkit/internal-docs/`)
                // names where the worker reads or writes internal documents. Git
                // ignores the root, so no committed tree has it; it's never missing.
                && !crate::internal_docs::CARRIED_ROOTS.contains(
                    &path_token.strip_prefix("./").unwrap_or(path_token).trim_end_matches('/'),
                )
                && !created(line, path_token, new_section)
                && !inside_file_fence(
                    path_token,
                    &declared_new.iter().cloned().collect::<Vec<_>>(),
                )
                && !(strict && inside_fence(path_token, file_fence))
                && !exists(path_token)
            {
                paths.insert(path_token.to_string());
                let check = match directory_prefix_resolution(&existing, path_token) {
                    Some(DirectoryPrefixResolution::Ambiguous(candidates)) => format!(
                        "path {path_token}: ambiguous directory-prefix candidates [{}]; tried committed tree exact path, unique suffix, directory prefix, glob, declared outputs and slice file fence (all campaign slices)",
                        candidates.join(", ")
                    ),
                    _ => format!("path {path_token}: tried committed tree exact path, unique suffix, directory prefix, glob, declared outputs and slice file fence (all campaign slices)"),
                };
                checks.insert(check);
            }
            if !external_command
                && !line.to_ascii_lowercase().contains("for example")
                && ["bash", "sh", "python", "python3", "node", "bun"].contains(raw)
            {
                if let Some(script) =
                    ts.iter()
                        .skip(i + 1)
                        .find(|s| !s.starts_with('-'))
                        .filter(|s| {
                            !s.starts_with('-')
                                && [".sh", ".py", ".js", ".ts", ".mjs"]
                                    .iter()
                                    .any(|ext| s.ends_with(ext))
                        })
                {
                    let script = script.strip_prefix("./").unwrap_or(script);
                    if !exact_exists(script) && !outside(script) {
                        if let Some(note) = location_note(root, script, &matches(script)) {
                            locations.insert(note);
                        }
                    }
                    if !script.contains("://") {
                        if let Some(scope) = scope
                            .as_deref_mut()
                            .filter(|_| external_reference || !required_path(script))
                        {
                            scope.context_paths.insert(script.to_owned());
                        } else if !outside(script)
                            && (!exists(script) || frozen_missing.contains(script))
                        {
                            gates.insert(script.to_string());
                        }
                    }
                }
            }
            if !external_command
                && (token.starts_with("./")
                    || i == 0
                    || (i > 0 && ts[i - 1].eq_ignore_ascii_case("run")))
                && token.ends_with(".sh")
                && !created(line, token, new_section)
            {
                let script = token.trim_start_matches("./");
                if let Some(scope) = scope
                    .as_deref_mut()
                    .filter(|_| external_reference || !required_path(script))
                {
                    scope.context_paths.insert(script.to_owned());
                } else if !outside(token) && (!exists(token) || frozen_missing.contains(script)) {
                    gates.insert(script.to_owned());
                }
            }
            if scoped_candidate && !path_required {
                continue;
            }
            // Recognize likely references only to offer context, never to refuse.
            // Even full namespaces and Git commands may cite another repository.
            // Prose punctuation around a token is not part of a ref or a
            // placeholder: a written `<sha>;` is judged as `<sha>`.
            let token_reference = bare_reference(token);
            // A shell separator ends the git command inside one code span:
            // in `git log | head -5`, `head` and `-5` belong to another program.
            let is_separator = |word: &str| {
                matches!(
                    word.trim_matches('`'),
                    "|" | "||" | ";" | "&&" | "&" | ">" | ">>" | "<"
                )
            };
            let closes_command =
                |word: &str| is_separator(word) || word.trim_end_matches('`').ends_with(';');
            // A revision argument in `git ... show <rev>:<path>` merits a ref note.
            // `Some(true)` marks an argument after a bare `--`, which git reads
            // as a path, so only the path checks apply to it.
            let git_argument = command_spans[i]
                .filter(|_| !is_separator(words[i]))
                .and_then(|span| {
                    let same = |j: usize| command_spans[j] == Some(span);
                    let start = (0..i)
                        .rev()
                        .find(|&j| same(j) && closes_command(words[j]))
                        .map_or(0, |j| j + 1);
                    let git = (start..i).find(|&j| same(j) && ts[j] == "git")?;
                    let command = (git + 1..i).find(|&j| {
                        same(j)
                            && [
                                "show",
                                "log",
                                "diff",
                                "cat-file",
                                "rev-parse",
                                "merge-base",
                                "checkout",
                            ]
                            .contains(&ts[j])
                    })?;
                    Some((command + 1..i).any(|j| same(j) && ts[j] == "--"))
                });
            let in_git_command = git_argument == Some(false);
            let after_double_dash = git_argument == Some(true);
            if in_git_command {
                if let (Some(scope), Some((_, path))) =
                    (scope.as_deref_mut(), token.split_once(':'))
                {
                    if let Some((path, _)) = pinned_references::path_candidate(path) {
                        if external_reference || !required_path(&path) {
                            scope.context_paths.insert(path);
                            continue;
                        }
                    }
                }
            }
            // `A..B` and `A...B` name two revisions, each checked on its own;
            // an empty side means HEAD. A side starting with `.` or `/`, or
            // ending with `/`, makes the token a path such as `../x` instead.
            let range_sides = token_reference
                .split_once("...")
                .or_else(|| token_reference.split_once(".."))
                .filter(|(left, right)| {
                    [left, right]
                        .iter()
                        .all(|side| !side.starts_with(['.', '/']) && !side.ends_with('/'))
                        && (in_git_command
                            || [left, right]
                                .iter()
                                .any(|side| crate::revision_token::classify(side).is_some()))
                });
            let reference_parts = match range_sides {
                Some((left, right)) => [left, right]
                    .map(|side| if side.is_empty() { "HEAD" } else { side })
                    .to_vec(),
                None => vec![token_reference],
            };
            let commit_label = |label: &str| {
                [
                    "commit",
                    "sha",
                    "sha1",
                    "revision",
                    "rev",
                    "ref",
                    "dependency_commit",
                    "dependency_commits",
                    "dependency-commit",
                    "dependency-commits",
                ]
                .iter()
                .any(|name| label.eq_ignore_ascii_case(name))
            };
            let direct_commit_label = i > 0
                && (commit_label(ts[i - 1])
                    || (ts[i - 1] == "=" && i > 1 && commit_label(ts[i - 2])));
            // Model registries also call their hashes revisions. The system
            // named immediately before the label disambiguates them from Git.
            let label = if i > 1 && ts[i - 1] == "=" {
                i - 2
            } else {
                i.saturating_sub(1)
            };
            let external_revision = ["revision", "rev"]
                .iter()
                .any(|word| ts[label].eq_ignore_ascii_case(word))
                && (label > 0
                    && ["hf", "huggingface", "model"]
                        .iter()
                        .any(|word| ts[label - 1].eq_ignore_ascii_case(word))
                    || label > 1
                        && ts[label - 2].eq_ignore_ascii_case("hugging")
                        && ts[label - 1].eq_ignore_ascii_case("face"));
            for reference_part in reference_parts {
                let looks_like_file = reference_part
                    .rsplit('/')
                    .next()
                    .and_then(|name| name.rsplit_once('.'))
                    .is_some_and(|(stem, ext)| {
                        !stem.is_empty()
                            && ext.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
                    });
                let after_keyword = i > 0
                    && ["branch", "ref", "tag"].contains(&ts[i - 1])
                    && !words[i - 1].ends_with(['.', '!', '?', ';', ',', ':'])
                    && !looks_like_file;
                // A dependency pin selects a commit just as a direct label does.
                // Establish that context before filtering numeric-looking tokens.
                let dependency_commit = !external_revision
                    && (((i > 0 && ts[i - 1].eq_ignore_ascii_case("to"))
                        || matches!(
                            crate::revision_token::classify(reference_part),
                            Some(crate::revision_token::Kind::Hex)
                        ))
                        && line.contains("git")
                        && line.contains("://")
                        || (strict
                            && crate::revision_token::classify(reference_part).is_some()
                            && declared_commit_pin(reference_part)));
                let explicit_commit = (direct_commit_label && !external_revision)
                    || in_git_command
                    || range_sides.is_some()
                    || dependency_commit;
                let revision_candidate =
                    crate::revision_token::is_candidate(reference_part, !strict, explicit_commit);
                let full_ref =
                    reference_part.starts_with("refs/") && ref_prefixes.matches(reference_part);
                let explicit_ref = full_ref
                    || reference_part.starts_with("alfonso/task/")
                    || revision_candidate
                    || in_git_command
                    || range_sides.is_some();
                // A placeholder is a written `<name>` or an elided `…`; a bare
                // shell redirection such as `<` or `>` is not one.
                let placeholder = reference_part.contains('…')
                    || reference_part.find('<').is_some_and(|open| {
                        reference_part[open + 1..]
                            .find('>')
                            .is_some_and(|close| close > 0)
                    });
                if placeholder {
                    locations.insert(format!(
                        "Brief ref note: {reference_part} is a placeholder, not a Git ref"
                    ));
                }
                // Inside a backticked git command, a token starting with a dash, such
                // as `--oneline` or `-1`, is read as an option rather than a revision.
                let command_option = reference_part.starts_with('-');
                // Counts such as `-n 5` or `show 42`. An abbreviated SHA has at least
                // seven digits, so a longer digit run stays a candidate.
                let short_number = reference_part.len() < 7
                    && reference_part.bytes().all(|byte| byte.is_ascii_digit());
                let named = !placeholder
                    && !is_scoped_package_name(reference_part)
                    && !reference_part.ends_with('/')
                    && (!reference_part.starts_with("refs/") || full_ref)
                    && !command_option
                    && !short_number
                    && !after_double_dash
                    && (explicit_ref
                        || (reference_part.contains('/')
                            && ((!looks_like_file && slash_ref_context(&ts, &words, i))
                                || ref_prefixes.matches(reference_part)))
                        || (after_keyword
                            && !matches!(
                                crate::revision_token::classify(reference_part),
                                Some(crate::revision_token::Kind::Decimal)
                            )
                            && (explicit || token.contains(':') || token.contains('/'))))
                    // A committed path in `git diff HEAD STRUCTURE.md` is an argument, not a ref.
                    && !exact_exists(reference_part);
                if named {
                    let reference = reference_part;
                    if !reference.starts_with(['<', '/'])
                        && !reference.contains(['<', '>', '…'])
                        && ![
                            "the", "a", "is", "named", "tip", "name", "names", "was", "that",
                            "from", "and",
                        ]
                        .contains(&reference)
                    {
                        let uses = reference_uses.entry(reference).or_default();
                        // A format or protocol tag needs no missing-ref note, but
                        // keep the lookup so a real tag in another repository counts.
                        if strict
                            && !explicit_ref
                            && i >= 2
                            && ts[i - 1].eq_ignore_ascii_case("tag")
                            && ["format", "protocol"]
                                .iter()
                                .any(|label| ts[i - 2].eq_ignore_ascii_case(label))
                            && !words[i - 2].ends_with(['.', '!', '?', ';', ','])
                            && is_format_version_tag(reference)
                            && !ref_prefixes.matches(reference)
                        {
                            continue;
                        }
                        // Fingerprints can be hex prose, but a named commit or a Git
                        // dependency pin must resolve to an actual commit, not merely
                        // to its own spelling in a manifest at the checked base.
                        let commit_context = explicit_commit
                            || full_ref
                            || (i > 0 && ts[i - 1] == "branch")
                            || (line.contains("git") && line.contains("://"))
                            || (strict && declared_commit_pin(reference));
                        let missing = if strict && commit_context {
                            &mut uses.commit_only
                        } else {
                            &mut uses.allows_fingerprint
                        };
                        missing.warn = true;
                        missing.refuse |= strict && !external_reference;
                    }
                }
            }
        }
    }
    let candidates = reference_uses
        .keys()
        .copied()
        .chain(pinned.iter().map(String::as_str))
        .collect();
    let commits = if let Some(repositories) = &repositories {
        find_commits(repositories.iter().map(PathBuf::as_path), candidates)
    } else {
        find_commits(std::iter::once(root), candidates)
    };
    let fingerprints = find_fingerprints(
        root,
        base,
        reference_uses.iter().filter_map(|(&reference, uses)| {
            (uses.allows_fingerprint.warn && !commits.contains_key(reference)).then_some(reference)
        }),
    );
    let checkout = strict.then(|| root.canonicalize().unwrap_or_else(|_| root.to_path_buf()));
    let mut missing_commit = |reference: &str| {
        let repositories = repositories.as_ref().unwrap();
        refs.insert(reference.to_owned());
        checks.insert(format!("commit {reference}: tried {} repositories [git cat-file -e <ref>^{{commit}} in worker, registered project roots, workspace siblings and brief/dependency URL repositories: {}]; committed-tree fingerprint search", repositories.len(), repositories.iter().map(|repo| repo.display().to_string()).collect::<Vec<_>>().join(", ")));
    };
    for reference in pinned
        .iter()
        .filter(|reference| !commits.contains_key(reference.as_str()))
    {
        missing_commit(reference);
    }
    for (reference, uses) in reference_uses {
        if let Some(repo) = commits.get(reference) {
            if checkout
                .as_deref()
                .is_some_and(|checkout| *repo != checkout)
            {
                locations.insert(format!(
                    "Brief commit note: {reference} found in {}",
                    repo.display()
                ));
            }
            continue;
        }
        let no_fingerprint = !fingerprints.contains(reference);
        if uses.commit_only.refuse || (no_fingerprint && uses.allows_fingerprint.refuse) {
            missing_commit(reference);
        }
        if uses.commit_only.warn || (no_fingerprint && uses.allows_fingerprint.warn) {
            locations.insert(format!(
                "Brief ref note: {reference} does not resolve in this repository at the worker base {base}; if it names another repository, the worker needs that repository's path."
            ));
        }
    }
    for gate in &gates {
        paths.remove(gate);
        checks.insert(format!(
            "path/gate {gate}: tried committed tree exact path, unique suffix and slice file fence (all campaign slices)"
        ));
        locations.insert(format!("Brief gate note: {gate} is missing at the worker's base {base}; the task may create it before running this check."));
    }
    if strict
        && (!paths.is_empty()
            || !gates.is_empty()
            || !refs.is_empty()
            || !symbols.is_empty()
            || !wire_ops.is_empty())
    {
        return Err(BriefRefusal {
            code: "brief_references_missing",
            paths: paths.into_iter().collect(),
            gates: gates.into_iter().collect(),
            refs: refs.into_iter().collect(),
            symbols: symbols.into_iter().collect(),
            wire_ops: wire_ops.into_iter().collect(),
            checks: checks.into_iter().collect(),
            warnings: locations.into_iter().collect(),
            suggestion:
                "Dispatch only with an explicit acceptance of the named drift, or cancel the slice."
                    .into(),
        });
    }
    let warnings: Vec<_> = paths.into_iter().chain(locations).collect();
    Ok(warnings)
}

pub fn warning(paths: &[String]) -> String {
    if paths.is_empty() {
        String::new()
    } else {
        // Planned-path notes are informational, even without the other notes' prefix.
        let (locations, missing): (Vec<_>, Vec<_>) = paths.iter().partition(|s| {
            s.starts_with("Brief ")
                || s.contains(" does not exist at this base yet: campaign slice ")
        });
        let mut text = locations
            .into_iter()
            .map(|s| format!("\n{s}\n"))
            .collect::<String>();
        if !missing.is_empty() {
            text.push_str(&format!("\nBrief validation warning: paths absent at your base: {}. Do not invent compatibility shims; confirm the intended path, or create only explicitly requested new files.\n", missing.into_iter().map(String::as_str).collect::<Vec<_>>().join(", ")));
        }
        text
    }
}

pub mod pinned_references;
