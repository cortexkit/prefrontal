//! Retrieval-first access to curated how-to skills.
//!
//! Skills are deliberately file-backed and read on every request so operators can add or
//! override a skill without restarting the module. The search plan orders the catalog by
//! lexical relevance and renders the selected skill ids.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub mod cache;
pub mod fill;
pub mod openai;
pub mod pieces;
pub mod provider;
pub mod ranking;
pub mod recording;
mod resolved;
mod skill_locks;
pub mod synapse;
pub use resolved::{placed_package, read_resolved_file, ResolvedSearch};

use serde_json::Value;
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

pub const MAX_RESULTS: usize = 8;

/// The source every generated tool skill names.
pub const TOOL_SKILL_SOURCE: &str = "tool";

/// Retention for knowhow's stored data: search recordings older than thirty
/// days, and a bounded batch of generated tool-skill vectors unused for thirty days.
pub fn prune_expired(store: &prefrontal_core_store::AlfonsoCoreStore, now_ms: i64) {
    // A failed recording prune is retried by the next pass without a log line.
    let _ = recording::prune_expired(store, now_ms);
    if let Err(error) = cache::prune_unused_generated(store, now_ms) {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: knowhow vector retention failed: {error}");
    }
}

/// Serializes tests that repoint the process-wide home environment variable
/// at scratch skill directories. Catalog loading resolves the home on every
/// request, so concurrent tests that each set their own home would
/// otherwise observe each other's catalogs. Public so test modules in both the
/// lib and the binary can share it; compiled only into test builds.
#[cfg(any(test, feature = "test-support"))]
pub static TEST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
const AGENTS_SKILLS_DIR: &str = ".agents/skills";
// Remove this fallback for project and home skills after all repositories have moved to .agents.
const LEGACY_SKILLS_DIR: &str = ".cortexkit/skills";

/// Origin labels are strings so a future git-synced remote can add its own label without
/// changing the catalog or tool result shape.
pub type SkillSource = String;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillSourceDirectory {
    pub directory: PathBuf,
    pub origin: SkillSource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skill {
    pub id: String,
    /// The `name` from SKILL.md front matter, if present. A `title` alone is not a name.
    pub name: Option<String>,
    pub title: String,
    pub oneliner: String,
    pub keywords: Vec<String>,
    pub body: String,
    pub source: SkillSource,
    /// The skill's on-disk bundle directory (`<source>/<id>/`). Returned to the agent so it can
    /// run `scripts/` and lazy-read `references/`: a SKILL.md that orchestrates helper scripts is
    /// inert without its root path.
    pub root: PathBuf,
}
prefrontal_core::held_bytes!(Skill {
    id,
    name,
    title,
    oneliner,
    keywords,
    body
});

/// A one-line description of a skill bundle's subdirectories, e.g. "scripts/ (5), references/ (6)".
/// Empty when the skill is a lone SKILL.md with no sibling asset directories.
fn bundle_summary(root: &Path) -> String {
    let mut dirs: Vec<(String, usize)> = Vec::new();
    let Ok(entries) = std::fs::read_dir(root) else {
        return String::new();
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let count = std::fs::read_dir(&path)
            .map(|read| read.flatten().filter(|e| e.path().is_file()).count())
            .unwrap_or(0);
        dirs.push((name.to_string(), count));
    }
    dirs.sort();
    dirs.iter()
        .map(|(name, count)| format!("{name}/ ({count})"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Clone)]
pub struct SearchPlan {
    pub entries: Vec<Skill>,
    pub lexical_ids: Vec<String>,
    pub pinned_ids: Vec<String>,
    references: BTreeMap<String, String>,
}

impl SearchPlan {
    /// Plan a search over catalog entries already reduced to one entry per skill id.
    pub fn from_entries(entries: Vec<Skill>, query: &str) -> Self {
        Self::with_references(entries, query, BTreeMap::new(), None)
    }

    fn with_references(
        entries: Vec<Skill>,
        query: &str,
        references: BTreeMap<String, String>,
        exact: Option<&str>,
    ) -> Self {
        let query = query.trim();
        let normalized = query.to_lowercase();
        let query_tokens = tokenize(query);
        let mut id_matches = Vec::new();
        let mut name_matches = Vec::new();
        let mut scored = Vec::with_capacity(entries.len());
        for entry in &entries {
            if exact == Some(entry.id.as_str()) || entry.id.to_lowercase() == normalized {
                id_matches.push(entry.id.clone());
            } else if entry
                .name
                .as_deref()
                .is_some_and(|name| name.to_lowercase() == normalized)
            {
                name_matches.push(entry.id.clone());
            }
            scored.push((entry.id.clone(), lexical_score(entry, query, &query_tokens)));
        }
        scored.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
        id_matches.extend(name_matches);
        Self {
            entries,
            lexical_ids: scored.into_iter().map(|(id, _)| id).collect(),
            pinned_ids: id_matches,
            references,
        }
    }

    pub fn lexical_text(&self) -> String {
        self.render_ids(self.lexical_order())
    }

    fn lexical_order(&self) -> impl Iterator<Item = &String> {
        let unpinned = self
            .lexical_ids
            .iter()
            .filter(|id| !self.pinned_ids.contains(id));
        self.pinned_ids.iter().chain(unpinned)
    }

    /// Render an already-ranked id list (semantic ranking composes its own order
    /// before rendering). Unknown ids are skipped; output stops at `MAX_RESULTS`.
    pub fn render_ids<'a>(&self, ids: impl IntoIterator<Item = &'a String>) -> String {
        ids.into_iter()
            .take(MAX_RESULTS)
            .filter_map(|id| self.entries.iter().find(|entry| entry.id == *id))
            .map(|entry| {
                let id = self.references.get(&entry.id).unwrap_or(&entry.id);
                // A package without a folder is known by its summary alone.
                if entry.source == resolved::PACKAGE_SOURCE
                    && entry.root.as_os_str().is_empty()
                    && self.references.contains_key(&entry.id)
                {
                    return format!(
                        "id={id}\t{id} — {}",
                        serde_json::to_string(&entry.oneliner).unwrap()
                    );
                }
                format!(
                    "id={}\ttitle={}\toneliner={}\tsource={}",
                    id,
                    one_line(&entry.title),
                    one_line(&entry.oneliner),
                    entry.source
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchRequest {
    pub query: String,
}

impl SearchRequest {
    pub fn parse(params: &Value) -> Result<Self, String> {
        if params.get("maxWaitMs").is_some() {
            return Err("knowhow.search no longer takes maxWaitMs: model work has no time limit. Send the request without it.".to_string());
        }
        let query = params
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| "knowhow.search requires a non-empty string query".to_string())?;
        for key in ["provider", "model", "variant"] {
            if params.get(key).is_some() {
                return Err(format!(
                    "knowhow.search no longer takes {key}: prefrontal ranks skills itself and chooses no model per call. Send the request without it."
                ));
            }
        }
        Ok(Self { query })
    }
}

pub fn operations() -> Vec<ManagementOperation> {
    vec![
        operation("knowhow.search", ManagementOperationKind::Query),
        operation("knowhow.get", ManagementOperationKind::Query),
    ]
}

fn operation(name: &str, kind: ManagementOperationKind) -> ManagementOperation {
    ManagementOperation {
        name: name.to_string(),
        kind,
        description: None,
    }
}

/// The route supplies the project or worker-worktree root established by core.
/// A request may name another directory only when Git identifies it as part of
/// that same repository, so a caller cannot select another project's skills.
/// Linked worktrees remain supported because their Git common directory is the
/// same as the main checkout's; the catalog then reads the main checkout below.
pub fn catalog_root<'a>(
    params: &'a Value,
    route_project_root: Option<&'a Path>,
) -> Option<PathBuf> {
    let requested_directory = params
        .get("directory")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    requested_directory
        .as_deref()
        .and_then(|directory| {
            route_project_root.and_then(|route_root| admitted_catalog_root(route_root, directory))
        })
        .or_else(|| route_project_root.map(Path::to_path_buf))
}

fn admitted_catalog_root(route_root: &Path, directory: &Path) -> Option<PathBuf> {
    let (route_common_dir, _) = git_repository(route_root)?;
    let (directory_common_dir, directory_root) = git_repository(directory)?;
    (route_common_dir == directory_common_dir).then_some(directory_root)
}

/// Return the Git common directory and repository root containing a directory.
/// Linked worktrees point `.git` at a per-worktree gitdir, whose `commondir`
/// file names the shared repository metadata directory.
fn git_repository(path: &Path) -> Option<(PathBuf, PathBuf)> {
    let path = std::fs::canonicalize(path).ok()?;
    if !path.is_dir() {
        return None;
    }

    for directory in path.ancestors() {
        let git_marker = directory.join(".git");
        if git_marker.is_dir() {
            return Some((
                std::fs::canonicalize(git_marker).ok()?,
                directory.to_path_buf(),
            ));
        }
        if !git_marker.is_file() {
            continue;
        }

        let contents = std::fs::read_to_string(&git_marker).ok()?;
        let gitdir = contents.strip_prefix("gitdir:")?.trim();
        if gitdir.is_empty() {
            return None;
        }
        let gitdir = Path::new(gitdir);
        let gitdir = if gitdir.is_absolute() {
            gitdir.to_path_buf()
        } else {
            directory.join(gitdir)
        };
        let gitdir = std::fs::canonicalize(gitdir).ok()?;
        let common_dir = match std::fs::read_to_string(gitdir.join("commondir")) {
            Ok(value) => {
                let common_dir = Path::new(value.trim());
                if common_dir.as_os_str().is_empty() {
                    return None;
                }
                if common_dir.is_absolute() {
                    common_dir.to_path_buf()
                } else {
                    gitdir.join(common_dir)
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => gitdir,
            Err(_) => return None,
        };
        return Some((
            std::fs::canonicalize(common_dir).ok()?,
            directory.to_path_buf(),
        ));
    }
    None
}

/// The plain dispatch path is used by unit tests and by callers that do not have a model route.
/// The main handler can use semantic ranking before returning the same text format.
pub fn dispatch(
    op: &str,
    params: Value,
    route_project_root: Option<&Path>,
) -> Result<Value, String> {
    let project_root = catalog_root(&params, route_project_root);
    let project_root = project_root.as_deref();
    match op {
        "search" => {
            let request = SearchRequest::parse(&params)?;
            let plan = prepare_search(project_root, &request.query)?;
            Ok(Value::String(plan.lexical_text()))
        }
        "get" => {
            let id = params
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "knowhow.get requires a non-empty string id".to_string())?;
            Ok(Value::String(get(project_root, id)?))
        }
        other => Err(format!("unknown method 'knowhow.{other}'")),
    }
}

/// Search keeps the source seam small: Synapse embedding ranking and remote-repository sync can
/// replace or extend this catalog path later without changing the knowhow tool surface.
pub fn prepare_search(project_root: Option<&Path>, query: &str) -> Result<SearchPlan, String> {
    let query = query.trim();
    if query.is_empty() {
        return Err("knowhow.search requires a non-empty string query".to_string());
    }
    Ok(SearchPlan::from_entries(load_catalog(project_root), query))
}

pub fn installed_titles(project_root: Option<&Path>) -> impl Iterator<Item = (String, String)> {
    load_catalog(project_root)
        .into_iter()
        .map(|skill| (skill.id, skill.title))
}

pub fn get(project_root: Option<&Path>, id: &str) -> Result<String, String> {
    let id = id.trim();
    if id.is_empty() {
        return Err("knowhow.get requires a non-empty string id".to_string());
    }
    let entries = load_catalog(project_root);
    let placed = find_placed_skill(id);
    if let Some(skill) = placed
        .as_ref()
        .or_else(|| entries.iter().find(|skill| skill.id == id))
    {
        return Ok(render_file(skill));
    }
    Err(unknown_skill(
        id,
        entries.iter().map(|skill| skill.id.as_str()),
    ))
}

fn render_file(skill: &Skill) -> String {
    let mut header = format!("knowhow: {} ({})\n", skill.id, skill.source);
    let provenance = skill_locks::recorded_source(skill);
    header.push_str(&format!(
        "source: {}\n",
        provenance.as_deref().unwrap_or("local")
    ));
    header.push_str(&format!("skill root: {}\n", skill.root.display()));
    let bundle = bundle_summary(&skill.root);
    if !bundle.is_empty() {
        // Name the bundled asset dirs so the agent runs scripts/ and lazy-reads references/
        // from the root instead of expecting them inlined.
        header.push_str(&format!("bundled: {bundle}\n"));
    }
    format!("{header}{}", skill.body)
}

fn unknown_skill<'a>(id: &str, references: impl Iterator<Item = &'a str>) -> String {
    let near = near_matches(id, references);
    if near.is_empty() {
        format!("unknown knowhow skill id '{id}'; no near matches")
    } else {
        format!(
            "unknown knowhow skill id '{id}'; near matches: {}",
            near.join(", ")
        )
    }
}

/// Resolve one skill by exact id, reading the catalog fresh. Both persona
/// attachments and knowhow use the same precedence: project before home,
/// and Agent Skills before the legacy folder at each scope.
pub fn find_skill(project_root: Option<&Path>, id: &str) -> Option<Skill> {
    if id.starts_with("github:") || id.starts_with('@') {
        return find_placed_skill(id);
    }
    load_catalog(project_root)
        .into_iter()
        .find(|skill| skill.id == id)
}

/// Find a skill Prefrontal placed in the shared folder by its GitHub reference
/// or package name.
fn find_placed_skill(id: &str) -> Option<Skill> {
    let folder = crate::catalog_github_skill::placed_folder(id)?;
    let root = crate::user_home()
        .filter(|home| !home.as_os_str().is_empty())?
        .join(AGENTS_SKILLS_DIR)
        .join(folder);
    if !crate::catalog_github_skill::matches_marker(&root, id) {
        return None;
    }
    let skill_md = root.join("SKILL.md");
    if !std::fs::symlink_metadata(&skill_md).ok()?.is_file() {
        return None;
    }
    let text = std::fs::read_to_string(skill_md).ok()?;
    read_bundle(folder, "shared", &text, root)
        .ok()
        .map(|(skill, _)| skill)
}

/// Resolve a linked git worktree to its main checkout root. The main checkout
/// is authoritative for project skills, including gitignored bundles missing
/// from the worktree.
/// A worktree's `.git` is a FILE pointing at `<main>/.git/worktrees/<name>`;
/// the main checkout is two levels above that gitdir. A directory `.git`
/// (primary checkout) or any unreadable shape returns None and the caller
/// keeps the path it had.
pub fn main_checkout_root(project_root: &Path) -> Option<PathBuf> {
    let git_marker = project_root.join(".git");
    if !git_marker.is_file() {
        return None;
    }
    let content = std::fs::read_to_string(&git_marker).ok()?;
    let gitdir = content.strip_prefix("gitdir:")?.trim();
    let gitdir = if Path::new(gitdir).is_absolute() {
        PathBuf::from(gitdir)
    } else {
        project_root.join(gitdir)
    };
    // Only a linked worktree's gitdir sits under <main>/.git/worktrees/<name>.
    // A submodule's .git is a file too (gitdir: ../.git/modules/<name>), and it
    // is a primary checkout of its own repository: taking three parents of that
    // path lands on the superproject and silently serves its skills.
    let worktrees_dir = gitdir.parent()?;
    if worktrees_dir.file_name()? != "worktrees" {
        return None;
    }
    let git_dir = worktrees_dir.parent()?;
    if git_dir.file_name()? != ".git" {
        return None;
    }
    // <main>/.git/worktrees/<name> -> <main>
    let main_root = git_dir.parent()?;
    main_root.is_dir().then(|| main_root.to_path_buf())
}

fn source_directories(project_root: Option<&Path>) -> Vec<SkillSourceDirectory> {
    let mut sources = Vec::new();
    if let Some(project_root) = project_root {
        let resolved =
            main_checkout_root(project_root).unwrap_or_else(|| project_root.to_path_buf());
        // A relative gitdir can leave `..` in the main checkout path. Use the
        // same source directory for searches from the checkout and its worktrees.
        let resolved = std::fs::canonicalize(&resolved).unwrap_or(resolved);
        sources.extend(
            [AGENTS_SKILLS_DIR, LEGACY_SKILLS_DIR].map(|dir| SkillSourceDirectory {
                directory: resolved.join(dir),
                origin: "project".to_string(),
            }),
        );
    }
    if let Some(home) = crate::user_home().filter(|home| !home.as_os_str().is_empty()) {
        sources.push(SkillSourceDirectory {
            directory: home.join(AGENTS_SKILLS_DIR),
            origin: "shared".to_string(),
        });
        sources.push(SkillSourceDirectory {
            directory: home.join(LEGACY_SKILLS_DIR),
            origin: "user".to_string(),
        });
    }
    // Remote git-synced sources can be appended here later without changing callers.
    sources
}

fn load_catalog(project_root: Option<&Path>) -> Vec<Skill> {
    load_catalog_with_tools(project_root, &[])
}

fn load_catalog_with_tools(project_root: Option<&Path>, tool_skills: &[Skill]) -> Vec<Skill> {
    load_catalog_for_search(source_directories(project_root), tool_skills, |_, _| {
        Ok::<(), std::convert::Infallible>(())
    })
    .unwrap_or_else(|never| match never {})
    .into_iter()
    .map(|entry| entry.skill)
    .collect()
}

#[derive(Clone)]
struct CatalogEntry {
    directory: PathBuf,
    skill: Skill,
}

fn load_catalog_for_search<E>(
    sources: impl IntoIterator<Item = SkillSourceDirectory>,
    tool_skills: &[Skill],
    reconcile: impl FnMut(&Path, &[Skill]) -> Result<(), E>,
) -> Result<Vec<CatalogEntry>, E> {
    let mut entries = load_catalog_from(sources, reconcile)?;
    let mut ids: BTreeSet<_> = entries.iter().map(|entry| entry.skill.id.clone()).collect();
    entries.extend(
        tool_skills
            .iter()
            .filter(|skill| ids.insert(skill.id.clone()))
            .map(|skill| CatalogEntry {
                directory: PathBuf::new(),
                skill: skill.clone(),
            }),
    );
    Ok(entries)
}

fn load_catalog_from<E>(
    sources: impl IntoIterator<Item = SkillSourceDirectory>,
    mut reconcile: impl FnMut(&Path, &[Skill]) -> Result<(), E>,
) -> Result<Vec<CatalogEntry>, E> {
    let mut scanned = Vec::new();
    for source in sources {
        let (skills, complete) = read_skill_directory(&source.directory, &source.origin);
        if complete {
            reconcile(&source.directory, &skills)?;
        }
        scanned.push((source.directory, skills));
    }
    let mut by_id = BTreeMap::new();
    for (directory, skills) in scanned {
        for skill in skills {
            // Sources are ordered by precedence, so the first definition owns a collision.
            by_id
                .entry(skill.id.clone())
                .or_insert_with(|| CatalogEntry {
                    directory: directory.clone(),
                    skill,
                });
        }
    }
    Ok(by_id.into_values().collect())
}

/// Skills follow the standard bundle convention: each skill is a named directory holding a
/// `SKILL.md` entry point plus optional `scripts/`, `references/`, and `tests/` subdirectories.
/// The directory name is the skill id. This is the same layout Anthropic and Cloudflare ship, so a
/// stock skill repository drops in unchanged.
fn read_skill_directory(dir: &Path, source: &str) -> (Vec<Skill>, bool) {
    let (skills, complete) = scan_skill_directory(dir, source);
    (
        skills.into_iter().map(|(skill, _)| skill).collect(),
        complete,
    )
}

/// List the same bundles as knowhow lookup, including symlinked folders. The
/// optional display title is the frontmatter `title`, not the machine name.
pub fn scan_skill_directory(dir: &Path, source: &str) -> (Vec<(Skill, Option<String>)>, bool) {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return (Vec::new(), true),
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN knowhow: cannot read {}: {error}",
                dir.display()
            );
            return (Vec::new(), false);
        }
    };
    // An incomplete scan can still supply readable skills, but it cannot prove
    // that a stored piece is gone.
    let mut complete = true;
    let mut roots = Vec::new();
    for entry in entries {
        let Ok(entry) = entry else {
            complete = false;
            continue;
        };
        let path = entry.path();
        match path.metadata() {
            Ok(metadata) if metadata.is_dir() => roots.push(path),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => complete = false,
        }
    }
    roots.sort();
    let mut skills = Vec::new();
    for root in roots {
        let Some(id) = root
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.starts_with(crate::catalog_github_skill::STAGED_PREFIX))
        else {
            continue;
        };
        let skill_md = root.join("SKILL.md");
        match skill_md.metadata() {
            Ok(metadata) if metadata.is_file() => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            _ => {
                complete = false;
                continue;
            }
        }
        let content = match std::fs::read_to_string(&skill_md) {
            Ok(content) => content,
            // A directory without SKILL.md is not a skill bundle: ignore quietly (it may be an
            // unrelated folder an operator dropped in the knowhow dir).
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                complete = false;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN knowhow: skipping {}: {error}",
                    skill_md.display()
                );
                continue;
            }
        };
        match read_bundle(id, source, &content, root.clone()) {
            Ok(skill) => skills.push(skill),
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN knowhow: skipping {}: {error}",
                skill_md.display()
            ),
        }
    }
    (skills, complete)
}

/// Read a skill folder's `SKILL.md`. Skill packages could be published without
/// front matter once, so a folder placed from a package loads without it too. Its
/// description is then empty: only the package itself has one.
fn read_bundle(
    id: &str,
    source: &str,
    content: &str,
    root: PathBuf,
) -> Result<(Skill, Option<String>), String> {
    parse_skill_with_title(id, source, content, root.clone()).or_else(|error| {
        if crate::catalog_github_skill::package_marker(&root).is_none() {
            return Err(error);
        }
        let skill = Skill {
            id: id.to_owned(),
            name: None,
            title: id.to_owned(),
            oneliner: String::new(),
            keywords: Vec::new(),
            body: content.to_owned(),
            source: source.to_owned(),
            root,
        };
        Ok((skill, None))
    })
}

pub fn parse_skill(
    id: &str,
    source: impl Into<SkillSource>,
    content: &str,
    root: PathBuf,
) -> Result<Skill, String> {
    parse_skill_with_title(id, source, content, root).map(|(skill, _)| skill)
}

fn parse_skill_with_title(
    id: &str,
    source: impl Into<SkillSource>,
    content: &str,
    root: PathBuf,
) -> Result<(Skill, Option<String>), String> {
    let (mut fields, body_offset) = frontmatter(content)?;
    let name = fields.remove("name");
    let display_title = fields
        .remove("title")
        .filter(|title| !title.trim().is_empty());
    let title = name
        .clone()
        .or_else(|| display_title.clone())
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| "missing required name".to_string())?;
    let oneliner = fields
        .remove("description")
        .or_else(|| fields.remove("oneliner"))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| "missing required description".to_string())?;
    let keywords = fields
        .remove("keywords")
        .map(parse_keywords)
        .unwrap_or_default();
    Ok((
        Skill {
            id: id.to_string(),
            name,
            title,
            oneliner,
            keywords,
            body: content[body_offset..].to_string(),
            source: source.into(),
            root,
        },
        display_title,
    ))
}

/// The title a skill file declares for people, if it has one. [`parse_skill`]
/// prefers `name`, the identifier that search and lookups match.
pub fn skill_display_title(content: &str) -> Result<Option<String>, String> {
    let (mut fields, _) = frontmatter(content)?;
    Ok(fields
        .remove("title")
        .filter(|title| !title.trim().is_empty()))
}

pub fn skill_allowed_tools(content: &str) -> Result<BTreeSet<String>, String> {
    // Catalog skills predate mandatory front matter. No opening marker means the
    // skill declares no tool allowlist; text in its instructions is not a grant.
    if content
        .split_inclusive('\n')
        .next()
        .is_none_or(|line| trim_line(line) != "---")
    {
        return Ok(BTreeSet::new());
    }
    let (fields, _) = frontmatter(content)?;
    let mut tools = BTreeSet::new();
    for key in ["allowed-tools", "allowed_tools", "allowedtools", "tools"] {
        let Some(value) = fields.get(key) else {
            continue;
        };
        // Agent Skills permits a space-separated scalar; also accept the common
        // YAML inline-list and block-list spellings without evaluating YAML.
        for token in value.split(|c: char| c.is_whitespace() || c == ',') {
            let token = token.trim_matches(|c| matches!(c, '[' | ']' | '\'' | '"'));
            if token.is_empty() || token == "-" {
                continue;
            }
            if token.starts_with('#') {
                break;
            }
            tools.insert(token.to_owned());
        }
    }
    Ok(tools)
}

pub(crate) fn frontmatter(content: &str) -> Result<(BTreeMap<String, String>, usize), String> {
    let mut lines = content.split_inclusive('\n');
    let first = lines
        .next()
        .ok_or_else(|| "missing frontmatter".to_string())?;
    if trim_line(first) != "---" {
        return Err("missing frontmatter".to_string());
    }

    let mut fields = BTreeMap::<String, String>::new();
    let mut body_offset = first.len();
    let mut closed = false;
    // A value that continues on the following lines: a block scalar (`>`, `|`,
    // with `-` or `+` chomping) or a plain scalar wrapped over indented lines.
    // Storing only the text after the colon kept the `>-` marker as the whole
    // description and dropped the lines that carried it.
    let mut open: Option<(String, BlockScalar)> = None;
    let mut top_indent = None;
    for line in lines {
        body_offset += line.len();
        let trimmed = trim_line(line);
        if trimmed == "---" {
            closed = true;
            break;
        }
        let indent = line.len() - line.trim_start_matches([' ', '\t']).len();
        if let Some((_, block)) = open.as_mut() {
            if top_indent.is_some_and(|top| indent > top) || trimmed.is_empty() {
                block.push(line);
                continue;
            }
            let (key, block) = open.take().expect("open block");
            fields.insert(key, block.finish());
        }
        if trimmed.starts_with('#') {
            continue;
        }
        let Some((key, value)) = trimmed.split_once(':') else {
            continue;
        };
        // Only top-level keys describe the skill. In particular, arbitrary keys
        // nested under metadata must not become names, descriptions, or keywords.
        if indent != *top_indent.get_or_insert(indent) {
            continue;
        }
        let key = key.trim().to_ascii_lowercase();
        // Standard skill frontmatter uses `name`/`description`; accept `title`/`oneliner` as
        // aliases so both stock skills and hand-written ones load. `keywords` is optional and
        // only sharpens lexical ranking.
        if !matches!(
            key.as_str(),
            "name"
                | "title"
                | "description"
                | "oneliner"
                | "keywords"
                | "allowed-tools"
                | "allowed_tools"
                | "allowedtools"
                | "tools"
        ) {
            continue;
        }
        let value = value.trim();
        match BlockScalar::open(value) {
            Some(block) => open = Some((key, block)),
            None => {
                fields.insert(key, unquote(value));
            }
        }
    }
    if let Some((key, block)) = open.take() {
        fields.insert(key, block.finish());
    }
    if !closed {
        return Err("unterminated frontmatter".to_string());
    }
    Ok((fields, body_offset))
}

/// A YAML scalar that continues past its key's line. `>` folds lines with
/// spaces (a blank line is a newline), `|` keeps them; the chomping indicator
/// decides the trailing newline. A plain scalar whose first line is empty and
/// continues on indented lines is joined like a folded one.
struct BlockScalar {
    folded: bool,
    chomp: char,
    lines: Vec<String>,
}

impl BlockScalar {
    fn open(value: &str) -> Option<Self> {
        let (style, rest) = match value.chars().next() {
            Some(style @ ('>' | '|')) => (style, &value[1..]),
            None => {
                return Some(Self {
                    folded: true,
                    chomp: '-',
                    lines: Vec::new(),
                })
            }
            Some(_) => return None,
        };
        let rest = rest.trim();
        let chomp = match rest {
            "" => ' ',
            "-" | "+" => rest.chars().next().unwrap_or(' '),
            _ => return None,
        };
        Some(Self {
            folded: style == '>',
            chomp,
            lines: Vec::new(),
        })
    }

    fn push(&mut self, line: &str) {
        self.lines.push(trim_line(line).to_string());
    }

    fn finish(self) -> String {
        let mut out = String::new();
        if self.folded {
            for line in &self.lines {
                if line.is_empty() {
                    out.push('\n');
                } else {
                    if !out.is_empty() && !out.ends_with('\n') {
                        out.push(' ');
                    }
                    out.push_str(line);
                }
            }
        } else {
            out = self.lines.join("\n");
        }
        let trimmed = out.trim_end_matches('\n').to_string();
        match self.chomp {
            '-' => trimmed,
            '+' => out,
            _ => format!("{trimmed}\n"),
        }
    }
}

fn trim_line(line: &str) -> &str {
    line.trim_end_matches(['\r', '\n']).trim()
}

fn unquote(value: &str) -> String {
    let trimmed = value.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        trimmed[1..trimmed.len() - 1].trim().to_string()
    } else {
        trimmed.to_string()
    }
}

fn parse_keywords(value: String) -> Vec<String> {
    let value = value.trim().trim_start_matches('[').trim_end_matches(']');
    value
        .split(',')
        .map(|part| unquote(part.trim()))
        .filter(|part| !part.is_empty())
        .collect()
}

fn tokenize(value: &str) -> Vec<String> {
    value
        .split(|character: char| !character.is_ascii_alphanumeric() && character != '-')
        .map(|token| token.to_ascii_lowercase())
        .filter(|token| token.len() > 1)
        .collect()
}

fn searchable_fields(entry: &Skill) -> [String; 3] {
    [
        entry.id.to_ascii_lowercase(),
        entry.title.to_ascii_lowercase(),
        entry.keywords.join(" ").to_ascii_lowercase(),
    ]
}

fn lexical_score(entry: &Skill, query: &str, query_tokens: &[String]) -> i32 {
    let fields = searchable_fields(entry);
    let normalized_query = query.to_ascii_lowercase();
    let mut score = 0;
    for (index, field) in fields.iter().enumerate() {
        if field == &normalized_query {
            score += 1_000;
        } else if field.contains(&normalized_query) {
            score += 500;
        }
        for token in query_tokens {
            if field.contains(token) {
                score += if index == 1 { 30 } else { 20 };
            }
        }
    }
    score
}

fn near_matches<'a>(id: &str, references: impl Iterator<Item = &'a str>) -> Vec<String> {
    let query = id.to_ascii_lowercase();
    let mut matches = references
        .map(|reference| {
            let candidate = reference.to_ascii_lowercase();
            let distance = levenshtein(&query, &candidate);
            let related = candidate.contains(&query) || query.contains(&candidate);
            (reference, distance, related)
        })
        .filter(|(_, distance, related)| *related || *distance <= query.len().max(4) / 3 + 1)
        .collect::<Vec<_>>();
    matches.sort_by_key(|&(id, distance, related)| (!related, distance, id));
    matches
        .into_iter()
        .take(3)
        .map(|(id, _, _)| id.to_owned())
        .collect()
}

fn levenshtein(left: &str, right: &str) -> usize {
    let mut previous = (0..=right.chars().count()).collect::<Vec<_>>();
    for (left_index, left_char) in left.chars().enumerate() {
        let mut current = vec![left_index + 1];
        for (right_index, right_char) in right.chars().enumerate() {
            let cost = usize::from(left_char != right_char);
            current.push(
                (current[right_index] + 1)
                    .min(previous[right_index + 1] + 1)
                    .min(previous[right_index] + cost),
            );
        }
        previous = current;
    }
    previous[right.chars().count()]
}

pub fn one_line(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use prefrontal_test_support::NATIVE_USER_HOME_ENV;

    #[test]
    fn knowhow_search_rejects_max_wait_ms() {
        let mut params = serde_json::json!({"query":"skills"});
        assert!(super::SearchRequest::parse(&params).is_ok());
        for value in [
            serde_json::json!(1),
            serde_json::json!(0),
            serde_json::json!(null),
            serde_json::json!("1"),
        ] {
            params["maxWaitMs"] = value;
            let error =
                super::SearchRequest::parse(&params).expect_err("maxWaitMs must be refused");
            assert!(error.contains("maxWaitMs"), "{error}");
        }
    }
    use super::main_checkout_root;

    #[test]
    fn worktree_project_skills_resolve_through_the_main_checkout() {
        // A linked worktree's .git FILE points at <main>/.git/worktrees/<name>;
        // gitignored project skills live only in the main checkout, so discovery
        // must walk there. Mutation: return None unconditionally from
        // main_checkout_root and this reddens by name.
        let root = temp_root("worktree-resolve");
        std::fs::create_dir_all(&root).unwrap();
        let main = root.join("main");
        std::fs::create_dir_all(main.join(".git/worktrees/wt1")).unwrap();
        std::fs::write(main.join(".git/worktrees/wt1/commondir"), "../..\n").unwrap();
        let wt = root.join("wt");
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::write(
            wt.join(".git"),
            format!("gitdir: {}\n", main.join(".git/worktrees/wt1").display()),
        )
        .unwrap();
        assert_eq!(main_checkout_root(&wt), Some(main.clone()));
        assert_eq!(
            git_repository(&main).unwrap().0,
            git_repository(&wt).unwrap().0
        );
        // A primary checkout (directory .git) resolves to None: caller keeps its path.
        assert_eq!(main_checkout_root(&main), None);

        // A submodule is a primary checkout of its own repository: its .git file
        // points at <super>/.git/modules/<name>, and it keeps its own root.
        let child = main.join("child");
        std::fs::create_dir_all(main.join(".git/modules/child")).unwrap();
        std::fs::create_dir_all(&child).unwrap();
        std::fs::write(child.join(".git"), "gitdir: ../.git/modules/child\n").unwrap();
        assert_eq!(main_checkout_root(&child), None);
        assert_ne!(
            git_repository(&main).unwrap().0,
            git_repository(&child).unwrap().0
        );
    }

    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_root(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        prefrontal_test_support::scratch_root().join(format!(
            "alfonso-knowhow-{label}-{}-{nanos}",
            std::process::id()
        ))
    }

    fn write_skill(dir: &Path, id: &str, title: &str, oneliner: &str) {
        // Standard bundle layout: <dir>/<id>/SKILL.md with name/description frontmatter.
        let root = dir.join(id);
        fs::create_dir_all(&root).expect("skill directory");
        fs::write(
            root.join("SKILL.md"),
            format!("---\nname: {title}\ndescription: {oneliner}\nkeywords: board, rooms\n---\n# {title}\n\nHow to use it.\n"),
        )
        .expect("skill file");
    }

    fn with_scratch_home(home: &Path, f: impl FnOnce()) {
        let _guard = TEST_ENV_LOCK.lock().expect("env lock");
        struct RestoreHome(Option<std::ffi::OsString>);
        impl Drop for RestoreHome {
            fn drop(&mut self) {
                restore_home(self.0.take());
            }
        }
        let _home = RestoreHome(std::env::var_os(NATIVE_USER_HOME_ENV));
        std::env::set_var(NATIVE_USER_HOME_ENV, home);
        f();
    }

    #[test]
    fn agent_skills_tiers_and_locks_follow_the_main_checkout() {
        let scratch = prefrontal_test_support::ScratchDir::new("knowhow-tiers");
        let project = scratch.join("project");
        let home = scratch.join("home");
        let worktree = scratch.join("worktree");
        let gitdir = project.join(".git/worktrees/linked");
        fs::create_dir_all(&gitdir).unwrap();
        fs::create_dir_all(&worktree).unwrap();
        fs::write(
            worktree.join(".git"),
            format!("gitdir: {}\n", gitdir.display()),
        )
        .unwrap();
        let tiers = [
            (
                project.join(".agents/skills"),
                "Project standard",
                "project",
            ),
            (
                project.join(".cortexkit/skills"),
                "Project legacy",
                "project",
            ),
            (home.join(".agents/skills"), "Home standard", "shared"),
            (home.join(".cortexkit/skills"), "Home legacy", "user"),
        ];
        for (dir, title, _) in &tiers {
            write_skill(dir, "review-notes", title, "Review notes");
        }
        write_skill(
            &worktree.join(".agents/skills"),
            "review-notes",
            "Wrong checkout",
            "Review notes",
        );

        let project_lock = include_str!("knowhow/fixtures/skills-lock.json")
            .replace("\"version\": 2", "\"version\": 99");
        let home_lock = include_str!("knowhow/fixtures/.skill-lock.json");
        fs::write(project.join("skills-lock.json"), &project_lock).unwrap();
        fs::write(home.join(".agents/.skill-lock.json"), home_lock).unwrap();

        with_scratch_home(&home, || {
            let provenance = [
                "github.com/example-org/skills at 59e79fa",
                "local",
                "github.com/vercel-labs/agent-skills at 688eeaf",
                "local",
            ];
            for ((dir, title, origin), provenance) in tiers.iter().zip(provenance) {
                let result = get(Some(&worktree), "review-notes").unwrap();
                assert!(
                    result.starts_with(&format!(
                        "knowhow: review-notes ({origin})\nsource: {provenance}\n"
                    )),
                    "{result}"
                );
                assert!(
                    result.ends_with(&format!("# {title}\n\nHow to use it.\n")),
                    "{result}"
                );
                let row = prepare_search(Some(&worktree), "review-notes")
                    .unwrap()
                    .lexical_text();
                assert_eq!(
                    row,
                    format!(
                        "id=review-notes\ttitle={title}\toneliner=Review notes\tsource={origin}"
                    )
                );
                fs::remove_dir_all(dir.join("review-notes")).unwrap();
            }
        });
        assert_eq!(
            fs::read_to_string(project.join("skills-lock.json")).unwrap(),
            project_lock
        );
        assert_eq!(
            fs::read_to_string(home.join(".agents/.skill-lock.json")).unwrap(),
            home_lock
        );
    }

    #[test]
    fn github_skill_marker_precedes_the_cli_lock_and_binds_an_exact_id() {
        let scratch = prefrontal_test_support::ScratchDir::new("knowhow-github-marker");
        let home = scratch.join("home");
        let skills = home.join(".agents/skills");
        write_skill(&skills, "folder-check", "Folder check", "Review folders");
        let id = "github:owner/example#folder-check";
        fs::write(
            skills.join("folder-check/.prefrontal-github-skill.json"),
            serde_json::json!({
                "name":id, "commit":"1".repeat(40), "content_sha256":"2".repeat(64)
            })
            .to_string(),
        )
        .unwrap();
        fs::write(home.join(".agents/.skill-lock.json"), serde_json::json!({
            "skills":{"folder-check":{"sourceType":"github", "source":"other/example", "commit":"3".repeat(40)}}
        }).to_string()).unwrap();
        with_scratch_home(&home, || {
            for name in ["folder-check", id] {
                assert_eq!(
                    get(None, name).unwrap().lines().nth(1),
                    Some("source: github.com/owner/example at 1111111")
                );
            }
            assert!(find_skill(None, "github:other/example#folder-check").is_none());
        });
    }

    #[test]
    fn older_and_unusable_locks_do_not_hide_agent_skills() {
        let scratch = prefrontal_test_support::ScratchDir::new("knowhow-lock-fallback");
        let home = scratch.join("home");
        write_skill(
            &home.join(".agents/skills"),
            "older-install",
            "Older install",
            "Review notes",
        );
        let lock = home.join(".agents/.skill-lock.json");
        with_scratch_home(&home, || {
            for contents in [
                include_str!("knowhow/fixtures/.skill-lock.json"),
                "{ unreadable JSON",
                r#"{"skills":{"older-install":{"source":"owner/repo\nother line","sourceType":"github","commit":"688eeaf64cf5bad7596f8e39448900022a3efb72"}}}"#,
            ] {
                fs::write(&lock, contents).unwrap();
                assert_eq!(
                    get(None, "older-install").unwrap().lines().nth(1),
                    Some("source: local")
                );
            }
        });
    }

    #[test]
    fn directory_override_requires_the_route_git_family() {
        let _guard = TEST_ENV_LOCK.lock().expect("env lock");
        let root = temp_root("dir-over-route");
        let home = root.join("home");
        fs::create_dir_all(&home).unwrap();
        let old_home = std::env::var_os(NATIVE_USER_HOME_ENV);
        std::env::set_var(NATIVE_USER_HOME_ENV, &home);
        let main = root.join("main");
        fs::create_dir_all(main.join(".git/worktrees/pool-204")).unwrap();
        fs::write(main.join(".git/worktrees/pool-204/commondir"), "../..\n").unwrap();
        write_skill(
            &main.join(LEGACY_SKILLS_DIR),
            "mc-cache-bust-triage",
            "Cache bust triage",
            "Find why a prefix cache stopped hitting",
        );
        let worktree = root.join("pool-204");
        fs::create_dir_all(&worktree).unwrap();
        fs::write(
            worktree.join(".git"),
            format!(
                "gitdir: {}\n",
                main.join(".git/worktrees/pool-204").display()
            ),
        )
        .unwrap();
        let worktree_request = serde_json::json!({
            "id": "mc-cache-bust-triage",
            "directory": worktree.display().to_string()
        });
        let text = dispatch("get", worktree_request.clone(), Some(&main)).expect("skill resolves");
        let text = text.as_str().expect("knowhow.get answers text");
        assert!(
            text.starts_with("knowhow: mc-cache-bust-triage (project)"),
            "{text}"
        );

        // A home bind identifies no repository, so it cannot authorize the worktree override.
        let home_route = dispatch("get", worktree_request.clone(), Some(&home));
        assert!(
            home_route.is_err(),
            "an unrelated home route admitted a project skill"
        );
        // An unbound caller cannot choose a project directory either.
        let unbound = dispatch("get", worktree_request, None);
        assert!(
            unbound.is_err(),
            "an unbound request admitted a project skill"
        );

        let unrelated = root.join("unrelated");
        fs::create_dir_all(unrelated.join(".git")).unwrap();
        write_skill(
            &unrelated.join(LEGACY_SKILLS_DIR),
            "unrelated-only",
            "Unrelated skill",
            "A skill from another repository",
        );
        let outside = dispatch(
            "get",
            serde_json::json!({
                "id": "unrelated-only",
                "directory": unrelated.display().to_string()
            }),
            Some(&main),
        );
        assert!(
            outside.is_err(),
            "a different repository's project skill was admitted"
        );
        restore_home(old_home);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn lexical_search_matches_words_in_a_question() {
        let _guard = TEST_ENV_LOCK.lock().expect("env lock");
        let root = temp_root("direct");
        let home = temp_root("home");
        write_skill(
            &home.join(LEGACY_SKILLS_DIR),
            "board-usage",
            "Board usage",
            "Use the board",
        );
        write_skill(
            &root.join(LEGACY_SKILLS_DIR),
            "rooms-meetings",
            "Rooms meetings",
            "Run meetings",
        );
        let old_home = std::env::var_os(NATIVE_USER_HOME_ENV);
        std::env::set_var(NATIVE_USER_HOME_ENV, &home);
        let plan = prepare_search(Some(&root), "How does the board system work?").expect("search");
        assert_eq!(
            plan.lexical_ids.first().map(String::as_str),
            Some("board-usage")
        );
        assert!(plan.lexical_text().contains("id=board-usage"));
        restore_home(old_home);
        let _ = fs::remove_dir_all(root);
        let _ = fs::remove_dir_all(home);
    }

    #[test]
    fn only_whole_id_or_frontmatter_name_pins() {
        let entries = [
            ("a-guide", "name: Board Usage"),
            ("board-usage", "name: Board-Usage"),
            ("z-guide", "name: Board-Usage"),
            ("legacy-guide", "title: Legacy Board"),
            ("cafe-guide", "name: Café"),
        ]
        .map(|(id, field)| {
            parse_skill(
                id,
                "user".to_string(),
                &format!("---\n{field}\ndescription: Summary\nkeywords: dashboard\n---\nBody"),
                PathBuf::from("/skills").join(id),
            )
            .expect("skill parses")
        });

        let cases: &[(&str, &[&str])] = &[
            (" \tBoArD-UsAgE\n", &["board-usage", "z-guide"]),
            (" board USAGE ", &["a-guide"]),
            ("CAFÉ", &["cafe-guide"]),
            ("board", &[]),
            ("ard-usa", &[]),
            ("How do I find Board Usage?", &[]),
            ("Legacy Board", &[]),
            ("dashboard", &[]),
            ("Summary", &[]),
            ("Body", &[]),
        ];
        for &(query, expected) in cases {
            let plan = SearchPlan::from_entries(entries.to_vec(), query);
            assert_eq!(plan.pinned_ids, expected, "query {query:?}");
        }
    }

    #[test]
    fn project_skill_shadows_global_skill() {
        let _guard = TEST_ENV_LOCK.lock().expect("env lock");
        let root = temp_root("project-shadow");
        let home = temp_root("home-shadow");
        write_skill(
            &home.join(LEGACY_SKILLS_DIR),
            "same-skill",
            "Global",
            "Global version",
        );
        write_skill(
            &root.join(LEGACY_SKILLS_DIR),
            "same-skill",
            "Project",
            "Project version",
        );
        let old_home = std::env::var_os(NATIVE_USER_HOME_ENV);
        std::env::set_var(NATIVE_USER_HOME_ENV, &home);
        let result = get(Some(&root), "same-skill").expect("get");
        assert!(result.starts_with("knowhow: same-skill (project)"));
        assert!(result.contains("# Project"));
        assert!(!result.contains("# Global"));
        restore_home(old_home);
        let _ = fs::remove_dir_all(root);
        let _ = fs::remove_dir_all(home);
    }

    #[test]
    fn get_returns_skill_root_and_bundle_summary_for_asset_dirs() {
        let _guard = TEST_ENV_LOCK.lock().expect("env lock");
        let root = temp_root("bundle");
        let home = temp_root("home-bundle");
        // A bundle skill with scripts/ and references/ subdirectories.
        let skill_root = root.join(LEGACY_SKILLS_DIR).join("turnstile-spin");
        fs::create_dir_all(skill_root.join("scripts")).expect("scripts dir");
        fs::create_dir_all(skill_root.join("references")).expect("references dir");
        fs::write(
            skill_root.join("SKILL.md"),
            "---\nname: Turnstile\ndescription: Set up Turnstile.\n---\n# Turnstile\nrun scripts/auth-probe.sh\n",
        )
        .expect("SKILL.md");
        fs::write(
            skill_root.join("scripts").join("auth-probe.sh"),
            "#!/bin/sh\n",
        )
        .expect("script");
        fs::write(
            skill_root.join("scripts").join("validate.sh"),
            "#!/bin/sh\n",
        )
        .expect("script");
        fs::write(
            skill_root.join("references").join("vanilla-html.md"),
            "# ref\n",
        )
        .expect("reference");

        let old_home = std::env::var_os(NATIVE_USER_HOME_ENV);
        std::env::set_var(NATIVE_USER_HOME_ENV, &home);
        let result = get(Some(&root), "turnstile-spin").expect("get");
        restore_home(old_home);

        let reported_root = result
            .lines()
            .find_map(|line| line.strip_prefix("skill root: "))
            .expect("skill root header");
        assert!(
            prefrontal_process::paths_equal(
                Path::new(reported_root),
                &skill_root.canonicalize().expect("skill root")
            ),
            "{result}"
        );
        assert!(result.contains("bundled: references/ (1), scripts/ (2)"));
        assert!(result.contains("run scripts/auth-probe.sh"));
        let _ = fs::remove_dir_all(root);
        let _ = fs::remove_dir_all(home);
    }

    #[test]
    fn missing_description_is_skipped_by_lenient_parser() {
        let error = parse_skill(
            "incomplete",
            "user".to_string(),
            "---\nname: Incomplete\n---\n# Body\n",
            PathBuf::from("/tmp/incomplete"),
        )
        .expect_err("missing description should skip the file");
        assert!(error.contains("missing required description"));
    }

    #[test]
    fn display_title_reads_the_title_field_and_never_the_name() {
        let title = |lines: &str| {
            skill_display_title(&format!(
                "---\nname: spec-campaigns\n{lines}description: Plan work.\n---\nBody\n"
            ))
            .unwrap()
        };
        assert_eq!(
            title("title: \"Spec: campaigns\"\n").as_deref(),
            Some("Spec: campaigns")
        );
        assert_eq!(
            title("title: >-\n  Spec\n  campaigns\n").as_deref(),
            Some("Spec campaigns")
        );
        assert_eq!(title("title: \"\"\n"), None);
        assert_eq!(title("metadata:\n  title: Nested\n"), None);
        assert_eq!(title(""), None);
        assert!(skill_display_title("No front matter\n").is_err());
    }

    #[test]
    fn accepts_standard_name_description_frontmatter() {
        let skill = parse_skill(
            "turnstile-spin",
            "user".to_string(),
            "---\nname: Turnstile Spin\ndescription: Set up Cloudflare Turnstile end-to-end.\nreferences:\n  - vanilla-html\n---\n# Turnstile\nrun scripts/auth-probe.sh\n",
            PathBuf::from("/skills/turnstile-spin"),
        )
        .expect("standard frontmatter must parse");
        assert_eq!(skill.title, "Turnstile Spin");
        assert_eq!(skill.oneliner, "Set up Cloudflare Turnstile end-to-end.");
        assert_eq!(skill.root, PathBuf::from("/skills/turnstile-spin"));
    }

    #[test]
    fn agent_skills_ignore_optional_standard_fields_and_keep_the_folder_id() {
        let scratch = prefrontal_test_support::ScratchDir::new("knowhow-frontmatter");
        let skill = parse_skill(
            "folder-id",
            "project",
            "---\nname: Not a standard name!\ndescription: Useful summary\nkeywords: [notes, review]\nlicense: MIT\ncompatibility: any\nmetadata:\n  name: Ignore nested name\n  keywords: [ignored]\nallowed-tools: Bash Read\n---\nBody\n",
            scratch.join("folder-id"),
        )
        .unwrap();
        assert_eq!(skill.id, "folder-id");
        assert_eq!(skill.title, "Not a standard name!");
        assert_eq!(skill.oneliner, "Useful summary");
        assert_eq!(skill.keywords, ["notes", "review"]);
        assert_eq!(skill.body, "Body\n");
    }

    /// A description written as a YAML block scalar or wrapped over indented
    /// lines is the text those lines carry, not the marker (`>-` was
    /// stored as the whole description and the lines were dropped).
    #[test]
    fn block_scalar_and_wrapped_descriptions_carry_their_text() {
        let folded = parse_skill(
            "database-recovery",
            "user".to_string(),
            "---\nname: database-recovery\ndescription: >-\n  Recover a database\n  after corruption.\n---\nRun scripts/recover.sh.\n",
            PathBuf::from("/skills/database-recovery"),
        )
        .expect("folded block parses");
        assert_eq!(folded.oneliner, "Recover a database after corruption.");
        assert_eq!(folded.body, "Run scripts/recover.sh.\n");

        let literal = parse_skill(
            "literal",
            "user".to_string(),
            "---\nname: literal\ndescription: |\n  First line.\n  Second line.\nkeywords: [a, b]\n---\nbody\n",
            PathBuf::from("/skills/literal"),
        )
        .expect("literal block parses");
        assert_eq!(literal.oneliner, "First line.\nSecond line.\n");
        assert_eq!(literal.keywords, vec!["a".to_string(), "b".to_string()]);

        let wrapped = parse_skill(
            "wrapped",
            "user".to_string(),
            "---\nname: wrapped\ndescription:\n  Wrapped over\n  two lines.\n---\nbody\n",
            PathBuf::from("/skills/wrapped"),
        )
        .expect("wrapped plain scalar parses");
        assert_eq!(wrapped.oneliner, "Wrapped over two lines.");

        // A block at the end of the frontmatter closes at the fence.
        let last = parse_skill(
            "last",
            "user".to_string(),
            "---\nname: last\ndescription: >\n  Ends at the fence.\n---\nbody\n",
            PathBuf::from("/skills/last"),
        )
        .expect("block before the fence parses");
        assert_eq!(last.oneliner, "Ends at the fence.\n");
        assert_eq!(last.body, "body\n");
    }

    #[test]
    fn unknown_get_reports_near_matches() {
        let _guard = TEST_ENV_LOCK.lock().expect("env lock");
        let root = temp_root("near");
        let home = temp_root("home-near");
        write_skill(
            &home.join(LEGACY_SKILLS_DIR),
            "board-usage",
            "Board",
            "Use board",
        );
        let old_home = std::env::var_os(NATIVE_USER_HOME_ENV);
        std::env::set_var(NATIVE_USER_HOME_ENV, &home);
        let error = get(Some(&root), "board-usag").expect_err("unknown id");
        assert!(error.contains("near matches"));
        assert!(error.contains("board-usage"));
        restore_home(old_home);
        let _ = fs::remove_dir_all(root);
        let _ = fs::remove_dir_all(home);
    }

    fn restore_home(old_home: Option<std::ffi::OsString>) {
        if let Some(value) = old_home {
            std::env::set_var(NATIVE_USER_HOME_ENV, value);
        } else {
            std::env::remove_var(NATIVE_USER_HOME_ENV);
        }
    }
}
