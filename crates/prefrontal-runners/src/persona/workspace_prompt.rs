//! Workspace system prompt: `<workspace root>/.cortexkit/WORKSPACE.md`.
//!
//! An entorhinal workspace whose operator set a root directory may carry one
//! markdown file at `<root>/.cortexkit/WORKSPACE.md`. Its guidance applies to
//! every agent whose project is an explicit member of that workspace and to no
//! one else, so it never ships inside the persona catalog. Core appends it as
//! one delimited section after the served persona material, for the audiences
//! the file's front matter names.
//!
//! Membership and the root come from the project authority (entorhinal): the
//! `resolve` reply's `workspaceRoot` and the `root` of each enumerated
//! workspace. A workspace without a root serves nothing; a root is never
//! derived from where member projects sit on disk.
//!
//! For plugin sessions the file is pinned at first serve (by content digest), the way
//! persona material is pinned, so an edit reaches new sessions and never
//! changes a live session's prompt prefix. A file this module cannot accept
//! (no front matter, an unknown audience or key, over the size cap) is refused
//! by name and logged; the agent still receives its persona material, just
//! without the workspace section. Every first-serve outcome is pinned,
//! including "the authority has not answered for this project yet": a session
//! that starts while entorhinal is unavailable runs without the section for its
//! whole life rather than gaining it mid-session.
//! Runner heads instead fetch the current document without a pin. Their runner
//! applies changed text when it next rebuilds the session from an updated plan.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use super::wire::PersonaTarget;

/// Location of the workspace prompt under the workspace root.
pub const WORKSPACE_PROMPT_RELATIVE_PATH: &str = ".cortexkit/WORKSPACE.md";

/// Largest accepted workspace prompt, in bytes of the whole file. A larger
/// file is refused by name rather than truncated: the text lands in every
/// member agent's system prompt, and a silently cut rule is worse than none.
pub const WORKSPACE_PROMPT_MAX_BYTES: u64 = 16 * 1024;

/// How long an enumeration of workspace roots is trusted before the next
/// material serve refreshes it.
pub const WORKSPACE_ROOT_INDEX_TTL: Duration = Duration::from_secs(60);

/// Upper bound on remembered per-session pins; the oldest pin is forgotten
/// first. A forgotten session re-reads the file on its next serve.
const MAX_PINS: usize = 16_384;

/// Recent refusals kept for operator inspection.
const MAX_REFUSAL_LOG: usize = 64;

/// The closed set of audiences a workspace prompt may address. Every served
/// target maps to exactly one of them:
///
/// - `head`: agent material (registered heads, hirees, and unregistered
///   agent sessions such as a fresh Alfonso).
/// - `mason`: the `mason` worker role.
/// - `sidekick`: sidekick lanes (`sidekick.*` roles).
/// - `athena`: consult roles (`athena.*`).
/// - `spec`: the spec campaign pipeline (`spec.*`).
/// - `oneshot`: one-shot module callers (`wake.author`).
///
/// A role outside these families maps to no audience and never receives the
/// workspace section.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WorkspaceAudience {
    Head,
    Mason,
    Sidekick,
    Athena,
    Spec,
    Oneshot,
}

impl WorkspaceAudience {
    pub const ALL: [Self; 6] = [
        Self::Head,
        Self::Mason,
        Self::Sidekick,
        Self::Athena,
        Self::Spec,
        Self::Oneshot,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Head => "head",
            Self::Mason => "mason",
            Self::Sidekick => "sidekick",
            Self::Athena => "athena",
            Self::Spec => "spec",
            Self::Oneshot => "oneshot",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|audience| audience.as_str() == value)
    }

    /// The audience of a catalog role id, `None` for a role outside every family.
    pub fn for_role(role: &str) -> Option<Self> {
        match role {
            "mason" => Some(Self::Mason),
            "wake.author" => Some(Self::Oneshot),
            _ if role.starts_with("sidekick.") => Some(Self::Sidekick),
            _ if role.starts_with("athena.") => Some(Self::Athena),
            _ if role.starts_with("spec.") => Some(Self::Spec),
            _ => None,
        }
    }

    pub fn for_target(target: &PersonaTarget) -> Option<Self> {
        match target {
            PersonaTarget::Agent { .. } | PersonaTarget::UnregisteredAgent { .. } => {
                Some(Self::Head)
            }
            PersonaTarget::Role { role } => Self::for_role(role),
        }
    }
}

/// An accepted workspace prompt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceDocument {
    pub root: PathBuf,
    /// SHA-256 of the whole file (front matter included), lower-case hex.
    pub digest: String,
    pub audience: BTreeSet<WorkspaceAudience>,
    /// The markdown after the front matter, surrounding blank lines trimmed.
    pub body: String,
}
prefrontal_core::held_bytes!(WorkspaceDocument { root, digest, body });

impl WorkspaceDocument {
    pub fn addresses(&self, audience: WorkspaceAudience) -> bool {
        self.audience.contains(&audience)
    }

    /// The delimited section appended after persona material. It names its
    /// source so a reader can tell workspace guidance from the persona.
    pub fn section(&self) -> String {
        format!(
            "\n\n# Workspace guidance\n\nThe guidance below comes from this project's workspace ({}/{WORKSPACE_PROMPT_RELATIVE_PATH}). It applies to every agent working in the workspace.\n\n<workspace-guidance>\n{}\n</workspace-guidance>\n",
            self.root.display(),
            self.body
        )
    }
}

/// Why a workspace prompt file was not served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspacePromptRefusal {
    TooLarge { bytes: u64 },
    NotUtf8,
    MissingFrontMatter,
    UnterminatedFrontMatter,
    MalformedFrontMatter { line: String },
    UnknownKey { key: String },
    MissingAudience,
    EmptyAudience,
    UnknownAudience { value: String },
    Unreadable { message: String },
}

impl WorkspacePromptRefusal {
    /// Stable refusal code, used in logs and the refusal record.
    pub fn code(&self) -> &'static str {
        match self {
            Self::TooLarge { .. } => "workspace_prompt_too_large",
            Self::NotUtf8 => "workspace_prompt_not_utf8",
            Self::MissingFrontMatter => "workspace_prompt_missing_front_matter",
            Self::UnterminatedFrontMatter => "workspace_prompt_unterminated_front_matter",
            Self::MalformedFrontMatter { .. } => "workspace_prompt_malformed_front_matter",
            Self::UnknownKey { .. } => "workspace_prompt_unknown_key",
            Self::MissingAudience => "workspace_prompt_missing_audience",
            Self::EmptyAudience => "workspace_prompt_empty_audience",
            Self::UnknownAudience { .. } => "workspace_prompt_unknown_audience",
            Self::Unreadable { .. } => "workspace_prompt_unreadable",
        }
    }

    pub fn message(&self) -> String {
        let allowed = WorkspaceAudience::ALL
            .map(WorkspaceAudience::as_str)
            .join(", ");
        match self {
            Self::TooLarge { bytes } => format!(
                "file is {bytes} bytes; the cap is {WORKSPACE_PROMPT_MAX_BYTES} bytes and a larger file is not truncated"
            ),
            Self::NotUtf8 => "file is not valid UTF-8".to_string(),
            Self::MissingFrontMatter => {
                "file must open with `---` front matter declaring `audience`".to_string()
            }
            Self::UnterminatedFrontMatter => "front matter has no closing `---` line".to_string(),
            Self::MalformedFrontMatter { line } => {
                format!("front matter line `{line}` is not `key: value` or a `- item`")
            }
            Self::UnknownKey { key } => {
                format!("front matter key `{key}` is unknown; the only key is `audience`")
            }
            Self::MissingAudience => "front matter does not declare `audience`".to_string(),
            Self::EmptyAudience => "`audience` lists no audience".to_string(),
            Self::UnknownAudience { value } => {
                format!("audience `{value}` is unknown; allowed: {allowed}")
            }
            Self::Unreadable { message } => format!("file could not be read: {message}"),
        }
    }
}

/// One logged refusal, kept so operators and tests can see why a workspace
/// prompt was not served without scraping stderr.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspacePromptRefusalRecord {
    pub path: PathBuf,
    pub code: &'static str,
    pub message: String,
}
prefrontal_core::held_bytes!(WorkspacePromptRefusalRecord { path, message });

/// Path of the workspace prompt for a workspace root.
pub fn workspace_prompt_path(root: &Path) -> PathBuf {
    root.join(WORKSPACE_PROMPT_RELATIVE_PATH)
}

/// Read and validate the workspace prompt under `root`. `Ok(None)` means the
/// file does not exist, which is not a refusal: a rooted workspace need not
/// carry a prompt.
pub fn load_workspace_document(
    root: &Path,
) -> Result<Option<WorkspaceDocument>, WorkspacePromptRefusal> {
    read_workspace_bytes(root)?
        .map(|bytes| parse_workspace_document(root, &bytes))
        .transpose()
}

fn read_workspace_bytes(root: &Path) -> Result<Option<Vec<u8>>, WorkspacePromptRefusal> {
    use std::io::Read;

    let path = workspace_prompt_path(root);
    let file = match std::fs::File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(WorkspacePromptRefusal::Unreadable {
                message: error.to_string(),
            })
        }
    };
    // Read one byte past the cap so an oversized file is detected from its
    // content, not only from metadata that may race a concurrent write.
    let mut bytes = Vec::new();
    file.take(WORKSPACE_PROMPT_MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| WorkspacePromptRefusal::Unreadable {
            message: error.to_string(),
        })?;
    if bytes.len() as u64 > WORKSPACE_PROMPT_MAX_BYTES {
        let bytes = std::fs::metadata(&path)
            .map(|metadata| metadata.len())
            .unwrap_or(bytes.len() as u64);
        return Err(WorkspacePromptRefusal::TooLarge { bytes });
    }
    Ok(Some(bytes))
}

/// Validate workspace prompt bytes. The front matter is a closed subset of
/// YAML: a single `audience` key holding a flow list (`[head, mason]`) or a
/// block list (`- head` lines).
pub fn parse_workspace_document(
    root: &Path,
    bytes: &[u8],
) -> Result<WorkspaceDocument, WorkspacePromptRefusal> {
    if bytes.len() as u64 > WORKSPACE_PROMPT_MAX_BYTES {
        return Err(WorkspacePromptRefusal::TooLarge {
            bytes: bytes.len() as u64,
        });
    }
    let text = std::str::from_utf8(bytes).map_err(|_| WorkspacePromptRefusal::NotUtf8)?;
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut lines = text.split_inclusive('\n');
    match lines.next() {
        Some(first) if first.trim_end() == "---" => {}
        _ => return Err(WorkspacePromptRefusal::MissingFrontMatter),
    }
    let mut front_matter = Vec::new();
    let mut closed = false;
    let mut consumed = text.split_inclusive('\n').next().map_or(0, str::len);
    for line in lines.by_ref() {
        consumed += line.len();
        if line.trim_end() == "---" {
            closed = true;
            break;
        }
        front_matter.push(line.trim_end());
    }
    if !closed {
        return Err(WorkspacePromptRefusal::UnterminatedFrontMatter);
    }
    let audience = parse_front_matter(&front_matter)?;
    let body = text[consumed..]
        .trim_matches(|c| c == '\n' || c == '\r')
        .to_string();
    Ok(WorkspaceDocument {
        root: root.to_path_buf(),
        digest: super::revision::sha256_hex_bytes(bytes),
        audience,
        body,
    })
}

fn parse_front_matter(
    lines: &[&str],
) -> Result<BTreeSet<WorkspaceAudience>, WorkspacePromptRefusal> {
    let mut audience: Option<Vec<String>> = None;
    let mut in_block_list = false;
    for line in lines {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(item) = trimmed
            .strip_prefix("- ")
            .or((trimmed == "-").then_some(""))
        {
            if !in_block_list {
                return Err(WorkspacePromptRefusal::MalformedFrontMatter {
                    line: trimmed.to_string(),
                });
            }
            audience
                .get_or_insert_with(Vec::new)
                .push(unquote(item.trim()).to_string());
            continue;
        }
        in_block_list = false;
        let Some((key, value)) = trimmed.split_once(':') else {
            return Err(WorkspacePromptRefusal::MalformedFrontMatter {
                line: trimmed.to_string(),
            });
        };
        let key = key.trim();
        if key != "audience" {
            return Err(WorkspacePromptRefusal::UnknownKey {
                key: key.to_string(),
            });
        }
        let value = value.trim();
        if value.is_empty() {
            in_block_list = true;
            audience.get_or_insert_with(Vec::new);
        } else if let Some(inner) = value.strip_prefix('[').and_then(|v| v.strip_suffix(']')) {
            let items = inner
                .split(',')
                .map(|item| unquote(item.trim()).to_string())
                .filter(|item| !item.is_empty())
                .collect();
            audience = Some(items);
        } else {
            audience = Some(vec![unquote(value).to_string()]);
        }
    }
    let values = audience.ok_or(WorkspacePromptRefusal::MissingAudience)?;
    let mut parsed = BTreeSet::new();
    for value in values {
        let audience = WorkspaceAudience::parse(&value)
            .ok_or(WorkspacePromptRefusal::UnknownAudience { value })?;
        parsed.insert(audience);
    }
    if parsed.is_empty() {
        return Err(WorkspacePromptRefusal::EmptyAudience);
    }
    Ok(parsed)
}

fn unquote(value: &str) -> &str {
    value
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .or_else(|| value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')))
        .unwrap_or(value)
}

// ── Workspace root index ─────────────────────────────────────────────────────

/// What the project authority last said about a project's workspace root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceRootLookup {
    /// The authority answered: `Some(root)` for a rooted workspace member,
    /// `None` for a project with no workspace or a workspace with no root.
    Known(Option<PathBuf>),
    /// The authority has not answered for this project yet (unavailable or
    /// not yet enumerated). The serve carries no section. Plugin sessions pin
    /// that absence; runner heads retry the lookup on their next fetch.
    Unknown,
}

#[derive(Debug, Default)]
struct RootIndex {
    roots: HashMap<String, Option<PathBuf>>,
    workspace_roots: HashMap<String, Option<PathBuf>>,
    last_refresh_succeeded: bool,
    project_paths: Vec<(PathBuf, String)>,
    resolved_paths: HashMap<PathBuf, String>,
    refresh_claimed_at: Option<Instant>,
}
prefrontal_core::held_bytes!(entries(roots, workspace_roots, resolved_paths) RootIndex { roots, workspace_roots, project_paths, resolved_paths });

fn root_index() -> &'static Mutex<RootIndex> {
    static INDEX: OnceLock<Mutex<RootIndex>> = OnceLock::new();
    prefrontal_core::held_memory::once("persona.workspace_roots", &INDEX)
}

fn usable_root(root: Option<&str>) -> Option<PathBuf> {
    root.filter(|root| !root.is_empty())
        .map(PathBuf::from)
        .filter(|root| root.is_absolute())
}

/// Record one authority answer for a project (a `resolve` reply).
pub fn observe_project_workspace_root(project_id: &str, workspace_root: Option<&str>) {
    if project_id.is_empty() {
        return;
    }
    root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .roots
        .insert(project_id.to_string(), usable_root(workspace_root));
}

pub fn observe_project_directory(project_id: &str, directory: &Path) {
    let mut index = root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    index
        .resolved_paths
        .insert(directory.to_owned(), project_id.to_owned());
}

/// Replace the index from a full enumeration: each member project maps to its
/// workspace's root, every other enumerated project to "no root".
pub fn install_enumeration(enumeration: &crate::projects_consumer::ProjectsEnumerateResult) {
    let workspace_roots: HashMap<String, Option<PathBuf>> = enumeration
        .workspaces
        .iter()
        .map(|workspace| {
            (
                workspace.workspace_id.clone(),
                usable_root(workspace.root.as_deref()),
            )
        })
        .collect();
    let roots = enumeration
        .projects
        .iter()
        .map(|project| {
            let root = project
                .workspace_id
                .as_deref()
                .and_then(|workspace_id| workspace_roots.get(workspace_id).cloned().flatten());
            (project.project_id.clone(), root)
        })
        .collect();
    let mut index = root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    index.roots = roots;
    index.workspace_roots = workspace_roots;
    index.last_refresh_succeeded = true;
    index.project_paths = enumeration
        .projects
        .iter()
        .flat_map(|project| {
            project
                .roots
                .iter()
                .map(|root| (PathBuf::from(root), project.project_id.clone()))
        })
        .collect();
}

pub fn routing_roots(directory: &str) -> (PathBuf, Option<PathBuf>) {
    let index = root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let directory = Path::new(directory);
    if let Some((root, id)) = index
        .project_paths
        .iter()
        .filter(|(root, _)| directory.starts_with(root))
        .max_by_key(|(root, _)| root.components().count())
    {
        return (root.clone(), index.roots.get(id).cloned().flatten());
    }
    let workspace = index
        .resolved_paths
        .iter()
        .filter(|(root, _)| directory.starts_with(root))
        .max_by_key(|(root, _)| root.components().count())
        .and_then(|(_, id)| index.roots.get(id).cloned().flatten());
    (directory.to_owned(), workspace)
}

/// Resolve routing settings and the bind root from the same authority index.
/// Unmapped folders do not acquire a project identity from their spelling.
pub fn routing_project(directory: &Path) -> Option<(String, PathBuf)> {
    let index = root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let project = index
        .project_paths
        .iter()
        .filter(|(root, _)| directory.starts_with(root))
        .max_by_key(|(root, _)| root.components().count())
        .map(|(root, id)| (id.clone(), root.clone()));
    project.or_else(|| {
        index
            .resolved_paths
            .iter()
            .filter(|(root, _)| directory.starts_with(root))
            .max_by_key(|(root, _)| root.components().count())
            .map(|(root, id)| (id.clone(), root.clone()))
    })
}

pub fn routing_project_root(project_id: &str) -> Option<PathBuf> {
    let index = root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    index
        .project_paths
        .iter()
        .map(|(root, id)| (root, id))
        .chain(index.resolved_paths.iter())
        .find(|(_, id)| id.as_str() == project_id)
        .map(|(root, _)| root.clone())
}

/// Claim the next enumeration refresh when the index is older than its TTL.
/// Returns false while another caller's refresh is recent, so concurrent
/// serves do not stampede the authority.
pub fn claim_index_refresh(now: Instant) -> bool {
    let mut index = root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let due = refresh_due(index.refresh_claimed_at, index.last_refresh_succeeded, now);
    if due {
        index.refresh_claimed_at = Some(now);
    }
    due
}

/// How soon a failed enumeration is retried. Right after core starts,
/// Entorhinal's route may not be up yet; waiting the full TTL then left every
/// project without a known folder for a minute, and routing refused every
/// worker selection made in that window.
const FAILED_REFRESH_RETRY: Duration = Duration::from_secs(2);

fn refresh_due(claimed_at: Option<Instant>, last_succeeded: bool, now: Instant) -> bool {
    let interval = if last_succeeded {
        WORKSPACE_ROOT_INDEX_TTL
    } else {
        FAILED_REFRESH_RETRY
    };
    claimed_at.is_none_or(|claimed| now.duration_since(claimed) >= interval)
}

fn refresh_lock() -> &'static tokio::sync::Mutex<()> {
    static REFRESH: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    REFRESH.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// Report whether the latest enumeration succeeded, retaining known roots on failure.
pub async fn refresh_index(projects: &crate::projects_consumer::SharedProjectsConsumer) -> bool {
    let _refresh = refresh_lock().lock().await;
    if !claim_index_refresh(Instant::now()) {
        return root_index()
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .last_refresh_succeeded;
    }
    enumerate_into_index(projects).await
}

/// Refresh the index, and enumerate once more when a good index doesn't hold
/// what the caller needs. A project registered since the last enumeration would
/// otherwise stay unknown until the TTL ends, so the first lookup in a new
/// project was refused.
pub async fn refresh_index_until(
    projects: &crate::projects_consumer::SharedProjectsConsumer,
    known: impl Fn() -> bool,
) {
    let asked_at = Instant::now();
    if !refresh_index(projects).await || known() {
        return;
    }
    let _refresh = refresh_lock().lock().await;
    {
        let mut index = root_index()
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // An enumeration that began after this call already answers it.
        if index.refresh_claimed_at.is_some_and(|at| at >= asked_at) {
            return;
        }
        index.refresh_claimed_at = Some(Instant::now());
    }
    enumerate_into_index(projects).await;
}

async fn enumerate_into_index(projects: &crate::projects_consumer::SharedProjectsConsumer) -> bool {
    static LAST_FAILED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    match projects.load().enumerate().await {
        Ok(enumeration) => {
            LAST_FAILED.store(false, std::sync::atomic::Ordering::Relaxed);
            install_enumeration(&enumeration);
        }
        Err(cause) => {
            root_index()
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .last_refresh_succeeded = false;
            if !LAST_FAILED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] couldn't refresh workspace roots from Entorhinal ({cause:?}); keeping the roots already known"
                );
            }
        }
    }
    root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .last_refresh_succeeded
}

/// Look up an Entorhinal workspace id without inferring membership from paths.
pub fn workspace_root_for_workspace(workspace_id: &str) -> WorkspaceRootLookup {
    root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .workspace_roots
        .get(workspace_id)
        .cloned()
        .map_or(WorkspaceRootLookup::Unknown, WorkspaceRootLookup::Known)
}

pub fn workspace_root_for_project(project_id: &str) -> WorkspaceRootLookup {
    root_index()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .roots
        .get(project_id)
        .cloned()
        .map_or(WorkspaceRootLookup::Unknown, WorkspaceRootLookup::Known)
}

// ── Current documents for runner heads ───────────────────────────────────────

const MAX_CACHED_DOCUMENTS: usize = 256;

#[derive(Debug)]
struct CachedDocument {
    bytes: Vec<u8>,
    result: Result<Arc<WorkspaceDocument>, WorkspacePromptRefusal>,
}

impl prefrontal_core::held_memory::HeldBytes for CachedDocument {
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        let parsed = self.result.as_ref();
        self.bytes.held_bytes(meter) + parsed.map_or(0, |document| document.held_bytes(meter))
    }
}

#[derive(Debug, Default)]
struct DocumentCache {
    documents: HashMap<PathBuf, CachedDocument>,
    order: VecDeque<PathBuf>,
}
prefrontal_core::held_bytes!(entries(documents) DocumentCache { documents, order });

/// Equal-length edits can share a timestamp. Read the bounded file outside the
/// cache lock and only share a parsed document for identical bytes.
pub fn current_document(lookup: WorkspaceRootLookup) -> Option<Arc<WorkspaceDocument>> {
    let root = match lookup {
        WorkspaceRootLookup::Known(Some(root)) => root,
        _ => return None,
    };
    let bytes = match read_workspace_bytes(&root) {
        Ok(bytes) => bytes?,
        Err(refusal) => {
            log_refusal(&root, &refusal);
            return None;
        }
    };
    static CACHE: OnceLock<Mutex<DocumentCache>> = OnceLock::new();
    let mut cache = prefrontal_core::held_memory::once("persona.workspace_documents", &CACHE)
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let cached = cache
        .documents
        .get(&root)
        .filter(|entry| entry.bytes == bytes);
    let result = match cached {
        Some(entry) => entry.result.clone(),
        None => {
            let result = parse_workspace_document(&root, &bytes).map(Arc::new);
            if cache.documents.remove(&root).is_some() {
                cache.order.retain(|key| key != &root);
            }
            if cache.order.len() >= MAX_CACHED_DOCUMENTS {
                if let Some(oldest) = cache.order.pop_front() {
                    cache.documents.remove(&oldest);
                }
            }
            cache.order.push_back(root.clone());
            cache.documents.insert(
                root.clone(),
                CachedDocument {
                    bytes,
                    result: result.clone(),
                },
            );
            result
        }
    };
    drop(cache);
    match result {
        Ok(document) => Some(document),
        Err(refusal) => {
            log_refusal(&root, &refusal);
            None
        }
    }
}

// ── Per-session pins ─────────────────────────────────────────────────────────

#[derive(Debug, Default)]
struct PinTable {
    pins: HashMap<String, Option<Arc<WorkspaceDocument>>>,
    order: VecDeque<String>,
}
prefrontal_core::held_bytes!(entries(pins) PinTable { pins, order });

fn pin_table() -> &'static Mutex<PinTable> {
    static PINS: OnceLock<Mutex<PinTable>> = OnceLock::new();
    prefrontal_core::held_memory::once("persona.workspace_pins", &PINS)
}

fn refusal_state() -> &'static Mutex<(HashSet<String>, VecDeque<WorkspacePromptRefusalRecord>)> {
    static REFUSALS: OnceLock<Mutex<(HashSet<String>, VecDeque<WorkspacePromptRefusalRecord>)>> =
        OnceLock::new();
    prefrontal_core::held_memory::once("persona.workspace_refusals", &REFUSALS)
}

fn log_refusal(root: &Path, refusal: &WorkspacePromptRefusal) {
    let path = workspace_prompt_path(root);
    let record = WorkspacePromptRefusalRecord {
        path: path.clone(),
        code: refusal.code(),
        message: refusal.message(),
    };
    let mut state = refusal_state()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    // Each distinct refusal is printed once; every session that meets it is
    // still recorded, so the record shows the refusal is live.
    let key = format!(
        "{}\u{0}{}\u{0}{}",
        path.display(),
        record.code,
        record.message
    );
    if state.0.insert(key) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: workspace prompt refused: code={} path={} reason={}",
            record.code,
            path.display(),
            record.message
        );
    }
    if state.1.len() >= MAX_REFUSAL_LOG {
        state.1.pop_front();
    }
    state.1.push_back(record);
}

/// Refusals recorded since start, oldest first (bounded).
pub fn recent_refusals() -> Vec<WorkspacePromptRefusalRecord> {
    refusal_state()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .1
        .iter()
        .cloned()
        .collect()
}

/// The workspace document pinned for `pin_key`, pinning it on first use.
/// Whatever the first serve decides (a document, a refusal, no root, or an
/// unknown root) is pinned: later calls return the same document or the same
/// absence without reading the file again, whatever the file or the index now
/// say.
pub fn pinned_document(
    pin_key: &str,
    lookup: WorkspaceRootLookup,
) -> Option<Arc<WorkspaceDocument>> {
    if let Some(pinned) = pin_table()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .pins
        .get(pin_key)
    {
        return pinned.clone();
    }
    let root = match lookup {
        // Without an authority answer the session runs without the section,
        // and that absence is pinned like any other first-serve outcome: a
        // section appearing on a later turn would change the session's prompt
        // prefix mid-session.
        WorkspaceRootLookup::Unknown => None,
        WorkspaceRootLookup::Known(root) => root,
    };
    let document = root.and_then(|root| match load_workspace_document(&root) {
        Ok(document) => document.map(Arc::new),
        Err(refusal) => {
            log_refusal(&root, &refusal);
            None
        }
    });
    let mut table = pin_table()
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    // A concurrent first serve may have pinned meanwhile; the earlier pin wins.
    if let Some(pinned) = table.pins.get(pin_key) {
        return pinned.clone();
    }
    if let Some(document) = &document {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] workspace prompt pinned: key={pin_key} path={} digest={}",
            workspace_prompt_path(&document.root).display(),
            document.digest
        );
    }
    if table.order.len() >= MAX_PINS {
        if let Some(oldest) = table.order.pop_front() {
            table.pins.remove(&oldest);
        }
    }
    table.order.push_back(pin_key.to_string());
    table.pins.insert(pin_key.to_string(), document.clone());
    document
}

/// Append the workspace section to a `persona.material` response when the
/// document addresses `audience`. The material hash is re-derived over the
/// persona material hash and the workspace digest, so hosts that key caches or
/// assembly records by material hash see the workspace version too. Returns
/// the digest of the appended document, `None` when nothing was appended.
pub fn apply_to_response(
    response: &mut Value,
    audience: Option<WorkspaceAudience>,
    document: Option<&WorkspaceDocument>,
) -> Option<String> {
    let document = document?;
    let audience = audience?;
    if !document.addresses(audience) {
        return None;
    }
    let object = response.as_object_mut()?;
    if object.contains_key("error") {
        return None;
    }
    let bytes = object.get("bytes_utf8")?.as_str()?.to_string();
    let material_hash = object.get("material_hash")?.as_str()?.to_string();
    object.insert(
        "bytes_utf8".to_string(),
        json!(format!("{bytes}{}", document.section())),
    );
    object.insert(
        "material_hash".to_string(),
        json!(super::revision::sha256_hex_bytes(
            format!("{material_hash}\nworkspace:{}", document.digest).as_bytes()
        )),
    );
    Some(document.digest.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<WorkspaceDocument, WorkspacePromptRefusal> {
        parse_workspace_document(Path::new("/ws"), text.as_bytes())
    }

    #[test]
    fn a_failed_root_enumeration_is_retried_within_seconds_not_after_the_ttl() {
        let claimed = Instant::now();
        assert!(
            refresh_due(None, false, claimed),
            "the first refresh is always due"
        );
        assert!(!refresh_due(
            Some(claimed),
            false,
            claimed + Duration::from_millis(1_999)
        ));
        assert!(refresh_due(
            Some(claimed),
            false,
            claimed + FAILED_REFRESH_RETRY
        ));
        assert!(!refresh_due(
            Some(claimed),
            true,
            claimed + FAILED_REFRESH_RETRY
        ));
        assert!(refresh_due(
            Some(claimed),
            true,
            claimed + WORKSPACE_ROOT_INDEX_TTL
        ));
    }

    #[test]
    fn current_document_reuses_parsed_files_and_refreshes_without_a_pin() {
        let root = prefrontal_test_support::ScratchDir::new("workspace-current-document");
        let path = workspace_prompt_path(root.path());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let lookup = || WorkspaceRootLookup::Known(Some(root.path().to_owned()));
        assert!(current_document(lookup()).is_none());
        std::fs::write(&path, "---\naudience: [head]\n---\nFirst rule.\n").unwrap();
        let first = current_document(lookup()).unwrap();
        let shared = current_document(lookup()).unwrap();
        assert!(Arc::ptr_eq(&first, &shared));
        std::fs::write(&path, "---\naudience: [head]\n---\nA changed rule.\n").unwrap();
        let changed = current_document(lookup()).unwrap();
        assert_eq!(changed.body, "A changed rule.");
        assert_ne!(first.digest, changed.digest);
        std::fs::write(&path, "No front matter.").unwrap();
        assert!(current_document(lookup()).is_none());
        std::fs::write(&path, "---\naudience: [head]\n---\nRecovered rule.\n").unwrap();
        assert_eq!(current_document(lookup()).unwrap().body, "Recovered rule.");
        std::fs::remove_file(&path).unwrap();
        assert!(current_document(lookup()).is_none());
        assert!(current_document(WorkspaceRootLookup::Unknown).is_none());
        assert!(current_document(WorkspaceRootLookup::Known(None)).is_none());
    }

    #[test]
    fn front_matter_accepts_flow_and_block_audience_lists() {
        let flow = parse("---\naudience: [head, mason]\n---\n\n# Body\n").unwrap();
        assert_eq!(
            flow.audience,
            BTreeSet::from([WorkspaceAudience::Head, WorkspaceAudience::Mason])
        );
        assert_eq!(flow.body, "# Body");
        let block = parse("---\naudience:\n  - sidekick\n  - \"oneshot\"\n---\nBody\n").unwrap();
        assert_eq!(
            block.audience,
            BTreeSet::from([WorkspaceAudience::Sidekick, WorkspaceAudience::Oneshot])
        );
    }

    #[test]
    fn front_matter_refusals_are_named() {
        let cases = [
            (
                "# No front matter\n",
                "workspace_prompt_missing_front_matter",
            ),
            (
                "---\naudience: [head]\n",
                "workspace_prompt_unterminated_front_matter",
            ),
            (
                "---\naudience: [head, reviewer]\n---\n",
                "workspace_prompt_unknown_audience",
            ),
            (
                "---\naudiences: [head]\n---\n",
                "workspace_prompt_unknown_key",
            ),
            (
                "---\ntitle: x\naudience: [head]\n---\n",
                "workspace_prompt_unknown_key",
            ),
            ("---\n---\nbody\n", "workspace_prompt_missing_audience"),
            (
                "---\naudience: []\n---\n",
                "workspace_prompt_empty_audience",
            ),
        ];
        for (text, code) in cases {
            assert_eq!(parse(text).unwrap_err().code(), code, "{text:?}");
        }
        let oversized = format!(
            "---\naudience: [head]\n---\n{}",
            "x".repeat(WORKSPACE_PROMPT_MAX_BYTES as usize)
        );
        assert_eq!(
            parse(&oversized).unwrap_err().code(),
            "workspace_prompt_too_large"
        );
    }

    #[test]
    fn served_targets_map_onto_the_closed_audience_set() {
        let role = |role: &str| {
            WorkspaceAudience::for_target(&PersonaTarget::Role {
                role: role.to_string(),
            })
        };
        assert_eq!(role("mason"), Some(WorkspaceAudience::Mason));
        assert_eq!(role("sidekick.gather"), Some(WorkspaceAudience::Sidekick));
        assert_eq!(
            role("sidekick.classifier"),
            Some(WorkspaceAudience::Sidekick)
        );
        assert_eq!(role("athena.synthesizer"), Some(WorkspaceAudience::Athena));
        assert_eq!(role("spec.member"), Some(WorkspaceAudience::Spec));
        assert_eq!(role("wake.author"), Some(WorkspaceAudience::Oneshot));
        assert_eq!(role("unheard.of"), None);
        assert_eq!(
            WorkspaceAudience::for_target(&PersonaTarget::UnregisteredAgent {
                role: "alfonso".to_string()
            }),
            Some(WorkspaceAudience::Head)
        );
        // Every inventory role lands in the closed set.
        for row in super::super::role::inventory::rows() {
            assert!(
                WorkspaceAudience::for_role(row.role_id).is_some(),
                "role `{}` has no workspace audience",
                row.role_id
            );
        }
    }
}
