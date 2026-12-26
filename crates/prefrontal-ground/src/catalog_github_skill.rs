//! Skills in the shared skills folder: commit-pinned Agent Skills, fetched as the
//! archive GitHub serves for the commit, and the placement they share with skill
//! packages. No program is started, so a computer without Git can install them.

mod archive;
mod package;
#[cfg(test)]
mod package_tests;
pub mod placement;
#[cfg(test)]
mod tests;
mod verify;

pub use package::Wanted;
pub use package::{Marker, PackageMarker};
pub(crate) use placement::STAGED_PREFIX;

use crate::catalog_blob::{digest, valid_digest};
use crate::catalog_generation::CatalogRefusal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const MARKER: &str = ".prefrontal-github-skill.json";
const CONFLICT: &str = "skill_placement_conflict";
/// The shared skills folder itself can't take a skill.
const FOLDER_UNUSABLE: &str = "skill_folder_unusable";
/// A skill package has the folder a GitHub skill would take.
pub const REPLACED: &str = "skill_placement_replaced";
const CARD_BYTES: usize = 6 * 1024;
/// How long the placement pass waits before it fetches a failed source again,
/// doubling per failure up to [`FAILED_CHECK_RETRY_MAX`]. The longest wait is short because a
/// person who has just fixed the cause expects the skill to arrive by itself.
const FAILED_CHECK_RETRY: Duration = Duration::from_secs(60);
const FAILED_CHECK_RETRY_MAX: Duration = Duration::from_secs(5 * 60);
/// How long a check or a prefetch repeats the last failure instead of fetching
/// again. An installer that asks every few seconds must not flood GitHub while
/// this computer can't reach it; a person who has fixed the cause barely
/// notices the wait.
const FAILED_REQUEST_RETRY: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Entry {
    name: String,
    commit: String,
    content_sha256: String,
}

impl Entry {
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn commit(&self) -> &str {
        &self.commit
    }
    pub fn content_sha256(&self) -> &str {
        &self.content_sha256
    }
    pub fn repository(&self) -> &str {
        split_name(&self.name).expect("validated GitHub name").0
    }
    pub fn skill(&self) -> &str {
        split_name(&self.name).expect("validated GitHub name").1
    }
}

pub fn split_name(name: &str) -> Option<(&str, &str)> {
    let (repository, skill) = name.strip_prefix("github:")?.split_once('#')?;
    let (owner, repo) = repository.split_once('/')?;
    let alnum = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    let hyphens = |value: &str, max| {
        value.len() <= max
            && value.bytes().next().is_some_and(alnum)
            && value.bytes().last().is_some_and(alnum)
            && value.bytes().all(|byte| alnum(byte) || byte == b'-')
    };
    (hyphens(owner, 39)
        && !owner.contains("--")
        && (1..=100).contains(&repo.len())
        && !matches!(repo, "." | "..")
        && repo
            .bytes()
            .all(|byte| alnum(byte) || matches!(byte, b'.' | b'_' | b'-'))
        && hyphens(skill, 64))
    .then_some((repository, skill))
}

pub fn valid_commit(commit: &str) -> bool {
    commit.len() == 40
        && commit
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn entry_from_parts(name: &str, commit: &str, hash: &str) -> Option<Entry> {
    split_name(name)?;
    (valid_commit(commit) && valid_digest(hash)).then(|| Entry {
        name: name.into(),
        commit: commit.into(),
        content_sha256: hash.into(),
    })
}

#[derive(Default, Deserialize)]
pub struct WireSource {
    pub source: Option<String>,
    repository: Option<String>,
    skill: Option<String>,
    content_sha256: Option<String>,
}

impl WireSource {
    pub fn entry(self, name: &str, version: &str) -> Result<Option<Entry>, &'static str> {
        match self.source.as_deref() {
            None if !name.starts_with("github:")
                && self.repository.is_none()
                && self.skill.is_none()
                && self.content_sha256.is_none() =>
            {
                Ok(None)
            }
            Some("github") => {
                let entry = self
                    .content_sha256
                    .as_deref()
                    .and_then(|hash| entry_from_parts(name, version, hash));
                entry
                    .filter(|entry| {
                        self.repository.as_deref() == Some(entry.repository())
                            && self.skill.as_deref() == Some(entry.skill())
                    })
                    .map(Some)
                    .ok_or("a GitHub skill pin's repository, skill, commit or content hash doesn't match its name")
            }
            _ => Err("a skill pin mixes GitHub pin members with a catalog name, or names an unknown source"),
        }
    }
}

/// Why a skill's files couldn't be fetched, as `detail.reason` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unavailable {
    /// GitHub has no such public repository or commit, or no such skill in it.
    NotFound,
    /// No connection, a TLS failure or a time-out.
    Unreachable,
    /// GitHub answered, but not with a usable archive of this commit.
    Busy,
    /// This computer failed, for example because its disk is full.
    Local,
}

impl Unavailable {
    fn reason(self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::Unreachable => "unreachable",
            Self::Busy => "busy",
            Self::Local => "local",
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::NotFound => "GitHub has no public repository with this skill at that commit, so nothing was placed. Prefrontal tries again within a few minutes.",
            Self::Unreachable => "This computer couldn't reach GitHub to fetch this skill. Check its internet connection. Prefrontal tries again within a few minutes.",
            Self::Busy => "GitHub didn't deliver this skill right now. Prefrontal tries again within a few minutes.",
            Self::Local => "This computer couldn't save this skill. Check the free disk space. Prefrontal tries again within a few minutes.",
        }
    }

    /// For a check or a prefetch. Nothing repeats those, so the text doesn't say
    /// that Prefrontal tries again.
    fn message_on_request(self) -> &'static str {
        match self {
            Self::NotFound => "GitHub has no public repository with this skill at that commit, so nothing was placed.",
            Self::Unreachable => "This computer couldn't reach GitHub to fetch this skill. Check its internet connection, then try again.",
            Self::Busy => "GitHub didn't deliver this skill right now. Try again in a few minutes.",
            Self::Local => "This computer couldn't save this skill. Check the free disk space, then try again.",
        }
    }

    fn refusal(self, entry: &Entry) -> CatalogRefusal {
        let mut refusal = refusal(entry, "skill_source_unavailable");
        refusal.message = self.message().into();
        refusal.detail["reason"] = json!(self.reason());
        refusal
    }

    pub fn refusal_on_request(self, entry: &Entry) -> CatalogRefusal {
        let mut refusal = self.refusal(entry);
        refusal.message = self.message_on_request().into();
        refusal
    }
}

/// The strings are for the log. The person reads the refusal's message instead.
#[derive(Debug, Clone)]
pub enum SourceError {
    Unavailable(Unavailable, String),
    Unsupported(&'static str),
}

impl std::fmt::Display for SourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(_, cause) => f.write_str(cause),
            Self::Unsupported(cause) => f.write_str(cause),
        }
    }
}

impl std::error::Error for SourceError {}

impl SourceError {
    fn because(reason: Unavailable, error: &dyn std::error::Error) -> Self {
        let mut cause = error.to_string();
        let mut source = error.source();
        while let Some(error) = source {
            cause.push_str(&format!(": {error}"));
            source = error.source();
        }
        Self::Unavailable(reason, cause)
    }

    fn refusal(&self, entry: &Entry) -> CatalogRefusal {
        match self {
            Self::Unavailable(reason, _) => reason.refusal(entry),
            Self::Unsupported(_) => refusal(entry, "skill_source_unsupported"),
        }
    }

    /// Logs the cause, which the refusal leaves out, and returns the refusal.
    fn into_refusal(self, entry: &Entry) -> CatalogRefusal {
        let reason = match &self {
            Self::Unavailable(reason, _) => reason.reason(),
            Self::Unsupported(_) => "unsupported",
        };
        tracing::warn!(skill = entry.name(), commit = entry.commit(), reason, error = %self, "a GitHub skill couldn't be fetched");
        self.refusal(entry)
    }
}

#[derive(Debug)]
pub struct File {
    pub path: String,
    pub mode: String,
    pub bytes: Vec<u8>,
}

fn supported(path: &str, mode: &str) -> Result<(), SourceError> {
    if !matches!(mode, "100644" | "100755")
        || path.bytes().any(|byte| byte.is_ascii_control())
        || path.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Err(SourceError::Unsupported(
            "the skill's folder holds a path or a file mode that isn't supported",
        ));
    }
    Ok(())
}

pub fn content_listing(files: &[File]) -> Result<String, SourceError> {
    use std::fmt::Write;
    let mut files: Vec<_> = files.iter().collect();
    files.sort_unstable_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));
    let mut listing = String::new();
    for file in files {
        supported(&file.path, &file.mode)?;
        writeln!(
            listing,
            "{} {} {}",
            file.mode,
            digest(&file.bytes),
            file.path
        )
        .expect("write to String");
    }
    Ok(listing)
}

fn content_hash(files: &[File]) -> Result<String, SourceError> {
    Ok(digest(content_listing(files)?.as_bytes()))
}

#[derive(Debug)]
pub struct Bundle {
    pub folder: String,
    files: Vec<File>,
}

impl Bundle {
    fn skill_text(&self) -> &[u8] {
        &self
            .files
            .iter()
            .find(|file| file.path == "SKILL.md")
            .expect("bundle has SKILL.md")
            .bytes
    }
}

#[derive(Clone)]
pub struct Sources {
    data: PathBuf,
    home: Option<PathBuf>,
    failed: Arc<FailedChecks>,
    archives: archive::Archives,
    /// `None` when each skill downloads its archive for itself.
    last_download: Option<archive::LastDownload>,
}

/// Source checks that failed, shared by every [`Sources`] made from one blob
/// cache. The install target is read every few seconds to minutes, so an
/// unreachable or unusable repository must not be fetched again on each read.
/// A check or a prefetch waits only [`FAILED_REQUEST_RETRY`]: a person who tries
/// again has usually fixed the cause.
#[derive(Default)]
pub(crate) struct FailedChecks {
    entries: Mutex<BTreeMap<Entry, FailedCheck>>,
    #[cfg(any(test, feature = "test-support"))]
    fetches: std::sync::atomic::AtomicUsize,
    /// How far a test has moved the clock forward.
    #[cfg(any(test, feature = "test-support"))]
    ahead: Mutex<Duration>,
}

struct FailedCheck {
    failures: u32,
    failed_at: Instant,
    retry_at: Instant,
    refusal: CatalogRefusal,
}

impl FailedChecks {
    fn now(&self) -> Instant {
        #[cfg(any(test, feature = "test-support"))]
        return Instant::now() + *self.ahead.lock().unwrap();
        #[cfg(not(any(test, feature = "test-support")))]
        Instant::now()
    }

    fn waiting(&self, entry: &Entry) -> Option<CatalogRefusal> {
        let entries = self.entries.lock().unwrap();
        let failed = entries.get(entry)?;
        (self.now() < failed.retry_at).then(|| failed.refusal.clone())
    }

    fn just_failed(&self, entry: &Entry) -> Option<CatalogRefusal> {
        let entries = self.entries.lock().unwrap();
        let failed = entries.get(entry)?;
        (self.now() < failed.failed_at + FAILED_REQUEST_RETRY).then(|| failed.refusal.clone())
    }

    fn record(&self, entry: &Entry, refusal: Option<&CatalogRefusal>) {
        let mut entries = self.entries.lock().unwrap();
        let Some(refusal) = refusal else {
            entries.remove(entry);
            return;
        };
        let failures = entries
            .get(entry)
            .map_or(0, |failed| failed.failures)
            .saturating_add(1);
        let delay = FAILED_CHECK_RETRY
            .saturating_mul(1 << (failures - 1).min(6))
            .min(FAILED_CHECK_RETRY_MAX);
        let failed_at = self.now();
        entries.insert(
            entry.clone(),
            FailedCheck {
                failures,
                failed_at,
                retry_at: failed_at + delay,
                refusal: refusal.clone(),
            },
        );
    }
}

impl Sources {
    pub(crate) fn new(data: PathBuf, failed: Arc<FailedChecks>) -> Self {
        Self {
            data,
            home: placement_home(),
            failed,
            archives: archive::Archives::default(),
            last_download: None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn test(data: PathBuf, home: PathBuf, server: &str) -> Self {
        Self {
            data,
            home: Some(home),
            failed: Arc::default(),
            archives: archive::Archives::at(server),
            last_download: None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fetches(&self) -> usize {
        self.failed
            .fetches
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Lets a test end the waits before a failed source is fetched again.
    #[cfg(any(test, feature = "test-support"))]
    pub fn move_clock_forward(&self, by: Duration) {
        *self.failed.ahead.lock().unwrap() += by;
    }

    pub fn cache_path(&self, entry: &Entry) -> PathBuf {
        self.data.join("content").join(entry.content_sha256())
    }

    pub fn checked(&self, entry: &Entry) -> Result<Bundle, CatalogRefusal> {
        if let Some(bundle) = self.cached(entry) {
            return Ok(bundle);
        }
        let checked = self.fetched(entry);
        self.failed.record(entry, checked.as_ref().err());
        checked
    }

    /// For the placement pass, which repeats by itself: a source that failed
    /// isn't fetched again before its wait is over.
    fn checked_in_pass(&self, entry: &Entry) -> Result<Bundle, CatalogRefusal> {
        match self.failed.waiting(entry) {
            Some(refusal) => self.cached(entry).ok_or(refusal),
            None => self.checked(entry),
        }
    }

    /// For a check or a prefetch, which a person started.
    fn checked_on_request(&self, entry: &Entry) -> Result<Bundle, CatalogRefusal> {
        use Unavailable::{Busy, Local, NotFound, Unreachable};
        let checked = match self.failed.just_failed(entry) {
            Some(refusal) => self.cached(entry).ok_or(refusal),
            None => self.checked(entry),
        };
        checked.map_err(|refusal| {
            [NotFound, Unreachable, Busy, Local]
                .into_iter()
                .find(|cause| refusal.detail["reason"] == cause.reason())
                .map_or(refusal, |cause| cause.refusal_on_request(entry))
        })
    }

    /// Downloads the skill, so this blocks for up to a minute. Async callers run
    /// it through `spawn_blocking`; on an async worker thread the download panics.
    fn fetched(&self, entry: &Entry) -> Result<Bundle, CatalogRefusal> {
        #[cfg(any(test, feature = "test-support"))]
        self.failed
            .fetches
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let bundle = self
            .bundle(entry)
            .map_err(|error| error.into_refusal(entry))?;
        let actual = content_hash(&bundle.files).map_err(|error| error.into_refusal(entry))?;
        if actual != entry.content_sha256() {
            let mut error = refusal(entry, "source_hash_mismatch");
            error.detail["expected"] = json!(entry.content_sha256());
            error.detail["actual"] = json!(actual);
            return Err(error);
        }
        if bundle
            .files
            .iter()
            .any(|file| !placement::placeable(&file.path))
        {
            return Err(refusal(entry, "skill_source_unsupported"));
        }
        self.save(entry, &bundle).map_err(|error| {
            SourceError::because(Unavailable::Local, &error).into_refusal(entry)
        })?;
        Ok(bundle)
    }

    pub fn skill_text(&self, entry: &Entry) -> Result<String, CatalogRefusal> {
        self.checked(entry)
            .map(|bundle| String::from_utf8_lossy(bundle.skill_text()).into_owned())
    }

    pub fn verify(&self, entry: &Entry) -> Result<(), CatalogRefusal> {
        self.checked_on_request(entry).map(|_| ())
    }

    pub fn card(&self, entry: &Entry, previous: Option<&Entry>) -> Result<String, CatalogRefusal> {
        let bundle = self.checked_on_request(entry)?;
        let folder = if bundle.folder.is_empty() {
            "/".to_owned()
        } else {
            format!("{}/", bundle.folder)
        };
        let text = bound(&String::from_utf8_lossy(bundle.skill_text()), CARD_BYTES);
        let mut section = format!(
            "Skill from GitHub\nRepository: {}\nFolder: {folder}\nCommit: {}\nSKILL.md:\n{text}",
            entry.repository(),
            entry.commit()
        );
        if let Some(previous) = previous.filter(|old| old.commit() != entry.commit()) {
            let old = self.checked_on_request(previous)?;
            let old_files: BTreeMap<_, _> = old
                .files
                .iter()
                .map(|file| (&file.path, (&file.mode, &file.bytes)))
                .collect();
            let new_files: BTreeMap<_, _> = bundle
                .files
                .iter()
                .map(|file| (&file.path, (&file.mode, &file.bytes)))
                .collect();
            let paths: BTreeSet<_> = old_files.keys().chain(new_files.keys()).copied().collect();
            let changed = paths
                .into_iter()
                .filter(|path| old_files.get(path) != new_files.get(path))
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join("\n");
            let patch = text_diff(old.skill_text(), bundle.skill_text());
            section.push_str(&format!(
                "\nFiles changed since the installed commit:\n{}\nChanges to SKILL.md:\n{}",
                bound(&changed, CARD_BYTES),
                bound(&patch, CARD_BYTES)
            ));
        }
        Ok(section)
    }

    pub fn hash_report(&self, entry: &Entry) -> Option<HashReport> {
        let content_sha256 = match self.checked_on_request(entry) {
            Ok(_) => entry.content_sha256().into(),
            Err(error) => {
                notice(&error);
                error.detail["actual"].as_str()?.into()
            }
        };
        Some(HashReport {
            name: entry.name().into(),
            content_sha256,
        })
    }
}

fn placement_home() -> Option<PathBuf> {
    let home = crate::user_home().filter(|home| !home.as_os_str().is_empty())?;
    // Many tests install a skill package without setting a home of their own.
    // None of them may write to the skills folder of whoever runs them.
    #[cfg(any(test, feature = "test-support"))]
    {
        let real = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_owned());
        if !real(&home).starts_with(real(&prefrontal_test_support::shared_scratch_root())) {
            return None;
        }
    }
    Some(home)
}

fn text_diff(old: &[u8], new: &[u8]) -> String {
    let (old, new) = (String::from_utf8_lossy(old), String::from_utf8_lossy(new));
    // Only `\n` ends a line here. The crate's own splitting also ends one at a
    // lone carriage return, which would join two lines of the patch.
    let old: Vec<_> = old.split_inclusive('\n').collect();
    let new: Vec<_> = new.split_inclusive('\n').collect();
    similar::TextDiff::configure()
        .newline_terminated(true)
        // Comparing two huge files can take very long. After this time the patch
        // is still correct, only longer than it has to be.
        .timeout(Duration::from_secs(5))
        .diff_slices(&old, &new)
        .unified_diff()
        .context_radius(3)
        .header("a/old/SKILL.md", "b/new/SKILL.md")
        .to_string()
}

fn bound(value: &str, limit: usize) -> String {
    if value.len() <= limit {
        value.into()
    } else {
        format!(
            "{}\n[cut here: the full text is longer]",
            &value[..value.floor_char_boundary(limit)]
        )
    }
}

pub fn refusal(entry: &Entry, code: &str) -> CatalogRefusal {
    CatalogRefusal {
        code: code.into(),
        message: refusal_message(code).into(),
        detail: json!({"name": entry.name(), "version": entry.commit()}),
    }
}

fn refusal_message(code: &str) -> &'static str {
    match code {
        "source_hash_mismatch" => "This skill's files at that commit don't match the content hash the install set recorded, so nothing was placed.",
        "skill_source_unsupported" => "This skill's folder holds a symlink, a submodule or a path with a control character, which a GitHub skill can't contain, so nothing was placed.",
        CONFLICT => "A folder with this skill's name already exists in ~/.agents/skills and prefrontal didn't place it, so it was left alone and this skill wasn't placed.",
        REPLACED => "A skill package from the Catalog has this skill's folder in ~/.agents/skills, so the copy from GitHub isn't placed while that package is installed.",
        _ => "Prefrontal couldn't prepare this GitHub skill.",
    }
}

/// `reason` completes a sentence about the shared skills folder.
fn folder_unusable(mut refusal: CatalogRefusal, reason: &str) -> CatalogRefusal {
    refusal.message = format!(
        "Skills can't be placed in ~/.agents/skills: {reason}. Check that it is a folder this account can write to."
    );
    // The log line of a refusal holds its detail, not its message.
    refusal.detail["error"] = json!(reason);
    refusal
}

/// The folder in the way is one Prefrontal placed, but someone changed its files.
fn folder_changed(mut refusal: CatalogRefusal) -> CatalogRefusal {
    refusal.message = "Files in this skill's folder in ~/.agents/skills were changed after it was installed, so the folder stays as it is. Fonsos use the installed version all the same. To give it to your other programs, too, move the folder somewhere else.".into();
    refusal.detail["reason"] = json!("folder_changed");
    refusal
}

/// The folders that couldn't be given their place back, or were changed while the
/// skill was being placed. The person finds their files there.
fn folders_kept(mut refusal: CatalogRefusal, kept: &[PathBuf]) -> CatalogRefusal {
    if !kept.is_empty() {
        let paths: Vec<_> = kept.iter().map(|path| path.display().to_string()).collect();
        refusal.message = format!(
            "{} The changed files are kept in {}.",
            refusal.message,
            paths.join(", ")
        );
        refusal.detail["kept"] = json!(paths);
    }
    refusal
}

pub fn notice(error: &CatalogRefusal) {
    if error.code == REPLACED {
        tracing::info!(detail = %error.detail, "a skill package took the folder of a GitHub skill");
        return;
    }
    tracing::warn!(code = %error.code, detail = %error.detail, "skill from the install set was not placed");
}

#[derive(Serialize)]
pub struct HashReport {
    pub name: String,
    pub content_sha256: String,
}

pub fn prefetch_reply(reports: Vec<HashReport>, has_entries: bool) -> Value {
    let mut reply = json!({"ready": true});
    if has_entries {
        reply["github_skills"] = json!(reports);
    }
    reply
}

/// Where a placed folder's skill comes from, for the reader of the skill.
pub fn marker_source(root: &Path, skill: &str) -> Option<String> {
    let marker = placement::read_marker(root)?;
    (marker.folder() == skill).then(|| match &marker {
        Marker::Github(entry) => format!(
            "github.com/{} at {}",
            entry.repository(),
            &entry.commit()[..7]
        ),
        Marker::Package(package) => format!("{} {}", package.package(), package.version()),
    })
}

/// The folder name of a skill named by GitHub reference or package name.
pub(crate) fn placed_folder(id: &str) -> Option<&str> {
    split_name(id)
        .map(|(_, folder)| folder)
        .or_else(|| crate::catalog_skill::folder_name(id))
}

pub(crate) fn matches_marker(root: &Path, id: &str) -> bool {
    placement::read_marker(root).is_some_and(|marker| marker.name() == id)
}

/// The package a folder says it was placed from, even if its files have changed.
pub fn package_marker(root: &Path) -> Option<PackageMarker> {
    let Marker::Package(package) = placement::read_marker(root)? else {
        return None;
    };
    (root.file_name()?.to_str()? == crate::catalog_skill::folder_name(package.package())?)
        .then_some(package)
}

#[cfg(any(test, feature = "test-support"))]
#[path = "catalog_github_skill/tests/server_tests.rs"]
pub mod server;
#[cfg(any(test, feature = "test-support"))]
#[path = "catalog_github_skill/test_computer_tests.rs"]
pub mod test_computer;
