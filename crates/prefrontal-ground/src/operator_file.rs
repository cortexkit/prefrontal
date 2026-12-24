//! Operator file reads live in core because a paired phone or desktop app reads
//! as the user, not as an agent tool. There is deliberately no project-root fence
//! or tool provider (including AFT) involved; transport admission and the secret
//! denylist are the boundaries for these bounded, read-only filesystem operations.

use crate::op_error::ManagerOpError;
#[cfg(windows)]
use crate::worktree::platform::windows_file_stamp;
use crate::worktree::platform::FileIdentity;
use base64::Engine;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::UNIX_EPOCH,
};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

pub const OP_STATUS: &str = "operator.file_status";
pub const OP_READ: &str = "operator.file_read";
pub const OP_READ_RANGE: &str = "operator.file_read_range";
pub const OP_DIR_LIST: &str = "operator.dir_list";
pub const OPERATIONS: [(&str, ManagementOperationKind); 4] = [
    (OP_STATUS, ManagementOperationKind::Query),
    (OP_READ, ManagementOperationKind::Query),
    (OP_READ_RANGE, ManagementOperationKind::Query),
    (OP_DIR_LIST, ManagementOperationKind::Query),
];
const MAX_DIR_ENTRIES: u64 = 500;
const PAGE_BYTES: u64 = 32 * 1024;
const FILE_BYTES: u64 = 64 * 1024 * 1024;
pub const RANGE_MAX_BYTES: u64 = 1024 * 1024;
const DIGEST_CACHE_ENTRIES: usize = 64;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct DigestKey {
    resolved_path: PathBuf,
    dev: u64,
    ino: u64,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
}
prefrontal_core::held_bytes!(DigestKey { resolved_path });

impl DigestKey {
    fn new(path: &Path, metadata: &fs::Metadata) -> Option<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Some(Self {
                resolved_path: path.into(),
                dev: metadata.dev(),
                ino: metadata.ino(),
                size: metadata.len(),
                mtime: (metadata.mtime(), metadata.mtime_nsec()),
                ctime: (metadata.ctime(), metadata.ctime_nsec()),
            })
        }
        #[cfg(not(unix))]
        {
            // Without Unix inode and change-time identity, retain the uncached
            // read rather than risk accepting a stale digest after an edit.
            let _ = (path, metadata);
            None
        }
    }
}

#[derive(Default)]
struct DigestCache {
    entries: HashMap<DigestKey, (String, u64)>,
    clock: u64,
}
prefrontal_core::held_bytes!(entries(entries) DigestCache { entries });

impl DigestCache {
    fn get(&mut self, key: &DigestKey) -> Option<String> {
        let (digest, touched) = self.entries.get_mut(key)?;
        self.clock += 1;
        *touched = self.clock;
        Some(digest.clone())
    }

    fn insert(&mut self, key: DigestKey, digest: String) {
        // Only one generation of a path is useful; ctime prevents an edit that
        // restores size and mtime from reusing the previous generation's hash.
        self.entries
            .retain(|old, _| old.resolved_path != key.resolved_path);
        if self.entries.len() >= DIGEST_CACHE_ENTRIES {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (_, age))| age)
                .unwrap()
                .0
                .clone();
            self.entries.remove(&oldest);
        }
        self.clock += 1;
        self.entries.insert(key, (digest, self.clock));
    }
}

// The lock covers only this small LRU map, never filesystem access or hashing.
static DIGEST_CACHE: OnceLock<Mutex<DigestCache>> = OnceLock::new();

fn digest_cache() -> &'static Mutex<DigestCache> {
    prefrontal_core::held_memory::once("operator_file.digests", &DIGEST_CACHE)
}

#[cfg(test)]
thread_local! {
    static HASH_RUNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Clone, Copy)]
enum Protects {
    Directory,
    File,
    FilenamePrefix,
}
use Protects::{Directory, File as SingleFile, FilenamePrefix};

// Defence in depth, not a privacy fence: the caller is authenticated as the
// operator, but opening a chat link must not export key material. Logs and store
// copies elsewhere in a CortexKit folder remain readable.

/// Refused inside every CortexKit folder. Which of the data, settings and state
/// folders holds an entry differs by system and age of the installation, so the
/// whole list applies to each of them.
const CORTEXKIT_RULES: &[(Protects, &str)] = &[
    (Directory, "secrets"),                             // service credentials
    (Directory, "secrets-staging"),                     // pending credentials
    (Directory, "engram-secrets"),                      // memory-service secrets
    (Directory, "claustrum"),                           // credential vault data
    (Directory, "signing"),                             // signing keys
    (Directory, "run"),                                 // daemon connection and launch nonces
    (Directory, "fed-peers"),                           // paired peer credentials
    (SingleFile, "fed-device-key.json"),                // device private key
    (SingleFile, "callosum/device-key.json"), // the same key in Connected Devices' own folder
    (SingleFile, "callosum/fed-profile.imported.json"), // profile kept after its import
    (SingleFile, "fed-device-token.json"),    // device bearer token
    (FilenamePrefix, "fed-profile.json"),     // profile and backups
];

/// Refused inside the user's home folder.
const HOME_RULES: &[(Protects, &str)] = &[
    (Directory, ".ssh"),              // SSH keys and configuration
    (Directory, ".gnupg"),            // GnuPG keyrings
    (Directory, "Library/Keychains"), // macOS keychains
];

/// Provider authentication, inside every folder that programs keep data in.
const OPENCODE_AUTH: &str = "opencode/auth.json";

/// Refused inside the local and roaming application-data folders of Windows.
#[cfg(windows)]
const APP_DATA_RULES: &[(Protects, &str)] = &[
    (Directory, "gnupg"),                 // GnuPG keyrings
    (Directory, "Microsoft/Credentials"), // Credential Manager
    (Directory, "Microsoft/Protect"),     // keys that encrypt the credentials
    (Directory, "Microsoft/Vault"),       // web credentials
];

/// Extensions of private key files, refused wherever the file is.
const KEY_EXTENSIONS: &[&str] = &["p8", "pem", "key"];

pub fn handles(method: &str) -> bool {
    matches!(method, OP_STATUS | OP_READ | OP_READ_RANGE | OP_DIR_LIST)
}

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .into_iter()
        .map(|(name, kind)| ManagementOperation {
            name: name.into(),
            kind,
            description: None,
        })
        .collect()
}

fn error(code: &'static str, message: impl Into<String>) -> ManagerOpError {
    ManagerOpError {
        code,
        message: message.into(),
    }
}

/// A raw range read failure, optionally carrying machine-readable detail on the
/// wire (`range_too_large` and `file_changed`). `ManagerOpError` has no detail
/// field, so the range entry point uses its own error type.
#[derive(Clone, Debug)]
pub struct FileRangeError {
    pub code: &'static str,
    pub message: String,
    pub detail: Option<Value>,
}

impl FileRangeError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: None,
        }
    }
}

impl From<ManagerOpError> for FileRangeError {
    fn from(e: ManagerOpError) -> Self {
        Self {
            code: e.code,
            message: e.message,
            detail: None,
        }
    }
}

const FILE_CHANGED_MESSAGE: &str =
    "The file has changed since you started reading it. Start again with operator.file_read.";

fn io_error(e: io::Error) -> ManagerOpError {
    match e.kind() {
        io::ErrorKind::NotFound => file_missing(),
        io::ErrorKind::NotADirectory => error("not_a_regular_file", "path is not a regular file"),
        _ => error("path_denied", "path cannot be accessed safely"),
    }
}

fn file_missing() -> ManagerOpError {
    error("file_missing", "file does not exist")
}

fn fields(params: &Value, allowed: &[&str]) -> Result<(), ManagerOpError> {
    let object = params
        .as_object()
        .ok_or_else(|| error("invalid_params", "expected an object"))?;
    for key in object.keys() {
        if !allowed.contains(&key.as_str())
            && !["harness", "session", "sessionId", "callerDirectory"].contains(&key.as_str())
        {
            return Err(error("invalid_params", format!("unknown field `{key}`")));
        }
    }
    Ok(())
}

pub fn dispatch(method: &str, params: Value, phone: bool) -> Result<Value, ManagerOpError> {
    if !phone {
        return Err(error(
            "caller_not_phone",
            "Only a paired phone or desktop app may read files on this computer.",
        ));
    }
    dispatch_at_home(method, params, &operator_home()?)
}

fn operator_home() -> Result<PathBuf, ManagerOpError> {
    crate::user_home()
        .filter(|p| p.is_absolute())
        .ok_or_else(|| error("path_denied", "operator home is unavailable"))
}

/// Serve `operator.file_read_range`: raw bytes of `[offset, offset + length)` cut
/// at EOF, verified against the whole-file `sha256` from `operator.file_read`.
pub fn dispatch_read_range(params: Value, phone: bool) -> Result<Vec<u8>, FileRangeError> {
    if !phone {
        return Err(FileRangeError::new(
            "caller_not_phone",
            "Only a paired phone or desktop app may read files on this computer.",
        ));
    }
    read_range_at_home(&params, &operator_home()?)
}

fn read_range_at_home(params: &Value, home: &Path) -> Result<Vec<u8>, FileRangeError> {
    fields(params, &["path", "offset", "length", "sha256"])?;
    let path = params
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| FileRangeError::new("path_denied", "path must be a UTF-8 string"))?;
    let offset = params
        .get("offset")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            FileRangeError::new("range_invalid", "offset must be a nonnegative integer")
        })?;
    let length = params
        .get("length")
        .and_then(Value::as_u64)
        .filter(|length| *length > 0)
        .ok_or_else(|| {
            FileRangeError::new(
                "range_invalid",
                "length must be an integer from 1 to 1048576",
            )
        })?;
    if length > RANGE_MAX_BYTES {
        return Err(FileRangeError {
            code: "range_too_large",
            message: "length exceeds the maximum raw-byte range".into(),
            detail: Some(json!({"maxLength": RANGE_MAX_BYTES})),
        });
    }
    let expected_sha256 = params
        .get("sha256")
        .and_then(Value::as_str)
        .ok_or_else(|| FileRangeError::new("invalid_params", "sha256 must be a string"))?;
    let page = read_page(
        Path::new(path),
        &Denylist::snapshot(home)?,
        offset,
        length,
        None,
        ConcurrentChange::FileChanged,
    )?;
    if page.sha256 != expected_sha256 {
        return Err(FileRangeError {
            code: "file_changed",
            message: FILE_CHANGED_MESSAGE.into(),
            detail: Some(json!({"size": page.size, "sha256": page.sha256})),
        });
    }
    if offset > page.size {
        return Err(FileRangeError::new(
            "range_invalid",
            "offset exceeds file size",
        ));
    }
    Ok(page.bytes)
}

fn dispatch_at_home(method: &str, params: Value, home: &Path) -> Result<Value, ManagerOpError> {
    match method {
        OP_STATUS => {
            fields(&params, &["paths"])?;
            let paths = params
                .get("paths")
                .and_then(Value::as_array)
                .filter(|paths| (1..=32).contains(&paths.len()))
                .ok_or_else(|| error("invalid_params", "paths must contain 1 to 32 entries"))?;
            let denylist = Denylist::snapshot(home)?;
            let entries = paths
                .iter()
                .map(|path| {
                    let mut entry = Map::new();
                    match path
                        .as_str()
                        .ok_or_else(|| error("path_denied", "path must be a UTF-8 string"))
                        .and_then(|p| status(Path::new(p), &denylist))
                    {
                        Ok(value) => entry.extend(value.as_object().unwrap().clone()),
                        Err(e) if e.code == "file_missing" => {
                            entry.insert("status".into(), json!("missing"));
                        }
                        Err(e) if e.code == "not_a_regular_file" => {
                            entry.insert("status".into(), json!("not_a_regular_file"));
                        }
                        Err(e) => {
                            entry.insert(
                                "error".into(),
                                json!({"code": e.code, "message": e.message}),
                            );
                        }
                    }
                    Value::Object(entry)
                })
                .collect::<Vec<_>>();
            Ok(json!({"entries": entries}))
        }
        OP_READ => {
            fields(
                &params,
                &["path", "offset", "maxBytes", "ifUnchangedSha256"],
            )?;
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| error("path_denied", "path must be a UTF-8 string"))?;
            let offset = range(&params, "offset", 0)?;
            let max_bytes = range(&params, "maxBytes", PAGE_BYTES)?.min(PAGE_BYTES);
            let unchanged = match params.get("ifUnchangedSha256") {
                None => None,
                Some(Value::String(value)) => Some(value.as_str()),
                _ => {
                    return Err(error(
                        "invalid_params",
                        "ifUnchangedSha256 must be a string",
                    ))
                }
            };
            read(
                Path::new(path),
                &Denylist::snapshot(home)?,
                offset,
                max_bytes,
                unchanged,
            )
        }
        OP_DIR_LIST => {
            fields(&params, &["path", "limit"])?;
            let path = params
                .get("path")
                .and_then(Value::as_str)
                .ok_or_else(|| error("path_denied", "path must be a UTF-8 string"))?;
            let limit = params.get("limit").map_or(Ok(MAX_DIR_ENTRIES), |limit| {
                limit
                    .as_u64()
                    .filter(|limit| (1..=MAX_DIR_ENTRIES).contains(limit))
                    .ok_or_else(|| {
                        error("invalid_params", "limit must be an integer from 1 to 500")
                    })
            })?;
            list_directory(Path::new(path), &Denylist::snapshot(home)?, limit as usize)
        }
        _ => Err(error("invalid_params", "unknown operator file operation")),
    }
}

fn range(params: &Value, name: &str, default: u64) -> Result<u64, ManagerOpError> {
    params.get(name).map_or(Ok(default), |v| {
        v.as_u64().ok_or_else(|| {
            error(
                "range_invalid",
                format!("{name} must be a nonnegative integer"),
            )
        })
    })
}

// Resolve existing ancestors even for missing leaves, so a dangling file link
// into a protected directory cannot reveal whether its target exists.
fn resolved_or_missing(path: &Path) -> Result<PathBuf, ManagerOpError> {
    resolve(path, 0)
}

fn resolve(path: &Path, hops: usize) -> Result<PathBuf, ManagerOpError> {
    if hops > 64 {
        return Err(error(
            "path_denied",
            "path has too many symlinks or components",
        ));
    }
    match fs::canonicalize(path) {
        Ok(path) => Ok(path),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let parent = path.parent().ok_or_else(|| io_error(e))?;
            if fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) {
                let target = fs::read_link(path).map_err(io_error)?;
                return resolve(&parent.join(target), hops + 1);
            }
            let mut resolved = resolve(parent, hops + 1)?;
            match path.file_name() {
                Some(name) => resolved.push(name),
                None => return Err(error("path_denied", "path cannot be resolved safely")),
            }
            Ok(resolved)
        }
        Err(e) => Err(io_error(e)),
    }
}

/// Add `path` as an absolute path, once. An unset or empty variable adds nothing.
fn add_folder(folders: &mut Vec<PathBuf>, path: impl Into<PathBuf>) {
    // A process resolves a relative setting against its working directory.
    if let Ok(path) = std::path::absolute(path.into()) {
        if !folders.contains(&path) {
            folders.push(path);
        }
    }
}

/// Every rule with the path it protects on this computer.
///
/// `XDG_*` variables, `%LOCALAPPDATA%` and the daemon's storage setting move the
/// CortexKit folders, so they come from the functions that locate them at run
/// time. The default places stay on the list: files written before a variable
/// was set are still there.
fn protected_paths(home: &Path) -> Vec<(Protects, PathBuf)> {
    let mut homes = Vec::new();
    add_folder(&mut homes, home);
    // On Windows `HOME` can name another folder than the user profile, and SSH and other
    // tools that come from Unix then keep their secrets there.
    let named = std::env::var_os("HOME").map(PathBuf::from);
    for home in [crate::user_home(), named].into_iter().flatten() {
        if !home.as_os_str().is_empty() {
            add_folder(&mut homes, home);
        }
    }

    let mut data_homes = Vec::new();
    let mut other_homes = Vec::new();
    for home in &homes {
        add_folder(&mut data_homes, home.join(".local/share"));
        add_folder(&mut other_homes, home.join(".local/state"));
        add_folder(&mut other_homes, home.join(".config"));
    }
    add_folder(&mut data_homes, cortexkit_store_types::resolve_data_home());
    add_folder(
        &mut other_homes,
        cortexkit_store_types::resolve_config_home(),
    );

    let mut protected = Vec::new();
    #[cfg(windows)]
    {
        let mut app_data = Vec::new();
        for home in &homes {
            add_folder(&mut app_data, home.join("AppData/Local"));
            add_folder(&mut app_data, home.join("AppData/Roaming"));
        }
        for variable in ["LOCALAPPDATA", "APPDATA"] {
            if let Some(folder) = std::env::var_os(variable) {
                add_folder(&mut app_data, folder);
            }
        }
        for folder in &app_data {
            add_folder(&mut other_homes, folder);
            for (kind, path) in APP_DATA_RULES {
                protected.push((*kind, folder.join(path)));
            }
        }
    }

    let mut cortexkit = Vec::new();
    for home in data_homes.iter().chain(&other_homes) {
        add_folder(&mut cortexkit, home.join("cortexkit"));
    }
    // Without a usable variable or home folder there is no state folder to add.
    if let Ok(folder) = cortexkit_paths::cortexkit_state_dir() {
        add_folder(&mut cortexkit, folder);
    }
    if let Some(folder) = crate::data_folder::served_cortexkit_folder() {
        add_folder(&mut cortexkit, folder);
    }

    for home in &homes {
        for (kind, path) in HOME_RULES {
            protected.push((*kind, home.join(path)));
        }
    }
    for home in &data_homes {
        protected.push((SingleFile, home.join(OPENCODE_AUTH)));
    }
    for folder in &cortexkit {
        for (kind, path) in CORTEXKIT_RULES {
            protected.push((*kind, folder.join(path)));
        }
    }
    // The connection file holds the daemon's access token. It leaves the `run`
    // folder when `XDG_RUNTIME_DIR` or `SUBC_CONNECTION_FILE` is set.
    let named = std::env::var_os("SUBC_CONNECTION_FILE");
    let mut connection_files = Vec::new();
    for named in [None, named.as_deref()] {
        for path in subc_transport::connection_file::discovery_candidates(None, named) {
            add_folder(&mut connection_files, path);
        }
    }
    protected.extend(connection_files.into_iter().map(|path| (SingleFile, path)));
    protected
}

/// The file or folder behind a path, or `None` when nothing is there.
fn identity(path: &Path) -> Result<Option<FileIdentity>, ManagerOpError> {
    #[cfg(unix)]
    let found = fs::metadata(path).map(|metadata| {
        use std::os::unix::fs::MetadataExt;
        (metadata.dev(), metadata.ino())
    });
    #[cfg(windows)]
    let found = windows_file_stamp(path).map(|(stamp, _)| stamp.identity);
    match found {
        Ok(identity) => Ok(Some(identity)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_error(e)),
    }
}

struct ProtectedPath {
    kind: Protects,
    original: PathBuf,
    resolved: PathBuf,
    /// Of the path itself, or of the folder that holds the protected names.
    identity: Option<FileIdentity>,
}

impl ProtectedPath {
    fn matches_name(&self, path: &Path) -> bool {
        [&self.original, &self.resolved]
            .into_iter()
            .any(|protected| match self.kind {
                Directory => path.starts_with(protected),
                SingleFile => path == protected,
                FilenamePrefix => path.parent() == protected.parent() && self.matches_prefix(path),
            })
    }

    /// Ignores case, because macOS and Windows keep the spelling a copy was
    /// created with but open it under any other.
    fn matches_prefix(&self, path: &Path) -> bool {
        let text = |path: &Path| Some(path.file_name()?.to_str()?.to_ascii_lowercase());
        text(path)
            .zip(text(&self.original))
            .is_some_and(|(name, prefix)| name.starts_with(&prefix))
    }
}

/// The refused paths, resolved once for each request.
pub(crate) struct Denylist {
    protected: Vec<ProtectedPath>,
}

impl Denylist {
    pub(crate) fn snapshot(home: &Path) -> Result<Self, ManagerOpError> {
        let protected = protected_paths(home)
            .into_iter()
            .map(|(kind, original)| {
                let resolved = resolve_policy_root(&original)?;
                let identified = match kind {
                    FilenamePrefix => resolved.parent().unwrap_or(&resolved),
                    Directory | SingleFile => &resolved,
                };
                let identity = identity(identified)?;
                Ok(ProtectedPath {
                    kind,
                    original,
                    resolved,
                    identity,
                })
            })
            .collect::<Result<_, ManagerOpError>>()?;
        Ok(Self { protected })
    }

    pub(crate) fn unchanged(&self) -> Result<bool, ManagerOpError> {
        for path in &self.protected {
            if resolve_policy_root(&path.original)? != path.resolved {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn denies(&self, path: &Path) -> bool {
        has_key_extension(path) || self.protected.iter().any(|root| root.matches_name(path))
    }

    /// Whether a resolved path reaches a protected file or folder under another
    /// name that resolving symlinks keeps: a macOS volume is also mounted below
    /// `/System/Volumes`, a Linux folder can have a bind mount, a Windows drive a
    /// network share, and a file a hard link.
    fn denies_identity(&self, path: &Path) -> Result<bool, ManagerOpError> {
        for (depth, ancestor) in path.ancestors().enumerate() {
            let Some(found) = identity(ancestor)? else {
                continue;
            };
            if self
                .protected
                .iter()
                .filter(|root| root.identity == Some(found))
                .any(|root| match root.kind {
                    Directory => true,
                    SingleFile => depth == 0,
                    FilenamePrefix => depth == 1 && root.matches_prefix(path),
                })
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn has_key_extension(path: &Path) -> bool {
    // `file.pem::$DATA` names the content of `file.pem` on Windows.
    #[cfg(windows)]
    let file_name = path.file_name().map(|name| {
        let name = name.to_string_lossy();
        PathBuf::from(name.split(':').next().unwrap_or_default())
    });
    #[cfg(windows)]
    let path = file_name.as_deref().unwrap_or(path);
    path.extension().is_some_and(|extension| {
        KEY_EXTENSIONS
            .iter()
            .any(|key| extension.eq_ignore_ascii_case(key))
    })
}

#[cfg(test)]
thread_local! {
    pub(crate) static BROWSE_POLICY_RESOLUTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn resolve_policy_root(path: &Path) -> Result<PathBuf, ManagerOpError> {
    #[cfg(test)]
    BROWSE_POLICY_RESOLUTIONS.set(BROWSE_POLICY_RESOLUTIONS.get() + 1);
    resolved_or_missing(path)
}

fn checked_path(path: &Path, denylist: &Denylist) -> Result<PathBuf, ManagerOpError> {
    checked_path_with_policy(path, denylist, None)
}

/// Check a path as an app sent it, before anything touches it.
///
/// Opening `\\server\share` makes Windows sign in at that server as the person. Apps
/// check the links in a chat by themselves, so any text in a chat could make this
/// computer sign in wherever it says. A share with a drive letter stays readable: the
/// person connected it.
fn requested_path(path: &Path, denylist: &Denylist) -> Result<PathBuf, ManagerOpError> {
    if !on_this_computer(path) {
        return Err(error(
            "path_denied",
            "path is on another computer; give its share a drive letter to open it",
        ));
    }
    checked_path(path, denylist)
}

#[cfg(windows)]
fn on_this_computer(path: &Path) -> bool {
    use std::path::{Component, Prefix};
    let Some(Component::Prefix(prefix)) = path.components().next() else {
        return true;
    };
    match prefix.kind() {
        Prefix::Disk(_) | Prefix::VerbatimDisk(_) => true,
        // The folders of a Linux system that runs on this computer.
        Prefix::UNC(server, _) | Prefix::VerbatimUNC(server, _) => ["wsl$", "wsl.localhost"]
            .iter()
            .any(|wsl| server.eq_ignore_ascii_case(wsl)),
        // A device or a pipe, not a file.
        _ => false,
    }
}

#[cfg(not(windows))]
fn on_this_computer(_: &Path) -> bool {
    true
}

/// Folder navigation must also reject descendants of a protected folder whose
/// own name matches a rule normally used for files, such as a `.key` extension.
pub(crate) fn checked_browse_path(
    path: &Path,
    denylist: &Denylist,
    navigable: impl Fn(&Path) -> bool,
) -> Result<PathBuf, ManagerOpError> {
    let navigable = |path: &Path| navigable(path) && !path.ancestors().any(|p| denylist.denies(p));
    checked_path_with_policy(path, denylist, Some(&navigable))
}

fn checked_path_with_policy(
    path: &Path,
    denylist: &Denylist,
    browse_policy: Option<&dyn Fn(&Path) -> bool>,
) -> Result<PathBuf, ManagerOpError> {
    if !path.is_absolute() {
        return Err(error("path_not_absolute", "path must be absolute"));
    }
    let allowed =
        |path: &Path| path.to_str().is_some() && browse_policy.is_none_or(|policy| policy(path));
    if !allowed(path) || denylist.denies(path) {
        return Err(error("path_denied", "path is protected"));
    }
    let resolved = resolved_or_missing(path)?;
    if !allowed(&resolved) || denylist.denies(&resolved) || denylist.denies_identity(&resolved)? {
        return Err(error("path_denied", "path is protected"));
    }
    // Require the original path to exist: resolving a missing ancestor followed
    // by `..` must never make a different, existing file readable.
    let canonical = fs::canonicalize(path).map_err(io_error)?;
    if browse_policy.is_some() && canonical != resolved {
        return Err(error("path_denied", "path changed while being checked"));
    }
    Ok(canonical)
}

pub(crate) fn listing_name_order(left: &str, right: &str) -> std::cmp::Ordering {
    left.bytes()
        .map(|byte| byte.to_ascii_lowercase())
        .cmp(right.bytes().map(|byte| byte.to_ascii_lowercase()))
        .then_with(|| left.cmp(right))
}

fn status(path: &Path, denylist: &Denylist) -> Result<Value, ManagerOpError> {
    let path = requested_path(path, denylist)?;
    let metadata = fs::metadata(path).map_err(io_error)?;
    if !metadata.is_file() {
        return Ok(json!({"status": "not_a_regular_file"}));
    }
    let mtime = modified_ms(&metadata)?;
    Ok(json!({"status": "exists", "size": metadata.len(), "mtimeMs": mtime}))
}

fn modified_ms(metadata: &fs::Metadata) -> Result<i64, ManagerOpError> {
    let modified = metadata.modified().map_err(io_error)?;
    let millis = |duration: std::time::Duration| {
        i64::try_from(duration.as_millis())
            .map_err(|_| error("path_denied", "file timestamp is out of range"))
    };
    match modified.duration_since(UNIX_EPOCH) {
        Ok(duration) => millis(duration),
        Err(before_epoch) => millis(before_epoch.duration()).map(|value| -value),
    }
}

#[derive(Ord, PartialOrd, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum ListingEntryKind {
    Folder,
    File,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct ListingEntry {
    name: String,
    kind: ListingEntryKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    modified_ms: i64,
}

fn list_directory(path: &Path, denylist: &Denylist, limit: usize) -> Result<Value, ManagerOpError> {
    let resolved = requested_path(path, denylist).map_err(|error| {
        if error.code == "not_a_regular_file" {
            // A non-directory ancestor means the requested folder does not exist.
            file_missing()
        } else {
            error
        }
    })?;
    if !fs::symlink_metadata(&resolved).map_err(io_error)?.is_dir() {
        return Err(error("not_a_folder", "path is not a folder"));
    }

    let mut entries = Vec::new();
    for entry in fs::read_dir(&resolved).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        let Ok(target) = checked_path(&entry.path(), denylist) else {
            continue;
        };
        // The target was already resolved and checked. Do not follow a new
        // symlink replacing it between that check and the metadata lookup.
        let Ok(metadata) = fs::symlink_metadata(&target) else {
            continue;
        };
        let (kind, size) = if metadata.is_dir() {
            (ListingEntryKind::Folder, None)
        } else if metadata.is_file() {
            (ListingEntryKind::File, Some(metadata.len()))
        } else {
            continue;
        };
        entries.push(ListingEntry {
            name,
            kind,
            size,
            modified_ms: modified_ms(&metadata)?,
        });
    }
    // The rules were resolved once for the whole scan, so refuse a listing during
    // which a link to a protected folder was pointed somewhere else.
    if !denylist.unchanged()? {
        return Err(error("path_denied", "path changed while being checked"));
    }
    entries.sort_unstable_by(|left, right| {
        left.kind
            .cmp(&right.kind)
            .then_with(|| listing_name_order(&left.name, &right.name))
    });
    let total = entries.len();
    entries.truncate(limit);
    let shown = if on_this_computer(&resolved) {
        prefrontal_process::strip_windows_verbatim_prefix(&resolved)
    } else {
        // A drive letter for a share resolves to the share, which an app can't open.
        path.into()
    };
    let path = shown
        .to_str()
        .ok_or_else(|| error("path_denied", "path must be a UTF-8 string"))?;
    Ok(
        json!({"path": path, "entries": entries, "total": total, "truncated": total > entries.len()}),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConcurrentChange {
    Retry,
    FileChanged,
}

struct FilePage {
    bytes: Vec<u8>,
    size: u64,
    sha256: String,
}

#[cfg(test)]
thread_local! {
    static MID_READ_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn run_mid_read_hook() {
    let hook = MID_READ_HOOK.with(|hook| hook.borrow_mut().take());
    if let Some(mut hook) = hook {
        hook();
    }
}

fn read(
    path: &Path,
    denylist: &Denylist,
    offset: u64,
    max_bytes: u64,
    unchanged: Option<&str>,
) -> Result<Value, ManagerOpError> {
    let page = read_page(
        path,
        denylist,
        offset,
        max_bytes,
        unchanged,
        ConcurrentChange::Retry,
    )
    .map_err(|e| ManagerOpError {
        code: e.code,
        message: e.message,
    })?;
    if offset > page.size {
        return Err(error("range_invalid", "offset exceeds file size"));
    }
    if unchanged == Some(page.sha256.as_str()) {
        return Ok(json!({"unchanged": true, "size": page.size, "sha256": page.sha256}));
    }
    let next_offset = offset + page.bytes.len() as u64;
    Ok(json!({
        "bytesB64": base64::engine::general_purpose::STANDARD.encode(page.bytes),
        "size": page.size, "sha256": page.sha256, "offset": offset,
        "nextOffset": next_offset, "eof": next_offset == page.size,
    }))
}

/// Shared guarded open, size check, digest-cache lookup, whole-file hash on a
/// cache miss, and page extraction for `operator.file_read` and
/// `operator.file_read_range`.
fn read_page(
    path: &Path,
    denylist: &Denylist,
    offset: u64,
    max_bytes: u64,
    unchanged: Option<&str>,
    on_change: ConcurrentChange,
) -> Result<FilePage, FileRangeError> {
    let resolved = requested_path(path, denylist)?;
    let metadata = fs::metadata(&resolved).map_err(io_error)?;
    if !metadata.is_file() {
        return Err(error("not_a_regular_file", "path is not a regular file").into());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    // A replaced final symlink must not bypass the resolved-path denylist, and
    // a replaced FIFO must not block the serving thread while it is opened.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let mut file: File = options.open(&resolved).map_err(io_error)?;
    let metadata = file.metadata().map_err(io_error)?;
    if !metadata.is_file() {
        return Err(error("not_a_regular_file", "path is not a regular file").into());
    }
    let size = metadata.len();
    if size > FILE_BYTES {
        return Err(error("file_too_large", "file exceeds 64 MiB").into());
    }
    let key = DigestKey::new(&resolved, &metadata);
    let cached = key
        .as_ref()
        .and_then(|key| digest_cache().lock().ok()?.get(key));
    let cache_miss = cached.is_none();
    let mut bytes = Vec::with_capacity(max_bytes.min(size) as usize);
    let mut changed_mid_read = false;
    let sha256 = if let Some(digest) = cached {
        if unchanged != Some(digest.as_str()) && offset < size {
            file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
            (&mut file)
                .take(max_bytes)
                .read_to_end(&mut bytes)
                .map_err(io_error)?;
            let expected = max_bytes.min(size - offset);
            if bytes.len() as u64 != expected {
                changed_mid_read = true;
            }
        }
        digest
    } else {
        #[cfg(test)]
        HASH_RUNS.with(|runs| runs.set(runs.get() + 1));
        let mut hash = Sha256::new();
        let mut buffer = [0u8; PAGE_BYTES as usize];
        let mut position = 0u64;
        loop {
            #[cfg(test)]
            if position == PAGE_BYTES {
                run_mid_read_hook();
            }
            // The one-byte probe also bounds work when a file grows during the read.
            let limit = (FILE_BYTES + 1 - position).min(PAGE_BYTES) as usize;
            let count = file.read(&mut buffer[..limit]).map_err(io_error)?;
            if count == 0 {
                break;
            }
            let end = position + count as u64;
            if end > FILE_BYTES {
                return Err(error("file_too_large", "file exceeds 64 MiB").into());
            }
            hash.update(&buffer[..count]);
            let page_start = offset.max(position);
            let page_end = offset.saturating_add(max_bytes).min(end);
            if page_start < page_end {
                bytes.extend_from_slice(
                    &buffer[(page_start - position) as usize..(page_end - position) as usize],
                );
            }
            position = end;
        }
        if position != size {
            changed_mid_read = true;
        }
        format!("{:x}", hash.finalize())
    };
    let after = file.metadata().map_err(io_error)?;
    if after.len() != size
        || after.modified().map_err(io_error)? != metadata.modified().map_err(io_error)?
        || DigestKey::new(&resolved, &after) != key
    {
        changed_mid_read = true;
    }
    if changed_mid_read {
        return Err(match on_change {
            ConcurrentChange::Retry => {
                error("path_denied", "file changed while reading; retry").into()
            }
            ConcurrentChange::FileChanged => FileRangeError {
                code: "file_changed",
                message: FILE_CHANGED_MESSAGE.into(),
                // The file changed under the read, so its digest isn't known.
                detail: Some(json!({"size": after.len()})),
            },
        });
    }
    if cache_miss {
        if let Some(key) = key {
            if let Ok(mut cache) = digest_cache().lock() {
                cache.insert(key, sha256.clone());
            }
        }
    }
    Ok(FilePage {
        bytes,
        size,
        sha256,
    })
}

#[cfg(test)]
#[path = "operator_file_tests.rs"]
mod tests;
