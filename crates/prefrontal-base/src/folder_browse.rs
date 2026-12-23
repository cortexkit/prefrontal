//! On-demand folder navigation for the desktop picker.

use crate::op_error::ManagerOpError;
use crate::operator_file::{checked_browse_path, listing_name_order, Denylist};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde_json::{json, Value};
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

mod mounts;
use mounts::Mounts;

pub const OP: &str = "folder.browse";
const MAX_LIMIT: u64 = 500;
// Leave space for the transport envelope and the continuation cursor.
const MAX_BODY_BYTES: usize = 15 * 1024 * 1024;

pub fn operation() -> ManagementOperation {
    ManagementOperation {
        name: OP.into(),
        kind: ManagementOperationKind::Query,
        description: None,
    }
}

fn refusal(code: &'static str) -> ManagerOpError {
    let message = match code {
        "invalid_params" => "The request takes only path, cursor and limit (1 to 500).",
        "path_not_absolute" => "The path must be absolute.",
        "path_denied" => "This folder can't be browsed: it is hidden, protected, outside home and the local drives, or on a network drive.",
        "folder_missing" => "This folder no longer exists.",
        "not_a_folder" => "This path is not a folder.",
        "cursor_invalid" => "The cursor doesn't belong to this folder; browse the folder again from its first page.",
        _ => "The folder can't be browsed.",
    };
    ManagerOpError {
        code,
        message: message.into(),
    }
}

fn io_refusal(error: io::Error) -> ManagerOpError {
    refusal(match error.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => "folder_missing",
        _ => "path_denied",
    })
}

struct Request<'a> {
    path: Option<&'a Path>,
    cursor: Option<String>,
    limit: usize,
}

impl<'a> Request<'a> {
    fn parse(params: &'a Value) -> Result<Self, ManagerOpError> {
        let invalid = || refusal("invalid_params");
        let fields = params.as_object().ok_or_else(invalid)?;
        if fields
            .keys()
            .any(|key| !matches!(key.as_str(), "path" | "cursor" | "limit"))
        {
            return Err(invalid());
        }
        let path = fields
            .get("path")
            .map(|v| v.as_str().map(Path::new).ok_or_else(invalid))
            .transpose()?;
        if path.is_some_and(|path| !path.is_absolute()) {
            return Err(refusal("path_not_absolute"));
        }
        let limit = fields
            .get("limit")
            .map_or(Some(MAX_LIMIT), Value::as_u64)
            .filter(|limit| (1..=MAX_LIMIT).contains(limit))
            .ok_or_else(invalid)?;
        let cursor = fields
            .get("cursor")
            .map(|cursor| {
                if path.is_none() {
                    return Err(refusal("cursor_invalid"));
                }
                decode_cursor(cursor.as_str().ok_or_else(|| refusal("cursor_invalid"))?)
            })
            .transpose()?;
        Ok(Self {
            path,
            cursor,
            limit: limit as usize,
        })
    }
}

fn decode_cursor(cursor: &str) -> Result<String, ManagerOpError> {
    let invalid = || refusal("cursor_invalid");
    // A filename fits in 255 bytes on Unix, or 255 UTF-16 code units on Windows.
    if cursor.len() > 1024 {
        return Err(invalid());
    }
    let name = String::from_utf8(URL_SAFE_NO_PAD.decode(cursor).map_err(|_| invalid())?)
        .map_err(|_| invalid())?;
    if !visible_name(&name)
        || name.contains('\0')
        || Path::new(&name).file_name() != Some(name.as_ref())
    {
        return Err(invalid());
    }
    Ok(name)
}

fn visible_name(name: &str) -> bool {
    !name.is_empty() && !name.starts_with('.')
}

fn visible_spelling(path: &Path) -> bool {
    path.components().all(|component| match component {
        Component::Normal(name) => name.to_str().is_some_and(visible_name),
        Component::ParentDir => false,
        #[cfg(windows)]
        Component::Prefix(prefix) => matches!(
            prefix.kind(),
            std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)
        ),
        _ => true,
    })
}

pub fn dispatch(params: Value) -> Result<Value, ManagerOpError> {
    let request = Request::parse(&params)?;
    #[cfg(windows)]
    let home = std::env::home_dir();
    #[cfg(not(windows))]
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let home = home
        .filter(|home| home.is_absolute())
        .ok_or_else(|| refusal("path_denied"))?;
    Browse {
        mounts: Mounts::read(&home).map_err(io_refusal)?,
        home,
    }
    .run(request)
}

struct Browse {
    mounts: Mounts,
    home: PathBuf,
}

impl Browse {
    fn check(&self, path: &Path, denylist: &Denylist) -> Result<PathBuf, ManagerOpError> {
        checked_browse_path(path, denylist, |path| {
            visible_spelling(path) && self.mounts.is_local(path)
        })
        .map_err(|error| {
            refusal(match error.code {
                "file_missing" | "not_a_regular_file" => "folder_missing",
                code => code,
            })
        })
    }

    fn places(&self, denylist: &Denylist) -> Result<Value, ManagerOpError> {
        let mut places = Vec::new();
        if let Ok(home) = self.check(&self.home, denylist) {
            if fs::symlink_metadata(&home).is_ok_and(|meta| meta.is_dir()) {
                places.push(json!({"kind": "home", "label": "Home", "path": wire_path(&home)}));
            }
        }
        for root in self.mounts.starting_roots() {
            if let Ok(path) = self.check(root, denylist) {
                if fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_dir()) {
                    places.push(json!({"kind": "drive", "label": self.mounts.name(&path), "path": wire_path(&path)}));
                }
            }
        }
        let reply = json!({"places": places});
        if json_size(&reply) > MAX_BODY_BYTES {
            return Err(refusal("path_denied"));
        }
        Ok(reply)
    }

    fn run(&self, request: Request<'_>) -> Result<Value, ManagerOpError> {
        self.run_with_enumeration_hook(request, || {})
    }

    fn run_with_enumeration_hook(
        &self,
        request: Request<'_>,
        after_enumeration: impl FnOnce(),
    ) -> Result<Value, ManagerOpError> {
        // Check all candidates against the same protected targets, then refuse
        // the reply if a protected alias moved while the directory was scanned.
        let denylist = Denylist::snapshot(&self.home).map_err(|_| refusal("path_denied"))?;
        let reply = self.run_snapshot(request, &denylist, after_enumeration)?;
        if !denylist.unchanged().map_err(|_| refusal("path_denied"))? {
            return Err(refusal("path_denied"));
        }
        Ok(reply)
    }

    fn run_snapshot(
        &self,
        request: Request<'_>,
        denylist: &Denylist,
        after_enumeration: impl FnOnce(),
    ) -> Result<Value, ManagerOpError> {
        let Some(path) = request.path else {
            return self.places(denylist);
        };
        let resolved = self.check(path, denylist);
        // A path through an alias is reachable only if navigation could have
        // visited its parent aliases, not just its final canonical destination.
        if match &resolved {
            Ok(resolved) => path != resolved,
            Err(error) => error.code == "folder_missing",
        } {
            for parent in path.ancestors().skip(1) {
                self.check(parent, denylist)?;
            }
        }
        let resolved = resolved?;
        if !fs::symlink_metadata(&resolved)
            .map_err(io_refusal)?
            .is_dir()
        {
            return Err(refusal("not_a_folder"));
        }
        let root = self
            .mounts
            .drive_root(&resolved)
            .ok_or_else(|| refusal("path_denied"))?;
        let mut bytes = json_size(&json!(wire_path(&resolved)));
        let mut parents = Vec::new();
        if resolved != root {
            for parent in resolved.ancestors().skip(1) {
                let entry = self.named_path(parent);
                bytes += json_size(&entry) + 1;
                if bytes > MAX_BODY_BYTES {
                    return Err(refusal("path_denied"));
                }
                parents.push(entry);
                if parent == root {
                    break;
                }
            }
            parents.reverse();
        }
        let folders = self.folders(&resolved, denylist)?;
        after_enumeration();
        let reply = self.page(&resolved, parents, bytes, folders, request, denylist)?;
        // Do not return an enumeration if the requested path changed during the scan.
        if self.check(path, denylist)? != resolved {
            return Err(refusal("path_denied"));
        }
        Ok(reply)
    }

    fn named_path(&self, path: &Path) -> Value {
        json!({"name": self.mounts.name(path), "path": wire_path(path)})
    }

    fn folders(&self, resolved: &Path, denylist: &Denylist) -> Result<Vec<Folder>, ManagerOpError> {
        let mut folders = Vec::new();
        for entry in fs::read_dir(resolved).map_err(io_refusal)? {
            let entry = entry.map_err(io_refusal)?;
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if !visible_name(&name) {
                continue;
            }
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if !kind.is_dir() && !kind.is_symlink() {
                continue;
            }
            let path = entry.path();
            let Ok(target) = self.check(&path, denylist) else {
                continue;
            };
            // Do not follow a new link that replaced the checked target.
            if !fs::symlink_metadata(&target).is_ok_and(|meta| meta.is_dir()) {
                continue;
            }
            let link_target = (kind.is_symlink() || target != path).then_some(target);
            folders.push(Folder {
                name,
                path,
                link_target,
            });
        }
        folders.sort_unstable_by(|a, b| listing_name_order(&a.name, &b.name));
        Ok(folders)
    }

    fn page(
        &self,
        path: &Path,
        parents: Vec<Value>,
        mut bytes: usize,
        folders: Vec<Folder>,
        request: Request<'_>,
        denylist: &Denylist,
    ) -> Result<Value, ManagerOpError> {
        let total = folders.len();
        let start = request.cursor.as_ref().map_or(0, |name| {
            folders.partition_point(|folder| !listing_name_order(&folder.name, name).is_gt())
        });
        let mut page = Vec::new();
        let mut last = None;
        for folder in folders.into_iter().skip(start).take(request.limit) {
            let mut entry = json!({"name": folder.name, "path": wire_path(&folder.path)});
            if let Some(target) = &folder.link_target {
                entry["link_target"] = self.named_path(target);
            }
            bytes += json_size(&entry) + 1;
            if bytes > MAX_BODY_BYTES {
                break;
            }
            // Return only entries whose current target matches the one found during enumeration.
            let kind = fs::symlink_metadata(&folder.path)
                .map_err(io_refusal)?
                .file_type();
            let target = self.check(&folder.path, denylist)?;
            let link_target = (kind.is_symlink() || target != folder.path).then_some(&target);
            if link_target != folder.link_target.as_ref()
                || !fs::symlink_metadata(&target).is_ok_and(|meta| meta.is_dir())
                || (!kind.is_dir() && !kind.is_symlink())
            {
                return Err(refusal("path_denied"));
            }
            last = Some(folder.name);
            page.push(entry);
        }
        let mut reply = json!({"path": wire_path(path), "name": self.mounts.name(path), "parents": parents, "folders": page, "total": total});
        if start + page.len() < total {
            let last = last.ok_or_else(|| refusal("path_denied"))?;
            reply["next_cursor"] = json!(URL_SAFE_NO_PAD.encode(last));
        }
        Ok(reply)
    }
}

fn json_size(value: &Value) -> usize {
    value.to_string().len()
}

fn wire_path(path: &Path) -> std::borrow::Cow<'_, Path> {
    prefrontal_process::strip_windows_verbatim_prefix(path)
}

struct Folder {
    name: String,
    path: PathBuf,
    link_target: Option<PathBuf>,
}

#[cfg(test)]
mod tests;
