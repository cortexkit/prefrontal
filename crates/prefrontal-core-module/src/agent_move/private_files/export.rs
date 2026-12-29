use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::{self, Read};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prefrontal_core_store::agent_move::{
    FileOmissions, PrivateFile, PRIVATE_FILE_BYTES, PRIVATE_FILE_COUNT,
};

use super::fs::{self, Directory, Kind};

#[derive(Default)]
pub(in crate::agent_move) struct ExportFiles {
    pub rows: Vec<PrivateFile>,
    pub blobs: BTreeMap<String, Vec<u8>>,
    pub omissions: FileOmissions,
}

struct Candidate {
    path: String,
    size: u64,
}

#[derive(Default)]
struct Inventory {
    files: Vec<Candidate>,
    bytes: u64,
    omissions: FileOmissions,
}

impl Inventory {
    // Account for every eligible name before opening even the first file for reading.
    fn scan(&mut self, dir: &Directory, prefix: &str) -> io::Result<bool> {
        for entry in dir.entries()? {
            let entry = entry?;
            let Some(name) = entry.name.to_str() else {
                self.omissions
                    .add(&format!("{prefix}{}", entry.name.to_string_lossy()));
                continue;
            };
            let path = format!("{prefix}{name}");
            match entry.kind {
                Kind::Directory => match dir.child(&entry.name) {
                    Ok(child) if !self.scan(&child, &format!("{path}/"))? => return Ok(false),
                    Ok(_) => (),
                    Err(_) => self.omissions.add(&path),
                },
                Kind::Other => self.omissions.add(&path),
                Kind::File => {
                    self.bytes = self.bytes.saturating_add(entry.size);
                    if self.bytes > PRIVATE_FILE_BYTES || self.files.len() == PRIVATE_FILE_COUNT {
                        return Ok(false);
                    }
                    self.files.push(Candidate {
                        path,
                        size: entry.size,
                    });
                }
            }
        }
        Ok(true)
    }
}

pub(super) fn read(dir: &Directory) -> io::Result<Option<ExportFiles>> {
    collect(dir, |_| ())
}

fn collect(dir: &Directory, after_read: impl Fn(&str)) -> io::Result<Option<ExportFiles>> {
    let mut inventory = Inventory::default();
    if !inventory.scan(dir, "")? {
        return Ok(None);
    }
    inventory.files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    let mut export = ExportFiles {
        omissions: inventory.omissions,
        ..ExportFiles::default()
    };
    for candidate in inventory.files {
        match read_stable(dir, &candidate, &after_read) {
            Ok((row, bytes)) => {
                export.blobs.entry(row.digest.clone()).or_insert(bytes);
                export.rows.push(row);
            }
            Err(_) => export.omissions.add(&candidate.path),
        }
    }
    Ok(Some(export))
}

fn open_path(dir: &Directory, path: &str) -> io::Result<std::fs::File> {
    let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
    let mut parents = Vec::new();
    for name in parent.split('/').filter(|name| !name.is_empty()) {
        let next = parents.last().unwrap_or(dir).child(OsStr::new(name))?;
        parents.push(next);
    }
    parents.last().unwrap_or(dir).file(OsStr::new(name))
}

fn read_stable(
    dir: &Directory,
    candidate: &Candidate,
    after_read: &impl Fn(&str),
) -> io::Result<(PrivateFile, Vec<u8>)> {
    let mut file = open_path(dir, &candidate.path)?;
    let before = file.metadata()?;
    let changed = || io::Error::other("workspace file changed while being read");
    if before.len() != candidate.size {
        return Err(changed());
    }
    let mut bytes = Vec::new();
    (&mut file)
        .take(candidate.size + 1)
        .read_to_end(&mut bytes)?;
    after_read(&candidate.path);
    if bytes.len() as u64 != candidate.size
        || !fs::same_file(&before, &file.metadata()?)
        || !fs::same_file(&before, &open_path(dir, &candidate.path)?.metadata()?)
    {
        return Err(changed());
    }
    let digest = blake3::hash(&bytes).to_hex().to_string();
    let time = before.modified()?;
    let modified_ms = match time.duration_since(UNIX_EPOCH) {
        Ok(age) => age.as_millis() as i128,
        Err(age) => -(age.duration().as_millis() as i128),
    };
    let modified_ms = i64::try_from(modified_ms).map_err(io::Error::other)?;
    Ok((
        PrivateFile {
            path: candidate.path.clone(),
            digest,
            size: candidate.size,
            executable: fs::executable(&before),
            modified_ms,
        },
        bytes,
    ))
}

pub(super) fn modified_time(ms: i64) -> io::Result<SystemTime> {
    let age = Duration::from_millis(ms.unsigned_abs());
    if ms < 0 {
        UNIX_EPOCH.checked_sub(age)
    } else {
        UNIX_EPOCH.checked_add(age)
    }
    .ok_or_else(|| io::Error::other("private file modification time is out of range"))
}

pub(in crate::agent_move) fn from_workspace(
    data: &Path,
    agent: &str,
) -> io::Result<Option<ExportFiles>> {
    match fs::not_found(
        super::parent(data, agent).and_then(|parent| parent.child("workspace".as_ref())),
    )? {
        Some(dir) => read(&dir),
        None => Ok(Some(ExportFiles::default())),
    }
}

#[cfg(test)]
#[path = "export_tests.rs"]
mod tests;
