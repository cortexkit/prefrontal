use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs::FileTimes;
use std::io::{self, Write};
use std::path::Path;

use prefrontal_core_store::agent_move::{
    FileOmissions, MoveFileJournal, PrivateFile, WorkspacePublication,
};
use prefrontal_core_store::AlfonsoCoreStore;

use super::{arriving, export, fs, parent, root};
use fs::{Directory, Kind};

fn valid_path(path: &str, windows: bool) -> bool {
    let b = path.as_bytes();
    if b.get(1) == Some(&b':') && b[0].is_ascii_alphabetic() {
        return false;
    }
    path.split('/').all(|part| {
        !matches!(part, "" | "." | "..")
            && !part.contains('\0')
            && (!windows || valid_windows_name(part))
    })
}

fn valid_windows_name(name: &str) -> bool {
    if name.ends_with(['.', ' ']) || name.chars().any(|c| c < ' ' || "<>:\"\\|?*".contains(c)) {
        return false;
    }
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end_matches(' ')
        .to_ascii_uppercase();
    !matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !["COM", "LPT"].into_iter().any(|prefix| {
        stem.strip_prefix(prefix).is_some_and(|suffix| {
            matches!(
                suffix,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    })
}

fn child_for_file(dir: &Directory, name: &OsStr) -> io::Result<Option<Directory>> {
    match dir.new_dir(name) {
        Ok(child) => Ok(Some(child)),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            // Ask the filesystem about collisions: some volumes fold case or normalize Unicode.
            for entry in dir.entries()? {
                let entry = entry?;
                if entry.name == name && entry.kind == Kind::Directory {
                    return dir.child(name).map(Some);
                }
            }
            Ok(None)
        }
        Err(error) if unusable_name(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

fn unusable_name(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::InvalidInput
        || (cfg!(unix) && error.raw_os_error() == Some(libc::ENAMETOOLONG))
        || (cfg!(windows) && matches!(error.raw_os_error(), Some(123 | 206)))
}

fn put(dir: &Directory, row: &PrivateFile, bytes: &[u8]) -> io::Result<bool> {
    if !valid_path(&row.path, cfg!(windows)) {
        return Ok(false);
    }
    let mut parts = row.path.split('/').peekable();
    let mut dirs = Vec::new();
    while let Some(part) = parts.next() {
        let parent = dirs.last().unwrap_or(dir);
        let name = OsStr::new(part);
        if parts.peek().is_some() {
            let Some(child) = child_for_file(parent, name)? else {
                return Ok(false);
            };
            dirs.push(child);
        } else {
            let mut file = match parent.new_file(name) {
                Ok(file) => file,
                Err(error)
                    if error.kind() == io::ErrorKind::AlreadyExists || unusable_name(&error) =>
                {
                    return Ok(false)
                }
                Err(error) => return Err(error),
            };
            file.write_all(bytes)?;
            fs::set_executable(&file, row.executable)?;
            file.set_times(FileTimes::new().set_modified(export::modified_time(row.modified_ms)?))?;
            file.sync_all()?;
            parent.sync()?;
        }
    }
    Ok(true)
}

pub(in crate::agent_move) fn stage(
    store: &AlfonsoCoreStore,
    cut: &str,
    agent: &str,
    checkout: &Path,
    rows: &[PrivateFile],
    blobs: &BTreeMap<&str, &[u8]>,
) -> io::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut omissions = FileOmissions::default();
    let mut publication = WorkspacePublication::NoFiles;
    if prefrontal_base::head_workspace::is_private_workspace(store, agent, checkout) {
        let data = root(store)?
            .ok_or_else(|| io::Error::other("private workspace data directory is unavailable"))?;
        let dir = parent(&data, agent)?;
        let name = arriving(cut)?;
        // Record ownership before creating paths, so restart can collect an interrupted import.
        save(
            store,
            cut,
            agent,
            &FileOmissions::default(),
            WorkspacePublication::Staged,
        )?;
        dir.remove_tree(name.as_ref())?;
        let target = dir.new_dir(name.as_ref())?;
        let mut written = 0;
        for row in rows {
            let bytes = blobs
                .get(row.digest.as_str())
                .ok_or_else(|| io::Error::other("missing verified workspace blob"))?;
            if put(&target, row, bytes)? {
                written += 1;
            } else {
                omissions.add(&row.path);
            }
        }
        drop(target);
        if written > 0 {
            publication = WorkspacePublication::Staged;
        } else {
            dir.remove_tree(name.as_ref())?;
        }
    } else {
        for row in rows {
            omissions.add(&row.path);
        }
    }
    save(store, cut, agent, &omissions, publication)
}

fn save(
    store: &AlfonsoCoreStore,
    cut: &str,
    agent: &str,
    omissions: &FileOmissions,
    publication: WorkspacePublication,
) -> io::Result<()> {
    store
        .save_move_file_journal(
            cut,
            agent,
            &MoveFileJournal::Incoming {
                omissions: FileOmissions {
                    count: omissions.count,
                    names: omissions.names.clone(),
                },
                publication,
            },
        )
        .map_err(io::Error::other)
}

fn same_contents(parent: &Directory, arriving: &OsStr) -> io::Result<bool> {
    let workspace = match parent.child("workspace".as_ref()) {
        Ok(dir) => dir,
        Err(_) => return Ok(false),
    };
    let arriving = parent.child(arriving)?;
    let Ok(Some(a)) = export::read(&workspace) else {
        return Ok(false);
    };
    let Some(b) = export::read(&arriving)? else {
        return Ok(false);
    };
    let paths = |files: export::ExportFiles| files.rows.into_iter().map(|f| (f.path, f.digest));
    Ok(a.omissions.count == 0 && b.omissions.count == 0 && paths(a).eq(paths(b)))
}

fn backup_name(dir: &Directory, now: i64) -> io::Result<Option<String>> {
    let workspace = OsStr::new("workspace");
    if !dir.exists(workspace)? {
        return Ok(None);
    }
    if let Ok(existing) = dir.child(workspace) {
        if existing
            .entries()
            .is_ok_and(|mut entries| entries.next().is_none())
        {
            return Ok(None);
        }
    }
    let date = chrono::DateTime::from_timestamp_millis(now)
        .unwrap_or_default()
        .date_naive();
    let stem = format!("workspace-{date}");
    for suffix in 0_u64.. {
        let name = if suffix == 0 {
            stem.clone()
        } else {
            format!("{stem}-{suffix}")
        };
        if !dir.exists(name.as_ref())? {
            return Ok(Some(name));
        }
    }
    unreachable!("there cannot be a directory entry for every u64")
}

fn finish_renames(dir: &Directory, arriving: &OsStr, backup: Option<&str>) -> io::Result<()> {
    let workspace = OsStr::new("workspace");
    if !dir.exists(arriving)? {
        if dir.exists(workspace)?
            && backup
                .map(OsStr::new)
                .map(|name| dir.exists(name))
                .transpose()?
                .unwrap_or(true)
        {
            return Ok(());
        }
        return Err(io::Error::other(
            "cannot locate the staged private workspace",
        ));
    }
    // Close the directory before a Windows rename. Reject a reparse point in its place.
    drop(dir.child(arriving)?);
    if let Some(backup) = backup {
        if !super::component(backup) || !backup.starts_with("workspace-") {
            return Err(io::Error::other("invalid private workspace backup name"));
        }
        if !dir.exists(backup.as_ref())? {
            dir.rename(workspace, backup.as_ref())?;
        }
    } else if dir.exists(workspace)? {
        // Only remove an empty directory; a file arriving since the check must survive.
        dir.remove_empty(workspace)?;
    }
    dir.rename(arriving, workspace)
}

pub(in crate::agent_move) fn activate(
    store: &AlfonsoCoreStore,
    cut: &str,
    agent: &str,
    now: i64,
) -> io::Result<()> {
    let Some(MoveFileJournal::Incoming {
        omissions,
        publication,
    }) = store.move_file_journal(cut).map_err(io::Error::other)?
    else {
        return Ok(());
    };
    if matches!(
        publication,
        WorkspacePublication::NoFiles | WorkspacePublication::Published
    ) {
        return Ok(());
    }
    let data = root(store)?
        .ok_or_else(|| io::Error::other("private workspace data directory is unavailable"))?;
    let dir = parent(&data, agent)?;
    let name = arriving(cut)?;
    let mut backup = match publication {
        WorkspacePublication::Staged => {
            if same_contents(&dir, name.as_ref())? {
                save(
                    store,
                    cut,
                    agent,
                    &omissions,
                    WorkspacePublication::Published,
                )?;
                return dir.remove_tree(name.as_ref());
            }
            let backup = backup_name(&dir, now)?;
            save(
                store,
                cut,
                agent,
                &omissions,
                WorkspacePublication::Renaming {
                    backup: backup.clone(),
                },
            )?;
            backup
        }
        WorkspacePublication::Renaming { backup } => backup,
        _ => unreachable!("publication does not need renaming"),
    };
    if dir.exists(name.as_ref())? && dir.exists("workspace".as_ref())? {
        if let Some(reserved) = &backup {
            if dir.exists(reserved.as_ref())? {
                // A competing directory appeared at the backup or workspace name. Keep both.
                backup = backup_name(&dir, now)?;
                save(
                    store,
                    cut,
                    agent,
                    &omissions,
                    WorkspacePublication::Renaming {
                        backup: backup.clone(),
                    },
                )?;
            }
        }
    }
    finish_renames(&dir, name.as_ref(), backup.as_deref())?;
    save(
        store,
        cut,
        agent,
        &omissions,
        WorkspacePublication::Published,
    )
}

pub(in crate::agent_move) fn discard(
    store: &AlfonsoCoreStore,
    cut: &str,
    agent: &str,
) -> io::Result<()> {
    if let Some(data) = root(store)? {
        if let Some(dir) = fs::not_found(parent(&data, agent))? {
            dir.remove_tree(arriving(cut)?.as_ref())?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "incoming_tests.rs"]
mod tests;
