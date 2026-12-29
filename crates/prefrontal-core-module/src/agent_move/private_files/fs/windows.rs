use super::{io, Entry, File, Kind, Metadata, OsStr, Path};
use prefrontal_base::private_state;
use std::fs::{self, OpenOptions};
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::path::PathBuf;
use std::sync::Arc;
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_SHARE_READ, FILE_SHARE_WRITE,
};

fn kind(meta: &Metadata) -> Kind {
    if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        Kind::Other
    } else if meta.is_dir() {
        Kind::Directory
    } else if meta.is_file() {
        Kind::File
    } else {
        Kind::Other
    }
}

pub(crate) struct Directory {
    path: PathBuf,
    // Sharing without DELETE pins these components while Win32 resolves child paths.
    held: Vec<Arc<File>>,
}

impl Directory {
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        Self::open_at(path.to_owned(), Vec::new())
    }

    fn open_at(path: PathBuf, mut held: Vec<Arc<File>>) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&path)?;
        if kind(&file.metadata()?) != Kind::Directory {
            return Err(io::Error::other("workspace entry is not a directory"));
        }
        held.push(Arc::new(file));
        Ok(Self { path, held })
    }

    pub(crate) fn child(&self, name: &OsStr) -> io::Result<Self> {
        Self::open_at(self.path.join(name), self.held.clone())
    }

    pub(crate) fn entries(&self) -> io::Result<impl Iterator<Item = io::Result<Entry>> + '_> {
        Ok(fs::read_dir(&self.path)?.map(|entry| {
            let entry = entry?;
            let (kind, size) = match super::not_found(fs::symlink_metadata(entry.path()))? {
                Some(meta) => (kind(&meta), meta.len()),
                None => (Kind::Other, 0),
            };
            Ok(Entry {
                name: entry.file_name(),
                kind,
                size,
            })
        }))
    }

    pub(crate) fn file(&self, name: &OsStr) -> io::Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(self.path.join(name))?;
        if kind(&file.metadata()?) != Kind::File {
            return Err(io::Error::other("workspace entry is not a regular file"));
        }
        Ok(file)
    }

    pub(crate) fn new_file(&self, name: &OsStr) -> io::Result<File> {
        private_state::create_new_private_file(&self.path.join(name))
    }

    pub(crate) fn new_dir(&self, name: &OsStr) -> io::Result<Self> {
        let path = self.path.join(name);
        fs::create_dir(&path)?;
        private_state::create_private_dir(&path)?;
        self.child(name)
    }

    pub(crate) fn exists(&self, name: &OsStr) -> io::Result<bool> {
        super::not_found(fs::symlink_metadata(self.path.join(name))).map(|stat| stat.is_some())
    }

    pub(crate) fn rename(&self, from: &OsStr, to: &OsStr) -> io::Result<()> {
        private_state::move_file_write_through(&self.path.join(from), &self.path.join(to))
    }

    pub(crate) fn remove_empty(&self, name: &OsStr) -> io::Result<()> {
        fs::remove_dir(self.path.join(name))
    }

    pub(crate) fn remove_tree(&self, name: &OsStr) -> io::Result<()> {
        let Some(dir) = super::not_found(self.child(name))? else {
            return Ok(());
        };
        drop(dir);
        fs::remove_dir_all(self.path.join(name))
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn same_file(a: &Metadata, b: &Metadata) -> bool {
    a.len() == b.len()
        && a.last_write_time() == b.last_write_time()
        && a.creation_time() == b.creation_time()
        && a.file_attributes() == b.file_attributes()
}

pub(crate) fn executable(_: &Metadata) -> bool {
    false
}
pub(crate) fn set_executable(_: &File, _: bool) -> io::Result<()> {
    Ok(())
}
