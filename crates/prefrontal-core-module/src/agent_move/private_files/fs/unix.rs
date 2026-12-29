use super::{io, Entry, File, Kind, Metadata, OsStr, Path};
use rustix::fs::{self, AtFlags, Dir, FileType, Mode, OFlags, RenameFlags};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};

const OPEN: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW);

pub(crate) struct Directory(File);

impl Directory {
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        Ok(Self(
            fs::open(path, OPEN | OFlags::DIRECTORY, Mode::empty())?.into(),
        ))
    }

    pub(crate) fn child(&self, name: &OsStr) -> io::Result<Self> {
        Ok(Self(
            fs::openat(&self.0, name, OPEN | OFlags::DIRECTORY, Mode::empty())?.into(),
        ))
    }

    pub(crate) fn entries(&self) -> io::Result<impl Iterator<Item = io::Result<Entry>> + '_> {
        Ok(Dir::read_from(&self.0)?.filter_map(|entry| {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => return Some(Err(error.into())),
            };
            let name = entry.file_name().to_bytes();
            if matches!(name, b"." | b"..") {
                return None;
            }
            let name = OsStr::from_bytes(name).to_owned();
            let (kind, size) = match fs::statat(&self.0, &name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => (
                    match FileType::from_raw_mode(stat.st_mode) {
                        FileType::RegularFile => Kind::File,
                        FileType::Directory => Kind::Directory,
                        _ => Kind::Other,
                    },
                    stat.st_size as u64,
                ),
                Err(rustix::io::Errno::NOENT) => (Kind::Other, 0),
                Err(error) => return Some(Err(error.into())),
            };
            Some(Ok(Entry { name, kind, size }))
        }))
    }

    pub(crate) fn file(&self, name: &OsStr) -> io::Result<File> {
        let file: File = fs::openat(&self.0, name, OPEN | OFlags::NONBLOCK, Mode::empty())?.into();
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("workspace entry is not a regular file"));
        }
        Ok(file)
    }

    pub(crate) fn new_file(&self, name: &OsStr) -> io::Result<File> {
        Ok(fs::openat(
            &self.0,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::RUSR | Mode::WUSR,
        )?
        .into())
    }

    pub(crate) fn new_dir(&self, name: &OsStr) -> io::Result<Self> {
        fs::mkdirat(&self.0, name, Mode::RUSR | Mode::WUSR | Mode::XUSR)?;
        self.sync()?;
        self.child(name)
    }

    pub(crate) fn exists(&self, name: &OsStr) -> io::Result<bool> {
        super::not_found(fs::statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW).map_err(Into::into))
            .map(|stat| stat.is_some())
    }

    pub(crate) fn rename(&self, from: &OsStr, to: &OsStr) -> io::Result<()> {
        fs::renameat_with(&self.0, from, &self.0, to, RenameFlags::NOREPLACE)?;
        self.sync()
    }

    pub(crate) fn remove_empty(&self, name: &OsStr) -> io::Result<()> {
        fs::unlinkat(&self.0, name, AtFlags::REMOVEDIR)?;
        self.sync()
    }

    pub(crate) fn remove_tree(&self, name: &OsStr) -> io::Result<()> {
        let Some(dir) = super::not_found(self.child(name))? else {
            return Ok(());
        };
        for entry in dir.entries()? {
            let entry = entry?;
            if entry.kind == Kind::Directory {
                dir.remove_tree(&entry.name)?;
            } else {
                fs::unlinkat(&dir.0, &entry.name, AtFlags::empty())?;
            }
        }
        self.remove_empty(name)
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        self.0.sync_all()
    }
}

pub(crate) fn same_file(a: &Metadata, b: &Metadata) -> bool {
    a.dev() == b.dev()
        && a.ino() == b.ino()
        && a.len() == b.len()
        && a.mtime() == b.mtime()
        && a.mtime_nsec() == b.mtime_nsec()
        && a.ctime() == b.ctime()
        && a.ctime_nsec() == b.ctime_nsec()
}

pub(crate) fn executable(meta: &Metadata) -> bool {
    meta.mode() & 0o111 != 0
}

pub(crate) fn set_executable(file: &File, executable: bool) -> io::Result<()> {
    if executable {
        file.set_permissions(std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}
