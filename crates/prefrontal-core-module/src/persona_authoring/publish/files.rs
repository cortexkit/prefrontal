#[cfg(unix)]
use std::fs::File;
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};

use prefrontal_core_store::local_persona::release::ReleaseIntent;
use subc_protocol::ErrorBody;

use super::{
    changelog,
    manifest::{content_hash, version_exists},
};

pub(super) fn path(intent: &ReleaseIntent) -> &Path {
    Path::new(
        intent.plan.reply["path"]
            .as_str()
            .expect("release reply has a path"),
    )
}

fn temporary(intent: &ReleaseIntent) -> PathBuf {
    path(intent).with_file_name(format!(".prepare-{}", intent.plan.files.version))
}

fn package_slug(intent: &ReleaseIntent) -> &str {
    intent.name.split_once('/').expect("scoped release name").1
}

pub(super) fn put(intent: &ReleaseIntent) -> Result<(), ErrorBody> {
    let target = path(intent);
    let exists = || version_exists(&intent.name, &intent.plan.files.version);
    if present(target).map_err(io_error)? {
        return if matches(intent).map_err(io_error)? {
            Ok(())
        } else {
            Err(exists())
        };
    }
    let tmp = temporary(intent);
    let files = &intent.plan.files;
    fs::create_dir_all(target.parent().expect("release folder has a parent")).map_err(io_error)?;
    fs::create_dir(&tmp).map_err(io_error)?;
    let package = tmp.join(package_slug(intent));
    fs::create_dir(&package).map_err(io_error)?;
    write_file(&package.join("ck.json"), files.manifest.as_bytes()).map_err(io_error)?;
    write_file(&package.join("PROMPT.md"), files.prompt.as_bytes()).map_err(io_error)?;
    if !files.changelog.is_empty() {
        let text = changelog::text(&files.changelog);
        write_file(&package.join(changelog::FILE), text.as_bytes()).map_err(io_error)?;
    }
    sync_directory(&package).map_err(io_error)?;
    sync_directory(&tmp).map_err(io_error)?;
    match rename_new(&tmp, target) {
        Ok(()) => Ok(()),
        Err(_) if present(target).map_err(io_error)? => {
            if matches(intent).map_err(io_error)? {
                Ok(())
            } else {
                Err(exists())
            }
        }
        Err(error) => Err(io_error(error)),
    }
}

pub(super) fn matches(intent: &ReleaseIntent) -> io::Result<bool> {
    let target = path(intent);
    let files = &intent.plan.files;
    let metadata = match fs::symlink_metadata(target) {
        Ok(metadata) => metadata,
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    if !metadata.is_dir() {
        return Ok(false);
    }
    let mut packages = fs::read_dir(target)?;
    let Some(package) = packages.next().transpose()? else {
        return Ok(false);
    };
    if package.file_name() != package_slug(intent)
        || !package.file_type()?.is_dir()
        || packages.next().transpose()?.is_some()
    {
        return Ok(false);
    }
    let package = package.path();
    let (mut has_manifest, mut has_prompt, mut has_changelog) = (false, false, false);
    for entry in fs::read_dir(&package)? {
        match entry?.file_name().to_str() {
            Some("ck.json") => has_manifest = true,
            Some("PROMPT.md") => has_prompt = true,
            Some(changelog::FILE) => has_changelog = true,
            _ => return Ok(false),
        }
    }
    if !has_manifest || !has_prompt || has_changelog == files.changelog.is_empty() {
        return Ok(false);
    }
    let mut content = intent.plan.reply["preview"].clone();
    content
        .as_object_mut()
        .expect("release preview is a manifest")
        .remove("version");
    Ok(
        content_hash(&content, &files.prompt) == intent.plan.content_hash
            && identical(&package.join("ck.json"), files.manifest.as_bytes())?
            && identical(&package.join("PROMPT.md"), files.prompt.as_bytes())?
            && (!has_changelog
                || identical(
                    &package.join(changelog::FILE),
                    changelog::text(&files.changelog).as_bytes(),
                )?),
    )
}

fn identical(path: &Path, expected: &[u8]) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && metadata.len() == expected.len() as u64 => {
            Ok(fs::read(path)? == expected)
        }
        Ok(_) => Ok(false),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn present(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) fn discard_temporary(intent: &ReleaseIntent) -> io::Result<()> {
    match fs::remove_dir_all(temporary(intent)) {
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Ok(())
        }
        result => result,
    }
}

pub(super) fn sync_parent(intent: &ReleaseIntent) -> io::Result<()> {
    sync_directory(path(intent).parent().expect("release folder has a parent"))
}

fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    return File::open(path)?.sync_all();
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn write_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

// Renaming must not replace an existing empty directory, either.
fn rename_new(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::{ffi::CString, os::unix::ffi::OsStrExt};

        let from = CString::new(from.as_os_str().as_bytes())?;
        let to = CString::new(to.as_os_str().as_bytes())?;
        // The C strings outlive the syscall and both paths use the same parent.
        #[cfg(target_os = "linux")]
        let result = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                from.as_ptr(),
                libc::AT_FDCWD,
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        #[cfg(target_os = "macos")]
        let result = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    fs::rename(from, to)
}

pub(super) fn io_error(error: io::Error) -> ErrorBody {
    tracing::error!(%error, "persona release folder operation failed");
    ErrorBody::new(
        "release_io_error",
        "The release folder couldn't be written. Check free disk space and try again.",
    )
}
