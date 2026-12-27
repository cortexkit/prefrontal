use super::*;
use std::mem::{offset_of, size_of};
use std::os::windows::{
    ffi::{OsStrExt, OsStringExt},
    fs::OpenOptionsExt,
    io::{AsRawHandle, FromRawHandle},
};
use std::ptr::null;
use windows_sys::Wdk::{
    Foundation::OBJECT_ATTRIBUTES,
    Storage::FileSystem::{
        FileRenameInformationEx, NtCreateFile, NtSetInformationFile, FILE_CREATE,
        FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_IF,
        FILE_OPEN_REPARSE_POINT, FILE_RENAME_INFORMATION, FILE_SYNCHRONOUS_IO_NONALERT,
        NTCREATEFILE_CREATE_DISPOSITION, NTCREATEFILE_CREATE_OPTIONS,
    },
};
use windows_sys::Win32::{
    Foundation::{
        RtlNtStatusToDosError, ERROR_CANT_ACCESS_FILE, ERROR_INVALID_FUNCTION,
        ERROR_INVALID_PARAMETER, ERROR_NOT_SUPPORTED, ERROR_NO_MORE_FILES, UNICODE_STRING,
    },
    Storage::FileSystem::*,
    System::{
        Ioctl::{FSCTL_GET_REPARSE_POINT, FSCTL_SET_REPARSE_POINT},
        SystemServices::IO_REPARSE_TAG_SYMLINK,
        IO::{DeviceIoControl, IO_STATUS_BLOCK},
    },
};

const SHARE: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
const DIR_ACCESS: u32 = FILE_LIST_DIRECTORY | FILE_TRAVERSE | FILE_READ_ATTRIBUTES;
// These OBJECT_ATTRIBUTES and FILE_RENAME_INFORMATION flags are not exposed by windows-sys.
const OBJ_CASE_INSENSITIVE: u32 = 0x40;
const FILE_RENAME_FLAG_REPLACE_IF_EXISTS: u32 = 0x01;
const FILE_RENAME_FLAG_POSIX_SEMANTICS: u32 = 0x02;

pub(super) fn open_root(path: &Path) -> io::Result<File> {
    // Checkout root aliases are trusted configuration, not inputs to the walk.
    let canonical = std::fs::canonicalize(path)
        .map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))?;
    open_directory_path(&canonical).map_err(|error| at_error(path, error))
}

pub(crate) fn open_directory_path(path: &Path) -> io::Result<File> {
    let file = std::fs::OpenOptions::new()
        .access_mode(DIR_ACCESS | SYNCHRONIZE)
        .share_mode(SHARE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    check_kind(&file, Kind::Directory)?;
    Ok(file)
}

fn component(name: &OsStr) -> io::Result<Vec<u16>> {
    platform::path_bytes(name)?;
    let wide: Vec<_> = name.encode_wide().collect();
    if wide.is_empty()
        || name == "."
        || name == ".."
        || wide.iter().any(|c| matches!(*c, 0 | 47 | 58 | 92))
    {
        // A colon would select an alternate data stream instead of a child entry.
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a single file name: empty, `.` or `..`, or containing a slash, backslash, colon or NUL",
        ));
    }
    Ok(wide)
}

fn open_at(
    parent: &File,
    name: &OsStr,
    access: u32,
    disposition: NTCREATEFILE_CREATE_DISPOSITION,
    options: NTCREATEFILE_CREATE_OPTIONS,
) -> io::Result<File> {
    open_at_with_share(parent, name, access, disposition, options, SHARE)
}

fn open_at_with_share(
    parent: &File,
    name: &OsStr,
    access: u32,
    disposition: NTCREATEFILE_CREATE_DISPOSITION,
    options: NTCREATEFILE_CREATE_OPTIONS,
    share: u32,
) -> io::Result<File> {
    let mut name = component(name)?;
    let len = u16::try_from(std::mem::size_of_val(name.as_slice())).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "file name is too long for Windows",
        )
    })?;
    let mut text = UNICODE_STRING {
        Length: len,
        MaximumLength: len,
        Buffer: name.as_mut_ptr(),
    };
    let attrs = OBJECT_ATTRIBUTES {
        Length: size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: parent.as_raw_handle(),
        ObjectName: &mut text,
        Attributes: OBJ_CASE_INSENSITIVE,
        SecurityDescriptor: std::ptr::null_mut(),
        SecurityQualityOfService: std::ptr::null_mut(),
    };
    let mut status_block = IO_STATUS_BLOCK::default();
    let mut handle = std::ptr::null_mut();
    // The single counted component and the parent handle remain live through this synchronous call.
    let status = unsafe {
        NtCreateFile(
            &mut handle,
            access | SYNCHRONIZE,
            &attrs,
            &mut status_block,
            null(),
            FILE_ATTRIBUTE_NORMAL,
            share,
            disposition,
            options | FILE_SYNCHRONOUS_IO_NONALERT | FILE_OPEN_REPARSE_POINT,
            null(),
            0,
        )
    };
    if status < 0 {
        return Err(io::Error::from_raw_os_error(
            unsafe { RtlNtStatusToDosError(status) } as i32,
        ));
    }
    // NtCreateFile returned a new handle; File takes sole ownership of its close.
    Ok(unsafe { File::from_raw_handle(handle) })
}

fn attributes(file: &File) -> io::Result<FILE_ATTRIBUTE_TAG_INFO> {
    let mut info = FILE_ATTRIBUTE_TAG_INFO::default();
    if unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileAttributeTagInfo,
            (&mut info as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(info)
}

fn classify(info: &FILE_ATTRIBUTE_TAG_INFO) -> Kind {
    if info.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        if info.ReparseTag == IO_REPARSE_TAG_SYMLINK {
            Kind::Symlink
        } else {
            Kind::Reparse(info.ReparseTag)
        }
    } else if info.FileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0 {
        Kind::Directory
    } else {
        Kind::File
    }
}

fn check_kind(file: &File, expected: Kind) -> io::Result<()> {
    if classify(&attributes(file)?) != expected {
        return Err(io::Error::other(
            "refused: the entry changed type, or is a link where a folder or file was expected",
        ));
    }
    Ok(())
}

pub(crate) fn ancestor(parent: &File, name: &OsStr) -> io::Result<File> {
    let file = open_at(parent, name, DIR_ACCESS, FILE_OPEN, FILE_DIRECTORY_FILE)?;
    check_kind(&file, Kind::Directory)?;
    Ok(file)
}

pub(super) fn directory(parent: &File, name: &OsStr, path: &Path) -> io::Result<File> {
    if name == "." {
        return parent.try_clone();
    }
    ancestor(parent, name).map_err(|error| {
        at_error(
            path,
            format!("refusing unsafe hydration directory: {error}"),
        )
    })
}

pub(crate) fn mkdir(parent: &File, name: &OsStr) -> io::Result<()> {
    match open_at(parent, name, DIR_ACCESS, FILE_CREATE, FILE_DIRECTORY_FILE) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

/// Open a child for inspection without dereferencing a reparse point.
pub(crate) fn inspect_child(parent: &File, name: &OsStr) -> io::Result<File> {
    let file = open_at(
        parent,
        name,
        FILE_READ_DATA | FILE_READ_ATTRIBUTES,
        FILE_OPEN,
        0,
    )?;
    if matches!(
        classify(&attributes(&file)?),
        Kind::Symlink | Kind::Reparse(_)
    ) {
        return Err(io::Error::from_raw_os_error(ERROR_CANT_ACCESS_FILE as i32));
    }
    Ok(file)
}

pub(crate) fn open_for_rename(parent: &File, name: &OsStr) -> io::Result<File> {
    let file = open_at_with_share(
        parent,
        name,
        FILE_READ_DATA | FILE_READ_ATTRIBUTES | DELETE,
        FILE_OPEN,
        FILE_NON_DIRECTORY_FILE,
        FILE_SHARE_READ,
    )?;
    check_kind(&file, Kind::File)?;
    Ok(file)
}

pub(crate) fn create_regular(parent: &File, name: &OsStr) -> io::Result<File> {
    // Without the right to read attributes, Windows refuses even the file's metadata.
    open_at(
        parent,
        name,
        FILE_GENERIC_WRITE | FILE_READ_ATTRIBUTES | DELETE,
        FILE_CREATE,
        FILE_NON_DIRECTORY_FILE,
    )
}

pub(crate) fn create_private_regular(parent: &File, name: &OsStr) -> io::Result<File> {
    let file = open_at(
        parent,
        name,
        FILE_GENERIC_READ | FILE_GENERIC_WRITE | DELETE | WRITE_DAC,
        FILE_CREATE,
        FILE_NON_DIRECTORY_FILE,
    )?;
    if let Err(error) = crate::private_state::windows::make_private(&file, false) {
        let _ = delete_open_windows_entry(&file);
        return Err(error);
    }
    Ok(file)
}

pub(crate) fn private_child_directory(parent: &File, name: &OsStr) -> io::Result<File> {
    match open_at(
        parent,
        name,
        FILE_GENERIC_READ | FILE_TRAVERSE | WRITE_DAC | DELETE,
        FILE_CREATE,
        FILE_DIRECTORY_FILE,
    ) {
        Ok(file) => {
            if let Err(error) = crate::private_state::windows::make_private(&file, true) {
                let _ = delete_open_windows_entry(&file);
                return Err(error);
            }
            // Retain a traversal handle, not the DELETE handle used to clean up a
            // failed ACL change. A later rename into this directory must be able
            // to open the parent without inheriting that sharing constraint.
            let directory = ancestor(parent, name)?;
            if platform::windows_file_identity(&file)?
                != platform::windows_file_identity(&directory)?
            {
                return Err(io::Error::other(
                    "another folder replaced the private folder while it was being created; refusing to use it",
                ));
            }
            Ok(directory)
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => ancestor(parent, name),
        Err(error) => Err(error),
    }
}

fn open_regular(
    parent: &File,
    name: &OsStr,
    path: &Path,
    access: u32,
    disposition: NTCREATEFILE_CREATE_DISPOSITION,
) -> io::Result<File> {
    let file = open_at(
        parent,
        name,
        access | FILE_READ_ATTRIBUTES,
        disposition,
        FILE_NON_DIRECTORY_FILE,
    )
    .map_err(|error| at_error(path, error))?;
    check_kind(&file, Kind::File).map_err(|error| at_error(path, error))?;
    Ok(file)
}

pub(super) fn read_file(parent: &File, name: &OsStr, path: &Path) -> io::Result<File> {
    open_regular(parent, name, path, FILE_READ_DATA, FILE_OPEN)
}

pub(super) fn sentinel_file(parent: &File, name: &OsStr, path: &Path) -> io::Result<File> {
    open_regular(parent, name, path, FILE_WRITE_DATA, FILE_OPEN_IF)
}

pub(super) struct EntryInfo {
    file: File,
    attributes: FILE_ATTRIBUTE_TAG_INFO,
}

pub(super) fn stat(parent: &File, name: &OsStr) -> io::Result<Option<EntryInfo>> {
    let file = if name == "." {
        parent.try_clone()?
    } else {
        match open_at(parent, name, FILE_READ_ATTRIBUTES, FILE_OPEN, 0) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        }
    };
    let attributes = attributes(&file)?;
    Ok(Some(EntryInfo { file, attributes }))
}

#[derive(serde::Serialize)]
struct WindowsHydrationFingerprint {
    volume: u64,
    file_id: [u8; 16],
    size: u64,
    last_write: i64,
    readonly: bool,
}

impl EntryInfo {
    pub(super) fn kind(&self) -> Option<Kind> {
        Some(classify(&self.attributes))
    }

    pub(super) fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn basic(&self) -> io::Result<FILE_BASIC_INFO> {
        let mut info = FILE_BASIC_INFO::default();
        if unsafe {
            GetFileInformationByHandleEx(
                self.file.as_raw_handle(),
                FileBasicInfo,
                (&mut info as *mut FILE_BASIC_INFO).cast(),
                size_of::<FILE_BASIC_INFO>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(info)
    }

    pub(super) fn fingerprint(&self, kind: &str) -> io::Result<String> {
        let identity = platform::windows_file_identity(&self.file)?;
        let info = self.basic()?;
        let fingerprint = serde_json::to_string(&WindowsHydrationFingerprint {
            volume: identity.volume,
            file_id: identity.id,
            size: self.size()?,
            last_write: info.LastWriteTime,
            readonly: info.FileAttributes & FILE_ATTRIBUTE_READONLY != 0,
        })?;
        Ok(format!("windows-metadata-v1:{kind}:{fingerprint}"))
    }

    pub(super) fn stamp(&self, symlink: bool) -> io::Result<HydrationStamp> {
        const UNIX_EPOCH_IN_FILETIME: i64 = 116_444_736_000_000_000;
        const TICKS_PER_SECOND: i64 = 10_000_000;
        let ticks = self
            .basic()?
            .LastWriteTime
            .checked_sub(UNIX_EPOCH_IN_FILETIME)
            .ok_or_else(|| {
                io::Error::other("Windows reported a file time prefrontal cannot read")
            })?;
        Ok(HydrationStamp {
            size: self.size()?,
            seconds: ticks.div_euclid(TICKS_PER_SECOND),
            nanos: (ticks.rem_euclid(TICKS_PER_SECOND) * 100) as u32,
            symlink,
        })
    }
}

/// Windows fingerprints hold no mode: there is no per-file execute bit to carry.
pub(crate) fn recorded_owner_execute(_: &str) -> Option<bool> {
    None
}

pub(crate) fn names(directory: &File) -> io::Result<Vec<OsString>> {
    const NAME_OFFSET: usize = offset_of!(FILE_ID_BOTH_DIR_INFO, FileName);
    let mut storage = [0u64; 4096];
    let bytes = unsafe {
        std::slice::from_raw_parts_mut(storage.as_mut_ptr().cast::<u8>(), size_of::<[u64; 4096]>())
    };
    let mut class = FileIdBothDirectoryRestartInfo;
    let mut names = Vec::new();
    loop {
        if unsafe {
            GetFileInformationByHandleEx(
                directory.as_raw_handle(),
                class,
                bytes.as_mut_ptr().cast(),
                bytes.len() as u32,
            )
        } == 0
        {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                break;
            }
            return Err(error);
        }
        class = FileIdBothDirectoryInfo;
        let mut entries = &bytes[..];
        loop {
            let invalid = || {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Windows returned a malformed folder listing",
                )
            };
            let read_u32 = |at: usize| -> io::Result<u32> {
                Ok(u32::from_le_bytes(
                    entries
                        .get(at..at + 4)
                        .ok_or_else(invalid)?
                        .try_into()
                        .unwrap(),
                ))
            };
            let next = read_u32(offset_of!(FILE_ID_BOTH_DIR_INFO, NextEntryOffset))? as usize;
            let len = read_u32(offset_of!(FILE_ID_BOTH_DIR_INFO, FileNameLength))? as usize;
            let end = NAME_OFFSET.checked_add(len).ok_or_else(invalid)?;
            if len % 2 != 0
                || end > entries.len()
                || (next != 0 && (next < end || next >= entries.len()))
            {
                return Err(invalid());
            }
            let name: Vec<_> = entries[NAME_OFFSET..end]
                .chunks_exact(2)
                .map(|pair| u16::from_le_bytes([pair[0], pair[1]]))
                .collect();
            let name = OsString::from_wide(&name);
            if name != "." && name != ".." {
                component(&name)?;
                names.push(name);
            }
            if next == 0 {
                break;
            }
            entries = &entries[next..];
        }
    }
    names.sort();
    Ok(names)
}

pub(crate) fn publish(file: &File, parent: &File, name: &OsStr, replace: bool) -> io::Result<()> {
    let name = component(name)?;
    let len = std::mem::size_of_val(name.as_slice());
    let offset = offset_of!(FILE_RENAME_INFORMATION, FileName);
    let bytes = (offset + len + size_of::<u16>()).max(size_of::<FILE_RENAME_INFORMATION>());
    // The structure has a variable-length UTF-16 tail; allocate it with the header's alignment.
    let mut buffer = vec![
        FILE_RENAME_INFORMATION::default();
        bytes.div_ceil(size_of::<FILE_RENAME_INFORMATION>())
    ];
    let header = &mut buffer[0];
    header.Anonymous.Flags = if replace {
        FILE_RENAME_FLAG_REPLACE_IF_EXISTS | FILE_RENAME_FLAG_POSIX_SEMANTICS
    } else {
        0
    };
    header.RootDirectory = parent.as_raw_handle();
    header.FileNameLength = len as u32;
    unsafe {
        let ptr = buffer.as_mut_ptr().cast::<u8>();
        std::ptr::copy_nonoverlapping(name.as_ptr(), ptr.add(offset).cast::<u16>(), name.len());
        ptr.add(offset + len).cast::<u16>().write(0);
        let status = NtSetInformationFile(
            file.as_raw_handle(),
            &mut IO_STATUS_BLOCK::default(),
            ptr.cast(),
            bytes as u32,
            FileRenameInformationEx,
        );
        if status < 0 {
            return Err(io::Error::from_raw_os_error(
                RtlNtStatusToDosError(status) as i32
            ));
        }
    }
    Ok(())
}

pub(crate) fn delete_open_windows_entry(file: &File) -> io::Result<()> {
    let info = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE
            | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS
            | FILE_DISPOSITION_FLAG_IGNORE_READONLY_ATTRIBUTE,
    };
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfoEx,
            (&info as *const FILE_DISPOSITION_INFO_EX).cast(),
            size_of::<FILE_DISPOSITION_INFO_EX>() as u32,
        )
    } != 0
    {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if !matches!(error.raw_os_error(), Some(e) if e == ERROR_INVALID_FUNCTION as i32 || e == ERROR_INVALID_PARAMETER as i32 || e == ERROR_NOT_SUPPORTED as i32)
    {
        return Err(error);
    }
    // Older filesystems may only support delete-on-close; never retry by pathname.
    let info = FILE_DISPOSITION_INFO { DeleteFile: true };
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfo,
            (&info as *const FILE_DISPOSITION_INFO).cast(),
            size_of::<FILE_DISPOSITION_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn unlink(parent: &File, name: &OsStr, _: bool) -> io::Result<()> {
    let file = open_at(parent, name, DELETE, FILE_OPEN, 0)?;
    delete_open_windows_entry(&file)
}

pub(super) fn remove_directory(parent: &File, name: &OsStr, path: &Path) -> io::Result<()> {
    remove_directory_if(parent, name, path, |_| Ok(true)).map(drop)
}

pub(super) fn remove_directory_if(
    parent: &File,
    name: &OsStr,
    path: &Path,
    eligible: impl FnOnce(&File) -> io::Result<bool>,
) -> io::Result<bool> {
    let file = open_at(
        parent,
        name,
        DIR_ACCESS | DELETE,
        FILE_OPEN,
        FILE_DIRECTORY_FILE,
    )
    .and_then(|file| {
        check_kind(&file, Kind::Directory)?;
        Ok(file)
    })
    .map_err(|error| at_error(path, error))?;
    if !eligible(&file)? {
        return Ok(false);
    }
    remove_children(&file, path)?;
    delete_open_windows_entry(&file).map_err(|error| at_error(path, error))?;
    Ok(true)
}

pub(super) fn populate_directory(
    dst: &File,
    temp: &OsStr,
    destination_name: &OsStr,
    destination: &Path,
    populate: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<()> {
    let output = open_at(dst, temp, DIR_ACCESS, FILE_CREATE, FILE_DIRECTORY_FILE)
        .map_err(|error| at_error(&destination.with_file_name(temp), error))?;
    let temp_path = destination.with_file_name(temp);
    if let Err(error) = populate(&output) {
        let _ = remove_children(&output, &temp_path);
        let _ = open_temp_for_delete(dst, temp, &output)
            .and_then(|file| delete_open_windows_entry(&file));
        return Err(error);
    }
    // A DELETE handle blocks child renames; acquire it after the last child is published.
    let rename = open_temp_for_delete(dst, temp, &output).map_err(|error| {
        at_error(
            destination,
            format!("could not reopen the copied folder to publish it: {error}"),
        )
    })?;
    drop(output);
    if let Err(error) = publish(&rename, dst, destination_name, false) {
        let _ = remove_children(&rename, &temp_path);
        let _ = delete_open_windows_entry(&rename);
        return Err(at_error(
            destination,
            format!("could not move the copied folder into place: {error}"),
        ));
    }
    Ok(())
}

fn open_temp_for_delete(parent: &File, name: &OsStr, original: &File) -> io::Result<File> {
    let file = open_at(
        parent,
        name,
        DIR_ACCESS | DELETE,
        FILE_OPEN,
        FILE_DIRECTORY_FILE,
    )?;
    // Match the two live handles before using the new one. A replacement at the
    // temporary name must never become the object we publish or delete.
    if platform::windows_file_identity(original)? != platform::windows_file_identity(&file)? {
        return Err(io::Error::other(
            "refused: the temporary folder was replaced by something else before it was published",
        ));
    }
    check_kind(&file, Kind::Directory)?;
    Ok(file)
}

pub(in crate::worktree) fn copy_file(
    src: &File,
    name: &OsStr,
    source: &Path,
    dst: &File,
    destination_name: &OsStr,
    destination: &Path,
    _strategy: HydrationStrategy,
    mode: FileCopy<'_>,
) -> io::Result<bool> {
    let mut input = read_file(src, name, source)?;
    mode.check_input_size(&input)?;
    let refresh = mode.refresh();
    match entry_kind(dst, destination_name, destination)? {
        Some(Kind::File) if !mode.replace() => return Ok(false),
        Some(Kind::File) | None => {}
        Some(_) => {
            return Err(at_error(
                destination,
                "refusing non-regular merge destination",
            ));
        }
    }
    let temp = temp_name(destination_name);
    let mut output = open_regular(
        dst,
        &temp,
        &destination.with_file_name(&temp),
        FILE_WRITE_DATA | FILE_WRITE_ATTRIBUTES | DELETE,
        FILE_CREATE,
    )?;
    let mut published = false;
    let result = (|| {
        #[cfg(test)]
        HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow_mut() += 1);
        let bytes = mode.copy_bytes(&mut input, &mut output).map_err(|error| {
            if over_limit_size(&error).is_some() {
                error
            } else {
                io::Error::new(
                    error.kind(),
                    format!("could not copy the file contents: {error}"),
                )
            }
        })?;
        set_readonly(&output, input.metadata()?.permissions().readonly()).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("could not set the read-only attribute: {error}"),
            )
        })?;
        crate::tracked_io::credit(
            crate::tracked_io::hydration_domain(destination),
            "",
            bytes,
            0,
        );
        if let Some((expected, size)) = refresh {
            let current = read_file(dst, destination_name, destination)
                .ok()
                .and_then(|file| file_digest(file, size));
            if current.as_deref() != Some(expected) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    FOLLOW_UP_INPUT_CHANGED,
                ));
            }
        }
        match publish(&output, dst, destination_name, mode.replace()) {
            Ok(()) => {
                published = true;
                Ok(true)
            }
            Err(error)
                if !mode.replace()
                    && error.kind() == io::ErrorKind::AlreadyExists
                    && entry_kind(dst, destination_name, destination)? == Some(Kind::File) =>
            {
                Ok(false)
            }
            Err(error) => Err(io::Error::new(
                error.kind(),
                format!("could not move the copied file into place: {error}"),
            )),
        }
    })();
    if !published {
        let cleanup = delete_open_windows_entry(&output);
        result
            .and_then(|copied| cleanup.map(|()| copied))
            .map_err(|error| file_copy_error(destination, error))
    } else {
        result
    }
}

fn set_readonly(file: &File, readonly: bool) -> io::Result<()> {
    let mut attrs = attributes(file)?.FileAttributes;
    if readonly {
        attrs = (attrs & !FILE_ATTRIBUTE_NORMAL) | FILE_ATTRIBUTE_READONLY;
    } else {
        attrs &= !FILE_ATTRIBUTE_READONLY;
        if attrs == 0 {
            attrs = FILE_ATTRIBUTE_NORMAL;
        }
    }
    let info = FILE_BASIC_INFO {
        FileAttributes: attrs,
        ..Default::default()
    };
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileBasicInfo,
            (&info as *const FILE_BASIC_INFO).cast(),
            size_of::<FILE_BASIC_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

struct SymbolicLink {
    reparse_data: Vec<u8>,
    target: OsString,
    directory: bool,
}

fn read_symbolic_link(parent: &File, name: &OsStr) -> io::Result<SymbolicLink> {
    let file = open_at(parent, name, FILE_READ_ATTRIBUTES, FILE_OPEN, 0)?;
    let attributes = attributes(&file)?;
    if classify(&attributes) != Kind::Symlink {
        return Err(io::Error::other(
            "expected a symbolic link but found another kind of entry",
        ));
    }
    let mut data = vec![0u8; 16 * 1024];
    let mut returned = 0u32;
    if unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_GET_REPARSE_POINT,
            null(),
            0,
            data.as_mut_ptr().cast(),
            data.len() as u32,
            &mut returned,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "the symbolic link's target data is malformed",
        )
    };
    if !(20..=data.len()).contains(&(returned as usize)) {
        return Err(invalid());
    }
    data.truncate(returned as usize);
    // Keep the original substitute name, print name, and relative flag in the copied buffer.
    let read_u16 = |at: usize| u16::from_le_bytes([data[at], data[at + 1]]) as usize;
    if u32::from_le_bytes(data[..4].try_into().unwrap()) != IO_REPARSE_TAG_SYMLINK
        || read_u16(4) + 8 != data.len()
    {
        return Err(invalid());
    }
    let target_at = |at: usize| -> io::Result<OsString> {
        let (start, len) = (read_u16(at), read_u16(at + 2));
        if (start | len) % 2 != 0 {
            return Err(invalid());
        }
        let wide: Vec<_> = data
            .get(20 + start..20 + start + len)
            .ok_or_else(invalid)?
            .chunks_exact(2)
            .map(|pair| u16::from_le_bytes([pair[0], pair[1]]))
            .collect();
        let target = OsString::from_wide(&wide);
        platform::path_bytes(&target)?;
        Ok(target)
    };
    let substitute = target_at(8)?;
    let printed = target_at(12)?;
    let target = if printed.is_empty() {
        substitute
    } else {
        printed
    };
    Ok(SymbolicLink {
        directory: attributes.FileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0,
        reparse_data: data,
        target,
    })
}

pub(super) fn link_target(parent: &File, name: &OsStr) -> io::Result<OsString> {
    Ok(read_symbolic_link(parent, name)?.target)
}

pub(super) fn copy_symlink(
    src: &File,
    name: &OsStr,
    source: &Path,
    dst: &File,
    destination_name: &OsStr,
    destination: &Path,
) -> io::Result<LinkCopy> {
    let link = read_symbolic_link(src, name).map_err(|error| at_error(source, error))?;
    publish_symlink(&link, dst, destination_name, destination)
}

fn publish_symlink(
    link: &SymbolicLink,
    dst: &File,
    destination_name: &OsStr,
    destination: &Path,
) -> io::Result<LinkCopy> {
    if entry_kind(dst, destination_name, destination)?.is_some() {
        return Ok(LinkCopy::Existing);
    }
    let temp = temp_name(destination_name);
    let options = if link.directory {
        FILE_DIRECTORY_FILE
    } else {
        FILE_NON_DIRECTORY_FILE
    };
    let file = open_at(
        dst,
        &temp,
        FILE_WRITE_DATA | FILE_WRITE_ATTRIBUTES | DELETE,
        FILE_CREATE,
        options,
    )
    .map_err(|error| at_error(destination, error))?;
    if let Err(reason) = set_reparse_point(&file, &link.reparse_data) {
        delete_open_windows_entry(&file).map_err(|error| at_error(destination, error))?;
        return Ok(LinkCopy::Omitted(format!(
            "not copied: Windows refused to create the symbolic link (it needs Developer Mode or the symbolic-link privilege): {reason}"
        )));
    }
    if let Err(error) = publish(&file, dst, destination_name, false) {
        delete_open_windows_entry(&file).map_err(|error| at_error(destination, error))?;
        return Err(at_error(destination, error));
    }
    Ok(LinkCopy::Copied)
}

fn set_reparse_point(file: &File, data: &[u8]) -> io::Result<()> {
    let mut returned = 0u32;
    if unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_SET_REPARSE_POINT,
            data.as_ptr().cast(),
            data.len() as u32,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
pub fn junction_for_test(target: &Path, link: &Path) {
    use windows_sys::Win32::System::SystemServices::IO_REPARSE_TAG_MOUNT_POINT;
    let target = target.canonicalize().unwrap();
    let target = target.to_str().unwrap().strip_prefix(r"\\?\").unwrap();
    let substitute: Vec<_> = format!(r"\??\{target}").encode_utf16().collect();
    let target: Vec<_> = target.encode_utf16().collect();
    let data = reparse_buffer(IO_REPARSE_TAG_MOUNT_POINT, &substitute, &target, None);
    let root = Root::open(link.parent().unwrap()).unwrap();
    let directory = open_at(
        &root.directory,
        link.file_name().unwrap(),
        FILE_WRITE_DATA,
        FILE_CREATE,
        FILE_DIRECTORY_FILE,
    )
    .unwrap();
    set_reparse_point(&directory, &data).unwrap();
}

#[cfg(test)]
pub(super) fn relative_symlink_for_test(
    root: &Root,
    name: &str,
    target: &str,
) -> io::Result<LinkCopy> {
    const SYMLINK_FLAG_RELATIVE: u32 = 1;
    let wide: Vec<_> = target.encode_utf16().collect();
    let link = SymbolicLink {
        reparse_data: reparse_buffer(
            IO_REPARSE_TAG_SYMLINK,
            &wide,
            &wide,
            Some(SYMLINK_FLAG_RELATIVE),
        ),
        target: OsString::from(target),
        directory: false,
    };
    publish_symlink(
        &link,
        &root.directory,
        OsStr::new(name),
        &root.path.join(name),
    )
}

#[cfg(any(test, feature = "test-support"))]
fn reparse_buffer(
    tag: u32,
    substitute: &[u16],
    print: &[u16],
    symlink_flags: Option<u32>,
) -> Vec<u8> {
    let substitute_len = (2 * substitute.len()) as u16;
    let print_len = (2 * print.len()) as u16;
    let len = 12 + substitute_len + print_len + if symlink_flags.is_some() { 4 } else { 0 };
    let mut data = Vec::new();
    data.extend(tag.to_le_bytes());
    data.extend(len.to_le_bytes());
    data.extend(0u16.to_le_bytes());
    data.extend(0u16.to_le_bytes());
    data.extend(substitute_len.to_le_bytes());
    data.extend((substitute_len + 2).to_le_bytes());
    data.extend(print_len.to_le_bytes());
    if let Some(flags) = symlink_flags {
        data.extend(flags.to_le_bytes());
    }
    for c in substitute
        .iter()
        .copied()
        .chain([0])
        .chain(print.iter().copied())
        .chain([0])
    {
        data.extend(c.to_le_bytes());
    }
    data
}
