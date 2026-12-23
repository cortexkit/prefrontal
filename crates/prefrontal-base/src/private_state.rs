//! Owner-only filesystem primitives for state owned by the core module.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

/// Create a private directory tree and ensure its final directory is owner-only.
/// Existing ancestors are left alone; callers choose the exact state directory
/// whose permissions this module owns.
pub fn create_private_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

        let mut builder = fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(path)?;
        let metadata = fs::symlink_metadata(path)?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "private state path is not a real directory: {}",
                    path.display()
                ),
            ));
        }
        if metadata.permissions().mode() & 0o777 != 0o700 {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        windows::create_private_dir(path)
    }
    #[cfg(not(any(unix, windows)))]
    {
        fs::create_dir_all(path)
    }
}

/// Secure the controller directory and then its spool, whose owner must match SQLite's.
/// The paths must be absolute. For each directory, `after_inspection` runs before
/// reopening it to set its access-control list.
#[cfg(windows)]
pub fn secure_spool_directories(
    sqlite: &Path,
    directories: [&Path; 2],
    after_inspection: impl FnMut(&Path),
) -> io::Result<()> {
    windows::secure_spool_directories(sqlite, directories, after_inspection)
}

/// Open or create a private state file without truncating its existing content.
/// New files are born as 0600, then an existing loose mode is tightened too.
pub fn open_private_file(path: &Path) -> io::Result<File> {
    open_private_file_with(path, false, true, false)
}

/// Open an existing private state file without creating it or truncating it.
pub fn open_existing_private_file(path: &Path) -> io::Result<File> {
    open_private_file_with(path, false, false, false)
}

/// Create a new private state file, refusing to replace an existing path.
pub fn create_new_private_file(path: &Path) -> io::Result<File> {
    open_private_file_with(path, true, true, false)
}

/// Open a private append-only state file, creating it if needed.
pub fn open_private_append(path: &Path) -> io::Result<File> {
    open_private_file_with(path, false, true, true)
}

fn open_private_file_with(
    path: &Path,
    create_new: bool,
    create: bool,
    append: bool,
) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        create_private_dir(parent)?;
    }
    if let Ok(metadata) = fs::symlink_metadata(path) {
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "private state path is not a regular file: {}",
                    path.display()
                ),
            ));
        }
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true).append(append);
    if create_new {
        options.create_new(true);
    } else if create {
        options.create(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        options.mode(0o600);
        let file = options.open(path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        Ok(file)
    }
    #[cfg(windows)]
    {
        windows::open_private_file(options, path, append)
    }
    #[cfg(not(any(unix, windows)))]
    {
        options.open(path)
    }
}

/// Replace a state file's bytes while enforcing its private mode.
pub fn write_private_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_private_file_attributed(
        prefrontal_core::write_ledger::Domain::Other,
        "",
        path,
        bytes,
    )
}

pub fn write_private_file_attributed(
    domain: prefrontal_core::write_ledger::Domain,
    scope: &str,
    path: &Path,
    bytes: &[u8],
) -> io::Result<()> {
    let mut file = open_private_file(path)?;
    file.set_len(0)?;
    file.write_all(bytes)?;
    prefrontal_core::write_ledger::credit(domain, scope, bytes.len() as u64, bytes.len() as u64);
    Ok(())
}

/// Publish a complete state file atomically, with an owner-only temporary inode.
pub fn write_private_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_private_atomic_attributed(
        prefrontal_core::write_ledger::Domain::Other,
        "",
        path,
        bytes,
    )
}

pub fn write_private_atomic_attributed(
    domain: prefrontal_core::write_ledger::Domain,
    scope: &str,
    path: &Path,
    bytes: &[u8],
) -> io::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);

    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "private state file has no parent",
        )
    })?;
    create_private_dir(parent)?;
    let temporary = path.with_extension(format!(
        "private-tmp-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let result = (|| {
        let mut file = create_new_private_file(&temporary)?;
        file.write_all(bytes)?;
        prefrontal_core::write_ledger::credit(
            domain,
            scope,
            bytes.len() as u64,
            bytes.len() as u64,
        );
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

/// Publish a synced file under a new name in the same private directory.
/// Windows does not support opening a directory as a regular file for fsync.
#[cfg(windows)]
pub fn move_file_write_through(temporary: &Path, destination: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{MoveFileExW, MOVEFILE_WRITE_THROUGH};

    if temporary.parent() != destination.parent()
        || temporary.file_name().is_none()
        || destination.file_name().is_none()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected sibling files",
        ));
    }
    // Both names are in the same directory. Use its verbatim path so the Win32 call
    // accepts the same long paths as Rust's filesystem calls.
    let directory = destination
        .parent()
        .expect("destination directory")
        .canonicalize()?;
    let wide_path = |path: &Path| {
        directory
            .join(path.file_name().expect("sibling file name"))
            .as_os_str()
            .encode_wide()
            .chain([0])
            .collect::<Vec<u16>>()
    };
    let temporary = wide_path(temporary);
    let destination = wide_path(destination);
    if [&temporary, &destination]
        .iter()
        .any(|name| name[..name.len() - 1].contains(&0))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "embedded NUL in file path",
        ));
    }
    // NTFS journals the rename metadata, and write-through returns after the move is
    // on disk. Omit MOVEFILE_REPLACE_EXISTING to preserve a competing publication.
    // SAFETY: Both paths are null-terminated UTF-16 and live throughout the call.
    if unsafe {
        MoveFileExW(
            temporary.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_WRITE_THROUGH,
        )
    } == 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(windows)]
pub(crate) mod windows {
    use super::*;
    use crate::worktree::platform::{windows_file_identity, WindowsFileIdentity};
    use std::mem::size_of;
    use std::os::windows::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    };
    use std::ptr::{null, null_mut};
    use windows_sys::Win32::{
        Foundation::{
            LocalFree, ERROR_CALL_NOT_IMPLEMENTED, ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER,
            ERROR_NOT_SUPPORTED, ERROR_SUCCESS,
        },
        Security::{
            AclSizeInformation,
            Authorization::{
                GetSecurityInfo, SetEntriesInAclW, SetSecurityInfo, EXPLICIT_ACCESS_W, SET_ACCESS,
                SE_FILE_OBJECT, TRUSTEE_IS_SID, TRUSTEE_IS_USER,
            },
            EqualSid, GetAce, GetAclInformation, GetSecurityDescriptorControl, GetTokenInformation,
            InitializeSecurityDescriptor, SetSecurityDescriptorControl, SetSecurityDescriptorDacl,
            TokenUser, ACCESS_ALLOWED_ACE, ACE_HEADER, ACL, ACL_SIZE_INFORMATION,
            CONTAINER_INHERIT_ACE, DACL_SECURITY_INFORMATION, OBJECT_INHERIT_ACE,
            OWNER_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION, PSID,
            SECURITY_ATTRIBUTES, SECURITY_DESCRIPTOR, SE_DACL_PROTECTED, TOKEN_QUERY, TOKEN_USER,
        },
        Storage::FileSystem::{
            CreateDirectoryW, GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
            FILE_ALL_ACCESS, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_READ,
            FILE_GENERIC_WRITE, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE,
            FILE_WRITE_DATA, READ_CONTROL, WRITE_DAC,
        },
        System::{
            SystemServices::{ACCESS_ALLOWED_ACE_TYPE, SECURITY_DESCRIPTOR_REVISION},
            Threading::{GetCurrentProcess, OpenProcessToken},
        },
    };

    const DIRECTORY_INHERITANCE: u32 = OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE;

    pub(super) fn create_private_dir(path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)?;
        // Setting inheritable entries can require reading the directory's children.
        let file = OpenOptions::new()
            .access_mode(FILE_GENERIC_READ | WRITE_DAC)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        make_private(&file, true)
    }

    pub(super) fn open_private_file(
        mut options: OpenOptions,
        path: &Path,
        append: bool,
    ) -> io::Result<File> {
        let write = if append {
            FILE_GENERIC_WRITE & !FILE_WRITE_DATA
        } else {
            FILE_GENERIC_WRITE
        };
        let file = options
            .access_mode(FILE_GENERIC_READ | write | WRITE_DAC)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        make_private(&file, false)?;
        Ok(file)
    }

    pub(crate) fn make_private(file: &File, directory: bool) -> io::Result<()> {
        let attributes = file.metadata()?.file_attributes();
        if attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
            || (attributes & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "private state must be a real folder or file, not a link, junction or other reparse point",
            ));
        }
        let user = CurrentUser::read()?;
        let inheritance = if directory { DIRECTORY_INHERITANCE } else { 0 };
        replace_dacl(
            file,
            &[access_entry(user.sid(), FILE_ALL_ACCESS, inheritance)],
        )
    }

    pub(super) fn secure_spool_directories(
        sqlite: &Path,
        directories: [&Path; 2],
        mut after_inspection: impl FnMut(&Path),
    ) -> io::Result<()> {
        let sqlite_file = open_for_inspection(sqlite, 0)?;
        check_type(&sqlite_file, sqlite, false)?;
        let sqlite_owner = security(&sqlite_file, OWNER_SECURITY_INFORMATION)?;
        let user = CurrentUser::read()?;
        // Keep repaired directories open without delete sharing so they cannot be replaced
        // while their descendants are checked.
        let mut checked = Vec::with_capacity(directories.len());
        for path in directories {
            let first = match open_for_inspection(path, 0) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    match create_spool_directory(path, &user) {
                        Ok(()) => {}
                        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                        Err(error) => return Err(error),
                    }
                    open_for_inspection(path, 0)?
                }
                Err(error) => return Err(error),
            };
            let expected = inspect_spool(&first, path, &sqlite_owner, None)?;
            drop(first);
            after_inspection(path);

            let repair = open_for_inspection(path, FILE_GENERIC_READ | WRITE_DAC)?;
            if inspect_spool(&repair, path, &sqlite_owner, None)? != expected {
                return Err(invalid_spool_directory(path));
            }
            replace_dacl(
                &repair,
                &[access_entry(
                    user.sid(),
                    FILE_ALL_ACCESS,
                    DIRECTORY_INHERITANCE,
                )],
            )?;

            let current = open_for_inspection(path, 0)?;
            if inspect_spool(&current, path, &sqlite_owner, Some(&user))? != expected {
                return Err(invalid_spool_directory(path));
            }
            checked.push(repair);
        }
        Ok(())
    }

    fn open_for_inspection(path: &Path, extra_access: u32) -> io::Result<File> {
        OpenOptions::new()
            .access_mode(READ_CONTROL | FILE_READ_ATTRIBUTES | extra_access)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
    }

    fn check_type(file: &File, path: &Path, directory: bool) -> io::Result<()> {
        let attributes = file.metadata()?.file_attributes();
        if attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
            || (attributes & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        {
            return Err(invalid_spool_directory(path));
        }
        Ok(())
    }

    fn invalid_spool_directory(path: &Path) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "daemon campaign spool path {} is not a private controller directory",
                prefrontal_process::strip_windows_verbatim_prefix(path).display()
            ),
        )
    }

    #[derive(PartialEq, Eq)]
    enum SpoolIdentity {
        Full(WindowsFileIdentity),
        Legacy { volume: u32, index: u64 },
    }

    fn spool_identity(file: &File) -> io::Result<SpoolIdentity> {
        match windows_file_identity(file) {
            Ok(identity) => return Ok(SpoolIdentity::Full(identity)),
            Err(error) => match error.raw_os_error().map(|code| code as u32) {
                Some(
                    ERROR_INVALID_FUNCTION
                    | ERROR_NOT_SUPPORTED
                    | ERROR_INVALID_PARAMETER
                    | ERROR_CALL_NOT_IMPLEMENTED,
                ) => {}
                _ => return Err(error),
            },
        }
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // SAFETY: the handle stays open and the output has the expected type and size.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(SpoolIdentity::Legacy {
            volume: info.dwVolumeSerialNumber,
            index: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
        })
    }

    fn inspect_spool(
        file: &File,
        path: &Path,
        sqlite_owner: &FileSecurity,
        private_to: Option<&CurrentUser>,
    ) -> io::Result<SpoolIdentity> {
        check_type(file, path, true)?;
        let flags =
            OWNER_SECURITY_INFORMATION | private_to.map_or(0, |_| DACL_SECURITY_INFORMATION);
        let actual = security(file, flags)?;
        // SAFETY: both SIDs belong to the live security descriptors and are non-null.
        if actual.owner.is_null()
            || sqlite_owner.owner.is_null()
            || unsafe { EqualSid(actual.owner, sqlite_owner.owner) } == 0
        {
            return Err(invalid_spool_directory(path));
        }
        if let Some(user) = private_to {
            if !actual.has_private_directory_dacl(user)? {
                return Err(invalid_spool_directory(path));
            }
        }
        spool_identity(file)
    }

    struct FileSecurity {
        descriptor: LocalAllocation,
        owner: PSID,
        dacl: *mut ACL,
    }

    fn security(file: &File, flags: u32) -> io::Result<FileSecurity> {
        let (mut owner, mut dacl, mut descriptor) = (null_mut(), null_mut(), null_mut());
        // SAFETY: the handle stays open and the requested outputs are writable.
        check_status(unsafe {
            GetSecurityInfo(
                file.as_raw_handle(),
                SE_FILE_OBJECT,
                flags,
                &mut owner,
                null_mut(),
                &mut dacl,
                null_mut(),
                &mut descriptor,
            )
        })?;
        Ok(FileSecurity {
            descriptor: LocalAllocation(descriptor),
            owner,
            dacl,
        })
    }

    impl FileSecurity {
        fn has_private_directory_dacl(&self, user: &CurrentUser) -> io::Result<bool> {
            if self.dacl.is_null() {
                return Ok(false);
            }
            let (mut control, mut revision) = (0, 0);
            let mut info = ACL_SIZE_INFORMATION::default();
            // SAFETY: the live descriptor owns the DACL, and the outputs have the expected sizes.
            if unsafe {
                GetSecurityDescriptorControl(self.descriptor.0, &mut control, &mut revision) == 0
                    || GetAclInformation(
                        self.dacl,
                        (&mut info as *mut ACL_SIZE_INFORMATION).cast(),
                        size_of::<ACL_SIZE_INFORMATION>() as u32,
                        AclSizeInformation,
                    ) == 0
            } {
                return Err(io::Error::last_os_error());
            }
            if control & SE_DACL_PROTECTED == 0 || info.AceCount != 1 {
                return Ok(false);
            }
            let mut raw = null_mut();
            // SAFETY: the DACL has one entry, and `raw` is writable.
            if unsafe { GetAce(self.dacl, 0, &mut raw) } == 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: GetAce returned a valid ACE, and an access-allowed ACE has an inline SID.
            unsafe {
                if u32::from((*raw.cast::<ACE_HEADER>()).AceType) != ACCESS_ALLOWED_ACE_TYPE {
                    return Ok(false);
                }
                let ace = &*raw.cast::<ACCESS_ALLOWED_ACE>();
                Ok(u32::from(ace.Header.AceFlags) == DIRECTORY_INHERITANCE
                    && ace.Mask == FILE_ALL_ACCESS
                    && EqualSid(
                        std::ptr::addr_of!(ace.SidStart).cast_mut().cast(),
                        user.sid(),
                    ) != 0)
            }
        }
    }

    fn create_spool_directory(path: &Path, user: &CurrentUser) -> io::Result<()> {
        let mut path = path.as_os_str().encode_wide().collect::<Vec<_>>();
        if path.contains(&0) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        path.push(0);
        let acl = new_dacl(&[access_entry(
            user.sid(),
            FILE_ALL_ACCESS,
            DIRECTORY_INHERITANCE,
        )])?;
        let mut descriptor = SECURITY_DESCRIPTOR::default();
        let descriptor = (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast();
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        // SAFETY: the initialized descriptor, ACL, attributes and terminated path live through mkdir.
        // Supplying the DACL at creation leaves no interval with the parent's permissive ACL.
        if unsafe {
            InitializeSecurityDescriptor(descriptor, SECURITY_DESCRIPTOR_REVISION) == 0
                || SetSecurityDescriptorDacl(descriptor, 1, acl.0.cast(), 0) == 0
                || SetSecurityDescriptorControl(descriptor, SE_DACL_PROTECTED, SE_DACL_PROTECTED)
                    == 0
                || CreateDirectoryW(path.as_ptr(), &attributes) == 0
        } {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    // The token user's SID points inside this pointer-aligned buffer.
    struct CurrentUser(Vec<usize>);

    impl CurrentUser {
        fn read() -> io::Result<Self> {
            let mut token = null_mut();
            // SAFETY: the current process pseudo-handle is valid, and `token` is writable.
            if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: a successful open returned an owned token handle.
            let token = unsafe { OwnedHandle::from_raw_handle(token) };
            let mut bytes = 0;
            // SAFETY: a null, zero-length buffer asks for the required allocation size.
            unsafe {
                GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut bytes)
            };
            if (bytes as usize) < size_of::<TOKEN_USER>() {
                return Err(io::Error::last_os_error());
            }
            let mut buffer = vec![0usize; (bytes as usize).div_ceil(size_of::<usize>())];
            // SAFETY: the buffer is aligned for TOKEN_USER and holds at least `bytes` bytes.
            if unsafe {
                GetTokenInformation(
                    token.as_raw_handle(),
                    TokenUser,
                    buffer.as_mut_ptr().cast(),
                    bytes,
                    &mut bytes,
                )
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(Self(buffer))
        }

        fn sid(&self) -> PSID {
            // SAFETY: a successful TokenUser query initialized the TOKEN_USER and its SID.
            unsafe { (*self.0.as_ptr().cast::<TOKEN_USER>()).User.Sid }
        }
    }

    fn access_entry(sid: PSID, access: u32, inheritance: u32) -> EXPLICIT_ACCESS_W {
        let mut entry = EXPLICIT_ACCESS_W {
            grfAccessPermissions: access,
            grfAccessMode: SET_ACCESS,
            grfInheritance: inheritance,
            ..Default::default()
        };
        entry.Trustee.TrusteeForm = TRUSTEE_IS_SID;
        entry.Trustee.TrusteeType = TRUSTEE_IS_USER;
        entry.Trustee.ptstrName = sid.cast();
        entry
    }

    fn check_status(status: u32) -> io::Result<()> {
        if status == ERROR_SUCCESS {
            Ok(())
        } else {
            Err(io::Error::from_raw_os_error(status as i32))
        }
    }

    struct LocalAllocation(*mut std::ffi::c_void);

    impl Drop for LocalAllocation {
        fn drop(&mut self) {
            // SAFETY: the allocation was returned by an API that pairs with LocalFree.
            unsafe { LocalFree(self.0) };
        }
    }

    fn new_dacl(entries: &[EXPLICIT_ACCESS_W]) -> io::Result<LocalAllocation> {
        let mut acl = null_mut();
        // SAFETY: the entries and their SIDs stay alive for the call. The old ACL is null,
        // so no inherited or explicit entries from the previous ACL are copied.
        check_status(unsafe {
            SetEntriesInAclW(entries.len() as u32, entries.as_ptr(), null(), &mut acl)
        })?;
        Ok(LocalAllocation(acl.cast()))
    }

    fn replace_dacl(file: &File, entries: &[EXPLICIT_ACCESS_W]) -> io::Result<()> {
        let acl = new_dacl(entries)?;
        // SAFETY: the file and new DACL stay open for the call; no other descriptor fields are set.
        check_status(unsafe {
            SetSecurityInfo(
                file.as_raw_handle(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                acl.0.cast(),
                null(),
            )
        })
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use windows_sys::Win32::{
            Security::{
                AclSizeInformation, Authorization::GetSecurityInfo, CreateWellKnownSid, EqualSid,
                GetAce, GetAclInformation, GetSecurityDescriptorControl, WinWorldSid,
                ACCESS_ALLOWED_ACE, ACE_HEADER, ACL_SIZE_INFORMATION, INHERITED_ACE,
                SECURITY_MAX_SID_SIZE, SE_DACL_PROTECTED,
            },
            Storage::FileSystem::READ_CONTROL,
            System::SystemServices::ACCESS_ALLOWED_ACE_TYPE,
        };

        const INHERIT_BOTH: u32 = OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE;

        fn open_acl(path: &Path, access: u32) -> File {
            OpenOptions::new()
                .access_mode(access)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(path)
                .unwrap()
        }

        fn read_dacl(path: &Path) -> (bool, Vec<(u8, bool, u32)>) {
            let file = open_acl(path, READ_CONTROL);
            let user = CurrentUser::read().unwrap();
            let mut acl = null_mut();
            let mut descriptor = null_mut();
            // SAFETY: the open handle and both writable outputs stay valid for the call.
            check_status(unsafe {
                GetSecurityInfo(
                    file.as_raw_handle(),
                    SE_FILE_OBJECT,
                    DACL_SECURITY_INFORMATION,
                    null_mut(),
                    null_mut(),
                    &mut acl,
                    null_mut(),
                    &mut descriptor,
                )
            })
            .unwrap();
            let _descriptor = LocalAllocation(descriptor);
            assert!(!acl.is_null());
            let (mut control, mut revision) = (0, 0);
            let mut info = ACL_SIZE_INFORMATION::default();
            // SAFETY: the descriptor owns the ACL, and all output buffers have the expected size.
            unsafe {
                assert_ne!(
                    GetSecurityDescriptorControl(descriptor, &mut control, &mut revision),
                    0
                );
                assert_ne!(
                    GetAclInformation(
                        acl,
                        (&mut info as *mut ACL_SIZE_INFORMATION).cast(),
                        size_of::<ACL_SIZE_INFORMATION>() as u32,
                        AclSizeInformation
                    ),
                    0
                );
            }
            let entries = (0..info.AceCount)
                .map(|index| {
                    let mut raw = null_mut();
                    // SAFETY: `index` is in bounds and `raw` is a writable pointer. The checked
                    // ACE type has an inline, valid SID starting at SidStart.
                    unsafe {
                        assert_ne!(GetAce(acl, index, &mut raw), 0);
                        assert_eq!(
                            u32::from((*raw.cast::<ACE_HEADER>()).AceType),
                            ACCESS_ALLOWED_ACE_TYPE
                        );
                        let ace = &*raw.cast::<ACCESS_ALLOWED_ACE>();
                        let same_user = EqualSid(
                            std::ptr::addr_of!(ace.SidStart).cast_mut().cast(),
                            user.sid(),
                        ) != 0;
                        (ace.Header.AceFlags, same_user, ace.Mask)
                    }
                })
                .collect();
            (control & SE_DACL_PROTECTED != 0, entries)
        }

        #[test]
        fn private_file_and_directory_have_one_protected_user_ace() {
            let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
            let directory = scratch.path().join("private");
            let path = directory.join("file");
            let mut append = open_private_append(&path).unwrap();
            append.write_all(b"kept").unwrap();
            assert!(
                append.set_len(0).is_err(),
                "append handles must not have FILE_WRITE_DATA"
            );
            drop(append);
            assert_eq!(fs::read(&path).unwrap(), b"kept");
            assert_eq!(read_dacl(&path), (true, vec![(0, true, FILE_ALL_ACCESS)]));
            assert_eq!(
                read_dacl(&directory),
                (true, vec![(INHERIT_BOTH as u8, true, FILE_ALL_ACCESS)])
            );
        }

        #[test]
        fn private_directory_replaces_a_permissive_inherited_dacl() {
            let parent = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
            let user = CurrentUser::read().unwrap();
            let mut world = [0u32; (SECURITY_MAX_SID_SIZE as usize).div_ceil(size_of::<u32>())];
            let mut bytes = std::mem::size_of_val(&world) as u32;
            let world_sid = world.as_mut_ptr().cast();
            // SAFETY: the aligned buffer and size output are writable for CreateWellKnownSid.
            assert_ne!(
                unsafe { CreateWellKnownSid(WinWorldSid, null_mut(), world_sid, &mut bytes) },
                0
            );
            let handle = open_acl(parent.path(), FILE_GENERIC_READ | WRITE_DAC);
            replace_dacl(
                &handle,
                &[
                    access_entry(user.sid(), FILE_ALL_ACCESS, INHERIT_BOTH),
                    access_entry(world_sid, FILE_GENERIC_READ, INHERIT_BOTH),
                ],
            )
            .unwrap();
            drop(handle);

            let directory = parent.path().join("already-existed");
            fs::create_dir(&directory).unwrap();
            let (protected, entries) = read_dacl(&directory);
            assert!(!protected);
            assert!(entries
                .iter()
                .any(|&(flags, same_user, _)| !same_user && u32::from(flags) & INHERITED_ACE != 0));
            super::create_private_dir(&directory).unwrap();
            assert_eq!(
                read_dacl(&directory),
                (true, vec![(INHERIT_BOTH as u8, true, FILE_ALL_ACCESS)])
            );
        }

        #[test]
        fn windows_spool_creates_private_directories_and_repairs_existing_acl() {
            let scratch = prefrontal_test_support::ScratchDir::new("spool-acl");
            let sqlite = scratch.path().join("state.sqlite");
            fs::write(&sqlite, b"").unwrap();
            let controller = scratch.path().join(".alfonso-controller");
            let spool = controller.join("campaign-spool");
            let directories = [controller.as_path(), spool.as_path()];
            let expected = (true, vec![(INHERIT_BOTH as u8, true, FILE_ALL_ACCESS)]);
            secure_spool_directories(&sqlite, directories, |path| {
                assert_eq!(read_dacl(path), expected, "new directories start private");
            })
            .unwrap();

            let user = CurrentUser::read().unwrap();
            replace_dacl(
                &open_acl(&spool, FILE_GENERIC_READ | WRITE_DAC),
                &[access_entry(user.sid(), FILE_ALL_ACCESS, 0)],
            )
            .unwrap();
            assert_ne!(read_dacl(&spool), expected);
            secure_spool_directories(&sqlite, directories, |_| {}).unwrap();
            assert_eq!(read_dacl(&spool), expected);
        }

        #[test]
        fn windows_spool_refuses_directory_and_junction_swaps_before_changing_acl() {
            for replace_controller in [true, false] {
                for junction in [true, false] {
                    let scratch = prefrontal_test_support::ScratchDir::new("spool-swap");
                    let sqlite = scratch.path().join("state.sqlite");
                    fs::write(&sqlite, b"").unwrap();
                    let controller = scratch.path().join(".alfonso-controller");
                    let spool = controller.join("campaign-spool");
                    fs::create_dir_all(&spool).unwrap();
                    let swapped = if replace_controller {
                        &controller
                    } else {
                        &spool
                    };
                    let moved = scratch.path().join("inspected");
                    let mut before = None;
                    let error = secure_spool_directories(&sqlite, [&controller, &spool], |path| {
                        if path != swapped {
                            return;
                        }
                        fs::rename(path, &moved).unwrap();
                        if junction {
                            let output = std::process::Command::new("cmd.exe")
                                .args(["/D", "/C", "mklink", "/J"])
                                .arg(path)
                                .arg(&moved)
                                .output()
                                .unwrap();
                            assert!(
                                output.status.success(),
                                "{}",
                                String::from_utf8_lossy(&output.stderr)
                            );
                            before = Some(read_dacl(&moved));
                        } else {
                            fs::create_dir(path).unwrap();
                            before = Some(read_dacl(path));
                        }
                    })
                    .unwrap_err();
                    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
                    let untouched = if junction { &moved } else { swapped };
                    assert_eq!(read_dacl(untouched), before.unwrap());
                    if junction {
                        // The same junction must also be refused during the first inspection.
                        let error =
                            secure_spool_directories(&sqlite, [&controller, &spool], |_| {})
                                .unwrap_err();
                        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
                        fs::remove_dir(swapped).unwrap();
                    }
                }
            }
        }
    }
}
