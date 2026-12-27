//! The working folders of the programs a person is running on Windows.
//!
//! Windows has no call that names the working folder of another process. The process keeps
//! it in its own memory, in a structure that Microsoft documents only in part. Every listing
//! therefore first reads the folder of this process, and fails if that comes out wrong.

use crate::{paths_equal, windows::open_process};
use std::{
    collections::HashMap,
    ffi::{c_void, OsString},
    io,
    mem::size_of,
    os::windows::{
        ffi::OsStringExt,
        io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle},
    },
    path::PathBuf,
    ptr::null_mut,
    time::Instant,
};
use windows_sys::{
    Wdk::System::Threading::{
        NtQueryInformationProcess, ProcessBasicInformation, ProcessWow64Information,
    },
    Win32::{
        Foundation::{
            ERROR_ACCESS_DENIED, ERROR_NO_MORE_FILES, INVALID_HANDLE_VALUE, STILL_ACTIVE,
        },
        Security::{
            EqualSid, GetTokenInformation, TokenUser, TOKEN_INFORMATION_CLASS, TOKEN_QUERY,
            TOKEN_USER,
        },
        System::{
            Diagnostics::{
                Debug::ReadProcessMemory,
                ToolHelp::{
                    CreateToolhelp32Snapshot, Process32FirstW, Process32NextW, PROCESSENTRY32W,
                    TH32CS_SNAPPROCESS,
                },
            },
            Threading::{
                GetExitCodeProcess, OpenProcessToken, PROCESS_QUERY_LIMITED_INFORMATION,
                PROCESS_VM_READ,
            },
        },
    },
};

/// A running program and the folder it works in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkingFolder {
    pub pid: u32,
    /// The program's file name, such as `cargo.exe`.
    pub program: String,
    /// The folder with links, substituted drives and short names resolved, if it can be opened.
    pub folder: PathBuf,
}

/// The working folder of every program this person is running.
///
/// Programs of other people, and those that refuse to be read by this process, are left out.
/// If reading fails for any other reason the whole listing fails, because the program may
/// work in any folder.
pub fn windows_working_folders(deadline: Instant) -> io::Result<Vec<WorkingFolder>> {
    let own_pid = std::process::id();
    let this = open_process(own_pid, PROCESS_QUERY_LIMITED_INFORMATION)?;
    let expected = std::env::current_dir()?;
    if !working_folder(own_pid, this.as_handle())?.is_some_and(|own| paths_equal(&own, &expected)) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this version of Windows keeps working folders in an unknown place",
        ));
    }
    let person = Owner::of(this.as_handle())?;
    let mut resolved = HashMap::new();
    let mut found = Vec::new();
    for (pid, program) in processes()? {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "reading the working folders took too long",
            ));
        }
        let folder = match folder_of(pid, &person) {
            Ok(Some(folder)) => folder,
            Ok(None) => continue,
            Err(error) => {
                return Err(io::Error::new(
                    error.kind(),
                    format!("can't read the working folder of {program} (PID {pid}): {error}"),
                ))
            }
        };
        let folder = resolved
            .entry(folder)
            .or_insert_with_key(|folder: &PathBuf| {
                folder.canonicalize().unwrap_or_else(|_| folder.clone())
            })
            .clone();
        found.push(WorkingFolder {
            pid,
            program,
            folder,
        });
    }
    Ok(found)
}

/// `None` for a process that has ended, has no working folder, belongs to somebody else, or
/// refuses to be read.
fn folder_of(pid: u32, person: &Owner) -> io::Result<Option<PathBuf>> {
    // The processes of the system and of other people refuse one of these two.
    let Ok(process) = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION) else {
        return Ok(None);
    };
    let Ok(owner) = Owner::of(process.as_handle()) else {
        return Ok(None);
    };
    if !owner.is_same_person(person) {
        return Ok(None);
    }
    match working_folder(pid, process.as_handle()) {
        Err(_) if has_ended(process.as_handle()) => Ok(None),
        folder => folder,
    }
}

fn has_ended(process: BorrowedHandle<'_>) -> bool {
    let mut code = 0;
    // SAFETY: the handle stays open and `code` is writable.
    let answered = unsafe { GetExitCodeProcess(process.as_raw_handle(), &mut code) } != 0;
    answered && code != STILL_ACTIVE as u32
}

/// Where a process keeps its working folder. 32-bit programs on 64-bit Windows have a
/// structure of their own, and only that one follows a change of folder.
struct Layout {
    pointer: usize,
    /// From the process environment block to the pointer to the process parameters.
    parameters: usize,
    /// From the process parameters to the text of the working folder.
    folder: usize,
}

const LAYOUT_32: Layout = Layout {
    pointer: 4,
    parameters: 0x10,
    folder: 0x24,
};
const LAYOUT_64: Layout = Layout {
    pointer: 8,
    parameters: 0x20,
    folder: 0x38,
};

fn working_folder(pid: u32, process: BorrowedHandle<'_>) -> io::Result<Option<PathBuf>> {
    let wow64: usize = query(process, ProcessWow64Information)?;
    let (block, layout) = if wow64 != 0 {
        (wow64, LAYOUT_32)
    } else {
        // PROCESS_BASIC_INFORMATION has six fields of pointer size; the second is the
        // address of the process environment block.
        let basic: [usize; 6] = query(process, ProcessBasicInformation)?;
        (basic[1], LAYOUT_64)
    };
    if block == 0 {
        // Processes of the Windows Subsystem for Linux run without this structure.
        return Ok(None);
    }
    let memory = match open_process(pid, PROCESS_VM_READ) {
        // Password managers and some games lock themselves against the other programs of the
        // same person, and a program started as administrator is locked against those that
        // weren't. They run all day, and none is a compiler or server from a checkout.
        Err(error) if error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) => return Ok(None),
        memory => memory?,
    };
    let pointer = |address: usize| {
        let mut value = [0; 8];
        read(memory.as_handle(), address, &mut value[..layout.pointer])?;
        usize::try_from(u64::from_le_bytes(value)).map_err(io::Error::other)
    };
    // The text is a UNICODE_STRING: its length in bytes, its capacity, and a pointer to it.
    let text = pointer(block.wrapping_add(layout.parameters))?.wrapping_add(layout.folder);
    let mut length = [0; 2];
    read(memory.as_handle(), text, &mut length)?;
    let mut bytes = vec![0; usize::from(u16::from_le_bytes(length))];
    if bytes.is_empty() {
        return Err(io::Error::other("the process names no working folder"));
    }
    read(
        memory.as_handle(),
        pointer(text.wrapping_add(layout.pointer))?,
        &mut bytes,
    )?;
    let units: Vec<u16> = bytes
        .chunks_exact(2)
        .map(|unit| u16::from_le_bytes([unit[0], unit[1]]))
        .collect();
    Ok(Some(OsString::from_wide(&units).into()))
}

fn read(process: BorrowedHandle<'_>, address: usize, buffer: &mut [u8]) -> io::Result<()> {
    // SAFETY: Windows checks the address in the other process, and `buffer` is writable for
    // its whole length. The call fails unless it can fill all of it.
    let success = unsafe {
        ReadProcessMemory(
            process.as_raw_handle(),
            address as *const c_void,
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            null_mut(),
        )
    };
    if success == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Ask for a class of information whose structure is made of pointer-sized numbers.
fn query<T: PointerSized>(process: BorrowedHandle<'_>, class: i32) -> io::Result<T> {
    let mut value = T::default();
    // SAFETY: `value` is writable, and Windows refuses a size that doesn't fit the class.
    let status = unsafe {
        NtQueryInformationProcess(
            process.as_raw_handle(),
            class,
            (&mut value as *mut T).cast(),
            size_of::<T>() as u32,
            null_mut(),
        )
    };
    if status < 0 {
        return Err(io::Error::other(format!(
            "NtQueryInformationProcess({class}): NTSTATUS {status:#010x}"
        )));
    }
    Ok(value)
}

/// Types for which every pattern of bytes is a value.
trait PointerSized: Default {}
impl PointerSized for usize {}
impl PointerSized for [usize; 6] {}

/// The account that runs a process, as Windows returns it: a TOKEN_USER structure, followed
/// by the account's identifier (SID), which the structure points to.
struct Owner(Vec<u64>);

impl Owner {
    fn of(process: BorrowedHandle<'_>) -> io::Result<Self> {
        let mut token = null_mut();
        // SAFETY: the handle stays open and `token` is writable.
        if unsafe { OpenProcessToken(process.as_raw_handle(), TOKEN_QUERY, &mut token) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the successful call returned a newly owned handle.
        let token = unsafe { OwnedHandle::from_raw_handle(token) };
        token_information(token.as_handle(), TokenUser).map(Self)
    }

    fn is_same_person(&self, other: &Self) -> bool {
        // SAFETY: both buffers are aligned and hold a TOKEN_USER, whose identifier lies in
        // the same buffer.
        unsafe {
            let [left, right] =
                [self, other].map(|owner| (*owner.0.as_ptr().cast::<TOKEN_USER>()).User.Sid);
            EqualSid(left, right) != 0
        }
    }
}

fn token_information(
    token: BorrowedHandle<'_>,
    class: TOKEN_INFORMATION_CLASS,
) -> io::Result<Vec<u64>> {
    let mut bytes = 0;
    // SAFETY: with no buffer the call only reports the size it needs.
    unsafe { GetTokenInformation(token.as_raw_handle(), class, null_mut(), 0, &mut bytes) };
    if bytes == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut buffer = vec![0u64; (bytes as usize).div_ceil(size_of::<u64>())];
    // SAFETY: the buffer has at least `bytes` writable bytes.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            class,
            buffer.as_mut_ptr().cast(),
            bytes,
            &mut bytes,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(buffer)
}

/// The PID and program name of every process on this computer.
fn processes() -> io::Result<Vec<(u32, String)>> {
    // SAFETY: a successful call returns a newly owned handle.
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = PROCESSENTRY32W {
        dwSize: size_of::<PROCESSENTRY32W>() as u32,
        ..Default::default()
    };
    let mut listed = Vec::new();
    // SAFETY: the snapshot stays open and `entry` is writable, with its size filled in.
    let mut more = unsafe { Process32FirstW(snapshot.as_raw_handle(), &mut entry) };
    while more != 0 {
        let name = entry.szExeFile;
        let end = name.iter().position(|unit| *unit == 0);
        listed.push((
            entry.th32ProcessID,
            String::from_utf16_lossy(&name[..end.unwrap_or(name.len())]),
        ));
        // SAFETY: as above.
        more = unsafe { Process32NextW(snapshot.as_raw_handle(), &mut entry) };
    }
    let end = io::Error::last_os_error();
    if end.raw_os_error() != Some(ERROR_NO_MORE_FILES as i32) {
        return Err(end);
    }
    Ok(listed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        path::Path,
        process::{Child, Command, Stdio},
        time::Duration,
    };
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::{
            Authorization::{
                ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
            },
            SetKernelObjectSecurity, DACL_SECURITY_INFORMATION,
        },
    };

    /// Lock a program the way KeePassXC locks itself: everybody may ask what it is and stop
    /// it (rights 0x1001), and nobody may read it, not even the person who runs it.
    fn lock(program: &Child) {
        let rights: Vec<u16> = "D:P(A;;0x1001;;;WD)\0".encode_utf16().collect();
        let mut descriptor = null_mut();
        // SAFETY: the text ends with a null, `descriptor` is writable, and the memory that
        // the first call reserves is released once, after its last use.
        unsafe {
            let read = ConvertStringSecurityDescriptorToSecurityDescriptorW(
                rights.as_ptr(),
                SDDL_REVISION_1,
                &mut descriptor,
                null_mut(),
            );
            assert_ne!(read, 0, "{}", io::Error::last_os_error());
            let set = SetKernelObjectSecurity(
                program.as_raw_handle(),
                DACL_SECURITY_INFORMATION,
                descriptor,
            );
            assert_ne!(set, 0, "{}", io::Error::last_os_error());
            LocalFree(descriptor);
        }
    }

    #[test]
    fn a_program_that_locks_itself_does_not_stop_the_listing() {
        let scratch = prefrontal_test_support::ScratchDir::new("locked-program");
        let start = |name: &str| {
            let folder = scratch.path().join(name);
            std::fs::create_dir(&folder).unwrap();
            Command::new("ping")
                .args(["-n", "60", "127.0.0.1"])
                .current_dir(crate::strip_windows_verbatim_prefix(&folder))
                .stdout(Stdio::null())
                .spawn()
                .unwrap()
        };
        let mut locked = start("outside");
        let mut ordinary = start("checkout");
        lock(&locked);
        let known = open_process(locked.id(), PROCESS_QUERY_LIMITED_INFORMATION);
        let read = open_process(locked.id(), PROCESS_VM_READ);
        let listed = windows_working_folders(Instant::now() + Duration::from_secs(10));
        for program in [&mut locked, &mut ordinary] {
            program.kill().unwrap();
            program.wait().unwrap();
        }

        known.expect("the locked program still says what it is");
        let listed = listed.unwrap();
        // An administrator's rights, as on GitHub's computers, get past the lock.
        if let Err(error) = read {
            assert_eq!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));
            assert!(!listed.iter().any(|found| found.pid == locked.id()));
        }
        let found = listed
            .iter()
            .find(|found| found.pid == ordinary.id())
            .expect("the program in the checkout is listed");
        let checkout = scratch.path().join("checkout").canonicalize().unwrap();
        assert!(paths_equal(&found.folder, &checkout), "{found:?}");
    }

    fn programs_in(folder: &Path) -> Vec<(u32, String)> {
        let folder = folder.canonicalize().unwrap();
        windows_working_folders(Instant::now() + Duration::from_secs(10))
            .unwrap()
            .into_iter()
            .filter(|found| paths_equal(&found.folder, &folder))
            .map(|found| (found.pid, found.program.to_ascii_lowercase()))
            .collect()
    }

    /// A shell that moves to a folder and starts a program there shows both in that folder,
    /// whether they are 64-bit or 32-bit programs.
    #[test]
    fn follows_a_program_to_the_folder_it_moved_to() {
        let windows = PathBuf::from(std::env::var_os("SystemRoot").unwrap());
        for programs in ["System32", "SysWOW64"] {
            let scratch = prefrontal_test_support::ScratchDir::new("working-folder");
            let moved = scratch.path().join("Données");
            std::fs::create_dir(&moved).unwrap();
            let mut shell = Command::new(windows.join(programs).join("cmd.exe"))
                .args(["/d", "/c", "cd Données && ping -n 60 127.0.0.1"])
                .current_dir(crate::strip_windows_verbatim_prefix(scratch.path()))
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .spawn()
                .unwrap();
            let give_up = Instant::now() + Duration::from_secs(20);
            let mut seen = programs_in(&moved);
            while seen.len() < 2 && Instant::now() < give_up {
                std::thread::sleep(Duration::from_millis(50));
                seen = programs_in(&moved);
            }
            // The shell ends by itself once `ping` is ended, which `taskkill` calls a
            // failure when it is too late for the shell. What counts is that both are gone.
            let stopped = Command::new("taskkill")
                .args(["/t", "/f", "/pid", &shell.id().to_string()])
                .output()
                .unwrap();
            let _ = shell.kill();
            shell.wait().unwrap();
            assert!(
                seen.contains(&(shell.id(), "cmd.exe".into())),
                "{programs}: {seen:?}"
            );
            assert!(
                seen.iter().any(|(_, program)| program == "ping.exe"),
                "{programs}: {seen:?}"
            );
            // `taskkill` can return before the last program it ended is gone.
            let give_up = Instant::now() + Duration::from_secs(20);
            let mut left = programs_in(&moved);
            while !left.is_empty() && Instant::now() < give_up {
                std::thread::sleep(Duration::from_millis(50));
                left = programs_in(&moved);
            }
            assert_eq!(left, [], "{programs}: {stopped:?}");
        }
    }
}
