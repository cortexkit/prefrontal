use std::ffi::c_void;
use std::io;
use std::mem::size_of;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle};
use std::os::windows::process::CommandExt;
use std::process::{Command, ExitStatus};
use std::ptr::{null, null_mut};
use std::time::Duration;

const CREATE_SUSPENDED: u32 = 0x0000_0004;
const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
const JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION: i32 = 1;
const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: i32 = 9;
const TH32CS_SNAPTHREAD: u32 = 0x0000_0004;
const THREAD_SUSPEND_RESUME: u32 = 0x0000_0002;
const THREAD_QUERY_LIMITED_INFORMATION: u32 = 0x0000_0800;
const ERROR_NO_MORE_FILES: i32 = 18;
const INVALID_HANDLE_VALUE: RawHandle = -1isize as RawHandle;

// Win32 layouts from jobapi2.h, winnt.h and tlhelp32.h. This launcher is
// compiled directly by rustc, so it cannot import the bindings from a crate.
#[repr(C)]
#[derive(Default)]
struct BasicLimitInformation {
    per_process_user_time_limit: i64,
    per_job_user_time_limit: i64,
    limit_flags: u32,
    minimum_working_set_size: usize,
    maximum_working_set_size: usize,
    active_process_limit: u32,
    affinity: usize,
    priority_class: u32,
    scheduling_class: u32,
}

#[repr(C)]
#[derive(Default)]
struct IoCounters {
    read_operation_count: u64,
    write_operation_count: u64,
    other_operation_count: u64,
    read_transfer_count: u64,
    write_transfer_count: u64,
    other_transfer_count: u64,
}

#[repr(C)]
#[derive(Default)]
struct ExtendedLimitInformation {
    basic_limit_information: BasicLimitInformation,
    io_info: IoCounters,
    process_memory_limit: usize,
    job_memory_limit: usize,
    peak_process_memory_used: usize,
    peak_job_memory_used: usize,
}

#[repr(C)]
#[derive(Default)]
struct BasicAccountingInformation {
    total_user_time: i64,
    total_kernel_time: i64,
    this_period_total_user_time: i64,
    this_period_total_kernel_time: i64,
    total_page_fault_count: u32,
    total_processes: u32,
    active_processes: u32,
    total_terminated_processes: u32,
}

#[repr(C)]
#[derive(Default)]
struct ThreadEntry32 {
    size: u32,
    usage: u32,
    thread_id: u32,
    owner_process_id: u32,
    base_priority: i32,
    delta_priority: i32,
    flags: u32,
}

#[link(name = "kernel32")]
extern "system" {
    fn CreateJobObjectW(attributes: *const c_void, name: *const u16) -> RawHandle;
    fn SetInformationJobObject(
        job: RawHandle,
        class: i32,
        information: *const c_void,
        length: u32,
    ) -> i32;
    fn QueryInformationJobObject(
        job: RawHandle,
        class: i32,
        information: *mut c_void,
        length: u32,
        returned: *mut u32,
    ) -> i32;
    fn AssignProcessToJobObject(job: RawHandle, process: RawHandle) -> i32;
    fn TerminateJobObject(job: RawHandle, exit_code: u32) -> i32;
    fn CreateToolhelp32Snapshot(flags: u32, pid: u32) -> RawHandle;
    fn Thread32First(snapshot: RawHandle, entry: *mut ThreadEntry32) -> i32;
    fn Thread32Next(snapshot: RawHandle, entry: *mut ThreadEntry32) -> i32;
    fn OpenThread(access: u32, inherit: i32, thread_id: u32) -> RawHandle;
    fn GetProcessIdOfThread(thread: RawHandle) -> u32;
    fn ResumeThread(thread: RawHandle) -> u32;
}

struct Job(OwnedHandle);

impl Job {
    fn new() -> io::Result<Self> {
        // Null attributes give the unnamed job a non-inheritable handle. Only
        // the wrapper holds it, so killing the wrapper closes the job too.
        let handle = unsafe { CreateJobObjectW(null(), null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        let job = Self(unsafe { OwnedHandle::from_raw_handle(handle) });
        let limits = ExtendedLimitInformation {
            basic_limit_information: BasicLimitInformation {
                // No breakaway flags: linkers stay in this job as well as any parent job.
                limit_flags: JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
                ..Default::default()
            },
            ..Default::default()
        };
        // SAFETY: the input has the Win32 layout and size of the named class.
        if unsafe {
            SetInformationJobObject(
                job.0.as_raw_handle(),
                JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                (&limits as *const ExtendedLimitInformation).cast(),
                size_of::<ExtendedLimitInformation>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }

    fn active_count(&self) -> io::Result<u32> {
        let mut counts = BasicAccountingInformation::default();
        // SAFETY: the output has the Win32 layout and size of the named class.
        if unsafe {
            QueryInformationJobObject(
                self.0.as_raw_handle(),
                JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION,
                (&mut counts as *mut BasicAccountingInformation).cast(),
                size_of::<BasicAccountingInformation>() as u32,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(counts.active_processes)
    }

    fn stop(&self) -> io::Result<()> {
        if self.active_count()? == 0 {
            return Ok(());
        }
        // The compiler may have exited while leaving a linker or other helper alive.
        // SAFETY: the job handle stays open and grants JOB_OBJECT_TERMINATE.
        if unsafe { TerminateJobObject(self.0.as_raw_handle(), 1) } == 0 {
            let error = io::Error::last_os_error();
            // The last member may have exited between the query and termination.
            if self.active_count()? != 0 {
                return Err(error);
            }
        }
        while self.active_count()? != 0 {
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }
}

fn resume_initial_thread(pid: u32) -> io::Result<()> {
    // SAFETY: a successful snapshot call returns a newly owned handle.
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = ThreadEntry32 {
        size: size_of::<ThreadEntry32>() as u32,
        ..Default::default()
    };
    // SAFETY: entry is writable storage with the required size field.
    let mut found = unsafe { Thread32First(snapshot.as_raw_handle(), &mut entry) };
    while found != 0 {
        if entry.owner_process_id == pid {
            // Verify ownership again after opening the thread ID from the snapshot.
            let thread = unsafe {
                OpenThread(
                    THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION,
                    0,
                    entry.thread_id,
                )
            };
            if thread.is_null() {
                return Err(io::Error::last_os_error());
            }
            let thread = unsafe { OwnedHandle::from_raw_handle(thread) };
            if unsafe { GetProcessIdOfThread(thread.as_raw_handle()) } != pid {
                return Err(io::ErrorKind::NotFound.into());
            }
            // CREATE_SUSPENDED gives the initial thread one suspend count.
            return match unsafe { ResumeThread(thread.as_raw_handle()) } {
                1 => Ok(()),
                u32::MAX => Err(io::Error::last_os_error()),
                _ => Err(io::ErrorKind::InvalidData.into()),
            };
        }
        entry.size = size_of::<ThreadEntry32>() as u32;
        // SAFETY: the snapshot and output buffer remain valid.
        found = unsafe { Thread32Next(snapshot.as_raw_handle(), &mut entry) };
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_NO_MORE_FILES) {
        return Err(io::ErrorKind::NotFound.into());
    }
    Err(error)
}

pub(super) fn supervise(command: &mut Command) -> io::Result<ExitStatus> {
    let job = Job::new()?;
    let mut child = command.creation_flags(CREATE_SUSPENDED).spawn()?;
    // SAFETY: the child and job own both handles through the call.
    let enclosed =
        if unsafe { AssignProcessToJobObject(job.0.as_raw_handle(), child.as_raw_handle()) } != 0 {
            resume_initial_thread(child.id())
        } else {
            Err(io::Error::last_os_error())
        };
    if let Err(error) = enclosed {
        // Kill the root directly, even if assignment failed before it joined the job.
        if child.kill().is_ok() {
            let _ = child.wait();
        }
        return Err(error);
    }
    let status = child.wait();
    let stopped = job.stop();
    status.and_then(|status| stopped.map(|()| status))
}
