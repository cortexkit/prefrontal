use super::{reap_in_background, ChildTree, NativeChild, Reap, StopPolicy, TermStep};
use crate::windows::{gone, open_process, wait_for_process};
use std::{
    io,
    mem::{offset_of, size_of, size_of_val},
    os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle},
    process::ExitStatus,
    ptr::null,
    thread,
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::{ERROR_MORE_DATA, ERROR_NO_MORE_FILES, INVALID_HANDLE_VALUE},
    System::{
        Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, Thread32First, Thread32Next, TH32CS_SNAPTHREAD, THREADENTRY32,
        },
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, IsProcessInJob,
            JobObjectBasicAccountingInformation, JobObjectBasicProcessIdList,
            JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
            TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
            JOBOBJECT_BASIC_PROCESS_ID_LIST, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        },
        Threading::{
            GetProcessId, GetProcessIdOfThread, OpenThread, ResumeThread,
            PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE,
            THREAD_QUERY_LIMITED_INFORMATION, THREAD_SUSPEND_RESUME,
        },
    },
};

#[derive(Debug)]
pub(crate) struct Job(OwnedHandle);

impl Job {
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: null attributes make the unnamed job handle non-inheritable.
        let handle = unsafe { CreateJobObjectW(null(), null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the successful call returned a newly owned job handle.
        let job = Self(unsafe { OwnedHandle::from_raw_handle(handle) });
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        // Neither the job nor its nested children may break away.
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: the input pointer has the layout and size of the named class.
        if unsafe {
            SetInformationJobObject(
                job.0.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                (&limits as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(job)
    }

    fn assign(&self, process: BorrowedHandle<'_>) -> io::Result<()> {
        // SAFETY: both handles stay open for the duration of the call.
        if unsafe { AssignProcessToJobObject(self.0.as_raw_handle(), process.as_raw_handle()) } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn active_count(&self) -> io::Result<u32> {
        let mut counts = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: the output pointer has the layout and size of the named class.
        if unsafe {
            QueryInformationJobObject(
                self.0.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&mut counts as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                std::ptr::null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(counts.ActiveProcesses)
    }

    fn members(&self) -> io::Result<Vec<OwnedHandle>> {
        const PREFIX: usize =
            offset_of!(JOBOBJECT_BASIC_PROCESS_ID_LIST, ProcessIdList) / size_of::<usize>();
        // The API returns a fixed header followed by a variable-length array
        // of pointer-sized IDs. Keep the buffer aligned for both parts.
        let mut list = vec![0usize; PREFIX + 16];
        loop {
            let bytes = u32::try_from(size_of_val(&list[..]))
                .map_err(|_| io::Error::other("too many job members"))?;
            let raw = list.as_mut_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>();
            // SAFETY: raw is aligned and points to bytes of writable storage.
            if unsafe {
                QueryInformationJobObject(
                    self.0.as_raw_handle(),
                    JobObjectBasicProcessIdList,
                    raw.cast(),
                    bytes,
                    std::ptr::null_mut(),
                )
            } == 0
            {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(ERROR_MORE_DATA as i32) {
                    return Err(error);
                }
                let capacity = list.len() * 2;
                if capacity > u32::MAX as usize / size_of::<usize>() {
                    return Err(io::Error::other("too many job members"));
                }
                list.resize(capacity, 0);
                continue;
            }
            // SAFETY: the successful query initialized the header into list.
            let count = unsafe { (*raw).NumberOfProcessIdsInList } as usize;
            let ids = list[PREFIX..]
                .get(..count)
                .ok_or_else(|| io::Error::other("invalid job member list"))?;
            let mut members = Vec::with_capacity(ids.len());
            for &id in ids {
                let pid =
                    u32::try_from(id).map_err(|_| io::Error::other("invalid job member pid"))?;
                let process = match open_process(
                    pid,
                    PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
                ) {
                    Ok(handle) => handle,
                    Err(error) if gone(&error) => continue,
                    Err(error) => return Err(error),
                };
                let mut in_job = 0;
                // The process may have exited between the snapshot and open.
                // Check membership before waiting on a potentially reused PID.
                // SAFETY: both handles are live and in_job is writable.
                if unsafe {
                    IsProcessInJob(process.as_raw_handle(), self.0.as_raw_handle(), &mut in_job)
                } == 0
                {
                    return Err(io::Error::last_os_error());
                }
                if in_job != 0 {
                    members.push(process);
                }
            }
            return Ok(members);
        }
    }

    fn terminate_if_active(&self) -> io::Result<()> {
        if self.active_count()? == 0 {
            return Ok(());
        }
        // SAFETY: the job handle stays open and grants JOB_OBJECT_TERMINATE.
        if unsafe { TerminateJobObject(self.0.as_raw_handle(), 1) } == 0 {
            let error = io::Error::last_os_error();
            // The last member could have exited after the first query.
            if self.active_count()? != 0 {
                return Err(error);
            }
        }
        Ok(())
    }

    fn finished(&self, members: &mut Vec<OwnedHandle>) -> io::Result<bool> {
        // Accounting can reach zero before a terminated process's handle
        // signals. Wait for the handles we captured before termination, too.
        // The active count still covers any members started after the snapshot.
        if self.active_count()? != 0 {
            return Ok(false);
        }
        while let Some(process) = members.last() {
            if !wait_for_process(process.as_handle(), Duration::ZERO)? {
                return Ok(false);
            }
            members.pop();
        }
        Ok(true)
    }
}

fn resume_initial_thread(process: BorrowedHandle<'_>) -> io::Result<()> {
    // SAFETY: the process handle is valid, and the snapshot is newly owned.
    let pid = unsafe { GetProcessId(process.as_raw_handle()) };
    if pid == 0 {
        return Err(io::Error::last_os_error());
    }
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful snapshot handle must be closed by this process.
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = THREADENTRY32 {
        dwSize: size_of::<THREADENTRY32>() as u32,
        ..Default::default()
    };
    // SAFETY: entry is writable storage with the required size field.
    let mut has_entry = unsafe { Thread32First(snapshot.as_raw_handle(), &mut entry) };
    while has_entry != 0 {
        if entry.th32OwnerProcessID == pid {
            // SAFETY: the snapshot supplied the thread ID; we check that it
            // still belongs to this process before resuming it.
            let handle = unsafe {
                OpenThread(
                    THREAD_QUERY_LIMITED_INFORMATION | THREAD_SUSPEND_RESUME,
                    0,
                    entry.th32ThreadID,
                )
            };
            if handle.is_null() {
                return Err(io::Error::last_os_error());
            }
            let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
            if unsafe { GetProcessIdOfThread(handle.as_raw_handle()) } != pid {
                return Err(io::Error::other(
                    "initial thread no longer belongs to the child",
                ));
            }
            // CREATE_SUSPENDED gives the only thread one suspend count.
            return match unsafe { ResumeThread(handle.as_raw_handle()) } {
                1 => Ok(()),
                u32::MAX => Err(io::Error::last_os_error()),
                _ => Err(io::Error::other("unexpected initial thread suspend count")),
            };
        }
        entry.dwSize = size_of::<THREADENTRY32>() as u32;
        // SAFETY: the snapshot and output buffer remain valid.
        has_entry = unsafe { Thread32Next(snapshot.as_raw_handle(), &mut entry) };
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() != Some(ERROR_NO_MORE_FILES as i32) {
        return Err(error);
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "initial child thread not found",
    ))
}

pub(crate) fn new_windows<C: NativeChild>(mut child: C, job: Job) -> io::Result<ChildTree<C>> {
    let enclose = (|| {
        let handle = child
            .process_handle()
            .ok_or_else(|| io::Error::other("missing child process handle"))?;
        job.assign(handle)?;
        resume_initial_thread(handle)
    })();
    if let Err(error) = enclose {
        // This also kills the suspended root if it was never assigned.
        let _ = child.kill();
        return Err(error);
    }
    Ok(ChildTree {
        job,
        child,
        status: None,
    })
}

pub(super) fn root_exited<C: NativeChild>(
    tree: &ChildTree<C>,
    bound: Duration,
) -> io::Result<bool> {
    if tree.status.is_some() {
        return Ok(true);
    }
    let handle = tree
        .child
        .process_handle()
        .ok_or_else(|| io::Error::other("missing child process handle"))?;
    wait_for_process(handle, bound)
}

const JOB_POLL: Duration = Duration::from_millis(5);

pub(super) fn stop<C: NativeChild>(
    mut tree: ChildTree<C>,
    policy: StopPolicy,
) -> io::Result<Option<ExitStatus>> {
    let grace = match policy.term {
        TermStep::None => Ok(()),
        TermStep::Sleep(duration) => {
            thread::sleep(duration);
            Ok(())
        }
        TermStep::Wait { bound, .. } => root_exited(&tree, bound).map(|_| ()),
    };
    let members = tree.job.members();
    tree.job.terminate_if_active()?;
    let mut members = members?;
    let start = Instant::now();
    let bound = match policy.reap {
        Reap::Unbounded => None,
        Reap::Bounded { bound, .. } => Some(bound),
        Reap::Detached => Some(Duration::ZERO),
    };
    loop {
        if tree.job.finished(&mut members)? && root_exited(&tree, Duration::ZERO)? {
            grace?;
            return tree.child.try_wait();
        }
        let sleep = bound.map_or(JOB_POLL, |bound| {
            bound.saturating_sub(start.elapsed()).min(JOB_POLL)
        });
        if sleep.is_zero() {
            reap_in_background(move || {
                while tree.job.finished(&mut members).ok() != Some(true) {
                    thread::sleep(JOB_POLL);
                }
            })?;
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("the process tree did not stop within {:?}; it is counted as unreaped until its job is empty", bound.unwrap_or_default()),
            ));
        }
        thread::sleep(sleep);
    }
}
