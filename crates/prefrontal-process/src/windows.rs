use std::{
    io,
    os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle},
    time::{Duration, Instant},
};
use windows_sys::{
    Wdk::System::SystemInformation::{NtQuerySystemInformation, SystemTimeOfDayInformation},
    Win32::{
        Foundation::{ERROR_INVALID_PARAMETER, FILETIME, WAIT_OBJECT_0, WAIT_TIMEOUT},
        System::Threading::{
            GetActiveProcessorCount, GetProcessTimes, GetSystemTimes, OpenProcess,
            WaitForSingleObject, PROCESS_ACCESS_RIGHTS, PROCESS_QUERY_LIMITED_INFORMATION,
            PROCESS_SYNCHRONIZE,
        },
    },
};

/// Estimates busy logical CPUs over the interval between consecutive samples.
#[derive(Default)]
pub struct WindowsLoadProbe {
    previous: Option<SystemCpuTimes>,
}

#[derive(Clone, Copy)]
struct SystemCpuTimes {
    idle: u64,
    kernel: u64,
    user: u64,
    logical_cpus: u32,
}

impl WindowsLoadProbe {
    pub fn current_load(&mut self) -> Option<f64> {
        let [mut idle, mut kernel, mut user] = [FILETIME::default(); 3];
        // SAFETY: all three pointers are valid, writable FILETIME outputs.
        let success = unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) } != 0;
        let sample = success.then(|| {
            // SAFETY: 0xffff (ALL_PROCESSOR_GROUPS) requests the system-wide count.
            let logical_cpus = unsafe { GetActiveProcessorCount(0xffff) };
            let ticks = |time: FILETIME| {
                (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime)
            };
            SystemCpuTimes {
                idle: ticks(idle),
                kernel: ticks(kernel),
                user: ticks(user),
                logical_cpus,
            }
        });
        self.observe(sample)
    }

    fn observe(&mut self, sample: Option<SystemCpuTimes>) -> Option<f64> {
        let previous = std::mem::replace(&mut self.previous, sample)?;
        let sample = sample?;
        if sample.logical_cpus == 0 || sample.logical_cpus != previous.logical_cpus {
            return None;
        }
        let idle = sample.idle.checked_sub(previous.idle)?;
        // GetSystemTimes includes idle time in kernel time.
        let total = sample
            .kernel
            .checked_sub(previous.kernel)?
            .checked_add(sample.user.checked_sub(previous.user)?)?;
        let busy = total.checked_sub(idle)?;
        (total != 0).then(|| busy as f64 / total as f64 * f64::from(sample.logical_cpus))
    }
}

#[cfg(test)]
mod load_tests {
    use super::*;

    #[test]
    fn windows_load_probe_estimates_busy_logical_cpus_from_injected_samples() {
        let mut probe = WindowsLoadProbe::default();
        let sample = |idle, kernel, user| {
            Some(SystemCpuTimes {
                idle,
                kernel,
                user,
                logical_cpus: 8,
            })
        };

        assert_eq!(probe.observe(sample(100, 300, 200)), None);
        assert_eq!(probe.observe(sample(130, 340, 220)), Some(4.0));
        assert_eq!(probe.observe(sample(130, 340, 220)), None);
        assert_eq!(probe.observe(sample(190, 400, 220)), Some(0.0));
        assert_eq!(probe.observe(sample(10, 20, 10)), None);
        assert_eq!(probe.observe(sample(10, 30, 20)), Some(8.0));
        assert_eq!(probe.observe(None), None);
        assert_eq!(probe.observe(sample(20, 40, 30)), None);
    }
}

pub(crate) fn open_process(pid: u32, access: PROCESS_ACCESS_RIGHTS) -> io::Result<OwnedHandle> {
    // SAFETY: OpenProcess either fails or returns a newly owned handle.
    let handle = unsafe { OpenProcess(access, 0, pid) };
    if handle.is_null() {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

pub(crate) fn gone(error: &io::Error) -> bool {
    error.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32)
}

pub(crate) fn process_is_alive(pid: u32) -> bool {
    match open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE) {
        Ok(handle) => {
            // WAIT_TIMEOUT confirms the process is executing. A signalled
            // process may still have handles (and thus still own its pid).
            // Keep it protected, just as Unix does for a zombie.
            let _ = wait_for_process(handle.as_handle(), Duration::ZERO);
            true
        }
        Err(error) => !gone(&error),
    }
}

/// Process creation time as a Windows FILETIME (100 ns ticks since 1601 UTC).
pub fn windows_process_start_time(pid: u32) -> io::Result<u64> {
    let handle = open_process(pid, PROCESS_QUERY_LIMITED_INFORMATION)?;
    windows_process_start_time_from_handle(handle.as_handle())
}

fn windows_process_start_time_from_handle(handle: BorrowedHandle<'_>) -> io::Result<u64> {
    let [mut creation, mut exit, mut kernel, mut user] = [FILETIME::default(); 4];
    // SAFETY: the handle stays open, and all four output pointers are writable.
    if unsafe {
        GetProcessTimes(
            handle.as_raw_handle(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok((u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime))
}

/// System boot time as a Windows FILETIME. A wall-clock step can change it;
/// resuming from hibernation does not establish a new boot time.
pub fn windows_boot_time() -> io::Result<u64> {
    // SystemTimeOfDayInformation's output layout is not in windows-sys.
    #[repr(C)]
    #[derive(Default)]
    struct TimeOfDayInformation {
        boot_time: i64,
        current_time: i64,
        time_zone_bias: i64,
        time_zone_id: u32,
        reserved: u32,
        boot_time_bias: u64,
        sleep_time_bias: u64,
    }
    let mut info = TimeOfDayInformation::default();
    let mut returned = 0;
    // SAFETY: the buffer has the layout, alignment and size expected by this
    // information class. Both output pointers stay valid for the call.
    let status = unsafe {
        NtQuerySystemInformation(
            SystemTimeOfDayInformation,
            (&mut info as *mut TimeOfDayInformation).cast(),
            std::mem::size_of::<TimeOfDayInformation>() as u32,
            &mut returned,
        )
    };
    if status < 0 {
        return Err(io::Error::other(format!(
            "NtQuerySystemInformation(SystemTimeOfDayInformation): NTSTATUS {status:#010x}"
        )));
    }
    if returned < 8 || info.boot_time <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing boot time",
        ));
    }
    Ok(info.boot_time as u64)
}

/// Convert FILETIME ticks to milliseconds since the Unix epoch.
pub fn filetime_to_unix_millis(filetime: u64) -> Option<u64> {
    const UNIX_EPOCH_FILETIME: u64 = 116_444_736_000_000_000;
    Some(filetime.checked_sub(UNIX_EPOCH_FILETIME)? / 10_000)
}

pub(crate) fn wait_for_process(handle: BorrowedHandle<'_>, bound: Duration) -> io::Result<bool> {
    let start = Instant::now();
    loop {
        let remaining = bound.saturating_sub(start.elapsed());
        // Reserve u32::MAX (INFINITE) and round up any fractional millisecond.
        let millis = remaining
            .as_nanos()
            .div_ceil(1_000_000)
            .min(u128::from(u32::MAX - 1)) as u32;
        // SAFETY: handle stays open for the call and grants SYNCHRONIZE.
        match unsafe { WaitForSingleObject(handle.as_raw_handle(), millis) } {
            WAIT_OBJECT_0 => return Ok(true),
            WAIT_TIMEOUT if start.elapsed() >= bound => return Ok(false),
            WAIT_TIMEOUT => continue,
            _ => return Err(io::Error::last_os_error()),
        }
    }
}
