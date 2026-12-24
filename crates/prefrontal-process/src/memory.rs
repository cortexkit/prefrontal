//! How much memory this process uses, as the system and the allocator count it.

/// Sizes in bytes. A field is `None` where the platform has no such number.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcessMemory {
    /// Pages of the process that are in physical memory right now.
    pub resident: Option<u64>,
    /// What macOS charges the process for; Activity Monitor shows this number.
    pub footprint: Option<u64>,
    /// Bytes the program asked the allocator for and has not given back.
    pub heap_in_use: Option<u64>,
    /// Bytes the allocator got from the system, including free ones it keeps.
    pub heap_reserved: Option<u64>,
}

impl ProcessMemory {
    /// Reads counters the system and the allocator already keep. It walks no
    /// heap block and does not stop other threads.
    pub fn now() -> Self {
        let (resident, footprint) = system::pages();
        let (heap_in_use, heap_reserved) = heap::sizes();
        Self {
            resident,
            footprint,
            heap_in_use,
            heap_reserved,
        }
    }
}

#[cfg(target_os = "macos")]
mod system {
    pub(super) fn pages() -> (Option<u64>, Option<u64>) {
        let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
        // SAFETY: the flavor names exactly this struct, which is aligned writable
        // storage. The kernel fills it before returning and keeps no pointer.
        let status = unsafe {
            libc::proc_pid_rusage(
                libc::getpid(),
                libc::RUSAGE_INFO_V4,
                usage.as_mut_ptr().cast(),
            )
        };
        if status != 0 {
            return (None, None);
        }
        // SAFETY: a successful call initializes the struct, and all its fields
        // are integers for which the zeroed start value is valid.
        let usage = unsafe { usage.assume_init() };
        (Some(usage.ri_resident_size), Some(usage.ri_phys_footprint))
    }
}

#[cfg(target_os = "linux")]
mod system {
    pub(super) fn pages() -> (Option<u64>, Option<u64>) {
        let resident = || {
            let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
            let pages: u64 = statm.split_ascii_whitespace().nth(1)?.parse().ok()?;
            // SAFETY: sysconf takes a constant and returns a number.
            let page = u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).ok()?;
            Some(pages * page)
        };
        (resident(), None)
    }
}

#[cfg(windows)]
mod system {
    use windows_sys::Win32::System::ProcessStatus::{
        K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    pub(super) fn pages() -> (Option<u64>, Option<u64>) {
        let size = std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
        let mut counters = PROCESS_MEMORY_COUNTERS {
            cb: size,
            ..Default::default()
        };
        // SAFETY: the pseudo handle needs no closing, and the struct and its
        // size agree. The call fills it before returning.
        let read = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, size) };
        ((read != 0).then_some(counters.WorkingSetSize as u64), None)
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
mod system {
    pub(super) fn pages() -> (Option<u64>, Option<u64>) {
        (None, None)
    }
}

#[cfg(target_os = "macos")]
mod heap {
    pub(super) fn sizes() -> (Option<u64>, Option<u64>) {
        let mut totals = std::mem::MaybeUninit::<libc::malloc_statistics_t>::zeroed();
        // SAFETY: a null zone asks for the sum over all zones, and `totals` is
        // aligned writable storage the call fills before returning.
        unsafe { libc::malloc_zone_statistics(std::ptr::null_mut(), totals.as_mut_ptr()) };
        // SAFETY: the struct holds only integers, so the zeroed value is valid
        // even if the call wrote nothing.
        let totals = unsafe { totals.assume_init() };
        (
            Some(totals.size_in_use as u64),
            Some(totals.size_allocated as u64),
        )
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod heap {
    pub(super) fn sizes() -> (Option<u64>, Option<u64>) {
        // Releases also run on glibc 2.28, and this function came with 2.33.
        // Naming it directly would keep the program from starting there. The
        // older mallinfo counts in 32 bits, which a large heap overflows.
        // SAFETY: the name is a C string, and a null result is checked below.
        let found = unsafe { libc::dlsym(libc::RTLD_DEFAULT, c"mallinfo2".as_ptr()) };
        if found.is_null() {
            return (None, None);
        }
        // SAFETY: glibc declares mallinfo2 with exactly this signature.
        let mallinfo2 = unsafe {
            std::mem::transmute::<*mut libc::c_void, unsafe extern "C" fn() -> libc::mallinfo2>(
                found,
            )
        };
        // SAFETY: it takes nothing and returns plain numbers. It locks one
        // arena at a time, for as long as it takes to count its free bins.
        let totals = unsafe { mallinfo2() };
        // Large blocks have a mapping of their own and are not in the arenas.
        let mapped = totals.hblkhd as u64;
        (
            Some(totals.uordblks as u64 + mapped),
            Some(totals.arena as u64 + mapped),
        )
    }
}

// Walking a Windows heap locks it for the whole walk, so its size is not read.
#[cfg(not(any(target_os = "macos", all(target_os = "linux", target_env = "gnu"))))]
mod heap {
    pub(super) fn sizes() -> (Option<u64>, Option<u64>) {
        (None, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_large_allocation_shows_up_in_the_heap_and_leaves_again() {
        const LARGE: u64 = 64 << 20;
        let before = ProcessMemory::now();
        let block = std::hint::black_box(vec![1_u8; LARGE as usize]);
        let during = ProcessMemory::now();
        drop(block);
        let after = ProcessMemory::now();
        if cfg!(any(target_os = "macos", target_os = "linux", windows)) {
            assert!(during.resident.unwrap() >= LARGE, "{during:?}");
        }
        assert_eq!(during.footprint.is_some(), cfg!(target_os = "macos"));
        let Some(before) = before.heap_in_use else {
            assert!(cfg!(not(any(target_os = "macos", target_env = "gnu"))));
            return;
        };
        let used = during.heap_in_use.unwrap();
        // Other tests of this program allocate meanwhile, but far less than this.
        assert!(used >= before + LARGE - (8 << 20), "{before} {during:?}");
        assert!(during.heap_reserved.unwrap() >= used);
        assert!(after.heap_in_use.unwrap() < used - (LARGE / 2));
    }
}
