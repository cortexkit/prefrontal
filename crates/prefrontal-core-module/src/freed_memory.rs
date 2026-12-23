//! Gives memory the process has freed back to the operating system.
//!
//! glibc keeps freed memory in up to eight arenas per CPU. A short burst on
//! many threads, such as start-up opening the store or a large reply being
//! decoded, leaves each arena holding pages nothing uses, and the process stays
//! at its highest size for as long as it runs. Other allocators return such
//! pages by themselves, so elsewhere this does nothing.

/// Call only from a blocking thread, never from an async executor: walking
/// every arena takes longer the more memory the process holds. Calls within
/// five seconds of the last one, or while one is running, do nothing.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[allow(unsafe_code)]
pub(crate) fn trim() {
    use std::sync::Mutex;
    use std::time::{Duration, Instant};
    static LAST: Mutex<Option<Instant>> = Mutex::new(None);
    let Ok(mut last) = LAST.try_lock() else {
        return;
    };
    let now = Instant::now();
    if last.is_some_and(|then| now.duration_since(then) < Duration::from_secs(5)) {
        return;
    }
    *last = Some(now);
    // SAFETY: malloc_trim takes no pointers and is thread-safe in glibc.
    unsafe { libc::malloc_trim(0) };
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(crate) fn trim() {}

/// Give every buffer of 256 KiB or more a mapping of its own, which the system
/// takes back as soon as the buffer is freed. glibc starts out that way, but it
/// raises the limit to the size of each large buffer it sees freed, up to
/// 32 MiB, and later large replies then stay in the arena of whichever thread
/// decoded them. Setting the limit stops it from moving. Call this once, before
/// the first thread starts.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[allow(unsafe_code)]
pub fn return_large_buffers() {
    // SAFETY: mallopt takes two integers and touches only glibc's own state.
    unsafe { libc::mallopt(libc::M_MMAP_THRESHOLD, 256 * 1024) };
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn return_large_buffers() {}
