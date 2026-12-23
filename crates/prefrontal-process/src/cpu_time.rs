use std::time::Duration;

/// Accumulated user plus system CPU time of this process, including all threads.
/// Returns `None` when resource usage is unavailable on the current platform.
pub fn self_cpu_time() -> Option<Duration> {
    #[cfg(unix)]
    {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // SAFETY: usage is aligned writable storage for one rusage. The kernel
        // writes it synchronously and does not retain the pointer.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
            return None;
        }
        // SAFETY: a successful getrusage initializes the output fields.
        let usage = unsafe { usage.assume_init() };
        let timeval = |value: libc::timeval| {
            let seconds = u64::try_from(value.tv_sec).ok()?;
            let micros = u32::try_from(value.tv_usec).ok()?;
            if micros >= 1_000_000 {
                return None;
            }
            Some(Duration::new(seconds, micros * 1_000))
        };
        timeval(usage.ru_utime)?.checked_add(timeval(usage.ru_stime)?)
    }
    #[cfg(not(unix))]
    None
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn self_cpu_time_is_available_and_monotonic() {
        let before = self_cpu_time().unwrap();
        assert!(before > Duration::ZERO);
        assert!(self_cpu_time().unwrap() >= before);
    }
}
