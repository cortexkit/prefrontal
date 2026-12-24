//! Host boot time used for crash evidence and stale lock recovery.

pub fn boot_at() -> Option<i64> {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string("/proc/stat")
            .ok()?
            .lines()
            .find_map(|line| line.strip_prefix("btime "))?
            .trim()
            .parse::<i64>()
            .ok()?
            .checked_mul(1000)
    }
    #[cfg(target_os = "macos")]
    {
        let output = prefrontal_process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "kern.boottime"])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&output.stdout);
        text.split("sec = ")
            .nth(1)?
            .split(',')
            .next()?
            .trim()
            .parse::<i64>()
            .ok()?
            .checked_mul(1000)
    }
    #[cfg(windows)]
    {
        use prefrontal_process::{filetime_to_unix_millis, windows_boot_time};
        i64::try_from(filetime_to_unix_millis(windows_boot_time().ok()?)?).ok()
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    {
        None
    }
}

#[cfg(all(test, windows))]
mod tests {
    #[test]
    fn windows_boot_precedes_process_start() {
        use prefrontal_process::{filetime_to_unix_millis, windows_process_start_time};
        let boot = u64::try_from(super::boot_at().unwrap()).unwrap();
        let start =
            filetime_to_unix_millis(windows_process_start_time(std::process::id()).unwrap())
                .unwrap();
        let now = std::time::SystemTime::UNIX_EPOCH
            .elapsed()
            .unwrap()
            .as_millis();
        assert!(
            0 < boot && boot <= start && u128::from(start) <= now,
            "boot={boot}, start={start}, now={now}"
        );
    }
}
