//! Readings of the host itself: its one-minute load, read by the worktree
//! pool's load gate, and how long the person has been idle at it.

use super::ManagerRuntime;

/// How long keyboard and mouse may rest before the person counts as away.
const PRESENCE_HOLD_SECONDS: f64 = 90.0;

/// How long a question waits past its time on Alfonso's word alone. Some Linux desktops never
/// report that the person has left, so an unlocked computer would hold every question for good.
const REPORTED_PRESENCE_HOLD_MS: i64 = 30 * 60_000;

impl ManagerRuntime {
    /// One-minute load in load-average units. An unknown reading counts as
    /// loaded, so the pool skips audits and refill on that tick.
    pub(crate) fn host_load_1m(&self) -> f64 {
        #[cfg(windows)]
        return self
            .pool_load_probe
            .lock()
            .unwrap()
            .current_load()
            .unwrap_or(f64::INFINITY);
        #[cfg(unix)]
        unix_load_1m()
    }

    /// How long a question whose time is up still waits because the person is at a computer
    /// and can answer it, or `None` when nobody is there. macOS says how long keyboard and
    /// mouse have rested, so there it waits until the person leaves. Elsewhere only Alfonso
    /// knows, and its report counts for a limited time. After a start or a lost connection that
    /// report is waited for.
    pub(crate) async fn elapsed_ask_hold_ms(&self, now: i64) -> Option<i64> {
        match read_local_idle_seconds().await {
            Some(idle) => (idle < PRESENCE_HOLD_SECONDS).then_some(i64::MAX),
            None => {
                let holder = self.status_line_holder();
                if holder.presence.holds_defaults_until_first_read() {
                    return Some(i64::MAX);
                }
                (holder.presence.summary(now).location == cortexkit_presence::Where::Computer)
                    .then_some(REPORTED_PRESENCE_HOLD_MS)
            }
        }
    }
}

#[cfg(unix)]
fn unix_load_1m() -> f64 {
    if let Ok(content) = std::fs::read_to_string("/proc/loadavg") {
        return content
            .split_whitespace()
            .next()
            .and_then(|value| value.parse().ok())
            .unwrap_or(f64::INFINITY);
    }
    if let Ok(output) = prefrontal_process::Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
    {
        let value = String::from_utf8_lossy(&output.stdout)
            .trim_matches(|ch: char| ch == '{' || ch == '}' || ch.is_whitespace())
            .split_whitespace()
            .next()
            .and_then(|value| value.parse().ok());
        return value.unwrap_or(f64::INFINITY);
    }
    f64::INFINITY
}

async fn read_local_idle_seconds() -> Option<f64> {
    #[cfg(any(test, feature = "test-support"))]
    if let Ok(raw) = std::env::var("ALFONSO_CORE_TEST_IDLE_SECONDS") {
        return raw.parse::<f64>().ok();
    }
    read_local_idle_seconds_platform().await
}

#[cfg(target_os = "macos")]
async fn read_local_idle_seconds_platform() -> Option<f64> {
    let task = tokio::task::spawn_blocking(|| {
        prefrontal_process::Command::new("ioreg")
            .args(["-c", "IOHIDSystem", "-d", "4", "-r"])
            .output()
    });
    let output = tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .ok()?
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_hid_idle_nanos(&stdout).map(|nanos| nanos as f64 / 1_000_000_000.0)
}

#[cfg(not(target_os = "macos"))]
async fn read_local_idle_seconds_platform() -> Option<f64> {
    None
}

// `ioreg` is a macOS-only source, so non-macOS builds never need this parser.
#[cfg(target_os = "macos")]
fn parse_hid_idle_nanos(stdout: &str) -> Option<u64> {
    let idx = stdout.find("\"HIDIdleTime\"")?;
    let after = &stdout[idx..];
    let eq = after.find('=')?;
    let digits: String = after[eq + 1..]
        .chars()
        .skip_while(|c| c.is_whitespace())
        .take_while(|c| c.is_ascii_digit())
        .collect();
    if digits.is_empty() {
        None
    } else {
        digits.parse().ok()
    }
}
