use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

/// A time in milliseconds as UTC text with whole seconds, for texts people and agents read.
pub fn iso(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|time| time.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| ms.to_string())
}

pub fn now_ms() -> i64 {
    // A SystemTime before UNIX_EPOCH means the host clock reads pre-1970: a broken host, not a
    // transient. Do NOT panic (the old .expect): now_ms is called INLINE from every RPC handler
    // (claim_completion, transition_task, terminalize_with_intents), so a panic crashes the daemon
    // process on a clock glitch: a far worse failure than a clamp. SATURATE to 0 + log loudly
    // instead: zero happy-path cost (no per-call atomic: the user rejects hot-path overhead for
    // rare failures), and 0 is the least-harmful sentinel (a clamped now only makes deadlines fire
    // eagerly, never silently-never). A misconfigured clock is surfaced in the log, not by a crash.
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(_) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: system clock is before UNIX_EPOCH (1970): clamping now_ms to 0; host clock is misconfigured"
            );
            0
        }
    }
}

pub fn compact_duration(total_seconds: f64) -> String {
    let seconds = total_seconds.max(0.0).floor() as i64;
    if seconds < 60 {
        return format!("{seconds}s");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        return format!("{minutes}m");
    }
    let hours = minutes / 60;
    if hours < 24 {
        let remainder = minutes % 60;
        return if remainder > 0 {
            format!("{hours}h {remainder}m")
        } else {
            format!("{hours}h")
        };
    }
    let days = hours / 24;
    let remainder = hours % 24;
    if remainder > 0 {
        format!("{days}d {remainder}h")
    } else {
        format!("{days}d")
    }
}

pub fn age_since(now_ms: i64, at_ms: i64) -> String {
    compact_duration(now_ms.saturating_sub(at_ms) as f64 / 1_000.0)
}

#[cfg(test)]
mod duration_tests {
    use super::compact_duration;

    /// The recorded render examples hold no age at a unit boundary, so they don't
    /// notice a boundary that moved by one.
    #[test]
    fn compact_duration_changes_unit_exactly_at_each_boundary() {
        for (seconds, expected) in [
            (0.0, "0s"),
            (59.9, "59s"),
            (60.0, "1m"),
            (3_599.0, "59m"),
            (3_600.0, "1h"),
            (3_660.0, "1h 1m"),
            (86_399.0, "23h 59m"),
            (86_400.0, "1d"),
            (90_000.0, "1d 1h"),
            (172_800.0, "2d"),
        ] {
            assert_eq!(compact_duration(seconds), expected, "{seconds}s");
        }
    }
}
