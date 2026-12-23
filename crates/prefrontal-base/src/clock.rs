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
