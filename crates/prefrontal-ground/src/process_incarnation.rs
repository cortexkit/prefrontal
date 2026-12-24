//! Identifies one run of the core process.

/// A token for this core process. Sidekick and gather runs live only inside
/// the process that started them, so the sync treats their rows recorded under
/// another token as ended.
pub fn process_incarnation() -> &'static str {
    static INCARNATION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    INCARNATION.get_or_init(|| {
        let started = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        format!("{}-{started}", std::process::id())
    })
}
