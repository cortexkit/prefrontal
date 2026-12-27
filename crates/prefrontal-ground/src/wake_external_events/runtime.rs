//! Wake probe failures surfaced in core health.

/// How long an agent's wake delivery may be held by failing status probes
/// before core's health turns degraded and names the agent.
pub const WAKE_PROBE_FAILURE_HEALTH_MS: i64 = 15 * 60 * 1_000;

/// One agent whose wakes are held because the host cannot answer the session
/// status probe. A held wake is never delivered blind; this record only makes
/// the hold visible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeProbeFailure {
    pub session_id: String,
    /// When the current unbroken run of probe failures began.
    pub since_ms: i64,
    /// Creation time of the oldest fire the failing probe is holding back.
    pub oldest_fire_created_at: i64,
    /// The latest probe failure, as the probe reported it.
    pub cause: String,
}
prefrontal_core::held_bytes!(WakeProbeFailure { session_id });
