//! Operations that drive internal state directly, for the end-to-end tests only.
//!
//! `diagnostics_enabled` decides whether they run, and only builds with the
//! `test-support` feature advertise them. So a release build neither lists nor
//! runs them.

pub const OPERATIONS: [&str; 7] = [
    "manager.status",
    "manager.task_state",
    "manager.gate_eval",
    "manager.run_sweep",
    "manager.run_inbox_pass",
    "manager.force_state",
    "manager.get_intent",
];

pub fn handles(method: &str) -> bool {
    OPERATIONS.contains(&method)
}
