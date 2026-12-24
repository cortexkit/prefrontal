//! Degraded semantics tracking and reporting.
//!
//! A newest source that fails to parse or render serves the last good revision,
//! logs once per source hash, is reported by `persona.check`, and makes the next
//! `work(show)` print a one-line header naming the served revision and the failing
//! source with its error.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

use serde::{Deserialize, Serialize};

static LOGGED_FAILING_SOURCES: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
static PENDING_DEGRADED_NOTICE: OnceLock<Mutex<Option<DegradedNotice>>> = OnceLock::new();

/// Notice describing a degraded role resolution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DegradedNotice {
    pub role_id: String,
    pub served_revision: String,
    pub failing_source: String,
    pub error: String,
}

impl DegradedNotice {
    pub fn new(
        role_id: impl Into<String>,
        served_revision: impl Into<String>,
        failing_source: impl Into<String>,
        error: impl Into<String>,
    ) -> Self {
        Self {
            role_id: role_id.into(),
            served_revision: served_revision.into(),
            failing_source: failing_source.into(),
            error: error.into(),
        }
    }

    /// Formats the single-line header expected by `work(show)` naming the served
    /// revision and the failing source with its error.
    pub fn one_line_header(&self) -> String {
        format!(
            "degraded role `{}`: serving revision `{}`, newest source `{}` failed: {}",
            self.role_id, self.served_revision, self.failing_source, self.error
        )
    }
}

/// Log once per failing source revision hash.
pub fn log_degraded_once(
    role_id: &str,
    failing_source: &str,
    served_revision: &str,
    error: &str,
) -> bool {
    let mut logged =
        prefrontal_core::held_memory::once("persona.failing_sources", &LOGGED_FAILING_SOURCES)
            .lock()
            .expect("lock LOGGED_FAILING_SOURCES");

    let is_first = logged.insert(failing_source.to_string());
    if is_first {
        eprintln!(
            "[persona-role] DEGRADED: role `{role_id}` newest source `{failing_source}` failed: {error}; serving revision `{served_revision}`"
        );
    }
    is_first
}

/// Check if a failing source hash has been logged.
pub fn has_logged_failing_source(failing_source: &str) -> bool {
    prefrontal_core::held_memory::once("persona.failing_sources", &LOGGED_FAILING_SOURCES)
        .lock()
        .map(|logged| logged.contains(failing_source))
        .unwrap_or(false)
}

/// Clear logged failing sources (for test isolation).
pub fn clear_logged_failing_sources() {
    if let Ok(mut logged) =
        prefrontal_core::held_memory::once("persona.failing_sources", &LOGGED_FAILING_SOURCES)
            .lock()
    {
        logged.clear();
    }
}

/// Record a degraded notice for the next `work(show)` call.
pub fn record_degraded_notice(
    role_id: &str,
    served_revision: &str,
    failing_source: &str,
    error: &str,
) {
    let notice = DegradedNotice::new(role_id, served_revision, failing_source, error);
    if let Ok(mut pending) = PENDING_DEGRADED_NOTICE
        .get_or_init(|| Mutex::new(None))
        .lock()
    {
        *pending = Some(notice);
    }
}

/// Consume the pending degraded notice for the next `work(show)` call.
pub fn take_degraded_notice() -> Option<DegradedNotice> {
    PENDING_DEGRADED_NOTICE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .ok()?
        .take()
}

/// Peek at the pending degraded notice without consuming it.
pub fn peek_degraded_notice() -> Option<DegradedNotice> {
    PENDING_DEGRADED_NOTICE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .ok()?
        .clone()
}

/// Clear pending degraded notices (for test isolation).
pub fn clear_degraded_notices() {
    if let Ok(mut pending) = PENDING_DEGRADED_NOTICE
        .get_or_init(|| Mutex::new(None))
        .lock()
    {
        *pending = None;
    }
}
