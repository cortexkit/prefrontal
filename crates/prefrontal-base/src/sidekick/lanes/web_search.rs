//! Explore tasks in one sidekick call draw on a shared paid-search allowance,
//! so splitting a question across tasks cannot drain the search account.

use std::sync::Mutex;

/// Most paid web searches across all explore tasks in one sidekick call.
pub const WEB_SEARCH_CALL_BUDGET: u64 = 6;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct WebSearchCounts {
    pub calls: u64,
    pub admitted: u64,
    pub refused: u64,
}

#[derive(Debug, Default)]
pub struct WebSearchBudget {
    counts: Mutex<WebSearchCounts>,
}

impl WebSearchBudget {
    pub fn admit(&self) -> Result<(), crate::web_search_relay::WebSearchRelayError> {
        let mut counts = self.counts.lock().expect("web search counts");
        counts.calls += 1;
        if counts.admitted >= WEB_SEARCH_CALL_BUDGET {
            counts.refused += 1;
            return Err(crate::web_search_relay::WebSearchRelayError {
                code: "web_search_budget_exhausted",
                message: "This sidekick request has exhausted its shared web_search budget. Use repository tools for workspace code, read and grep for dependency sources under ~/.cargo/registry/src/*/<crate>-<version>/, or read a known documentation URL directly.".to_string(),
            });
        }
        counts.admitted += 1;
        Ok(())
    }

    pub fn counts(&self) -> WebSearchCounts {
        *self.counts.lock().expect("web search counts")
    }
}
