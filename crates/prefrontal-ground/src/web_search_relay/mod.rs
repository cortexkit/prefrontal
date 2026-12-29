//! Plexus transport and reply rendering for sidekick readers' budgeted web search.

#[cfg(any(test, feature = "test-support"))]
#[path = "fixtures_tests.rs"]
pub mod fixtures;
#[cfg(test)]
mod tests;
mod transport;
pub use transport::LazyPlexusToolCall;

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::{json, Map, Value};

pub const PLEXUS_MODULE_ID: &str = "plexus";
/// The tool name on the reader's surface and in Plexus's catalog.
pub const WEB_SEARCH_TOOL_NAME: &str = "web_search";

/// Legacy assertion input is stripped: the daemon's route stamp, rather than
/// a model-supplied agent_assertion token, identifies the agent making the search.
pub const AGENT_ASSERTION_ARGUMENT: &str = "agent_assertion";
/// Longest a sidekick's relayed search may take.
pub const WEB_SEARCH_DEADLINE: Duration = Duration::from_secs(30);
pub const MALFORMED_SEARCH_REPLY: &str =
    "web_search failed: the search provider's reply couldn't be read. Retry in a minute.";

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Transport proof, not error text, decides whether a call may be retried.
#[derive(Debug, Clone, PartialEq)]
pub enum PlexusCallFailure {
    NotSent(PlexusNotSent),
    OutcomeUnknown(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlexusNotSent {
    pub message: String,
    /// Preserve named route refusals for the withdrawal caller policy. A lost
    /// connection has no refusal and may be retried; an ended scope is final.
    pub refusal: Option<subc_protocol::ErrorBody>,
}

impl From<String> for PlexusNotSent {
    fn from(message: String) -> Self {
        Self {
            message,
            refusal: None,
        }
    }
}
impl From<&str> for PlexusNotSent {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}
impl std::fmt::Display for PlexusNotSent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl PlexusCallFailure {
    pub fn not_sent_refusal(error: subc_protocol::ErrorBody) -> Self {
        Self::NotSent(PlexusNotSent {
            message: format!("{}: {}", error.code, error.message),
            refusal: Some(error),
        })
    }

    pub fn into_withdrawal_error(self) -> subc_protocol::ErrorBody {
        match self {
            Self::NotSent(PlexusNotSent {
                refusal: Some(error),
                ..
            }) => error,
            other => subc_protocol::ErrorBody::new("module_timeout", other.to_string()),
        }
    }
}

impl std::fmt::Display for PlexusCallFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSent(error) => error.fmt(f),
            Self::OutcomeUnknown(message) => f.write_str(message),
        }
    }
}

/// Sends one serialized plexus tool frame, distinguishing pre-send failures
/// from a lost reply. Provider error frames are answers, returned as JSON.
pub trait PlexusToolCall: Send + Sync {
    fn call(&self, frame: Vec<u8>) -> BoxFuture<'_, Result<Value, PlexusCallFailure>>;
    fn call_scoped<'a>(
        &'a self,
        frame: Vec<u8>,
        context: &'a prefrontal_core_store::relay_record::RelayContext,
    ) -> BoxFuture<'a, Result<Value, PlexusCallFailure>> {
        Box::pin(async move {
            crate::outbound_scope::check_relay_context(context, "plexus")
                .map_err(PlexusCallFailure::not_sent_refusal)?;
            self.call(frame).await
        })
    }

    /// Opaque adapters conservatively mark a send possible before invoking
    /// transport. The production port marks it only after route open, so a
    /// timeout while connecting or opening is still provably not sent.
    fn call_scoped_with_progress<'a>(
        &'a self,
        frame: Vec<u8>,
        context: &'a prefrontal_core_store::relay_record::RelayContext,
        may_have_sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, PlexusCallFailure>> {
        Box::pin(async move {
            crate::outbound_scope::check_relay_context(context, "plexus")
                .map_err(PlexusCallFailure::not_sent_refusal)?;
            may_have_sent.store(true, Ordering::SeqCst);
            crate::outbound_scope::core_plexus_call_scoped(self, frame, context, None).await
        })
    }
}

/// A refusal or failure of the relay itself. Plexus's own refusals come back as rendered text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebSearchRelayError {
    pub code: &'static str,
    pub message: String,
}

/// Keep the reader's search arguments but strip legacy assertion tokens.
pub fn search_request(arguments: &Map<String, Value>) -> Value {
    let mut arguments = arguments.clone();
    arguments.remove(AGENT_ASSERTION_ARGUMENT);
    json!({"name": WEB_SEARCH_TOOL_NAME, "arguments": arguments})
}

pub enum WebSearchReply<'a> {
    Results(&'a Value),
    Refused(SearchRefusal),
}

/// Reads a tool-result/v1 reply from `structuredContent`, using `isError` to
/// tell results from a refusal (whose code is `errorCode`). Without
/// `structuredContent`, falls back to the older `result` or `error` member,
/// which Plexus keeps sending until it switches to tool-result/v1 alone.
pub fn web_search_reply(reply: &Value) -> Option<WebSearchReply<'_>> {
    if reply["isError"] == true {
        let error = reply.get("structuredContent").unwrap_or(&Value::Null);
        let code = reply.get("errorCode").unwrap_or(&error["code"]);
        return Some(WebSearchReply::Refused(SearchRefusal::new(code, error)));
    }
    if let Some(structured) = reply.get("structuredContent") {
        return (reply["isError"] == false && structured["results"].is_array())
            .then_some(WebSearchReply::Results(structured));
    }
    if let Some(result) = reply.get("result") {
        (reply.get("isError").is_none() || reply["isError"] == false)
            .then_some(result)
            .filter(|result| result["results"].is_array())
            .map(WebSearchReply::Results)
    } else {
        reply
            .get("error")
            .map(|error| WebSearchReply::Refused(SearchRefusal::new(&error["code"], error)))
    }
}

fn text_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Plexus's result as the model reads it: a count line (saying once when the
/// results came from plexus's cache, and how many plexus left out to keep its
/// reply under the size a runner accepts), then each result numbered with its
/// title, url, published date when plexus has one, and excerpt.
pub fn render_results(result: &Value) -> String {
    let cached = result.get("cached").and_then(Value::as_bool) == Some(true);
    let cached_note = if cached { " (cached)" } else { "" };
    let results = result
        .get("results")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    if results.is_empty() {
        return format!("No web results{cached_note}.");
    }
    let noun = if results.len() == 1 {
        "result"
    } else {
        "results"
    };
    let found = result.get("results_found").and_then(Value::as_u64);
    let omitted = result.get("results_omitted").and_then(Value::as_u64);
    let mut text = match (found, omitted) {
        (Some(found), Some(omitted)) if omitted > 0 => format!(
            "{} of {found} web results{cached_note}. The other {omitted} were left out to keep the reply small enough to deliver:",
            results.len()
        ),
        _ => format!("{} web {noun}{cached_note}:", results.len()),
    };
    for (index, item) in results.iter().enumerate() {
        text.push_str(&format!(
            "\n\n{}. {}",
            index + 1,
            text_field(item, "title")
                .map(collapse_whitespace)
                .unwrap_or_else(|| "(untitled)".to_string())
        ));
        if let Some(url) = text_field(item, "url") {
            text.push_str(&format!("\n   {url}"));
        }
        if let Some(published) = text_field(item, "published_at") {
            // RFC 3339 from plexus; the model needs the day, not the millisecond.
            let day = published.split('T').next().unwrap_or(published);
            text.push_str(&format!("\n   Published {day}"));
        }
        if let Some(excerpt) = text_field(item, "excerpt") {
            text.push_str(&format!("\n   {}", collapse_whitespace(excerpt)));
        }
    }
    text
}

/// A wait in whole seconds, rounded up, in words.
fn wait_words(retry_after_ms: u64) -> String {
    let seconds = retry_after_ms.div_ceil(1_000).max(1);
    let (minutes, rest) = (seconds / 60, seconds % 60);
    let unit = |count: u64, one: &str| {
        if count == 1 {
            format!("1 {one}")
        } else {
            format!("{count} {one}s")
        }
    };
    match (minutes, rest) {
        (0, _) => unit(rest, "second"),
        (_, 0) => unit(minutes, "minute"),
        _ => format!("{} {}", unit(minutes, "minute"), unit(rest, "second")),
    }
}

pub struct SearchRefusal {
    code: &'static str,
    field: Option<&'static str>,
    backend: Option<&'static str>,
    retry_after_ms: Option<u64>,
}

fn allowlisted(value: &Value, known: &[&'static str]) -> Option<&'static str> {
    let value = value.as_str()?;
    known.iter().copied().find(|name| *name == value)
}

impl SearchRefusal {
    fn new(code: &Value, error: &Value) -> Self {
        Self {
            code: allowlisted(
                code,
                &[
                    "rate_limited",
                    "invalid_query",
                    "policy_blocked",
                    "agent_not_granted",
                    "backend_unavailable",
                    "backend_quarantined",
                    "backend_ambiguous",
                    "assertion_wrong_surface",
                    "web_search_code_lookup",
                    "tool_schema_changed",
                    cortexkit_role_tool_provider::errors::TOOL_MAJOR_CHANGED,
                ],
            )
            .unwrap_or("unknown"),
            field: allowlisted(
                &error["field"],
                &[
                    "query",
                    "max_results",
                    "num_results",
                    "recency",
                    "include_domains",
                    "exclude_domains",
                ],
            ),
            backend: allowlisted(&error["backend"], &["exa"]),
            retry_after_ms: error["retry_after_ms"].as_u64(),
        }
    }

    pub fn web_search_result(&self) -> Value {
        json!({"outcome":"refused", "code":self.code, "text":self.render()})
    }

    fn render(&self) -> String {
        let code = self.code;
        let backend = self.backend.unwrap_or("the search backend");
        let head = format!("web_search was refused ({code}):");
        match code {
        "rate_limited" => match self.retry_after_ms {
            Some(retry_after_ms) => format!(
                "{head} the web search rate limit is reached. Retry in {} (retry_after_ms {retry_after_ms}).",
                wait_words(retry_after_ms)
            ),
            None => format!("{head} the web search rate limit is reached. Retry in a minute."),
        },
        "invalid_query" => {
            match self.field {
                Some(field) => format!("{head} the `{field}` argument is not valid. Correct it and search again."),
                None => format!("{head} an argument is not valid. Correct it and search again."),
            }
        }
        "policy_blocked" => format!(
            "{head} a plexus policy blocks this web search. An operator must change the policy; retrying fails the same way until then."
        ),
        "agent_not_granted" => format!(
            "{head} plexus holds no web search grant for this agent. An operator must grant it; retrying fails the same way until then."
        ),
        "backend_unavailable" => {
            format!("{head} {backend} is unavailable right now. Retry in a little while.")
        }
        "backend_quarantined" => format!(
            "{head} {backend} is quarantined pending operator review; retrying fails the same way until an operator clears it."
        ),
        "backend_ambiguous" => format!(
            "{head} more than one plexus connection could serve this search, and plexus will not pick whose account pays. An operator must leave one; retrying fails the same way until then."
        ),
        "assertion_wrong_surface" => format!("{head} plexus did not accept this agent's signed assertion: agent assertion is for a different surface."),
        "web_search_code_lookup" => format!("{head} web_search doesn't look up source code. For public repositories use the code search tool, if you have one. For a dependency, read its source on disk (for Rust, ~/.cargo/registry/src). For a commit, use git."),
        "tool_schema_changed" | cortexkit_role_tool_provider::errors::TOOL_MAJOR_CHANGED =>
            format!("{head} the search provider changed this tool's definition, so the call didn't run. Retry it."),
        _ => format!("{head} the search provider refused this search with a code prefrontal doesn't recognise. Retrying may fail the same way."),
    }
    }
}

#[cfg(test)]
fn render_refusal(error: &Value) -> String {
    SearchRefusal::new(&error["code"], error).render()
}
