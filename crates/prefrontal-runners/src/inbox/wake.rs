//! Immutable display facts for the inbox payload frozen at bytes commit.

use cortexkit_role_tool_display::{
    Principal, WakeItem, WakeRecord, WakeWrite, MAX_WAKE_ITEMS, MAX_WAKE_RECORD_BYTES,
};
use regex::Regex;
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{LazyLock, Mutex, OnceLock},
    time::Duration,
};

pub mod builder;
pub use builder::freeze;

/// Bridge Principal JSON from core's protocol 0.33.4 to display's protocol 0.34.1.
/// Core's daemon connection and runner requests remain on protocol 0.33.4.
pub fn display_principal(
    principal: &subc_protocol::Principal,
) -> Result<Principal, serde_json::Error> {
    serde_json::from_value(serde_json::to_value(principal)?)
}

pub fn excerpt(text: &str) -> String {
    let mut chars = text.chars();
    let mut out: String = chars.by_ref().take(200).collect();
    if chars.next().is_some() {
        out.pop();
        out.push('…');
    }
    out
}

fn strip_excerpt_refs(text: &str) -> String {
    static REFS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?:[\w.@%+-]*[:/\\])*",
            r"\b(?:acc|agent|ask|bg|ct|el|inbox|pm|rm|ses|sk|task|wi)_[A-Za-z0-9_-]+\b",
            r"(?:[.:/\\]+[\w@%+-]+)*",
        ))
        .unwrap()
    });
    let mut out = String::new();
    let mut cursor = 0;
    for reference in REFS.find_iter(text) {
        let mut before = &text[cursor..reference.start()];
        let mut after = &text[reference.end()..];
        // Drop paired delimiters only when the ref is all they contain, and a
        // `key=` naming the removed value.
        loop {
            let left = before.trim_end();
            let right = after.trim_start();
            if let Some(key) = left.strip_suffix('=') {
                let name = key.trim_end_matches(|c: char| c.is_alphanumeric() || c == '_');
                if name.len() < key.len() {
                    before = name;
                    continue;
                }
            }
            let close = match left.chars().next_back() {
                Some('[') => ']',
                Some('(') => ')',
                Some('"') if left == before && right == after => '"',
                _ => break,
            };
            let Some(rest) = right.strip_prefix(close) else {
                break;
            };
            before = &left[..left.len() - 1];
            after = rest;
        }
        let left = before.trim_end_matches([' ', '\t']);
        if left.len() < before.len() {
            if let Some(rest) = left.strip_suffix("on").or_else(|| left.strip_suffix("On")) {
                if rest.is_empty() || rest.ends_with(char::is_whitespace) {
                    before = rest;
                }
            }
        }
        if after.starts_with(['.', ',', ';', ':', '!', '?', ')', ']']) {
            before = before.trim_end();
        }
        out.push_str(before);
        cursor = text.len() - after.len();
    }
    out.push_str(&text[cursor..]);
    out
}

/// The apps draw this text as-is, so keep readable labels rather than markup
/// and drop whole references rather than showing fragments without their IDs.
fn display_excerpt(text: &str) -> Option<String> {
    static BLOCKS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?m)^\s*(?:`{3,}[^\n]*|~{3,}[^\n]*|(?:#{1,6}|>|[-+*]|\d+[.)])(?:[ \t]+|$))")
            .unwrap()
    });
    static LINKS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"!?\[([^\[\]\n]*)\]\([^\s()]+(?:[ \t]+["'][^\n]*?["'])?\)"#).unwrap()
    });
    static TAGS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"</?[a-zA-Z][\w-]*(?:\s+[^<>]*)?\s*/?>").unwrap());
    static EMPHASIS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\b_{1,3}([^_\n]+)_{1,3}\b").unwrap());
    let text = BLOCKS.replace_all(text, "");
    let text = LINKS.replace_all(&text, "$1");
    let text = TAGS.replace_all(&text, " ");
    let text = EMPHASIS.replace_all(&text, "$1");
    let text = strip_excerpt_refs(&text.replace(['`', '*', '~'], ""));
    let compact = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.is_empty() {
        return None;
    }
    if let Some((end, _)) = compact.char_indices().nth(200) {
        let (last, ch) = compact[..end].char_indices().next_back().unwrap();
        let prefix = &compact[..last];
        let cut = if ch == ' ' {
            prefix
        } else {
            prefix.rsplit_once(' ').map_or(prefix, |(words, _)| words)
        };
        Some(format!("{cut}…"))
    } else {
        Some(compact)
    }
}

pub fn bounded_record(items: Vec<WakeItem>) -> Result<WakeRecord, serde_json::Error> {
    let total = items.len();
    let mut record = WakeRecord::new(items.into_iter().take(MAX_WAKE_ITEMS).collect());
    loop {
        record.omitted_items =
            (record.items.len() < total).then_some((total - record.items.len()) as u64);
        if serde_jcs::to_vec(&record)?.len() <= MAX_WAKE_RECORD_BYTES {
            return Ok(record);
        }
        record.items.pop();
    }
}

fn warning(code: &str, session: &str, send_id: &str) {
    static WARNED: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
    if prefrontal_core::held_memory::once("inbox.wake_warnings", &WARNED)
        .lock()
        .expect("wake warning lock")
        .insert(code.into())
    {
        tracing::warn!(code, session, send_id, "wake display write skipped");
    }
}

#[async_trait::async_trait]
pub trait DisplayPort: Send + Sync {
    async fn server(&self) -> Result<Option<String>, String>;
    async fn write(
        &self,
        module: &str,
        arguments: Value,
    ) -> Result<Value, subc_client_rs::CallError>;
}

struct SubcDisplayPort<'a>(&'a Path, &'a crate::catalog_follower::CatalogSlot);

#[async_trait::async_trait]
impl DisplayPort for SubcDisplayPort<'_> {
    async fn server(&self) -> Result<Option<String>, String> {
        crate::catalog_follower::wake_display_server(self.0, self.1)
            .await
            .map_err(|e| format!("{e:?}"))
    }

    async fn write(
        &self,
        module: &str,
        arguments: Value,
    ) -> Result<Value, subc_client_rs::CallError> {
        crate::catalog_follower::call_display(
            self.0,
            self.1,
            module,
            "wake-record",
            json!({"name":"display.write", "arguments":arguments}),
            Duration::from_secs(2),
        )
        .await
    }
}

/// Discovery, connection and write share one deadline; none can prevent the following send.
pub async fn write_before_send(port: &dyn DisplayPort, bytes: &[u8]) {
    let write: WakeWrite = match serde_json::from_slice(bytes) {
        Ok(write) => write,
        Err(_) => {
            warning("invalid_params", "", "");
            return;
        }
    };
    if write
        .check(&Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        })
        .is_err()
    {
        warning("invalid_params", &write.session, &write.send_id);
        return;
    }
    let outcome = tokio::time::timeout(Duration::from_secs(2), async {
        let module = match port.server().await {
            Ok(Some(module)) => module,
            Ok(None) => return,
            Err(error) => { tracing::debug!(%error, "wake display discovery unavailable"); return; }
        };
        match port.write(&module, serde_json::from_slice(bytes).expect("validated wake bytes")).await {
            Ok(reply) if reply["status"] == "stored" || reply["status"] == "already_stored" => {}
            Ok(reply) => tracing::debug!(%reply, "wake display response"),
            Err(subc_client_rs::CallError::Module(error)) if ["display_write_conflict", "display_too_large", "invalid_params", "display_writer_unverified"].contains(&error.code.as_str()) => warning(&error.code, &write.session, &write.send_id),
            Err(error) => tracing::debug!(%error, session = %write.session, send_id = %write.send_id, "wake display transport unavailable"),
        }
    }).await;
    if outcome.is_err() {
        tracing::debug!(session = %write.session, send_id = %write.send_id, "wake display deadline elapsed");
    }
}

pub async fn write(
    connection: &Path,
    catalog_consumer: &crate::catalog_follower::CatalogSlot,
    bytes: &[u8],
) {
    write_before_send(&SubcDisplayPort(connection, catalog_consumer), bytes).await;
}

#[cfg(test)]
mod tests;
