use std::sync::OnceLock;

use prefrontal_core_store::user_notice::{SayNotice, UserNotice};
use regex::Regex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub const KEY_QUIET: std::time::Duration = std::time::Duration::from_secs(3);

pub fn collapse_id(agent: &str, runner: &str, call_key: &str, key: Option<&str>) -> String {
    if let Some(key) = key {
        return keyed_collapse_id(agent, key);
    }
    let digest = Sha256::digest(format!("{runner}\n{call_key}"));
    format!("m:{}", &format!("{digest:x}")[..32])
}

pub fn keyed_collapse_id(agent: &str, key: &str) -> String {
    let mut digest = Sha256::new();
    digest.update((agent.len() as u64).to_be_bytes());
    digest.update(agent);
    digest.update(key);
    format!("m:k:{}", &format!("{:x}", digest.finalize())[..32])
}

pub fn plaintext(row: &UserNotice, message: &SayNotice, name: &str) -> Value {
    let mut value = json!({
        "kind": "agent_message",
        "agentId": row.sender_id,
        "sender": {"kind": row.sender_kind, "name": name, "id": row.sender_id},
        "callKey": message.call_key,
        "sessionId": message.session_id,
        "runner": message.runner,
        "harness": message.harness,
        "excerpt": message.excerpt,
        "level": row.delivered_severity,
        "eventAtMs": row.updated_at,
    });
    if let Some(key) = &row.key {
        value["key"] = json!(key);
    }
    value
}

pub fn retraction(agent: &str, collapse_id: &str, now: i64) -> Value {
    json!({"kind":"retraction", "agentId":agent, "agentMessageId":collapse_id, "eventAtMs":now})
}

pub fn excerpt(markdown: &str) -> String {
    static TAGS: OnceLock<Regex> = OnceLock::new();
    static LABELS: OnceLock<Regex> = OnceLock::new();
    static LINKS: OnceLock<Regex> = OnceLock::new();
    let tags =
        TAGS.get_or_init(|| Regex::new(r"(?is)</?[a-z][a-z0-9_-]*(?:\s+[^<>]*)?\s*/?>").unwrap());
    let labels = LABELS.get_or_init(|| {
        Regex::new(r#"(?i)\b(?:label|title|text)\s*=\s*(?:"([^"]*)"|'([^']*)')"#).unwrap()
    });
    let links = LINKS.get_or_init(|| Regex::new(r"!?\[([^\[\]]*)\]\([^\s()]+\)").unwrap());
    let message = prefrontal_ground::display_tags::plain(markdown);
    let readable = tags.replace_all(&message, |capture: &regex::Captures<'_>| {
        labels
            .captures(&capture[0])
            .and_then(|label| label.get(1).or_else(|| label.get(2)))
            .map_or_else(|| " ".into(), |label| format!(" {} ", label.as_str()))
    });
    let readable = links.replace_all(&readable, "$1");
    readable
        .replace(['`', '*'], "")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(200)
        .collect()
}
