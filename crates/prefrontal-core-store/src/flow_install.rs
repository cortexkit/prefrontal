//! Shared flow manifest validation, sink stamps and historical schema migrations.
use crate::consent_card::Refusal;
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::Value;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowInstallAuthor<'a> {
    Scope(&'a str),
    Operator,
    Local,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FlowAudience {
    Global,
    Workspace { id: String },
    Agent { id: String },
}

impl FlowAudience {
    pub fn from_manifest(manifest: &Value) -> Result<Option<Self>, Refusal> {
        let Some(value) = manifest.get("audience") else {
            return Ok(None);
        };
        let audience: Self = serde_json::from_value(value.clone()).map_err(|e| {
            Refusal::new(
                "elicitation_invalid_request",
                format!("invalid audience: {e}"),
            )
        })?;
        if matches!(&audience, Self::Global)
            && value.as_object().is_none_or(|object| object.len() != 1)
        {
            return Err(Refusal::new(
                "elicitation_invalid_request",
                "global audience must contain only kind",
            ));
        }
        if matches!(&audience, Self::Workspace { id } | Self::Agent { id } if id.trim().is_empty())
        {
            return Err(Refusal::new(
                "elicitation_invalid_request",
                "audience id is empty",
            ));
        }
        Ok(Some(audience))
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FlowInstallCard {
    pub flow_id: String,
    pub version: i64,
    pub code_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_identity: Option<FlowInstallIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secrets: Option<Vec<FlowInstallSecret>>,
    pub script: String,
    pub manifest_json: String,
    pub author: Value,
    pub placement: Option<String>,
    #[serde(default)]
    pub warnings: Value,
    #[serde(default)]
    pub dry_run_summary: Value,
    #[serde(default)]
    pub token_usage: Value,
    /// Basal's plain-text account of its dry run, sent beside the raw
    /// `dry_run_summary`. Core stores it with the install request and forwards
    /// it unchanged to a consent provider that can show it; core never derives
    /// it from the raw summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dry_run_text: Option<DryRunText>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FlowInstallIdentity {
    pub flow_id: String,
    pub version: i64,
    pub code_hash: String,
    pub install_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FlowInstallSecret {
    pub request_id: String,
    pub statement_b64url: String,
}

/// A closed object whose caps match Basal's and Cingulate's, so anything core
/// accepts is also accepted downstream. Over-cap input is refused, never cut.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DryRunText {
    pub summary: String,
    pub would: Vec<String>,
    pub problems: Vec<String>,
}

pub const DRY_RUN_TEXT_SUMMARY_MAX_BYTES: usize = 300;
pub const DRY_RUN_TEXT_MAX_ITEMS: usize = 8;
pub const DRY_RUN_TEXT_ITEM_MAX_BYTES: usize = 200;

impl DryRunText {
    pub fn validate(&self) -> Result<(), Refusal> {
        let over = |field: String, cap: String| {
            Refusal::new(
                "dry_run_text_over_cap",
                format!("dry_run_text.{field} is over its cap of {cap}"),
            )
        };
        let check = |field: String, text: &str, max: usize| {
            if text.len() > max {
                return Err(over(field, format!("{max} bytes")));
            }
            if text.chars().any(char::is_control) {
                return Err(Refusal::new(
                    "dry_run_text_not_plain",
                    format!("dry_run_text.{field} contains a control character"),
                ));
            }
            Ok(())
        };
        check(
            "summary".into(),
            &self.summary,
            DRY_RUN_TEXT_SUMMARY_MAX_BYTES,
        )?;
        for (name, items) in [("would", &self.would), ("problems", &self.problems)] {
            if items.len() > DRY_RUN_TEXT_MAX_ITEMS {
                return Err(over(name.into(), format!("{DRY_RUN_TEXT_MAX_ITEMS} items")));
            }
            for (index, item) in items.iter().enumerate() {
                check(
                    format!("{name}[{index}]"),
                    item,
                    DRY_RUN_TEXT_ITEM_MAX_BYTES,
                )?;
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FlowInstallGrant {
    pub flow_id: String,
    pub version: i64,
    pub grant_kind: String,
    pub agent_id: String,
    pub digest_max: Option<String>,
    pub break_through_requested: Option<bool>,
    pub facts_text: Option<bool>,
    pub claim_source_kind: String,
}
pub fn code_hash(script: &str, manifest: &str) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"basal-code-hash-v1\0");
    for bytes in [script.as_bytes(), manifest.as_bytes()] {
        h.update(&(bytes.len() as u64).to_le_bytes());
        h.update(bytes);
    }
    h.finalize().to_hex().to_string()
}

/// Reads the manifest's storage epoch, defaulting manifests from before epochs
/// existed to the original state layout.
pub fn state_epoch(manifest: &Value) -> Result<i64, Refusal> {
    let Some(value) = manifest.get("state_epoch") else {
        return Ok(1);
    };
    value
        .as_i64()
        .filter(|epoch| (1..=i32::MAX as i64).contains(epoch))
        .ok_or_else(|| {
            Refusal::new(
                "flow_install_state_epoch_invalid",
                "manifest.state_epoch must be an integer from 1 through 2147483647",
            )
        })
}

impl FlowInstallCard {
    pub fn validate_install_id(&self) -> Result<&str, Refusal> {
        let id = self.install_id.as_deref().ok_or_else(|| {
            Refusal::new(
                "flow_install_id_required",
                "flow_install.install_id is required",
            )
        })?;
        if id.is_empty()
            || id.len() > 64
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(Refusal::new(
                "flow_install_id_invalid",
                "install_id must be 1-64 ASCII letters, digits, underscores or hyphens",
            ));
        }
        Ok(id)
    }
    pub fn author_kind(&self) -> Result<FlowInstallAuthor<'_>, Refusal> {
        if let Some(object) = self.author.as_object().filter(|o| o.len() == 1) {
            if let Some(scope) = object.get("scope").and_then(Value::as_str) {
                return Ok(FlowInstallAuthor::Scope(scope));
            }
            if object.get("operator").and_then(Value::as_bool) == Some(true) {
                return Ok(FlowInstallAuthor::Operator);
            }
            if object.get("local").and_then(Value::as_bool) == Some(true) {
                return Ok(FlowInstallAuthor::Local);
            }
        }
        Err(Refusal::new(
            "elicitation_invalid_request",
            r#"author must be exactly {"scope":"<scope_ref>"}, {"operator":true} or {"local":true}"#,
        ))
    }
    pub fn manifest(&self) -> Result<Value, Refusal> {
        let invalid = |s| Refusal::new("elicitation_invalid_request", s);
        if self.placement.as_deref() == Some("") {
            return Err(invalid("flow_install.placement must not be empty"));
        }
        if self.script.len() > 256 * 1024
            || self.manifest_json.len() > 64 * 1024
            || self.dry_run_summary.to_string().len() > 32 * 1024
        {
            return Err(invalid("flow card exceeds size cap"));
        }
        if let Some(text) = &self.dry_run_text {
            text.validate()?;
        }
        if self.code_hash != code_hash(&self.script, &self.manifest_json) {
            return Err(Refusal::new(
                "flow_install_hash_mismatch",
                "code hash differs from exact bytes",
            ));
        }
        let m: Value = serde_json::from_str(&self.manifest_json)
            .map_err(|_| Refusal::new("flow_install_manifest_mismatch", "invalid manifest JSON"))?;
        if self.flow_id.is_empty()
            || self.flow_id.len() > 128
            || self.version <= 0
            || self.version > 9_007_199_254_740_991
            || m["id"].as_str() != Some(&self.flow_id)
            || m["version"].as_i64() != Some(self.version)
        {
            return Err(Refusal::new(
                "flow_install_manifest_mismatch",
                "manifest identity differs",
            ));
        }
        if m.get("placement")
            .is_some_and(|v| v.as_str().is_none_or(str::is_empty))
        {
            return Err(invalid(
                "manifest.placement must be a non-empty string when stated",
            ));
        }
        self.grants(&m)?;
        self.author_kind()?;
        crate::flow_scope::target_modules(&m)?;
        Ok(m)
    }
    pub fn grants(&self, m: &Value) -> Result<Vec<FlowInstallGrant>, Refusal> {
        state_epoch(m)?;
        let audience = FlowAudience::from_manifest(m)?;
        let mut grants = Vec::new();
        for (key, kind) in [
            ("sinks", "digest"),
            ("status", "status"),
            ("claims", "claim"),
            ("board", "board"),
            ("board_read", "board_read"),
        ] {
            if let Some(items) = m.get(key) {
                for item in items.as_array().ok_or_else(|| {
                    Refusal::new("elicitation_invalid_request", "grant list must be array")
                })? {
                    if key == "sinks" && item["kind"] == "notice" {
                        if !matches!(audience, Some(FlowAudience::Agent { .. }))
                            || m["sinks"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .filter(|s| s["kind"] == "notice")
                                .count()
                                != 1
                            || item.as_object().is_none_or(|o| o.len() != 2)
                            || !matches!(item["severity_max"].as_str(), Some("info" | "attention"))
                        {
                            return Err(Refusal::new("flow_install_notice_invalid", "A flow may declare one notice sink, and only when its audience is an agent. That sink has exactly two fields: kind \"notice\" and severity_max \"info\" or \"attention\"."));
                        }
                        continue;
                    }
                    if key == "sinks" && item["kind"] == "room" {
                        validate_room_sink(item)?;
                        continue;
                    }
                    if key == "sinks" && item["kind"] == "wait" {
                        if item.as_object().is_none_or(|object| object.len() != 1) {
                            return Err(Refusal::new(
                                "elicitation_invalid_request",
                                "wait sink must contain only kind",
                            ));
                        }
                        continue;
                    }
                    let agent = if matches!(kind, "status" | "board_read") {
                        item.as_str()
                    } else {
                        item["agent"].as_str()
                    }
                    .ok_or_else(|| {
                        Refusal::new("elicitation_invalid_request", "missing grant agent")
                    })?;
                    if matches!(kind, "digest" | "status" | "board" | "board_read")
                        && ((audience.is_some() && agent != "$audience")
                            || (audience.is_none() && agent == "$audience"))
                    {
                        return Err(Refusal::new(
                            "elicitation_invalid_request",
                            "audience sinks must use $audience, and $audience requires an audience",
                        ));
                    }
                    if kind == "board" {
                        let title = item["title"].as_str().ok_or_else(|| {
                            Refusal::new("elicitation_invalid_request", "missing board lane title")
                        })?;
                        if title.trim().is_empty()
                            || title.chars().count() > crate::rooms::BOARD_LANE_TITLE_CAP
                            || title.chars().any(char::is_control)
                        {
                            return Err(Refusal::new(
                                "elicitation_invalid_request",
                                "invalid board lane title",
                            ));
                        }
                    }
                    if kind == "digest"
                        && item.get("break_through").is_some_and(|v| !v.is_boolean())
                    {
                        return Err(Refusal::new(
                            "elicitation_invalid_request",
                            "break_through must be boolean",
                        ));
                    }
                    let cap = if kind == "digest" {
                        Some(
                            item["digest_max"]
                                .as_str()
                                .filter(|s| matches!(*s, "wake" | "piggyback" | "silent"))
                                .ok_or_else(|| {
                                    Refusal::new(
                                        "elicitation_invalid_request",
                                        "invalid digest cap",
                                    )
                                })?
                                .to_string(),
                        )
                    } else {
                        None
                    };
                    let source = if kind == "claim" {
                        item["source_kind"]
                            .as_str()
                            .filter(|s| *s == "idleness")
                            .ok_or_else(|| {
                                Refusal::new(
                                    "flow_install_claim_unsupported",
                                    "only idleness is claimable",
                                )
                            })?
                    } else {
                        ""
                    };
                    grants.push(FlowInstallGrant {
                        flow_id: self.flow_id.clone(),
                        version: self.version,
                        grant_kind: kind.into(),
                        agent_id: agent.into(),
                        digest_max: cap,
                        break_through_requested: if kind == "digest" {
                            Some(item["break_through"].as_bool().unwrap_or(false))
                        } else {
                            None
                        },
                        facts_text: None,
                        claim_source_kind: source.into(),
                    });
                }
            }
        }
        if let Some(facts) = m.get("facts") {
            if facts.get("text").is_some_and(|v| !v.is_boolean()) {
                return Err(Refusal::new(
                    "elicitation_invalid_request",
                    "facts text must be boolean",
                ));
            }
            let targets = facts["targets"].as_array().ok_or_else(|| {
                Refusal::new("elicitation_invalid_request", "facts targets must be array")
            })?;
            let targets = targets
                .iter()
                .map(|agent| {
                    agent.as_str().ok_or_else(|| {
                        Refusal::new("elicitation_invalid_request", "invalid facts agent")
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            if targets.contains(&"$audience") {
                if targets.len() != 1 {
                    return Err(Refusal::new(
                        "flow_install_facts_audience_mixed_targets",
                        "facts $audience must be the only target and cannot be repeated or combined with named targets",
                    ));
                }
                if facts["text"].as_bool() == Some(true) {
                    return Err(Refusal::new(
                        "flow_install_facts_audience_text_forbidden",
                        "facts $audience cannot grant private text",
                    ));
                }
                if audience != Some(FlowAudience::Global) {
                    return Err(Refusal::new(
                        "flow_install_facts_audience_requires_global",
                        "facts $audience requires a global audience",
                    ));
                }
            }
            for agent in targets {
                grants.push(FlowInstallGrant {
                    flow_id: self.flow_id.clone(),
                    version: self.version,
                    grant_kind: "facts".into(),
                    agent_id: agent.into(),
                    digest_max: None,
                    break_through_requested: None,
                    facts_text: Some(facts["text"].as_bool().unwrap_or(false)),
                    claim_source_kind: String::new(),
                });
            }
        }
        Ok(grants)
    }
}

fn validate_room_sink(item: &Value) -> Result<(), Refusal> {
    let invalid = || {
        Refusal::new(
            "elicitation_invalid_request",
            "invalid room sink: expected room_id and optional agent-id mentions",
        )
    };
    let object = item.as_object().ok_or_else(invalid)?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "kind" | "room_id" | "mentions"))
        || item["room_id"].as_str().is_none_or(|id| {
            !id.starts_with("rm_") || id.len() > 256 || id.chars().any(char::is_control)
        })
    {
        return Err(invalid());
    }
    if let Some(mentions) = item.get("mentions") {
        // Mention ids name registry agents. The bus-naming consumer rule is
        // the same check the bus and wake paths apply to registry agent ids,
        // so a manifest that names a real agent passes here.
        if mentions.as_array().is_none_or(|ids| {
            ids.iter().any(|id| {
                id.as_str()
                    .is_none_or(|id| cortexkit_bus_naming::AccountNames::consumer_name(id).is_err())
            })
        }) {
            return Err(invalid());
        }
    }
    Ok(())
}
pub(crate) fn resolve_agent(conn: &Connection, reference: &str) -> rusqlite::Result<String> {
    find_agent(conn, reference)?
        .ok_or_else(|| rusqlite::Error::InvalidParameterName("flow_install_unknown_agent".into()))
}

fn find_agent(conn: &Connection, reference: &str) -> rusqlite::Result<Option<String>> {
    let Ok(normalized) = crate::agent_registry::normalize_agent_name(reference) else {
        return Ok(None);
    };
    let mut stmt = conn.prepare("SELECT DISTINCT a.agent_id FROM agent a LEFT JOIN agent_name_claim n ON a.agent_id=n.agent_id AND n.released_at_ms IS NULL WHERE a.terminal_reason IS NULL AND (a.agent_id=?1 OR n.normalized_name=?2)")?;
    let ids = stmt
        .query_map(params![reference, normalized.normalized_name], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    match ids.as_slice() {
        [id] => Ok(Some(id.clone())),
        _ => Ok(None),
    }
}
pub fn valid_status_label(label: &str) -> bool {
    (1..=4).contains(&label.len()) && label.bytes().all(|b| b.is_ascii_uppercase())
}

/// Basal fills these fields from the approved install, not from script arguments.
/// Only the daemon-attested Basal carrier may submit them to the wire handler.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlowBoardStamp {
    pub flow_id: String,
    pub flow_version: i64,
    pub code_hash: String,
}

/// Authority checked by the scoped Basal dispatcher before it calls a sink.
#[derive(Clone, Copy)]
pub enum FlowSinkAuthority<'a> {
    Basal {
        agent_id: Option<&'a str>,
        code_hash: Option<&'a str>,
        basal_owned_scope: bool,
    },
}

#[cfg(test)]
pub(crate) fn test_basal_authority<'a>(
    agent_id: Option<&'a str>,
    code_hash: Option<&'a str>,
) -> FlowSinkAuthority<'a> {
    FlowSinkAuthority::Basal {
        agent_id,
        code_hash,
        basal_owned_scope: true,
    }
}

impl AlfonsoCoreStore {
    pub fn flow_install_resolve_agent(&self, reference: &str) -> Result<String, CoreStoreError> {
        self.with_read(|c| resolve_agent(c, reference))
    }

    /// Keeps missing or ambiguous targets separate from storage failures.
    pub fn flow_install_find_agent(
        &self,
        reference: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| find_agent(c, reference))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn flow_code_hash_matches_shared_vectors() {
        // These script/manifest pairs and expected digests are copied verbatim from
        // basal main 9d90dea, ids::tests::code_hash_matches_the_shared_vectors.
        // They catch framing drift between the approval service and the flow engine.
        for (s, m, h) in [
            (
                "",
                "",
                "b5377f42c91b9631929ca590092769366de868dd1fc3c217d2abfc6f48382a78",
            ),
            (
                "a",
                "b",
                "cbca786f5bfade88b7953752a4144f71d49f585751311684635ed1169a956473",
            ),
            (
                "return 1;",
                r#"{"id":"flow-x","version":1}"#,
                "7f9dcaf2bf757a09c91732726dc294f1178187e822c195c83ef66902ecb24841",
            ),
        ] {
            assert_eq!(code_hash(s, m), h);
        }
    }

    #[test]
    fn basal_state_epoch_vectors_pin_core_state_epoch_and_refusals() {
        const VECTORS: &str = include_str!("../../../test-vectors/state-epoch-v1/vectors.json");
        assert_eq!(
            format!("{:x}", Sha256::digest(VECTORS.as_bytes())),
            "e9084f0f29fbd058f45814b494b944dc8e4bcc499e8ccbb4d7b040c222af8f7c"
        );

        let vectors: Value = serde_json::from_str(VECTORS).unwrap();
        let cases = vectors["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 10);
        for case in cases {
            let manifest: Value = serde_json::from_str(case["manifest"].as_str().unwrap())
                .unwrap_or_else(|error| panic!("{}: {error}", case["name"]));
            let name = case["name"].as_str().unwrap();
            if case["kind"] == "refusal" {
                let refusal = state_epoch(&manifest).unwrap_err();
                assert_eq!(refusal.code, "flow_install_state_epoch_invalid", "{name}");
                continue;
            }

            let previous_manifest = case["previous_manifest"].as_str().map(|bytes| {
                serde_json::from_str::<Value>(bytes)
                    .unwrap_or_else(|error| panic!("{name} previous manifest: {error}"))
            });
            let reset = previous_manifest.as_ref().is_some_and(|previous| {
                state_epoch(&manifest).unwrap() != state_epoch(previous).unwrap()
            });
            assert_eq!(reset, case["reset"].as_bool().unwrap(), "{name}");
        }
    }

    fn room_sink_card() -> FlowInstallCard {
        FlowInstallCard {
            flow_id: "flow-x".into(),
            version: 1,
            code_hash: String::new(),
            install_id: None,
            flow_identity: None,
            secrets: None,
            script: String::new(),
            manifest_json: String::new(),
            author: Value::Null,
            placement: None,
            warnings: Value::Null,
            dry_run_summary: Value::Null,
            token_usage: Value::Null,
            dry_run_text: None,
        }
    }

    fn room_sink_manifest(mentions: Value) -> Value {
        serde_json::json!({
            "id": "flow-x",
            "version": 1,
            "sinks": [
                {"kind": "room", "room_id": "rm_x", "mentions": mentions}
            ]
        })
    }

    #[test]
    fn room_sink_grants_accept_registry_agent_mentions() {
        // A manifest that names a real registry agent must pass: the room
        // post path checks the mention against room membership, never against
        // the manifest spelling, so refusing here blocks real mentions.
        let card = room_sink_card();
        let manifest = room_sink_manifest(serde_json::json!(["agent_0123456789abcdef"]));
        assert_eq!(card.grants(&manifest).unwrap(), vec![]);
        // Registry agent ids are bus-naming consumer tokens: placeholders
        // and non-tokens stay refused with the same invalid-room-sink refusal.
        for bad in ["not an agent id!", "$self", ""] {
            let manifest = room_sink_manifest(serde_json::json!([bad]));
            let refusal = card.grants(&manifest).unwrap_err();
            assert_eq!(refusal.code, "elicitation_invalid_request", "{bad}");
        }
    }
}
