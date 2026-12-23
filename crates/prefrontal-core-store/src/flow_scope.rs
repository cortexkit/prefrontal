//! Durable selectors for locally mirrored flow instances.
use rusqlite::{params, OptionalExtension};
use serde_json::Value;

use crate::consent_card::Refusal;

pub const MAX_TARGETS: usize = 16;

/// Targets come only from the approved manifest, never from carrier input.
pub fn target_modules(manifest: &Value) -> Result<Vec<String>, Refusal> {
    collect_target_modules(manifest, None)
}

/// Resolve template module selectors only against the instance's bound params.
pub fn instance_target_modules(manifest: &Value, params: &Value) -> Result<Vec<String>, Refusal> {
    collect_target_modules(manifest, Some(params))
}

fn collect_target_modules(
    manifest: &Value,
    params: Option<&Value>,
) -> Result<Vec<String>, Refusal> {
    let resolve = |module: &str| -> Result<String, Refusal> {
        let Some((params, name)) = params.zip(module.strip_prefix("$params.")) else {
            return Ok(module.to_owned());
        };
        params
            .get(name)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty() && !value.starts_with("$params."))
            .map(str::to_owned)
            .ok_or_else(|| {
                Refusal::new(
                    "flow_scope_param_invalid",
                    format!("the flow's `{name}` setting must name a module; this instance has no usable value for it, so its scope stays withdrawn until the setting is bound"),
                )
            })
    };
    let mut targets = vec![prefrontal_core::MODULE_ID.to_owned()];
    if manifest.get("llm").is_some_and(|v| !v.is_null()) {
        targets.push("broca".into());
    }
    if ["browser", "computer", "computer_use"]
        .iter()
        .any(|key| manifest.get(key).is_some_and(|v| !v.is_null()))
    {
        targets.push("cerebellum".into());
    }
    if let Some(ops) = manifest.get("ops") {
        let ops = ops
            .as_array()
            .ok_or_else(|| Refusal::new("elicitation_invalid_request", "ops must be an array"))?;
        for op in ops {
            let module = op["module"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    Refusal::new(
                        "elicitation_invalid_request",
                        "each op needs a target module",
                    )
                })?;
            targets.push(prefrontal_core::identity::canonical_module(&resolve(module)?).to_owned());
        }
    }
    if let Some(events) = manifest.pointer("/trigger/events") {
        let events = events.as_array().ok_or_else(|| {
            Refusal::new(
                "elicitation_invalid_request",
                "trigger.events must be an array",
            )
        })?;
        for event in events {
            let module = event["module"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    Refusal::new(
                        "elicitation_invalid_request",
                        "each event trigger needs a target module",
                    )
                })?;
            // Basal materializes the triggering event with events.get before
            // the script starts. Its provider must be reachable even when the
            // approved script has no explicit op targeting that module.
            targets.push(prefrontal_core::identity::canonical_module(&resolve(module)?).to_owned());
        }
    }
    targets.sort();
    targets.dedup();
    if targets.len() > MAX_TARGETS {
        return Err(Refusal::new(
            "flow_scope_too_many_targets",
            format!(
                "flow needs {} target modules; maximum is {MAX_TARGETS}",
                targets.len()
            ),
        ));
    }
    Ok(targets)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowScopeRow {
    pub flow_id: String,
    pub version: i64,
    pub code_hash: String,
    pub install_id: String,
    pub scope_ref: String,
    pub scope_epoch: u64,
    pub agent_id: Option<String>,
    pub targets: Vec<String>,
}
pub(crate) fn upsert_scope(
    conn: &rusqlite::Connection,
    row: &FlowScopeRow,
) -> rusqlite::Result<()> {
    let identity = conn
        .query_row(
            "SELECT code_hash,install_id FROM flow_scope WHERE flow_id=?1 AND version=?2",
            params![row.flow_id, row.version],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    if identity
        .as_ref()
        .is_some_and(|(hash, id)| hash != &row.code_hash || id != &row.install_id)
    {
        let (old_hash, old_id) = identity.unwrap();
        let old_approved:bool=conn.query_row("SELECT EXISTS(SELECT 1 FROM flow_scope_authority WHERE flow_id=?1 AND version=?2 AND code_hash=?3 AND install_id=?4)",params![row.flow_id,row.version,old_hash,old_id],|r|r.get(0))?;
        if old_id == row.install_id || old_approved {
            return Err(rusqlite::Error::InvalidParameterName(
                "scope_flow_identity_changed".into(),
            ));
        }
        // A surviving approval source is a new identity, not a restamp of the
        // revoked source. Its fresh reference replaces the old one atomically
        // in the next full sync; never reuse the revoked source's reference.
        conn.execute(
            "DELETE FROM flow_scope WHERE flow_id=?1 AND version=?2",
            params![row.flow_id, row.version],
        )?;
    }
    let targets = serde_json::to_string(&row.targets).map_err(|_| rusqlite::Error::InvalidQuery)?;
    conn.execute("INSERT INTO flow_scope(flow_id,version,code_hash,install_id,scope_ref,scope_epoch,agent_id,targets_json) VALUES(?1,?2,?3,?4,lower(hex(randomblob(16))),1,?5,?6) ON CONFLICT(flow_id,version) DO UPDATE SET scope_epoch=flow_scope.scope_epoch + CASE WHEN flow_scope.agent_id IS NOT excluded.agent_id OR flow_scope.removed_at_ms IS NOT NULL THEN 1 ELSE 0 END, flow_scope_targets_json=CASE WHEN flow_scope.agent_id IS NOT excluded.agent_id OR flow_scope.removed_at_ms IS NOT NULL OR flow_scope.targets_json<>excluded.targets_json THEN NULL ELSE flow_scope.flow_scope_targets_json END, agent_id=excluded.agent_id,targets_json=excluded.targets_json,removed_at_ms=NULL WHERE flow_scope.agent_id IS NOT excluded.agent_id OR flow_scope.targets_json IS NOT excluded.targets_json OR flow_scope.removed_at_ms IS NOT NULL", params![row.flow_id,row.version,row.code_hash,row.install_id,row.agent_id,targets])?;
    Ok(())
}
