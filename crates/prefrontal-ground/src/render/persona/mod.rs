//! Persona material composition and session-scoped delivery state.
//!
//! The host forwards live facts on every turn. This module freezes only the
//! environment, keeps live admission inputs, composes the plugin suffix, and
//! issues an additive retention contract that the host may honor during a
//! transport outage.

use crate::digest_hex::sha256_hex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EnvironmentFacts {
    pub cwd: String,
    pub platform: String,
    pub date: String,
    pub timezone: String,
    pub locale: String,
}
prefrontal_core::held_bytes!(EnvironmentFacts {
    cwd,
    platform,
    date,
    timezone,
    locale
});

#[derive(Debug, Clone)]
pub struct MaterialTicket {
    session_id: String,
    epoch: u64,
    generation: u64,
    environment: EnvironmentFacts,
    frozen_context_env: Value,
    target_key: String,
    context_hash: String,
}

#[derive(Debug, Clone)]
struct SessionState {
    epoch: u64,
    generation: u64,
    refused_through: u64,
    environment: EnvironmentFacts,
    frozen_context_env: Value,
    retained: bool,
}
prefrontal_core::held_bytes!(SessionState {
    environment,
    frozen_context_env
});

#[derive(Debug, Default)]
pub struct PersonaDeliveryState {
    next_epoch: u64,
    sessions: BTreeMap<String, SessionState>,
}
prefrontal_core::held_bytes!(entries(sessions) PersonaDeliveryState { sessions });

impl PersonaDeliveryState {
    pub fn prepare_request(
        &mut self,
        params: &Value,
    ) -> Result<(Value, Option<MaterialTicket>), String> {
        let mut forwarded = params.clone();
        let Some(object) = forwarded.as_object_mut() else {
            return Ok((forwarded, None));
        };
        let Some(delivery) = object.remove("delivery") else {
            return Ok((forwarded, None));
        };
        let delivery = delivery
            .as_object()
            .ok_or_else(|| "persona.material delivery must be an object".to_string())?;
        if delivery.len() != 1 || !delivery.contains_key("environment") {
            return Err("persona.material delivery is exactly {environment}".to_string());
        }
        let environment: EnvironmentFacts = serde_json::from_value(
            delivery
                .get("environment")
                .cloned()
                .ok_or_else(|| "persona.material delivery is missing environment".to_string())?,
        )
        .map_err(|error| format!("invalid persona.material delivery environment: {error}"))?;
        let session_id = object
            .get("correlation")
            .and_then(Value::as_object)
            .and_then(|correlation| correlation.get("session_id"))
            .and_then(Value::as_str)
            .filter(|session_id| !session_id.is_empty())
            .ok_or_else(|| "persona.material delivery requires session correlation".to_string())?
            .to_string();
        let live_context_env = object
            .get("context")
            .and_then(Value::as_object)
            .and_then(|context| context.get("env"))
            .cloned()
            .ok_or_else(|| "persona.material delivery requires context.env".to_string())?;

        if !self.sessions.contains_key(&session_id) {
            self.next_epoch = self.next_epoch.saturating_add(1);
            self.sessions.insert(
                session_id.clone(),
                SessionState {
                    epoch: self.next_epoch,
                    generation: 0,
                    refused_through: 0,
                    environment: environment.clone(),
                    frozen_context_env: live_context_env.clone(),
                    retained: false,
                },
            );
        }
        let state = self
            .sessions
            .get_mut(&session_id)
            .expect("session was inserted above");
        state.generation = state.generation.saturating_add(1);
        if let Some(context) = object.get_mut("context").and_then(Value::as_object_mut) {
            context.insert("env".to_string(), state.frozen_context_env.clone());
        }
        let target = object
            .get("target")
            .ok_or_else(|| "persona.material delivery requires target".to_string())?;
        let context = object
            .get("context")
            .ok_or_else(|| "persona.material delivery requires context".to_string())?;
        let ticket = MaterialTicket {
            session_id,
            epoch: state.epoch,
            generation: state.generation,
            environment: state.environment.clone(),
            frozen_context_env: state.frozen_context_env.clone(),
            target_key: canonical_json(target),
            context_hash: sha256_hex(canonical_json(context).as_bytes()),
        };
        Ok((forwarded, Some(ticket)))
    }

    pub fn finish_response(&mut self, mut response: Value, ticket: &MaterialTicket) -> Value {
        let retained = self
            .sessions
            .get_mut(&ticket.session_id)
            .is_some_and(|state| {
                let current = state.epoch == ticket.epoch
                    && state.generation == ticket.generation
                    && ticket.generation > state.refused_through;
                if current {
                    state.retained = true;
                }
                current
            });
        let Some(object) = response.as_object_mut() else {
            return response;
        };
        let Some(material) = object.get("bytes_utf8").and_then(Value::as_str) else {
            return response;
        };
        let suffix = environment_suffix(&ticket.environment);
        let composed_text = format!("{material}{suffix}");
        object.insert("composed_text".to_string(), json!(composed_text));
        object.insert(
            "suffix_sha256".to_string(),
            json!(sha256_hex(suffix.as_bytes())),
        );
        object.insert(
            "retention".to_string(),
            json!({
                "state": if retained { "retained" } else { "pruned" },
                "target_key": ticket.target_key,
                "context_hash": ticket.context_hash,
                "frozen_context_env": ticket.frozen_context_env,
            }),
        );
        response
    }

    pub fn fail_request(&mut self, ticket: &MaterialTicket) {
        let Some(state) = self.sessions.get_mut(&ticket.session_id) else {
            return;
        };
        if state.epoch == ticket.epoch {
            state.refused_through = state.refused_through.max(ticket.generation);
            state.retained = false;
        }
    }

    pub fn snapshot(&self) -> Value {
        json!({
            "frozen_sessions": self.sessions.keys().cloned().collect::<Vec<_>>(),
            "retained_sessions": self.sessions.iter()
                .filter_map(|(session_id, state)| state.retained.then_some(session_id.clone()))
                .collect::<Vec<_>>(),
            "emitted_effects": [],
            "idempotent": true,
        })
    }
}

fn shared_state() -> &'static Mutex<PersonaDeliveryState> {
    static STATE: OnceLock<Mutex<PersonaDeliveryState>> = OnceLock::new();
    prefrontal_core::held_memory::once("persona.delivery_sessions", &STATE)
}

pub fn prepare_material_request(params: &Value) -> Result<(Value, Option<MaterialTicket>), String> {
    shared_state()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .prepare_request(params)
}

pub fn finish_material_response(response: Value, ticket: &MaterialTicket) -> Value {
    shared_state()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .finish_response(response, ticket)
}

pub fn fail_material_request(ticket: &MaterialTicket) {
    shared_state()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .fail_request(ticket);
}

pub fn compose_environment(material: &str, environment: Option<&EnvironmentFacts>) -> String {
    match environment {
        Some(environment) => format!("{material}{}", environment_suffix(environment)),
        None => material.to_string(),
    }
}

fn environment_suffix(environment: &EnvironmentFacts) -> String {
    format!(
        "\n<plugin-env>\n  Working dire\u{63}tory: {}\n  Platform: {}\n  Date: {}\n  Timezone: {}\n  Locale: {}\n</plugin-env>",
        environment.cwd,
        environment.platform,
        environment.date,
        environment.timezone,
        environment.locale,
    )
}

fn canonical_json(value: &Value) -> String {
    serde_json::to_string(value).expect("serde_json::Value always serializes")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The host compares `suffix_sha256` and the retained `context_hash` across turns, so
    /// both must keep the exact lowercase-hex SHA-256 bytes earlier releases produced.
    /// The expected values were captured from this module before its hex formatting moved
    /// to the shared digest helper.
    #[test]
    fn material_digests_keep_their_historic_bytes() {
        let mut state = PersonaDeliveryState::default();
        let (_forwarded, ticket) = state
            .prepare_request(&json!({
                "delivery": {"environment": {
                    "cwd": "/w",
                    "platform": "linux",
                    "date": "2026-01-01",
                    "timezone": "UTC",
                    "locale": "en",
                }},
                "correlation": {"session_id": "s"},
                "context": {"env": {"cwd": "/w"}},
                "target": "t",
            }))
            .unwrap();
        let ticket = ticket.expect("a delivery request yields a ticket");
        let response = state.finish_response(json!({"bytes_utf8": "m"}), &ticket);
        assert_eq!(
            response["suffix_sha256"],
            "3f0309b5807d681ef5d3cff104689b0ea91b952e5af8e728394829558aacd7aa"
        );
        assert_eq!(
            response["retention"]["context_hash"],
            "5da4e42abd0cf326101c2526098aac016374547e9d8738c4cd2b07ff85487103"
        );
    }
}
