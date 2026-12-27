//! Causes for refusals of app actions.

use super::{Cause, Started, StaticCauseDefinition};
use cortexkit_causes::{Value, ValueType};

pub mod automations;
pub mod fonsos;
pub mod imports;
pub mod personas;
pub mod programs;
pub mod projects;
pub mod questions;
pub mod requests;
pub mod rooms;
pub mod workers;

/// Copy only the facts declared for this cause. The answer boundary validates
/// their types and required values before sending the cause.
pub fn from_facts(
    definition: StaticCauseDefinition,
    started: Started,
    detail: &serde_json::Value,
) -> Cause {
    let mut cause = super::make(definition).with_started(started);
    for spec in definition.values {
        if let Some(value) = detail.get(spec.name).filter(|value| !value.is_null()) {
            // Some established details already carry the id as a string.
            let fact = match (spec.value_type, value.as_str()) {
                (ValueType::Thing, Some(id)) => Value::thing(id),
                _ => Value::from_json(value),
            };
            cause = cause.with_value(spec.name, fact);
        }
    }
    cause
}
