//! A remote computer claim delays delivery; it does not refuse intake.

use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

/// Also follows the reply to a repeated send whose first copy that computer already has.
pub const WAITING: &str = "The recipient lives on another computer now. Your message goes there as soon as that computer can be reached, and you're told if it can't be delivered.";

pub fn held_elsewhere(store: &AlfonsoCoreStore, agent: &str) -> bool {
    store.entorhinal_held_elsewhere(agent).unwrap_or(false)
}

pub fn reply(store: &AlfonsoCoreStore, agent: &str, mut reply: Value) -> Value {
    if held_elsewhere(store, agent) {
        reply["recipient_residence"] = "held_elsewhere".into();
        reply["waiting_notice"] = WAITING.into();
    }
    reply
}

pub fn render(rendered: String, outcome: &Value) -> String {
    if outcome["recipient_residence"] == "held_elsewhere" {
        format!("{rendered}\n{WAITING}")
    } else {
        rendered
    }
}

#[cfg(test)]
mod tests;
