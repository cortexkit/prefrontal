//! A remote computer claim delays delivery; it does not refuse intake.

use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

// TODO(ALF): this line also follows `delivered pmid=…`, the reply to a repeated
// send whose first copy the other computer has already accepted. There the
// message was handed over, but not yet delivered, and is no longer kept here.
// Proposal for that reply: `handed over pmid=…`, then "The recipient lives on
// another computer now, and that computer has your message. If it can't deliver
// it, you get a failure notice."
pub const WAITING: &str = "The recipient lives on another computer now. Your message is kept here and delivered when messages can reach that computer, or when the recipient comes back.";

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
