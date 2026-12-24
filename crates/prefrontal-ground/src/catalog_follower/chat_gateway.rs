//! Which module may deliver chat messages.

use serde_json::Value;

const CAPABILITY: &str = "chat-gateway/v1";

pub fn catalog_admits(module: &str, entries: &[Value]) -> bool {
    entries.iter().any(|entry| {
        entry["module_id"] == module
            && entry["first_party"] == true
            && entry["nonce_verified"] == true
            && entry["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|capability| capability == CAPABILITY))
    })
}
