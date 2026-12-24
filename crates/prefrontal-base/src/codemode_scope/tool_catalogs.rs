//! The `tool_catalogs` member of an open reply: the providers' own
//! `tool.catalog` answers core has just read, so the program's executor
//! doesn't ask the same modules again.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value};

use crate::head_tools::ProviderAnswer;

/// The daemon doesn't deliver a reply over `MAX_DELIVERED_FRAME_LEN` (4 MiB).
/// The rest of the reply is small, so a quarter of that is left for it.
const MAX_ENCODED: usize = subc_protocol::MAX_DELIVERED_FRAME_LEN / 4 * 3;

/// Add the answers of the modules that stand in the reply's `catalog`. A
/// module whose answer is missing or doesn't fit is left out, and the executor
/// reads that one itself; without any answer the reply keeps its old bytes.
pub(super) fn add(reply: &mut Value, mut answers: BTreeMap<String, ProviderAnswer>) {
    let listed: BTreeSet<&str> = reply["catalog"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["module"].as_str())
        .collect();
    answers.retain(|module, _| listed.contains(module.as_str()));
    let mut encoded = 0;
    let member: Map<String, Value> = answers
        .into_iter()
        .filter(|(_, answer)| {
            let fits = encoded + answer.answer.encoded_len <= MAX_ENCODED;
            if fits {
                encoded += answer.answer.encoded_len;
            }
            fits
        })
        .map(|(module, answer)| {
            let mut entry = json!({"answer": answer.answer.value});
            if let Some(preset) = answer.preset {
                entry["preset"] = json!(preset);
            }
            (module, entry)
        })
        .collect();
    if !member.is_empty() {
        reply["tool_catalogs"] = Value::Object(member);
    }
}
