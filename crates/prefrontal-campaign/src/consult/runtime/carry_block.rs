use prefrontal_base::op_error::ManagerOpError;
use prefrontal_core::consult::LlmAttemptRecord;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const KEY: &str = "seat_carry_block";
const INTRO: &str = "\n\nSEAT CARRIED ITEMS\nYour previous attempt at this seat stopped before it finished. The items below are what it had already recorded. They are recorded for you now and count toward your result as they stand, so don't record them again. Carry on from there: record what is still missing, record an id again to replace that item, or withdraw one that no longer holds. Then call submit_result.\n";

/// Remove only the module-written suffix, not a marker that appeared in the base prompt.
pub(in super::super) fn strip(
    payload: &mut Value,
    predecessor: &LlmAttemptRecord,
) -> Result<Option<String>, ManagerOpError> {
    let raw = &predecessor.registry_context_json;
    let Some(Value::Object(mut context)) = raw
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
    else {
        return Ok(raw.clone());
    };
    let Some(stamp) = context.remove(KEY) else {
        return Ok(raw.clone());
    };
    let base = payload["prompt"]
        .as_str()
        .and_then(|prompt| verified_base(prompt, &stamp))
        .ok_or_else(|| ManagerOpError {
            code: "seat_carry_block_mismatch",
            message: format!(
                "Frozen prompt for attempt {} does not match its seat_carry_block metadata",
                predecessor.attempt_id
            ),
        })?;
    payload["prompt"] = json!(base);
    Ok(Some(Value::Object(context).to_string()))
}

fn verified_base<'a>(prompt: &'a str, stamp: &Value) -> Option<&'a str> {
    let bytes = usize::try_from(stamp["bytes"].as_u64()?).ok()?;
    if bytes == 0 {
        return None;
    }
    let split = prompt.len().checked_sub(bytes)?;
    let suffix = prompt.get(split..)?;
    (sha256(suffix) == stamp["sha256"].as_str()?).then(|| &prompt[..split])
}

/// A terminal predecessor cannot accept more items, so the listing and the store's
/// transactional copy use the same live rows in sequence order.
pub(in super::super) fn append(
    store: &AlfonsoCoreStore,
    payload: &mut Value,
    predecessor: &LlmAttemptRecord,
    context_json: Option<String>,
) -> Result<Option<String>, ManagerOpError> {
    let Some(mut context) = context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter(|context| context["seat_recording"].as_str().is_some())
    else {
        return Ok(context_json);
    };
    let items = store
        .list_seat_record_items(&predecessor.attempt_id)
        .map_err(ManagerOpError::store)?;
    let mut live = items.iter().filter(|item| !item.withdrawn);
    let Some(first) = live.next() else {
        return Ok(context_json);
    };
    let prompt = payload["prompt"]
        .as_str()
        .ok_or_else(|| ManagerOpError::corrupt("frozen seat payload has no prompt"))?;
    let mut listed = String::from(prompt);
    listed.push_str(INTRO);
    listed.push_str("[\n");
    listed.push_str(&first.body_json);
    for item in live {
        listed.push_str(",\n");
        listed.push_str(&item.body_json);
    }
    listed.push_str("\n]\n");
    let suffix = &listed[prompt.len()..];
    context[KEY] = json!({"bytes": suffix.len(), "sha256": sha256(suffix)});
    payload["prompt"] = Value::String(listed);
    Ok(Some(context.to_string()))
}

fn sha256(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}
