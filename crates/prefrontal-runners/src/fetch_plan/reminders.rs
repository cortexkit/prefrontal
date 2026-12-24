//! Sender authority and typed reminders discovered from the context provider.

use std::collections::BTreeMap;

use cortexkit_role_llm_runner::delivery_order::{
    self, DeliveryOrder, Mode, PlanSender, TemplateUse,
};
use serde_json::{Map, Value};

/// Keep provider text only when its live advertised digest agrees with the crate's hash.
/// The pinned catalog is a test oracle, never a runtime allowlist.
pub fn verified_sender(
    module: &str,
    mut sender: PlanSender,
    digests: &BTreeMap<String, String>,
) -> Option<PlanSender> {
    if sender.module != module || sender.idle_start {
        eprintln!(
            "[preflight] ignoring reminder sender with unexpected authority: module {:?} (expected {module:?}), idle_start {}",
            sender.module, sender.idle_start
        );
        return None;
    }
    sender.templates.retain(|template| {
        let actual = delivery_order::template_digest(template);
        let advertised = digests.get(&template.id).map(String::as_str).unwrap_or("(absent)");
        if advertised == actual {
            true
        } else {
            eprintln!("[preflight] omitting reminder template {}: computed digest {actual}, advertised {advertised}", template.id);
            false
        }
    });
    for (id, digest) in digests {
        if !sender.templates.iter().any(|template| template.id == *id) {
            eprintln!("[preflight] omitted reminder template {id}: no matching verified sender template, advertised {digest}");
        }
    }
    let plan = serde_json::json!({"senders": [&sender]});
    if let Err(error) = delivery_order::plan_senders(plan.as_object()?) {
        eprintln!("[preflight] {module} reminder sender fails the runner contract's sender check: {error:?}");
        return None;
    }
    Some(sender)
}

/// An absent extension leaves legacy providers unchanged. No draft template text is invented.
/// The source is the context provider's `role.describe.reminder_templates`.
///
/// Each advertised entry names the delivery modes its sends may use. A provider
/// may advertise any of them, for example only `tool_result` for routine reminders
/// and only `steer` for urgent ones; the runner checks each send's own list. An
/// empty or repeated list is malformed and drops the whole extension.
/// Unknown names grant no delivery mode, but leave the template available to
/// newer runners; core verifies template ids and digests, not send delivery.
pub fn discovered_sender(module: &str, description: &Value) -> Option<PlanSender> {
    let extension = description.get("reminder_templates")?;
    // Every refusal below names its reason, so a provider whose templates
    // stop verifying shows why its reminders left the plan.
    let refuse = |reason: String| {
        eprintln!("[preflight] {module} reminder_templates refused: {reason}");
        None
    };
    let Some(sender) = extension.get("sender") else {
        return refuse("no sender".into());
    };
    let sender: PlanSender = match serde_json::from_value(sender.clone()) {
        Ok(sender) => sender,
        Err(error) => return refuse(format!("sender doesn't decode: {error}")),
    };
    let Some(entries) = extension.get("templates").and_then(Value::as_array) else {
        return refuse("templates is not a list".into());
    };
    let mut digests = BTreeMap::new();
    for (index, entry) in entries.iter().enumerate() {
        let (Some(id), Some(digest)) = (
            entry.get("id").and_then(Value::as_str),
            entry.get("digest").and_then(Value::as_str),
        ) else {
            return refuse(format!("templates[{index}] has no id or digest"));
        };
        let delivery: Vec<String> = match entry
            .get("delivery")
            .map(|delivery| serde_json::from_value(delivery.clone()))
        {
            Some(Ok(delivery)) => delivery,
            Some(Err(error)) => {
                return refuse(format!("template {id} delivery doesn't decode: {error}"))
            }
            None => return refuse(format!("template {id} has no delivery")),
        };
        let repeated = delivery
            .iter()
            .enumerate()
            .any(|(index, mode)| delivery[..index].contains(mode));
        if delivery.is_empty() || repeated {
            return refuse(format!("template {id} delivery is empty or repeats a mode"));
        }
        if digests.insert(id.to_owned(), digest.to_owned()).is_some() {
            return refuse(format!("template {id} is listed twice"));
        }
    }
    verified_sender(module, sender, &digests)
}

/// A reminder cannot wake an idle run and cannot carry arbitrary system-authority prose.
pub fn template_send(
    delivery_order_advertised: bool,
    sender: &PlanSender,
    template_id: &str,
    slots: Map<String, Value>,
    send_id: &str,
    dedupe_key: &str,
    expires_at_ms: u64,
) -> Result<Value, String> {
    if !delivery_order_advertised {
        return Err("runner does not advertise delivery_order".into());
    }
    let template = sender
        .templates
        .iter()
        .find(|template| template.id == template_id)
        .ok_or_else(|| format!("unknown reminder template {template_id}"))?;
    let usage = TemplateUse::new(
        template_id,
        delivery_order::template_digest(template),
        slots,
    );
    // Core checks the slot values' types and ranges here, but not whether a `part_tag`
    // slot's part is still in the session: only the runner knows which parts the request
    // carrying the reminder shows, and it renders that part's number when the reminder is
    // delivered. So for this check the render callback treats every part reference as
    // shown and returns the number 1; core discards the rendered text and forwards the
    // original slot values unchanged.
    delivery_order::render(&sender.templates, &usage, |_part| Some(1))
        .map_err(|problem| format!("invalid reminder slots: {problem:?}"))?;
    let order = DeliveryOrder::new(vec![Mode::TurnSystem, Mode::ToolResult, Mode::Steer])
        .with_template(usage)
        .with_dedupe_key(dedupe_key)
        .with_expires_at_ms(expires_at_ms);
    let request = cortexkit_role_llm_runner::send::SendRequest::template(send_id, &order);
    serde_json::to_value(request).map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests;
