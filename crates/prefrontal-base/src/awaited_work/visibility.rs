use prefrontal_core::wakes::render::sanitize_wake_value;
use prefrontal_core_store::awaited_work::{AwaitedWorkOwner, OpenAwaitedWork};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::{json, Value};

pub(crate) fn show_worker_items(
    store: &AlfonsoCoreStore,
    task_id: &str,
) -> Result<Vec<Value>, CoreStoreError> {
    Ok(store
        .open_awaited_work_for_owner(AwaitedWorkOwner::Worker(task_id))?
        .into_iter()
        .map(|item| {
            let mut view = json!({
                "module": sanitize_field(&item.module),
                "label": sanitize_field(&item.label),
                "openedAtMs": item.opened_at_ms,
            });
            if let Some(card_id) = item.card_id {
                view["cardId"] = json!(card_id);
            }
            view
        })
        .collect())
}

pub(crate) fn head_status(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<String, CoreStoreError> {
    match store.session_scope_for_agent(agent_id)? {
        Some(scope) if scope.removed_at.is_none() => Ok(status(
            &store.open_awaited_work_for_owner(AwaitedWorkOwner::Head(&scope.scope_ref))?,
        )),
        _ => Ok(String::new()),
    }
}

pub(crate) fn status(items: &[OpenAwaitedWork]) -> String {
    if items.is_empty() {
        return String::new();
    }
    let items = items
        .iter()
        .map(|item| item_text(&item.module, &item.label, item.card_id.as_deref()))
        .collect::<Vec<_>>()
        .join("; ");
    format!("waiting on module work: {items}")
}

pub(crate) fn item_text(module: &str, label: &str, card_id: Option<&str>) -> String {
    let mut text = format!(
        "\"{}\": \"{}\"",
        sanitize_field(module),
        sanitize_field(label)
    );
    if let Some(card_id) = card_id {
        text.push_str(&format!(" [card \"{}\"]", sanitize_field(card_id)));
    }
    text
}

pub(super) fn sanitize_field(text: &str) -> String {
    // Keep each value within its quotes and within the surrounding status line.
    sanitize_wake_value(text)
        .chars()
        .map(|ch| match ch {
            '>' => '›',
            '[' => '［',
            ']' => '］',
            '•' => '∙',
            '\\' => '＼',
            '\u{061c}'
            | '\u{200e}'..='\u{200f}'
            | '\u{2028}'..='\u{202e}'
            | '\u{2066}'..='\u{2069}' => ' ',
            ch if ch.is_control() => ' ',
            ch => ch,
        })
        .collect()
}
