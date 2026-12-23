use super::{text_field, Content, FoldSnapshot, InboxItem, WakeItem};
use prefrontal_core::{manager::store::ManagerTaskStore, work_graph::store::WorkGraphStore};
use prefrontal_core_store::{awaited_work, unshipped_work_notices, AlfonsoCoreStore};
use serde_json::Value;

const MAX_SUBJECT_CHARS: usize = 80;

fn one_line(text: &str) -> String {
    text.chars()
        .map(|ch| match ch {
            '\u{2028}' | '\u{2029}' => ' ',
            ch if ch.is_control() => ' ',
            ch => ch,
        })
        .collect()
}

fn short_subject(text: &str) -> Option<String> {
    let text = one_line(text);
    if text.trim().is_empty() {
        return None;
    }
    let Some((cut, _)) = text.char_indices().nth(MAX_SUBJECT_CHARS) else {
        return Some(text);
    };
    let (ellipsis, _) = text[..cut].char_indices().next_back()?;
    Some(format!("{}…", &text[..ellipsis]))
}

fn task_title(store: &AlfonsoCoreStore, task: &str) -> Option<String> {
    if let Some(item) = store.work_item_for_execution(task).ok().flatten() {
        return store.get_item(&item).ok().flatten().map(|item| item.title);
    }
    store.get_task(task).ok().flatten()?.description
}

fn campaign_title(store: &AlfonsoCoreStore, campaign: &str) -> Option<String> {
    let (row, _) = store.agent_details_work_row(campaign).ok()??;
    let documents = store
        .agent_details_campaign_documents(&row.source, campaign)
        .ok()?;
    let drafts: Vec<_> = documents
        .iter()
        .map(|bytes| String::from_utf8_lossy(bytes))
        .collect();
    let drafts: Vec<_> = drafts.iter().map(|draft| draft.as_ref()).collect();
    crate::work_title::uncut_title(crate::work_title::TitleSources {
        given: row.given_title.as_deref(),
        drafts: &drafts,
        request: row.prompt.as_deref(),
        ..Default::default()
    })
}

fn completion_title(item: &InboxItem) -> Option<&str> {
    let Content::Template(content) = &item.notice.content else {
        return None;
    };
    let payload = content.template.slots.get("payload")?;
    text_field(payload, "source_work_item_title")
        .or_else(|| text_field(payload, "source_task_title"))
}

fn approval_campaign(source: &Value) -> Option<&str> {
    let campaign = source["campaign_id"].as_str()?;
    let revision = source["notice_id"]
        .as_str()?
        .strip_prefix("notify-approval-")?
        .strip_prefix(campaign)?
        .strip_prefix("-r")?;
    (!revision.is_empty() && revision.bytes().all(|byte| byte.is_ascii_digit())).then_some(campaign)
}

fn resolve(
    store: &AlfonsoCoreStore,
    item: &InboxItem,
    fold: Option<&FoldSnapshot>,
    record: &WakeItem,
) -> Option<String> {
    let source = &item.source;
    match (record.kind.as_str(), item.family.as_str()) {
        ("room_post", _) => fold?.room_title.clone(),
        ("worker_question", _) => {
            let task = record.refs.get("task")?.as_str()?;
            let ask = record.refs.get("ask")?.as_str()?;
            if store.inbox_is_spec_convergence_ask(ask).unwrap_or(false) {
                campaign_title(store, task)
            } else {
                task_title(store, task)
            }
        }
        ("work_result", _) => completion_title(item).map(str::to_owned),
        ("sidekick_answer", _) => store.inbox_sidekick_subject(source["key"].as_str()?).ok()?,
        ("notice", awaited_work::delivery::AWAITED_WORK_RESULT)
            if source["module"].as_str() == Some(awaited_work::sidekick::MODULE)
                && awaited_work::delivery::is_terminal_result_notice(item) =>
        {
            store
                .inbox_sidekick_subject(source["work_key"].as_str()?)
                .ok()?
        }
        ("notice", "campaign_notice") => campaign_title(store, approval_campaign(source)?),
        ("notice", "flow_digest") => source["flow_name"]
            .as_str()
            .or_else(|| source["flow_id"].as_str())
            .map(str::to_owned),
        ("notice", unshipped_work_notices::INBOX_FAMILY) => {
            source["repository"].as_str().map(str::to_owned)
        }
        _ => None,
    }
}

/// Copy the live title into the frozen display record, not the prompt. Retries
/// reuse those bytes even if the room or work is later renamed.
pub(super) fn attach(
    store: &AlfonsoCoreStore,
    item: &InboxItem,
    fold: Option<&FoldSnapshot>,
    record: &mut WakeItem,
) {
    if let Some(subject) = resolve(store, item, fold, record)
        .as_deref()
        .and_then(short_subject)
    {
        record.refs.insert("subject".into(), Value::String(subject));
    }
}
