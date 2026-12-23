use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core::wakes::render::sanitize_wake_value;
use prefrontal_core_store::awaited_work::delivery::{HandedNotice, AWAITED_WORK_RESULT};
use prefrontal_core_store::inbox::CoreNotice;
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::{json, Map};

use super::worker_delivery_admission_session;

pub(crate) fn admit_pending(store: &AlfonsoCoreStore, now: i64) -> Result<(), CoreStoreError> {
    for pending in store.awaited_work_pending_admissions()? {
        let session = pending
            .worker_id()
            .and_then(|id| worker_delivery_admission_session(store, id));
        if pending.worker_id().is_some() && session.is_none() {
            continue;
        }
        let Some(handed) = store.hand_off_awaited_work_notice(&pending, session.as_deref(), now)?
        else {
            continue;
        };
        let notice = core_notice(&handed);
        store.admit_awaited_work_notice(&pending, &handed, session.as_deref(), &notice, now)?;
    }
    Ok(())
}

fn core_notice(notice: &HandedNotice) -> CoreNotice {
    fn clean(text: &str) -> String {
        crate::inbox::render::neutralize(text).replace('<', "‹")
    }
    let module = sanitize_wake_value(&clean(&notice.module));
    let label = sanitize_wake_value(&clean(&notice.label));
    let mut text = format!(
        "Update on module work you are waiting on.\n{module}: {label}\n{}",
        notice.outcome
    );
    if let Some(seq) = notice.progress_seq {
        text.push_str(&format!(" {seq}"));
    }
    if let Some(card_id) = &notice.card_id {
        text.push_str(&format!(
            "\nApproval card: {}",
            sanitize_wake_value(&clean(card_id))
        ));
    }
    if let Some(summary) = &notice.text {
        text.push('\n');
        text.push_str(&clean(summary));
    }
    if let Some(more) = &notice.more {
        text.push('\n');
        text.push_str(&clean(more));
    }
    if notice.rest_not_kept {
        text.push_str(
            "\nThe rest of this result was too long to keep. Ask the module for it if you need it.",
        );
    } else if notice.sidekick_show_more {
        text.push_str(&format!(
            "\nThe full answer is longer: read it with work(action=\"show\", id=\"{}\").",
            clean(&notice.key)
        ));
    }
    let mut source = json!({"module": notice.module, "work_key": notice.key, "progress_seq": notice.progress_seq});
    if let Some(pointer) = &notice.notice_record {
        source["notice_record"] = json!(pointer);
    }
    if let Some(card_id) = &notice.card_id {
        source["card_id"] = json!(card_id);
    }
    CoreNotice {
        family: AWAITED_WORK_RESULT,
        idempotency_key: notice.idempotency_key(),
        text,
        read_more: notice
            .more
            .as_deref()
            .map(clean)
            .unwrap_or_else(|| module.clone()),
        source,
        template: None,
        slots: Map::new(),
        replace_key: None,
        attention: Attention::Wake,
    }
}

#[cfg(test)]
mod tests;
