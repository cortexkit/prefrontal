//! Group (a) producers on the module side: how a worker's completion notice
//! is built for the inbox, and core's template catalog that renders it.
//!
//! A completion notice is stored as facts, not as finished text: the notice
//! body as the terminal transition wrote it, and the payload fields the
//! legacy completion intent carried. Rendering happens when an attempt's
//! bytes are formed, with the same functions the legacy effect path ran at
//! dispatch: the failure notice's recovery advice is re-read
//! (`refresh_terminal_failure_payload`), the owner's board line is rendered
//! from the live board (`render_board_notice_payload`), and the text is
//! composed for the reader. A notice held for
//! hours therefore shows the current board wait and retry advice; if the
//! advice cannot be re-read, it goes out with the advice it was written with. Once an
//! attempt's bytes are committed, a resend under the same send id reuses
//! them unchanged.

use std::sync::Arc;

use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::inbox::{
    worker_completion_source, CoreNotice, WorkerCompletionNotice, CAMPAIGN_NOTICE_TEMPLATE,
    CONSULT_COMPLETION_TEMPLATE, WORKER_COMPLETION, WORKER_COMPLETION_TEMPLATE,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Map, Value};

use super::render::{RenderMode, TemplateCatalog};

/// The legacy envelope every completion text part was wrapped in. The inbox
/// stores the body without it and wraps the delivery in one envelope; the
/// composition functions expect the legacy shape, so rendering puts it back
/// around the body and takes it off again afterwards.
fn legacy_wrapped(body: &str) -> String {
    format!("<system-reminder>\n{body}\n</system-reminder>")
}

/// The worker's completion notice for its parent, from the payload the
/// legacy completion intent would have carried. `display_id` names the work
/// for the "cut to fit" pointer.
pub fn worker_completion_notice(
    payload: &Value,
    task_id: &str,
    run: i64,
    display_id: &str,
    parent_session_id: &str,
) -> WorkerCompletionNotice {
    let text = prefrontal_core_store::inbox::legacy_payload_text(&payload.to_string());
    let mut facts = payload.as_object().cloned().unwrap_or_default();
    facts.remove("parts");
    let mut slots = Map::new();
    slots.insert("payload".into(), Value::Object(facts));
    WorkerCompletionNotice {
        notice: CoreNotice {
            family: WORKER_COMPLETION,
            // Run-scoped: a follow-up run's completion is a new item.
            idempotency_key: format!("{WORKER_COMPLETION}:{task_id}:{run}"),
            text,
            read_more: format!("work(\"show\", id={display_id})"),
            source: worker_completion_source(task_id, run),
            template: Some(WORKER_COMPLETION_TEMPLATE),
            slots,
            replace_key: None,
            attention: Attention::Wake,
        },
        parent_session_id: parent_session_id.to_owned(),
    }
}

/// Render a worker completion notice from its slots, as the legacy effect
/// path composed the same payload at dispatch. Without a store (a catalog
/// check), only the composition runs.
pub fn render_worker_completion(
    store: Option<&AlfonsoCoreStore>,
    slots: &Map<String, Value>,
) -> String {
    render_worker_completion_with_tools(store, slots, &|_| true)
}

fn render_worker_completion_with_tools(
    store: Option<&AlfonsoCoreStore>,
    slots: &Map<String, Value>,
    served: &dyn Fn(&str) -> bool,
) -> String {
    let body = slots.get("text").and_then(Value::as_str).unwrap_or("");
    let mut payload = slots
        .get("payload")
        .filter(|payload| payload.is_object())
        .cloned()
        .unwrap_or_else(|| json!({}));
    let body = super::head_text::completion_body(body, served);
    payload["parts"] = json!([{"type": "text", "text": legacy_wrapped(&body)}]);
    if let Some(store) = store {
        if let Err(error) =
            crate::completion_notice::refresh_terminal_failure_payload(store, &mut payload)
        {
            // The notice still goes out with the advice it was written with.
            eprintln!("[inbox] completion notice advice could not be refreshed: {error}");
        }
        crate::board_notices::render_board_notice_payload(store, &mut payload);
    }
    crate::completion_notice::completion_notice_text_with_tools(&payload, served)
}

/// Core's inbox template catalog: the templates of the families that moved
/// to the inbox. Rendering reads the live store where a template says so.
#[derive(Clone, Default)]
pub struct CoreTemplates {
    store: Option<Arc<AlfonsoCoreStore>>,
}

impl CoreTemplates {
    pub fn new(store: Arc<AlfonsoCoreStore>) -> Self {
        Self { store: Some(store) }
    }

    /// The catalog without a store, for checks that only need to know which
    /// ids it renders.
    pub fn without_store() -> Self {
        Self { store: None }
    }
}

impl TemplateCatalog for CoreTemplates {
    fn render(&self, id: &str, slots: &Map<String, Value>, mode: RenderMode) -> Option<String> {
        self.render_for_delivery(id, slots, mode, &|_| true)
    }

    fn render_for_delivery(
        &self,
        id: &str,
        slots: &Map<String, Value>,
        mode: RenderMode,
        served: &dyn Fn(&str) -> bool,
    ) -> Option<String> {
        match id {
            // Consult completions and campaign notices carry the same legacy
            // payload shape: their board lines are rendered at delivery too.
            WORKER_COMPLETION_TEMPLATE | CONSULT_COMPLETION_TEMPLATE | CAMPAIGN_NOTICE_TEMPLATE => {
                Some(render_worker_completion_with_tools(
                    self.store.as_deref(),
                    slots,
                    served,
                ))
            }
            // Review messages render from the review as stored, so a round
            // of any size reaches the agent whole. Without a store (a
            // catalog check) there is nothing to render from.
            prefrontal_core_store::reviews::REVIEW_ROUND_TEMPLATE
            | prefrontal_core_store::reviews::REVIEW_REPLY_TEMPLATE
            | prefrontal_core_store::reviews::REVIEW_SEND_TEMPLATE
            | prefrontal_core_store::reviews::REVIEW_STATE_TEMPLATE => Some(
                self.store
                    .as_deref()
                    .and_then(|store| crate::reviews::render_template(store, id, slots))
                    .unwrap_or_default(),
            ),
            _ => super::family_c::render(id, slots, mode, served)
                .or_else(|| super::family_b::render(self.store.as_deref(), id, slots))
                .or_else(|| super::family_d::render(id, slots, mode))
                .or_else(|| super::family_e::render(id, slots, mode))
                .or_else(|| super::family_f::render(id, slots)),
        }
    }
}

/// Test support: the newest notice of `family` about `source_id` (its
/// source's `key` field), with the payload the legacy notice intent would have
/// carried (its facts plus the body in its legacy envelope).
#[cfg(any(test, feature = "test-support"))]
pub fn notice_for_tests(
    store: &AlfonsoCoreStore,
    family: &str,
    key: &str,
    source_id: &str,
) -> Option<(prefrontal_core_store::inbox::InboxItem, Value)> {
    let item = store
        .inbox_core_item_by_source(family, key, source_id)
        .unwrap()?;
    let cortexkit_role_agent_inbox::post::Content::Template(content) = &item.notice.content else {
        panic!("a {family} notice renders from a template");
    };
    let slots = &content.template.slots;
    let mut payload = slots.get("payload").cloned().unwrap_or_else(|| json!({}));
    payload["parts"] = json!([{"type": "text", "text": legacy_wrapped(
        slots.get("text").and_then(Value::as_str).unwrap_or(""))}]);
    Some((item, payload))
}

/// Test support: the notice that replaced the legacy intent `legacy_id`
/// (`notify-consult-{id}` and its variants), as the payload the intent would
/// have carried, serialized. A campaign's notices are keyed by that id; a
/// consult's by its consult id.
#[cfg(any(test, feature = "test-support"))]
pub struct LegacyShapedNotice {
    pub item: prefrontal_core_store::inbox::InboxItem,
    pub payload_json: String,
}

#[cfg(any(test, feature = "test-support"))]
pub fn legacy_notice_payload_for_tests(
    store: &AlfonsoCoreStore,
    legacy_id: &str,
) -> Option<LegacyShapedNotice> {
    use prefrontal_core_store::inbox::{CAMPAIGN_NOTICE, CONSULT_COMPLETION};
    notice_for_tests(store, CAMPAIGN_NOTICE, "notice_id", legacy_id)
        .or_else(|| {
            let consult = legacy_id.strip_prefix("notify-consult-")?;
            notice_for_tests(store, CONSULT_COMPLETION, "consult_id", consult)
        })
        .or_else(|| {
            prefrontal_core_store::inbox::GROUP_F_FAMILIES
                .iter()
                .find_map(|family| {
                    let item = store
                        .inbox_core_item_by_source(family, "key", legacy_id)
                        .ok()
                        .flatten()?;
                    let payload = item.source["payload"].clone();
                    Some((item, payload))
                })
        })
        .map(|(item, payload)| LegacyShapedNotice {
            item,
            payload_json: payload.to_string(),
        })
}

#[cfg(any(test, feature = "test-support"))]
pub fn notice_lookup_for_tests(
    store: &AlfonsoCoreStore,
    key: &str,
) -> Result<Option<LegacyShapedNotice>, String> {
    Ok(legacy_notice_payload_for_tests(store, key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    fn store() -> (ScratchDir, AlfonsoCoreStore) {
        let dir = ScratchDir::new("family-a-render");
        let store = open_migrated_for_tests(&dev_descriptor(
            "family-a-render",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        (dir, store)
    }

    /// What the legacy effect path showed the head for the same payload: the
    /// composed text of the recorded completion intent, without its envelope.
    fn legacy_text(payload: &Value) -> String {
        let composed =
            crate::completion_notice::compose_effect_payload("notify_parent", payload.clone());
        let parts = composed["composed_text"]
            .as_array()
            .unwrap()
            .iter()
            .map(|text| json!({"type": "text", "text": text}))
            .collect::<Vec<_>>();
        prefrontal_core_store::inbox::legacy_payload_text(&json!({ "parts": parts }).to_string())
    }

    #[test]
    fn the_inbox_renders_a_completion_byte_for_byte_as_the_legacy_dispatch_composed_it() {
        let (_dir, store) = store();
        let wrap = |body: &str| format!("<system-reminder>\n{body}\n</system-reminder>");
        let cases = [
            json!({
                "source_task_id": "bg_1", "source_agent": "mason",
                "source_work_item_id": "wi_7", "source_work_item_title": "Land the slice",
                "parts": [{"type": "text", "text": wrap("Background task bg_1 finished (completed).\nInspect the delivery with work(show).")}],
            }),
            json!({
                "source_task_id": "bg_2", "source_agent": "explore",
                "parts": [{"type": "text", "text": wrap("Background task bg_2 finished (completed).")}],
            }),
            json!({
                "source_task_id": "bg_3",
                "terminal_failure": {"run_started_at": 1, "notice": null, "recovery_advice": "The output was not captured."},
                "parts": [{"type": "text", "text": wrap("Background task bg_3 failed (session_error: boom).\nThe output was not captured.")}],
            }),
        ];
        for payload in cases {
            let task = payload["source_task_id"].as_str().unwrap();
            let notice = worker_completion_notice(&payload, task, 1, "wi_x", "ses-parent");
            let mut slots = notice.notice.slots.clone();
            slots.insert("text".into(), Value::String(notice.notice.text.clone()));
            assert_eq!(
                render_worker_completion(Some(&store), &slots),
                legacy_text(&payload),
                "{payload}"
            );
        }
    }
}
