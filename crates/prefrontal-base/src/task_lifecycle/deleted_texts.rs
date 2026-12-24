//! What readers say about a finished task whose instructions, run record or
//! model choice were deleted together with its chat.

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::{json, Value};

use crate::op_error::ManagerOpError;

/// Refused because the retry would have to repeat the brief, attachments or
/// allowed paths that were deleted with the previous worker's chat.
pub const INSTRUCTIONS_DELETED: &str = "instructions_deleted";

/// When each text of `task` was deleted, for `work show`. `None` when all that
/// were recorded are still there.
pub(super) fn for_show(task: &ManagerTaskRecord) -> Option<Value> {
    let texts = json!({
        "instructionsAtMs": task.initial_prompt_deleted_at.or(task.prompt_deleted_at),
        "runRecordAtMs": task.substrate_run_deleted_at,
        "modelChoiceAtMs": task.routing_deleted_at,
    });
    texts
        .as_object()
        .is_some_and(|texts| texts.values().any(|at| !at.is_null()))
        .then_some(texts)
}

/// What a retry of `id`, a worker or an item that never had one, answers when it
/// can't repeat the deleted instructions.
pub fn retry_refusal(id: &str) -> String {
    format!(
        "The instructions of {id} were deleted together with its chat, so this retry can't repeat its brief, attachments and allowed paths. Nothing was started. Send the whole brief in prompt, and attach and allow_paths as well ([] for none)."
    )
}

/// A retry repeats the brief, attachments and allowed paths of the attempt
/// before it unless the caller sends its own. When they are deleted, starting
/// without them would silently drop what the first attempt was given.
pub(super) fn refuse_retry(
    previous: Option<&ManagerTaskRecord>,
    params: &Value,
) -> Result<(), ManagerOpError> {
    let sent = |name: &str| params.get(name).is_some();
    let brief = params["prompt"]
        .as_str()
        .is_some_and(|prompt| !prompt.trim().is_empty());
    let Some(previous) = previous.filter(|task| {
        (task.initial_prompt_deleted_at.is_some() || task.prompt_deleted_at.is_some())
            && !(brief && sent("allowPaths") && sent("attach"))
    }) else {
        return Ok(());
    };
    Err(ManagerOpError {
        code: INSTRUCTIONS_DELETED,
        message: retry_refusal(&previous.background_task_id),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(prompt: Option<i64>, run: Option<i64>) -> ManagerTaskRecord {
        ManagerTaskRecord {
            background_task_id: "bg_old".into(),
            initial_prompt_deleted_at: prompt,
            substrate_run_deleted_at: run,
            ..ManagerTaskRecord::default()
        }
    }

    #[test]
    fn a_retry_names_what_it_cannot_repeat() {
        let old = task(Some(5), Some(5));
        for params in [
            json!({}),
            json!({"prompt": "brief", "attach": []}),
            json!({"prompt": "brief", "allowPaths": []}),
            json!({"attach": [], "allowPaths": []}),
            json!({"prompt": " ", "attach": [], "allowPaths": []}),
        ] {
            let refusal = refuse_retry(Some(&old), &params).unwrap_err();
            assert_eq!(refusal.code, INSTRUCTIONS_DELETED, "{params}");
            assert!(refusal.message.contains("bg_old"));
        }
        let whole = json!({"prompt": "brief", "attach": [], "allowPaths": []});
        assert!(refuse_retry(Some(&old), &whole).is_ok());
        // Never recorded is not deleted.
        assert!(refuse_retry(Some(&task(None, Some(5))), &json!({})).is_ok());
        assert!(refuse_retry(None, &json!({})).is_ok());
    }

    #[test]
    fn show_lists_only_deleted_texts() {
        assert_eq!(for_show(&task(None, None)), None);
        assert_eq!(
            for_show(&task(None, Some(7))),
            Some(json!({"instructionsAtMs": null, "runRecordAtMs": 7, "modelChoiceAtMs": null}))
        );
    }
}
