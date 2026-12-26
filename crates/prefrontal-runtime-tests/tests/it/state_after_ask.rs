use crate::render_examples;
use prefrontal_core_module::ask_render;

use std::fs;

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{
    AskAnswerKind, AskRequest, AskSilencePolicy, RecordAskInput, SilencePolicyMode,
};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde_json::{json, Value};

fn fresh_store(name: &str) -> AlfonsoCoreStore {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time must follow the epoch")
        .as_nanos();
    let dir = prefrontal_test_support::scratch_root()
        .join(format!("ask-state-{name}-{}-{nanos}", std::process::id()));
    fs::create_dir_all(&dir).expect("ask state temp directory must be created");
    let module_id = format!("ask-state-{name}");
    prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
        &module_id,
        dir.join("store.db").to_string_lossy().to_string(),
    ))
    .expect("ask state store must open")
}

fn prepared_input(mut params: Value) -> RecordAskInput {
    ask_render::normalize_options_in_params(&mut params);
    let mut input: RecordAskInput =
        serde_json::from_value(params).expect("normalized ask params must decode");
    input.blocking = Some(false);
    input.silence_policy = Some(AskSilencePolicy {
        mode: SilencePolicyMode::Block,
        wait_until: None,
        effective_autonomy: 0.0,
    });
    input
}

fn option_state(request: &AskRequest) -> Value {
    let mut row = json!({
        "requestID": request.request_id,
        "question": request.question,
        "answerKind": match request.answer_kind {
            AskAnswerKind::Single => "single",
            AskAnswerKind::Multi => "multi",
            AskAnswerKind::FreeForm => "free_form",
            AskAnswerKind::Confirm => "confirm",
        },
        "blocking": request.blocking,
        "askedAt": request.asked_at,
    });
    if let Some(options) = &request.options {
        row["options"] = json!(options);
    }
    json!({
        "selected_ids": [request.request_id],
        "rows": [row],
    })
}

#[test]
fn option_tolerance_updates_store_rows_and_selected_ids() {
    for case_id in [
        "options_accepted_mixed",
        "options_rejected_non_array",
        "options_rejected_malformed",
    ] {
        let example = render_examples::example("ask", case_id);
        let params = example.input["state_action"]["params"].clone();
        let store = fresh_store(case_id);
        let request = store
            .record(&prepared_input(params))
            .expect("normalized ask must be recorded");
        example.check_state(&option_state(&request));
    }
}
