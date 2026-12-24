use crate::render_examples;
use prefrontal_core_module::work_output_render;

use subc_protocol::manifest::ManagementOperationKind;

const CASES: &[&str] = &[
    "wait_no_resume",
    "wait_bash_notice",
    "wait_unknown_notice",
    "prompt_continuation",
    "prompt_requeued_notice",
    "prompt_steered_notice",
    "prompt_followup_notice",
    "prompt_resumed_queued_notice",
    "prompt_resume_accepted_notice",
];

#[test]
fn work_wait_and_prompt_examples_render_byte_for_byte() {
    // `state_after_work_wait` checks what the wait_resume case decides.
    for example in render_examples::examples("work-wait-prompt", CASES, &["wait_resume"]) {
        let method = if example.id.starts_with("wait_") {
            work_output_render::OP_RENDER_WAIT
        } else {
            work_output_render::OP_RENDER_PROMPT
        };
        let reply = work_output_render::dispatch(method, &example.input)
            .unwrap_or_else(|error| panic!("{} failed to render: {error:?}", example.id));
        example.check_text(reply["rendered_text"].as_str().unwrap());
    }
}

#[test]
fn renderer_owns_both_operations_and_advertises_only_the_wait() {
    assert!(work_output_render::handles(
        work_output_render::OP_RENDER_WAIT
    ));
    assert!(work_output_render::handles(
        work_output_render::OP_RENDER_PROMPT
    ));
    assert!(!work_output_render::handles("work.show"));
    let operations = work_output_render::operations();
    assert_eq!(operations.len(), 1);
    assert_eq!(operations[0].name, work_output_render::OP_RENDER_WAIT);
    assert_eq!(operations[0].kind, ManagementOperationKind::Query);
}
