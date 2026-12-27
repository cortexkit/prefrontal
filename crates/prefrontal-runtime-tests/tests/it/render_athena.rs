use crate::render_examples;
use prefrontal_core_module::athena_render;

#[test]
fn athena_examples_render_byte_for_byte() {
    for example in render_examples::examples(
        "athena",
        &[
            "view_list_page",
            "view_detail_full",
            "view_spec_status",
            "view_cancel_racing",
            "view_cancel_with_result",
        ],
        &[],
    ) {
        let reply = athena_render::dispatch(athena_render::OP_RENDER_VIEW, &example.input)
            .unwrap_or_else(|error| panic!("{} failed to render: {error:?}", example.id));
        example.check_text(reply["rendered_text"].as_str().unwrap());
        assert!(
            reply.get("state_after").is_none(),
            "{}: rendering a consult must not decide anything about it",
            example.id
        );
    }
}
