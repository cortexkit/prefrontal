use crate::render_examples;
use prefrontal_core_module::work_view_render;

const CASES: &[&str] = &[
    "list_empty",
    "list_all",
    "list_epics",
    "list_standalone_leaves",
    "list_waiting",
    "list_waiting_counts",
    "list_operator_ask_singular",
    "list_operator_asks_plural",
    "show_plain",
    "show_evidence_empty",
    "show_evidence_snake",
    "show_evidence_camel_fallbacks",
    "show_degraded_activity",
    "value_null",
    "value_string",
    "value_array_scalars",
    "value_array_records",
    "value_object_collection",
    "value_object_plain",
    "value_number",
    "value_boolean",
    "value_schema_error",
    "action_settled",
    "action_stamped",
    "action_restamped",
    "action_rejected",
    "action_discarded",
    "action_cancelled",
    "action_closed",
    "action_restamped_expected_head",
];

#[test]
fn work_list_show_examples_render_byte_for_byte() {
    for example in render_examples::examples("work-list-show", CASES, &[]) {
        let operation = if example.id.starts_with("list_") {
            work_view_render::OP_RENDER_SCOPED_LIST
        } else if example.id.starts_with("show_") {
            work_view_render::OP_RENDER_SHOW
        } else {
            work_view_render::OP_RENDER_VALUE
        };
        let reply = work_view_render::dispatch(operation, &example.input)
            .unwrap_or_else(|error| panic!("{} failed to render: {error:?}", example.id));
        example.check_text(reply["rendered_text"].as_str().unwrap());
    }
}
