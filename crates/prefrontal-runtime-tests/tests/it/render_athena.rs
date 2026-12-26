use crate::render_examples;
use prefrontal_core_module::athena_render;

use std::fs;
use std::path::Path;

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

#[test]
fn athena_registration_holds() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let manager =
        fs::read_to_string(root.join("crates/prefrontal-core-module/src/manager_runtime.rs"))
            .expect("manager_runtime.rs must be readable");
    for marker in [
        "athena_render::OP_RENDER_VIEW",
        "athena_render::OP_CANCEL_VIEW",
        "self.athena_render_view_op(params).await",
        "self.athena_cancel_view_op(params)",
    ] {
        assert!(
            manager.contains(marker),
            "manager registration missing {marker}"
        );
    }

    let dispatch = fs::read_to_string(root.join("crates/prefrontal-core-module/src/dispatch.rs"))
        .expect("dispatch.rs must be readable");
    assert!(
        !dispatch.contains("athena_render::dispatch(method, &params)"),
        "Athena operations must route through ManagerRuntime, not the sync store dispatcher"
    );
}
