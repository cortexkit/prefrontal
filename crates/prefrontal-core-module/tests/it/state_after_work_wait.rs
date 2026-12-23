use crate::render_examples;
use prefrontal_core_module::work_output_render;

#[test]
fn wait_resume_state_pins_bounds_cursors_and_resume_selection() {
    let example = render_examples::example("work-wait-prompt", "wait_resume");
    let actual = work_output_render::state_after(&example.input).expect("wait state");
    example.check_state(&actual);
    assert_eq!(actual["wait"]["requested_timeout_ms"], 900_000);
    assert_eq!(actual["wait"]["timeout_ms"], 600_000);
    assert_eq!(actual["wait"]["poll_interval_ms"], 1_000);
    assert_eq!(actual["cursors"][0]["index"], 0);
    assert_eq!(actual["cursors"][0]["resume_required"], true);
    assert_eq!(actual["resume_ids"], serde_json::json!(["bg_dead"]));
}

#[test]
fn repeated_wait_resume_call_makes_the_same_decision() {
    let example = render_examples::example("work-wait-prompt", "wait_resume");
    let wait = || {
        work_output_render::dispatch(work_output_render::OP_RENDER_WAIT, &example.input)
            .expect("wait render")
    };
    let first = wait();
    assert_eq!(
        first,
        wait(),
        "repeat call must not advance a hidden cursor"
    );
    example.check_state(&first["state_after"]);
}

#[test]
fn live_worker_does_not_enter_resume_branch() {
    let example = render_examples::example("work-wait-prompt", "wait_no_resume");
    let state = work_output_render::state_after(&example.input).expect("wait state");
    assert_eq!(state["decision"], "timeout");
    assert_eq!(state["resume_ids"], serde_json::json!([]));
    assert_eq!(state["cursors"][0]["source"], "live");
    assert_eq!(state["cursors"][0]["resume_required"], false);
}
