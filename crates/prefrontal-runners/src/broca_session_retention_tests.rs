use super::worker_head_end_state;
use crate::llm_runner_consumer::mapped_module_error;
use subc_protocol::ErrorBody;

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-session-retention-1123/",
            $name
        ))
    };
}

#[test]
fn unknown_session_at_route_open_stays_unreadable() {
    let body: ErrorBody = serde_json::from_slice(sample!("retention.deleted.head.json")).unwrap();
    let error = mapped_module_error("route.open", body);
    assert_eq!(
        worker_head_end_state(Err(error)).unwrap_err().code,
        "status_unreadable"
    );
}
