use serde_json::Value;

pub const RUN_ID: &str = "run_ebc33af3a80a08ea639ffdf1";
pub const BROCA_RUN_ID: &str = "r1";
pub const RUN_STATUS: &[u8] =
    include_bytes!("../../../test-vectors/thalamus-resume-reply-v1/run-status.json");
pub const BROCA_PAUSED_STATUS: &[u8] =
    include_bytes!("../../../test-vectors/broca-restart-resume-v1/01-paused.run_status.json");
pub const BROCA_ORPHAN_STATUS: &[u8] =
    include_bytes!("../../../test-vectors/broca-restart-resume-v1/05-crash-orphan.run_status.json");
pub const BROCA_COMPLETED_STATUS: &[u8] =
    include_bytes!("../../../test-vectors/broca-restart-resume-v1/03-completed.run_status.json");
pub const BROCA_CANCELLED_STATUS: &[u8] =
    include_bytes!("../../../test-vectors/broca-restart-resume-v1/04-cancel.run_status.json");
pub const BROCA_INTERRUPTED_STATUS: &[u8] =
    include_bytes!("../../../test-vectors/broca-restart-resume-v1/06-restart-loop.run_status.json");

pub fn send_reply() -> Value {
    serde_json::from_slice(include_bytes!(
        "../../../test-vectors/thalamus-resume-reply-v1/session-send.json"
    ))
    .unwrap()
}

pub fn receiptless_send_reply() -> Value {
    serde_json::from_slice(include_bytes!(
        "../../../test-vectors/broca-restart-resume-v1/02-paused.session_send_retry.json"
    ))
    .unwrap()
}

pub fn send_cases() -> [(Value, &'static str, bool); 2] {
    [
        (send_reply(), RUN_ID, true),
        (receiptless_send_reply(), BROCA_RUN_ID, false),
    ]
}
