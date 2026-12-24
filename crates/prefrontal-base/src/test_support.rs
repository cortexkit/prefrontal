//! Fixtures shared by the base unit tests and the runtime tests.

pub mod forwarding_provider;
pub mod head_tools;
#[path = "../tests/fixtures/host_frame_lists.rs"]
pub mod host_frame_lists;
pub mod host_parts;
pub use crate::push_sender::test_keys as push_auth;
pub mod runner;
#[path = "../tests/fixtures/steer_frame_claude_code.rs"]
pub mod steer_frame_claude_code;

pub mod worker_pause {
    pub use crate::worker_pause::{PauseIngressProbe, SafeStopProbe, OWNER_RESUME_TEXT};
}
