//! Fixtures shared by the unit tests of the runner client and of the crates above it.

pub mod forwarding_provider;
#[path = "../tests/fixtures/host_frame_lists.rs"]
pub mod host_frame_lists;
pub mod host_parts;
pub use crate::push_sender::test_keys as push_auth;
pub mod runner;
#[path = "../tests/fixtures/steer_frame_claude_code.rs"]
pub mod steer_frame_claude_code;
