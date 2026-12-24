//! Replays of other modules' recorded replies through this module's readers.
//! Each file pins one producer's sample set.

use super::*;

#[path = "broca_reply_method_tests.rs"]
pub mod broca_reply_method_tests;
#[path = "thalamus_display_cut_v1_tests.rs"]
pub mod thalamus_display_cut_v1_tests;
#[path = "thalamus_display_cut_v2_tests.rs"]
pub mod thalamus_display_cut_v2_tests;
#[cfg(test)]
#[path = "thalamus_read_cut_v2_tests.rs"]
mod thalamus_read_cut_v2_tests;
#[cfg(test)]
#[path = "thalamus_reply_method_tests.rs"]
mod thalamus_reply_method_tests;
#[path = "thalamus_server_marker_tests.rs"]
pub mod thalamus_server_marker_tests;
#[path = "tool_result_cut_v1_tests.rs"]
pub mod tool_result_cut_v1_tests;
