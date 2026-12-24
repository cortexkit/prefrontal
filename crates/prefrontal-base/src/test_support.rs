//! Fixtures shared by the base unit tests and the runtime tests.

pub mod full_message;
pub mod head_tools;
pub use prefrontal_runners::test_support::*;

pub mod worker_pause {
    pub use crate::worker_pause::{PauseIngressProbe, SafeStopProbe, OWNER_RESUME_TEXT};
}
