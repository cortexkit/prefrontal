//! Tests of the remaining areas: moving an agent, heads and their tools, notices, attachments and
//! what the module keeps on disk.
//!
//! These tests need the whole `ManagerRuntime`. They are five programs in a package of their
//! own: after a change to the library you build the library and one program, instead of the
//! library with every test in it. `library/mod.rs` says how the tests reach the library.

#![recursion_limit = "256"]

mod library;
use library::*;

mod manager_runtime {
    pub use crate::library::manager_runtime::*;

    pub mod tests {
        pub use crate::library::manager_runtime::tests::*;

        mod tool_permission_tests;
    }
}

mod push_redispatch {
    mod tests {
        mod user_notice_tests {
            use crate::runtime_tests::others::push_auth::{lab_phone, Roster};
            use crate::test_runtime::push_redispatch::{
                acknowledge, plaintext, rig, target_of, Rig, Transport,
            };

            mod say;
        }
    }
}

mod runtime_tests {
    pub use prefrontal_core_module::runtime_tests::*;

    mod agent_move;
    pub mod others;
    mod spent_row_retention;
    mod worker_outage_tests;
}
