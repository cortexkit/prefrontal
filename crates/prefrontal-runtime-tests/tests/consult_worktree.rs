//! Tests of Athena consults and of worktree maintenance.
//!
//! These tests need the whole `ManagerRuntime`. They are five programs in a package of their
//! own: after a change to the library you build the library and one program, instead of the
//! library with every test in it. `library/mod.rs` says how the tests reach the library.

#![recursion_limit = "256"]

mod library;
use library::*;

mod runtime_tests {
    pub use prefrontal_core_module::runtime_tests::*;

    pub mod consult_worktree;

    // These consult tests have always carried the campaign module's path in their names.
    pub mod spec_campaign {
        pub use prefrontal_core_module::runtime_tests::spec_campaign::*;

        #[path = "../consult_worktree/campaign_consults.rs"]
        pub mod campaign_scaffolding;
    }
}
