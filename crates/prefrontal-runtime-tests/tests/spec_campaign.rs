//! Tests of spec campaigns, their scaffolding and the evidence they gather.
//!
//! These tests need the whole `ManagerRuntime`. They are five programs in a package of their
//! own: after a change to the library you build the library and one program, instead of the
//! library with every test in it. `library/mod.rs` says how the tests reach the library.

#![recursion_limit = "256"]

mod library;
use library::*;

mod runtime_tests {
    pub use prefrontal_core_module::runtime_tests::*;

    pub mod spec_campaign;
}
