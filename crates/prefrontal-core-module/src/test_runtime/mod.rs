//! Fixtures that tests of the whole runtime share.
//!
//! A test here needs a `ManagerRuntime` with a store, workers, heads or a stand-in
//! for another module. This folder builds those. Start with [`runtime`], which
//! makes the runtime itself; every other file is named after what it sets up.
//!
//! Two kinds of tests use it: the unit tests inside this library, and test
//! programs outside of it, which see the library as a dependency and get these
//! modules through the `test-support` feature. That is why the fixtures don't live
//! in a `mod tests`, which another crate can't reach. A released program is built
//! without the feature and contains none of this.
//!
//! A fixture that only one test file uses belongs in that file, not here.

pub mod aft_daemon;
pub mod broca;
pub mod consults;
pub mod evidence;
pub mod git;
pub mod head_notices;
pub mod head_switch;
pub mod panels;
pub mod permission_notices;
pub mod projects;
pub mod push;
pub mod push_redispatch;
pub mod route_cooldowns;
pub mod runner_heads;
pub mod runtime;
pub mod session_errors;
pub mod sidekick_lanes;
pub mod specs;
pub mod store_rows;
pub mod task_retries;
pub mod tasks;
pub mod thalamus_drain;
pub mod worker_liveness;
pub mod worktrees;
