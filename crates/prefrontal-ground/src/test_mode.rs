//! Whether this process runs prefrontal's code as a test.
//!
//! A few code paths behave differently under test: paths are fenced into a
//! scratch root, placeholder worktrees skip push protection, and the in-use
//! check reads simulations instead of the process table. This crate's own unit
//! tests are tests by `cfg(test)`. The crates above reach it as a dependency, so
//! their tests get its `test-support` feature instead, and Cargo turns that feature
//! on for every target it builds for those tests. That includes the
//! `ck-prefrontal` binary that integration tests start, which must behave as
//! production. The binary calls [`mark_binary_process`] first thing in `main`
//! for that. A release build has no `test-support`, so it is never a test.

use std::sync::atomic::{AtomicBool, Ordering};

static BINARY_PROCESS: AtomicBool = AtomicBool::new(false);

/// True when the test behaviour described above applies to this process.
pub fn active() -> bool {
    cfg!(test) || (cfg!(feature = "test-support") && !BINARY_PROCESS.load(Ordering::Relaxed))
}

/// Mark this process as the `ck-prefrontal` binary, so it keeps production
/// behaviour even in a build with `test-support`. `main` calls this before
/// anything else.
pub fn mark_binary_process() {
    BINARY_PROCESS.store(true, Ordering::Relaxed);
}
