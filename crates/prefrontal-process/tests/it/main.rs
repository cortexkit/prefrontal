//! prefrontal-process integration tests that can share one process.
//! `tests/no_fork.rs` stays separate: it counts every fork() in its process.

mod child_tree;
mod macos_spawn;
