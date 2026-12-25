//! Stand-ins for Broca, the module that runs model sessions, and its recorded replies.
//!
//! [`scripted`] answers at the runner's port, without a connection. [`daemon`] is a
//! whole fake daemon on a socket, for tests of the connection itself. The files
//! named after a version or a reply hold bytes recorded from a real Broca.

pub mod consumer;
pub mod contract_0085;
pub mod contract_0821;
pub mod daemon;
pub mod describe_step_events;
pub mod draining_runner;
pub mod notice_keep;
pub mod persistent_reasoning;
pub mod reader_checks_0_10_40;
pub mod scripted;
