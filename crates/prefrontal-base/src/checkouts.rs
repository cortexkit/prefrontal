//! Worker checkout services: in-process operation slots and checkout lifecycle.

pub mod caches;
pub mod log;
pub mod make;
pub mod pool;
pub mod preserve;
pub mod ready;
pub mod reclaim;
pub mod remove;
pub mod slots;

pub use slots::CheckoutSlots;
