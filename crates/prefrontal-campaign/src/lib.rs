#![recursion_limit = "256"]

pub mod campaign;
pub mod campaign_waits;
pub mod consult;
pub mod gather_evidence;
pub mod gather_prompt;
pub mod seat_record;
pub mod spec;

#[cfg(test)]
#[path = "digest_hex_tests.rs"]
mod digest_hex;
