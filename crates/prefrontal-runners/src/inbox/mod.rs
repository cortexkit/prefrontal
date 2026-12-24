//! Module side of the agent inbox: policy readiness, claim issuance,
//! rendering, bytes commit and startup recovery. The store owns every durable
//! state transition; delivery adapters own the wire calls.

pub mod account_check;
pub mod account_gate;
pub mod activity;
pub mod broca;
pub mod chat;
mod chat_room;
pub mod family_a;
pub mod family_b;
pub mod family_c;
pub mod family_d;
pub mod family_e;
pub mod family_f;
pub mod follow_up;
pub mod head;
mod head_text;
pub mod manifest;
pub mod module_post;
pub mod opencode_activity;
pub mod phone;
mod photos;
pub mod recovery;
pub mod release;
pub mod render;
pub mod runner_head;
pub mod runner_wake;
pub mod scheduler;
pub mod tools;
pub mod wake;

#[cfg(test)]
#[path = "ask_answer_notice_vectors_tests.rs"]
mod ask_answer_notice_vectors;

pub mod ask_classification;
