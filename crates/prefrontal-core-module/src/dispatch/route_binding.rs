//! Route binding snapshot and room dispatch result types: the stamped binding
//! state compatibility dispatch consumes, plus the retire hint a successful
//! room mutation returns. The route owner constructs the binding from its
//! addressed transport record; request parameters can never choose or replace
//! it.

use std::path::PathBuf;

use serde_json::{json, Value};

use prefrontal_core::rooms::types::RoomIdentity;

#[derive(Debug, Clone)]
pub(crate) struct RoomHintRetire {
    pub member: RoomIdentity,
    pub room_id: String,
    pub watermark_seq: i64,
}

/// The stamped binding state that compatibility dispatch may consume. The route
/// owner constructs this from its addressed transport record; request parameters
/// can never choose or replace it.
#[derive(Debug, Clone)]
pub(crate) struct RouteBindingSnapshot {
    pub origin_path: PathBuf,
    pub project_id: String,
    pub provisional: bool,
    pub provisional_since: Option<i64>,
}

impl RouteBindingSnapshot {
    pub(crate) fn is_well_formed(&self) -> bool {
        !self.project_id.is_empty()
            && match (self.provisional, self.provisional_since) {
                (false, None) => true,
                (true, Some(timestamp)) => timestamp >= 0,
                _ => false,
            }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RoomDispatchResult {
    pub value: Value,
    pub retire_hint: Option<RoomHintRetire>,
}

pub(crate) fn encode_room_last_route(channel: u16, caller_directory: &str) -> String {
    json!({ "channel": channel, "callerDirectory": caller_directory }).to_string()
}
