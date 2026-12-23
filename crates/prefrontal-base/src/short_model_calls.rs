//! Optional effort overrides for utility calls; readers retain routing's effort.

use serde_json::Value;

#[derive(Debug, Clone, Copy)]
pub struct ShortModelCall {
    pub lane: &'static str,
    /// `None` preserves the reasoning variant selected by routing.
    pub variant: Option<&'static str>,
}

pub const ATHENA_CLASSIFY: ShortModelCall = ShortModelCall {
    lane: "athena.classify",
    variant: Some("low"),
};
pub const WAKE_AUTHOR: ShortModelCall = ShortModelCall {
    lane: "wake.author",
    variant: Some("low"),
};
/// A turn of a sidekick lead, reader or review session. Routing chooses its
/// effort for the sidekick consumer.
pub const SIDEKICK_READER: ShortModelCall = ShortModelCall {
    lane: "sidekick.reader",
    variant: None,
};
pub const ONESHOT: ShortModelCall = ShortModelCall {
    lane: "llm.oneshot",
    variant: Some("low"),
};

pub const LANES: &[ShortModelCall] = &[ATHENA_CLASSIFY, WAKE_AUTHOR, SIDEKICK_READER, ONESHOT];

pub fn for_lane(lane: &str) -> Option<ShortModelCall> {
    LANES.iter().copied().find(|entry| entry.lane == lane)
}

impl ShortModelCall {
    pub fn apply(self, payload: &mut Value) {
        if let Some(variant) = self.variant {
            payload["model"]["variant"] = variant.into();
        }
    }
}

/// Private persisted metadata, stripped before the request crosses the Broca wire.
pub const FROZEN_LANE_KEY: &str = "_core_short_call_lane";
