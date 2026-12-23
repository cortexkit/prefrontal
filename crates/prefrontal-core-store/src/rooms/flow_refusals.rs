use super::{FlowBoardRefusalDefinition, FLOW_BOARD_REFUSAL_CODES};
use crate::{agent_move, StoreRefusal};

const MOVE_REFUSALS: &[FlowBoardRefusalDefinition] = &[
    FlowBoardRefusalDefinition {
        code: StoreRefusal::AgentMoveFrozen.payload(),
        message: agent_move::FROZEN_REFUSAL,
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: StoreRefusal::AgentMoveReleased.payload(),
        message: "This agent moved to another computer",
        carries_detail: true,
    },
];

pub(super) fn definitions() -> impl Iterator<Item = &'static FlowBoardRefusalDefinition> {
    FLOW_BOARD_REFUSAL_CODES.iter().chain(MOVE_REFUSALS)
}

pub(super) fn detail_message(prefix: &str, detail: Option<&str>) -> String {
    let Some(detail) = detail.filter(|detail| !detail.is_empty()) else {
        return format!("{prefix}.");
    };
    let detail = detail.trim();
    if detail.ends_with(['.', '!', '?']) {
        format!("{prefix}: {detail}")
    } else {
        format!("{prefix}: {detail}.")
    }
}
