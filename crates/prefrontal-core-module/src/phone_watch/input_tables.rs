use super::{board, WatchOp};
use prefrontal_core_store::{change_journal::JournalOp, room_hub::ROOM_HUB_LINK_INPUT};
use std::collections::BTreeSet;

impl WatchOp {
    /// Change-feed inputs that wake this watch. The fleet view keeps its own
    /// subscription, so its watch does not subscribe here.
    pub(crate) fn input_tables(self) -> Option<Vec<&'static str>> {
        let with = |base: &[&'static str], extra: &[&'static str]| {
            base.iter()
                .chain(extra)
                .copied()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>()
        };
        match self {
            WatchOp::PendingAsks => Some(JournalOp::PendingAsks.input_tables().to_vec()),
            WatchOp::Notices => Some(JournalOp::Notices.input_tables().to_vec()),
            // Pending rows supply the caller's queued and refused writes;
            // their request receipts supply the original send IDs.
            WatchOp::RoomList | WatchOp::RoomPosts => {
                let mut extra = vec!["room_hub_pending", "room_hub_request", ROOM_HUB_LINK_INPUT];
                if self == WatchOp::RoomPosts {
                    extra.push("room_hub_store");
                }
                let mut tables = with(JournalOp::RoomList.input_tables(), &extra);
                if self == WatchOp::RoomPosts {
                    // The posts read does not render the room list's unread or mention badges.
                    tables.retain(|table| {
                        !matches!(
                            *table,
                            "room_operator_read_position"
                                | "room_person_mention"
                                | "room_person_mention_state"
                        )
                    });
                }
                Some(tables)
            }
            WatchOp::BoardVersions => Some(board::BOARD_WATCH_INPUTS.to_vec()),
            WatchOp::FleetStatus => None,
            WatchOp::AwaitedWorkApprovals => {
                Some(prefrontal_core_store::awaited_work::approvals::input_tables())
            }
            WatchOp::HarnessSwitch => Some(vec![crate::harness_switch_app::TABLE]),
            WatchOp::AgentConfiguration => Some(super::agent_configuration::INPUTS.to_vec()),
            WatchOp::PresenceDelivery => Some(vec!["push_presence_delivery"]),
            WatchOp::WorkGraph => Some(vec![
                "consult",
                "campaign",
                "consult_partition",
                "llm_attempt",
                "panel_round",
                "work_items",
                "work_item_deps",
                "work_item_executions",
                "work_graph_mint",
                "ask_requests",
                "consult_pause",
                "manager_task",
                "manager_task_pause",
                "manager_task_pause_event",
                "manager_task_run_heartbeat",
                "manager_task_mason_report_retry",
                "awaited_work",
                "session_scope",
                "agent_registered_work_session",
                "entorhinal_ephemeral_session",
                "agent_sidekick_task_session",
                "observe_runs",
                "work_slice_owner_demand",
                "effect_intent",
            ]),
            WatchOp::ArtifactList => {
                Some(prefrontal_core_module::content_lists::ARTIFACT_LIST_INPUTS.to_vec())
            }
            WatchOp::ReviewList => {
                Some(prefrontal_core_module::content_lists::REVIEW_LIST_INPUTS.to_vec())
            }
            WatchOp::PersonaList => {
                Some(prefrontal_core_store::local_persona::LIST_INPUT_TABLES.to_vec())
            }
        }
    }
}
