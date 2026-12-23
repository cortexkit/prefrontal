use crate::AlfonsoCoreStore;

/// In-memory change-feed input for the computer's hub link, not a SQL table.
pub const ROOM_HUB_LINK_INPUT: &str = "room_hub_link";

#[derive(PartialEq, Eq)]
pub(crate) enum RoomHubLink {
    // The connection task has not reported either readiness or a reason for waiting.
    Starting,
    Serving,
    Unavailable(String),
}

impl AlfonsoCoreStore {
    pub(crate) fn room_hub_ready(&self) -> bool {
        *self.room_hub_link.lock().unwrap() == RoomHubLink::Serving
    }

    pub fn room_hub_unavailable(&self) -> Option<String> {
        match &*self.room_hub_link.lock().unwrap() {
            RoomHubLink::Unavailable(reason) => Some(reason.clone()),
            RoomHubLink::Starting | RoomHubLink::Serving => None,
        }
    }

    pub fn set_room_hub_unavailable(&self, state: Option<String>) {
        let state = state.map_or(RoomHubLink::Serving, RoomHubLink::Unavailable);
        let mut current = self.room_hub_link.lock().unwrap();
        if *current != state {
            *current = state;
            drop(current);
            self.change_feed()
                .publish([ROOM_HUB_LINK_INPUT.into()].into());
        }
    }
}
