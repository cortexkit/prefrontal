//! Creating a room for tests that need the room and not the events it caused.
use super::*;

impl AlfonsoCoreStore {
    pub fn create_room(
        &self,
        chair: &RoomIdentity,
        input: &CreateRoomInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.create_room_with_events(chair, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }
}
