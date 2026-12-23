use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use super::op;

pub fn operations() -> Vec<ManagementOperation> {
    use ManagementOperationKind::{Mutate, Query};
    vec![
        op("rooms.create", Mutate),
        op("rooms.invite", Mutate),
        op("rooms.rsvp", Mutate),
        op("rooms.enter", Mutate),
        op("rooms.join", Mutate),
        op("rooms.leave", Mutate),
        op("rooms.remove", Mutate),
        op("rooms.post", Mutate),
        op("rooms.signal", Mutate),
        op("rooms.poll_open", Mutate),
        op("rooms.poll_vote", Mutate),
        op("rooms.poll_close", Mutate),
        op("rooms.grant_stage", Mutate),
        op("rooms.release_stage", Mutate),
        op("rooms.agenda_advance", Mutate),
        op("rooms.adjourn", Mutate),
        op("rooms.ack", Mutate),
        op("rooms.mark_read", Mutate),
        op("rooms.release_held", Mutate),
        op("rooms.repair", Mutate),
        op("rooms.dismiss_rejected", Mutate),
        op("rooms.read", Query),
        op("rooms.read_for_user", Query),
        op("rooms.list", Query),
        op("rooms.list_for_user", Query),
        op("rooms.board", Query),
    ]
}
