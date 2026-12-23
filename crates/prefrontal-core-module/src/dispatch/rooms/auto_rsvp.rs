//! The automatic RSVP a meeting wait sends for an invited member, and the one
//! wait that reports the hub refusing it.

use super::*;
use prefrontal_core_store::room_hub::AutoRsvpStep;

/// What one wait step does about an invited member's seat.
pub(super) struct AutoRsvpWait<'a> {
    pub store: &'a SharedStore,
    pub room_id: &'a str,
    pub caller: &'a RoomIdentity,
    pub member: &'a RoomMemberRecord,
    pub now: i64,
}

impl AutoRsvpWait<'_> {
    /// Queue the seat's acceptance in `effects`, or return the whole reply of
    /// the one wait that reports a refused acceptance.
    pub(super) fn step(
        &self,
        selected_ids: &mut Vec<String>,
        effects: &mut Vec<Value>,
    ) -> Result<Option<String>, OpError> {
        let room_id = self.room_id;
        let id = format!(
            "auto_rsvp:{room_id}:{}:{}",
            self.member.identity.harness, self.member.identity.session_id
        );
        // The seat's creation time keeps one request per seat while its echo
        // is pending, but lets a member removed and invited again accept
        // their new seat.
        let seat = format!("{id}:{}", self.member.created_at);
        match self
            .store
            .room_auto_rsvp_step(room_id, self.caller, &seat)
            .map_err(room_err)?
        {
            AutoRsvpStep::Sending => Ok(None),
            AutoRsvpStep::Send(send_id) => {
                selected_ids.push(id.clone());
                effects.push(wait_effect(
                    "rooms.rsvp",
                    id,
                    json!({ "roomId": room_id, "rsvp": "accepted", "sendId": send_id }),
                ));
                Ok(None)
            }
            // An acknowledgement asked for in this step lands first; the step
            // after it reports the refusal.
            AutoRsvpStep::Refused(_) if !effects.is_empty() => Ok(None),
            // Another wait of the same seat may have reported it first; this
            // one then reads the room, and the next wait asks again.
            AutoRsvpStep::Refused(send_id) => Ok(self
                .store
                .report_room_auto_rsvp_refusal(room_id, self.caller, &send_id, self.now)
                .map_err(room_err)?
                .then(|| refused_text(room_id))),
        }
    }
}

/// The whole reply of the one wait that reports a refused automatic RSVP; the
/// member's next wait asks for the seat again.
fn refused_text(room_id: &str) -> String {
    format!("Room {room_id} didn't accept your RSVP, so you are still only invited to this meeting. Your next wait asks for your seat again.")
}
