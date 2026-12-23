//! Post-mutation follow-up dispatch for rooms: hub invite notices (including
//! the pending-seat hold until the holder's Seat echo re-keys it) and recorded
//! lifecycle wake intents.

use super::*;

impl ManagerRuntime {
    pub(super) fn deliver_room_invite_notices(
        &self,
        caller: &RoomIdentity,
        snapshot: &RoomSnapshot,
        events: &[RoomEventRecord],
    ) -> Result<(), String> {
        for event in events
            .iter()
            .filter(|event| event.kind == RoomEventKind::Invite)
        {
            let pending = event
                .body
                .get("target")
                .cloned()
                .and_then(|target| serde_json::from_value::<RoomIdentity>(target).ok())
                .filter(RoomIdentity::is_pending_seat);
            if let Some(pending) = pending {
                let agent = &pending.session_id;
                let Some(member) = snapshot
                    .members
                    .iter()
                    .find(|member| member.agent_id.as_ref() == Some(agent))
                else {
                    continue;
                };
                if member.identity.is_pending_seat() {
                    // Retain the original notice until Seat echoes, even on
                    // another box: the agent can move before the re-key.
                    return Err("room invite is waiting for its holder's Seat echo".into());
                }
                if !self
                    .store
                    .entorhinal_residence(agent)
                    .map_err(|e| e.to_string())?
                    .is_some_and(|claim| claim.status == "held_here")
                    || !self
                        .store
                        .agent_held_here(agent)
                        .map_err(|e| e.to_string())?
                {
                    continue;
                }
                let mut rekeyed = event.clone();
                rekeyed.body["target"] =
                    serde_json::to_value(&member.identity).expect("room identity serializes");
                self.rooms
                    .enqueue_room_invite_notices(caller, snapshot, &[rekeyed]);
            } else {
                self.rooms.enqueue_room_invite_notices(
                    caller,
                    snapshot,
                    std::slice::from_ref(event),
                );
            }
        }
        Ok(())
    }

    pub(super) async fn dispatch_recorded_lifecycle_wake_intents(
        &self,
        room_id: &str,
        snapshot: &RoomSnapshot,
        events: &[RoomEventRecord],
    ) {
        for event in events.iter().filter(|event| {
            matches!(
                event.kind,
                RoomEventKind::Starting | RoomEventKind::Adjourn | RoomEventKind::Cancelled
            )
        }) {
            for member in &snapshot.members {
                let event_seq = event.seq.to_string();
                let effect_id = framed_room_effect_id(
                    "room",
                    &[
                        room_id,
                        &event_seq,
                        &member.identity.harness,
                        &member.identity.session_id,
                    ],
                );
                match self.store.get_intent(&effect_id) {
                    Ok(Some(intent)) => self.dispatch_recorded_intent_by_owner(&intent).await,
                    Ok(None) => {}
                    Err(e) => eprintln!("[rooms] lifecycle wake intent lookup failed: {e}"),
                }
            }
        }
    }
}
