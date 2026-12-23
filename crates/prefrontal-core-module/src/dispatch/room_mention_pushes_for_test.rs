use super::*;

/// The `room_mention` pushes one successful room mutation should send: the
/// posts it appended that name the person by an `@`-name. A post the person
/// wrote never pushes, and an `@all` broadcast is not a mention. Every room
/// kind follows the same rule, so a meeting post that names the person pushes
/// exactly like a channel post does.
/// A meeting stage grant to the person also pushes, with `reason: "floor"`
/// and the grant's sequence as the room navigation target.
///
/// The duck typing keeps this side independent of storage ownership: it reads
/// only the JSON a room mutation already returns.
pub(crate) fn room_mention_pushes(
    result: &Value,
) -> Vec<prefrontal_core_module::push_sender::PlannedRoomMentionPush> {
    prefrontal_core_module::room_mention::room_mention_pushes_with_person_names(result, &[])
}
