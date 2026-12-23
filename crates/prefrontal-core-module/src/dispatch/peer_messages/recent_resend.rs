//! A `peer_send` whose reply was lost (the host answered `result_lost`) can't
//! tell whether its message went out, and the inbox lists only received
//! messages, so the sender sends again. When the same sender sends the same
//! text to the same recipient with the same reply link within ten minutes of a
//! stored send, the resend is answered with the original message's pmid and
//! nothing new is stored or delivered.

use super::*;
use prefrontal_core_store::PeerResendRecipient;

/// How long after a stored send an identical send counts as a resend.
pub(in crate::dispatch) const RESEND_WINDOW_MS: i64 = 10 * 60 * 1000;

/// The reply for a resend of a recent identical message, or none when this
/// send is new. The reply has the shape of a queued send with the original
/// pmid, plus `duplicate_of_recent` and how many minutes ago the original
/// went. Attested words are not compared: a resend repeats them too.
pub(in crate::dispatch) fn duplicate_reply(
    store: &SharedStore,
    input: &EnqueueMessageInput,
    from_harness: &str,
    sender_agent_id: Option<&str>,
    agent_id: Option<&str>,
    target: &AddressedTarget,
    deprecation: Option<&str>,
) -> Result<Option<Value>, OpError> {
    let external = matches!(target, AddressedTarget::External(_));
    let session = target.identity().filter(|_| external);
    let recipient = match (agent_id, session.as_ref()) {
        (Some(agent), _) => PeerResendRecipient::Agent(agent),
        (None, Some(identity)) => PeerResendRecipient::Session {
            session_id: &identity.session_id,
            harness: &identity.harness,
        },
        // No recipient can hold an earlier copy; the send is refused later.
        (None, None) => return Ok(None),
    };
    let now = now_ms();
    let Some((pmid, sent_at)) = store
        .recent_identical_peer_message(
            &input.from_session_id,
            from_harness,
            sender_agent_id,
            recipient,
            input.reply_to_pmid.as_deref(),
            &input.body,
            now.saturating_sub(RESEND_WINDOW_MS),
        )
        .map_err(|error| store_err(error.to_string()))?
    else {
        return Ok(None);
    };
    let mut reply = with_deprecation(
        to_value(DeliveryOutcome::Queued { pmid: pmid.clone() })?,
        deprecation,
    );
    reply["duplicate_of_recent"] = json!(true);
    reply["sent_minutes_ago"] = json!(now.saturating_sub(sent_at).max(0) / 60_000);
    let reply = match agent_id {
        Some(agent) => crate::entorhinal_residence_delivery::reply(store, agent, reply),
        None => reply,
    };
    prefrontal_core_module::forwarding_provider::tool_display::note_peer_send(
        agent_id.filter(|_| !external),
        &pmid,
        reply["recipient_residence"] == "held_elsewhere",
    );
    Ok(Some(reply))
}
