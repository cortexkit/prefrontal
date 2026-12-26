//! Group (c) rows: messages addressed to a head or worker.

use super::*;

pub const ROWS: &[FamilyRow] = &[FamilyRow {
    family: "peer_message",
    group: Some(Group::C),
    status: Status::Moved,
    producers: &[
        "dispatch (peer.enqueue_message)",
        "agent_registry_ops::queue_peer_delivery_with_session",
        "manager_runtime (room invitation peer messages)",
        "manager_runtime (operator room removal peer messages)",
        "agent_registry_ops (agent.deliver peer envelopes)",
        "bus::peer_consumer::consume_one",
    ],
    #[cfg(any(test, feature = "test-support"))]
    sites: &[
        site(
            "crates/prefrontal-runners/src/agent_registry_ops.rs",
            "queue_peer_delivery_with_session",
            "queue_agent_delivery_with_session",
        ),
        site(
            "crates/prefrontal-core-store/src/agent_registry.rs",
            "AlfonsoCoreStore::queue_agent_delivery",
            "queue_agent_delivery_with_session",
        ),
    ],
    sources: &[
        LegacySource {
            source: "agent_delivery rows still queued (peer outbox not yet consumed)",
            unit_key: "the peer message id (sender, recipient, message id)",
            supersedes: "the queued row's legacy presentation owner; bus replay only reuses the inbox item",
            keeps: "agent_delivery and peer outbox receipt tracking, and the sender's message record",
            content: "the queued message body and urgency",
            custody: "none: a queued row was never presented",
        },
        LegacySource {
            source: "wake_fire(source_kind=PeerMessage) created by the peer consumer",
            unit_key: "the peer message id when unclaimed; the legacy effect id groups its claimed peer fires",
            supersedes:
                "unclaimed fires; a claimed shared intent only when no unmoved fire remains on it",
            keeps: "the recipient's read marks",
            content: "the fire's rendered peer body",
            custody:
                "fire stamped with an effect_id whose intent is sent_pending, outcome_unknown \
                      or in Pi plugin custody",
        },
    ],
    identity: "{sender_agent_id, recipient_agent_id, message_id}",
    currentness: "store: the recipient is still the live addressed agent and the message is \
                  within its 48-hour peer TTL",
    principal: "the verified sending agent; external-peer when the legacy source records none",
    delegated_source: "peer",
    dnd: Dnd::Held,
    target: Target::HeadOrWorker,
    attention: Attention::Wake,
    replace_key: "none",
    idempotency_key: "peer_message:{message_id}; claimed legacy batches use peer_message:{effect_id}",
    residences: &[Residence::Broca, Residence::OpenCode, Residence::Pi],
    templates: &[],
    peer: &[
        PeerRendition {
            urgency: "low",
            readiness: "ready when the recipient has been quiet long enough \
                        (low_urgency_quiet_long_enough), or the item is at least \
                        MAX_LOW_DEFER_MS (1 h) old and then goes with the \
                        next tool result",
            template: "peer_message.low.v1",
        },
        PeerRendition {
            urgency: "medium",
            readiness: "ready at once",
            template: "peer_message.medium.v1",
        },
        PeerRendition {
            urgency: "high",
            readiness: "ready at once",
            template: "peer_message.high.v1",
        },
    ],
    carries: "Canonical peer messages; Room invitations (peer lane)",
}, FamilyRow {
    family: prefrontal_core_store::inbox::chat::FAMILY,
    group: Some(Group::C),
    status: Status::Moved,
    producers: &["chat.deliver", "federated inbox hand-off"],
    #[cfg(any(test, feature = "test-support"))]
    sites: &[],
    sources: &[],
    identity: "the gateway module id and its turn id",
    currentness: "the addressed head is live; the inbox item has no expiry",
    principal: "the daemon-verified chat gateway",
    delegated_source: "the gateway module id",
    dnd: Dnd::Held,
    target: Target::Head,
    attention: Attention::Wake,
    replace_key: "none",
    idempotency_key: "gateway module id and turn_id",
    residences: &[Residence::Broca, Residence::OpenCode, Residence::Pi],
    templates: &[],
    peer: &[],
    carries: "Chat messages from a linked account",
}, FamilyRow {
    family: prefrontal_core_store::inbox::voice_call::FAMILY,
    group: Some(Group::C),
    status: Status::Moved,
    producers: &["voice.call_deliver", "federated inbox hand-off"],
    #[cfg(any(test, feature = "test-support"))]
    sites: &[],
    sources: &[],
    identity: "the module that led the call and the call id",
    currentness: "the addressed head is live; the inbox item has no expiry",
    principal: "the daemon-verified module; core when another computer handed the item over",
    delegated_source: "voice_call",
    dnd: Dnd::ExemptUserInput,
    target: Target::Head,
    attention: Attention::Wake,
    replace_key: "none",
    idempotency_key: "the module's send_id; the hand-off id when another computer handed the item over",
    residences: &[Residence::Broca, Residence::OpenCode, Residence::Pi],
    templates: &[],
    peer: &[],
    carries: "The words of a finished voice call",
}];
