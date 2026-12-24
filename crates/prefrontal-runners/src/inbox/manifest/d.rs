//! Group (d) rows: room posts, mentions and folds.

use super::*;

#[cfg(any(test, feature = "test-support"))]
const ROOMS_STORE: &str = "crates/prefrontal-core-store/src/rooms.rs";

pub const ROWS: &[FamilyRow] = &[
    FamilyRow {
        family: "room_post",
        group: Some(Group::D),
        status: Status::Moved,
        producers: &["wake_external_events::room_posts::produce_room_posts"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[site(
            "crates/prefrontal-core-store/src/wake_delivery.rs",
            "AlfonsoCoreStore::compose_pending_intent_with_folds",
            "'prompt_session'",
        )],
        sources: &[
            LegacySource {
                source: "wake_fire(source_kind=RoomPost), direct notices keyed room_id:seq",
                unit_key: "room_id:seq; a claimed fire with its effect intent is one unit",
                supersedes: "unclaimed fires; a claimed shared intent only when no unmoved fire remains on it",
                keeps: "the room's posts and member read cursors",
                content: "the post text the fire renders",
                custody: "fire stamped with an effect_id whose intent is sent_pending, outcome_unknown \
                          or in Pi plugin custody",
            },
            LegacySource {
                source: "open room fold (fold generation with its fires)",
                unit_key: "(recipient, room_id, fold generation)",
                supersedes: "the fold's fires",
                keeps: "the fold's posts, which the item's snapshot reads",
                content: "the fold's unread posts in post order",
                custody: "a fold generation already composed into an intent that is sent_pending, \
                          outcome_unknown or in Pi plugin custody",
            },
        ],
        identity: "{room_id, recipient_agent_id, seq | fold generation}",
        currentness: "store: the recipient is still a room member, the room is not muted for it, \
                      and the post (or a fold post) is still unread",
        principal: "core",
        delegated_source: "room_post",
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "room_fold:{room_id}:{recipient_agent_id}",
        idempotency_key: "room_post:{room_id}:{seq} | room_fold:{room_id}:{generation}",
        residences: HEADS,
        templates: &["room_post.post.v1", "room_post.fold.v1"],
        peer: &[],
        carries: "Addressed room posts, mentions, replies and meeting-hand notices; Unaddressed room backlog / fold flushes",
    },
    FamilyRow {
        family: "room_lifecycle",
        group: Some(Group::D),
        status: Status::Moved,
        producers: &["prefrontal_core_store::rooms::insert_lifecycle_wake_intents"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[site(
            ROOMS_STORE,
            "insert_lifecycle_wake_intents",
            "'prompt_session'",
        )],
        sources: &[LegacySource {
            source: "effect_intent(effect_type=prompt_session) per member for starting, adjourned or cancelled",
            unit_key: "effect_id (room_id, lifecycle event, member)",
            supersedes: "the prompt_session intent, when no copy is in custody",
            keeps: "the room's lifecycle state",
            content: "the intent payload's lifecycle notice",
            custody: "intent status sent_pending dispatched, outcome_unknown or a Pi plugin delivery link",
        }],
        identity: "{room_id, lifecycle event, member_agent_id}",
        currentness: "store: the room is still in the announced lifecycle state and the agent is a member",
        principal: "core",
        delegated_source: "room_lifecycle",
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "room_lifecycle:{room_id}:{member_agent_id}",
        idempotency_key: "room_lifecycle:{room_id}:{event_seq}:{member_agent_id}",
        residences: HEADS,
        templates: &["room_lifecycle.notice.v1"],
        peer: &[],
        carries: "Room lifecycle: starting, adjourned, cancelled",
    },
    FamilyRow {
        family: prefrontal_core_store::room_board_proposals::FAMILY,
        group: Some(Group::D),
        status: Status::Moved,
        producers: &["prefrontal_core_store::room_board_proposals::propose_room_board_updates"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[],
        identity: "{room_id, post_seq, agent_id}",
        currentness: "store: the recipient still has a room seat",
        principal: "core",
        delegated_source: prefrontal_core_store::room_board_proposals::FAMILY,
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Ride,
        replace_key: "none",
        idempotency_key: "room_board_proposal:{room_id}:{post_seq}:{agent_id}",
        residences: HEADS,
        templates: &[],
        peer: &[],
        carries: "Room posts proposing updates to open board items",
    },
];
