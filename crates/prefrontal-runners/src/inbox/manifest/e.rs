//! Group (e) rows: flow digests, flow owner notices, flow-template expiry,
//! external events and late results, schedules.
//!
//! Most of these families post legacy wake fires through store functions the
//! gate does not enumerate (only `enqueue_wake_fire` itself is a token), so
//! their rows list no call site; the shared planner that delivers their fires
//! is the `wake_planner` row in group (f).

use super::*;

/// A wake fire that was never claimed, or was claimed with its intent.
const fn wake_fire_source(source: &'static str, unit_key: &'static str) -> LegacySource {
    LegacySource {
        source,
        unit_key,
        supersedes:
            "unclaimed fires; a claimed shared intent only when no unmoved fire remains on it",
        keeps: "the producer's own record (sink receipt, schedule, relay record, registration)",
        content: "the fire's body",
        custody: "fire stamped with an effect_id whose intent is sent_pending, outcome_unknown \
                  or in Pi plugin custody",
    }
}

pub const ROWS: &[FamilyRow] = &[
    FamilyRow {
        family: "runner_head_refresh",
        group: Some(Group::E),
        status: Status::Moved,
        producers: &["runner_head_refresh: a recomposed head plan changed a fixed member"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[],
        identity: "{agent_id, native_session, fixed_member}",
        currentness: "the owner was refused a plan change for a fixed session member",
        principal: "core",
        delegated_source: "runner_head_refresh",
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "head-refresh-fixed:{agent_id}:{native_session}:{member}",
        residences: HEADS,
        templates: &[],
        peer: &[],
        carries: "Runner-hosted head fixed-member change notices",
    },
    FamilyRow {
        family: "flow_digest",
        group: Some(Group::E),
        status: Status::Moved,
        producers: &["flow_sinks (sink.digest), committed by the store with the sink receipt"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[wake_fire_source(
            "wake_fire(source_kind=Flow) from sink.digest",
            "(flow_id, input key); a replace_key edition replaces the undelivered one",
        )],
        identity: "{flow_id, flow_version, input_key}",
        currentness: "store: the fire's edition is still the newest for its replace key",
        principal: "the flow's attested owner",
        delegated_source: "{flow_id} (from the flow sink context)",
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "the flow's replace_key",
        idempotency_key: "flow_digest:{flow_id}:{input_key}",
        residences: HEADS,
        templates: &[],
        peer: &[],
        carries: "Flow digests (sink.digest); Board nudges and board hygiene flow output",
    },
    FamilyRow {
        family: "flow_owner_notice",
        group: Some(Group::E),
        status: Status::Moved,
        producers: &[
            "flow_owner_notice (flow.owner_notice)",
            "prefrontal_core_store::flow_owner_notice::commit_flow_owner_notice",
            "prefrontal_core_store::flow_owner_cards::commit_flow_owner_cards",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[wake_fire_source(
            "wake_fire(source_kind=Flow) from flow.owner_notice",
            "(flow_id, health replace key); the latest pending health edition",
        )],
        identity: "{flow_id, notice_id} for health; {notice_id} for move notices",
        currentness: "store: only the latest health edition per flow; one move notice per receipt",
        principal: "core",
        delegated_source: "flow_owner_notice",
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "flow_health:{flow_id} for health; none for move notices",
        idempotency_key: "flow_owner_notice:{notice_id} or flow_owner_cards:{notice_id}",
        residences: HEADS,
        templates: &["flow_owner_notice.health.v1"],
        peer: &[],
        carries: "Flow-health notices and automations waiting after a move",
    },
    FamilyRow {
        family: "flow_template_expiry",
        group: Some(Group::E),
        status: Status::Moved,
        producers: &["prefrontal_core_store::flow_templates::notify_expired"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[wake_fire_source(
            "wake_fire(source_kind=Flow) for an expired watch (Piggyback action and cap)",
            "(template instance id, notice sequence)",
        )],
        identity: "{instance_id, notice_seq}",
        currentness: "store: the instance is still expiry_notified at that notice sequence",
        principal: "core",
        delegated_source: "flow_template_expiry",
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Ride,
        replace_key: "none",
        idempotency_key: "flow_template_expiry:{instance_id}:{notice_seq}",
        residences: HEADS,
        templates: &["flow_template_expiry.expired.v1"],
        peer: &[],
        carries: "Flow-template watch expiry",
    },
    FamilyRow {
        family: "external_event",
        group: Some(Group::E),
        status: Status::Moved,
        producers: &["prefrontal_core_store::relay_record::late_results::apply_late_results"],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[wake_fire_source(
            "wake_fire(source_kind=ExternalEvent), including late tool and provider results",
            "(relay record id, entry); replay-deduplicated by input key",
        )],
        identity: "{relay_record_id, entry_id}",
        currentness: "store: the relay record entry is closed with that result",
        principal: "core",
        delegated_source: "external_event",
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "none",
        idempotency_key: "external_event:{relay_record_id}:{entry_id}",
        residences: HEADS,
        templates: &["external_event.late_result.v1"],
        peer: &[],
        carries: "External events, including late tool/provider results",
    },
    FamilyRow {
        family: "schedule",
        group: Some(Group::E),
        status: Status::Moved,
        producers: &[
            "schedule_driver::run_schedule_pass",
            "prefrontal_core_store::wake_delivery::enqueue_due_wake_schedule_fire",
        ],
        #[cfg(any(test, feature = "test-support"))]
        sites: &[],
        sources: &[wake_fire_source(
            "wake_fire(source_kind=Schedule), one due occurrence",
            "(schedule id, due time); a changed edition supersedes the undelivered one",
        )],
        identity: "{schedule_id, due_at_ms, content hash}",
        currentness: "store: the schedule still exists with that occurrence's edition",
        principal: "the schedule's attested owner",
        delegated_source: "schedule",
        dnd: Dnd::Held,
        target: Target::Head,
        attention: Attention::Wake,
        replace_key: "schedule:{schedule_id}:{due_at_ms}",
        idempotency_key: "schedule:{schedule_id}:{due_at_ms}:{content_hash}",
        residences: HEADS,
        templates: &[],
        peer: &[],
        carries: "Schedules",
    },
];
