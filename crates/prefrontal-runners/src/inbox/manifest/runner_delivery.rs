//! Runner-head timing is independent of notice attention, which still controls
//! readiness, do-not-disturb and whether a notice can justify starting a turn.

pub use prefrontal_core_store::inbox::runner_delivery::Group;
pub use prefrontal_core_store::inbox::runner_delivery::{
    carries_person_words, claimed_group, group, urgent_worker_notice,
};

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_role_agent_inbox::post::Attention;
    use serde_json::json;

    #[test]
    fn every_item_producing_manifest_family_has_runner_timing() {
        for row in super::super::rows() {
            if row.status == super::super::Status::Moved && row.family != "wake_planner" {
                assert!(
                    group(row.family, &json!({}), row.attention).is_some(),
                    "{} needs runner-head timing",
                    row.family
                );
            }
        }
        assert_eq!(
            group("third_party_notice", &json!({}), Attention::Wake),
            None
        );
    }

    #[test]
    fn the_persons_words_reach_the_next_step() {
        for family in [
            "user_answer",
            "user_clarification",
            "review",
            "user_message",
        ] {
            assert!(carries_person_words(family));
            for attention in [Attention::Wake, Attention::Ride] {
                assert_eq!(
                    group(family, &json!({}), attention),
                    Some(Group::NextStep),
                    "{family}"
                );
            }
        }
    }

    #[test]
    fn family_fields_distinguish_peer_urgency_room_addressing_and_notice_severity() {
        for (urgency, expected) in [
            ("high", Group::NextStep),
            ("medium", Group::ToolResult),
            ("low", Group::Quiet),
        ] {
            assert_eq!(
                group(
                    "peer_message",
                    &json!({"urgency": urgency}),
                    Attention::Wake
                ),
                Some(expected)
            );
        }
        for (attention, expected) in [
            (Attention::Wake, Group::ToolResult),
            (Attention::Ride, Group::Quiet),
        ] {
            assert_eq!(group("room_post", &json!({}), attention), Some(expected));
        }
        for severity in ["info", "attention", "urgent"] {
            assert_eq!(
                urgent_worker_notice("worker_notice", &json!({"delivered_severity":severity})),
                severity == "urgent"
            );
            assert_eq!(
                group(
                    "worker_notice",
                    &json!({"delivered_severity": severity}),
                    Attention::Wake
                ),
                Some(Group::ToolResult)
            );
        }
        for fold in [
            json!({"urgent": true}),
            json!({"urgent_user_mention_seq": 7}),
        ] {
            assert_eq!(
                group("room_post", &json!({"room_fold": fold}), Attention::Wake),
                Some(Group::NextStep)
            );
        }
    }

    #[test]
    fn retired_chair_breakthrough_does_not_make_a_room_post_urgent() {
        let old_source = json!({"room_fold": {"break_through": true}});
        assert_eq!(
            group("room_post", &old_source, Attention::Wake),
            Some(Group::ToolResult)
        );
        assert_eq!(
            group("room_post", &old_source, Attention::Ride),
            Some(Group::Quiet)
        );
    }
}
