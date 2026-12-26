//! Management operations Callosum can make available to paired devices.

use serde_json::{json, Map};
use subc_protocol::provider_declarations::ProviderDeclarations;

const PHONE: &[&str] = &["phone"];
const APP: &[&str] = &["app"];
const APP_AND_PHONE: &[&str] = &["app", "phone"];

const OPERATIONS: &[(&str, &[&str])] = &[
    ("agent.configuration", APP_AND_PHONE),
    ("agent.configuration_watch", APP_AND_PHONE),
    ("agent.configure", APP_AND_PHONE),
    ("agent.details", APP_AND_PHONE),
    ("agent.hire", APP_AND_PHONE),
    ("agent.open_work", APP),
    ("agent.persona_choices", APP_AND_PHONE),
    ("agent.set_persona", APP),
    ("agent.set_purpose", APP),
    ("agent.set_supervisor", APP_AND_PHONE),
    ("agent.switch_harness", APP_AND_PHONE),
    ("agent.switch_harness_cancel", APP_AND_PHONE),
    ("agent.switch_status", APP_AND_PHONE),
    ("agent.switch_status_watch", APP_AND_PHONE),
    ("agent.switch_targets", APP_AND_PHONE),
    ("artifact.get", APP_AND_PHONE),
    ("artifact.list_for_user", APP_AND_PHONE),
    ("artifact.list_for_user_watch", APP),
    ("artifact.read", APP_AND_PHONE),
    ("artifact.read_range", APP_AND_PHONE),
    ("artifact.stat", APP_AND_PHONE),
    ("ask.attachment_content", APP_AND_PHONE),
    ("ask.get", APP_AND_PHONE),
    ("ask.keep_for_later", APP_AND_PHONE),
    ("ask.list_pending_for_user", APP_AND_PHONE),
    ("ask.persist_answer", APP_AND_PHONE),
    ("ask.request_clarification", APP_AND_PHONE),
    ("ask.resolve_user_ask", APP_AND_PHONE),
    ("ask.resolve_user_ask_checked", APP_AND_PHONE),
    ("ask.watch_pending_for_user", APP_AND_PHONE),
    ("athena.list_consults", APP_AND_PHONE),
    ("attachment.append", APP_AND_PHONE),
    ("attachment.begin", APP_AND_PHONE),
    ("attachment.commit", APP_AND_PHONE),
    ("attachment.status", APP_AND_PHONE),
    (
        prefrontal_base::awaited_work::approvals::READ,
        APP_AND_PHONE,
    ),
    (
        prefrontal_base::awaited_work::approvals::WATCH,
        APP_AND_PHONE,
    ),
    ("board.state", APP_AND_PHONE),
    ("board.versions", APP_AND_PHONE),
    ("board.versions_watch", APP_AND_PHONE),
    ("dnd.clear", APP_AND_PHONE),
    ("dnd.set", APP_AND_PHONE),
    ("fleet.status", APP_AND_PHONE),
    ("fleet.status_watch", APP_AND_PHONE),
    ("folder.browse", APP),
    ("head_reader.end", APP_AND_PHONE),
    ("head_reader.grant", APP_AND_PHONE),
    ("head_reader.list", APP_AND_PHONE),
    ("notice.dismiss", APP_AND_PHONE),
    ("notice.list", APP_AND_PHONE),
    ("notice.mute", APP_AND_PHONE),
    ("notice.read", APP_AND_PHONE),
    ("notice.unmute", APP_AND_PHONE),
    ("notice.watch", APP_AND_PHONE),
    ("operator.file_read", APP_AND_PHONE),
    ("operator.file_read_range", APP_AND_PHONE),
    ("operator.file_status", APP_AND_PHONE),
    ("page.bundle", APP_AND_PHONE),
    ("peer.thread", APP_AND_PHONE),
    ("persona.delete", APP_AND_PHONE),
    ("persona.flows.list", APP),
    ("persona.list", APP_AND_PHONE),
    ("persona.list_watch", APP_AND_PHONE),
    ("persona.read", APP_AND_PHONE),
    ("persona.request_status", APP_AND_PHONE),
    ("persona.save", APP_AND_PHONE),
    ("persona.preview", APP_AND_PHONE),
    ("project.removal_review", APP_AND_PHONE),
    ("project.removal_status", APP_AND_PHONE),
    // APNs sender keys belong to a paired phone, not to the desktop.
    ("push.sender_key_ack", PHONE),
    ("push.sender_keys", PHONE),
    ("review.create", APP_AND_PHONE),
    ("review.diff", APP_AND_PHONE),
    ("review.get", APP_AND_PHONE),
    ("review.list", APP_AND_PHONE),
    ("review.list_for_user", APP),
    ("review.list_for_user_watch", APP),
    ("review.respond", APP_AND_PHONE),
    ("review.round", APP_AND_PHONE),
    ("review.set_state", APP_AND_PHONE),
    ("review.watch", APP_AND_PHONE),
    ("rooms.ack", APP_AND_PHONE),
    ("rooms.adjourn", APP_AND_PHONE),
    ("rooms.create", APP_AND_PHONE),
    ("rooms.dismiss_rejected", APP_AND_PHONE),
    ("rooms.invite", APP_AND_PHONE),
    ("rooms.join", APP_AND_PHONE),
    ("rooms.leave", APP_AND_PHONE),
    ("rooms.list_for_user", APP_AND_PHONE),
    ("rooms.mark_read", APP_AND_PHONE),
    ("rooms.post", APP_AND_PHONE),
    ("rooms.posts_watch", APP_AND_PHONE),
    ("rooms.read_for_user", APP_AND_PHONE),
    ("rooms.remove", APP_AND_PHONE),
    ("rooms.repair", APP_AND_PHONE),
    ("rooms.signal", APP_AND_PHONE),
    ("rooms.watch_for_user", APP_AND_PHONE),
    ("runner_head.flush", APP_AND_PHONE),
    ("runner_head.pending_changes", APP_AND_PHONE),
    ("runner_head.set_model", APP_AND_PHONE),
    ("session.delete", APP_AND_PHONE),
    ("session.list", APP_AND_PHONE),
    ("session.open", APP_AND_PHONE),
    ("session.personas", APP_AND_PHONE),
    ("session.set_model", APP_AND_PHONE),
    ("session.set_personas", APP_AND_PHONE),
    ("session.watch", APP_AND_PHONE),
    ("work.graph", APP_AND_PHONE),
    ("work.graph_watch", APP_AND_PHONE),
    ("work.row", APP_AND_PHONE),
    ("worker.roles", APP_AND_PHONE),
    ("worker.control", APP_AND_PHONE),
    ("worker.control_state", APP_AND_PHONE),
];

pub(super) fn declarations() -> ProviderDeclarations {
    let phone_operations = OPERATIONS
        .iter()
        .map(|&(name, audience)| json!({"surface": "management", "name": name, "audience": audience}))
        .collect::<Vec<_>>();
    let callosum = Map::from_iter([
        ("version".into(), json!(1)),
        ("phone_operations".into(), json!(phone_operations)),
    ]);
    ProviderDeclarations::from([("callosum".into(), callosum)])
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use prefrontal_core::rfc8785::canonical_digest;
    use serde_json::Value;
    use subc_protocol::manifest::validate_hello_provider_declarations;

    use super::*;

    fn printed() -> Value {
        serde_json::from_str(&crate::printed_manifest_json(crate::DEFAULT_MODULE_ID).unwrap())
            .unwrap()
    }

    #[test]
    fn printed_manifest_pins_the_callosum_declarations() {
        let hello = printed();
        validate_hello_provider_declarations(&hello).unwrap();
        let manifest = &hello["manifest"];
        let fragment = json!({
            "hosts_third_party_code": manifest["hosts_third_party_code"],
            "provider_declarations": manifest["provider_declarations"],
        });

        // Pin the declaration the module actually sends to Callosum, not just
        // the operation table used to build it.
        assert_eq!(
            canonical_digest(&fragment).unwrap(),
            "4b589f4e0e7f851fac4a44fb9447287afab0ce1a69c1d5ad8a67ffc03c8cdd6c",
            "Callosum declaration fragment differs from the published JSON"
        );
    }

    #[test]
    fn declared_operations_are_served_titled_and_in_the_device_profiles() {
        let served: BTreeSet<_> = crate::served_operations()
            .into_iter()
            .map(|op| op.name)
            .collect();
        let hello = printed();
        let titles = hello["manifest"]["operation_titles"].as_object().unwrap();
        let mut profiles: BTreeMap<_, _> =
            include_str!("../tests/fixtures/operation_title_profiles.tsv")
                .lines()
                .filter(|line| !line.starts_with('#'))
                .map(|line| line.split_once('\t').expect("operation and profiles"))
                .collect();

        // Phones gained harness switching after the profiles were captured.
        use crate::harness_switch_app::{CANCEL, START, STATUS, TARGETS, WATCH};
        profiles.extend([START, CANCEL, STATUS, WATCH, TARGETS].map(|name| (name, "phone")));
        // The desktop gained the plan-change view; phones can read and apply the changes.
        profiles.extend([
            ("runner_head.pending_changes", "app, phone"),
            ("runner_head.flush", "app, phone"),
        ]);
        profiles.insert("worker.roles", "phone, phone-secrets, app");
        // The phone hire form lists personas after the profiles were captured.
        profiles.insert("agent.persona_choices", "phone, app");
        // The checked Dismiss came after the profiles were captured; it reaches
        // the same devices as the unchecked one.
        profiles.insert("ask.resolve_user_ask_checked", "phone, phone-secrets");
        // Raw ranges of computer files came after the profiles were captured and
        // go to the same devices as operator.file_read.
        profiles.insert("operator.file_read_range", "phone, phone-secrets");
        // The phone's page of a run took up the watch after the profiles were captured.
        profiles.insert("work.graph_watch", "phone, app");

        profiles.remove("artifact.list"); // Retired; replaced by artifact.list_for_user.
        profiles.extend([
            ("agent.open_work", "app"),
            ("agent.set_persona", "app"),
            ("agent.set_purpose", "app"),
            ("artifact.list_for_user_watch", "app"),
            (prefrontal_base::awaited_work::approvals::READ, "phone, app"),
            (
                prefrontal_base::awaited_work::approvals::WATCH,
                "phone, app",
            ),
            ("folder.browse", "app"),
            ("persona.delete", "phone, app"),
            ("persona.flows.list", "app"),
            ("persona.list", "phone, app"),
            ("persona.list_watch", "phone, app"),
            ("persona.preview", "phone, app"),
            ("persona.read", "phone, app"),
            ("persona.request_status", "phone, app"),
            ("persona.save", "phone, app"),
            ("review.list_for_user", "app"),
            ("review.list_for_user_watch", "app"),
            ("project.removal_review", "phone, app"),
            ("project.removal_status", "phone, app"),
            ("session.delete", "phone, app"),
            ("session.list", "phone, app"),
            ("session.open", "phone, app"),
            ("session.personas", "phone, app"),
            ("session.set_model", "phone, app"),
            ("session.set_personas", "phone, app"),
            ("session.watch", "phone, app"),
            ("work.row", "phone, app"),
            ("worker.control", "phone, app"),
            ("worker.control_state", "phone, app"),
        ]);

        let delivery = &hello["manifest"]["operation_delivery"];
        let mut seen = BTreeSet::new();
        for operation in hello["manifest"]["provider_declarations"]["callosum"]["phone_operations"]
            .as_array()
            .unwrap()
        {
            let name = operation["name"].as_str().unwrap();
            let audience = operation["audience"].as_array().unwrap();
            assert!(seen.insert(name), "duplicate declaration: {name}");
            assert!(served.contains(name), "operation is not served: {name}");
            assert!(titles.contains_key(name), "operation has no title: {name}");
            let profile = profiles
                .get(name)
                .unwrap_or_else(|| panic!("missing profile: {name}"));
            let has_profile = |label| profile.split(", ").any(|entry| entry == label);
            // The older profiles split phone access into phone and phone-secrets.
            let phone = has_profile("phone") || has_profile("phone-secrets");
            let apns = matches!(name, "push.sender_key_ack" | "push.sender_keys");
            assert_eq!(audience.contains(&json!("phone")), phone, "{name}");
            assert_eq!(
                audience.contains(&json!("app")),
                has_profile("app") || (phone && !apns),
                "{name}"
            );
            // review.watch is a cursor poll, not a subscription.
            if name.ends_with("_watch")
                || matches!(
                    name,
                    "notice.watch"
                        | "ask.watch_pending_for_user"
                        | "rooms.watch_for_user"
                        | "session.watch"
                )
            {
                assert_eq!(delivery[name], "watch", "{name}");
            }
        }
        assert_eq!(seen, profiles.keys().copied().collect());
    }
}

#[cfg(test)]
#[path = "fed_app_reads_vectors_tests.rs"]
mod fed_app_reads_vectors_tests;

#[cfg(test)]
#[path = "paired_app_agent_edits_vectors_tests.rs"]
mod paired_app_agent_edits_vectors_tests;
