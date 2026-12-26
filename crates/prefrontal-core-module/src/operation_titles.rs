//! Plain-language titles for management operations exposed to people.

use subc_protocol::manifest::{ModuleManifestBuilder, OperationGroup};

const OPERATION_TITLES: &[(&str, &str)] = &[
    ("agent.configuration", "Show an agent's configuration"),
    (
        "agent.configuration_watch",
        "Watch an agent's configuration",
    ),
    ("agent.configure", "Change an agent's configuration"),
    ("agent.details", "Show an agent's details"), // phone, phone-secrets, app; app read
    ("agent.hire", "Hire an agent"),              // trusted desktop, paired phone
    ("agent.set_supervisor", "Change who a Fonso reports to"),
    ("agent.switch_harness", "Move an agent to another harness"), // trusted desktop, paired phone
    (
        "agent.switch_harness_cancel",
        "Stop moving an agent to another harness",
    ), // trusted desktop, paired phone
    ("agent.switch_status", "Show an agent's harness move"),      // trusted desktop, paired phone
    ("agent.switch_status_watch", "Watch an agent's harness move"), // trusted desktop, paired phone
    (
        "agent.switch_targets",
        "List harnesses an agent can move to",
    ), // trusted desktop, paired phone
    ("agent.open_work", "List an agent's unfinished work"),       // app read
    ("agent.persona_choices", "List personas an agent can use"),  // app read
    ("agent.set_persona", "Change an agent's persona"),           // operator app
    ("agent.set_purpose", "Change an agent's purpose"),           // trusted desktop, paired desktop
    ("artifact.get", "Open a file an agent shared"),              // phone, phone-secrets
    ("artifact.list_for_user", "List files agents shared"),       // phone, phone-secrets
    ("artifact.list_for_user_watch", "Watch files agents shared"), // operator app
    ("artifact.read", "Read a file an agent shared"),             // phone, phone-secrets
    ("artifact.read_range", "Read part of a file an agent shared"), // phone, phone-secrets
    ("artifact.stat", "Check a file an agent shared"),            // phone, phone-secrets
    ("ask.attachment_content", "Open a question's attachment"),   // phone, phone-secrets, app
    ("ask.get", "Show a question"),                               // phone, phone-secrets, app
    ("ask.keep_for_later", "Keep a question for later"),          // app, phone
    (
        "ask.list_pending_for_user",
        "List questions waiting for you",
    ), // phone, phone-secrets, app
    ("ask.persist_answer", "Answer a question"),                  // phone, phone-secrets, app
    (
        "ask.request_clarification",
        "Ask an agent about its question",
    ), // phone, phone-secrets, app
    ("ask.resolve_user_ask", "Close a question"),                 // phone, phone-secrets
    ("ask.resolve_user_ask_checked", "Close a question"),         // phone, phone-secrets
    (
        "ask.watch_pending_for_user",
        "Watch questions waiting for you",
    ), // phone, phone-secrets, app
    ("athena.list_consults", "List expert panel reviews"),        // phone, phone-secrets
    ("attachment.append", "Upload part of a photo"),              // phone, phone-secrets
    ("attachment.begin", "Start a photo upload"),                 // phone, phone-secrets
    ("attachment.commit", "Finish a photo upload"),               // phone, phone-secrets
    ("attachment.status", "Check a photo upload"),                // phone, phone-secrets
    ("awaited_work.approvals", "Read waiting approvals"),         // phone, app
    ("awaited_work.approvals_watch", "Watch waiting approvals"),  // phone, app
    ("board.state", "Show an agent's board"),                     // phone, phone-secrets, app
    ("board.versions", "Check which boards changed"),             // phone, phone-secrets, app
    ("board.versions_watch", "Watch boards for changes"),         // phone, phone-secrets, app
    ("dnd.clear", "End Do not disturb or wake an agent"),         // phone, phone-secrets
    ("dnd.set", "Set Do not disturb or Sleep"),                   // phone, phone-secrets
    ("fleet.status", "List your agents and their state"),         // phone, phone-secrets, app
    ("fleet.status_watch", "Watch your agents' state"),           // phone, phone-secrets, app
    ("folder.browse", "Browse folders"),                          // desktop app
    ("head_reader.end", "Stop a voice call following an agent"),  // phone-secrets
    ("head_reader.grant", "Let a voice call follow an agent"),    // phone-secrets
    ("head_reader.list", "List voice calls following agents"),    // phone-secrets
    ("import.list", "List Imports"),                              // operator app
    ("import.retry", "Retry Import Row"),                         // operator app
    ("import.start", "Start Import"),                             // operator app
    ("import.status", "Import Status"),                           // operator app
    ("import.watch", "Watch Import"),                             // operator app
    ("notice.dismiss", "Dismiss a notice"),                       // phone, phone-secrets
    ("notice.list", "List notices"),                              // phone, phone-secrets
    ("notice.mute", "Mute a kind of notice"),                     // phone, phone-secrets
    ("notice.read", "Read a notice"),                             // phone, phone-secrets
    ("notice.unmute", "Unmute a kind of notice"),                 // phone, phone-secrets
    ("notice.watch", "Watch for new notices"),                    // phone, phone-secrets
    ("operator.dir_list", "List a folder on this computer"),      // operator app
    ("operator.file_read", "Read a file on this computer"),       // phone, phone-secrets
    (
        "operator.file_read_range",
        "Read part of a file on this computer",
    ), // phone, phone-secrets, app
    ("operator.file_status", "Check a file on this computer"),    // phone, phone-secrets
    ("page.bundle", "Open a page an agent made"),                 // phone, phone-secrets; app read
    ("peer.thread", "Read messages between agents"),              // phone, phone-secrets; app read
    ("persona.delete", "Delete a persona version"),
    ("persona.flows.list", "List a persona's automations"), // operator app
    (
        "persona.flows.override",
        "Turn a persona automation on or off",
    ), // operator app
    ("persona.list", "List private personas"),
    (
        "persona.list_watch",
        "Watch changes to your private personas",
    ),
    ("persona.read", "Read a persona version"),
    ("persona.request_status", "Check a persona save or deletion"),
    ("persona.save", "Save a private persona"),
    ("persona.preview", "Preview a private persona"),
    (
        "project.removal_review",
        "Review a project's chats before removal",
    ),
    ("project.removal_status", "Show chat removal progress"),
    (
        "project.removal_deleted_chats",
        "Read deleted project chats",
    ),
    ("presence.delivery_get", "Show where alerts are delivered"), // operator app
    (
        "presence.delivery_watch",
        "Watch where alerts are delivered",
    ), // operator app
    ("push.sender_key_ack", "Confirm notification keys"),         // phone, phone-secrets
    ("push.sender_keys", "Get the keys that open notifications"), // phone, phone-secrets
    ("review.create", "Start a review"),                          // phone, phone-secrets
    ("review.diff", "Show changes under review"),                 // phone, phone-secrets
    ("review.get", "Show a review"),                              // phone, phone-secrets
    ("review.list", "List reviews"),                              // phone, phone-secrets
    ("review.list_for_user", "List reviews for you"),             // operator app
    ("review.list_for_user_watch", "Watch reviews for you"),      // operator app
    ("review.respond", "Reply on a review"),                      // phone, phone-secrets
    ("review.round", "Add notes to a review"),                    // phone, phone-secrets
    ("review.set_state", "Mark a review note done or open"),      // phone, phone-secrets
    ("review.watch", "Watch a review for changes"),               // phone, phone-secrets
    ("rooms.ack", "Confirm room updates arrived"),                // phone, phone-secrets
    ("rooms.adjourn", "Close a room"),                            // phone, phone-secrets
    ("rooms.create", "Create a room"),                            // phone, phone-secrets
    ("rooms.dismiss_rejected", "Dismiss a post that wasn't sent"), // phone, phone-secrets
    ("rooms.invite", "Invite an agent to a room"),                // phone, phone-secrets
    ("rooms.join", "Join a room"),                                // phone, phone-secrets
    ("rooms.leave", "Leave a room"),                              // phone, phone-secrets
    ("rooms.list_for_user", "List your rooms"),                   // phone, phone-secrets
    ("rooms.mark_read", "Mark a room as read"),                   // phone, phone-secrets
    ("rooms.post", "Post in a room"),                             // phone, phone-secrets
    ("rooms.posts_watch", "Watch a room for new posts"),          // phone, phone-secrets
    ("rooms.read_for_user", "Read a room"),                       // phone, phone-secrets
    ("rooms.remove", "Remove a member from a room"),              // phone, phone-secrets
    ("rooms.repair", "Repair a damaged room"),                    // phone, phone-secrets
    ("rooms.signal", "React or raise your hand in a room"),       // phone, phone-secrets
    ("rooms.watch_for_user", "Watch your rooms for changes"),     // phone, phone-secrets
    ("runner_head.flush", "Apply waiting plan changes"), // trusted desktop, paired desktop, phone
    (
        "runner_head.pending_changes",
        "Show an agent's waiting plan change",
    ), // trusted desktop, paired desktop
    ("runner_head.set_model", "Change an agent's model"), // phone, phone-secrets
    ("voice.call_deliver", "Hand over the words of a voice call"),
    ("work.graph", "Show an agent's work"), // phone, phone-secrets, app; app read
    ("work.graph_watch", "Watch an agent's work"), // app
    ("work.row", "Show one piece of work"), // phone, app
    ("work.score_report", "Show scores given to workers"), // app read
    ("worker.roles", "Worker roles"),
    ("worker.control", "Pause, resume or cancel a worker"),
    ("worker.control_state", "What can be done with a worker now"),
    ("session.open", "Start a quick session"),
    ("quick_session.folder", "Read a quick session's folder"),
    ("agent.chat_switches", "Read a Fonso's changes of harness"),
    ("agent.sleep", "Ask whether a Fonso sleeps"),
    ("agent.person_wrote", "Wake a Fonso the person wrote to"),
    ("session.list", "List quick sessions"),
    ("session.watch", "Watch quick sessions"),
    ("session.delete", "Delete a quick session"),
    ("session.personas", "Read quick-session personas"),
    ("session.set_personas", "Choose quick-session personas"),
    ("session.set_model", "Change a quick session's model"),
];

// Groups for the device-access screens; every titled operation is in exactly one.
const OPERATION_GROUPS: &[(&str, &str, &str, &[&str])] = &[
    (
        "agents",
        "Agents",
        "See your agents and change their model, persona, Sleep and voice calls.",
        &[
            "agent.configuration",
            "agent.configuration_watch",
            "agent.configure",
            "agent.details",
            "agent.hire",
            "agent.open_work",
            "agent.persona_choices",
            "agent.set_persona",
            "agent.set_purpose",
            "agent.set_supervisor",
            "agent.chat_switches",
            "agent.sleep",
            "agent.person_wrote",
            "agent.switch_harness",
            "agent.switch_harness_cancel",
            "agent.switch_status",
            "agent.switch_status_watch",
            "agent.switch_targets",
            "import.list",
            "import.retry",
            "import.start",
            "import.status",
            "import.watch",
            "fleet.status",
            "fleet.status_watch",
            "awaited_work.approvals",
            "awaited_work.approvals_watch",
            "dnd.set",
            "dnd.clear",
            "runner_head.set_model",
            "runner_head.pending_changes",
            "runner_head.flush",
            "persona.delete",
            "persona.flows.list",
            "persona.flows.override",
            "persona.list",
            "persona.list_watch",
            "persona.preview",
            "persona.read",
            "persona.request_status",
            "persona.save",
            "head_reader.grant",
            "head_reader.end",
            "head_reader.list",
            "voice.call_deliver",
            "worker.roles",
            "worker.control",
            "worker.control_state",
        ],
    ),
    (
        "questions",
        "Questions",
        "See and answer the questions agents ask you, with photos.",
        &[
            "ask.attachment_content",
            "ask.get",
            "ask.keep_for_later",
            "ask.list_pending_for_user",
            "ask.persist_answer",
            "ask.request_clarification",
            "ask.resolve_user_ask",
            "ask.resolve_user_ask_checked",
            "ask.watch_pending_for_user",
            "attachment.begin",
            "attachment.append",
            "attachment.status",
            "attachment.commit",
        ],
    ),
    (
        "boards",
        "Boards",
        "See what each agent is working on and what it waits for.",
        &["board.state", "board.versions", "board.versions_watch"],
    ),
    (
        "work",
        "Delegated work",
        "Follow the work agents hand to workers and expert panels.",
        &[
            "work.graph",
            "work.graph_watch",
            "work.row",
            "work.score_report",
            "athena.list_consults",
        ],
    ),
    (
        "reviews",
        "Reviews",
        "Read what agents ask you to review, and leave notes.",
        &[
            "review.create",
            "review.diff",
            "review.get",
            "review.list",
            "review.list_for_user",
            "review.list_for_user_watch",
            "review.respond",
            "review.round",
            "review.set_state",
            "review.watch",
        ],
    ),
    (
        "rooms",
        "Rooms and messages",
        "Read and post in rooms, and read messages between agents.",
        &[
            "rooms.ack",
            "rooms.adjourn",
            "rooms.create",
            "rooms.dismiss_rejected",
            "rooms.invite",
            "rooms.join",
            "rooms.leave",
            "rooms.list_for_user",
            "rooms.mark_read",
            "rooms.post",
            "rooms.posts_watch",
            "rooms.read_for_user",
            "rooms.remove",
            "rooms.repair",
            "rooms.signal",
            "rooms.watch_for_user",
            "peer.thread",
        ],
    ),
    (
        "files",
        "Files and pages",
        "Open files and pages agents share, and files on this computer.",
        &[
            "artifact.get",
            "artifact.list_for_user",
            "artifact.list_for_user_watch",
            "artifact.read",
            "artifact.read_range",
            "artifact.stat",
            "page.bundle",
            "operator.file_read",
            "operator.file_read_range",
            "operator.file_status",
            "operator.dir_list",
        ],
    ),
    (
        "folder_browse",
        "Browse folders on this computer",
        "See folder names on this computer without opening files.",
        &["folder.browse"],
    ),
    (
        "project_removal",
        "Project removal",
        "Review and remove the chats of a project you remove.",
        &[
            "project.removal_review",
            "project.removal_status",
            "project.removal_deleted_chats",
        ],
    ),
    (
        "quick_sessions",
        "Quick sessions",
        "Start, read, change and delete quick sessions on this computer.",
        &[
            "session.open",
            "session.list",
            "session.watch",
            "session.delete",
            "session.personas",
            "session.set_personas",
            "session.set_model",
            "quick_session.folder",
        ],
    ),
    (
        "notices",
        "Notices and alerts",
        "See notices, and choose where alerts reach you.",
        &[
            "notice.dismiss",
            "notice.list",
            "notice.mute",
            "notice.read",
            "notice.unmute",
            "notice.watch",
            "push.sender_keys",
            "push.sender_key_ack",
            "presence.delivery_get",
            "presence.delivery_watch",
        ],
    ),
];

// Operations a device must be allowed together: a photo upload needs all four steps,
// a key acknowledgement names keys the device read, and anything that can start
// a voice-call lease or a Sleep must also be able to end it.
const OPERATION_REQUIRES: &[(&str, &[&str])] = &[
    (
        "attachment.begin",
        &[
            "attachment.append",
            "attachment.status",
            "attachment.commit",
        ],
    ),
    (
        "attachment.append",
        &["attachment.begin", "attachment.status", "attachment.commit"],
    ),
    (
        "attachment.status",
        &["attachment.begin", "attachment.append", "attachment.commit"],
    ),
    (
        "attachment.commit",
        &["attachment.begin", "attachment.append", "attachment.status"],
    ),
    ("push.sender_key_ack", &["push.sender_keys"]),
    ("head_reader.grant", &["head_reader.end"]),
    ("dnd.set", &["dnd.clear"]),
];

pub(super) fn declare(mut builder: ModuleManifestBuilder) -> ModuleManifestBuilder {
    for &(operation, title) in OPERATION_TITLES {
        builder = builder
            .operation_title(operation, title)
            .unwrap_or_else(|error| panic!("invalid manifest title for {operation}: {error}"));
    }
    for &(id, title, description, operations) in OPERATION_GROUPS {
        let group = OperationGroup::new(
            title,
            Some(description.to_owned()),
            operations.iter().map(|&name| name.to_owned()).collect(),
        );
        builder = builder
            .operation_group(id, group)
            .unwrap_or_else(|error| panic!("invalid manifest group {id}: {error}"));
    }
    for &(operation, requires) in OPERATION_REQUIRES {
        builder = builder
            .operation_requires(
                operation,
                requires.iter().map(|&name| name.to_owned()).collect(),
            )
            .unwrap_or_else(|error| {
                panic!("invalid manifest requirement for {operation}: {error}")
            });
    }
    builder
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use subc_protocol::manifest::ManagementOperationKind;

    use super::{OPERATION_GROUPS, OPERATION_REQUIRES, OPERATION_TITLES};

    // The local desktop also calls operations that aren't in the captured
    // Connected Devices profiles or the manager's app-read gate.
    const EXTRA_DESKTOP_OPS: &[&str] = &[
        crate::harness_switch_app::START,
        crate::harness_switch_app::CANCEL,
        crate::harness_switch_app::STATUS,
        crate::harness_switch_app::WATCH,
        crate::harness_switch_app::TARGETS,
        "artifact.list_for_user_watch",
        crate::import_run_app::LIST,
        crate::import_run_app::RETRY,
        crate::import_run_app::START,
        crate::import_run_app::STATUS,
        crate::import_run_app::WATCH,
        "operator.dir_list",
        "persona.flows.override",
        "presence.delivery_get",
        "presence.delivery_watch",
        "review.list_for_user",
        "review.list_for_user_watch",
        prefrontal_core_module::runner_head::OP_FLUSH,
        prefrontal_core_module::runner_head::OP_PENDING_CHANGES,
    ];
    const MODULE_ONLY_OPS: &[(&str, ManagementOperationKind)] = &[
        ("agent.chat_switches", ManagementOperationKind::Query),
        ("agent.sleep", ManagementOperationKind::Query),
        ("agent.person_wrote", ManagementOperationKind::Mutate),
        (
            "project.removal_deleted_chats",
            ManagementOperationKind::Query,
        ),
        ("quick_session.folder", ManagementOperationKind::Query),
        ("voice.call_deliver", ManagementOperationKind::Mutate),
    ];

    #[test]
    fn every_exposed_operation_has_a_title() {
        let profile_ops: BTreeSet<_> =
            include_str!("../tests/fixtures/operation_title_profiles.tsv")
                .lines()
                .filter(|line| !line.starts_with('#'))
                .map(|line| line.split_once('\t').expect("operation and profiles").0)
                .collect();
        let operations = crate::served_operations();
        let served: BTreeSet<_> = operations.iter().map(|op| op.name.as_str()).collect();
        assert_eq!(
            profile_ops.difference(&served).copied().collect::<Vec<_>>(),
            ["artifact.list"],
            "exposed operations that are no longer served"
        );

        let mut exposed: BTreeSet<_> = profile_ops.intersection(&served).copied().collect();
        exposed.extend(served.iter().copied().filter(|name| {
            crate::operator_app_authority::manager_app_read_refusal(name, None).is_some()
        }));
        let hello: serde_json::Value =
            serde_json::from_str(&crate::printed_manifest_json(crate::DEFAULT_MODULE_ID).unwrap())
                .unwrap();
        exposed.extend(
            hello["manifest"]["provider_declarations"]["callosum"]["phone_operations"]
                .as_array()
                .unwrap()
                .iter()
                .map(|operation| operation["name"].as_str().unwrap()),
        );
        exposed.extend(EXTRA_DESKTOP_OPS.iter().copied());
        for (name, kind) in MODULE_ONLY_OPS {
            let name = *name;
            assert!(
                !exposed.contains(name),
                "module-only op exposed to apps: {name}"
            );
            assert_eq!(
                operations
                    .iter()
                    .find(|op| op.name == name)
                    .map(|op| &op.kind),
                Some(kind),
                "module-only operation not served: {name}",
            );
            exposed.insert(name);
        }

        let titled: BTreeSet<_> = OPERATION_TITLES.iter().map(|&(name, _)| name).collect();
        assert_eq!(
            titled, exposed,
            "title coverage for app and module-only operations"
        );
    }

    #[test]
    fn every_title_names_a_served_operation() {
        let served: BTreeSet<_> = crate::served_operations()
            .into_iter()
            .map(|operation| operation.name)
            .collect();
        let mut seen = BTreeSet::new();
        for &(name, _) in OPERATION_TITLES {
            assert!(served.contains(name), "operation is not served: {name}");
            assert!(seen.insert(name), "duplicate title for operation: {name}");
        }
    }

    #[test]
    fn titles_are_1_to_40_characters_and_not_placeholders() {
        for &(name, title) in OPERATION_TITLES {
            assert!(
                (1..=40).contains(&title.chars().count()),
                "title for {name} must be 1–40 characters"
            );
        }

        // This assertion is expected to fail until the placeholder titles are replaced.
        let unfinished: Vec<_> = OPERATION_TITLES
            .iter()
            .filter_map(|&(name, title)| (title == "TODO(ALF)").then_some(name))
            .collect();
        assert!(
            unfinished.is_empty(),
            "titles still missing: {unfinished:?}"
        );
    }

    #[test]
    fn built_manifest_serializes_operation_titles() {
        let expected: BTreeMap<_, _> = OPERATION_TITLES.iter().copied().collect();
        let printed: serde_json::Value =
            serde_json::from_str(&crate::printed_manifest_json(crate::DEFAULT_MODULE_ID).unwrap())
                .unwrap();
        assert_eq!(
            printed["manifest"]["operation_titles"],
            serde_json::json!(expected)
        );
        // The desktop Settings page shows the module name under the readable display name.
        assert_eq!(printed["manifest"]["display_name"], "Agent Coordination");
        assert_eq!(printed["manifest"]["module_name"], "Prefrontal");
    }

    #[test]
    fn folder_browse_has_its_own_device_access_group_and_is_a_query() {
        let hello: serde_json::Value =
            serde_json::from_str(&crate::printed_manifest_json(crate::DEFAULT_MODULE_ID).unwrap())
                .unwrap();
        let manifest = &hello["manifest"];
        assert_eq!(
            manifest["operation_titles"]["folder.browse"],
            "Browse folders"
        );
        let operations: Vec<_> = crate::served_operations()
            .into_iter()
            .filter(|op| op.name == "folder.browse")
            .collect();
        assert_eq!(operations.len(), 1);
        assert_eq!(
            operations[0].kind,
            subc_protocol::manifest::ManagementOperationKind::Query
        );
        let group = &manifest["operation_groups"]["folder_browse"];
        assert_eq!(group["title"], "Browse folders on this computer");
        assert_eq!(group["operations"], serde_json::json!(["folder.browse"]));
    }
    #[test]
    fn every_titled_operation_is_in_exactly_one_group_and_requires_name_titled_operations() {
        let titled: BTreeSet<_> = OPERATION_TITLES.iter().map(|&(name, _)| name).collect();
        let mut grouped = BTreeSet::new();
        for &(id, _, _, operations) in OPERATION_GROUPS {
            for &operation in operations {
                assert!(
                    grouped.insert(operation),
                    "{operation} is in two groups ({id})"
                );
            }
        }
        assert_eq!(
            grouped, titled,
            "every titled operation belongs to one group"
        );
        for &(operation, requires) in OPERATION_REQUIRES {
            assert!(titled.contains(operation), "{operation}");
            for required in requires {
                assert!(titled.contains(required), "{operation} requires {required}");
            }
        }
    }
}
