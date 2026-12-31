//! Persona selectors for Prefrontal's own tools, separate from wire capability tags.

use std::collections::{BTreeMap, BTreeSet};

use prefrontal_core_store::agent_configuration::{AgentConfigurationItem, ConfigurationItemKind};
use serde_json::json;
use subc_protocol::ErrorBody;

use crate::persona::{
    manifest::{PersonaCapability, PersonaNeed},
    revision::CatalogRevisionPin,
};

pub const WORK: &str = "prefrontal:work/v1";
pub const BOARD: &str = "prefrontal:board/v1";
pub const ASK: &str = "prefrontal:ask/v1";
pub const ROOMS: &str = "prefrontal:rooms/v1";
pub const PEERS: &str = "prefrontal:peers/v1";
pub const ATHENA: &str = "prefrontal:athena/v1";
pub const HIRE: &str = "prefrontal:hire/v1";
pub const INBOX: &str = "prefrontal:inbox/v1";
pub const KNOWHOW: &str = "prefrontal:knowhow.read/v1";
pub const REVIEW: &str = "prefrontal:review/v1";
pub const SIDEKICK: &str = "prefrontal:sidekick.research/v1";
pub const NOTIFY: &str = "prefrontal:notify/v1";
pub const HEAD_PROGRAM_TOOLS: &str = "prefrontal:head_program_tools/v1";
pub const SAY: &str = "prefrontal:say/v1";
/// Meetings are opt-in: only a persona that declares this group gets
/// `meeting` and `meeting_wait`. Built-in personas and persona-base before
/// 1.4.1 never select it, and the coarse runner-head tag doesn't cover it.
pub const MEETINGS: &str = "prefrontal:meetings/v1";

// Forks of persona-base before 1.4.1 append the tags in this order.
pub const GROUPS: &[(&str, &[&str])] = &[
    (WORK, &["work"]),
    (BOARD, &["board"]),
    (ASK, &["ask"]),
    (ROOMS, &["room", "room_wait"]),
    (MEETINGS, &["meeting", "meeting_wait"]),
    (PEERS, &["peer_send", "peer_inbox", "peer_list"]),
    (ATHENA, &["athena"]),
    (HIRE, &["hire", "workspace"]),
    (INBOX, &["inbox"]),
    (KNOWHOW, &["knowhow"]),
    (REVIEW, &["review"]),
    (SIDEKICK, &["sidekick"]),
    (NOTIFY, &["notify"]),
    (HEAD_PROGRAM_TOOLS, &[]),
    (SAY, &["say"]),
];

pub const COARSE_GROUPS: &[&str] = &[WORK, BOARD, ASK, ROOMS, PEERS, ATHENA, HIRE, SAY, NOTIFY];

/// Available-model requests use the `work` grant, including when `work` is individually excluded.
pub fn grant_tool(name: &str) -> &str {
    match name {
        crate::runner_head_tools::AVAILABLE_MODELS => "work",
        _ => name,
    }
}

pub fn group_for_tool(name: &str) -> Option<&'static str> {
    let name = grant_tool(name);
    GROUPS
        .iter()
        .find_map(|&(tag, tools)| tools.contains(&name).then_some(tag))
}

pub fn is_coarse_tag(tag: &str) -> bool {
    matches!(
        tag,
        "prefrontal:runner_head_tools/v1" | "prefrontal:runner-head-tools/v1"
    )
}

pub fn has_legacy_selection(tag: &str) -> bool {
    matches!(
        tag,
        INBOX | KNOWHOW | REVIEW | SIDEKICK | NOTIFY | HEAD_PROGRAM_TOOLS
    )
}

pub fn is_prefrontal_tag(tag: &str) -> bool {
    tag.starts_with("prefrontal:")
}

pub fn extends_builtin(extends: Option<&str>) -> bool {
    matches!(extends, Some("base" | "swe-head"))
}

/// The first persona-base that may declare its prefrontal groups. Every
/// published one up to 1.4.0 declares none, so chains on them keep every
/// prefrontal tool. 1.4.0 was meant to declare them and was published without:
/// read as declaring, its heads lost `ask`, `board`, `work` and all the others.
const FIRST_DECLARING_BASE: semver::Version = semver::Version::new(1, 4, 1);

pub fn protected_catalog_pin(pin: &CatalogRevisionPin) -> bool {
    pin.builtin.is_some()
        || std::iter::once(&pin.head)
            .chain(&pin.chain)
            .any(|layer| protected_catalog_base(&layer.name, &layer.version))
}

pub fn protected_catalog_base(name: &str, version: &str) -> bool {
    name == "@cortexkit/persona-base"
        && semver::Version::parse(version).is_ok_and(|version| version < FIRST_DECLARING_BASE)
}

pub(super) fn unserved(tag: &str) -> ErrorBody {
    let mut error = ErrorBody::new(
        super::required::UNSERVED_CODE,
        "The persona requires a coordination capability that this version of Agent Coordination doesn't serve. `detail.capability` names it. Update Agent Coordination, or make the capability optional in the persona.",
    );
    error.detail = Some(json!({"capability": tag}));
    error
}

pub fn is_group(tag: &str) -> bool {
    GROUPS.iter().any(|(group, _)| *group == tag)
}

/// Effective choices used to build the native catalog. They don't change the
/// tags the catalog publishes for provider matching or program dispatch.
#[derive(Debug, Default)]
pub struct Selection {
    pub protected: bool,
    pub selected: BTreeSet<&'static str>,
    pub unticked: BTreeSet<&'static str>,
}

impl Selection {
    pub fn from_choices(
        declarations: &[PersonaCapability],
        stored: &[AgentConfigurationItem],
        protected: bool,
        reply_option: bool,
    ) -> Result<Self, ErrorBody> {
        use PersonaNeed::{Mandatory, Optional, Recommended};

        let mut needs = BTreeMap::new();
        let rank = |need| match need {
            Mandatory => 2,
            Recommended => 1,
            Optional => 0,
        };
        for declaration in declarations
            .iter()
            .filter(|row| is_prefrontal_tag(&row.capability))
        {
            let tag = declaration.capability.as_str();
            let tags = if is_coarse_tag(tag) {
                COARSE_GROUPS
            } else if is_group(tag) {
                std::slice::from_ref(&tag)
            } else if declaration.need == Mandatory {
                return Err(unserved(tag));
            } else {
                continue;
            };
            for &tag in tags {
                let need = needs.entry(tag).or_insert(declaration.need);
                if rank(declaration.need) > rank(*need) {
                    *need = declaration.need;
                }
            }
        }

        let mut selection = Self {
            protected,
            ..Self::default()
        };
        for &(tag, tools) in GROUPS {
            let own = needs.get(tag).copied();
            if protected && tag != MEETINGS && (!has_legacy_selection(tag) || own.is_none()) {
                selection.selected.insert(tag);
                continue;
            }
            let Some(need) = own else { continue };
            if need == Mandatory || (!protected && reply_option && matches!(tag, SAY | NOTIFY)) {
                selection.selected.insert(tag);
                continue;
            }
            let saved = stored
                .iter()
                .find(|row| row.kind == ConfigurationItemKind::Capability && row.item_id == tag)
                .or_else(|| {
                    COARSE_GROUPS
                        .contains(&tag)
                        .then(|| {
                            stored.iter().find(|row| {
                                row.kind == ConfigurationItemKind::Capability
                                    && is_coarse_tag(&row.item_id)
                            })
                        })
                        .flatten()
                });
            if saved.map_or(need == Recommended, |row| row.checked) {
                selection.selected.insert(tag);
                if let Some(unticked) = saved.and_then(|row| row.unticked_tools.as_ref()) {
                    selection.unticked.extend(
                        tools
                            .iter()
                            .copied()
                            .filter(|tool| unticked.iter().any(|name| name == tool)),
                    );
                }
            }
        }
        Ok(selection)
    }

    /// Whether the head is served `meeting` and `meeting_wait`. Unlike the
    /// other groups, an unselected meetings group withholds its tools from
    /// protected personas too.
    pub fn meetings(&self) -> bool {
        self.selected.contains(MEETINGS)
    }

    pub fn omitted_tools(&self, reply_option: bool) -> impl Iterator<Item = &'static str> + '_ {
        crate::runner_head_tools::TOOLS
            .iter()
            .copied()
            .filter(move |&tool| {
                // Embedded bases and persona-base before 1.4.1 keep their
                // existing catalog; only the legacy selection path changes it.
                // Meeting tools are withheld by leaving out the meetings
                // parameter, not by this list, so plans that never had
                // meetings keep their omitted list. Only an unticked meeting
                // tool of a selected meetings group is listed here.
                if group_for_tool(tool) == Some(MEETINGS) {
                    return self.meetings() && self.unticked.contains(tool);
                }
                !self.protected
                    && !(reply_option && matches!(tool, "say" | "notify"))
                    && group_for_tool(tool).is_some_and(|tag| {
                        !self.selected.contains(tag) || self.unticked.contains(grant_tool(tool))
                    })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn declaration(tag: &str, need: PersonaNeed) -> PersonaCapability {
        PersonaCapability {
            capability: tag.into(),
            need,
            default_delivery: crate::persona::manifest::CapabilityDelivery::Search,
        }
    }

    fn saved(tag: &str, checked: bool, unticked: &[&str]) -> AgentConfigurationItem {
        AgentConfigurationItem {
            kind: ConfigurationItemKind::Capability,
            item_id: tag.into(),
            incarnation: None,
            checked,
            delivery: None,
            served_by: None,
            unticked_tools: Some(unticked.iter().map(|name| (*name).into()).collect()),
            settings: None,
        }
    }

    #[test]
    fn every_owned_head_tool_has_exactly_one_selection_tag() {
        use crate::{codemode_head, runner_head_tools};
        let owned: BTreeSet<_> = runner_head_tools::TOOLS
            .iter()
            .chain(codemode_head::TOOLS)
            .chain(codemode_head::SHARED_TOOLS)
            .copied()
            .map(grant_tool)
            .collect();
        let mapped: Vec<_> = GROUPS
            .iter()
            .flat_map(|(_, names)| names.iter().copied())
            .collect();
        assert_eq!(GROUPS.len(), 15);
        assert_eq!(
            GROUPS
                .iter()
                .map(|(tag, _)| tag)
                .collect::<BTreeSet<_>>()
                .len(),
            15
        );
        assert_eq!(mapped.len(), 19);
        assert_eq!(mapped.into_iter().collect::<BTreeSet<_>>(), owned);
    }

    #[test]
    fn available_models_is_omitted_when_work_is_not_granted() {
        for (declarations, stored, available) in [
            (
                vec![declaration(BOARD, PersonaNeed::Mandatory)],
                vec![],
                false,
            ),
            (
                vec![declaration(WORK, PersonaNeed::Recommended)],
                vec![saved(WORK, true, &["work"])],
                false,
            ),
            (
                vec![declaration(WORK, PersonaNeed::Mandatory)],
                vec![],
                true,
            ),
        ] {
            let selection = Selection::from_choices(&declarations, &stored, false, false).unwrap();
            let omitted = selection.omitted_tools(false).collect::<BTreeSet<_>>();
            assert_eq!(omitted.contains("work"), !available);
            assert_eq!(
                omitted.contains(crate::runner_head_tools::AVAILABLE_MODELS),
                !available
            );
            // An older plan records only the work omission. Refreshing its catalog
            // still must not offer model search by itself.
            let omitted = omitted
                .into_iter()
                .filter(|&tool| tool != crate::runner_head_tools::AVAILABLE_MODELS)
                .collect::<Vec<_>>();
            let catalog = crate::forwarding_provider::answer_catalog_offering(
                &json!({"preset":"runner_head", "params":{"omit_head_tools":omitted}}),
                &crate::forwarding_provider::ServedTools::from_catalog_modules(&[]),
                None,
                true,
            )
            .unwrap();
            assert_eq!(
                crate::runner_head_tools::handles(
                    crate::runner_head_tools::AVAILABLE_MODELS,
                    &catalog
                ),
                available
            );
        }
    }

    #[test]
    fn unknown_required_tags_refuse_but_unknown_optional_and_recommended_tags_are_inert() {
        let tag = "prefrontal:board/v2";
        let error = Selection::from_choices(
            &[declaration(tag, PersonaNeed::Mandatory)],
            &[],
            false,
            false,
        )
        .unwrap_err();
        assert_eq!(error.code, "persona_capability_unserved");
        assert_eq!(error.detail, Some(json!({"capability": tag})));
        for need in [PersonaNeed::Optional, PersonaNeed::Recommended] {
            let result = Selection::from_choices(
                &[declaration(tag, need)],
                &[saved(tag, true, &[])],
                false,
                false,
            )
            .unwrap();
            assert!(result.selected.is_empty());
        }
    }

    #[test]
    fn groups_read_full_needs_and_keep_unticks_dormant_when_mandatory() {
        let declarations = [
            declaration(ASK, PersonaNeed::Recommended),
            declaration(PEERS, PersonaNeed::Optional),
            declaration(ROOMS, PersonaNeed::Mandatory),
        ];
        let selection = Selection::from_choices(
            &declarations,
            &[saved(ROOMS, false, &["room_wait"]), saved(BOARD, true, &[])],
            false,
            false,
        )
        .unwrap();
        assert_eq!(selection.selected, BTreeSet::from([ASK, ROOMS]));
        assert!(selection.unticked.is_empty());
        assert!(!selection
            .omitted_tools(false)
            .any(|tool| tool == "room_wait"));
    }

    #[test]
    fn coarse_rows_are_preferences_for_declared_groups_not_a_grant() {
        let declarations = [
            declaration(ROOMS, PersonaNeed::Optional),
            declaration(PEERS, PersonaNeed::Recommended),
        ];
        let stored = [saved(
            "prefrontal:runner-head-tools/v1",
            true,
            &["room_wait", "peer_list", "say"],
        )];
        let selection = Selection::from_choices(&declarations, &stored, false, false).unwrap();
        assert_eq!(selection.selected, BTreeSet::from([ROOMS, PEERS]));
        assert_eq!(
            selection.unticked,
            BTreeSet::from(["room_wait", "peer_list"])
        );
    }

    #[test]
    fn reply_options_override_both_message_tools_saved_state() {
        let declarations = [declaration(NOTIFY, PersonaNeed::Optional)];
        for checked in [true, false] {
            let selection = Selection::from_choices(
                &declarations,
                &[saved(NOTIFY, checked, &["notify"])],
                false,
                true,
            )
            .unwrap();
            assert!(selection.selected.contains(NOTIFY));
            assert!(!selection.unticked.contains("notify"));
            assert!(!selection
                .omitted_tools(true)
                .any(|tool| matches!(tool, "say" | "notify")));
        }
    }

    #[test]
    fn old_catalog_base_protects_the_whole_chain_but_the_new_base_does_not() {
        use crate::persona::revision::{CatalogPackageDigest, CatalogRevisionCapabilities};
        let package = |name: &str, version: &str| CatalogPackageDigest {
            name: name.into(),
            version: version.into(),
            manifest_sha256: String::new(),
            archive_sha256: String::new(),
            content_sha256: None,
        };
        let mut pin = CatalogRevisionPin {
            head: package("@example/persona-child", "1.0.0"),
            chain: vec![
                package("@cortexkit/persona-base", "1.2.0"),
                package("@cortexkit/persona-swe-head", "1.0.0"),
            ],
            builtin: None,
            capabilities: CatalogRevisionCapabilities::new(vec![], vec![]),
            skills: vec![],
            flows: vec![],
            memory_profile: None,
        };
        let declarations = [declaration(BOARD, PersonaNeed::Optional)];
        let old =
            Selection::from_choices(&declarations, &[], protected_catalog_pin(&pin), true).unwrap();
        assert_eq!(old.selected.len(), 14);
        assert!(!old.meetings());
        assert_eq!(old.omitted_tools(true).count(), 0);

        for published in ["1.3.0", "1.3.5", "1.4.0"] {
            pin.chain[0].version = published.into();
            assert!(protected_catalog_pin(&pin), "{published}");
        }
        pin.chain[0].version = "1.4.1".into();
        let new =
            Selection::from_choices(&declarations, &[], protected_catalog_pin(&pin), true).unwrap();
        assert!(!new.selected.contains(BOARD));
        assert!(new.omitted_tools(true).any(|tool| tool == "board"));
    }

    #[test]
    fn meetings_are_selected_only_by_a_persona_that_declares_them() {
        // Built-in personas and persona-base before 1.4.1 are protected and
        // keep every other group, but never get meetings.
        let protected = Selection::from_choices(&[], &[], true, false).unwrap();
        assert!(!protected.meetings());
        assert!(protected.selected.contains(ROOMS));
        // The coarse runner-head tag covers rooms, not meetings.
        let coarse = Selection::from_choices(
            &[declaration(
                "prefrontal:runner_head_tools/v1",
                PersonaNeed::Mandatory,
            )],
            &[],
            false,
            false,
        )
        .unwrap();
        assert!(!coarse.meetings());
        assert!(!coarse.omitted_tools(false).any(|tool| tool == "meeting"));
        for protected in [true, false] {
            let declared = Selection::from_choices(
                &[declaration(MEETINGS, PersonaNeed::Recommended)],
                &[],
                protected,
                false,
            )
            .unwrap();
            assert!(declared.meetings(), "protected={protected}");
        }
    }
}
