use std::collections::BTreeSet;

use prefrontal_base::fetch_plan::head_tool_groups::{
    Selection, ASK, BOARD, HEAD_PROGRAM_TOOLS, INBOX, MEETINGS, PEERS, ROOMS,
};
use prefrontal_base::persona::manifest::{OptionMessageTool, PersonaOption, PersonaOptionValue};
use prefrontal_core_store::agent_configuration::ConfigurationDelivery::Search;
use serde_json::{json, Value};

use super::super::{with_changes, RequestedChange};
use super::*;

use PersonaNeed::{Mandatory, Optional, Recommended};

const COARSE: &str = "prefrontal:runner-head-tools/v1";

fn lists(tags: &[(&str, PersonaNeed)]) -> PersonaLists {
    PersonaLists {
        capabilities: tags
            .iter()
            .map(|&(tag, need)| PersonaCapability {
                capability: tag.into(),
                need,
                default_delivery: CapabilityDelivery::Search,
            })
            .collect(),
        ..Default::default()
    }
}

fn saved(tag: &str, checked: bool, tools: &[&str]) -> AgentConfigurationItem {
    AgentConfigurationItem {
        kind: Capability,
        item_id: tag.into(),
        incarnation: None,
        checked,
        delivery: Some(Search),
        served_by: None,
        unticked_tools: Some(tools.iter().copied().map(str::to_owned).collect()),
        settings: None,
    }
}

fn inventory(lists: &PersonaLists) -> Inventory {
    let mut inventory = Inventory::default();
    inventory.add_native_head_groups(lists);
    inventory
}

fn group_sets(
    lists: &PersonaLists,
    stored: &[AgentConfigurationItem],
) -> (BTreeSet<&'static str>, BTreeSet<&'static str>) {
    let selection = Selection::from_choices(&lists.capabilities, stored, false, false).unwrap();
    let omitted: BTreeSet<_> = selection.omitted_tools(false).collect();
    // Meeting tools are served only when the meetings group is selected.
    let direct = prefrontal_base::runner_head_tools::TOOLS
        .iter()
        .copied()
        .filter(|tool| !omitted.contains(tool))
        .filter(|tool| {
            selection.meetings()
                || !prefrontal_base::runner_head_tools::MEETING_TOOLS.contains(tool)
        })
        .collect();
    (direct, selection.unticked)
}

fn row<'a>(page: &'a Value, tag: &str) -> &'a Value {
    page["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["tag"] == tag)
        .unwrap_or(&Value::Null)
}

fn unticked_on_page(page: &Value, tag: &str) -> Vec<String> {
    row(page, tag)["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| tool["unticked"] == true)
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect()
}

fn change(change: Value) -> RequestedChange {
    serde_json::from_value(change).unwrap()
}

fn reply_option() -> PersonaOption {
    PersonaOption {
        id: "reply".into(),
        title: "Reply".into(),
        default: "turn".into(),
        values: vec![PersonaOptionValue {
            id: "turn".into(),
            title: "Turn".into(),
            message_tool: Some(OptionMessageTool::Notify),
        }],
    }
}

#[test]
fn page_uses_declared_needs_and_ignores_saved_native_delivery() {
    let lists = lists(&[
        (BOARD, Optional),
        (ROOMS, Recommended),
        (ASK, Mandatory),
        (HEAD_PROGRAM_TOOLS, Recommended),
        ("prefrontal:unknown/v1", Optional),
    ]);
    let inventory = inventory(&lists);
    let stored = [saved(PEERS, true, &[]), saved(ROOMS, true, &["room_wait"])];
    let page = inventory.read(&lists, &stored);
    assert_eq!(page["capabilities"].as_array().unwrap().len(), 3);
    assert_eq!(page["other"]["capabilities"], json!([]));
    assert_eq!(row(&page, BOARD)["checked"], false);
    assert_eq!(
        row(&page, BOARD)["tools"],
        json!([{"name":"board","unticked":false}])
    );
    assert_eq!(row(&page, ROOMS)["delivery"], "direct");
    assert_eq!(row(&page, ROOMS)["deliveries"], json!(["direct"]));
    assert_eq!(row(&page, ROOMS)["checked"], true);
    assert_eq!(unticked_on_page(&page, ROOMS), ["room_wait"]);
    assert_eq!(row(&page, HEAD_PROGRAM_TOOLS)["tools"], json!([]));

    assert_eq!(group_sets(&lists, &stored).0, ["ask", "room"].into());
    let changes = inventory
        .validate(
            &lists,
            &stored,
            &[change(json!({
                "kind":"capability", "id":BOARD, "checked":true, "delivery":"pinned"
            }))],
        )
        .unwrap();
    let stored = with_changes(&stored, &changes);
    assert!(group_sets(&lists, &stored).0.contains("board"));
    assert_eq!(
        row(&inventory.read(&lists, &stored), BOARD)["delivery"],
        "direct"
    );
}

#[test]
fn coarse_preferences_survive_saves_and_reappear_on_redeclared_groups() {
    let both = lists(&[
        (ROOMS, Recommended),
        (PEERS, Recommended),
        (HEAD_PROGRAM_TOOLS, Recommended),
    ]);
    let rooms = lists(&[(ROOMS, Recommended), (HEAD_PROGRAM_TOOLS, Recommended)]);
    let stored = [saved(COARSE, true, &["room_wait", "peer_list"])];
    let page = inventory(&both).read(&both, &stored);
    assert_eq!(page["capabilities"].as_array().unwrap().len(), 3);
    assert_eq!(unticked_on_page(&page, ROOMS), ["room_wait"]);
    assert_eq!(unticked_on_page(&page, PEERS), ["peer_list"]);
    assert_eq!(
        group_sets(&both, &stored).0,
        ["room", "peer_send", "peer_inbox"].into()
    );

    let untouched = inventory(&rooms)
        .validate(
            &rooms,
            &stored,
            &[change(json!({
                "kind":"capability", "id":HEAD_PROGRAM_TOOLS, "checked":false
            }))],
        )
        .unwrap();
    assert_eq!(untouched.len(), 1);

    let save_rooms = |unticked_tools: Option<Vec<&str>>| {
        let mut request = change(json!({"kind":"capability", "id":ROOMS, "checked":true}));
        request.unticked_tools =
            unticked_tools.map(|names| names.into_iter().map(str::to_owned).collect());
        inventory(&rooms)
            .validate(&rooms, &stored, &[request])
            .unwrap()
    };
    let unchanged = with_changes(&stored, &save_rooms(None));
    assert_eq!(group_sets(&both, &stored), group_sets(&both, &unchanged));
    let expanded = with_changes(&stored, &save_rooms(Some(vec![])));
    assert_eq!(expanded.len(), 9);
    assert_eq!(
        expanded
            .iter()
            .map(|row| row.item_id.as_str())
            .collect::<BTreeSet<_>>(),
        COARSE_GROUPS.iter().copied().collect()
    );
    let page = inventory(&rooms).read(&rooms, &expanded);
    assert!(row(&page, PEERS).is_null());
    assert!(unticked_on_page(&page, ROOMS).is_empty());
    assert_eq!(
        group_sets(&rooms, &expanded).0,
        ["room", "room_wait"].into()
    );
    let page = inventory(&both).read(&both, &expanded);
    assert_eq!(unticked_on_page(&page, PEERS), ["peer_list"]);
    assert_eq!(group_sets(&both, &expanded).1, ["peer_list"].into());
}

#[test]
fn mandatory_hidden_row_suspends_but_does_not_discard_unticks() {
    let optional = lists(&[(ROOMS, Optional), (HEAD_PROGRAM_TOOLS, Mandatory)]);
    let mandatory = lists(&[(ROOMS, Mandatory), (HEAD_PROGRAM_TOOLS, Mandatory)]);
    let stored = [saved(ROOMS, true, &["room_wait"])];
    let inventory = inventory(&optional);
    assert_eq!(
        unticked_on_page(&inventory.read(&optional, &stored), ROOMS),
        ["room_wait"]
    );
    assert!(group_sets(&optional, &stored).1.contains("room_wait"));
    let page = inventory.read(&mandatory, &stored);
    assert_eq!(page["capabilities"], json!([]));
    assert_eq!(page["other"]["capabilities"], json!([]));
    let (direct, unticks) = group_sets(&mandatory, &stored);
    assert!(direct.contains("room_wait"));
    assert!(unticks.is_empty());
    assert_eq!(
        unticked_on_page(&inventory.read(&optional, &stored), ROOMS),
        ["room_wait"]
    );
}

#[test]
fn expanding_an_unchecked_coarse_row_keeps_existing_specific_choices() {
    let lists = lists(&[(ROOMS, Recommended), (PEERS, Recommended)]);
    let stored = [
        saved(COARSE, false, &["room_wait", "peer_inbox"]),
        saved(PEERS, true, &["peer_list"]),
    ];
    let inventory = inventory(&lists);
    let page = inventory.read(&lists, &stored);
    assert_eq!(row(&page, ROOMS)["checked"], false);
    assert_eq!(row(&page, PEERS)["checked"], true);
    assert_eq!(unticked_on_page(&page, PEERS), ["peer_list"]);
    let changes = inventory
        .validate(
            &lists,
            &stored,
            &[change(json!({
                "kind":"capability", "id":ROOMS, "checked":true
            }))],
        )
        .unwrap();
    let expanded = with_changes(&stored, &changes);
    assert_eq!(expanded.len(), COARSE_GROUPS.len());
    assert!(expanded.contains(&stored[1]));
    let board = expanded.iter().find(|row| row.item_id == BOARD).unwrap();
    assert!(!board.checked);
    let page = inventory.read(&lists, &expanded);
    assert_eq!(unticked_on_page(&page, ROOMS), ["room_wait"]);
    assert_eq!(unticked_on_page(&page, PEERS), ["peer_list"]);
}

#[test]
fn coarse_declaration_yields_to_stronger_explicit_need_and_reply_options() {
    let mut lists = lists(&[
        (COARSE, Optional),
        (ROOMS, Mandatory),
        (NOTIFY, Recommended),
    ]);
    lists.options.push(reply_option());
    let inventory = inventory(&lists);
    let stored = [saved(NOTIFY, false, &["notify"])];
    let page = inventory.read(&lists, &stored);
    let tags: BTreeSet<_> = page["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["tag"].as_str().unwrap())
        .collect();
    assert_eq!(
        tags,
        [
            head_tool_groups::WORK,
            BOARD,
            ASK,
            PEERS,
            head_tool_groups::ATHENA,
            head_tool_groups::HIRE
        ]
        .into()
    );
    assert_eq!(row(&page, BOARD)["checked"], false);
    assert!(declares_head_tool_row(&lists, BOARD));
    let selection = Selection::from_choices(&lists.capabilities, &stored, false, true).unwrap();
    assert_eq!(selection.selected, [NOTIFY, ROOMS, SAY].into());
    assert!(selection.unticked.is_empty());

    lists.options.clear();
    let page = inventory.read(&lists, &stored);
    assert_eq!(row(&page, NOTIFY)["checked"], false);
    assert_eq!(row(&page, SAY)["checked"], false);
}

#[test]
fn protected_head_uses_existing_inventory_only_for_its_legacy_rows() {
    let mut lists = lists(&[
        (BOARD, Recommended),
        (INBOX, Recommended),
        (NOTIFY, Optional),
        (SAY, Optional),
    ]);
    lists.protected_head_tools = true;
    lists.options.push(reply_option());
    let mut inventory = Inventory::default();
    inventory.capabilities.insert(
        INBOX.into(),
        BTreeMap::from([(
            MODULE_ID.into(),
            Candidate {
                tools: vec![Tool {
                    name: "inbox".into(),
                    codemode: false,
                    classic: true,
                }],
                state: State::Served,
                can_defer: false,
                guide: None,
            },
        )]),
    );
    inventory.add_native_head_groups(&lists);
    assert!(!inventory.capabilities.contains_key(BOARD));
    let stored = [saved(INBOX, false, &[]), saved(COARSE, true, &["notify"])];
    let page = inventory.read(&lists, &stored);
    assert_eq!(page["capabilities"].as_array().unwrap().len(), 2);
    assert_eq!(
        row(&page, INBOX)["tools"],
        json!([{"name":"inbox","unticked":false}])
    );
    assert_eq!(row(&page, INBOX)["checked"], false);
    assert_eq!(row(&page, NOTIFY)["checked"], false);
}

#[test]
fn protected_head_can_enable_explicit_optional_meetings() {
    let mut lists = lists(&[(MEETINGS, Optional)]);
    lists.protected_head_tools = true;
    let inventory = inventory(&lists);
    let page = inventory.read(&lists, &[]);
    assert_eq!(row(&page, MEETINGS)["checked"], false);
    assert_eq!(
        row(&page, MEETINGS)["tools"],
        json!([{"name":"meeting","unticked":false},{"name":"meeting_wait","unticked":false}])
    );
    assert!(inventory.read(
        &PersonaLists {
            protected_head_tools: true,
            ..Default::default()
        },
        &[]
    )["other"]["capabilities"]
        .as_array()
        .unwrap()
        .is_empty());
    let changes = inventory
        .validate(
            &lists,
            &[],
            &[change(
                json!({"kind":"capability", "id":MEETINGS, "checked":true}),
            )],
        )
        .unwrap();
    let stored = with_changes(&[], &changes);
    assert_eq!(
        row(&inventory.read(&lists, &stored), MEETINGS)["checked"],
        true
    );
    let selection = Selection::from_choices(&lists.capabilities, &stored, true, false).unwrap();
    assert!(selection.meetings());
}
