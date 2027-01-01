//! Prefrontal's own tools that a Fonso has without a choice. The page's rows are choices, so
//! without this list a person can't tell a tool that nobody can switch off from a missing one.

use std::collections::BTreeSet;

use prefrontal_base::fetch_plan::{
    head_selection::capability_text,
    head_tool_groups::{group_for_tool, Selection, GROUPS},
};
use prefrontal_base::runner_head_tools::TOOLS;
use prefrontal_core_store::agent_configuration::AgentConfigurationItem;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::PersonaLists;

/// Tools that only some Fonsos get, by their place or their way to reply. A plan without them is
/// complete, so their absence says nothing.
const NOT_FOR_EVERY_FONSO: [&str; 4] = ["available_models", "notify", "say", "workspace"];

/// `page` is the finished list of choices, `plan` the one that the chat runs on. Without a plan
/// the chat hasn't started, and the tools carry no `in_chat`.
pub(super) fn read(
    lists: &PersonaLists,
    stored: &[AgentConfigurationItem],
    page: &Value,
    plan: Option<&Value>,
) -> Result<Value, ErrorBody> {
    let reply_option = lists
        .options
        .iter()
        .flat_map(|option| &option.values)
        .any(|value| value.message_tool.is_some());
    let selection = Selection::from_choices(
        &lists.capabilities,
        stored,
        lists.protected_head_tools,
        reply_option,
    )?;
    let choices: BTreeSet<&str> = [page, &page["other"]]
        .into_iter()
        .flat_map(|part| part["capabilities"].as_array().into_iter().flatten())
        .filter_map(|row| row["tag"].as_str())
        .collect();
    let in_chat = plan.map(|plan| {
        plan["composition"]["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|provider| {
                provider["provider"]
                    .as_str()
                    .is_some_and(prefrontal_core::is_self)
            })
            .flat_map(|provider| provider["tools"].as_array().into_iter().flatten())
            .filter_map(|tool| tool["name"].as_str())
            .collect::<BTreeSet<_>>()
    });
    let rows = GROUPS
        .iter()
        .filter(|(tag, _)| selection.selected.contains(tag) && !choices.contains(tag))
        .filter_map(|&(tag, _)| {
            let tools: Vec<_> = TOOLS
                .iter()
                .filter(|tool| group_for_tool(tool) == Some(tag))
                .filter_map(|tool| {
                    let Some(in_chat) = &in_chat else {
                        return (!NOT_FOR_EVERY_FONSO.contains(tool))
                            .then(|| json!({"name": tool}));
                    };
                    let there = in_chat.contains(tool);
                    (there || !NOT_FOR_EVERY_FONSO.contains(tool))
                        .then(|| json!({"name": tool, "in_chat": there}))
                })
                .collect();
            if tools.is_empty() {
                return None;
            }
            let (title, summary) = capability_text(tag, None);
            Some(json!({"tag": tag, "title": title, "summary": summary, "tools": tools}))
        })
        .collect();
    Ok(Value::Array(rows))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_base::persona::manifest::{CapabilityDelivery, PersonaCapability, PersonaNeed};

    fn lists(protected: bool, rows: &[(&str, PersonaNeed)]) -> PersonaLists {
        PersonaLists {
            capabilities: rows
                .iter()
                .map(|(tag, need)| PersonaCapability {
                    capability: (*tag).into(),
                    need: *need,
                    default_delivery: CapabilityDelivery::Direct,
                })
                .collect(),
            protected_head_tools: protected,
            ..PersonaLists::default()
        }
    }

    fn names(rows: &Value) -> Vec<(&str, Option<bool>)> {
        rows.as_array()
            .unwrap()
            .iter()
            .flat_map(|row| row["tools"].as_array().unwrap())
            .map(|tool| (tool["name"].as_str().unwrap(), tool["in_chat"].as_bool()))
            .collect()
    }

    #[test]
    fn every_fonso_sees_its_fixed_tools_and_which_of_them_its_chat_lacks() {
        let plan = json!({"composition": {"providers": [
            {"provider": "aft", "tools": [{"name": "board"}]},
            {"provider": prefrontal_core::MODULE_ID, "tools": [
                {"name": "work"}, {"name": "ask"}, {"name": "say"}
            ]}
        ]}});
        let rows = read(&lists(true, &[]), &[], &json!({}), Some(&plan)).unwrap();
        let tools = names(&rows);
        for (name, there) in [
            ("work", true),
            ("ask", true),
            ("say", true),
            ("board", false),
        ] {
            assert!(tools.contains(&(name, Some(there))), "{name}: {tools:?}");
        }
        for conditional in ["notify", "workspace", "available_models", "meeting"] {
            assert!(!tools.iter().any(|(name, _)| *name == conditional));
        }
        assert!(rows
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["title"] != row["tag"] && row["summary"].is_string()));

        let before_the_start = read(&lists(true, &[]), &[], &json!({}), None).unwrap();
        assert!(names(&before_the_start).contains(&("board", None)));
    }

    /// The rows that an app has to tell apart, which the recorded pages don't show.
    #[test]
    fn always_on_samples_match() {
        use PersonaNeed::Mandatory;
        let plan = |names: &[&str]| {
            let tools: Vec<_> = names.iter().map(|name| json!({"name": name})).collect();
            json!({"composition": {"providers": [
                {"provider": prefrontal_core::MODULE_ID, "tools": tools}
            ]}})
        };
        let rows = |tag: &str, plan: Option<&Value>| {
            read(&lists(false, &[(tag, Mandatory)]), &[], &json!({}), plan).unwrap()
        };
        let (board, rooms) = ("prefrontal:board/v1", "prefrontal:rooms/v1");
        let samples = json!({
            "before_the_chat_started": rows(board, None),
            "in_the_chat": rows(board, Some(&plan(&["board"]))),
            "missing_in_the_chat": rows(board, Some(&plan(&["work"]))),
            "one_of_two_missing": rows(rooms, Some(&plan(&["room"]))),
        });
        let text = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/agent-configuration-v1/always-on.json");
        if std::env::var_os("UPDATE_ALWAYS_ON_VECTORS").is_some() {
            std::fs::write(&path, &text).unwrap();
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), text);
    }

    #[test]
    fn a_tool_that_the_page_offers_as_a_choice_is_not_listed_twice() {
        use PersonaNeed::{Mandatory, Recommended};
        let lists = lists(
            false,
            &[
                ("prefrontal:board/v1", Mandatory),
                ("prefrontal:work/v1", Recommended),
            ],
        );
        let page = json!({"capabilities": [{"tag": "prefrontal:work/v1"}]});
        let rows = read(&lists, &[], &page, None).unwrap();
        assert_eq!(names(&rows), [("board", None)]);
    }
}
