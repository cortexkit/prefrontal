use serde_json::{json, Value};

use super::*;

fn list(value: Value) -> HookList {
    HookList::read(&value).unwrap()
}

fn asked<'a>(hooks: &'a HookList, allowed: Option<&'a HookList>) -> Asked<'a> {
    Asked {
        module: "key-guard",
        computer: "example-mac",
        program: Some("/opt/key-guard/bin/key-guard"),
        hooks,
        allowed,
    }
}

const COUNTS: &str = "This permission is for all your Fonsos on example-mac and for the work they hand out, until you revoke it on the Permissions page.";

#[test]
fn each_entry_has_its_sentence() {
    for (entry, sentence) in [
        (
            json!({"hook":"pre_user","ops":["replace","append"]}),
            "Can read your messages and change them before the model sees them",
        ),
        (
            json!({"hook":"pre_user","ops":["prepend"]}),
            "Can read your messages and add text to them",
        ),
        (
            json!({"hook":"pre_user","ops":[]}),
            "Can read your messages",
        ),
        (
            json!({"hook":"pre_tool","phase":"mutate"}),
            "Can change a tool call before it runs",
        ),
        (
            json!({"hook":"pre_tool","phase":"validate"}),
            "Can stop a tool call before it runs",
        ),
        (
            json!({"hook":"pre_tool","phase":"approve"}),
            "Can ask you before a tool call runs",
        ),
        (
            json!({"hook":"post_tool","ops":["replace_structured"]}),
            "Can read what tools return and change it before the model or a program sees it",
        ),
        (
            json!({"hook":"post_tool","ops":["append"],"tools":["read","bash"]}),
            "Can read what tools return and add text to it (only bash and read)",
        ),
        (
            json!({"hook":"post_tool","ops":[],"tools":["a","b","c","d","e"]}),
            "Can read what tools return (only a, b, c, d and e)",
        ),
        (
            json!({"hook":"post_assistant","ops":["append"]}),
            "Can read the model's answers and add text to them",
        ),
        (
            json!({"hook":"post_assistant","ops":[]}),
            "Can read the model's answers",
        ),
    ] {
        let hooks = list(json!([entry]));
        assert_eq!(asked(&hooks, None).lines()[0], sentence);
    }
}

#[test]
fn the_card_names_what_waits_once_for_each_hook() {
    let hooks = list(json!([
        {"hook":"pre_user","ops":["replace"]},
        {"hook":"pre_tool","phase":"validate"},
        {"hook":"pre_tool","phase":"approve"},
        {"hook":"post_tool","ops":["replace"]},
        {"hook":"post_assistant","ops":[]},
    ]));
    let lines = asked(&hooks, None).lines();
    assert_eq!(
        lines[lines.len() - 4..],
        [
            COUNTS,
            "If it isn't running, your messages can't be sent.",
            "If it isn't running, these tool calls don't run.",
            "If it isn't running, the model doesn't get what these tools return.",
        ]
    );
    let passes = list(json!([{"hook":"pre_user","ops":[],"on_unavailable":"pass"}]));
    assert_eq!(
        asked(&passes, None).lines(),
        ["Can read your messages", COUNTS]
    );
}

#[test]
fn a_card_for_more_marks_only_what_the_yes_does_not_cover() {
    let yes = list(json!([
        {"hook":"pre_user","ops":["append"],"on_unavailable":"pass"},
        {"hook":"post_assistant","ops":[]},
    ]));
    let hooks = list(json!([
        {"hook":"pre_user","ops":["append","replace"]},
        {"hook":"post_assistant","ops":[]},
    ]));
    let card = asked(&hooks, Some(&yes));
    assert_eq!(
        card.title(),
        "Allow \"key-guard\" to do more in your chats on example-mac?"
    );
    assert_eq!(
        card.lines(),
        [
            "New: Can read your messages and change them before the model sees them",
            "Can read the model's answers",
            COUNTS,
            "New: If it isn't running, your messages can't be sent.",
        ]
    );
}

#[test]
fn the_filing_asks_for_the_device_check_and_names_every_tool() {
    let tools: Vec<_> = (1..=12).map(|index| format!("tool_{index:02}")).collect();
    let hooks = list(json!([{"hook":"post_tool","ops":["replace"],"tools":tools}]));
    let filing = asked(&hooks, None).filing();
    let sentence = "Can read what tools return and change it before the model or a program sees it (only 12 tools)";
    assert!(filing["prompt"].as_str().unwrap().starts_with(sentence));
    assert_eq!(
        filing["title"],
        "Allow \"key-guard\" in your chats on example-mac?"
    );
    assert_eq!(
        filing["facts"],
        json!([
            {"label":"Module","value":"key-guard"},
            {"label":"Program","value":"/opt/key-guard/bin/key-guard"},
            {"label":sentence,"value":tools.join(", ")},
        ])
    );
    assert_eq!(filing["require_presence"], true);
    assert!(filing.get("expires_in_ms").is_none());
    assert_eq!(
        filing["no_answer"],
        "Until you answer, key-guard isn't used in any chat."
    );
    assert_eq!(filing["dedup_key"], "module-hooks:key-guard");
}

#[test]
fn the_permissions_page_reads_the_same_sentences() {
    let hooks = list(json!([
        {"hook":"pre_user","ops":["replace"]},
        {"hook":"pre_tool","phase":"validate","tools":["bash"]},
    ]));
    let (label, words) = allowed_label(&hooks);
    assert_eq!(
        label,
        "Can read your messages and change them before the model sees them. Can stop a tool call before it runs. Only for bash."
    );
    let words = json!(words.unwrap());
    let codes: Vec<_> = words["of"]
        .as_array()
        .unwrap()
        .iter()
        .map(|part| &part["code"])
        .collect();
    assert_eq!(
        codes,
        ["hook_message_change", "hook_call_stop", "hook_only_tools"]
    );
    let (label, words) = denied_label("key-guard");
    assert_eq!(label, "key-guard isn’t allowed to work in your chats.");
    assert_eq!(json!(words.unwrap())["code"], "module_denied");
}

/// A name that an app would get shortened must not stand for a permission.
#[test]
fn a_row_with_a_tool_name_that_does_not_fit_stays_in_english() {
    let long = "t".repeat(401);
    let hooks = list(json!([{"hook":"pre_tool","phase":"validate","tools":[long]}]));
    let (label, words) = allowed_label(&hooks);
    assert!(label.contains(&long), "{label}");
    assert_eq!(words, None);
}

#[test]
fn a_removal_says_what_is_missing_from_then_on() {
    let note = |hooks: serde_json::Value| {
        removal_note(&HookList::read(&hooks).unwrap()).map(|(note, words)| {
            assert!(words.is_some(), "{note}");
            note
        })
    };
    let message = json!({"hook":"pre_user","ops":["append"]});
    let result = json!({"hook":"post_tool","ops":["replace_structured"]});
    let check = json!({"hook":"pre_tool","phase":"validate","ops":[]});
    let reads = [
        json!({"hook":"pre_user","ops":[]}),
        json!({"hook":"post_tool","ops":[]}),
        json!({"hook":"post_assistant","ops":["append"]}),
    ];
    for changes in [json!([message]), json!([result])] {
        assert_eq!(
            note(changes),
            Some(
                "From now on, your Fonsos see your messages and tool results without its changes."
                    .into()
            )
        );
    }
    assert_eq!(
        note(json!([check, reads[0]])),
        Some("From now on, your Fonsos’ tool calls run without its check.".into())
    );
    assert_eq!(
        note(json!([result, check])),
        Some("From now on, your Fonsos’ tool calls run without its check, and they see your messages and tool results without its changes.".into())
    );
    assert_eq!(note(json!(reads)), None);
}
