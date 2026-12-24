use serde_json::{json, Value};

use super::*;

fn list(value: Value) -> HookList {
    HookList::read(&value).unwrap()
}

fn inside(wanted: Value, allowed: Value) -> bool {
    list(wanted).is_inside(&list(allowed))
}

#[test]
fn the_same_or_less_is_inside_the_yes() {
    let yes = json!([
        {"hook":"pre_user","ops":["prepend","append"]},
        {"hook":"post_tool","ops":["replace"],"tools":["bash","read"]},
    ]);
    for wanted in [
        yes.clone(),
        json!([]),
        json!([{"hook":"pre_user","ops":["append"]}]),
        json!([{"hook":"pre_user","ops":[]}]),
        json!([{"hook":"post_tool","ops":["replace"],"tools":["bash"]}]),
        // Leaving the member out means the contract's default.
        json!([{"hook":"pre_user","ops":["append"],"on_unavailable":"refuse"}]),
    ] {
        assert!(inside(wanted.clone(), yes.clone()), "{wanted}");
    }
}

#[test]
fn more_is_not_inside_the_yes() {
    let yes = json!([
        {"hook":"pre_user","ops":["append"]},
        {"hook":"pre_tool","phase":"validate","tools":["bash"]},
    ]);
    for wanted in [
        json!([{"hook":"pre_user","ops":["append","replace"]}]),
        json!([{"hook":"post_assistant","ops":[]}]),
        json!([{"hook":"pre_tool","phase":"mutate","tools":["bash"]}]),
        json!([{"hook":"pre_tool","phase":"validate","tools":["bash","write"]}]),
        // One entry that is covered doesn't cover another one.
        json!([{"hook":"pre_user","ops":["append"]}, {"hook":"post_tool","ops":[]}]),
    ] {
        assert!(!inside(wanted.clone(), yes.clone()), "{wanted}");
    }
}

#[test]
fn an_absent_tools_member_means_every_tool() {
    let every = json!([{"hook":"pre_tool","phase":"validate"}]);
    let bash = json!([{"hook":"pre_tool","phase":"validate","tools":["bash"]}]);
    assert!(inside(bash.clone(), every.clone()));
    assert!(!inside(every, bash.clone()));
    let none = json!([{"hook":"pre_tool","phase":"validate","tools":[]}]);
    assert!(inside(none.clone(), bash.clone()));
    assert!(!inside(bash, none));
}

#[test]
fn another_on_unavailable_is_not_inside_in_either_direction() {
    let refuse = json!([{"hook":"pre_user","ops":[],"on_unavailable":"refuse"}]);
    let pass = json!([{"hook":"pre_user","ops":[],"on_unavailable":"pass"}]);
    assert!(!inside(refuse.clone(), pass.clone()));
    assert!(!inside(pass, refuse));
}

#[test]
fn order_and_repeated_entries_change_nothing() {
    let first = json!({"hook":"pre_user","ops":["prepend","append"]});
    let second = json!({"hook":"post_tool","ops":["replace"],"tools":["read","bash"]});
    let shuffled = json!([
        {"hook":"post_tool","ops":["replace"],"tools":["bash","read"]},
        {"hook":"pre_user","ops":["append","prepend"]},
        second,
        {"hook":"pre_user","ops":["append","prepend","append"]},
    ]);
    assert_eq!(list(json!([first, second])), list(shuffled.clone()));
    assert_eq!(list(shuffled).entries().count(), 2);
}

#[test]
fn a_saved_list_reads_back_as_the_same_list() {
    let read = list(json!([
        {"hook":"pre_tool","phase":"approve","tools":["bash"],"on_unavailable":"pass"},
        {"hook":"post_assistant","ops":["append"]},
        {"hook":"post_tool","ops":["replace","replace_structured"]},
    ]));
    assert_eq!(list(read.to_value()), read);
    let waits: Vec<_> = read
        .entries()
        .map(|entry| (entry.hook.as_str(), entry.on_unavailable.as_str()))
        .collect();
    assert_eq!(
        waits,
        [
            ("pre_tool", "pass"),
            ("post_tool", "refuse"),
            ("post_assistant", "pass")
        ]
    );
}

#[test]
fn what_cannot_be_read_says_why() {
    for (value, reason) in [
        (json!({}), "hooks isn't a list"),
        (json!(["pre_user"]), "an entry isn't an object"),
        (json!([{"ops":[]}]), "an entry has no hook"),
        (
            json!([{"hook":"pre_turn","ops":[]}]),
            "hook has the unknown word \"pre_turn\"",
        ),
        (json!([{"hook":"pre_user"}]), "pre_user needs ops"),
        (
            json!([{"hook":"pre_user","ops":["erase"]}]),
            "ops has the unknown word \"erase\"",
        ),
        (
            json!([{"hook":"pre_user","ops":["replace_structured"]}]),
            "pre_user can't replace_structured",
        ),
        (
            json!([{"hook":"pre_user","ops":[],"tools":[]}]),
            "pre_user has no tools",
        ),
        (
            json!([{"hook":"pre_user","ops":[],"phase":"mutate"}]),
            "pre_user has no phase",
        ),
        (json!([{"hook":"pre_tool"}]), "pre_tool needs a phase"),
        (
            json!([{"hook":"pre_tool","phase":"mutate","ops":["append"]}]),
            "pre_tool has no ops, only its phase",
        ),
        (
            json!([{"hook":"post_tool","ops":[],"tools":[1]}]),
            "tools isn't a list of words",
        ),
        (
            json!([{"hook":"post_assistant","ops":["replace"]}]),
            "post_assistant can't replace",
        ),
        (
            json!([{"hook":"post_assistant","ops":[],"on_unavailable":"refuse"}]),
            "post_assistant can't refuse",
        ),
        (
            json!([{"hook":"pre_user","ops":[],"on_unavailable":null}]),
            "on_unavailable isn't a word",
        ),
    ] {
        assert_eq!(HookList::read(&value), Err(reason.to_owned()), "{value}");
    }
}

#[test]
fn a_kept_subscription_asks_for_no_more_than_the_yes_and_the_manifest() {
    let yes = list(json!([
        {"hook":"pre_user","ops":["prepend","append"],"on_unavailable":"refuse"},
        {"hook":"post_tool","ops":["replace","append"],"tools":["bash","read"],"on_unavailable":"pass"},
    ]));
    let manifest = list(json!([
        {"hook":"pre_user","ops":["append","replace"],"on_unavailable":"pass"},
        {"hook":"post_tool","ops":["replace","append"],"tools":["read","write"],"on_unavailable":"pass"},
        {"hook":"post_assistant","ops":[]},
    ]));
    let keep = |subscription: Value| yes.keep(&manifest, &subscription);
    // The yes waits for the module, so the plan does, although the module
    // declares now that it needn't.
    assert_eq!(
        keep(
            json!({"hook":"pre_user","ops":["prepend","append","replace"],"on_unavailable":"pass","budget_ms":900})
        ),
        [json!({"hook":"pre_user","ops":["append"],"on_unavailable":"refuse","budget_ms":900})]
    );
    assert_eq!(
        keep(
            json!({"hook":"post_tool","ops":["replace"],"on_unavailable":"pass","budget_ms":5,"reads_structured":true})
        ),
        [
            json!({"hook":"post_tool","ops":["replace"],"tools":["read"],"on_unavailable":"pass","budget_ms":5,"reads_structured":true})
        ]
    );
    // A stricter declaration stays strict.
    assert_eq!(
        keep(
            json!({"hook":"post_tool","ops":["replace"],"tools":["read"],"on_unavailable":"refuse","budget_ms":5})
        )[0]["on_unavailable"],
        "refuse"
    );
    for nothing in [
        json!({"hook":"pre_user","ops":["prepend"],"on_unavailable":"pass","budget_ms":9}),
        json!({"hook":"post_tool","ops":["replace"],"tools":["bash"],"on_unavailable":"pass","budget_ms":5}),
        json!({"hook":"post_assistant","ops":[],"on_unavailable":"pass","budget_ms":5}),
    ] {
        assert!(keep(nothing.clone()).is_empty(), "{nothing}");
    }
}

#[test]
fn parts_of_one_subscription_never_share_a_tool() {
    let yes = list(json!([
        {"hook":"post_tool","ops":["append"],"tools":["bash","read"]},
        {"hook":"post_tool","ops":["append","replace"],"tools":["bash"]},
    ]));
    let subscription = json!({"hook":"post_tool","ops":["append","replace"],"on_unavailable":"refuse","budget_ms":5});
    let kept = yes.keep(&yes, &subscription);
    let parts: Vec<_> = kept
        .iter()
        .map(|part| (part["ops"].clone(), part["tools"].clone()))
        .collect();
    assert_eq!(
        parts,
        [
            (json!(["append", "replace"]), json!(["bash"])),
            (json!(["append"]), json!(["read"])),
        ]
    );
}

#[test]
fn a_declaration_beyond_the_manifest_is_noticed() {
    let manifest = list(json!([{"hook":"pre_user","ops":["append"]}]));
    let declared = |ops: &[&str]| {
        vec![json!({"hook":"pre_user","ops":ops,"on_unavailable":"pass","budget_ms":1})]
    };
    assert!(!manifest.is_exceeded_by(&declared(&["append"])));
    assert!(manifest.is_exceeded_by(&declared(&["append", "replace"])));
}
