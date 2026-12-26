use prefrontal_core_store::module_hook_permission::{HookAnswer, OpenHookCard};
use serde_json::json;

use super::*;

const GUARD: &str = "key-guard";

fn masks() -> Value {
    json!([{"hook":"pre_user","ops":["replace"]}])
}

fn reads() -> Value {
    json!([{"hook":"pre_user","ops":[],"on_unavailable":"pass"}])
}

/// The service's entry of a running module that it started itself.
fn entry(hooks: Value) -> Value {
    json!({"module_id":GUARD,"state":"running","configured_enabled":true,"nonce_verified":true,
        "capabilities":{"provides":[STEP_TRANSFORM_PROVIDES]},"hooks":hooks})
}

fn list(complete: Option<bool>, modules: &[Value]) -> RawCatalog {
    RawCatalog {
        modules: modules.to_vec(),
        complete,
    }
}

fn saved(hooks: Value) -> Option<HookAnswer> {
    Some(HookAnswer {
        hooks: hooks.to_string(),
        at_ms: 7,
        card_id: None,
    })
}

fn allowed(hooks: Value) -> ModuleHookPermission {
    ModuleHookPermission {
        module_id: GUARD.into(),
        allowed: saved(hooks),
        ..Default::default()
    }
}

fn with(row: Option<ModuleHookPermission>, entry: Value) -> HookPolicy {
    HookPolicy::new(row.into_iter().collect(), &list(Some(true), &[entry]))
}

/// Why the module is out of every plan, or `None` when it's allowed.
fn out(policy: &HookPolicy) -> Option<UnservedReason> {
    match policy.verdict(GUARD) {
        Verdict::Own => panic!("a stranger's module isn't our own"),
        Verdict::Allowed { .. } => None,
        Verdict::Out(reason) => Some(reason),
    }
}

fn waits(policy: &HookPolicy) -> bool {
    policy.waited_for().eq([GUARD])
}

#[test]
fn nobody_but_our_own_is_allowed_without_an_answer() {
    let unasked = with(None, entry(masks()));
    for policy in [HookPolicy::default(), unasked.clone()] {
        assert_eq!(out(&policy), Some(UnservedReason::WaitingForPermission));
        assert!(!waits(&policy));
        // It isn't listed as running, so nobody else has its name.
        assert!(matches!(policy.verdict("magic-context"), Verdict::Own));
    }
    let (module, state) = unasked.foreign().next().unwrap();
    assert_eq!(module, GUARD);
    assert_eq!(state.wanted(), HookList::read(&masks()).ok().as_ref());

    let mut marked = entry(masks());
    marked["first_party"] = json!(true);
    let marked = with(None, marked);
    assert!(matches!(marked.verdict(GUARD), Verdict::Own));
    assert_eq!(marked.foreign().count(), 0, "our own never gets a card");
}

/// The service's entry of the module that keeps the chats' memory.
fn memory(state: &str, marked: bool) -> Value {
    let mut entry = entry(masks());
    entry["module_id"] = json!("magic-context");
    entry["state"] = json!(state);
    if !marked {
        entry.as_object_mut().unwrap().remove("nonce_verified");
    }
    entry
}

#[tokio::test(start_paused = true)]
async fn our_own_module_needs_the_service_s_mark_once_it_runs() {
    let own = |policy: &HookPolicy| matches!(policy.verdict("magic-context"), Verdict::Own);
    assert!(own(&with(None, memory("starting", false))));
    assert!(own(&with(None, memory("running", true))));
    // Settings written by hand may not reserve its name. The service still says
    // which of its own starts the program is.
    let mut unreserved = memory("running", false);
    unreserved["spawn"] = json!(3);
    assert!(own(&with(None, unreserved)));

    let waiting = with(None, memory("running", false));
    assert!(matches!(
        waiting.verdict("magic-context"),
        Verdict::Out(UnservedReason::NotAnswering)
    ));
    assert_eq!(waiting.foreign().count(), 0);
    tokio::time::advance(MARK_LIMIT).await;
    let stranger = with(None, memory("running", false));
    assert!(matches!(
        stranger.verdict("magic-context"),
        Verdict::Out(UnservedReason::WaitingForPermission)
    ));
    let (_, state) = stranger.foreign().next().unwrap();
    assert_eq!(state.wanted(), None, "nobody is asked about it");

    // The mark ends the count, so the next start may take its time again.
    assert!(own(&with(None, memory("running", true))));
    let restarted = with(None, memory("running", false));
    assert_eq!(restarted.foreign().count(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_composition_waits_for_the_mark_of_our_own_module() {
    let scratch = prefrontal_core_store::ScratchDir::new("own-module-mark");
    let database = scratch.join("store.db");
    let descriptor = prefrontal_core_store::dev_descriptor("mark", database.to_string_lossy());
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let connection = scratch.join("subc.json");
    let unmarked = [memory("running", false)];
    list_for_tests(&connection, list(Some(true), &unmarked));
    let read = read(&store, &connection, &unmarked);
    let marks = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        list_for_tests(&connection, list(Some(true), &[memory("running", true)]));
    };
    let (policy, ()) = tokio::join!(read, marks);
    let policy = policy.unwrap();
    assert!(matches!(policy.verdict("magic-context"), Verdict::Own));
}

#[test]
fn a_no_and_a_removal_say_not_allowed() {
    let mut row = ModuleHookPermission {
        module_id: GUARD.into(),
        declined: saved(masks()),
        ..Default::default()
    };
    let policy = with(Some(row.clone()), entry(masks()));
    assert_eq!(out(&policy), Some(UnservedReason::NotAllowed));
    let (_, state) = policy.foreign().next().unwrap();
    assert!(state.is_declined(&HookList::read(&masks()).unwrap()));
    assert!(!state.is_declined(&HookList::read(&reads()).unwrap()));

    // A new version asks for something else, and its card is open.
    row.card = Some(OpenHookCard {
        card_id: "el_2".into(),
        hooks: reads().to_string(),
    });
    let policy = with(Some(row), entry(reads()));
    assert_eq!(out(&policy), Some(UnservedReason::WaitingForPermission));
    assert_eq!(policy.card(GUARD), Some("el_2"));
}

#[test]
fn the_yes_counts_only_for_a_program_that_the_service_started() {
    assert_eq!(out(&with(Some(allowed(masks())), entry(masks()))), None);
    for mark in [json!(false), Value::Null, json!("yes")] {
        let mut by_hand = entry(masks());
        by_hand["nonce_verified"] = mark;
        let policy = with(Some(allowed(masks())), by_hand);
        assert_eq!(out(&policy), Some(UnservedReason::NotAllowed));
        assert!(!waits(&policy));
        let (_, state) = policy.foreign().next().unwrap();
        assert_eq!(state.wanted(), None, "no card for it either");
    }
}

#[test]
fn a_module_that_does_not_say_what_it_does_is_in_no_plan() {
    let mut silent = entry(masks());
    silent.as_object_mut().unwrap().remove("hooks");
    for (entry, wants) in [(silent, Wants::Nothing), (entry(json!([])), Wants::Nothing)] {
        let policy = with(Some(allowed(masks())), entry);
        assert_eq!(out(&policy), Some(UnservedReason::NothingDeclared));
        assert!(!waits(&policy));
        let (_, state) = policy.foreign().next().unwrap();
        assert_eq!(state.wants, wants);
        assert_eq!(state.wanted(), None);
        assert!(state.allowed().is_some(), "the yes stays");
    }
}

#[test]
fn a_null_catalog_hooks_member_is_unreadable_not_absent() {
    let policy = with(Some(allowed(masks())), entry(Value::Null));
    assert!(policy.is_unreadable(GUARD));
    assert_eq!(out(&policy), Some(UnservedReason::AnswerUnusable));
    assert!(waits(&policy));
}

/// Lists that the service or Prefrontal can't read, with the reason.
fn unreadable() -> [(Value, &'static str); 2] {
    [
        (
            json!({"malformed":"hooks[0].hook is unknown"}),
            "hooks[0].hook is unknown",
        ),
        (
            json!([{"hook":"pre_turn","ops":[]}]),
            "hook has the unknown word \"pre_turn\"",
        ),
    ]
}

#[test]
fn a_list_that_cannot_be_read_counts_as_an_answer_that_cannot_be_used() {
    for (hooks, reason) in unreadable() {
        // Whether chats wait comes from what the person allowed.
        for (yes, expected) in [(masks(), true), (reads(), false)] {
            for state in ["running", "restarting", "failed"] {
                let mut entry = entry(hooks.clone());
                entry["state"] = json!(state);
                let policy = with(Some(allowed(yes.clone())), entry);
                assert_eq!(out(&policy), Some(UnservedReason::AnswerUnusable));
                assert!(policy.is_unreadable(GUARD));
                assert_eq!(waits(&policy), expected, "{state}: {yes}");
                let (_, module) = policy.foreign().next().unwrap();
                assert_eq!(module.wants, Wants::Unreadable(reason.into()));
                assert_eq!(module.wanted(), None, "there is nothing to ask about");
                assert!(module.allowed().is_some(), "the yes stays");
            }
        }
    }
}

#[test]
fn nothing_waits_for_an_unreadable_list_of_a_module_that_is_not_there() {
    for (hooks, _) in unreadable() {
        let unasked = with(None, entry(hooks.clone()));
        assert_eq!(out(&unasked), Some(UnservedReason::NothingDeclared));
        assert!(!waits(&unasked));

        let mut stopped = entry(hooks.clone());
        stopped["state"] = json!("disabled");
        let stopped = with(Some(allowed(masks())), stopped);
        assert_eq!(out(&stopped), Some(UnservedReason::NotInstalled));
        assert!(!waits(&stopped));

        // The yes doesn't count for a program that somebody else started.
        let mut by_hand = entry(hooks);
        by_hand["nonce_verified"] = json!(false);
        let by_hand = with(Some(allowed(masks())), by_hand);
        assert_eq!(out(&by_hand), Some(UnservedReason::NotAllowed));
        assert!(!waits(&by_hand));
    }
}

/// Some sessions, such as a review's, have hooks only from allowed modules. They
/// skip the whole step when no such module concerns them, and must not skip it
/// for one that they have to wait for.
#[tokio::test]
async fn an_unreadable_list_reaches_sessions_that_have_only_allowed_modules() {
    for (name, yes, concerns) in [("waits", masks(), true), ("passes", reads(), false)] {
        let scratch = prefrontal_core_store::ScratchDir::new(&format!("unreadable-list-{name}"));
        let database = scratch.join("store.db");
        let descriptor = prefrontal_core_store::dev_descriptor(name, database.to_string_lossy());
        let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
        let yes = HookList::read(&yes).unwrap().to_value().to_string();
        store.save_module_hook_card(GUARD, "el_1", &yes).unwrap();
        store
            .answer_module_hook_card(GUARD, "el_1", true, 7)
            .unwrap();
        let connection = scratch.join("subc.json");
        let [(hooks, _), _] = unreadable();
        list_for_tests(&connection, list(Some(true), &[entry(hooks)]));
        let read = read_allowed(&store, &connection).await.unwrap();
        assert_eq!(read.is_some_and(|read| waits(&read.policy)), concerns);
    }
}

#[test]
fn chats_wait_for_a_crashed_module_but_not_for_one_that_was_turned_off() {
    let state = |state: &str, enabled: bool| {
        let mut entry = entry(masks());
        entry["state"] = json!(state);
        entry["configured_enabled"] = json!(enabled);
        // A module that doesn't run has no such mark.
        entry.as_object_mut().unwrap().remove("nonce_verified");
        entry
    };
    for (entry, expected) in [
        (state("failed", true), true),
        (state("stopped", true), true),
        (state("starting", true), true),
        (state("restarting", true), true),
        (state("disabled", true), false),
        (state("disabled", false), false),
        (state("stopped", false), false),
    ] {
        let policy = with(Some(allowed(masks())), entry.clone());
        assert_eq!(waits(&policy), expected, "{entry}");
    }
    for (complete, expected) in [(Some(true), false), (Some(false), true), (None, false)] {
        let policy = HookPolicy::new(vec![allowed(masks())], &list(complete, &[]));
        assert_eq!(waits(&policy), expected, "{complete:?}");
        let gone = out(&policy) == Some(UnservedReason::NotInstalled);
        assert_eq!(gone, !expected);
    }
    // Nothing waits for a module that chats can go without.
    let mut crashed = state("failed", true);
    crashed["hooks"] = reads();
    assert!(!waits(&with(Some(allowed(reads())), crashed)));
}

#[test]
fn a_restarting_module_keeps_the_service_s_mark() {
    let mut last = BTreeSet::new();
    let mut running = list(Some(true), &[entry(masks())]);
    remember_started(&mut last, &mut running);
    let restarting = |last: &mut BTreeSet<String>| {
        let mut entry = entry(masks());
        entry["state"] = json!("restarting");
        entry.as_object_mut().unwrap().remove("nonce_verified");
        let mut catalog = list(Some(true), &[entry]);
        remember_started(last, &mut catalog);
        HookPolicy::new(vec![allowed(masks())], &catalog)
    };
    let may_ask = |policy: &HookPolicy| match policy.verdict(GUARD) {
        Verdict::Allowed { may_ask, .. } => may_ask,
        _ => panic!("the yes stands"),
    };
    assert!(may_ask(&restarting(&mut last)));
    // Then a program that somebody else started takes the id.
    let mut by_hand = entry(masks());
    by_hand["nonce_verified"] = json!(false);
    remember_started(&mut last, &mut list(Some(true), &[by_hand]));
    assert!(!may_ask(&restarting(&mut last)));
}

#[test]
fn a_persona_s_need_is_missing_only_for_the_person_s_answer() {
    let tag = "key-guard:mask_keys/v1";
    let mut offering = entry(masks());
    offering["capabilities"]["provides"] = json!([STEP_TRANSFORM_PROVIDES, "mask-keys/v1"]);
    let removed = ModuleHookPermission {
        module_id: GUARD.into(),
        declined: saved(masks()),
        ..Default::default()
    };
    let modules = [offering.clone()];
    let policy = with(Some(removed.clone()), offering.clone());
    let missing = policy.missing_permission(&modules, tag).unwrap();
    assert_eq!(missing.reason, Some(UnservedReason::NotAllowed));
    assert_eq!(
        missing.message(),
        "This Fonso needs key-guard, and you haven't allowed it in your chats. You can change that on the Permissions page."
    );
    assert!(policy
        .missing_permission(&modules, "other:mask_keys/v1")
        .is_none());
    assert!(policy
        .missing_permission(&modules, "key-guard:else/v1")
        .is_none());

    let mut asked = ModuleHookPermission::default();
    asked.module_id = GUARD.into();
    asked.card = Some(OpenHookCard {
        card_id: "el_1".into(),
        hooks: masks().to_string(),
    });
    let policy = with(Some(asked), offering.clone());
    let missing = policy.missing_permission(&modules, tag).unwrap();
    assert_eq!(
        missing.message(),
        "This Fonso needs key-guard in its chat. Allow it on the card in Approvals."
    );
    assert_eq!(
        missing.detail(),
        json!({"capability":tag,"module":GUARD,"reason":"waiting_for_permission","card_id":"el_1"})
    );

    let policy = with(Some(allowed(masks())), offering);
    assert!(policy.missing_permission(&modules, tag).is_none());
}

#[test]
fn only_a_change_of_what_plans_hold_changes_the_effect() {
    let none = BTreeMap::new();
    let less = json!([{"hook":"pre_user","ops":["append"]}]);
    let before = with(Some(allowed(less.clone())), entry(less.clone())).effect(&none);
    let mut row = allowed(less.clone());
    row.card = Some(OpenHookCard {
        card_id: "el_1".into(),
        hooks: "[]".into(),
    });
    assert_eq!(with(Some(row), entry(less.clone())).effect(&before), before);
    assert_ne!(with(None, entry(less.clone())).effect(&before), before);
    let more = json!([{"hook":"pre_user","ops":["append","replace"]}]);
    let wider = with(Some(allowed(more)), entry(less));
    assert_ne!(wider.effect(&before), before);
}

#[test]
fn a_crash_changes_no_plan_and_a_module_that_comes_back_does() {
    let in_state = |state: &str| {
        let mut entry = entry(masks());
        entry["state"] = json!(state);
        with(Some(allowed(masks())), entry)
    };
    let running = in_state("running").effect(&BTreeMap::new());
    let mut effect = running.clone();
    for state in ["restarting", "starting", "failed", "stopped", "running"] {
        effect = in_state(state).effect(&effect);
        assert_eq!(effect, running, "{state}");
    }
    let off = in_state("disabled").effect(&effect);
    assert_ne!(off, running);
    // While it starts it can't be asked yet, so the plans wait for it to run.
    assert_eq!(in_state("starting").effect(&off), off);
    assert_eq!(in_state("running").effect(&off), running);
    let uninstalled = HookPolicy::new(vec![allowed(masks())], &list(Some(true), &[]));
    let gone = uninstalled.effect(&running);
    assert_ne!(gone, running);
    assert_eq!(in_state("running").effect(&gone), running);
}
