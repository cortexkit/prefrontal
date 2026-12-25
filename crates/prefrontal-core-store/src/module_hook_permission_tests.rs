use serde_json::json;

use super::*;

const LESS: &str = r#"[{"hook":"pre_user","on_unavailable":"refuse","ops":["append"]}]"#;
const MORE: &str = r#"[{"hook":"pre_user","on_unavailable":"refuse","ops":["append","replace"]}]"#;
const GUARD: &str = "key-guard";

fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(label);
    let descriptor = crate::dev_descriptor(label, scratch.join("store.db").to_string_lossy());
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    (scratch, store)
}

fn row(store: &AlfonsoCoreStore) -> ModuleHookPermission {
    store.module_hook_permission(GUARD).unwrap().unwrap()
}

fn given(hooks: &str, at_ms: i64, card: Option<&str>) -> Option<HookAnswer> {
    Some(HookAnswer {
        hooks: hooks.into(),
        at_ms,
        card_id: card.map(str::to_owned),
    })
}

#[test]
fn an_answer_counts_once_and_only_for_the_open_card() {
    let (_scratch, store) = store("module-hook-answer");
    store.save_module_hook_card(GUARD, "el_1", LESS).unwrap();
    // The module's manifest changed, so another card took the first one's place.
    store.save_module_hook_card(GUARD, "el_2", MORE).unwrap();
    assert!(!store
        .answer_module_hook_card(GUARD, "el_1", true, 10)
        .unwrap());
    assert_eq!(row(&store).allowed, None);
    assert!(!store.close_module_hook_card(GUARD, "el_1").unwrap());

    assert!(store
        .answer_module_hook_card(GUARD, "el_2", true, 20)
        .unwrap());
    let answered = row(&store);
    assert_eq!(answered.allowed, given(MORE, 20, Some("el_2")));
    assert_eq!(answered.card, None);
    // The same answer, read again later.
    assert!(!store
        .answer_module_hook_card(GUARD, "el_2", true, 30)
        .unwrap());
    assert_eq!(row(&store), answered);
}

#[test]
fn a_yes_and_a_no_keep_their_own_time() {
    let (_scratch, store) = store("module-hook-times");
    store.save_module_hook_card(GUARD, "el_1", LESS).unwrap();
    store
        .answer_module_hook_card(GUARD, "el_1", true, 10)
        .unwrap();
    store.save_module_hook_card(GUARD, "el_2", MORE).unwrap();
    store
        .answer_module_hook_card(GUARD, "el_2", false, 20)
        .unwrap();
    let declined = row(&store);
    assert_eq!(declined.allowed, given(LESS, 10, Some("el_1")));
    assert_eq!(declined.declined, given(MORE, 20, Some("el_2")));

    assert!(store.remove_module_hook_no(GUARD).unwrap());
    assert!(!store.remove_module_hook_no(GUARD).unwrap());
    assert_eq!(row(&store).allowed, given(LESS, 10, Some("el_1")));
    assert_eq!(row(&store).declined, None);
}

#[test]
fn a_removed_yes_counts_as_a_no_for_its_list_and_the_present_manifest() {
    let (_scratch, store) = store("module-hook-removal");
    assert!(!store.remove_module_hook_yes(GUARD, Some(MORE), 5).unwrap());
    store.save_module_hook_card(GUARD, "el_1", LESS).unwrap();
    store
        .answer_module_hook_card(GUARD, "el_1", true, 10)
        .unwrap();
    assert!(store.remove_module_hook_yes(GUARD, Some(MORE), 30).unwrap());
    let removed = row(&store);
    assert_eq!(removed.allowed, None);
    assert_eq!(removed.declined, given(MORE, 30, None));
    assert_eq!(removed.removed_hooks.as_deref(), Some(LESS));
    assert!(!store.remove_module_hook_yes(GUARD, Some(MORE), 40).unwrap());

    // Taking that no away forgets the removal, too.
    assert!(store.remove_module_hook_no(GUARD).unwrap());
    assert_eq!(row(&store).removed_hooks, None);
}

#[test]
fn an_uninstalled_module_is_forgotten_after_thirty_days() {
    let (_scratch, store) = store("module-hook-gone");
    store.save_module_hook_card(GUARD, "el_1", LESS).unwrap();
    store
        .answer_module_hook_card(GUARD, "el_1", true, 10)
        .unwrap();
    let guard = [GUARD.to_owned()];
    store.note_installed_hook_modules(&[], 1_000).unwrap();
    store.note_installed_hook_modules(&[], 2_000).unwrap();
    assert_eq!(row(&store).gone_since_ms, Some(1_000));
    // Installed again in time: the yes still stands.
    store.note_installed_hook_modules(&guard, 3_000).unwrap();
    assert_eq!(row(&store).gone_since_ms, None);
    assert_eq!(row(&store).allowed, given(LESS, 10, Some("el_1")));

    store.note_installed_hook_modules(&[], 4_000).unwrap();
    let last_day = 4_000 + GONE_RETENTION_MS - 1;
    store.note_installed_hook_modules(&[], last_day).unwrap();
    assert!(store.module_hook_permission(GUARD).unwrap().is_some());
    store
        .note_installed_hook_modules(&[], last_day + 1)
        .unwrap();
    assert!(store.module_hook_permission(GUARD).unwrap().is_none());
}

#[test]
fn a_new_plan_does_not_end_the_hold_for_a_module() {
    let (_scratch, store) = store("module-hook-hold");
    store
        .register_inbox_test_head("head-a", "broca", "session-a")
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
                 project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
                 VALUES('head-a','broca','broca','session-a','/fixture','{}','{}','fixture',0,0,0)",
                [],
            )
        })
        .unwrap();
    let new_plan = |generation: i64| {
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE runner_head_binding SET refresh_generation=?1,plan_identity=?1 WHERE agent_id='head-a'",
                    [generation],
                )
            })
            .unwrap()
    };
    let held = || {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM runner_head_delivery_refusals WHERE agent_id='head-a' AND host_refused=1)",
                    [],
                    |row| row.get::<_, bool>(0),
                )
            })
            .unwrap()
    };
    let notice = UserNoticeContent {
        severity: "attention".into(),
        key: None,
        title: "needs a module".into(),
        body: None,
        attachments: None,
    };
    let open_notice = || {
        store
            .get_user_notice_by_key("system", "system", "head-delivery-refusals:head-a")
            .unwrap()
            .is_some_and(|notice| notice.resolved_at.is_none())
    };
    let detail = json!({"module": GUARD, "reason": "not_allowed"});
    assert!(store
        .hold_head_for_module("head-a", &detail, &notice, 10)
        .unwrap());
    assert!(!store
        .hold_head_for_module("head-a", &detail, &notice, 20)
        .unwrap());
    new_plan(2);
    assert!(
        held() && open_notice(),
        "a plan without the module changes nothing"
    );
    assert_eq!(
        store.catalog_hire_start_status("head-a").unwrap(),
        Some(crate::hire_request::CatalogHireStartStatus::WaitsForModule(
            detail.clone()
        ))
    );
    assert_eq!(store.head_module_hold("head-a").unwrap(), Some(detail));

    assert!(store.release_head_module_hold("head-a", 30).unwrap());
    assert!(!held() && !open_notice());
    assert_eq!(store.catalog_hire_start_status("head-a").unwrap(), None);
    assert!(!store.release_head_module_hold("head-a", 40).unwrap());
}

#[test]
fn a_module_that_goes_brings_one_notice_each_time() {
    let (_scratch, store) = store("module-hook-notice");
    let notice = UserNoticeContent {
        severity: "attention".into(),
        key: None,
        title: "stopped".into(),
        body: None,
        attachments: None,
    };
    let row = || {
        store
            .get_user_notice_by_key("system", "system", "module-stopped:key-guard")
            .unwrap()
            .map(|row| (row.resolved_at, row.update_count))
    };
    store.note_module_gone(GUARD, None, 5).unwrap();
    assert_eq!(row(), None);
    store
        .note_module_gone(GUARD, Some(&|| notice.clone()), 10)
        .unwrap();
    let first = row().unwrap();
    assert_eq!(first.0, None);
    store
        .note_module_gone(GUARD, Some(&|| notice.clone()), 20)
        .unwrap();
    assert_eq!(row(), Some(first));
    store.note_module_gone(GUARD, None, 30).unwrap();
    assert_eq!(row().unwrap().0, Some(30));
    store
        .note_module_gone(GUARD, Some(&|| notice.clone()), 40)
        .unwrap();
    assert_eq!(row(), Some((None, first.1 + 1)));
}
