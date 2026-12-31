use super::*;

use crate::ScratchDir;

pub(super) fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("quick-sessions-store");
    let store = crate::open_migrated_for_tests(&descriptor(&scratch)).unwrap();
    (scratch, store)
}

fn descriptor(scratch: &ScratchDir) -> cortexkit_store_types::StorageDescriptor {
    crate::dev_descriptor(
        "prefrontal",
        scratch.path().join("core.db").display().to_string(),
    )
}

pub(super) fn session(id: &str, name: &str, now: i64) -> StoredSession {
    StoredSession {
        id: id.into(),
        project_id: Some("prj_fixture".into()),
        folder: "/Projects/Fixture".into(),
        own_folder: false,
        persona: "@cortexkit/persona-session-code-web".into(),
        persona_version: "1.0.0".into(),
        persona_incarnation: "41".repeat(16),
        persona_revision_json: r#"{"catalog_pin":{"head":"fixture"}}"#.into(),
        persona_templates_json: "{}".into(),
        title: None,
        person_title: None,
        model_provider: "provider".into(),
        model_id: "model".into(),
        model_variant: None,
        model_service_tier: None,
        runner: "broca".into(),
        harness: "broca".into(),
        session: name.into(),
        scope: format!("quick-session:{id}"),
        scope_epoch: 1,
        restore_folder: None,
        created_at_ms: now,
        open_request_key: id.into(),
        context_provider: Some("fixture-context".into()),
        last_activity_at_ms: None,
        last_turn_failed: None,
    }
}

#[test]
fn refuses_to_mint_a_deleted_runner_name_again() {
    let (_scratch, store) = fixture();
    let row = session("qs_one", "runner-name", 1);
    assert!(store.reserve_quick_session(&row, &row.session).unwrap());
    store
        .finish_quick_session_open("open-1", &row, "{}", 1)
        .unwrap();
    store
        .begin_quick_session_delete("delete-1", &row.id)
        .unwrap();
    store
        .mark_quick_session_runner_released("delete-1", &row.id, "{}")
        .unwrap();
    store.mark_quick_session_context_done(&row.id).unwrap();
    store.retire_quick_session_scope(&row.id).unwrap();
    store.finish_quick_session_delete(&row.id).unwrap();
    assert_eq!(store.quick_session(&row.id).unwrap(), None);
    assert!(!store
        .reserve_quick_session(&session("qs_two", "runner-name", 2), "other-ref")
        .unwrap());
    assert!(!store
        .reserve_quick_session(&session("qs_one", "different-name", 3), "other-ref")
        .unwrap());
}

#[test]
fn list_excludes_unopened_rows_and_pages_in_creation_order() {
    let (_scratch, store) = fixture();
    for (id, time, open) in [
        ("qs_a", 30, true),
        ("qs_z", 30, true),
        ("qs_c", 20, true),
        ("qs_d", 40, false),
    ] {
        let row = session(id, id, time);
        store.reserve_quick_session(&row, &row.session).unwrap();
        if open {
            store
                .finish_quick_session_open(id, &row, "{}", time)
                .unwrap();
        }
    }
    let first = store.list_quick_sessions(None, None, 2).unwrap();
    assert_eq!(
        first.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        ["qs_z", "qs_a"]
    );
    let second = store
        .list_quick_sessions(Some("prj_fixture"), Some((30, "qs_a")), 2)
        .unwrap();
    assert_eq!(
        second.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
        ["qs_c"]
    );
    assert!(store
        .list_quick_sessions(Some("prj_other"), None, 2)
        .unwrap()
        .is_empty());
}

#[test]
fn unfinished_delete_keeps_its_runner_release_checkpoint_after_restart() {
    let (scratch, store) = fixture();
    let row = session("qs_one", "runner-name", 1);
    store.reserve_quick_session(&row, &row.session).unwrap();
    store
        .finish_quick_session_open("open-1", &row, "{}", 1)
        .unwrap();
    store
        .begin_quick_session_delete("delete-1", &row.id)
        .unwrap();
    assert!(store.listed_quick_session(&row.id).unwrap().is_some());
    store
        .mark_quick_session_runner_released("delete-1", &row.id, "{}")
        .unwrap();
    drop(store);
    let reopened = AlfonsoCoreStore::open(&descriptor(&scratch)).unwrap();
    let pending = reopened.pending_quick_session_deletes().unwrap();
    assert_eq!(
        pending,
        [("delete-1".into(), row.id.clone(), DeleteStep::EraseContext)]
    );
    assert!(reopened
        .list_quick_sessions(None, None, 2)
        .unwrap()
        .is_empty());
    assert_eq!(reopened.listed_quick_session(&row.id).unwrap(), None);
    assert_eq!(reopened.quick_session(&row.id).unwrap(), Some(row));
}

#[test]
fn a_quick_session_keeps_its_clipped_failure_across_reopen_and_delete() {
    let (scratch, store) = fixture();
    let mut row = session("qs_one", "runner-name", 1);
    store.reserve_quick_session(&row, &row.session).unwrap();
    store
        .finish_quick_session_open("open-1", &row, "{}", 1)
        .unwrap();
    let message = format!(" {} ", "字".repeat(301));
    store
        .record_quick_session_turn_end(&row.id, "r1", Some(("fixture_error", &message)), 2)
        .unwrap();
    row.last_turn_failed = Some(FleetLastTurnFailure {
        at_ms: 2,
        code: "fixture_error".into(),
        message: format!("{}…", "字".repeat(299)),
        in_a_row: 1,
    });
    drop(store);

    let reopened = AlfonsoCoreStore::open(&descriptor(&scratch)).unwrap();
    assert_eq!(reopened.quick_session(&row.id).unwrap(), Some(row.clone()));
    assert_eq!(
        reopened
            .record_quick_session_turn_end(&row.id, "r1", Some(("fixture_error", &message)), 3)
            .unwrap(),
        None
    );
    reopened
        .begin_quick_session_delete("delete-1", &row.id)
        .unwrap();
    assert_eq!(
        reopened
            .record_quick_session_turn_end(&row.id, "r2", None, 4)
            .unwrap(),
        None
    );
    assert_eq!(reopened.quick_session(&row.id).unwrap(), Some(row));
}

#[test]
fn a_forgotten_change_keeps_the_description_of_a_plan_that_the_runner_had_before() {
    use crate::session_description::PlanDescription;
    let (_scratch, store) = fixture();
    let row = session("qs_one", "runner-name", 1);
    assert!(store.reserve_quick_session(&row, &row.session).unwrap());
    store
        .finish_quick_session_open("open-1", &row, "{}", 1)
        .unwrap();
    let plan = |digit: &str| digit.repeat(64);
    let send = |digit: &str, now| {
        let description = PlanDescription {
            plan_id: plan(digit),
            agent_id: None,
            project_id: None,
            role_contract: None,
            role_package: None,
            role_package_version: None,
            read_only: true,
            step_transforms: serde_json::json!([]),
        };
        store
            .record_session_description(&row.scope, 1, &description, now)
            .unwrap();
        let open = store.open_quick_session_changes(Some(&row.id)).unwrap();
        assert_eq!(open.len(), 1);
        assert_eq!((&open[0].plan_id, open[0].generation), (&plan(digit), now));
    };
    let take = |digit: &str, now| {
        store
            .finish_quick_session_change(&row, false, Some(&plan(digit)), now)
            .unwrap()
    };
    send("1", 10);
    assert_eq!(take("1", 10), None);
    send("2", 20);
    take("2", 21);

    for (digit, known) in [("1", true), ("3", false)] {
        send(digit, 30);
        store
            .forget_quick_session_change(&row.scope, &plan(digit), 31)
            .unwrap();
        assert!(store.open_quick_session_changes(None).unwrap().is_empty());
        let kept = store.session_description(&row.scope, &plan(digit)).unwrap();
        assert_eq!(kept.is_some(), known);
    }
    let applied = store.applied_session_description(&row.scope).unwrap();
    assert_eq!(applied.unwrap().plan_id, plan("2"));
}

#[test]
fn a_sessions_task_has_only_characters_that_its_reader_takes() {
    for (persona, task) in [
        ("@cortexkit/persona-session-chat", "persona-session-chat"),
        ("@acme/persona-notes", "acme.persona-notes"),
        ("local:persona-quick-helper", "local.persona-quick-helper"),
        (
            concat!("local:persona-quick-helper", "@sha256:0a1b"),
            "local.persona-quick-helper",
        ),
    ] {
        assert_eq!(session_task(persona), format!("prefrontal.session.{task}"));
    }
}
