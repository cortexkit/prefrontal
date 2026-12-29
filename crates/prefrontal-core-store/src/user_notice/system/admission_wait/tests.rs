use super::*;
use crate::{
    entorhinal_residence::EntorhinalResidence,
    replaced_computer::{Replacement, ReplacementState},
    ScratchDir,
};

const KEPT_AT: i64 = 100;

fn residence(store: &AlfonsoCoreStore, id: &str, status: &str, at: i64) {
    assert!(store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: id.into(),
            status: status.into(),
            epoch: 1,
            observed_at_ms: at,
            holder: None,
            holder_name: None,
            holder_box: None,
        })
        .unwrap());
}

fn notice(store: &AlfonsoCoreStore) -> Option<UserNotice> {
    store
        .get_user_notice_by_key("system", "system", "fonso-admission-wait:residence_pending")
        .unwrap()
}

#[test]
fn admission_wait_notice_groups_names_survives_restart_and_resolves() {
    let dir = ScratchDir::new("admission-wait-notice");
    let descriptor =
        crate::dev_descriptor("admission-wait-notice", dir.join("db").to_string_lossy());
    let open = || crate::open_migrated_for_tests(&descriptor).unwrap();
    let store = open();
    for (id, session) in [("Fern", "ses_fern"), ("Ash", "ses_ash")] {
        store
            .register_inbox_test_head(id, "broca", session)
            .unwrap();
    }
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET name=agent_id WHERE agent_id IN ('Fern','Ash')",
                [],
            )
        })
        .unwrap();
    store
        .observe_computer_replacement(
            Replacement {
                id: "10".repeat(16),
                by: Some("Studio".into()),
                at_ms: 20,
                state: ReplacementState::Kept,
            },
            KEPT_AT,
        )
        .unwrap();
    store
        .scan_fonso_admission_wait_notices(KEPT_AT + DELAY_MS - 1)
        .unwrap();
    assert!(notice(&store).is_none());
    drop(store);

    let store = open();
    let due = KEPT_AT + DELAY_MS;
    store.scan_fonso_admission_wait_notices(due).unwrap();
    let first = notice(&store).expect("notice at ten minutes despite the restart");
    assert!(
        first.title.contains("Fern") && first.title.contains("Ash"),
        "{}",
        first.title
    );
    assert!(first.resolved_at.is_none());
    drop(store);

    let store = open();
    store.scan_fonso_admission_wait_notices(due + 1).unwrap();
    let same = notice(&store).unwrap();
    assert_eq!((same.id, same.update_count), (first.id, first.update_count));
    let count = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM user_notice WHERE key LIKE 'fonso-admission-wait:%'",
                [],
                |r| r.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(count, 1);

    residence(&store, "Fern", "held_here", due + 2);
    store.scan_fonso_admission_wait_notices(due + 2).unwrap();
    let ash = notice(&store).unwrap();
    assert!(ash.resolved_at.is_none());
    assert!(
        ash.title.contains("Ash") && !ash.title.contains("Fern"),
        "{}",
        ash.title
    );
    assert_eq!(ash.update_count, first.update_count);

    residence(&store, "Ash", "held_here", due + 3);
    store.scan_fonso_admission_wait_notices(due + 3).unwrap();
    assert_eq!(notice(&store).unwrap().resolved_at, Some(due + 3));

    // A later observed wait isn't ten minutes old just because the marker is.
    residence(&store, "Fern", "unclaimed", due + 4);
    store.scan_fonso_admission_wait_notices(due + 4).unwrap();
    store
        .scan_fonso_admission_wait_notices(due + 4 + DELAY_MS - 1)
        .unwrap();
    assert_eq!(notice(&store).unwrap().resolved_at, Some(due + 3));
    store
        .scan_fonso_admission_wait_notices(due + 4 + DELAY_MS)
        .unwrap();
    let again = notice(&store).unwrap();
    assert!(again.resolved_at.is_none());
    assert_eq!(again.update_count, first.update_count + 1);
}

#[test]
fn admission_wait_does_not_repeat_the_restored_chat_missing_notice() {
    use crate::{hire_request::AppStartStatus, restored::RestoreAbortAnswer};

    let dir = ScratchDir::new("restored-chat-notice");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "restored-chat-notice",
        dir.join("db").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head("head", "broca", "ses_head")
        .unwrap();
    store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO module_config (key,value_json,updated_at) VALUES ('restored',?1,10)",
        [serde_json::json!({"run":"restore-a","old_name":"Studio","old_machine_id":"old",
            "copied_at_ms":2,"restored_at_ms":10,"this_computer":true,"done":[],"fonsos":["head"]}).to_string()],
    )).unwrap();
    residence(&store, "head", "held_here", 20);
    let route = store.restored_chat_agent("head").unwrap().unwrap().current;
    assert!(store
        .record_restored_chat_answer(
            "restore-a",
            "head",
            route.as_ref(),
            RestoreAbortAnswer::SessionUnknown,
            30,
        )
        .unwrap());

    assert_eq!(
        store.fonso_wait("head").unwrap(),
        Some(FonsoWait::ChatMissing)
    );
    assert_eq!(
        store.app_start_status("head").unwrap(),
        Some(AppStartStatus::Admission(FonsoWait::ChatMissing))
    );
    let existing = store
        .get_user_notice_by_key("system", "system", "chat-missing:restore-a:head")
        .unwrap();
    assert!(existing.is_some());
    store
        .scan_fonso_admission_wait_notices(30 + DELAY_MS)
        .unwrap();
    assert!(store
        .get_user_notice_by_key(
            "system",
            "system",
            "fonso-admission-wait:restored_chat_missing"
        )
        .unwrap()
        .is_none());
}
