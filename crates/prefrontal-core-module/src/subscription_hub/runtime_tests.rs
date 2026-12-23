use super::tests::runtime;
use crate::subscription_hub::{
    subscription_frame_context, SubscriptionEligibility, SubscriptionFrameContext,
};

#[test]
fn transient_task_read_error_does_not_stop_a_live_subscription() {
    use prefrontal_core::manager::candidacy::SessionCandidacy;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core::manager::{WorkerSubstrate, BROCA_SUBSTRATE_OWNER};

    let runtime = runtime();
    let task_id = "bg_subscription_context_read_error";
    let session_id = "ses_subscription_context_read_error";
    let task = runtime
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                substrate: Some(WorkerSubstrate::Broca.as_db_str().into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    runtime
        .store
        .set_task_session(task_id, session_id, task.row_version, 2)
        .unwrap();
    runtime.work.candidacy.lock().unwrap().insert(
        session_id.into(),
        SessionCandidacy::new(1, BROCA_SUBSTRATE_OWNER.into(), None),
    );
    assert!(matches!(
        runtime.work.task_lifecycle_subscription_context(session_id),
        SubscriptionEligibility::Ready(_)
    ));

    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    connection
        .execute(
            "UPDATE manager_task SET task_state=X'00' WHERE background_task_id=?1",
            rusqlite::params![task_id],
        )
        .unwrap();
    assert!(runtime.store.get_task_by_session(session_id).is_err());
    assert!(runtime
        .store
        .task_run_projection_by_session(session_id)
        .is_err());
    let transient = runtime.work.task_lifecycle_subscription_context(session_id);
    connection
        .execute(
            "UPDATE manager_task SET task_state='running' WHERE background_task_id=?1",
            rusqlite::params![task_id],
        )
        .unwrap();
    assert!(runtime
        .store
        .get_task_by_session(session_id)
        .unwrap()
        .is_some());

    let control =
        br#"{"kind":"control","cursor":{"wal_seq":7,"sub_index":2},"unit":{"type":"run_started"}}"#;
    let decision = subscription_frame_context(control, || match transient {
        SubscriptionEligibility::Ready(context) => {
            SubscriptionEligibility::Ready(context.abort_initiated)
        }
        SubscriptionEligibility::Ineligible => SubscriptionEligibility::Ineligible,
        SubscriptionEligibility::Unknown(error) => SubscriptionEligibility::Unknown(error),
    })
    .unwrap();
    assert!(
        matches!(decision, SubscriptionFrameContext::Unknown(_)),
        "a transient task read must retry the live subscription, not revoke it: {decision:?}"
    );
}

#[test]
fn authoritative_absence_still_stops_a_control_frame() {
    use prefrontal_core::manager::candidacy::SessionCandidacy;
    use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;

    let runtime = runtime();
    let session_id = "ses_subscription_context_absent";
    runtime.work.candidacy.lock().unwrap().insert(
        session_id.into(),
        SessionCandidacy::new(1, BROCA_SUBSTRATE_OWNER.into(), None),
    );
    let eligibility = runtime.work.task_lifecycle_subscription_context(session_id);
    assert_eq!(eligibility, SubscriptionEligibility::Ineligible);

    let control =
        br#"{"kind":"control","cursor":{"wal_seq":7,"sub_index":2},"unit":{"type":"run_started"}}"#;
    let decision = subscription_frame_context(control, || eligibility).unwrap();

    assert_eq!(decision, SubscriptionFrameContext::Stop);
}

/// A worker stream checks each control frame with the per-frame read, which leaves
/// out the launch-time routing the stream already holds. It must answer exactly as
/// the full subscription context would in every case.
#[test]
fn frame_eligibility_answers_as_the_subscription_context_does() {
    use prefrontal_core::manager::candidacy::SessionCandidacy;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    use prefrontal_core::manager::{WorkerSubstrate, BROCA_SUBSTRATE_OWNER};

    let runtime = runtime();
    let task_id = "bg_frame_eligibility";
    let session_id = "ses_frame_eligibility";
    let task = runtime
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                substrate: Some(WorkerSubstrate::Broca.as_db_str().into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    runtime
        .store
        .set_task_session(task_id, session_id, task.row_version, 2)
        .unwrap();
    let candidacy = || {
        runtime.work.candidacy.lock().unwrap().insert(
            session_id.into(),
            SessionCandidacy::new(1, BROCA_SUBSTRATE_OWNER.into(), None),
        );
    };
    candidacy();
    let connection = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    let set = |sql: &str| {
        connection.execute(sql, rusqlite::params![task_id]).unwrap();
    };
    let check = |label: &str| {
        let full = match runtime.work.task_lifecycle_subscription_context(session_id) {
            SubscriptionEligibility::Ready(context) => {
                SubscriptionEligibility::Ready(context.abort_initiated)
            }
            SubscriptionEligibility::Ineligible => SubscriptionEligibility::Ineligible,
            SubscriptionEligibility::Unknown(_) => SubscriptionEligibility::Unknown(String::new()),
        };
        let frame = match runtime.work.task_lifecycle_frame_eligibility(session_id) {
            SubscriptionEligibility::Unknown(_) => SubscriptionEligibility::Unknown(String::new()),
            other => other,
        };
        assert_eq!(frame, full, "{label}");
        frame
    };

    assert_eq!(check("running"), SubscriptionEligibility::Ready(false));
    set("UPDATE manager_task SET substrate_run_json='{\"abort_initiated\":true}' WHERE background_task_id=?1");
    assert_eq!(
        check("abort in the run document"),
        SubscriptionEligibility::Ready(true)
    );
    set("UPDATE manager_task SET task_state=X'00' WHERE background_task_id=?1");
    assert_eq!(
        check("unreadable task state"),
        SubscriptionEligibility::Unknown(String::new())
    );
    set("UPDATE manager_task SET task_state='completed' WHERE background_task_id=?1");
    assert_eq!(check("terminal"), SubscriptionEligibility::Ineligible);
    set("UPDATE manager_task SET task_state='running' WHERE background_task_id=?1");
    assert_eq!(check("running again"), SubscriptionEligibility::Ready(true));
    runtime.work.candidacy.lock().unwrap().remove(session_id);
    assert_eq!(check("no candidacy"), SubscriptionEligibility::Ineligible);
    candidacy();
    set("DELETE FROM manager_task WHERE background_task_id=?1");
    assert_eq!(check("no task row"), SubscriptionEligibility::Ineligible);
}
