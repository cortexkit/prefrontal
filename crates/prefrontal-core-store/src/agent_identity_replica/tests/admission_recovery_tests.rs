use super::*;
use crate::{
    entorhinal_residence::EntorhinalResidence,
    fonso_admission::FonsoWait,
    hire_request::AppStartStatus,
    replaced_computer::{Replacement, ReplacementState},
};

const ID: &str = "agent_00000001";

fn live_fonso() -> IdentityAgent {
    let mut row = agent(ID, "Fern");
    row.role = AgentRole::Head;
    row.project_id = Some("project-fern".into());
    row
}

fn kept_with_residence(store: &AlfonsoCoreStore) {
    store
        .observe_computer_replacement(
            Replacement {
                id: "10".repeat(16),
                by: Some("Studio".into()),
                at_ms: 60,
                state: ReplacementState::Kept,
            },
            70,
        )
        .unwrap();
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: ID.into(),
            status: "held_here".into(),
            epoch: 1,
            observed_at_ms: 80,
            holder: None,
            holder_box: None,
            holder_name: None,
        })
        .unwrap();
}

#[test]
fn admission_wait_for_a_live_fonso_without_a_local_chat() {
    let (_dir, store) = store();
    activate(&store, &snapshot(vec![live_fonso()], vec![]));
    assert!(store.fonso_wait(ID).unwrap().is_none());
    kept_with_residence(&store);
    store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0, "projects":[],
            }))
            .unwrap(),
        )
        .unwrap();
    let expected = Some(AppStartStatus::Admission(FonsoWait::ChatMissing));
    assert_eq!(store.fonso_wait(ID).unwrap(), Some(FonsoWait::ChatMissing));
    assert_eq!(store.app_start_status(ID).unwrap(), expected);
    let fleet = store.read_fleet_status(&Default::default(), None).unwrap();
    // The local residence observation suffices to list the Fonso, even before
    // there is a row for its runtime or a session address on this computer.
    assert_eq!(
        fleet
            .agents
            .iter()
            .find(|row| row.agent_id == ID)
            .unwrap()
            .start_status,
        expected
    );

    let notice = || {
        store
            .get_user_notice_by_key(
                "system",
                "system",
                "fonso-admission-wait:restored_chat_missing",
            )
            .unwrap()
    };
    store.scan_fonso_admission_wait_notices(600_079).unwrap();
    assert!(notice().is_none());
    store.scan_fonso_admission_wait_notices(600_080).unwrap();
    assert!(notice().unwrap().title.contains("Fern"));

    assert!(store
        .bind_agent_first_residence(ID, &residence("ses_found"), None, 600_081)
        .unwrap());
    assert!(store.fonso_wait(ID).unwrap().is_none());
    assert!(store.app_start_status(ID).unwrap().is_none());
    store.scan_fonso_admission_wait_notices(600_081).unwrap();
    assert_eq!(notice().unwrap().resolved_at, Some(600_081));
}

#[test]
fn admission_wait_does_not_call_an_unfinished_hires_chat_missing() {
    let (_dir, store) = store();
    activate(&store, &snapshot(vec![live_fonso()], vec![]));
    kept_with_residence(&store);
    store.with_conn(|conn| conn.execute(
        "INSERT INTO hire_requests(request_key,params_json,placement,project_id,agent_id,state,last_completed_step,created_at_ms,updated_at_ms)
         VALUES ('hire-fern','{}','head','project-fern',?1,'pending','c',60,60)",
        [ID],
    )).unwrap();
    assert!(
        store.fonso_wait(ID).unwrap().is_none(),
        "the hire can start its chat"
    );
    assert!(store.app_start_status(ID).unwrap().is_none());
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE hire_requests SET state='abandoned' WHERE request_key='hire-fern'",
                [],
            )
        })
        .unwrap();
    assert_eq!(store.fonso_wait(ID).unwrap(), Some(FonsoWait::ChatMissing));
}

#[test]
fn live_snapshot_retires_stale_end_authority_and_can_register_the_chat_again() {
    use crate::inbox::{InboxContext, InboxTarget};
    use cortexkit_role_agent_inbox::{
        post::{Attention, Content, Notice},
        read::ItemState,
    };

    let (_dir, store) = store();
    let live = live_fonso();
    let epoch = activate(&store, &snapshot(vec![live.clone()], vec![]));
    let mut existing = residence("ses_fonso");
    existing.harness = ResidenceHarness::OpenCode2;
    existing.address_json = json!({"session":"ses_fonso","project_root":"/project"}).to_string();
    assert!(store
        .bind_agent_first_residence(ID, &existing, None, 50)
        .unwrap());
    let old_scope = store.list_live_session_scopes().unwrap().remove(0);
    store.with_conn(|conn| conn.execute(
        "INSERT INTO agent_configuration (agent_id,persona_id,revision,updated_at_ms,updated_by,autonomy_level)
         VALUES (?1,'persona',1,50,'person',0)", [ID],
    )).unwrap();
    let target = InboxTarget::Head(ID.into());
    let insert = |key, at| {
        store
            .inbox_insert(
                &InboxContext::core("test", Attention::Wake),
                &target,
                &Notice::new(key, Content::text("Fixture message"), Attention::Wake),
                &[],
                at,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    };
    let old_item = insert("before-retirement", 55);

    let mut ended = live.clone();
    ended.status = "retired".into();
    ended.terminal_at_ms = Some(85);
    let mut retired_snapshot = snapshot(vec![ended], vec![]);
    retired_snapshot.generation = 61;
    store
        .replace_agent_identity_snapshot(&retired_snapshot, epoch, 90)
        .unwrap();
    assert!(store.agent_identity_terminal_receipt(ID).unwrap().is_some());
    assert!(store
        .runner_session_release("/project", "ses_fonso")
        .unwrap()
        .is_some());
    assert!(store.list_live_session_scopes().unwrap().is_empty());
    assert_eq!(
        store.inbox_get(&old_item).unwrap().unwrap().state,
        ItemState::Retired
    );

    // Include the other ways that a chat can have data queued for deletion.
    store.with_conn(|conn| {
        conn.execute("INSERT INTO runner_history_part_release(store,locator,incarnation,agent_id,request_key,requested_at_ms,next_attempt_at_ms)
                      VALUES ('store','loc','inc',?1,'part-key',90,90)", [ID])?;
        conn.execute("INSERT INTO runner_session_release(project_root,session_id,reason,history_agent_id,requested_at_ms,next_attempt_at_ms)
                      VALUES ('/project','ses_left','left_session',?1,90,90),
                             ('/project','ses_hidden','hidden_copy',?1,90,90),
                             ('/project','ses_worker','request_finished',?1,90,90)", [ID])?;
        Ok(())
    }).unwrap();
    kept_with_residence(&store);
    let mut returned = snapshot(vec![live], vec![]);
    returned.generation = 62;
    store
        .replace_agent_identity_snapshot(&returned, epoch, 100)
        .unwrap();
    assert!(store.agent_identity_terminal_receipt(ID).unwrap().is_none());
    let releases = store.list_runner_session_releases().unwrap();
    assert_eq!(
        releases
            .iter()
            .map(|r| r.session_id.as_str())
            .collect::<Vec<_>>(),
        ["ses_worker"]
    );
    assert!(rows(&store, "runner_history_part_release").is_empty());
    assert!(
        store.agent_autonomy_level(ID).unwrap().is_none(),
        "deleted configuration cannot be inferred"
    );
    assert!(
        store.list_live_session_scopes().unwrap().is_empty(),
        "the snapshot did not register a session"
    );
    assert_eq!(store.fonso_wait(ID).unwrap(), Some(FonsoWait::ChatMissing));

    assert!(store
        .bind_agent_first_residence(ID, &existing, None, 110)
        .unwrap());
    let scope = store.list_live_session_scopes().unwrap().remove(0);
    assert_eq!(scope.scope_ref, old_scope.scope_ref);
    assert!(scope.scope_epoch > old_scope.scope_epoch);
    assert!(store.fonso_wait(ID).unwrap().is_none());
    assert_eq!(
        store
            .inbox_get(&insert("after-return", 111))
            .unwrap()
            .unwrap()
            .state,
        ItemState::Pending
    );
    assert_eq!(
        store.inbox_get(&old_item).unwrap().unwrap().state,
        ItemState::Retired
    );
}
