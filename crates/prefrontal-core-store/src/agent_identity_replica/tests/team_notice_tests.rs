use super::*;
use crate::inbox::HEAD_TEAM_TRANSFER;

const OLD: &str = "agent_0000000000000010";
const NEW: &str = "agent_0000000000000020";
const FIRST: i64 = 61;

fn head(id: &str, name: &str) -> IdentityAgent {
    IdentityAgent {
        role: AgentRole::Head,
        project_id: Some(
            if id == OLD {
                "former-project"
            } else {
                "project"
            }
            .into(),
        ),
        ..agent(id, name)
    }
}

fn fixture(old_status: &str, supervisor: Option<&str>) -> (IdentitySnapshot, Vec<IdentityEntry>) {
    let old = IdentityAgent {
        status: old_status.into(),
        terminal_at_ms: (old_status != "live").then_some(20),
        merged_into: (old_status == "merged").then(|| NEW.into()),
        ..head(OLD, "Former head")
    };
    let mut agents = vec![old, head(NEW, "New head")];
    let changes = ["Amber", "Birch", "Cove"]
        .into_iter()
        .enumerate()
        .map(|(index, name)| {
            let report = IdentityAgent {
                role: AgentRole::Hiree,
                project_id: Some("project".into()),
                supervisor_agent_id: supervisor.map(str::to_owned),
                ..agent(&format!("agent_{:016x}", 0x30 + index), name)
            };
            let moved = IdentityAgent {
                supervisor_agent_id: Some(NEW.into()),
                agent_generation: report.agent_generation + 1,
                updated_at_ms: report.updated_at_ms + 1,
                ..report.clone()
            };
            agents.push(report);
            entry(FIRST + index as i64, "agent.set_supervisor", moved, vec![])
        })
        .collect();
    (snapshot(agents, vec![]), changes)
}

fn apply(store: &AlfonsoCoreStore, snap: &IdentitySnapshot, epoch: i64, entries: &[IdentityEntry]) {
    let cursor = entries.last().unwrap().seq;
    store
        .apply_agent_identity_page(
            &IdentityPage {
                incarnation: snap.incarnation.clone(),
                generation: FIRST + 2,
                cursor,
                entries: entries.to_vec(),
            },
            epoch,
            100 + cursor,
        )
        .unwrap();
}

fn pending_notices(store: &AlfonsoCoreStore) -> Vec<(String, String)> {
    store
        .with_read(|conn| {
            conn.prepare(
                "SELECT target_id, json_extract(notice_json,'$.content.text')
                 FROM inbox_item WHERE delegated_source=?1 AND target_kind='head' AND state='pending'",
            )?
            .query_map([HEAD_TEAM_TRANSFER], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .unwrap()
}

fn assert_team(store: &AlfonsoCoreStore, names: &[&str]) {
    let notices = pending_notices(store);
    let [(target, text)] = notices.as_slice() else {
        panic!("expected one pending team notice, got {notices:?}");
    };
    assert_eq!(target, NEW);
    for name in names {
        assert_eq!(text.matches(name).count(), 1, "{text}");
    }
}

fn bind_new_head(store: &AlfonsoCoreStore) {
    assert!(store
        .bind_agent_first_residence(NEW, &residence("new-head-session"), None, 45)
        .unwrap());
}

#[test]
fn retired_or_merged_supervisor_transfers_the_report_to_the_new_head() {
    for status in ["retired", "merged"] {
        let (_dir, store) = store();
        let (snap, changes) = fixture(status, Some(OLD));
        let epoch = activate(&store, &snap);
        bind_new_head(&store);
        apply(&store, &snap, epoch, &changes[..1]);
        assert_team(&store, &["Amber"]);
    }
}

#[test]
fn a_change_from_a_living_supervisor_does_not_notify_the_new_head() {
    let (_dir, store) = store();
    let (snap, changes) = fixture("live", Some(OLD));
    let epoch = activate(&store, &snap);
    bind_new_head(&store);
    apply(&store, &snap, epoch, &changes[..1]);
    assert!(pending_notices(&store).is_empty());
}

#[test]
fn setting_the_first_supervisor_by_hand_does_not_notify_the_new_head() {
    let (_dir, store) = store();
    let (snap, changes) = fixture("retired", None);
    let epoch = activate(&store, &snap);
    bind_new_head(&store);
    apply(&store, &snap, epoch, &changes[..1]);
    assert!(pending_notices(&store).is_empty());
}

#[test]
fn three_transfers_form_one_notice_in_one_page_or_three_pages() {
    for page_size in [1, 3] {
        let (_dir, store) = store();
        let (snap, changes) = fixture("retired", Some(OLD));
        let epoch = activate(&store, &snap);
        bind_new_head(&store);
        for page in changes.chunks(page_size) {
            apply(&store, &snap, epoch, page);
        }
        assert_team(&store, &["Amber", "Birch", "Cove"]);
    }
}

#[test]
fn a_head_held_elsewhere_does_not_get_a_notice_on_this_computer() {
    let (_dir, store) = store();
    let (snap, changes) = fixture("retired", Some(OLD));
    let epoch = activate(&store, &snap);
    bind_new_head(&store);
    store
        .record_entorhinal_residence(&crate::entorhinal_residence::EntorhinalResidence {
            agent_id: NEW.into(),
            status: "held_elsewhere".into(),
            holder: None,
            holder_name: None,
            holder_box: Some("a".repeat(32)),
            epoch: 1,
            observed_at_ms: 55,
        })
        .unwrap();
    apply(&store, &snap, epoch, &changes[..1]);
    assert!(pending_notices(&store).is_empty());
}

#[test]
fn replaying_a_page_does_not_file_another_edition() {
    let (_dir, store) = store();
    let (snap, changes) = fixture("retired", Some(OLD));
    let epoch = activate(&store, &snap);
    bind_new_head(&store);
    for _ in 0..2 {
        apply(&store, &snap, epoch, &changes[..1]);
    }
    assert_team(&store, &["Amber"]);
    let editions: i64 = store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM inbox_receipt WHERE delegated_source=?1",
                [HEAD_TEAM_TRANSFER],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(editions, 1);
}

fn begin_creating_new_head(store: &AlfonsoCoreStore, head: &mut IdentityAgent) {
    let request_key = "create-new-head";
    head.request_key = Some(request_key.into());
    store
        .freeze_agent_identity_relay(
            &RelayIntent {
                request_key: request_key.into(),
                key_origin: "caller".into(),
                op: "agent.create".into(),
                body: json!({"request_key": request_key}),
                outcome_kind: None,
                outcome: None,
                pair: None,
                agent_id: None,
            },
            Some(&json!({"rootless_hire": true})),
            None,
            None,
            29,
        )
        .unwrap();
}

#[test]
fn creation_and_transfer_on_the_same_page_queue_the_notice_before_first_bind() {
    let (_dir, store) = store();
    let (mut snap, changes) = fixture("retired", Some(OLD));
    let mut new_head = snap.agents.remove(1);
    begin_creating_new_head(&store, &mut new_head);
    let epoch = activate(&store, &snap);
    let mut moved = changes[0].clone();
    moved.seq += 1;
    apply(
        &store,
        &snap,
        epoch,
        &[entry(FIRST, "agent.create", new_head, vec![]), moved],
    );
    assert!(store
        .get_agent_row(NEW)
        .unwrap()
        .unwrap()
        .residence
        .is_none());
    assert_team(&store, &["Amber"]);
}

#[test]
fn a_rootless_head_can_get_its_team_after_create_but_before_first_start() {
    let (_dir, store) = store();
    let (mut snap, changes) = fixture("retired", Some(OLD));
    begin_creating_new_head(&store, &mut snap.agents[1]);
    let epoch = activate(&store, &snap);
    assert_eq!(
        store
            .finish_agent_identity_create("create-new-head", NEW, 45)
            .unwrap(),
        "bound"
    );
    assert!(store
        .get_agent_row(NEW)
        .unwrap()
        .unwrap()
        .residence
        .is_none());
    apply(&store, &snap, epoch, &changes[..1]);
    assert_team(&store, &["Amber"]);
}

fn after_transfer(mut snap: IdentitySnapshot, change: &IdentityEntry) -> IdentitySnapshot {
    snap.generation = change.seq;
    *snap
        .agents
        .iter_mut()
        .find(|row| row.agent_id == change.agent_id)
        .unwrap() = change.row.clone();
    snap
}

#[test]
fn a_first_snapshot_has_no_previous_report_to_move() {
    let (_dir, store) = store();
    let (mut snap, changes) = fixture("retired", Some(OLD));
    begin_creating_new_head(&store, &mut snap.agents[1]);
    activate(&store, &after_transfer(snap, &changes[0]));
    assert!(pending_notices(&store).is_empty());
}

#[test]
fn a_reconnect_snapshot_notifies_about_a_missed_transfer() {
    let (_dir, store) = store();
    let (snap, changes) = fixture("live", Some(OLD));
    activate(&store, &snap);
    bind_new_head(&store);
    let mut next = after_transfer(snap, &changes[0]);
    let old = &mut next.agents[0];
    old.status = "retired".into();
    old.terminal_at_ms = Some(49);
    old.agent_generation += 1;
    let epoch = store.begin_agent_identity_sync("reconnect").unwrap();
    store
        .replace_agent_identity_snapshot(&next, epoch, 51)
        .unwrap();
    assert_team(&store, &["Amber"]);
}

#[test]
fn a_snapshot_during_restore_updates_the_reporting_line_without_a_notice() {
    let (_dir, store) = store();
    let (snap, changes) = fixture("retired", Some(OLD));
    activate(&store, &snap);
    bind_new_head(&store);
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO module_config(key,value_json,updated_at) VALUES (?1,?2,49)",
                params![crate::change_feed::RESTORED_KEY, json!({
            "run":"restore-test", "old_name":"My computer", "old_machine_id":"machine-test",
            "copied_at_ms":48, "restored_at_ms":49, "this_computer":true, "done":[],
        }).to_string()],
            )
        })
        .unwrap();
    let next = after_transfer(snap, &changes[0]);
    let epoch = store.begin_agent_identity_sync("restore").unwrap();
    store
        .replace_agent_identity_snapshot(&next, epoch, 51)
        .unwrap();
    assert_eq!(
        store
            .agent_hire_metadata(&changes[0].agent_id)
            .unwrap()
            .supervisor_agent_id
            .as_deref(),
        Some(NEW)
    );
    assert!(pending_notices(&store).is_empty());
}
