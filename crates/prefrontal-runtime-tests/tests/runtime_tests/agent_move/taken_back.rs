//! A Fonso left this computer, the computer it went to was lost, and the person
//! took the Fonso back here. No package brings its data in that case.

use super::carried_content::{export, file, inbox};
use super::release::{release_request, BOX_B};
use super::*;
use prefrontal_core_store::agent_registry::{AgentResidence, ResidenceHarness, ResidenceState};
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
use prefrontal_core_store::runner_head::RunnerHeadBinding;

/// The claim's generation in the fixture, and so the one at which the Fonso leaves.
const LEFT_AT: i64 = 41;

async fn leave(rig: &Rig) {
    let (_, door) = export(rig, CUT).await;
    rig.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
}

fn read_held_here(rig: &Rig, epoch: i64, without_move: bool) {
    let claim = EntorhinalResidence {
        agent_id: AGENT.into(),
        status: "held_here".into(),
        holder: Some("this-computer".into()),
        holder_box: None,
        holder_name: None,
        epoch,
        observed_at_ms: 100,
    };
    let recorded = rig
        .store
        .record_entorhinal_residence_batch(std::iter::once((
            &claim,
            Some(false),
            None,
            without_move,
        )))
        .unwrap();
    assert_eq!(recorded, [true]);
}

fn fresh_plan() -> RunnerHeadBinding {
    RunnerHeadBinding {
        agent_id: AGENT.into(),
        runner_module: "thalamus-harness".into(),
        harness: ResidenceHarness::OpenCode2.as_str().into(),
        native_session: "ses_fresh".into(),
        project_root: "/fixture".into(),
        model: json!({"provider":"test","model":"test"}),
        plan: json!({"items":[]}),
        plan_identity: "fresh-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    }
}

fn assert_barred(rig: &Rig) {
    assert!(!rig.store.agent_held_here(AGENT).unwrap());
    let refused = rig
        .store
        .record_runner_head_plan(&fresh_plan(), 150)
        .unwrap_err()
        .to_string();
    assert!(refused.contains("agent_move_released"), "{refused}");
}

fn start(rig: &Rig) {
    let address = json!({"session":"ses_fresh","project_root":"/fixture"});
    rig.store
        .set_runner_head_residence(
            AGENT,
            None,
            &AgentResidence {
                machine_id: "local-machine".into(),
                harness: ResidenceHarness::OpenCode2,
                address_json: prefrontal_core::rfc8785::canonical_json(&address).unwrap(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            200,
        )
        .unwrap();
    rig.store
        .record_runner_head_plan(&fresh_plan(), 201)
        .unwrap();
    assert!(rig
        .store
        .mark_runner_head_host_started(AGENT, "fresh-plan", 202)
        .unwrap());
    assert!(rig
        .store
        .mark_runner_head_adopted(AGENT, "fresh-plan", 203)
        .unwrap());
}

#[tokio::test]
async fn a_fonso_taken_back_without_a_move_starts_and_gets_its_messages() {
    let rig = Rig::new();
    leave(&rig).await;
    assert_barred(&rig);
    // The old claim is still there until the move has changed the holder.
    read_held_here(&rig, LEFT_AT, true);
    assert_barred(&rig);

    read_held_here(&rig, LEFT_AT + 2, true);
    let rig = rig.restart();
    assert!(rig.store.agent_held_here(AGENT).unwrap());
    start(&rig);
    let item = rig.post_for(AGENT, "hello", json!({})).unwrap();
    let claimed = rig
        .store
        .inbox_claim(&InboxClaim {
            target: InboxTarget::Head(AGENT.into()),
            candidate_ids: vec![item],
            trigger: ClaimTrigger::UserInput,
            expected_residence_epoch: 0,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: 100_000,
        })
        .unwrap();
    assert!(
        matches!(claimed, ClaimReply::Claimed(_)),
        "the message isn't delivered: {claimed:?}"
    );
}

/// On an ordinary return this computer is named before the package is taken in.
#[tokio::test]
async fn a_fonso_on_its_way_back_by_a_move_waits_for_its_package() {
    let rig = Rig::new();
    leave(&rig).await;
    read_held_here(&rig, LEFT_AT + 2, false);
    assert_barred(&rig);
    assert_barred(&rig.restart());
}

#[tokio::test]
async fn what_the_departure_kept_stays_closed_after_the_fonso_was_taken_back() {
    let rig = Rig::new();
    let changed = inbox(&rig, "ordinary", "changed", json!({}));
    file(&rig, "art_0000000000000040", "other", b"original");
    file(&rig, "art_0000000000000041", "other", b"changed");
    rig.sql("INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('head-ask',0,'art_0000000000000040');");
    let (_, door) = export(&rig, CUT).await;
    rig.sql(
        "DROP TRIGGER move_fence_inbox_item_UPDATE;
         DROP TRIGGER move_fence_ask_artifact_UPDATE;
         UPDATE ask_artifact SET artifact_id='art_0000000000000041' WHERE request_id='head-ask';",
    );
    rig.conn()
        .execute(
            "UPDATE inbox_item SET created_at_ms=11 WHERE item_id=?1",
            [&changed],
        )
        .unwrap();
    rig.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();

    read_held_here(&rig, LEFT_AT + 2, true);
    assert!(rig.store.agent_held_here(AGENT).unwrap());
    assert_eq!(
        rig.store.inbox_get(&changed).unwrap().unwrap().state,
        cortexkit_role_agent_inbox::read::ItemState::Retired
    );
    read_held_here(&rig, LEFT_AT + 2, true);
    let (notices, item): (i64, String) = rig
        .conn()
        .query_row(
            "SELECT count(*), coalesce(min(item_id),'') FROM inbox_item WHERE target_id=?1 AND state='pending'
         AND delegated_source='agent_move_taken_back' AND idempotency_key=?2",
            rusqlite::params![AGENT, format!("agent_move_taken_back:{CUT}")],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(notices, 1);
    let item = rig.store.inbox_get(&item).unwrap().unwrap();
    let cortexkit_role_agent_inbox::post::Content::Text(content) = item.notice.content else {
        panic!("expected a text notice");
    };
    assert!(content
        .text
        .starts_with("1 messages that waited for you on "));
    assert!(content.text.contains("may have been delivered there before you came back here. If something seems to be missing, ask the senders."));
    let answer = rig.store.begin_move_sensitive_answer("head-ask");
    assert_eq!(
        answer.err().and_then(|error| error.refusal()),
        Some(StoreRefusal::AgentMoveReleased)
    );
}
