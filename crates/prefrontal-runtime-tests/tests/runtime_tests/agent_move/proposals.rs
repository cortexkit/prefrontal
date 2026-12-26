//! A hire or a retirement is carried out on the computer where it was proposed,
//! so its proposer stays there until it is finished.

use super::*;

const HIRE: &str = r#"{"action":"hire","params":{"name":"Nova"}}"#;
const RETIRE: &str = r#"{"action":"retire","agent_id":"other","name":"Other"}"#;

fn propose(rig: &Rig, action: &str) {
    rig.sql(&format!(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,head_agent_id,question,asked_at,purpose)
         VALUES('proposal','user','session','head','head','Go ahead?',5,'hire_decision');
         INSERT INTO hire_decisions(ask_id,proposer,action_json) VALUES('proposal','head','{action}');"
    ));
}

fn approve(rig: &Rig) {
    rig.sql(
        "UPDATE ask_requests SET answered_at=6,answer='Approve' WHERE request_id='proposal';
         UPDATE hire_decisions SET decision='Approve' WHERE ask_id='proposal';",
    );
}

async fn assert_stays(rig: &Rig, reason: &str) {
    let door = Door::default();
    let params = json!({"refs":[{"ref_kind":"agent","ref":AGENT}]});
    let busy = rig.call(&door, "agent_data.busy", &params).await.unwrap();
    assert_eq!(busy["refs"][0]["state"], "busy");
    assert_eq!(busy["refs"][0]["reason"], reason);

    // An archive starts with the same step as a move.
    let refused = rig
        .call(&door, "agent_data.prepare", &request(CUT))
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::Busy);
    assert_eq!(refused.message, reason);
    assert!(rig.store.agent_move_cut(CUT).unwrap().is_none());
    assert!(!rig.store.agent_move_leaving(AGENT).unwrap());
}

#[tokio::test]
async fn a_proposer_stays_until_its_hire_or_retirement_is_finished() {
    for (action, open, approved) in [
        (
            HIRE,
            "Head has proposed to hire Nova, and that's still waiting for your decision. Decide it first, then try again.",
            "The hire that Head proposed is still being set up. Try again when it's done.",
        ),
        (
            RETIRE,
            "Head has proposed to retire Other, and that's still waiting for your decision. Decide it first, then try again.",
            "The retirement that Head proposed is still under way. Try again when it's done.",
        ),
    ] {
        let rig = Rig::new();
        propose(&rig, action);
        assert_stays(&rig, open).await;
        approve(&rig);
        assert_stays(&rig, approved).await;

        rig.sql("UPDATE hire_decisions SET outcome='done' WHERE ask_id='proposal'");
        rig.freeze();
    }
}

/// The computer that keeps the proposal is also the one that tells the Fonso that
/// the person said no.
#[tokio::test]
async fn a_proposer_hears_of_a_declined_hire_before_it_leaves() {
    let rig = Rig::new();
    propose(&rig, HIRE);
    rig.sql(
        "UPDATE ask_requests SET answered_at=6,answer='Decline' WHERE request_id='proposal';
         UPDATE hire_decisions SET decision='Decline' WHERE ask_id='proposal';",
    );
    let refused = rig
        .call(&Door::default(), "agent_data.prepare", &request(CUT))
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::Busy);
    assert!(!rig.store.agent_move_leaving(AGENT).unwrap());

    rig.sql("UPDATE hire_decisions SET outcome='declined' WHERE ask_id='proposal'");
    rig.freeze();
}
