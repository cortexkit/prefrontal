//! A chat that switched harness with its older messages left in place can't be
//! moved or archived: only its current session would be carried.

use super::*;

mod registered;

const CODE: &str = "sealed_history_not_carried";
const TEXT: &str = "This Fonso switched harness, and its older messages aren't on the list of what a move or an archive takes along yet. Try again in a minute. If it stays this way, update CortexKit on this computer.";

const PART: &str = r#"{"store":"thalamus-harness","locator":"part","incarnation":"one",
    "position":"end","first":1,"tag_before":0,"through":{"ordinal":5,"mid":"m5","tag_checkpoint":5}}"#;

/// Record a finished switch of the agent: a copy, or one that left `parts` of
/// the chat in place.
fn switched(rig: &Rig, parts: Option<&str>) {
    let history = if parts.is_some() { "sealed" } else { "copy" };
    let sealed = parts.map_or("NULL".into(), |parts| {
        format!(r#"'{{"fits":true,"through":{{"mid":"m9","source_entry":9}},"parts":[{parts}]}}'"#)
    });
    rig.sql(&format!(
        r#"INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
             target_harness,target_model_json,phase,state,history,sealed_json)
           VALUES('switch','head','{{"agent_id":"head","runner_module":"thalamus-harness",
             "harness":"opencode2","native_session":"old","project_root":"/fixture","model":null,
             "plan":null,"plan_identity":"","host_started_at_ms":null,"adopted_at_ms":1}}',
             2,'claude-code','{{}}','committed','done','{history}',{sealed})"#
    ));
}

async fn busy(rig: &Rig) -> Value {
    rig.call(
        &Door::default(),
        "agent_data.busy",
        &json!({"refs": request(CUT)["refs"]}),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_chat_with_sealed_history_is_refused_before_anything_is_frozen() {
    let rig = Rig::new();
    switched(&rig, Some(PART));

    // The question asked before a move or an archive gives the same answer.
    let entry = busy(&rig).await["refs"][0].clone();
    assert_eq!(entry["reason_code"], CODE, "{entry}");
    assert_eq!(entry["reason"], TEXT);

    let error = rig
        .call(&Door::default(), "agent_data.prepare", &request(CUT))
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::NotExportable);
    assert_eq!(error.message, TEXT);
    assert_eq!(error.detail, Some(json!({"reason_code": CODE})));

    let frozen: i64 = rig
        .conn()
        .query_row(
            "SELECT (SELECT count(*) FROM agent_move_cut) + (SELECT count(*) FROM agent_move_freeze)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(frozen, 0);
    // The agent still takes changes, as one that never tried to move.
    rig.post_for(AGENT, "after-refusal", json!({})).unwrap();
}

/// Both kinds of switch moved every message: a copy, and one that found nothing
/// closed yet.
#[tokio::test]
async fn a_chat_that_switched_with_all_its_messages_moves_as_before() {
    for parts in [None, Some("")] {
        let rig = Rig::new();
        switched(&rig, parts);
        assert_eq!(busy(&rig).await["refs"][0]["state"], "idle", "{parts:?}");
        rig.freeze();
    }
}
