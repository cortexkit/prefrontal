//! A chat that switched harness with its older messages left in place can't be
//! moved or archived: only its current session would be carried.

use super::*;

const CODE: &str = "sealed_history_not_carried";
const TEXT: &str = "This Fonso switched harness with its older messages left in place. It can't be archived or moved to another computer until a later update.";

/// Record a finished switch of the agent. `history` is `sealed` or `copy`.
fn switched(rig: &Rig, history: &str) {
    let sealed = if history == "sealed" {
        r#"'{"fits":true,"through":{"mid":"m9","source_entry":9},"parts":[{"store":"thalamus-harness",
            "locator":"part","incarnation":"one","position":"end","first":1,"tag_before":0,
            "through":{"ordinal":5,"mid":"m5","tag_checkpoint":5}}]}'"#
    } else {
        "NULL"
    };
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
    switched(&rig, "sealed");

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

#[tokio::test]
async fn a_copied_chat_moves_as_before() {
    let rig = Rig::new();
    switched(&rig, "copy");
    assert_eq!(busy(&rig).await["refs"][0]["state"], "idle");
    rig.freeze();
}
