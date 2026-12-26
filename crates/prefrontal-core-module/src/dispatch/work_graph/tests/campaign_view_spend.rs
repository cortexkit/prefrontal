use super::*;
use prefrontal_core_store::work_graph_fixtures as fx;

/// Retention deletes a finished campaign's model calls and keeps their sums. A
/// view that looks at the calls alone then says that nothing was spent.
#[test]
fn campaign_view_says_what_was_spent_after_the_model_calls_were_deleted() {
    const DAY: i64 = 24 * 60 * 60 * 1000;
    let (store, path) = fresh_store_with_path("work-campaign-spend.db");
    fx::seed_campaign(&store).unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    let ended = fx::T + DAY;
    conn.execute(
        "INSERT INTO campaign(campaign_id,phase,phase_epoch,spec_draft_path,spec_rounds_used,spec_round_cap,
            spec_document_json,clarifications_json,workspace_profile_json,gate_schema_json,
            objective_json,panel_policy_json,budget_json,frozen_base_sha,current_best_sha,
            authority_revision,authority_plan_hash,authority_decision,round_cursor,created_at,updated_at)
         VALUES(?1,'failed',0,'/fixture/draft.md',0,1,'{}','[]','{}','{}','{}','{}','{}','','',1,'hash','operator_raw',0,?2,?2)",
        rusqlite::params![fx::CAMPAIGN, ended],
    )
    .unwrap();
    conn.execute(
        "UPDATE consult SET phase='failed',terminal_reason='canceled',updated_at=?2 WHERE consult_id=?1",
        rusqlite::params![fx::CAMPAIGN, ended],
    )
    .unwrap();
    let calls = conn
        .execute(
            "UPDATE llm_attempt SET usage_json='{\"input_tokens\":1000,\"output_tokens\":30}' WHERE consult_id=?1",
            [fx::CAMPAIGN],
        )
        .unwrap();
    assert!(calls > 0);
    let view = || dispatch("campaign_view", json!({"id": fx::CAMPAIGN}), &store).unwrap();
    let text = |view: &Value| {
        prefrontal_core_module::work_view_render::dispatch(
            "work.render_show",
            &json!({"value": view, "now_ms": ended}),
        )
        .unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    let stored = view();
    assert!(
        stored["spend"]
            .as_array()
            .is_some_and(|roles| !roles.is_empty()),
        "{stored}"
    );
    assert!(text(&stored).contains("Spend by phase and role"));

    assert_eq!(store.backfill_terminal_consult_usage(10).unwrap(), 1);
    assert_eq!(
        view()["spend"],
        stored["spend"],
        "a summary doesn't replace calls that are still stored"
    );
    assert_eq!(
        store
            .prune_raw_consult_attempts(ended + 8 * DAY, 7, 128)
            .unwrap(),
        calls
    );
    let expired = view();
    assert_eq!(
        expired["spend"],
        json!({
            "details_expired": true,
            "calls": calls,
            "input_tokens": calls * 1000,
            "output_tokens": calls * 30,
        })
    );
    let shown = text(&expired);
    assert!(
        shown.contains(&format!(
            "Spend: {calls} model calls, {} tokens in, {} tokens out. What each role spent is no longer kept.",
            calls * 1000,
            calls * 30
        )),
        "{shown}"
    );
}
