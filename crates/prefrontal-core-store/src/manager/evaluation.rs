use prefrontal_core::manager::task_record::RecordTaskEvaluationInput;
use rusqlite::{params, Connection, OptionalExtension};

pub(super) fn record_evaluation_tx(
    connection: &Connection,
    input: &RecordTaskEvaluationInput,
) -> rusqlite::Result<()> {
    let pinned: bool = connection.query_row("SELECT CASE WHEN json_valid(COALESCE(routing_json,routing_scan_json)) THEN json_type(COALESCE(routing_json,routing_scan_json),'$.modelPin')='text' ELSE 0 END FROM manager_task WHERE background_task_id=?1", [&input.background_task_id], |row| Ok(row.get::<_, Option<bool>>(0)?.unwrap_or(false))).optional()?.unwrap_or(false);
    let signals_json = if pinned {
        let mut signals: serde_json::Value = input
            .signals_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .filter(serde_json::Value::is_object)
            .unwrap_or_else(|| serde_json::json!({}));
        signals["modelPinnedByHead"] = serde_json::json!(true);
        Some(signals.to_string())
    } else {
        input.signals_json.clone()
    };
    let scorer_agent = input.work_quality.and(input.scorer_agent_id.as_deref());
    let scorer = crate::work_score_report::scorer_binding(connection, scorer_agent)?;
    let scorer_unresolved = input.work_quality.map(|_| scorer.is_none());
    connection.execute(
        "INSERT INTO manager_task_evaluation
            (background_task_id, outcome, agent, model_json, requirement_json,
             signals_json, work_quality, correctness, code_quality, notes,
             evaluator_session_id, created_at, scorer_agent_id, scorer_model_json, scorer_unresolved)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
         ON CONFLICT(background_task_id) DO UPDATE SET
            outcome = excluded.outcome,
            agent = excluded.agent,
            model_json = excluded.model_json,
            requirement_json = excluded.requirement_json,
            signals_json = excluded.signals_json,
            work_quality = excluded.work_quality,
            correctness = excluded.correctness,
            code_quality = excluded.code_quality,
            notes = excluded.notes,
            evaluator_session_id = excluded.evaluator_session_id,
            created_at = excluded.created_at,
            scorer_agent_id = excluded.scorer_agent_id,
            scorer_model_json = excluded.scorer_model_json,
            scorer_unresolved = excluded.scorer_unresolved",
        params![
            input.background_task_id,
            input.outcome,
            input.agent,
            input.model_json,
            input.requirement_json,
            signals_json,
            input.work_quality,
            input.correctness,
            input.code_quality,
            input.notes,
            input.evaluator_session_id,
            input.created_at,
            scorer_agent,
            scorer,
            scorer_unresolved,
        ],
    )?;
    Ok(())
}
