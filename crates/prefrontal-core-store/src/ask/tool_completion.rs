use super::*;
use prefrontal_core::ask::form::{AnswerSource, AskForm};

pub struct AskCompletionOrigin {
    pub runner_json: String,
    pub call_key: String,
    pub schema_pin: String,
}

pub struct AskCompletionCall {
    pub origin: AskCompletionOrigin,
    pub options: Vec<Option<String>>,
}

pub struct AskToolCompletion {
    pub origin: AskCompletionOrigin,
    pub state: String,
    pub option_index: Option<i64>,
    pub answered: Option<i64>,
    pub answered_by_agent: Option<String>,
}

pub(super) fn arm(
    conn: &Connection,
    request: &AskRequest,
    call: &AskCompletionCall,
    form: bool,
) -> rusqlite::Result<()> {
    let origin = &call.origin;
    let state = request.auto_proceeded_at.map(|_| "default");
    let option = state.and_then(|_| {
        let default = request.default_decision.as_deref()?;
        call.options
            .iter()
            .position(|label| label.as_deref() == Some(default))
    });
    conn.execute(
        "INSERT OR IGNORE INTO ask_tool_completion
         (request_id, runner_json, call_key, schema_pin, original_options_json, state, option_index, answered)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            request.request_id, origin.runner_json, origin.call_key, origin.schema_pin,
            serde_json::to_string(&call.options).map_err(json_err)?, state,
            option.map(|index| index as i64), (form && state.is_some()).then_some(0),
        ],
    )?;
    Ok(())
}

pub(super) fn note_form_close(conn: &Connection, id: &str, state: &str, form: &AskForm) {
    // Recommendations fill omitted fields but are not answers the person gave.
    let answered = form
        .rounds
        .first()
        .and_then(|round| round.answers.as_ref())
        .map_or(0, |answers| {
            answers
                .values()
                .filter(|answer| answer.source == AnswerSource::Person)
                .count()
        }) as i64;
    if conn
        .execute(
            "UPDATE OR IGNORE ask_tool_completion SET answered = ?3
         WHERE request_id = ?1 AND state = ?2 AND answered IS NULL",
            params![id, state, answered],
        )
        .is_err()
    {
        eprintln!("[prefrontal-core] ask {id}: couldn't record how many form questions were answered; its row shows no count");
    }
}

impl AlfonsoCoreStore {
    pub fn claim_ask_tool_completions(
        &self,
        limit: i64,
    ) -> Result<Vec<AskToolCompletion>, crate::CoreStoreError> {
        const READY: &str = "SELECT a.request_id FROM ask_tool_completion a WHERE state IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t JOIN agent_move_kept k USING(cut_id)
                WHERE k.table_name='ask_requests' AND k.row_key=json_array(a.request_id))";
        // Most calls find nothing to claim. Check on a read connection first and
        // take the writer only when a committed completion is ready.
        let ready = self.with_read(|conn| {
            conn.prepare_cached(&format!("SELECT EXISTS({READY})"))?
                .query_row([], |row| row.get::<_, bool>(0))
        })?;
        if !ready {
            return Ok(Vec::new());
        }
        // A single statement claims a bounded batch before any network writes.
        // An answer to a supervisor ask keeps its attribution: only open asks
        // can pass to the person, and only the person's forms can reopen.
        self.with_conn(|conn| {
            let mut stmt = conn.prepare_cached(&format!(
                "DELETE FROM ask_tool_completion WHERE request_id IN ({READY} ORDER BY a.request_id LIMIT +?1)
                 RETURNING runner_json, call_key, schema_pin, state, option_index, answered,
                   CASE WHEN state = 'answered' THEN (
                     SELECT r.answered_by FROM ask_requests r
                     WHERE r.request_id = ask_tool_completion.request_id AND r.recipient_kind = 'supervisor'
                   ) END",
            ))?;
            let rows = stmt.query_map([limit], |row| {
                Ok(AskToolCompletion {
                    origin: AskCompletionOrigin {
                        runner_json: row.get(0)?,
                        call_key: row.get(1)?,
                        schema_pin: row.get(2)?,
                    },
                    state: row.get(3)?,
                    option_index: row.get(4)?,
                    answered: row.get(5)?,
                    answered_by_agent: row.get(6)?,
                })
            })?;
            rows.collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn call(key: &str) -> AskCompletionCall {
        AskCompletionCall {
            origin: AskCompletionOrigin {
                runner_json: r#"{"kind":"reserved","module_id":"runner"}"#.into(),
                call_key: key.into(),
                schema_pin: "tp1:original".into(),
            },
            options: vec![None, Some("first".into()), Some("second".into())],
        }
    }

    fn request(id: &str) -> RecordAskInput {
        serde_json::from_value(json!({
            "requestID": id, "recipientKind": "user", "askerSessionID": "head",
            "question": "What now?", "askedAt": 1
        }))
        .unwrap()
    }

    #[test]
    fn ask_tool_completion_captures_each_close_state_and_uses_create_option_order() {
        let store = crate::ask::tests::fresh_store("ask-completion-state");
        for id in [
            "answered",
            "free-text",
            "default",
            "dismissed",
            "cancelled",
            "old",
        ] {
            let mut input = request(id);
            input.options = Some(
                serde_json::from_value(json!([
                    {"label":"first"}, {"label":"second"}
                ]))
                .unwrap(),
            );
            input.default_decision = Some("second".into());
            let call = call(id);
            store
                .record_with_tool_completion(
                    AskPurpose::General,
                    &input,
                    &[],
                    &[],
                    0,
                    (id != "old").then_some(&call),
                )
                .unwrap();
        }
        assert!(store.claim_ask_tool_completions(10).unwrap().is_empty());
        store.with_conn(|conn| {
            conn.execute("UPDATE ask_requests SET options_json=?1 WHERE request_id='answered'", [r#"[{"label":"second"},{"label":"first"}]"#])?;
            // Some execution-ending paths cancel in SQL without the dismissal API.
            conn.execute("UPDATE ask_requests SET canceled_at=2,resolution='execution_cancelled' WHERE request_id='cancelled'", [])?;
            Ok(())
        }).unwrap();
        for (id, answer) in [
            ("answered", "second"),
            ("free-text", "own words"),
            ("old", "first"),
        ] {
            assert!(matches!(
                store.persist_answer_by(id, answer, 2, None).unwrap(),
                PersistAnswerResult::Ok {
                    already_answered: false,
                    ..
                }
            ));
        }
        assert!(store
            .mark_auto_proceeded_at_revision("default", 2, None)
            .unwrap()
            .is_some());
        assert!(matches!(
            store
                .resolve_user_ask_by("dismissed", "head", false, Some("private note"), 2)
                .unwrap(),
            ResolveUserAskResult::Ok(_)
        ));

        let mut got = store.claim_ask_tool_completions(10).unwrap();
        got.sort_by(|a, b| a.origin.call_key.cmp(&b.origin.call_key));
        let fields: Vec<_> = got
            .iter()
            .map(|row| {
                assert_eq!(row.origin.schema_pin, "tp1:original");
                assert_eq!(row.origin.runner_json, call("unused").origin.runner_json);
                assert_eq!(row.answered, None);
                assert_eq!(row.answered_by_agent, None);
                (
                    row.origin.call_key.as_str(),
                    row.state.as_str(),
                    row.option_index,
                )
            })
            .collect();
        assert_eq!(
            fields,
            [
                ("answered", "answered", Some(2)),
                ("cancelled", "cancelled", None),
                ("default", "default", Some(2)),
                ("dismissed", "dismissed", None),
                ("free-text", "answered", None),
            ]
        );
        assert!(store.claim_ask_tool_completions(10).unwrap().is_empty());
    }

    #[test]
    fn ask_tool_completion_keeps_the_first_form_close_across_reopen() {
        let store = crate::ask::tests::fresh_store("ask-completion-form");
        let questions = json!([
            {"id":"one","kind":"text","title":"First?","recommended":"default"},
            {"id":"two","kind":"text","title":"Second?","recommended":"default"}
        ]);
        let id = "form";
        store
            .record_form_with_tool_completion(
                &request(id),
                &json!("Form"),
                &questions,
                &[],
                &[],
                0,
                Some(&call(id)),
            )
            .unwrap();
        store
            .persist_form_answers_by_at_revision(
                id,
                &json!({"one":"private answer"}),
                2,
                None,
                Some(1),
            )
            .unwrap();
        let follow_up =
            json!([{"id":"three","kind":"text","title":"Third?","recommended":"default"}]);
        assert!(matches!(
            store
                .follow_up_user_ask_form(id, "head", &follow_up, Some(1), None, 3)
                .unwrap(),
            UpdateUserAskResult::Updated(_)
        ));
        let mut first = store.claim_ask_tool_completions(10).unwrap();
        assert_eq!(first.len(), 1);
        let completion = first.pop().unwrap();
        assert_eq!(completion.state, "answered");
        assert_eq!(completion.answered, Some(1));
        assert_eq!(completion.option_index, None);
        assert!(store
            .mark_auto_proceeded_at_revision(id, 4, Some(2))
            .unwrap()
            .is_some());
        assert!(store.claim_ask_tool_completions(10).unwrap().is_empty());
    }
}
