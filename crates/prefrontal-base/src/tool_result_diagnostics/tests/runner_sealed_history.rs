//! A long chat's older messages move into sealed parts while it simply runs. The
//! runner then refuses a page that reaches one of them.

use super::*;
use cortexkit_role_llm_runner::errors::SEALED_HISTORY_NOT_REQUESTED;
use subc_protocol::ErrorBody;

struct SealedHistory<'a> {
    history: &'a HistoryPort,
    through: u64,
}

#[async_trait]
impl crate::runner_head::RunnerHeadPort for SealedHistory<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        assert!(params.get("include_sealed").is_none());
        let reply = self.history.call(method, params).await?;
        let reaches = |rows: &Vec<Value>| {
            rows.iter()
                .any(|row| row["ordinal"].as_u64().unwrap() <= self.through)
        };
        if method == "session.history" && reply["messages"].as_array().is_some_and(reaches) {
            let mut error = ErrorBody::new(SEALED_HISTORY_NOT_REQUESTED, "closed rows");
            error.detail = Some(json!({"through": {
                "ordinal": self.through, "mid": "border", "tag_checkpoint": 9,
            }}));
            return Err(error);
        }
        Ok(reply)
    }
}

#[tokio::test]
async fn sealed_rows_are_nothing_older_and_new_results_are_still_found() {
    let history = runner_history(3);
    let port = SealedHistory {
        history: &history,
        through: 6,
    };
    let source = RunnerSource {
        session_id: "runner-session".into(),
        source_key: "runner:test".into(),
        port: &port,
        max_bytes: PASS_BYTES,
    };
    let seeded = source.scan(Value::Null, 20).await.unwrap();
    assert_eq!(seeded.cursor["next_ordinal"], 4);

    // Rows 4 to 6 were closed before this source saw them, and the runner raised
    // the history version for it, so the cursor starts over from zero.
    history.messages.lock().unwrap().extend(
        (4..=6)
            .map(|ordinal| json!({"ordinal": ordinal, "row": {"parts": []}}))
            .chain(dump_pair(7)),
    );
    history.generation.lock().unwrap().0 = 2;
    let scan = source.scan(seeded.cursor, 20).await.unwrap();
    assert_eq!(scan.rows.len(), 1);
    assert_eq!(scan.rows[0].id, "result-7:0");
    assert_eq!(scan.cursor["next_ordinal"], 9);

    // With everything it holds closed, the source is simply caught up.
    let all_closed = SealedHistory {
        history: &history,
        through: 8,
    };
    let source = RunnerSource {
        port: &all_closed,
        ..source
    };
    let idle = source.scan(json!({}), 20).await.unwrap();
    assert!(idle.rows.is_empty());
    assert_eq!(idle.cursor["next_ordinal"], 9);
}
