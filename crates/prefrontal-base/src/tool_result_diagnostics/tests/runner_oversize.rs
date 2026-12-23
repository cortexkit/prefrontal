use super::*;

struct Oversized<'a> {
    history: &'a HistoryPort,
    ordinal: u64,
    detail: Option<Value>,
    before: BeforePage,
}

enum BeforePage {
    Normal,
    Refuse,
    Cap(usize),
}

#[async_trait]
impl crate::runner_head::RunnerHeadPort for Oversized<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        let is_before = params.get("before_ordinal").is_some();
        let mut reply = self.history.call(method, params).await?;
        if method == "session.history"
            && ((is_before && matches!(self.before, BeforePage::Refuse))
                || reply["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| message["ordinal"] == self.ordinal))
        {
            let mut error = subc_protocol::ErrorBody::new(
                "reply_too_large",
                "the message does not fit one transport frame",
            );
            error.detail = self.detail.clone();
            return Err(error);
        }
        if let (true, BeforePage::Cap(cap)) = (is_before, &self.before) {
            let messages = reply["messages"].as_array_mut().unwrap();
            let truncated = messages.len().saturating_sub(*cap);
            if truncated > 0 {
                messages.drain(..truncated);
                reply["older"] = json!("older-page");
            }
        }
        Ok(reply)
    }
}

impl<'a> Oversized<'a> {
    fn new(history: &'a HistoryPort, ordinal: u64) -> Self {
        Self {
            history,
            ordinal,
            detail: Some(json!({"bytes": 4_194_400, "limit": 4_194_304,
                "subject": {"kind": "message", "session": "runner-session", "ordinal": ordinal}})),
            before: BeforePage::Normal,
        }
    }

    fn source(&self) -> RunnerSource<'_> {
        RunnerSource {
            port: self,
            ..runner_source(self.history)
        }
    }
}

// The runner names the message it cannot fit in a transport frame. No smaller
// page request can read that message, so the next scan must start after it.
#[tokio::test]
async fn runner_source_passes_a_message_too_large_for_one_reply() {
    let scratch = ScratchDir::new("runner-oversize-history");
    let core = store(&scratch);
    let history = runner_history(2);
    let port = Oversized::new(&history, 4);
    let source = port.source();
    source.collect(&core, 2000, &mut 0).await.unwrap();
    history
        .messages
        .lock()
        .unwrap()
        .push(dump_pair(3)[0].clone());
    source.collect(&core, 2000, &mut 0).await.unwrap();
    let cursor = || load_cursor(&core, &source.source_key).unwrap().unwrap();
    let before = cursor();
    assert_eq!(before["next_ordinal"], 4);
    assert!(!before["calls"]["3"].is_null());
    {
        let mut messages = history.messages.lock().unwrap();
        messages
            .push(json!({"mid": "huge-4", "ordinal": 4, "written_at": 1000, "row": {"parts": []}}));
        messages.extend(dump_pair(5));
    }
    source.collect(&core, 2000, &mut 0).await.unwrap();
    let checkpoint = cursor();
    assert_eq!(checkpoint["next_ordinal"], 5);
    assert_eq!(checkpoint["last_skipped_oversize_ordinal"], 4);
    assert_eq!(checkpoint["calls"], before["calls"]);
    source.collect(&core, 2000, &mut 0).await.unwrap();
    assert_eq!(cursor()["next_ordinal"], 7);
    assert_eq!(cursor()["last_skipped_oversize_ordinal"], 4);
    assert_eq!(findings(&core, 0).unwrap()[0]["count"], 1);
    source.collect(&core, 2000, &mut 0).await.unwrap();
    let requests = history.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|request| request["from_ordinal"] == 4)
            .count(),
        1
    );
}

#[tokio::test]
async fn runner_source_checkpoints_oversize_with_a_runner_local_session_ref() {
    let scratch = ScratchDir::new("runner-oversize-local-session-ref");
    let core = store(&scratch);
    let history = runner_history(1000);
    let mut port = Oversized::new(&history, 1001);
    port.detail.as_mut().unwrap()["subject"]["session"] = json!("0123456789abcdef0123456789abcdef");
    let source = port.source();
    source.collect(&core, 2000, &mut 0).await.unwrap();
    {
        let mut messages = history.messages.lock().unwrap();
        messages.push(json!({"ordinal": 1001}));
        messages.extend(dump_pair(1002));
    }

    assert_eq!(source.collect(&core, 2000, &mut 0).await, Ok(()));
    let cursor = || load_cursor(&core, &source.source_key).unwrap().unwrap();
    let checkpoint = cursor();
    assert_eq!(checkpoint["last_skipped_oversize_ordinal"], 1001);
    assert_eq!(checkpoint["next_ordinal"], 1002);

    source.collect(&core, 2000, &mut 0).await.unwrap();
    assert_eq!(cursor()["next_ordinal"], 1004);
    assert_eq!(findings(&core, 0).unwrap()[0]["count"], 1);
}

#[tokio::test]
async fn runner_source_collects_readable_prefix_before_oversize_checkpoint() {
    let scratch = ScratchDir::new("runner-oversize-prefix");
    let core = store(&scratch);
    let history = runner_history(3);
    let port = Oversized::new(&history, 6);
    let source = port.source();
    source.collect(&core, 2000, &mut 0).await.unwrap();
    {
        let mut messages = history.messages.lock().unwrap();
        messages.extend(dump_pair(4));
        messages.push(json!({"ordinal": 6}));
        messages.extend(dump_pair(7));
    }

    source.collect(&core, 2000, &mut 0).await.unwrap();
    let found = findings(&core, 0).unwrap();
    assert_eq!(
        found.len(),
        1,
        "the result before the oversized row was lost"
    );
    assert_eq!(found[0]["count"], 1);
    let checkpoint = load_cursor(&core, &source.source_key).unwrap().unwrap();
    assert_eq!(checkpoint["next_ordinal"], 7);
    assert_eq!(checkpoint["last_skipped_oversize_ordinal"], 6);
    source.collect(&core, 2000, &mut 0).await.unwrap();
    assert_eq!(findings(&core, 0).unwrap()[0]["count"], 2);
}

#[tokio::test]
async fn oversize_after_a_reverted_ordinal_gap_still_checkpoints() {
    let scratch = ScratchDir::new("runner-oversize-after-revert");
    let core = store(&scratch);
    let history = runner_history(3);
    let port = Oversized::new(&history, 8);
    let source = port.source();
    source.collect(&core, 2000, &mut 0).await.unwrap();

    // A revert removed ordinals 4 and 5, and the runner did not reuse them.
    history.generation.lock().unwrap().0 += 1;
    {
        let mut messages = history.messages.lock().unwrap();
        messages.extend(dump_pair(6));
        messages.push(json!({"ordinal": 8}));
        messages.extend(dump_pair(9));
    }

    for pass in 0..3 {
        source
            .collect(&core, 2000, &mut 0)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "pass {pass}: the source stalls on the oversized entry after the gap: {error}"
                );
            });
    }
    let checkpoint = load_cursor(&core, &source.source_key).unwrap().unwrap();
    assert_eq!(checkpoint["next_ordinal"], 11);
    assert_eq!(checkpoint["last_skipped_oversize_ordinal"], 8);
    assert_eq!(findings(&core, 0).unwrap()[0]["count"], 2);
}

#[tokio::test]
async fn runner_source_passes_oversize_at_first_served_ordinal_above_one() {
    let history = runner_history(0);
    let port = Oversized::new(&history, 3);
    let source = port.source();
    let seeded = source.scan(Value::Null, 20).await.unwrap();
    history
        .messages
        .lock()
        .unwrap()
        .extend([json!({"ordinal": 3}), json!({"ordinal": 4})]);

    let skipped = source.scan(seeded.cursor, 20).await.unwrap();
    assert_eq!(skipped.cursor["last_skipped_oversize_ordinal"], 3);
    assert_eq!(skipped.cursor["next_ordinal"], 4);
    let next = source.scan(skipped.cursor, 20).await.unwrap();
    assert_eq!(next.cursor["next_ordinal"], 5);
}

#[tokio::test]
async fn runner_source_checkpoints_if_the_narrowed_read_still_refuses_oversize() {
    let history = runner_history(3);
    let port = Oversized {
        before: BeforePage::Refuse,
        ..Oversized::new(&history, 6)
    };
    let source = port.source();
    let seeded = source.scan(Value::Null, 20).await.unwrap();
    {
        let mut messages = history.messages.lock().unwrap();
        messages.extend(dump_pair(4));
        messages.push(json!({"ordinal": 6}));
        messages.extend(dump_pair(7));
    }

    let skipped = source.scan(seeded.cursor, 20).await.unwrap();
    assert_eq!(skipped.cursor["last_skipped_oversize_ordinal"], 6);
    assert_eq!(skipped.cursor["next_ordinal"], 7);
    let next = source.scan(skipped.cursor, 20).await.unwrap();
    assert_eq!(next.rows[0].id, "result-7:0");
    assert_eq!(next.cursor["next_ordinal"], 9);
}

#[tokio::test]
async fn runner_source_reads_forward_across_gap_when_backward_page_omits_start() {
    let history = runner_history(3);
    let port = Oversized {
        before: BeforePage::Cap(2),
        ..Oversized::new(&history, 10)
    };
    let source = port.source();
    let seeded = source.scan(Value::Null, 20).await.unwrap();
    {
        let mut messages = history.messages.lock().unwrap();
        messages.extend(dump_pair(4));
        messages.extend(dump_pair(8));
        messages.push(json!({"ordinal": 10}));
        messages.extend(dump_pair(11));
    }

    let first = source.scan(seeded.cursor, 20).await.unwrap();
    assert_eq!(first.rows[0].id, "result-4:0");
    assert_eq!(first.cursor["next_ordinal"], 6);
    assert_eq!(first.cursor[RECOVERY_CURSOR], "after-5");
    assert!(first.cursor["last_skipped_oversize_ordinal"].is_null());
    let requests = history.requests.lock().unwrap().clone();
    assert_eq!(requests[2]["before_ordinal"], 10);
    assert_eq!(requests[3]["from_ordinal"], 4);
    assert_eq!(requests[3]["limit"], 2);

    let second = source.scan(first.cursor, 20).await.unwrap();
    assert_eq!(second.rows[0].id, "result-8:0");
    assert_eq!(second.cursor["next_ordinal"], 10);
    let third = source.scan(second.cursor, 20).await.unwrap();
    assert!(third.rows.is_empty());
    assert_eq!(third.cursor["last_skipped_oversize_ordinal"], 10);
    assert!(third.cursor.get(RECOVERY_CURSOR).is_none());
    let fourth = source.scan(third.cursor, 20).await.unwrap();
    assert_eq!(fourth.rows[0].id, "result-11:0");
}

#[tokio::test]
async fn runner_source_restarts_after_the_recovery_cursor_expires() {
    let history = runner_history(3);
    let source = runner_source(&history);
    let mut seeded = source.scan(Value::Null, 20).await.unwrap();
    seeded.cursor[RECOVERY_CURSOR] = json!("after-10");
    history.generation.lock().unwrap().0 += 1;
    history.messages.lock().unwrap().extend(dump_pair(5));

    let restarted = source.scan(seeded.cursor, 20).await.unwrap();
    assert!(restarted.reset);
    assert!(restarted.cursor.get(RECOVERY_CURSOR).is_none());
    assert_eq!(restarted.rows[0].id, "result-5:0");
}

#[tokio::test]
async fn runner_source_keeps_refusing_oversize_replies_without_a_skippable_message() {
    let history = runner_history(3);
    let cursor = runner_source(&history)
        .scan(Value::Null, 20)
        .await
        .unwrap()
        .cursor;
    history.messages.lock().unwrap().push(json!({"ordinal": 4}));
    for detail in [
        None,
        Some(json!({"subject": {"kind": "session", "session": "runner-session", "ordinal": 4}})),
        Some(json!({"subject": {"kind": "message", "session": "runner-session"}})),
        Some(json!({"subject": {"kind": "message", "session": "runner-session", "ordinal": 3}})),
        Some(
            json!({"subject": {"kind": "message", "session": "runner-session", "ordinal": u64::MAX}}),
        ),
    ] {
        let port = Oversized {
            detail,
            ..Oversized::new(&history, 4)
        };
        assert!(
            matches!(port.source().scan(cursor.clone(), 20).await, Err(code) if code == "reply_too_large")
        );
    }
}
