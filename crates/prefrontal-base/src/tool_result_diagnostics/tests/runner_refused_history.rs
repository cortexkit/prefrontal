use super::*;
use cortexkit_role_llm_runner::errors::{ServedBytesChangedDetail, SERVED_BYTES_CHANGED};
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicUsize, Ordering};
use subc_protocol::ErrorBody;

struct RefusedHistory<'a> {
    history: &'a HistoryPort,
    unreadable: &'a [(RangeInclusive<u64>, &'static str)],
    refusals: AtomicUsize,
}

#[async_trait]
impl crate::runner_head::RunnerHeadPort for RefusedHistory<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let reply = self.history.call(method, params).await?;
        if method == "session.history" {
            if let Some((message, code)) =
                reply["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find_map(|message| {
                        let ordinal = message["ordinal"].as_u64().unwrap();
                        self.unreadable
                            .iter()
                            .find(|(ordinals, _)| ordinals.contains(&ordinal))
                            .map(|&(_, code)| (message, code))
                    })
            {
                self.refusals.fetch_add(1, Ordering::Relaxed);
                let mut error = ErrorBody::new(code, "the history page was refused");
                error.detail = Some(
                    serde_json::to_value(ServedBytesChangedDetail::new(
                        message["mid"].as_str().unwrap(),
                    ))
                    .unwrap(),
                );
                return Err(error);
            }
        }
        Ok(reply)
    }
}

fn refused_rows(ordinals: RangeInclusive<u64>) -> impl Iterator<Item = Value> {
    ordinals.map(|ordinal| json!({"ordinal": ordinal, "mid": format!("bad-{ordinal}")}))
}

#[tokio::test]
async fn tool_result_diagnostics_checkpoints_a_permanently_refused_history_row() {
    let scratch = ScratchDir::new("runner-refused-history");
    let core = store(&scratch);
    let history = runner_history(3);
    let port = RefusedHistory {
        history: &history,
        unreadable: &[(6..=6, SERVED_BYTES_CHANGED)],
        refusals: AtomicUsize::new(0),
    };
    let source = RunnerSource {
        port: &port,
        ..runner_source(&history)
    };
    source.collect(&core, 2000, &mut 0).await.unwrap();
    {
        let mut messages = history.messages.lock().unwrap();
        messages.extend(dump_pair(4));
        messages.push(json!({"ordinal": 6, "mid": "removed"}));
        messages.extend(dump_pair(7));
    }

    assert_eq!(source.collect(&core, 2000, &mut 0).await, Ok(()));
    let checkpoint = || load_cursor(&core, &source.source_key).unwrap().unwrap();
    assert!(checkpoint()["next_ordinal"].as_u64().unwrap() >= 7);
    let refused = port.refusals.load(Ordering::Relaxed);
    assert!(refused > 0);

    source.collect(&core, 2000, &mut 0).await.unwrap();
    assert_eq!(port.refusals.load(Ordering::Relaxed), refused);
    assert_eq!(checkpoint()["next_ordinal"], 9);
    let mut hits = core
        .diagnostics_tool_dumps(0)
        .unwrap()
        .into_iter()
        .map(|hit| hit.event_id)
        .collect::<Vec<_>>();
    hits.sort_unstable();
    assert_eq!(hits, ["result-4:0", "result-7:0"]);
}

#[tokio::test]
async fn tool_result_diagnostics_skips_consecutive_refused_rows_in_one_pass() {
    let scratch = ScratchDir::new("runner-refused-history-run");
    let core = store(&scratch);
    let history = runner_history(3);
    let first = 4;
    let count = 45;
    let after = first + count;
    let unreadable = [(first..=after - 1, SERVED_BYTES_CHANGED)];
    let port = RefusedHistory {
        history: &history,
        unreadable: &unreadable,
        refusals: AtomicUsize::new(0),
    };
    let source = RunnerSource {
        port: &port,
        ..runner_source(&history)
    };
    source.collect(&core, 2000, &mut 0).await.unwrap();
    {
        let mut messages = history.messages.lock().unwrap();
        messages.extend(refused_rows(first..=after - 1));
        messages.extend(dump_pair(after));
    }

    source.collect(&core, 2000, &mut 0).await.unwrap();
    let checkpoint = load_cursor(&core, &source.source_key).unwrap().unwrap();
    assert_eq!(checkpoint["next_ordinal"], after + 2);
    assert_eq!(checkpoint[LAST_SKIPPED_REFUSAL], after - 1);
    let hits = core.diagnostics_tool_dumps(0).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].event_id, format!("result-{after}:0"));
    let refused = port.refusals.load(Ordering::Relaxed);
    assert!(refused <= count as usize + 9, "{refused} refused calls");
    let requests = history.requests.lock().unwrap();
    let probe = requests.len() - 2;
    assert_eq!(requests[probe]["from_ordinal"], after);
    assert_eq!(requests[probe]["limit"], 1);
    assert!(requests[probe + 1]["limit"].as_u64().unwrap() > 1);
}

#[tokio::test]
async fn tool_result_diagnostics_checkpoints_at_the_refusal_and_row_bounds() {
    let history = runner_history(3);
    let first = 4;
    let last = first + MAX_REFUSED_HISTORY_SKIPS as u64 + 4;
    let unreadable = [(first..=last, SERVED_BYTES_CHANGED)];
    let port = RefusedHistory {
        history: &history,
        unreadable: &unreadable,
        refusals: AtomicUsize::new(0),
    };
    let source = RunnerSource {
        port: &port,
        ..runner_source(&history)
    };
    let seeded = source.scan(Value::Null, PASS_ROWS).await.unwrap();
    history
        .messages
        .lock()
        .unwrap()
        .extend(refused_rows(first..=last));

    let limited = source.scan(seeded.cursor, 2).await.unwrap();
    assert_eq!(limited.cursor["next_ordinal"], first + 2);
    let bounded = source.scan(limited.cursor, PASS_ROWS).await.unwrap();
    assert_eq!(
        bounded.cursor["next_ordinal"],
        first + 2 + MAX_REFUSED_HISTORY_SKIPS as u64
    );
    let finished = source.scan(bounded.cursor, PASS_ROWS).await.unwrap();
    assert_eq!(finished.cursor["next_ordinal"], last + 1);
}

#[tokio::test]
async fn tool_result_diagnostics_stops_after_skipping_the_last_history_row() {
    let history = runner_history(3);
    let port = RefusedHistory {
        history: &history,
        unreadable: &[(4..=4, SERVED_BYTES_CHANGED)],
        refusals: AtomicUsize::new(0),
    };
    let source = RunnerSource {
        port: &port,
        ..runner_source(&history)
    };
    let seeded = source.scan(Value::Null, PASS_ROWS).await.unwrap();
    history
        .messages
        .lock()
        .unwrap()
        .push(json!({"ordinal": 4, "mid": "bad-4"}));

    let skipped = source.scan(seeded.cursor, PASS_ROWS).await.unwrap();
    assert_eq!(skipped.cursor[LAST_SKIPPED_REFUSAL], 4);
    assert_eq!(skipped.cursor["next_ordinal"], 5);
    let requests = history.requests.lock().unwrap().len();
    let refused = port.refusals.load(Ordering::Relaxed);
    assert_eq!(
        requests,
        1 + refused + 1,
        "no probe beyond the confirmed head"
    );

    let idle = source
        .scan(skipped.cursor.clone(), PASS_ROWS)
        .await
        .unwrap();
    assert_eq!(idle.cursor, skipped.cursor);
    assert!(idle.rows.is_empty());
    assert_eq!(port.refusals.load(Ordering::Relaxed), refused);
    assert_eq!(history.requests.lock().unwrap().len(), requests + 2);
}

#[tokio::test]
async fn tool_result_diagnostics_saves_verified_progress_before_a_later_failure() {
    let scratch = ScratchDir::new("runner-refused-history-checkpoint");
    let core = store(&scratch);
    let history = runner_history(3);
    let port = RefusedHistory {
        history: &history,
        unreadable: &[(6..=6, SERVED_BYTES_CHANGED), (7..=7, "busy")],
        refusals: AtomicUsize::new(0),
    };
    let source = RunnerSource {
        port: &port,
        ..runner_source(&history)
    };
    source.collect(&core, 2000, &mut 0).await.unwrap();
    {
        let mut messages = history.messages.lock().unwrap();
        messages.extend(dump_pair(4));
        messages.push(json!({"ordinal": 6, "mid": "bad-6"}));
        messages.extend(dump_pair(7));
    }

    source.collect(&core, 2000, &mut 0).await.unwrap();
    let checkpoint = || load_cursor(&core, &source.source_key).unwrap().unwrap();
    let saved = checkpoint();
    assert_eq!(saved["next_ordinal"], 7);
    assert_eq!(saved[LAST_SKIPPED_REFUSAL], 6);
    let hits = core.diagnostics_tool_dumps(0).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].event_id, "result-4:0");
    let requests = history.requests.lock().unwrap();
    assert_eq!(requests.last().unwrap()["from_ordinal"], 7);
    assert_eq!(requests.last().unwrap()["limit"], 1);
    drop(requests);

    assert_eq!(
        source.collect(&core, 2000, &mut 0).await,
        Err("busy".into())
    );
    assert_eq!(checkpoint(), saved);
}

#[tokio::test]
async fn tool_result_diagnostics_pauses_at_an_unverified_ordinal_until_history_changes() {
    let scratch = ScratchDir::new("runner-refused-history-gap");
    let core = store(&scratch);
    let history = runner_history(0);
    let mut port = RefusedHistory {
        history: &history,
        unreadable: &[(3..=3, SERVED_BYTES_CHANGED)],
        refusals: AtomicUsize::new(0),
    };
    let mut source = runner_source(&history);
    source.collect(&core, 2000, &mut 0).await.unwrap();
    {
        let mut messages = history.messages.lock().unwrap();
        messages.push(json!({"ordinal": 3, "mid": "removed"}));
        messages.extend(dump_pair(4));
    }
    let key = source.key();
    let checkpoint = || load_cursor(&core, &key).unwrap().unwrap();
    source.port = &port;
    source.collect(&core, 2000, &mut 0).await.unwrap();
    assert_eq!(checkpoint()["next_ordinal"], 0);
    assert_eq!(checkpoint()[REFUSED_HISTORY]["from_ordinal"], 0);
    let refused = port.refusals.load(Ordering::Relaxed);
    let requests = history.requests.lock().unwrap().len();

    source.collect(&core, 2000, &mut 0).await.unwrap();
    assert_eq!(port.refusals.load(Ordering::Relaxed), refused);
    assert_eq!(history.requests.lock().unwrap()[requests..], [json!({})]);

    history.generation.lock().unwrap().0 += 1;
    port.unreadable = &[];
    let source = RunnerSource {
        port: &port,
        ..runner_source(&history)
    };
    source.collect(&core, 2000, &mut 0).await.unwrap();
    assert_eq!(checkpoint()["next_ordinal"], 6);
    assert!(checkpoint().get(REFUSED_HISTORY).is_none());
    assert_eq!(
        core.diagnostics_tool_dumps(0).unwrap()[0].event_id,
        "result-4:0"
    );
}

#[tokio::test]
async fn tool_result_diagnostics_retries_a_transient_history_refusal_without_advancing() {
    let scratch = ScratchDir::new("runner-refused-history-busy");
    let core = store(&scratch);
    let history = runner_history(3);
    let port = RefusedHistory {
        history: &history,
        unreadable: &[(4..=4, "busy")],
        refusals: AtomicUsize::new(0),
    };
    let source = RunnerSource {
        port: &port,
        ..runner_source(&history)
    };
    source.collect(&core, 2000, &mut 0).await.unwrap();
    let checkpoint = || load_cursor(&core, &source.source_key).unwrap().unwrap();
    let seeded = checkpoint();
    history.messages.lock().unwrap().extend(dump_pair(4));

    for pass in 1..=2 {
        assert_eq!(
            source.collect(&core, 2000, &mut 0).await,
            Err("busy".into())
        );
        assert_eq!(checkpoint(), seeded);
        assert_eq!(port.refusals.load(Ordering::Relaxed), pass);
    }
}
