use super::*;
use crate::app_operation::quick_sessions::turn_failures::TurnReadPort;
use cortexkit_role_llm_runner::ops::{RUN_RESULT, SESSION_HEAD};
use prefrontal_base::bus::broca_run_events::BrocaRunEvents;
use subc_client_rs::{async_trait, CallError};
use tokio::sync::{mpsc, oneshot};

type Answer = oneshot::Sender<Result<Value, CallError>>;
#[derive(Debug)]
struct Read {
    method: String,
    params: Value,
    answer: Answer,
}
struct Port {
    session: &'static str,
    reads: mpsc::UnboundedSender<Read>,
}

#[async_trait]
impl TurnReadPort for Port {
    async fn call(
        &self,
        row: &StoredSession,
        method: &str,
        params: Value,
    ) -> Result<Value, CallError> {
        assert_eq!(row.id, self.session);
        let (answer, response) = oneshot::channel();
        self.reads
            .send(Read {
                method: method.into(),
                params,
                answer,
            })
            .unwrap();
        response.await.unwrap()
    }
}

async fn request(calls: &mut mpsc::UnboundedReceiver<Read>, method: &str, params: Value) -> Answer {
    let read = tokio::time::timeout(Duration::from_secs(5), calls.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.method, method);
    assert_eq!(read.params, params);
    read.answer
}

async fn end(events: &BrocaRunEvents, seq: u64, run: &str) -> i64 {
    let at = NOW + 100_000 + i64::try_from(seq).unwrap();
    let event = activity::broca_event_of("quick-session-code", "run.ended", "epoch", seq, run);
    activity::deliver(events, &event, at).await;
    at
}

fn head(run: &str, state: &str) -> Value {
    json!({"result":{"last_run_state":{"run_id":run,"state":state}}})
}

fn ended(run: &str, state: &str) -> Value {
    json!({"result":{"run_id":run,"state":state}})
}

fn result(run: &str, sample: &str) -> Value {
    let mut result: Value = serde_json::from_str(sample).unwrap();
    result["run_id"] = json!(run);
    json!({"result":result})
}

const FAILED: &str = include_str!(
    "../../../../../test-vectors/broca-run-awaits-v1/terminal-final.after.run.result.json"
);
const WAIT: &str = include_str!(
    "../../../../../test-vectors/broca-run-awaits-v1/terminal-account.after.run.result.json"
);

/// The read of a turn whose end named its run.
async fn run_result(calls: &mut mpsc::UnboundedReceiver<Read>, run: &str) -> Answer {
    request(calls, RUN_RESULT, json!({"run_id":run})).await
}

async fn lists(module: &mut ModuleHarness, route: RouteHandle, label: &Value) -> Value {
    exchange(
        module,
        route,
        label,
        LIST,
        json!({"project_id":"proj_example"}),
    )
    .await
}

fn listed_failure(list: &Value) -> Option<&Value> {
    list["reply"]["result"]["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "qs_code")
        .unwrap_or_else(|| panic!("qs_code missing from {list}"))
        .get("last_turn_failed")
}

pub(super) async fn sample(
    state: &CoreState,
    module: &mut ModuleHarness,
    route: RouteHandle,
    label: &Value,
) -> Value {
    let (port, mut calls) = mpsc::unbounded_channel();
    let events = &BrocaRunEvents::default();
    service(state).listen_for_runs(
        events,
        Some(Arc::new(Port {
            session: "qs_code",
            reads: port,
        })),
    );
    let watch = module
        .send_request(
            route,
            json!({"method":WATCH,"params":{}}).to_string().into_bytes(),
        )
        .await;
    let mut version = watch_event(module, watch).await["version"]
        .as_i64()
        .unwrap();
    let mut changed = async |module: &mut ModuleHarness| {
        version += 1;
        assert_eq!(
            watch_event(module, watch).await,
            json!({"version":version,"changed":["qs_code"]})
        );
    };

    let first_at = end(events, 10, "r1").await;
    changed(module).await;
    let first = run_result(&mut calls, "r1").await;
    // Neither a new event nor an existing event replay waits for the runner.
    end(events, 11, "r1").await;
    end(events, 11, "r1").await;
    changed(module).await;
    assert!(
        calls.try_recv().is_err(),
        "a second read began during run.result"
    );
    first.send(Ok(result("r1", FAILED))).unwrap();
    changed(module).await;
    let mut expected = json!({"at_ms":first_at,"code":"request_invalid", "message":"400: {\"error\":{\"message\":\"The request is invalid.\"}}","in_a_row":1,
        "causes":[{"code":"turn_failed", "group":"other", "values":{"in_a_row":1}}]});
    assert_eq!(
        listed_failure(&lists(module, route, label).await),
        Some(&expected)
    );

    // A later event of the same run must not move its failure time or count.
    run_result(&mut calls, "r1")
        .await
        .send(Ok(result("r1", FAILED)))
        .unwrap();
    let second_at = end(events, 12, "r2").await;
    changed(module).await;
    let second = run_result(&mut calls, "r2").await;
    assert_eq!(
        listed_failure(&lists(module, route, label).await),
        Some(&expected)
    );
    second.send(Ok(result("r2", FAILED))).unwrap();
    changed(module).await;
    let sample = lists(module, route, label).await;
    expected["at_ms"] = json!(second_at);
    expected["in_a_row"] = json!(2);
    expected["causes"][0]["values"]["in_a_row"] = json!(2);
    assert_eq!(listed_failure(&sample), Some(&expected));

    let restarted = Service::new(Arc::clone(&state.store));
    let restarted_list = restarted.list(json!({}), &Fixture::default()).unwrap();
    let row = restarted_list["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "qs_code")
        .unwrap();
    assert_eq!(row["last_turn_failed"], expected);

    unchanged_ends(events, &mut calls).await;
    // The final read proves the preceding answers were all handled before checking the list.
    let completed = run_result(&mut calls, "r7").await;
    for _ in 0..5 {
        changed(module).await;
    }
    assert_eq!(
        listed_failure(&lists(module, route, label).await),
        Some(&expected)
    );
    completed.send(Ok(ended("r7", "completed"))).unwrap();
    changed(module).await;
    assert_eq!(listed_failure(&lists(module, route, label).await), None);

    module.cancel_request(route, watch).await;
    let _ = module.read_reply(route, watch).await;
    sample
}

async fn unchanged_ends(events: &BrocaRunEvents, calls: &mut mpsc::UnboundedReceiver<Read>) {
    end(events, 13, "r3").await;
    run_result(calls, "r3")
        .await
        .send(Ok(result("r3", WAIT)))
        .unwrap();

    end(events, 14, "r4").await;
    run_result(calls, "r4")
        .await
        .send(Ok(ended("r4", "cancelled")))
        .unwrap();

    let ended_scope = "sample-scope-ended-run";
    end(events, 15, ended_scope).await;
    let scope_ended = serde_json::from_str(include_str!(
        "../../../../../test-vectors/broca-scope-ended-v1/now.run.result.reply.json"
    ))
    .unwrap();
    run_result(calls, ended_scope)
        .await
        .send(Ok(scope_ended))
        .unwrap();

    end(events, 16, "r6").await;
    run_result(calls, "r6")
        .await
        .send(Err(CallError::OutcomeUnknown("timed out".into())))
        .unwrap();

    end(events, 17, "r7").await;
}

/// Deliver one end of Third-Party Harnesses, and return when it ended.
async fn turn_end(events: &BrocaRunEvents, seq: u64, run: Option<&str>) -> i64 {
    let at = NOW + i64::try_from(seq).unwrap();
    let mut event = activity::turn_event("quick-session-code_web", "turn_ended", seq);
    if let Some(run) = run {
        event.headers.insert("run_id".into(), run.into());
    }
    activity::deliver(events, &event, at).await;
    at
}

async fn turn_ends_rig() -> (activity::Rig, BrocaRunEvents, mpsc::UnboundedReceiver<Read>) {
    let rig = activity::Rig::new().await;
    rig.open(SESSION_WEB).await.unwrap();
    let (reads, calls) = mpsc::unbounded_channel();
    let events = BrocaRunEvents::default();
    let port = Port {
        session: "qs_code_web",
        reads,
    };
    service(&rig.state).listen_for_runs(&events, Some(Arc::new(port)));
    (rig, events, calls)
}

/// Wait until every queued end was handled, and return the recorded failure.
async fn settled_failure(
    rig: &activity::Rig,
    calls: &mut mpsc::UnboundedReceiver<Read>,
    in_a_row: u64,
) -> Value {
    let recorded = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = rig.state.store.quick_session("qs_code_web").unwrap();
            let failure = json!(row.unwrap().last_turn_failed);
            if failure["in_a_row"] == in_a_row {
                return failure;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(calls.try_recv().is_err(), "an end was read once too often");
    recorded
}

#[tokio::test]
async fn ends_that_name_their_run_each_record_their_own_outcome() {
    let (rig, events, mut calls) = turn_ends_rig().await;
    turn_end(&events, 1, Some("r1")).await;
    let first = run_result(&mut calls, "r1").await;
    turn_end(&events, 2, Some("r2")).await;
    let last_at = turn_end(&events, 3, Some("r3")).await;
    first.send(Ok(ended("r1", "completed"))).unwrap();
    for run in ["r2", "r3"] {
        run_result(&mut calls, run)
            .await
            .send(Ok(result(run, FAILED)))
            .unwrap();
    }
    let failure = settled_failure(&rig, &mut calls, 2).await;
    assert_eq!(failure["at_ms"], last_at);
}

#[tokio::test]
async fn an_end_without_a_run_leaves_the_newest_run_to_a_later_end_that_waits() {
    let (rig, events, mut calls) = turn_ends_rig().await;
    turn_end(&events, 1, None).await;
    let first = request(&mut calls, SESSION_HEAD, json!({})).await;
    // Both end while the first one's read is open.
    turn_end(&events, 2, None).await;
    let last_at = turn_end(&events, 3, None).await;
    first.send(Ok(head("r1", "completed"))).unwrap();
    request(&mut calls, SESSION_HEAD, json!({}))
        .await
        .send(Ok(head("r3", "error")))
        .unwrap();
    run_result(&mut calls, "r3")
        .await
        .send(Ok(result("r3", FAILED)))
        .unwrap();
    let failure = settled_failure(&rig, &mut calls, 1).await;
    assert_eq!(failure["at_ms"], last_at);
}
