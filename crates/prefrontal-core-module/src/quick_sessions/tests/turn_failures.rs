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
struct Port(mpsc::UnboundedSender<Read>);

#[async_trait]
impl TurnReadPort for Port {
    async fn call(
        &self,
        row: &StoredSession,
        method: &str,
        params: Value,
    ) -> Result<Value, CallError> {
        assert_eq!(row.id, "qs_code");
        let (answer, response) = oneshot::channel();
        self.0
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

async fn end(events: &BrocaRunEvents, seq: u64) -> i64 {
    let at = NOW + 100_000 + i64::try_from(seq).unwrap();
    let event = activity::broca_event("quick-session-code", "run.ended", "epoch", seq);
    activity::deliver(events, &event, at).await;
    at
}

fn head(run: &str, state: &str) -> Value {
    json!({"result":{"last_run_state":{"run_id":run,"state":state}}})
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

async fn failed_result(calls: &mut mpsc::UnboundedReceiver<Read>, run: &str) -> Answer {
    request(calls, SESSION_HEAD, json!({}))
        .await
        .send(Ok(head(run, "error")))
        .unwrap();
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
    service(state).listen_for_runs(events, Some(Arc::new(Port(port))));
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

    let first_at = end(events, 10).await;
    changed(module).await;
    let first = failed_result(&mut calls, "r1").await;
    // Neither a new event nor an existing event replay waits for the runner.
    end(events, 11).await;
    end(events, 11).await;
    changed(module).await;
    assert!(
        calls.try_recv().is_err(),
        "a second head read began during run.result"
    );
    first.send(Ok(result("r1", FAILED))).unwrap();
    changed(module).await;
    let mut expected = json!({"at_ms":first_at,"code":"request_invalid", "message":"400: {\"error\":{\"message\":\"The request is invalid.\"}}","in_a_row":1});
    assert_eq!(
        listed_failure(&lists(module, route, label).await),
        Some(&expected)
    );

    // The later event can see the same last run. It must not move its failure time or count.
    failed_result(&mut calls, "r1")
        .await
        .send(Ok(result("r1", FAILED)))
        .unwrap();
    let second_at = end(events, 12).await;
    changed(module).await;
    let second = failed_result(&mut calls, "r2").await;
    assert_eq!(
        listed_failure(&lists(module, route, label).await),
        Some(&expected)
    );
    second.send(Ok(result("r2", FAILED))).unwrap();
    changed(module).await;
    let sample = lists(module, route, label).await;
    expected["at_ms"] = json!(second_at);
    expected["in_a_row"] = json!(2);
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
    // The final head read proves the preceding answers were all handled before checking the list.
    let completed = request(&mut calls, SESSION_HEAD, json!({})).await;
    for _ in 0..5 {
        changed(module).await;
    }
    assert_eq!(
        listed_failure(&lists(module, route, label).await),
        Some(&expected)
    );
    completed.send(Ok(head("r7", "completed"))).unwrap();
    changed(module).await;
    assert_eq!(listed_failure(&lists(module, route, label).await), None);

    module.cancel_request(route, watch).await;
    let _ = module.read_reply(route, watch).await;
    sample
}

async fn unchanged_ends(events: &BrocaRunEvents, calls: &mut mpsc::UnboundedReceiver<Read>) {
    end(events, 13).await;
    failed_result(calls, "r3")
        .await
        .send(Ok(result("r3", WAIT)))
        .unwrap();

    end(events, 14).await;
    request(calls, SESSION_HEAD, json!({}))
        .await
        .send(Ok(head("r4", "cancelled")))
        .unwrap();

    end(events, 15).await;
    let scope_ended = serde_json::from_str(include_str!(
        "../../../../../test-vectors/broca-scope-ended-v1/now.session.head.reply.json"
    ))
    .unwrap();
    request(calls, SESSION_HEAD, json!({}))
        .await
        .send(Ok(scope_ended))
        .unwrap();

    end(events, 16).await;
    failed_result(calls, "r6")
        .await
        .send(Err(CallError::OutcomeUnknown("timed out".into())))
        .unwrap();

    end(events, 17).await;
}
