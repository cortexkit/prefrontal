//! `session.set_model`.
use super::*;
use subc_client_rs::CallError;

const SET: &str = "session.set_model";

fn params(id: &str, model: Value) -> Value {
    json!({"id":id,"model":model})
}

fn second() -> Value {
    json!({"provider":"example","model":"second-model","variant":"high","service_tier":"fast"})
}

fn module_error(code: &str, detail: Value) -> Result<Value, CallError> {
    Err(CallError::Module(
        ErrorBody::new(code, "The runner's words.").with_detail(detail),
    ))
}

/// The changes and refusals of the running session `qs_code`, as an app gets
/// them, with the notice that every watch gets.
pub(super) async fn samples(
    module: &mut ModuleHarness,
    route: RouteHandle,
    label: &Value,
    fixture: &Fixture,
) -> Value {
    let watch_body = json!({"method":WATCH,"params":{}}).to_string();
    let watch = module.send_request(route, watch_body.into_bytes()).await;
    let baseline = watch_event(module, watch).await;

    let changed = exchange(module, route, label, SET, params("qs_code", second())).await;
    let result = &changed["reply"]["result"];
    assert_eq!(result["changed"], true, "{changed}");
    assert_eq!(result["session"]["model"], second());
    assert_eq!(result["session"]["activity"], "idle");
    let notice = module
        .observed_frames()
        .iter()
        .filter(|frame| frame.header.corr == watch && frame.header.ty == FrameType::StreamData)
        .nth(1)
        .map(|frame| serde_json::from_slice::<Value>(&frame.body).unwrap());
    let notice = match notice {
        Some(notice) => notice,
        None => watch_event(module, watch).await,
    };
    assert_eq!(notice["changed"], json!(["qs_code"]));
    assert_eq!(
        notice["version"],
        json!(baseline["version"].as_i64().unwrap() + 1)
    );
    module.cancel_request(route, watch).await;
    let _ = module.read_reply(route, watch).await;

    let same = exchange(module, route, label, SET, params("qs_code", second())).await;
    assert_eq!(same["reply"]["result"]["changed"], false, "{same}");
    let listed = exchange(module, route, label, LIST, json!({})).await;
    let rows = listed["reply"]["result"]["sessions"].as_array().unwrap();
    let row = rows.iter().find(|row| row["id"] == "qs_code").unwrap();
    assert_eq!(*row, same["reply"]["result"]["session"]);

    let mut refusals = Vec::new();
    for (code, answer, request) in [
        ("session_unknown", None, params("qs_gone", second())),
        (
            "model_unavailable",
            None,
            params(
                "qs_code",
                json!({"provider":"example","model":"unavailable"}),
            ),
        ),
        (
            "host_unavailable",
            Some(module_error(
                "fetch_unavailable",
                json!({"provider":EDITOR}),
            )),
            params("qs_code", second()),
        ),
        (
            "invalid_params",
            None,
            params("qs_code", json!("example/second-model")),
        ),
    ] {
        fixture.change_answers.lock().unwrap().extend(answer);
        let refused = exchange(module, route, label, SET, request).await;
        assert_eq!(refused["reply"]["code"], code, "{refused}");
        refusals.push(refused);
    }
    json!({"changed":changed,"notice":notice,"same_model":same,"refusals":refusals})
}

struct Opened {
    service: Service,
    fixture: Fixture,
}

async fn opened() -> Opened {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let service = Service::new(Arc::clone(&state.store));
    let fixture = Fixture::default();
    service
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .unwrap();
    Opened { service, fixture }
}

impl Opened {
    async fn set(&self, model: Value) -> Reply {
        self.service
            .set_model(params("qs_chat", model), &self.fixture)
            .await
    }

    fn answer(&self, answers: impl IntoIterator<Item = Result<Value, CallError>>) {
        self.fixture.change_answers.lock().unwrap().extend(answers);
    }

    fn sent(&self) -> Vec<Value> {
        std::mem::take(&mut self.fixture.changes.lock().unwrap())
    }

    fn stored(&self) -> ModelRef {
        row_model(
            &self
                .service
                .store
                .quick_session("qs_chat")
                .unwrap()
                .unwrap(),
        )
    }
}

fn lost() -> Result<Value, CallError> {
    Err(CallError::OutcomeUnknown("connection closed".into()))
}

#[tokio::test]
async fn a_lost_answer_repeats_the_same_change_and_then_leaves_the_row() {
    let session = opened().await;
    session.answer([lost()]);
    assert_eq!(session.set(second()).await.unwrap()["changed"], true);
    let sent = session.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
    assert_eq!(json!(session.stored()), second());

    // The runner may have taken this one, so going back to the model in the
    // row still has to reach it.
    session.answer([lost(), lost()]);
    let first = json!({"provider":"example","model":"example-model"});
    let error = session.set(first).await.unwrap_err();
    assert_eq!(error.code, "session_store_unavailable");
    assert_eq!(json!(session.stored()), second());
    session.sent();
    assert_eq!(session.set(second()).await.unwrap()["changed"], false);
    assert_eq!(session.sent()[0]["plan"]["model"], second());
}

#[tokio::test]
async fn a_change_numbered_too_low_goes_again_above_the_runners_last_one() {
    let session = opened().await;
    let stale = || module_error("generation_stale", json!({"accepted":NOW + 41}));
    session.answer([stale()]);
    session.set(second()).await.unwrap();
    let generations: Vec<_> = session
        .sent()
        .iter()
        .map(|change| change["generation"].as_i64().unwrap())
        .collect();
    assert_eq!(generations, [NOW, NOW + 42]);

    session.answer([stale(), stale()]);
    let first = json!({"provider":"example","model":"example-model"});
    let error = session.set(first).await.unwrap_err();
    assert_eq!(error.code, "host_unavailable");
    assert_eq!(json!(session.stored()), second());
}

#[tokio::test]
async fn a_refused_model_leaves_the_session_as_it_was() {
    let session = opened().await;
    let before = session.stored();
    for (reason, code) in [
        ("unsupported_model", "model_unavailable"),
        ("unsupported_tier", "model_unavailable"),
        ("something_else", "host_unavailable"),
    ] {
        session.answer([module_error("invalid_params", json!({"reason":reason}))]);
        let error = session.set(second()).await.unwrap_err();
        assert_eq!(error.code, code, "{reason}");
        assert_eq!(session.stored(), before);
        assert_eq!(session.sent().len(), 1);
    }
}

#[tokio::test]
async fn a_session_that_is_being_deleted_takes_no_other_model() {
    let session = opened().await;
    session
        .service
        .store
        .begin_quick_session_delete("delete-chat", "qs_chat")
        .unwrap();
    let error = session.set(second()).await.unwrap_err();
    assert_eq!(error.code, "session_unknown");
    assert!(session.sent().is_empty());
}
