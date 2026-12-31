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
    for (code, answers, request) in [
        ("session_unknown", vec![], params("qs_gone", second())),
        (
            "model_unavailable",
            vec![],
            params(
                "qs_code",
                json!({"provider":"example","model":"unavailable"}),
            ),
        ),
        (
            "host_unavailable",
            vec![module_error(
                "fetch_unavailable",
                json!({"provider":EDITOR}),
            )],
            params("qs_code", second()),
        ),
        (
            "change_unconfirmed",
            vec![lost(), not_sent()],
            params("qs_code", second()),
        ),
        (
            "invalid_params",
            vec![],
            params("qs_code", json!("example/second-model")),
        ),
    ] {
        fixture.change_answers.lock().unwrap().extend(answers);
        let refused = exchange(module, route, label, SET, request).await;
        assert_eq!(refused["reply"]["code"], code, "{refused}");
        refusals.push(refused);
    }
    json!({"changed":changed,"notice":notice,"same_model":same,"refusals":refusals})
}

pub(super) async fn moment_samples(
    module: &mut ModuleHarness,
    route: RouteHandle,
    label: &Value,
    fixture: &Fixture,
) -> Value {
    const COSTS: &str = "session.model_change_costs";
    let id = "qs_code_web";
    let describe = json!({"capabilities":["head_selection","session_change","mid_run_model"]});
    let ready = |supported| json!({"state":"ready","baseline":{"session_capabilities":{"mid_run_model":supported}}});
    let first = json!({"provider":"example","model":"example-model","service_tier":"standard"});
    let costs = json!({"model":second(), "current":first, "ask":true,"basis":"run-3/model-1",
        "run_id":"run-3","next_step":[{"code":"reasoning_lost"}],"next_run":[]});
    fixture.model_read_answers.lock().unwrap().extend([
        Ok(describe.clone()),
        Ok(ready(true)),
        Ok(costs.clone()),
        Ok(describe.clone()),
        Ok(ready(true)),
        Ok(json!({"capabilities":["session_change"]})),
        Ok(describe.clone()),
        Ok(ready(false)),
        Ok(describe),
        Ok(ready(true)),
    ]);
    let asked = exchange(module, route, label, COSTS, params(id, second())).await;
    let mut expected = costs.clone();
    expected["id"] = json!(id);
    assert_eq!(asked["reply"]["result"], expected);

    fixture.changes.lock().unwrap().clear();
    fixture.change_answers.lock().unwrap().extend([
        lost(),
        module_error("generation_stale", json!({"accepted": NOW + 5})),
        Ok(json!({"result":{"accepted_generation":NOW+6,"model_from":"next_step"}})),
    ]);
    let changed = exchange(
        module,
        route,
        label,
        SET,
        json!({"id":id,"model":second(),
        "model_from":"next_step","model_basis":costs["basis"]}),
    )
    .await;
    assert_eq!(
        changed["reply"]["result"]["model_from"], "next_step",
        "{changed}"
    );
    assert_eq!(changed["reply"]["result"]["changed"], true);
    let sent = std::mem::take(&mut *fixture.changes.lock().unwrap());
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[0]["model_from"], "next_step");
    assert_eq!(sent[0]["model_basis"], costs["basis"]);
    assert_eq!(
        serde_json::to_vec(&sent[0]).unwrap(),
        serde_json::to_vec(&sent[1]).unwrap()
    );
    let mut renumbered = sent[0].clone();
    renumbered["generation"] = json!(NOW + 6);
    assert_eq!(renumbered, sent[2]);

    let fallback = exchange(module, route, label, COSTS, params(id, first.clone())).await;
    assert_eq!(
        fallback["reply"]["result"],
        json!({"id":id,"current":second(),"model":first,"ask":false,"next_step":[],"next_run":[]})
    );
    for costs in [&asked, &fallback] {
        let costs: cortexkit_role_llm_runner::head_selection::ModelChangeCosts =
            serde_json::from_value(costs["reply"]["result"].clone()).unwrap();
        assert!(costs.ask_consistent());
    }
    let deferred = exchange(
        module,
        route,
        label,
        SET,
        json!({"id":id,"model":first,
        "model_from":"next_step","model_basis":costs["basis"]}),
    )
    .await;
    assert_eq!(deferred["reply"]["result"]["model_from"], "next_run");
    let sent = std::mem::take(&mut *fixture.changes.lock().unwrap());
    assert_eq!(sent.len(), 1);
    assert!(sent[0].get("model_from").is_none());
    assert!(sent[0].get("model_basis").is_none());

    let after_turn = exchange(
        module,
        route,
        label,
        SET,
        json!({"id":id,"model":second(),"model_from":"next_run"}),
    )
    .await;
    assert_eq!(after_turn["reply"]["result"]["model_from"], "next_run");
    let sent = std::mem::take(&mut *fixture.changes.lock().unwrap());
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["model_from"], "next_run");
    assert!(sent[0].get("model_basis").is_none());

    let reads = std::mem::take(&mut *fixture.model_reads.lock().unwrap());
    assert_eq!(
        reads
            .iter()
            .filter(|(method, _)| method == COSTS)
            .map(|(_, params)| params)
            .collect::<Vec<_>>(),
        [&json!({"model":second()})]
    );
    json!({"supported":{"costs":asked,"change":changed,"change_after_this_turn":after_turn},"unsupported":{"costs":fallback,"change":deferred}})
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

    fn fates(&self, fates: impl IntoIterator<Item = ChangeFate>) {
        self.fixture.change_fates.lock().unwrap().extend(fates);
    }

    /// Whether it's open what became of a change.
    fn open(&self) -> bool {
        let open = self.service.store.open_quick_session_changes(None);
        !open.unwrap().is_empty()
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

fn not_sent() -> Result<Value, CallError> {
    Err(CallError::NotSent("route closed".into()))
}

fn taken(model: Value) -> ChangeFate {
    ChangeFate::Taken(serde_json::from_value(model).unwrap())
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

    // The runner may have taken this one.
    session
        .fixture
        .passed_ms
        .store(1_000, std::sync::atomic::Ordering::Relaxed);
    session.answer([lost(), lost()]);
    let first = json!({"provider":"example","model":"example-model"});
    let error = session.set(first).await.unwrap_err();
    assert_eq!(error.code, "change_unconfirmed");
    assert_eq!(json!(session.stored()), second());
    let lost_generation = session.sent()[0]["generation"].as_i64().unwrap();

    // While the runner doesn't tell, no other change goes to it.
    let error = session.set(second()).await.unwrap_err();
    assert_eq!(error.code, "change_unconfirmed");
    assert!(session.sent().is_empty());

    // Going back to the model in the row still has to reach the runner, above
    // the lost change, even after waiting for it to arrive.
    session
        .fixture
        .passed_ms
        .fetch_add(30_000, std::sync::atomic::Ordering::Relaxed);
    session.fates([ChangeFate::NotTaken]);
    assert_eq!(session.set(second()).await.unwrap()["changed"], false);
    let sent = session.sent();
    assert_eq!(sent[0]["plan"]["model"], second());
    assert!(sent[0]["generation"].as_i64().unwrap() > lost_generation);
    assert!(!session.open());
}

#[tokio::test(start_paused = true)]
async fn a_change_whose_answer_got_lost_is_in_the_list_after_a_restart() {
    let session = opened().await;
    session.answer([lost(), not_sent()]);
    let error = session.set(second()).await.unwrap_err();
    assert_eq!(error.code, "change_unconfirmed");
    assert_eq!(session.sent().len(), 2);
    assert_ne!(json!(session.stored()), second());

    // The next process knows only what the store kept.
    let next = Service::new(Arc::clone(&session.service.store));
    let (_, mut notices) = next.subscribe().unwrap();
    let open = next.store.open_quick_session_changes(None).unwrap();
    assert_eq!(open.len(), 1);
    // The first answers say nothing for sure.
    session.fates([ChangeFate::Unknown, ChangeFate::NotTaken, taken(second())]);
    next.follow_change(&open[0].session_id, &session.fixture)
        .await;

    let listed = next.list(json!({}), &session.fixture).unwrap();
    assert_eq!(listed["sessions"][0]["model"], second(), "{listed}");
    assert_eq!(notices.try_recv().unwrap().id, "qs_chat");
    assert!(notices.try_recv().is_err(), "one change makes one notice");
    assert!(!session.open());
    assert!(session.sent().is_empty(), "asking sends no plan");
}

#[tokio::test(start_paused = true)]
async fn a_lost_change_that_the_runner_never_got_is_forgotten() {
    let session = opened().await;
    let before = session.stored();
    session.answer([lost(), not_sent()]);
    session.set(second()).await.unwrap_err();
    session.fates(std::iter::repeat_n(ChangeFate::NotTaken, 4));
    let lost_at = tokio::time::Instant::now();
    session
        .service
        .follow_change("qs_chat", &session.fixture)
        .await;
    assert!(
        lost_at.elapsed() >= Duration::from_secs(30),
        "the lost message can still arrive for a while"
    );
    assert!(!session.open());
    assert_eq!(session.stored(), before);
}

/// A runner that is updated answers nothing for longer than the first questions
/// take. The session must still show its new model without another change and
/// without a restart of core.
#[tokio::test(start_paused = true)]
async fn a_lost_change_is_asked_about_until_the_runner_answers() {
    let session = opened().await;
    session.answer([lost(), not_sent()]);
    session.set(second()).await.unwrap_err();
    session.fates(std::iter::repeat_n(ChangeFate::Unknown, 12));
    session.fates([taken(second())]);
    let lost_at = tokio::time::Instant::now();
    let follow = || session.service.follow_change("qs_chat", &session.fixture);
    // Every refused repeat asks for a follower. Only the first one stays.
    let repeat = async {
        tokio::task::yield_now().await;
        follow().await;
        assert_eq!(lost_at.elapsed(), Duration::ZERO);
    };
    tokio::join!(follow(), repeat);

    assert_eq!(json!(session.stored()), second());
    assert!(!session.open());
    assert!(session.fixture.change_fates.lock().unwrap().is_empty());
    // 1, 3, 10 and 30 seconds, then 40, 80, 160 and 320, then ten minutes each.
    assert_eq!(lost_at.elapsed().as_secs(), 30 + 600 + 5 * 600);
}

#[tokio::test]
async fn the_next_change_first_settles_the_lost_one() {
    let session = opened().await;
    session.answer([lost(), lost()]);
    session.set(second()).await.unwrap_err();
    session.sent();

    // The runner has the lost change. Nobody saw that yet, so choosing the same
    // model again changes what the app shows.
    session.fates([taken(second())]);
    assert_eq!(session.set(second()).await.unwrap()["changed"], true);
    assert_eq!(json!(session.stored()), second());
    assert_eq!(session.sent().len(), 1);
    assert!(!session.open());
}

/// A version before this one read the clock again after it had numbered the
/// change, so the store can name a time that the runner never got.
#[tokio::test(start_paused = true)]
async fn a_change_that_the_runner_took_with_a_lower_number_is_saved_after_a_restart() {
    // The runner's last number lies just below the recorded one, or so far below
    // that only the session's model tells.
    for behind in [1, 5_000] {
        let session = opened().await;
        session.answer([lost(), not_sent()]);
        session.set(second()).await.unwrap_err();
        let next = Service::new(Arc::clone(&session.service.store));
        let open = next.store.open_quick_session_changes(None).unwrap();
        let accepted = u64::try_from(open[0].generation - behind).unwrap();
        *session.fixture.runner_model.lock().unwrap() =
            Some((accepted, serde_json::from_value(second()).unwrap()));
        next.follow_inherited_change("qs_chat", &session.fixture)
            .await;
        assert_eq!(json!(session.stored()), second(), "{behind} ms behind");
        assert!(!session.open());
    }
}

/// A version before this one marked the plan as taken first and saved the model
/// afterwards, and it can have stopped in between.
#[tokio::test(start_paused = true)]
async fn a_change_marked_as_taken_without_its_model_is_saved_after_a_restart() {
    let session = opened().await;
    let before = session.stored();
    let store = &session.service.store;
    assert!(store.quick_sessions_with_taken_change().unwrap().is_empty());
    session.set(second()).await.unwrap();
    let row = store.quick_session("qs_chat").unwrap().unwrap();
    let row = super::super::model::with_model(&row, &before);
    store
        .finish_quick_session_change(&row, true, None, NOW)
        .unwrap();
    assert_eq!(session.stored(), before);
    assert!(!session.open());

    let changed = store.quick_sessions_with_taken_change().unwrap();
    assert_eq!(changed, ["qs_chat"]);
    *session.fixture.runner_model.lock().unwrap() = Some((
        u64::try_from(NOW).unwrap(),
        serde_json::from_value(second()).unwrap(),
    ));
    session
        .service
        .check_changed_model("qs_chat", &session.fixture)
        .await;
    assert_eq!(json!(session.stored()), second());
}

#[tokio::test(start_paused = true)]
async fn another_choice_waits_while_a_lost_change_can_still_arrive() {
    let session = opened().await;
    session.answer([lost(), lost()]);
    session.set(second()).await.unwrap_err();
    session.sent();
    let open = || {
        let store = &session.service.store;
        store.open_quick_session_changes(Some("qs_chat")).unwrap()
    };
    let lost_change = open();
    assert_eq!(lost_change.len(), 1);

    session.fates([ChangeFate::NotTaken]);
    session.answer([module_error("session_persona_archive_missing", json!({}))]);
    let error = session
        .set(json!({"provider":"example","model":"example-model"}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "change_unconfirmed");
    assert!(session.sent().is_empty());
    assert_eq!(open(), lost_change);

    session.fates([taken(second())]);
    session
        .service
        .follow_change("qs_chat", &session.fixture)
        .await;
    assert_eq!(json!(session.stored()), second());
}

#[test]
fn a_runner_tells_by_its_own_records_what_became_of_a_change() {
    use lost_changes::{read_accepted, read_model};
    let baseline = |sample: &str| Ok(serde_json::from_str(sample).unwrap());
    let pending = include_str!(
        "../../../../../test-vectors/broca-session-change-v1/session.baseline.pending.json"
    );
    let initial = include_str!(
        "../../../../../test-vectors/broca-session-change-v1/session.baseline.initial.json"
    );
    assert_eq!(read_accepted(baseline(pending), 1), Some(true));
    assert_eq!(read_accepted(baseline(pending), 2), Some(false));
    assert_eq!(read_accepted(baseline(initial), 1), Some(false));
    let not_yet = Ok(json!({"result":{"state":"not_yet"}}));
    assert_eq!(read_accepted(not_yet, 1), Some(false));
    for silent in [
        lost(),
        not_sent(),
        module_error("runner_restarting", json!({})),
    ] {
        assert_eq!(read_accepted(silent, 1), None);
    }

    let refreshed = include_str!(
        "../../../../../test-vectors/broca-head-selection-v2/after/session.head-refreshed.json"
    );
    let model = read_model(Ok(serde_json::from_str(refreshed).unwrap()));
    assert_eq!(
        json!(model),
        json!({"provider":"openai","model":"test-ultrafast","service_tier":"fast"})
    );
    // A chat that nobody wrote in yet names no model.
    assert_eq!(read_model(Ok(json!({"result":{}}))), None);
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
    for (reason, code, field) in [
        (
            "unsupported_model",
            "model_unavailable",
            Some("model.variant"),
        ),
        (
            "unsupported_tier",
            "model_unavailable",
            Some("model.variant"),
        ),
        ("something_else", "host_unavailable", None),
    ] {
        let detail = json!({"field":"model.variant", "reason":reason});
        session.answer([module_error("invalid_params", detail)]);
        let error = session.set(second()).await.unwrap_err();
        assert_eq!(error.code, code, "{reason}");
        assert_eq!(error.detail.unwrap()["field"].as_str(), field, "{reason}");
        assert_eq!(session.stored(), before);
        assert_eq!(session.sent().len(), 1);
        assert!(!session.open(), "a refusal leaves nothing to ask about");
    }
}

/// A new quick session with a model or an effort that the program doesn't know offers
/// another model, not another program.
#[test]
fn a_first_message_refused_for_its_model_names_the_model() {
    let recorded = include_str!(
        "../../../../../test-vectors/thalamus-model-unavailable-v1.1/plan-unsupported-model.json"
    );
    let error: ErrorBody = serde_json::from_str(recorded).unwrap();
    assert_eq!(
        super::super::live::start_refusal_code(&error),
        "model_unavailable"
    );
    let other = ErrorBody::new("invalid_params", "The plan is malformed.");
    assert_eq!(
        super::super::live::start_refusal_code(&other),
        "host_unavailable"
    );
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
