use super::*;

fn choice() -> ModelMoment {
    ModelMoment::take(&mut json!({"model_from":"next_step","model_basis":"run-1/model-1"}))
        .ok()
        .flatten()
        .unwrap()
}

fn declare(runner: &Runner) {
    *runner.capabilities.lock().unwrap() = Some(vec![model_moment::GROUP.into()]);
}

#[test]
fn a_model_moment_refuses_nulls_and_basis_without_a_next_step() {
    for mut params in [
        json!({"model_from":null}),
        json!({"model_from":"after_turn"}),
        json!({"model_basis":"run-1"}),
        json!({"model_from":"next_run","model_basis":"run-1"}),
        json!({"model_from":"next_step","model_basis":null}),
        json!({"model_from":"next_step","model_basis":""}),
    ] {
        assert!(ModelMoment::take(&mut params).is_err());
    }
}

struct Recomposer(Runner);

#[async_trait]
impl RunnerHeadPort for Recomposer {
    fn declared_capabilities(&self) -> Option<Vec<String>> {
        self.0.declared_capabilities()
    }

    async fn recompose_plan(
        &self,
        _: &RunnerHeadBinding,
        saved: &Value,
        _: bool,
    ) -> Result<Option<crate::fetch_plan::plan::FetchPlan>, ErrorBody> {
        let mut composition = crate::fetch_plan::plan::build_plan(&Default::default()).unwrap();
        composition.value = saved.clone();
        Ok(Some(composition))
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        if method == "session.baseline" {
            return pending(0);
        }
        self.0.call(method, params).await
    }
}

#[tokio::test]
async fn chosen_model_replays_the_same_bytes_but_an_owner_refresh_omits_the_moment() {
    let (store, binding) = setup();
    let mut new = plan("new", &["a", "b"]);
    new["model"] = json!({"provider":"test","model":"chosen"});
    let first = runner(vec![Err(ErrorBody::new(
        "runner_head_outcome_unknown",
        "lost",
    ))]);
    declare(&first);
    let error = refresh_chosen_model(
        &store,
        &binding,
        &first,
        ChosenModelPlan::Existing(&new),
        Some(&choice()),
        2,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "runner_head_outcome_unknown");
    let original = first.calls.lock().unwrap()[0].1.clone();
    assert_eq!(original["model_from"], "next_step");
    assert_eq!(original["model_basis"], "run-1/model-1");

    let retry = runner(vec![pending(0), accepted(1, Policy::Immediately)]);
    declare(&retry);
    reconcile_status_only(&store, &binding, &retry, 3)
        .await
        .unwrap();
    {
        let calls = retry.calls.lock().unwrap();
        assert_eq!(calls[0].0, "session.baseline");
        assert_eq!(calls[1].0, "session.refresh");
        assert_eq!(
            serde_json::to_vec(&calls[1].1).unwrap(),
            serde_json::to_vec(&original).unwrap()
        );
    }

    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let owner = runner(vec![pending(1), accepted(2, Policy::Immediately)]);
    declare(&owner);
    refresh(
        &store,
        &binding,
        &owner,
        &binding.plan,
        Some(Policy::Immediately),
        false,
        4,
    )
    .await
    .unwrap();
    let mut expected = original;
    let object = expected.as_object_mut().unwrap();
    object.remove("model_from");
    object.remove("model_basis");
    expected["generation"] = json!(2);
    assert_eq!(owner.calls.lock().unwrap()[1].1, expected);
}

#[tokio::test]
async fn when_mid_run_model_is_no_longer_declared_the_unsent_moment_is_given_up() {
    let (store, binding) = setup();
    let mut new = plan("new", &["a", "b"]);
    new["model"] = json!({"provider":"test","model":"chosen"});
    let first = runner(vec![Err(ErrorBody::new(
        "runner_head_outcome_unknown",
        "lost",
    ))]);
    declare(&first);
    let result = refresh_chosen_model(
        &store,
        &binding,
        &first,
        ChosenModelPlan::Existing(&new),
        Some(&choice()),
        2,
    )
    .await;
    assert_eq!(result.unwrap_err().code, "runner_head_outcome_unknown");

    let replacement = Recomposer(runner(vec![accepted(2, Policy::Immediately)]));
    reconcile_status_only(&store, &binding, &replacement, 3)
        .await
        .unwrap();
    let calls = replacement.0.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1["generation"], 2);
    assert_eq!(calls[0].1["plan"]["model"], new["model"]);
    assert!(calls[0].1.get("model_from").is_none());
    assert!(calls[0].1.get("model_basis").is_none());
    assert_eq!(
        store
            .typed_runner_head_journal("head", 1)
            .unwrap()
            .unwrap()
            .outcome,
        Some(Outcome::Superseded)
    );
}

#[tokio::test]
async fn stale_recomposition_keeps_the_chosen_moment_and_basis() {
    let (store, binding) = setup();
    let mut new = plan("new", &["a", "b"]);
    new["model"] = json!({"provider":"test","model":"chosen"});
    let first = runner(vec![Err(ErrorBody::new(
        "runner_head_outcome_unknown",
        "lost",
    ))]);
    declare(&first);
    let error = refresh_chosen_model(
        &store,
        &binding,
        &first,
        ChosenModelPlan::Existing(&new),
        Some(&choice()),
        2,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "runner_head_outcome_unknown");

    let replacement = Recomposer(runner(vec![
        Err(ErrorBody::new("plan_stale", "changed")),
        accepted(2, Policy::Immediately),
    ]));
    declare(&replacement.0);
    reconcile_status_only(&store, &binding, &replacement, 3)
        .await
        .unwrap();
    let calls = replacement.0.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1["generation"], 2);
    assert_eq!(calls[1].1["model_from"], "next_step");
    assert_eq!(calls[1].1["model_basis"], "run-1/model-1");
}
