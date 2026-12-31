use cortexkit_role_llm_runner::head_selection::PlanModelProblem;
use prefrontal_base::import_run::{OwnerOutcome, OwnerRequest};

use super::*;

const MESSAGE: &str = "The chat's program can't use the chat's model here.";

struct ModelOwner(Owner);

#[async_trait::async_trait]
impl Owners for ModelOwner {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        match req.call {
            OwnerCall::Compose => {
                let mut binding = req.row.binding.clone().unwrap();
                binding.plan = json!({"senders": [], "model": binding.model});
                binding.plan_identity = format!("model-plan-{}", req.row.attempt);
                OwnerOutcome::Done {
                    reply: Value::Null,
                    binding: Some(binding),
                }
            }
            OwnerCall::HostStart => {
                let binding = req.row.binding.as_ref().unwrap();
                if binding.plan["model"]["model"] == "claude" {
                    OwnerOutcome::Stop {
                        code: "invalid_params".into(),
                        detail: PlanModelProblem::UnsupportedModel.detail(),
                    }
                } else {
                    assert_eq!(binding.plan["model"], replacement());
                    self.0.call(req).await
                }
            }
            _ => self.0.call(req).await,
        }
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.0.discard(prepare_id).await
    }
}

fn replacement() -> Value {
    json!({"provider":"openai", "model":"gpt-5", "variant":"low"})
}

fn request_for(f: &Fixture, id: &str) -> Value {
    json!({"importId":id, "rowId":f.head_id(id), "model":replacement()})
}

fn details(f: &Fixture) -> Value {
    prefrontal_base::agent_details::build(
        &f.store,
        json!({"agentId":HEAD}),
        NOW,
        &Default::default(),
        &Default::default(),
    )
    .unwrap()
}

pub(super) async fn capture(samples: &mut Samples) {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let row_id = f.head_id(&id);
    let ops = f.ops();
    let params = json!({"importId": id});
    let mut watch = ops.watch(params.clone()).unwrap();
    assert_eq!(watch.next().await.unwrap().unwrap()["kind"], "resync");
    let driver = f.driver_with(Arc::new(ModelOwner(Owner::new(false))));
    driver.run(&id).await.unwrap();
    let status = ops.status(params.clone()).unwrap();
    let stopped = &status["import"]["rows"][1]["stopped"];
    assert_eq!(stopped["message"], MESSAGE);
    assert_eq!(stopped["retryWith"], json!(["model"]));
    assert_eq!(stopped["retryable"], true);
    assert_eq!(
        stopped["detail"]["model"],
        json!({"provider":"anthropic", "model":"claude", "variant":"fast"})
    );
    assert_eq!(
        stopped["causes"][0],
        json!({"code":"import_model_not_usable", "group":"limit", "values":{"model":{"id":"claude"}}})
    );
    loop {
        let frame = watch.next().await.unwrap().unwrap();
        if frame["row"]["state"] == "failed" {
            assert_eq!(frame["row"]["stopped"], *stopped);
            break;
        }
        assert_ne!(
            frame["kind"], "import",
            "watch never showed the stopped row"
        );
    }
    let status_details = details(&f);
    assert_eq!(
        status_details["status"]["import"],
        json!({"importId":id, "rowId":row_id})
    );
    assert_eq!(status_details["status"]["text"], MESSAGE);
    samples.add(
        "status-model-not-usable",
        "import.status",
        params,
        vec![status],
        &f.root,
    );

    let old = f.store.import_row(&id, &row_id).unwrap().unwrap();
    let retry = request_for(&f, &id);
    let accepted = ops.retry(retry.clone()).unwrap();
    assert_eq!(accepted["row"]["state"], "pending");
    assert!(accepted["row"].get("stopped").is_none());
    samples.add(
        "retry-model-accepted",
        "import.retry",
        retry.clone(),
        vec![accepted],
        &f.root,
    );

    // The existing on-disk row decoder reads the changed binding before the driver resumes.
    let pending = f.store.import_row(&id, &row_id).unwrap().unwrap();
    assert_eq!(
        details(&f)["status"],
        json!({"state":"waiting", "code":"import_starting",
            "text":"Its imported chat is being started again.",
            "import":{"importId":id, "rowId":row_id}})
    );
    assert_eq!(pending.binding.as_ref().unwrap().model, replacement());
    assert_eq!(pending.agent_id, old.agent_id);
    assert_eq!(pending.attempt, old.attempt + 1);
    for call in [
        OwnerCall::Install,
        OwnerCall::CodeHistory,
        OwnerCall::History,
        OwnerCall::FirstView,
    ] {
        assert_eq!(pending.calls[call.as_str()], old.calls[call.as_str()]);
    }
    driver.run(&id).await.unwrap();
    let done = ops.status(json!({"importId":id})).unwrap();
    assert_eq!(done["import"]["state"], "done");
    let live = f.store.runner_head_binding(HEAD).unwrap().unwrap();
    assert_eq!(live.model, replacement());
    assert_eq!(live.plan["model"], replacement());
    assert!(live.adopted_at_ms.is_some());
    assert!(details(&f)["status"].get("import").is_none());
    assert_eq!(ops.retry(retry).unwrap_err().0, "model_not_allowed");

    capture_refused(samples).await;
}

async fn capture_refused(samples: &mut Samples) {
    let f = Fixture::new();
    let mut params = f.params();
    params["projects"][0]["head"]["chat"]["session"] = json!("changed-source");
    let id = text(&f.start(params).await.unwrap(), "importId");
    f.driver(false).run(&id).await.unwrap();
    let retry = request_for(&f, &id);
    let status = f.ops().status(json!({"importId":id})).unwrap();
    let stopped = &status["import"]["rows"][1]["stopped"];
    assert_eq!(stopped["code"], "digest_mismatch");
    assert!(stopped.get("retryWith").is_none());
    samples.refusal(
        "retry-model-not-allowed",
        "import.retry",
        retry.clone(),
        f.ops().retry(retry),
        "model_not_allowed",
        &f.root,
    );

    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    f.driver_with(Arc::new(ModelOwner(Owner::new(false))))
        .run(&id)
        .await
        .unwrap();
    let binding = f.store.runner_head_binding(HEAD).unwrap().unwrap();
    assert!(f
        .store
        .mark_runner_head_adopted(HEAD, &binding.plan_identity, NOW)
        .unwrap());
    let status = f.ops().status(json!({"importId":id})).unwrap();
    let stopped = &status["import"]["rows"][1]["stopped"];
    assert_eq!(stopped["code"], "invalid_params");
    assert!(stopped.get("retryWith").is_none());
    assert_eq!(
        f.ops().retry(request_for(&f, &id)).unwrap_err().0,
        "model_not_allowed"
    );
    assert!(details(&f)["status"].get("import").is_none());
}
