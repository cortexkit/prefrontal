use std::sync::Mutex;

use prefrontal_base::import_run::{detail_with_owner_message, OwnerOutcome, OwnerRequest};
use subc_protocol::ErrorBody;
use tokio::sync::oneshot;

use super::*;

const PREPARE: &str = include_str!(
    "../../../../../../test-vectors/thalamus-reader-checks/import-media-v1/media-prepare.reply.json"
);
const INSTALL: &str = include_str!(
    "../../../../../../test-vectors/thalamus-reader-checks/import-media-v1/media-install.reply.json"
);

struct MediaOwner {
    fail_at: OwnerCall,
    other: Owner,
    discarded: Mutex<Option<oneshot::Sender<String>>>,
}

#[async_trait::async_trait]
impl Owners for MediaOwner {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        if req.call != self.fail_at {
            return self.other.call(req).await;
        }
        let captured: Value = serde_json::from_str(match req.call {
            OwnerCall::Prepare => PREPARE,
            OwnerCall::Install => INSTALL,
            _ => unreachable!(),
        })
        .unwrap();
        let error: ErrorBody = serde_json::from_value(captured["error"].clone()).unwrap();
        OwnerOutcome::Stop {
            code: error.code,
            detail: detail_with_owner_message(error.detail.unwrap(), Some(&error.message)),
        }
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        let result = self.other.discard(prepare_id).await;
        self.discarded
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .send(prepare_id.into())
            .unwrap();
        result
    }
}

pub(super) async fn capture_statuses(samples: &mut Samples) {
    for (step, case) in [
        (OwnerCall::Prepare, "status-media-prepare-refused"),
        (OwnerCall::Install, "status-media-install-refused"),
    ] {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let f = Fixture::with_store(
            ScratchDir::new(case),
            Arc::clone(&handler.state().unwrap().store),
        );
        let mut start = f.params();
        start["projects"][0]["head"]["chat"] =
            json!({"harness": "opencode2", "session": "ses_00000000000000000000000000000001"});
        let id = text(&f.start(start).await.unwrap(), "importId");
        let row_id = f.head_id(&id);
        let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
        let route = module
            .bind_route(crate::operator_app_authority::desktop_bind_request(
                204, "desktop", case,
            ))
            .await;
        let (discarded, discard) = oneshot::channel();
        f.driver_with(Arc::new(MediaOwner {
            fail_at: step,
            other: Owner::new(false),
            discarded: Mutex::new(Some(discarded)),
        }))
        .run(&id)
        .await
        .unwrap();

        let params = json!({"importId": id});
        let status = management_result(&mut module, route, STATUS, params.clone()).await;
        assert_eq!(status["import"]["state"], "stopped");
        let head = status["import"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["rowId"] == row_id)
            .unwrap();
        assert_eq!(head["state"], "failed");
        assert_eq!(head["step"], step.as_str());
        assert_eq!(head["stopped"]["code"], "unsupported");
        assert_eq!(
            head["stopped"]["detail"],
            json!({"code": "opencode_media_blob", "entry": "msg_media",
                "owner_message": "the source chat cannot be imported"})
        );
        let retry = json!({"importId": id, "rowId": row_id});
        if step == OwnerCall::Prepare {
            assert_eq!(head["agentId"], Value::Null);
            assert!(f.store.import_live_project_head(PROJECT).unwrap().is_none());
            assert_eq!(head["stopped"]["retryable"], true);
            assert_eq!(f.ops().retry(retry).unwrap()["row"]["step"], "check");
        } else {
            assert_eq!(head["agentId"], HEAD);
            assert!(f.store.import_live_project_head(PROJECT).unwrap().is_some());
            assert_eq!(head["stopped"]["retryable"], false);
            assert_eq!(f.ops().retry(retry).unwrap_err().0, "row_not_retryable");
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), discard)
                    .await
                    .expect("install refusal must schedule discard")
                    .unwrap(),
                format!("prepared-{row_id}")
            );
        }
        samples.add(case, STATUS, params, vec![status], &f.root);
    }
}
