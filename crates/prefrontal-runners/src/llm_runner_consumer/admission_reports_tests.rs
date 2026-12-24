use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct AdmissionDescribeTransport {
    pub reply: std::sync::Mutex<Value>,
    pub calls: AtomicUsize,
}

pub fn description(declared: bool) -> Value {
    json!({"result": {
        "majors": [{"version": "llm-runner/v1", "ops": []}],
        "capabilities": if declared {
            vec![cortexkit_role_llm_runner::capabilities::ADMISSION_REPORTS]
        } else { vec![] },
    }})
}

impl RawCallTransport for AdmissionDescribeTransport {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(request["method"], "role.describe");
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(serde_json::to_vec(&*self.reply.lock().unwrap()).unwrap())
        })
    }
}

pub fn consumer(declared: bool) -> (Arc<LlmRunnerConsumer>, Arc<AdmissionDescribeTransport>) {
    let transport = Arc::new(AdmissionDescribeTransport {
        reply: std::sync::Mutex::new(description(declared)),
        calls: AtomicUsize::new(0),
    });
    let consumer = crate::test_support::runner::consumer_with_raw_call_transport(transport.clone());
    (Arc::new(consumer), transport)
}

pub fn run_state(runner_chose: bool, declared: bool, run: &str) -> LlmRunnerRunState {
    let mut state = LlmRunnerRunState::default();
    let send = RecordedSend {
        send_id: "admission-send".into(),
        request: json!({"auth": if runner_chose { json!({"method":"apikey"}) }
            else { json!({"method":"apikey", "account":"key"}) }})
        .into(),
        project_root: None,
        scope: None,
    };
    state.account_ownership.insert(
        send.send_id.clone(),
        account_routing::AccountOwnership {
            runner_module: "broca".into(),
            routed_accounts: Some(if runner_chose {
                vec!["apikey".into()]
            } else {
                vec![]
            }),
            follows_account_choice: Some(true),
            admission_reports: declared,
        },
    );
    state.run_sends.insert(run.into(), send.clone());
    state.last_send = Some(send);
    state.active_run_id = Some(run.into());
    state
}

pub fn admission(runner_chose: bool, declared: bool, send_id: &str) -> AdmissionSend {
    let state = run_state(runner_chose, declared, "run");
    let mut recorded = state.last_send.unwrap();
    let ownership = state.account_ownership[&recorded.send_id].clone();
    recorded.send_id = send_id.into();
    AdmissionSend {
        recorded,
        ownership,
    }
}

#[cfg(test)]
#[tokio::test]
async fn admission_reports_uses_the_stored_holder_despite_describe_changes() {
    for runner_chose in [false, true] {
        for declared in [false, true] {
            let state = run_state(runner_chose, declared, "run");
            let (consumer, transport) = consumer(declared);
            consumer
                .role_description_fresh(consumer.connection_epoch())
                .await
                .unwrap();
            *transport.reply.lock().unwrap() = description(!declared);
            consumer
                .role_description_fresh(consumer.connection_epoch())
                .await
                .unwrap();
            assert_eq!(
                run_reports_admissions(&state, Some("run")),
                runner_chose && declared
            );
            assert!(!run_reports_admissions(&state, Some("unknown")));
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn admission_reports_missing_snapshot_keeps_core_policy_even_after_describe_recovers() {
    let (consumer, transport) = consumer(false);
    *transport.reply.lock().unwrap() =
        json!({"error": {"code":"unavailable", "message":"offline"}});
    assert!(consumer
        .role_description_fresh(consumer.connection_epoch())
        .await
        .is_err());
    let mut state = run_state(true, true, "run");
    state.account_ownership.clear();
    state.runner_owned_sends.insert("admission-send".into());
    assert!(!run_reports_admissions(&state, Some("run")));
    *transport.reply.lock().unwrap() = description(true);
    consumer
        .role_description_fresh(consumer.connection_epoch())
        .await
        .unwrap();
    assert!(!run_reports_admissions(&state, Some("run")));
    assert_eq!(transport.calls.load(Ordering::SeqCst), 2);
}

#[cfg(test)]
#[test]
fn admission_reports_core_named_accounts_remain_core_on_routed_account_runners() {
    for method in ["apikey", "oauth", "chatgpt"] {
        let mut state = run_state(true, true, "run");
        state
            .account_ownership
            .get_mut("admission-send")
            .unwrap()
            .routed_accounts = Some(vec![method.into()]);
        Arc::make_mut(&mut state.run_sends.get_mut("run").unwrap().request)["auth"] =
            json!({"method":method});
        assert!(run_reports_admissions(&state, Some("run")));
        Arc::make_mut(&mut state.run_sends.get_mut("run").unwrap().request)["auth"]["account"] =
            json!("core-named");
        assert!(!run_reports_admissions(&state, Some("run")));
    }
}
