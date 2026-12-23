use std::sync::{Arc, Mutex};

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::{json, Value};
use subc_client_rs::async_trait;
use subc_protocol::{scope::ScopeStamp, ErrorBody};
use tokio::time::Instant;

use super::*;
use crate::consent_client::{tests::provider, ConsentCatalog, ConsentTransport};

#[derive(Default)]
struct Wire {
    calls: Mutex<Vec<(String, Instant)>>,
}

#[async_trait]
impl ConsentTransport for Wire {
    async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
        Ok(ConsentCatalog::from_modules(&[provider("cingulate")]))
    }

    async fn call(
        &self,
        _provider: &str,
        scope: Option<&ScopeStamp>,
        request: Value,
    ) -> Result<Value, ErrorBody> {
        assert!(scope.is_none());
        assert_eq!(request["method"], "consent.withdraw");
        let id = request["params"]["elicitation_id"].as_str().unwrap();
        self.calls.lock().unwrap().push((id.into(), Instant::now()));
        let state = match id {
            "acc_a_missing" => return Err(ErrorBody::new("elicitation_not_found", "gone")),
            "acc_a_slow" => return std::future::pending().await,
            "acc_b_expired" => "expired",
            _ => "settled",
        };
        Ok(json!({"result": {"elicitation_id": id, "kind": "tool_permission", "state": state}}))
    }
}

fn queue(store: &AlfonsoCoreStore, ids: &[&str]) {
    for id in ids {
        store
            .save_module_config(&format!("seat_permission_withdraw/{id}"), "{}", 0)
            .unwrap();
    }
}

#[tokio::test]
async fn terminal_refusals_do_not_leave_later_seat_withdrawals_queued() {
    let scratch = ScratchDir::new("seat-withdraw-terminal");
    let descriptor = dev_descriptor(
        "withdraw-test",
        scratch.path().join("core.sqlite").to_string_lossy(),
    );
    let store = Arc::new(open_migrated_for_tests(&descriptor).unwrap());
    queue(&store, &["acc_a_missing", "acc_b_expired", "acc_c_ready"]);
    let wire = Arc::new(Wire::default());
    let client = ConsentClient::new(store.clone(), wire.clone()).unwrap();

    let log = |line: &str| panic!("terminal withdrawals should not be deferred: {line}");
    withdraw_ended_seat_permissions(&store, &client, 1, &log)
        .await
        .unwrap();
    assert!(store
        .pending_seat_permission_withdrawals()
        .unwrap()
        .is_empty());
    let calls = wire.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert!(calls.iter().any(|(id, _)| id == "acc_c_ready"));
}

#[tokio::test(start_paused = true)]
async fn slow_seat_withdrawal_backs_off_without_blocking_a_later_id() {
    let scratch = ScratchDir::new("seat-withdraw-backoff");
    let descriptor = dev_descriptor(
        "withdraw-test",
        scratch.path().join("core.sqlite").to_string_lossy(),
    );
    let store = Arc::new(open_migrated_for_tests(&descriptor).unwrap());
    queue(&store, &["acc_a_slow", "acc_b_ready"]);
    let wire = Arc::new(Wire::default());
    let client = ConsentClient::new(store.clone(), wire.clone()).unwrap();
    let logs = Mutex::new(Vec::new());
    let log = |line: &str| logs.lock().unwrap().push(line.to_owned());

    withdraw_ended_seat_permissions(&store, &client, 1, &log)
        .await
        .unwrap();
    assert_eq!(
        store.pending_seat_permission_withdrawals().unwrap(),
        ["acc_a_slow"]
    );
    {
        let calls = wire.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[0].1, calls[1].1,
            "both calls start before the slow one times out"
        );
    }
    drop(client);
    drop(store);
    let store = Arc::new(open_migrated_for_tests(&descriptor).unwrap());
    let client = ConsentClient::new(store.clone(), wire.clone()).unwrap();

    for (index, due_at) in [5_001, 15_001, 45_001, 345_001].into_iter().enumerate() {
        withdraw_ended_seat_permissions(&store, &client, due_at - 1, &log)
            .await
            .unwrap();
        assert_eq!(wire.calls.lock().unwrap().len(), 2 + index);
        withdraw_ended_seat_permissions(&store, &client, due_at, &log)
            .await
            .unwrap();
        assert_eq!(wire.calls.lock().unwrap().len(), 3 + index);
    }
    assert_eq!(
        store.pending_seat_permission_withdrawals().unwrap(),
        ["acc_a_slow"]
    );
    assert!(store
        .due_seat_permission_withdrawals(645_000, 8)
        .unwrap()
        .is_empty());
    assert_eq!(
        store
            .due_seat_permission_withdrawals(645_001, 8)
            .unwrap()
            .len(),
        1
    );
    let logs = logs.lock().unwrap();
    assert_eq!(
        logs.len(),
        2,
        "log the first deferral and the transition to maximum backoff"
    );
    assert!(logs[0].contains("deferred"));
    assert!(logs[1].contains("maximum backoff"));
}
