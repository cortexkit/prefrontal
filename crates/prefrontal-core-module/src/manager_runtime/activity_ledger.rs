use std::sync::Arc;

use crate::activity_ledger::{ActivitySender, CAPABILITY};

use super::ManagerRuntime;

impl ManagerRuntime {
    pub fn start_activity_ledger(&self, capabilities: &[String], sender: Arc<dyn ActivitySender>) {
        self.core_ctx.activity.start(capabilities, sender);
        if capabilities
            .iter()
            .any(|capability| capability == CAPABILITY)
        {
            self.core_ctx.activity.observe_store(&self.store);
        } else {
            self.store.clear_approval_observer();
        }
    }

    /// Stop the old connection's sender but keep counting committed activities
    /// until the replacement connection starts its own sender.
    pub fn retire_activity_ledger_connection(&self) {
        self.core_ctx.activity.stop();
    }

    pub fn stop_activity_ledger(&self) {
        self.retire_activity_ledger_connection();
        self.store.clear_approval_observer();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::activity_ledger::ActivityError;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use subc_client_rs::ActivityRecordRequest;

    struct UnexpectedSend;

    #[async_trait::async_trait]
    impl ActivitySender for UnexpectedSend {
        async fn send(&self, _: ActivityRecordRequest) -> Result<(), ActivityError> {
            panic!("activities between connections must never reach the wire");
        }
    }

    #[tokio::test]
    async fn a_package_published_between_connections_still_reaches_the_stopped_ledger() {
        let scratch = ScratchDir::new("activity-ledger-package-in-gap");
        let path = scratch.path().join("store.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "activity-ledger-package",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let publish = |version: i64| {
            let manifest = format!(r#"{{"format":1,"id":"example--pack","version":{version}}}"#);
            store
                .register_flow_package("example--pack", version, &"a".repeat(64), &manifest, 1)
                .unwrap();
        };
        let manager = ManagerRuntime::new_for_tests(
            Arc::clone(&store),
            scratch.path().join("conn.json"),
            path,
            scratch.path().to_owned(),
        );
        manager.start_activity_ledger(&[CAPABILITY.to_owned()], Arc::new(UnexpectedSend));
        manager.retire_activity_ledger_connection();
        publish(1);
        assert_eq!(manager.core_ctx.activity.dropped(), 1);

        manager.stop_activity_ledger();
        publish(2);
        assert_eq!(
            manager.core_ctx.activity.dropped(),
            1,
            "full shutdown removes the observer"
        );
    }
}
