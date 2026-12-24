use crate::rich_ui_carrier::*;
use prefrontal_core_store::session_scope::{SessionScopeKind, SessionScopeRow};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;

#[tokio::test]
async fn unchanged_scope_sync_does_not_decode_head_or_read_worker_plans() {
    use crate::scope_owner::tests::{FakePort, Fixture};
    use crate::scope_owner::SyncOutcome;
    use prefrontal_core::manager::ManagerTaskStore;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Plans {
        store: Arc<AlfonsoCoreStore>,
        head_decodes: AtomicUsize,
    }

    impl SessionToolsPort for Plans {
        fn session_tools(&self, _: &SessionScopeRow) -> Vec<SessionTool> {
            Vec::new()
        }

        fn try_session_plan_providers(
            &self,
            row: &SessionScopeRow,
        ) -> Result<BTreeSet<String>, String> {
            match row.kind {
                SessionScopeKind::Head => head_plan_providers_with(&self.store, row, |json| {
                    self.head_decodes.fetch_add(1, Ordering::Relaxed);
                    serde_json::from_str(json).map_err(|e| e.to_string())
                })
                .map(Option::unwrap_or_default),
                SessionScopeKind::Worker => recorded_plan_providers(&self.store, row),
            }
        }
    }

    let fixture = Fixture::new("awaited-work-sync-plan-cost");
    fixture.add_head("head", "broca", "ses_head");
    fixture.launch("worker", "ses_head", Some("broca"));
    let plan = |provider| json!({"composition":{"providers":[{"provider":provider,"tools":[]}]}});
    let db = rusqlite::Connection::open(fixture.path()).unwrap();
    db.execute(
        "INSERT INTO runner_head_binding (agent_id, runner_module, harness, native_session,
           project_root, model_json, plan_json, plan_identity, created_at_ms, updated_at_ms)
         VALUES ('head','broca','broca','ses_head','/head','{}',?1,'first',1,1)",
        [plan("charts").to_string()],
    )
    .unwrap();
    fixture
        .store()
        .set_task_substrate_run_json(
            "worker",
            Some(&json!({"refreshed_plan":plan("charts")}).to_string()),
            10,
        )
        .unwrap();
    let plans = Arc::new(Plans {
        store: fixture.store().clone(),
        head_decodes: AtomicUsize::new(0),
    });
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port).with_session_tools_port(plans.clone());
    let counts = || {
        (
            plans.head_decodes.load(Ordering::Relaxed),
            fixture.store().task_recorded_plan_read_count(),
        )
    };

    assert!(matches!(
        owner.sync_once(100).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(
        counts(),
        (1, 1),
        "the first pass decodes each new plan once"
    );
    assert_eq!(owner.sync_once(101).await, SyncOutcome::Unchanged);
    assert_eq!(
        counts(),
        (1, 1),
        "an unchanged pass must not reload either plan"
    );

    db.execute(
        "UPDATE runner_head_binding SET plan_identity='second', plan_json=?1 WHERE agent_id='head'",
        [plan("tables").to_string()],
    )
    .unwrap();
    assert!(matches!(
        owner.sync_once(102).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(counts(), (2, 1), "only the changed head plan is decoded");
    let calls = port.calls();
    let head = calls[1]
        .1
        .iter()
        .find(|record| record.kind == subc_protocol::scope::ScopeKind::Head)
        .unwrap();
    assert!(head
        .carriers
        .iter()
        .any(|c| c.principal == crate::scope_owner::reserved("tables")));
    assert!(!head
        .carriers
        .iter()
        .any(|c| c.principal == crate::scope_owner::reserved("charts")));
}
