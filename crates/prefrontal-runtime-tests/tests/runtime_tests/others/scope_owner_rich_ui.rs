//! The rich-UI carrier on session and codemode run scopes: which module is
//! listed, on which scopes, with which targets, and what is logged when none
//! can be.

use crate::rich_ui_carrier::{
    SessionTool, SessionToolsPort, CAPABILITY, MAX_CARRIER_TARGETS, SHOW_UI_TOOL, VIEW_TAG,
};
use crate::scope_owner::reserved;
use crate::scope_owner::tests::logged;
use crate::scope_owner::tests::FakePort;
use crate::scope_owner::tests::Fixture;
use crate::scope_owner::tests::CORE;
use crate::scope_owner::tests::WINDOW;
use crate::scope_owner::RunScopeOwner;
use crate::scope_owner::ScopeOwner;
use crate::scope_owner::SyncOutcome;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::session_scope::SessionScopeRow;
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use subc_protocol::scope::{ScopeCarrier, ScopeRecord};

/// The carrier the tests' catalogs verify. Not `occipital`: the carrier is
/// found by capability, never by module id.
const VIEWER: &str = "viewer";

/// Each session's tools, keyed by a worker's task id or a head's agent id.
#[derive(Default)]
struct Tools(Mutex<HashMap<String, Vec<SessionTool>>>);

impl Tools {
    fn set(&self, session: &str, tools: Vec<SessionTool>) {
        self.0.lock().unwrap().insert(session.to_owned(), tools);
    }
}

impl SessionToolsPort for Tools {
    fn session_tools(&self, row: &SessionScopeRow) -> Vec<SessionTool> {
        let key = row
            .task_id
            .as_deref()
            .or(row.agent_id.as_deref())
            .unwrap_or_default();
        self.0.lock().unwrap().get(key).cloned().unwrap_or_default()
    }
}

fn claimant(id: &str, verified: bool) -> Value {
    json!({"module_id": id, "capabilities": {"provides": [CAPABILITY]}, "nonce_verified": verified})
}

fn view(provider: &str, name: &str) -> SessionTool {
    SessionTool::new(provider, name, &["chart/v1", VIEW_TAG])
}

struct Setup {
    fixture: Fixture,
    port: Arc<FakePort>,
    tools: Arc<Tools>,
    lines: Arc<Mutex<Vec<String>>>,
}

/// An OpenCode head (no known runner) with a Broca worker (runner `broca`),
/// and a daemon catalog of `catalog`.
fn setup(label: &str, head_harness: &str, catalog: Vec<Value>) -> Setup {
    let fixture = Fixture::new(label);
    fixture.add_head("agent_head", head_harness, "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("bg_broca", "ses_head", Some("broca"));
    let port = Arc::new(FakePort::default());
    *port.catalog.lock().unwrap() = Some(Ok(catalog));
    Setup {
        fixture,
        port,
        tools: Arc::new(Tools::default()),
        lines: Arc::new(Mutex::new(Vec::new())),
    }
}

impl Setup {
    fn owner(&self) -> ScopeOwner<Arc<FakePort>> {
        self.fixture
            .owner(&self.port)
            .with_session_tools_port(self.tools.clone())
            .with_log(logged(&self.lines))
    }

    fn head_ref(&self) -> String {
        self.fixture
            .store()
            .session_scope_for_agent("agent_head")
            .unwrap()
            .unwrap()
            .scope_ref
    }

    fn lines_with(&self, needle: &str) -> Vec<String> {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains(needle))
            .cloned()
            .collect()
    }
}

/// The records of the last sync the daemon received.
fn last_sent(port: &FakePort) -> Vec<ScopeRecord> {
    port.calls().pop().expect("a sync was sent").1
}

/// The targets `carrier` has on scope `scope_ref`: `None` when the scope
/// does not list it.
fn carrier_targets(records: &[ScopeRecord], scope_ref: &str, carrier: &str) -> Option<Vec<String>> {
    let record = records
        .iter()
        .find(|record| record.scope_ref == scope_ref)
        .expect("scope was sent");
    let mut entries = record
        .carriers
        .iter()
        .filter(|entry| entry.principal == reserved(carrier));
    let entry = entries.next()?;
    assert!(entries.next().is_none(), "one entry per principal");
    Some(
        entry
            .targets
            .clone()
            .expect("the rich-UI carrier is targeted"),
    )
}

#[tokio::test]
async fn recorded_plan_queries_stop_between_unchanged_sync_passes() {
    let setup = setup(
        "rich-ui-recorded-plan-cache",
        "opencode",
        vec![claimant(VIEWER, true)],
    );
    let store = setup.fixture.store().clone();
    let runtime = crate::manager_runtime::ManagerRuntime::new_for_tests(
        store.clone(),
        setup.fixture.scratch.path().join("subc.json"),
        setup.fixture.path(),
        setup.fixture.scratch.path().join("project"),
    );
    let owner = setup
        .fixture
        .owner(&setup.port)
        .with_session_tools_port(Arc::new(runtime));
    let worker_ref = setup.fixture.task_ref("bg_broca");
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(
        store.task_recorded_plan_read_count(),
        1,
        "a cold pass reads the task's absent plan only once across all tool lookups"
    );
    assert_eq!(
        carrier_targets(&last_sent(&setup.port), &worker_ref, VIEWER),
        None
    );
    assert_eq!(owner.sync_once(1_001).await, SyncOutcome::Unchanged);
    assert_eq!(
        store.task_recorded_plan_read_count(),
        1,
        "a pass over an unchanged task must issue zero recorded-plan queries"
    );

    store
        .set_task_substrate_run_json(
            "bg_broca",
            Some(&json!({"refreshed_plan":{"composition":{"providers":[{"provider":"charts","tools":[{"name":"plot","capabilities":[VIEW_TAG]}]}]}}}).to_string()),
            1_002,
        )
        .unwrap();
    assert!(matches!(
        owner.sync_once(1_002).await,
        SyncOutcome::Sent { .. }
    ));
    assert_eq!(
        store.task_recorded_plan_read_count(),
        2,
        "a changed revision must re-read exactly once, even after caching an absent plan"
    );
    assert_eq!(
        carrier_targets(&last_sent(&setup.port), &worker_ref, VIEWER),
        Some(vec!["broca".into(), "charts".into()])
    );
    assert_eq!(owner.sync_once(1_003).await, SyncOutcome::Unchanged);
    assert_eq!(store.task_recorded_plan_read_count(), 2);
    let first = owner.scope_inputs().unwrap();
    let next = owner.scope_inputs().unwrap();
    let tools = |inputs: &crate::scope_owner::ScopeInputs| {
        inputs
            .session_tools
            .iter()
            .find(|(scope, _)| scope == &worker_ref)
            .unwrap()
            .1
            .clone()
    };
    let first = tools(&first);
    assert!(
        Arc::ptr_eq(&first, &tools(&next)),
        "unchanged input checks must share tools, not clone every tool string"
    );
    store
        .set_task_substrate_run_json("bg_broca", Some("{}"), 1_004)
        .unwrap();
    let changed = owner.scope_inputs().unwrap();
    assert!(tools(&changed).is_empty());
    assert!(!Arc::ptr_eq(&first, &tools(&changed)));
}

#[tokio::test]
async fn one_verified_carrier_is_listed_with_the_runner_and_view_providers() {
    let setup = setup(
        "rich-ui-one",
        "opencode",
        vec![
            claimant(VIEWER, true),
            json!({"module_id": "occipital", "capabilities": {"provides": ["tool-provider/v1"]}, "nonce_verified": true}),
        ],
    );
    setup.tools.set(
        "bg_broca",
        vec![
            SessionTool::new("aft", "read", &["code.read/v1"]),
            view("charts", "plot"),
            view("tables", "grid"),
            view("charts", "pie"),
        ],
    );
    let owner = setup.owner();
    owner.sync_once(1_000).await;
    let records = last_sent(&setup.port);
    let worker_ref = setup.fixture.task_ref("bg_broca");
    assert_eq!(
        carrier_targets(&records, &worker_ref, VIEWER),
        Some(vec!["broca".into(), "charts".into(), "tables".into()]),
        "the Broca worker's runner comes first, then each view provider once"
    );
    let worker = records.iter().find(|r| r.scope_ref == worker_ref).unwrap();
    assert_eq!(
        worker.carriers.last().unwrap().principal,
        reserved(VIEWER),
        "the carrier joins the worker's existing carriers"
    );
    assert_eq!(worker.carriers.len(), 6);
    let colliculus = ScopeCarrier::new(reserved("colliculus")).with_targets(Some(vec![
        "striatum".into(),
        CORE.into(),
        "cingulate".into(),
    ]));
    assert!(worker.carriers.contains(&colliculus));
    assert_eq!(
        carrier_targets(&records, &setup.head_ref(), VIEWER),
        None,
        "a head without view tools lists no carrier"
    );
    assert!(setup.lines_with("rich-UI").is_empty());
}

#[tokio::test]
async fn an_unverified_claimant_is_ignored() {
    let setup = setup(
        "rich-ui-unverified",
        "opencode",
        vec![
            claimant("pretender", false),
            json!({"module_id": "unstated", "capabilities": {"provides": [CAPABILITY]}}),
        ],
    );
    setup.tools.set("bg_broca", vec![view("charts", "plot")]);
    let owner = setup.owner();
    owner.sync_once(1_000).await;
    let worker_ref = setup.fixture.task_ref("bg_broca");
    let records = last_sent(&setup.port);
    assert_eq!(carrier_targets(&records, &worker_ref, "pretender"), None);
    assert_eq!(carrier_targets(&records, &worker_ref, "unstated"), None);

    // Beside a verified claimant, the unverified one neither competes nor is listed.
    *setup.port.catalog.lock().unwrap() = Some(Ok(vec![
        claimant("pretender", false),
        claimant(VIEWER, true),
    ]));
    owner.sync_once(2_000).await;
    let records = last_sent(&setup.port);
    assert_eq!(
        carrier_targets(&records, &worker_ref, VIEWER),
        Some(vec!["broca".into(), "charts".into()])
    );
    assert_eq!(carrier_targets(&records, &worker_ref, "pretender"), None);
    assert!(setup.lines_with("rich-UI carrier: modules").is_empty());
}

#[tokio::test]
async fn two_verified_claimants_list_neither_and_warn_once() {
    let setup = setup(
        "rich-ui-ambiguous",
        "opencode",
        vec![claimant("viewer-b", true), claimant("viewer-a", true)],
    );
    setup.tools.set("bg_broca", vec![view("charts", "plot")]);
    setup.tools.set("agent_head", vec![view("charts", "plot")]);
    let owner = setup.owner();
    for now in [1_000, 2_000, 3_000] {
        owner.sync_once(now).await;
    }
    let records = last_sent(&setup.port);
    for record in &records {
        for carrier in ["viewer-a", "viewer-b"] {
            assert_eq!(
                carrier_targets(&records, &record.scope_ref, carrier),
                None,
                "{carrier} on {}",
                record.scope_ref
            );
        }
    }
    let warnings = setup.lines_with("rich-UI carrier: modules");
    assert_eq!(
        warnings.len(),
        1,
        "one warning for the catalog, not per scope or pass: {warnings:?}"
    );
    assert!(
        warnings[0].contains("viewer-a, viewer-b"),
        "{}",
        warnings[0]
    );
}

#[tokio::test]
async fn no_view_tool_means_no_carrier() {
    let setup = setup("rich-ui-no-view", "opencode", vec![claimant(VIEWER, true)]);
    setup.tools.set(
        "bg_broca",
        vec![SessionTool::new(
            "aft",
            "read",
            &["code.read/v1", "tool.view/v2"],
        )],
    );
    let owner = setup.owner();
    owner.sync_once(1_000).await;
    let records = last_sent(&setup.port);
    for record in &records {
        assert_eq!(carrier_targets(&records, &record.scope_ref, VIEWER), None);
    }
}

#[tokio::test]
async fn over_the_target_limit_lists_none_and_logs_naming_the_session() {
    let setup = setup("rich-ui-limit", "opencode", vec![claimant(VIEWER, true)]);
    setup.fixture.launch("bg_edge", "ses_head", Some("broca"));
    let providers = |count: usize| -> Vec<SessionTool> {
        (0..count)
            .map(|i| view(&format!("m{i:02}"), "plot"))
            .collect()
    };
    // The runner counts: 16 providers and Broca make 17 targets.
    setup.tools.set("bg_broca", providers(MAX_CARRIER_TARGETS));
    // 15 providers and Broca make exactly the limit, which is listed.
    setup
        .tools
        .set("bg_edge", providers(MAX_CARRIER_TARGETS - 1));
    let owner = setup.owner();
    owner.sync_once(1_000).await;
    owner.sync_once(2_000).await;
    let records = last_sent(&setup.port);
    assert_eq!(
        carrier_targets(&records, &setup.fixture.task_ref("bg_broca"), VIEWER),
        None
    );
    assert_eq!(
        carrier_targets(&records, &setup.fixture.task_ref("bg_edge"), VIEWER)
            .map(|targets| targets.len()),
        Some(MAX_CARRIER_TARGETS)
    );
    let logs = setup.lines_with("not listed");
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert!(logs[0].contains("bg_broca"), "{}", logs[0]);
    assert!(logs[0].contains("17 targets"), "{}", logs[0]);
}

#[tokio::test]
async fn a_show_ui_scope_targets_the_runner_and_any_other_show_ui_provider() {
    let setup = setup("rich-ui-show-ui", "opencode", vec![claimant(VIEWER, true)]);
    setup.fixture.launch("bg_board", "ses_head", Some("broca"));
    // The carrier serves show_ui itself, and never targets itself.
    setup.tools.set(
        "bg_broca",
        vec![SessionTool::new(VIEWER, SHOW_UI_TOOL, &[])],
    );
    setup.tools.set(
        "bg_board",
        vec![SessionTool::new("board", SHOW_UI_TOOL, &[])],
    );
    let owner = setup.owner();
    owner.sync_once(1_000).await;
    let records = last_sent(&setup.port);
    assert_eq!(
        carrier_targets(&records, &setup.fixture.task_ref("bg_broca"), VIEWER),
        Some(vec!["broca".into()])
    );
    assert_eq!(
        carrier_targets(&records, &setup.fixture.task_ref("bg_board"), VIEWER),
        Some(vec!["broca".into(), "board".into()])
    );
}

#[tokio::test]
async fn an_unknown_runner_lists_providers_only_and_logs_once() {
    let setup = setup(
        "rich-ui-unknown-runner",
        "opencode",
        vec![claimant(VIEWER, true)],
    );
    setup.fixture.launch("bg_pi", "ses_head", Some("pi"));
    setup.tools.set("agent_head", vec![view("charts", "plot")]);
    // Nothing is left to target: no runner, and the carrier serves show_ui.
    setup
        .tools
        .set("bg_pi", vec![SessionTool::new(VIEWER, SHOW_UI_TOOL, &[])]);
    let owner = setup.owner();
    owner.sync_once(1_000).await;
    owner.sync_once(2_000).await;
    let records = last_sent(&setup.port);
    assert_eq!(
        carrier_targets(&records, &setup.head_ref(), VIEWER),
        Some(vec!["charts".into()]),
        "an OpenCode head has no known runner: providers only"
    );
    assert_eq!(
        carrier_targets(&records, &setup.fixture.task_ref("bg_pi"), VIEWER),
        None,
        "an empty target list lists no carrier"
    );
    let logs = setup.lines_with("does not know the runner");
    assert_eq!(logs.len(), 2, "one per session, not per pass: {logs:?}");
    assert!(logs.iter().any(|line| line.contains("opencode:ses_head")));
    assert!(logs.iter().any(|line| line.contains("bg_pi")));
}

#[tokio::test]
async fn a_codemode_run_lists_the_carrier_for_its_catalogs_view_tools() {
    use prefrontal_core_store::run_scope::NewOwnedRunScope;
    let setup = setup("rich-ui-run", "broca", vec![claimant(VIEWER, true)]);
    let head = setup
        .fixture
        .store()
        .session_scope_for_agent("agent_head")
        .unwrap()
        .unwrap();
    let catalog = |capabilities: Value| {
        json!([
            {"tool": "read", "module": "reader", "op": "read"},
            {"tool": "plot", "module": "charts", "op": "plot", "capabilities": capabilities},
        ])
        .to_string()
    };
    for (run_id, capabilities) in [
        ("run_view", json!(["chart/v1", VIEW_TAG])),
        ("run_plain", json!(["chart/v1"])),
    ] {
        let store = setup.fixture.store();
        store
            .insert_owned_run_scope(&NewOwnedRunScope {
                run_id: run_id.into(),
                outer_call_key: None,
                owner: prefrontal_core_store::run_scope::RunScopeOwner::Head("agent_head".into()),
                invoking_ref: head.scope_ref.clone(),
                invoking_epoch: head.scope_epoch,
                expires_at_ms: 10_000_000,
                catalog_json: catalog(capabilities),
            })
            .unwrap();
        assert!(store.start_run_scope(run_id).unwrap());
    }
    let owner = setup.owner().with_scope_apply_supported(true);
    owner.sync_once(1_000).await;
    let records = last_sent(&setup.port);
    let run = |run_id: &str| {
        setup
            .fixture
            .store()
            .owned_run_scope(run_id)
            .unwrap()
            .unwrap()
    };
    let viewed = run("run_view");
    assert_eq!(
        carrier_targets(&records, &viewed.scope_ref, VIEWER),
        Some(vec!["broca".into(), "charts".into()]),
        "the run's runner is its Broca head's"
    );
    assert_eq!(
        carrier_targets(&records, &run("run_plain").scope_ref, VIEWER),
        None
    );
    // Opening the run sends the same carriers the full sync lists.
    let opened = RunScopeOwner::run_record(&owner, &viewed).unwrap();
    let synced = records
        .iter()
        .find(|record| record.scope_ref == viewed.scope_ref)
        .unwrap();
    assert_eq!(opened.carriers, synced.carriers);
}

/// While `catalog.list` cannot be read, the carrier is undecided: a scope
/// that already listed it keeps that entry unchanged, a session that appears
/// during the outage gains none, and the next successful read decides, here
/// an empty catalog or two competing claimants, both of which list none.
#[tokio::test]
async fn an_unreadable_catalog_keeps_existing_listings_and_adds_none_until_a_read_decides() {
    let empty: Vec<Value> = Vec::new();
    let ambiguous = vec![claimant("viewer-a", true), claimant("viewer-b", true)];
    for (label, decided) in [("empty", empty), ("ambiguous", ambiguous)] {
        let setup = setup(
            &format!("rich-ui-unreadable-{label}"),
            "opencode",
            vec![claimant(VIEWER, true)],
        );
        setup.tools.set("bg_broca", vec![view("charts", "plot")]);
        let owner = setup.owner();
        owner.sync_once(1_000).await;
        let listed_ref = setup.fixture.task_ref("bg_broca");
        let listed = vec!["broca".to_owned(), "charts".to_owned()];
        assert_eq!(
            carrier_targets(&last_sent(&setup.port), &listed_ref, VIEWER),
            Some(listed.clone())
        );

        *setup.port.catalog.lock().unwrap() = Some(Err("catalog.list timed out".into()));
        setup.fixture.launch("bg_new", "ses_head", Some("broca"));
        setup.tools.set("bg_new", vec![view("charts", "plot")]);
        assert!(matches!(
            owner.sync_once(2_000).await,
            SyncOutcome::Sent { .. }
        ));
        let records = last_sent(&setup.port);
        let new_ref = setup.fixture.task_ref("bg_new");
        assert_eq!(
            carrier_targets(&records, &listed_ref, VIEWER),
            Some(listed.clone()),
            "{label}: an existing listing stays while the catalog is unreadable"
        );
        assert_eq!(
            carrier_targets(&records, &new_ref, VIEWER),
            None,
            "{label}: a session that appears during the outage gains no carrier"
        );
        // A later pass in the same outage keeps exactly the same set.
        assert!(matches!(
            owner.sync_once(3_000).await,
            SyncOutcome::Unchanged
        ));

        *setup.port.catalog.lock().unwrap() = Some(Ok(decided));
        owner.sync_once(4_000).await;
        let records = last_sent(&setup.port);
        for scope_ref in [&listed_ref, &new_ref] {
            assert_eq!(
                carrier_targets(&records, scope_ref, VIEWER),
                None,
                "{label}: the next readable catalog decides"
            );
        }
    }
}

/// When the chosen carrier is already listed on the scope for another
/// reason, its entry is widened with the view targets; if that would pass the
/// limit the entry keeps its own targets, and the log says so rather than
/// claiming the carrier is not listed.
#[tokio::test]
async fn a_carrier_that_cannot_be_widened_keeps_its_entry_and_the_log_says_so() {
    let setup = setup("rich-ui-widen", "opencode", vec![claimant("aft", true)]);
    // Broca and 14 providers add to AFT's existing targets. Broca is shared,
    // leaving 19 distinct targets, above the limit of 16.
    setup.tools.set(
        "bg_broca",
        (0..14).map(|i| view(&format!("m{i:02}"), "plot")).collect(),
    );
    let owner = setup.owner();
    owner.sync_once(1_000).await;
    let worker_ref = setup.fixture.task_ref("bg_broca");
    assert_eq!(
        carrier_targets(&last_sent(&setup.port), &worker_ref, "aft"),
        Some(vec![
            "plexus".to_owned(),
            CORE.to_owned(),
            "cingulate".to_owned(),
            "claustrum".to_owned(),
            "broca".to_owned()
        ]),
        "AFT keeps exactly the entry it is listed with anyway"
    );
    let logs = setup.lines_with(&format!("on scope {worker_ref}"));
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert!(
        logs[0].contains("keeps its existing entry") && !logs[0].contains("not listed"),
        "{}",
        logs[0]
    );
}
