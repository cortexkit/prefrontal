//! The samples in `test-vectors/rich-ui-carrier-v1/` are the scope records a
//! full scope sync sends the daemon, captured through the scope owner's real
//! carrier resolution (`catalog.list` → `choose_carrier`) and listing
//! (`listing` → `add_carrier`) path. Each session's tools are read through
//! core's own projections: a head's registered catalog through
//! `catalog_tools`, a worker's accepted plan through `remember_sent_plan` and
//! `sent_plan_tools`, the in-memory plan store the manager runtime reads
//! first.
//!
//! `UPDATE_RICH_UI_CARRIER_VECTORS=1` rewrites the files; without it the test
//! compares them byte for byte, `SHA256SUMS` included.
//! `PRINT_RICH_UI_CARRIER_VECTORS=1` prints the generated map as base64 JSON
//! instead, for carrying captures off a remote runner.

#[cfg(test)]
use super::*;
#[cfg(test)]
use crate::rich_ui_carrier::{
    catalog_tools, remember_sent_plan, sent_plan_tools, SessionTool, SessionToolsPort, CAPABILITY,
    MAX_CARRIER_TARGETS, SHOW_UI_TOOL, VIEW_TAG,
};
#[cfg(test)]
use base64::Engine;
#[cfg(test)]
use std::collections::BTreeMap;

/// The carrier module in these samples. The scope owner finds it by
/// capability only; the id is just what a verified Occipital would declare.
#[cfg(test)]
const CARRIER: &str = "occipital";

/// The tools of each session, as core holds them: a head's registered
/// catalog by agent id, a worker's accepted plan by task id.
#[cfg(test)]
#[derive(Default)]
struct Sources {
    heads: Mutex<HashMap<String, Vec<Value>>>,
    plans: Mutex<HashMap<String, Value>>,
}

#[cfg(test)]
impl SessionToolsPort for Sources {
    fn session_tools(&self, row: &SessionScopeRow) -> Vec<SessionTool> {
        match row.kind {
            SessionScopeKind::Head => row
                .agent_id
                .as_deref()
                .and_then(|agent| self.heads.lock().unwrap().get(agent).cloned())
                .map(|tools| catalog_tools(&tools))
                .unwrap_or_default(),
            SessionScopeKind::Worker => {
                // Record the plan as the runner consumer does when it sends a
                // session its plan, then read it back the way the manager
                // runtime does.
                if let Some(plan) = row
                    .task_id
                    .as_deref()
                    .and_then(|task| self.plans.lock().unwrap().get(task).cloned())
                {
                    remember_sent_plan(&row.scope_ref, &plan);
                }
                sent_plan_tools(&row.scope_ref).unwrap_or_default()
            }
        }
    }
}

#[cfg(test)]
fn verified(id: &str) -> Value {
    json!({"module_id": id, "capabilities": {"provides": [CAPABILITY]}, "nonce_verified": true})
}

#[cfg(test)]
fn provider_only(id: &str) -> Value {
    json!({"module_id": id, "capabilities": {"provides": ["tool-provider/v1"]}, "nonce_verified": true})
}

/// One tool of a head's registered catalog, in the fields core projects.
#[cfg(test)]
fn head_tool(module: &str, name: &str, capabilities: &[&str]) -> Value {
    json!({"module_id": module, "name": name, "capabilities": capabilities})
}

/// An accepted plan's composition: one entry per provider, in order.
#[cfg(test)]
fn plan(providers: &[(&str, &[(&str, &[&str])])]) -> Value {
    let providers: Vec<Value> = providers
        .iter()
        .map(|(provider, tools)| {
            let tools: Vec<Value> = tools
                .iter()
                .map(|(name, capabilities)| json!({"name": name, "capabilities": capabilities}))
                .collect();
            json!({"provider": provider, "tools": tools})
        })
        .collect();
    json!({"composition": {"providers": providers}})
}

/// A plan granting one `tool.view/v1` tool from each of `count` providers.
#[cfg(test)]
fn many_views(count: usize) -> Value {
    let names: Vec<String> = (0..count).map(|i| format!("m{i:02}")).collect();
    let entries: Vec<(&str, &[(&str, &[&str])])> = names
        .iter()
        .map(|name| {
            let tools: &[(&str, &[&str])] = &[("plot", &["chart/v1", VIEW_TAG])];
            (name.as_str(), tools)
        })
        .collect();
    plan(&entries)
}

/// A session a sample reports on.
#[cfg(test)]
enum Subject {
    /// The head `agent_head`, with its registered catalog.
    Head(Vec<Value>),
    /// A worker launched under the head, with its accepted plan.
    Worker {
        task: &'static str,
        substrate: &'static str,
        plan: Value,
    },
}

#[cfg(test)]
struct Case {
    name: &'static str,
    head_harness: &'static str,
    catalog: Result<Vec<Value>, String>,
    subjects: Vec<Subject>,
}

#[cfg(test)]
fn cases() -> Vec<Case> {
    let read: (&str, &[&str]) = ("read", &["code.read/v1"]);
    vec![
        Case {
            name: "head-view-tool",
            head_harness: "broca",
            catalog: Ok(vec![verified(CARRIER), provider_only("aft")]),
            subjects: vec![Subject::Head(vec![
                head_tool("aft", "read", &["code.read/v1"]),
                head_tool("charts", "plot", &["chart/v1", VIEW_TAG]),
            ])],
        },
        Case {
            name: "worker-plan-show-ui",
            head_harness: "opencode",
            catalog: Ok(vec![verified(CARRIER)]),
            subjects: vec![Subject::Worker {
                task: "bg_worker",
                substrate: "broca",
                plan: plan(&[("aft", &[read]), ("board", &[(SHOW_UI_TOOL, &[])])]),
            }],
        },
        Case {
            name: "ambiguous-catalog",
            head_harness: "broca",
            catalog: Ok(vec![verified("viewer-b"), verified(CARRIER)]),
            subjects: vec![Subject::Head(vec![head_tool(
                "charts",
                "plot",
                &["chart/v1", VIEW_TAG],
            )])],
        },
        Case {
            name: "catalog-unreadable",
            head_harness: "broca",
            catalog: Err("catalog.list timed out".into()),
            subjects: vec![Subject::Head(vec![head_tool(
                "charts",
                "plot",
                &["chart/v1", VIEW_TAG],
            )])],
        },
        Case {
            name: "opencode-head-no-runner",
            head_harness: "opencode",
            catalog: Ok(vec![verified(CARRIER)]),
            subjects: vec![Subject::Head(vec![
                head_tool("aft", "read", &["code.read/v1"]),
                head_tool("charts", "plot", &["chart/v1", VIEW_TAG]),
            ])],
        },
        Case {
            name: "target-cap",
            head_harness: "opencode",
            catalog: Ok(vec![verified(CARRIER)]),
            subjects: vec![
                // 15 providers and the Broca runner: exactly the limit.
                Subject::Worker {
                    task: "bg_at_limit",
                    substrate: "broca",
                    plan: many_views(MAX_CARRIER_TARGETS - 1),
                },
                // 16 providers and the Broca runner: one over.
                Subject::Worker {
                    task: "bg_over_limit",
                    substrate: "broca",
                    plan: many_views(MAX_CARRIER_TARGETS),
                },
            ],
        },
        Case {
            name: "carrier-serves-show-ui",
            head_harness: "opencode",
            catalog: Ok(vec![verified(CARRIER)]),
            subjects: vec![Subject::Worker {
                task: "bg_worker",
                substrate: "broca",
                plan: plan(&[("aft", &[read]), (CARRIER, &[(SHOW_UI_TOOL, &[])])]),
            }],
        },
    ]
}

/// Run one full scope sync for `case` and capture what it sent.
#[cfg(test)]
async fn capture(case: Case) -> Value {
    let fixture = Fixture::new(&format!("rich-ui-vectors-{}", case.name));
    fixture.add_head("agent_head", case.head_harness, "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    let sources = Arc::new(Sources::default());
    for subject in &case.subjects {
        match subject {
            Subject::Head(tools) => {
                sources
                    .heads
                    .lock()
                    .unwrap()
                    .insert("agent_head".into(), tools.clone());
            }
            Subject::Worker {
                task,
                substrate,
                plan,
            } => {
                fixture.launch(task, "ses_head", Some(substrate));
                sources
                    .plans
                    .lock()
                    .unwrap()
                    .insert((*task).into(), plan.clone());
            }
        }
    }
    let port = Arc::new(FakePort::default());
    *port.catalog.lock().unwrap() = Some(case.catalog.clone());
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = fixture
        .owner(&port)
        .with_session_tools_port(sources.clone())
        .with_log(logged(&lines));
    assert!(
        matches!(owner.sync_once(1_000).await, SyncOutcome::Sent { .. }),
        "{}",
        case.name
    );
    let records = port.calls().pop().expect("a sync was sent").1;
    let carrier = reserved(CARRIER);
    let mut refs: Vec<(String, String)> = Vec::new();
    let mut scopes = Vec::new();
    for (index, subject) in case.subjects.iter().enumerate() {
        let (row, session, tools_source) = match subject {
            Subject::Head(tools) => {
                let row = fixture
                    .store()
                    .session_scope_for_agent("agent_head")
                    .unwrap()
                    .unwrap();
                let session = json!({"kind": "head", "harness": case.head_harness,
                    "bound_session": row.bound_session});
                (row, session, json!({"head_catalog": tools}))
            }
            Subject::Worker {
                task,
                substrate,
                plan,
            } => {
                let row = fixture
                    .store()
                    .session_scope_for_task(task)
                    .unwrap()
                    .unwrap();
                let session = json!({"kind": "worker", "harness": substrate, "task_id": task});
                (row, session, json!({"plan": plan}))
            }
        };
        let label = format!("<scope {}>", index + 1);
        refs.push((row.scope_ref.clone(), label.clone()));
        let record = records
            .iter()
            .find(|record| record.scope_ref == row.scope_ref)
            .expect("the subject's scope was sent");
        let listed: Vec<&ScopeCarrier> = record
            .carriers
            .iter()
            .filter(|entry| entry.principal == carrier)
            .collect();
        assert!(listed.len() <= 1, "one entry per principal");
        scopes.push(json!({
            "scope": label,
            "session": session,
            "tools": tools_source,
            "hosting_runner": crate::rich_ui_carrier::hosting_runner(row.harness),
            "carriers": record.carriers,
            "rich_ui_carrier": listed.first(),
        }));
    }
    // Scope refs are minted fresh per store; logs name them by label instead.
    let log: Vec<String> = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line.contains("rich-UI"))
        .map(|line| {
            refs.iter().fold(line.clone(), |line, (scope_ref, label)| {
                line.replace(scope_ref.as_str(), label)
            })
        })
        .collect();
    let catalog = match &case.catalog {
        Ok(modules) => json!({"modules": modules}),
        Err(error) => json!({"error": error}),
    };
    json!({
        "capability": CAPABILITY,
        "catalog_list": catalog,
        "scopes": scopes,
        "log": log,
    })
}

#[tokio::test]
async fn rich_ui_carrier_vectors_match_real_scope_sync() {
    let mut vectors = BTreeMap::new();
    for case in cases() {
        let name = case.name;
        vectors.insert(format!("{name}.json"), capture(case).await);
    }
    let carrier = |name: &str, scope: usize| -> Value {
        vectors[&format!("{name}.json")]["scopes"][scope]["rich_ui_carrier"].clone()
    };
    let targets = |name: &str, scope: usize| -> Value { carrier(name, scope)["targets"].clone() };
    // The samples must show what their names claim.
    assert_eq!(targets("head-view-tool", 0), json!(["broca", "charts"]));
    assert_eq!(targets("worker-plan-show-ui", 0), json!(["broca", "board"]));
    assert_eq!(carrier("ambiguous-catalog", 0), Value::Null);
    assert_eq!(carrier("catalog-unreadable", 0), Value::Null);
    assert_eq!(targets("opencode-head-no-runner", 0), json!(["charts"]));
    assert_eq!(
        targets("target-cap", 0).as_array().map(Vec::len),
        Some(MAX_CARRIER_TARGETS)
    );
    assert_eq!(targets("target-cap", 0)[0], "broca");
    assert_eq!(carrier("target-cap", 1), Value::Null);
    assert_eq!(targets("carrier-serves-show-ui", 0), json!(["broca"]));

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/rich-ui-carrier-v1");
    if std::env::var_os("PRINT_RICH_UI_CARRIER_VECTORS").is_some() {
        println!(
            "RICH_UI_CARRIER_VECTORS={}",
            base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&vectors).unwrap())
        );
        return;
    }
    use sha2::{Digest, Sha256};
    let update = std::env::var_os("UPDATE_RICH_UI_CARRIER_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in vectors {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
        if update {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        let recorded = std::fs::read(root.join(&name)).unwrap();
        let historical: Value = serde_json::from_slice(&recorded).unwrap();
        assert_eq!(
            crate::test_paths::current_sample_identity(&historical),
            value,
            "{name}"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&recorded)));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
}
