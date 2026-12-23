//! Programs take a new plan's tools as soon as the runner's note announces it.

use super::applied_plan::{ProviderCatalog, RunCatalog};
use super::*;
use crate::fetch_plan::head_selection::capability_knowhow_id;
use crate::head_tools::HeadTools;
use crate::knowhow::tool_skills::ToolSkillPlan;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::runner_head_typed::{
    Acknowledgement, JournalEntry, Outcome, Policy, PreparedPlan, RouteProjection,
};

const CLASSIFY_TAG: &str = "llm.classify/v1";
const PROJECTS_TAG: &str = "entorhinal:projects/v1";

/// A plan that serves `direct` from core in the prompt, selects `projects` from
/// Entorhinal for programs, and optionally `llm_classify` from Broca with an
/// empty provider request.
fn head_plan(direct: &[&str], projects: &[&str], classify: bool) -> Value {
    let core = PREFRONTAL_MODULE_ID;
    let mut selection = json!({"version":1,"providers":{},"capabilities":{}});
    if !projects.is_empty() {
        selection["providers"]["entorhinal"] = json!({});
        selection["capabilities"][PROJECTS_TAG] =
            json!({"delivery":"search","provider":"entorhinal","tools":projects});
    }
    if classify {
        selection["providers"]["broca"] = json!({});
        selection["capabilities"][CLASSIFY_TAG] =
            json!({"delivery":"search","provider":"broca","tools":["llm_classify"]});
    }
    let direct: Vec<_> = direct.iter().map(|name| json!({"name":name})).collect();
    json!({
        "tool_items":[{"provider":core,"preset":"runner_head"}],
        "system_text_items":[{"provider":core,"params":{"head_selection":selection}}],
        "composition":{"providers":[{"provider":core,"tools":direct}]}
    })
}

fn broca_head(plan: Value) -> (Fixture, RunCatalog) {
    let f = Fixture::with_head_harness("broca", Some("{}"));
    f.store
        .record_rechecked_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "broca".into(),
                harness: "broca".into(),
                native_session: "ses_head".into(),
                project_root: PROJECT_ROOT.into(),
                model: json!({}),
                plan,
                plan_identity: "applied".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
            None,
            Some(protected()),
        )
        .unwrap();
    let catalog = RunCatalog(Arc::new(HeadTools::with_port(
        f.store.clone(),
        Arc::new(ProviderCatalog::Programs {
            broca_supports_programs: true,
            broca_refusal: Mutex::new(None),
            entorhinal_down: false,
        }),
    )));
    (f, catalog)
}

fn protected() -> RouteProjection {
    RouteProjection {
        protected: true,
        ..Default::default()
    }
}

fn binding(f: &Fixture) -> RunnerHeadBinding {
    f.store.runner_head_binding("agent_head").unwrap().unwrap()
}

fn accept(f: &Fixture, plan: &Value, policy: Policy) {
    let binding = binding(f);
    let head = f.store.typed_runner_head("agent_head").unwrap().unwrap();
    let plan = PreparedPlan::new("accepted", plan)
        .unwrap()
        .with_route_projection(Some(protected()));
    let row = JournalEntry {
        request: Some(Default::default()),
        policy: Some(policy),
        ..Default::default()
    };
    let generation = f
        .store
        .reserve_typed_runner_head_refresh(&binding, &head, &head.state, &plan, row, None, NOW)
        .unwrap()
        .unwrap();
    assert!(f
        .store
        .acknowledge_typed_runner_head_refresh(
            &binding,
            generation,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(&plan),
                head_change: None,
            },
            NOW,
        )
        .unwrap());
}

async fn program_tools(f: &Fixture, catalog: &RunCatalog, run: &str) -> Vec<String> {
    let mut request = f.request();
    request["run_id"] = json!(run);
    let reply = f.open_on(catalog, request).await.unwrap();
    reply["catalog"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["tool"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn programs_get_tool_changes_with_the_note_and_not_before_it() {
    let before = head_plan(&["board"], &["projects_list"], false);
    let old: &[&str] = &["board", "projects_list"];
    for (change, plan, new) in [
        (
            "added program-only tool of another provider",
            head_plan(&["board"], &["projects_list"], true),
            &["board", "llm_classify", "projects_list"][..],
        ),
        (
            "added direct tool",
            head_plan(&["ask", "board"], &["projects_list"], false),
            &["ask", "board", "projects_list"],
        ),
        (
            "renamed tool",
            head_plan(&["board"], &["projects_search"], false),
            &["board", "projects_search"],
        ),
        (
            "removed tool",
            head_plan(&["board"], &[], false),
            &["board"],
        ),
    ] {
        for (policy, expected) in [(Policy::NotesUntilRebuild, new), (Policy::OnNextView, old)] {
            let (f, catalog) = broca_head(before.clone());
            assert_eq!(program_tools(&f, &catalog, "before").await, old, "{change}");
            accept(&f, &plan, policy);
            assert_eq!(
                program_tools(&f, &catalog, "after").await,
                expected,
                "{change} with {policy:?}"
            );

            // knowhow's tool guides name the same tools as the program catalog.
            let guides = ToolSkillPlan::load(&f.store, &binding(&f))
                .unwrap()
                .unwrap();
            for (tag, tools) in [
                (CLASSIFY_TAG, &["llm_classify"][..]),
                (PROJECTS_TAG, &["projects_list", "projects_search"]),
            ] {
                assert_eq!(
                    guides.configured_tag(&capability_knowhow_id(tag)).is_some(),
                    expected.iter().any(|tool| tools.contains(tool)),
                    "{change} with {policy:?}: {tag}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_program_started_after_the_note_may_call_the_added_tool() {
    let (f, catalog) = broca_head(head_plan(&["board"], &[], false));
    let admit = |run: &str, tool: &str| {
        let record = f
            .port
            .calls
            .lock()
            .unwrap()
            .iter()
            .find_map(|change| match change {
                RunScopeChange::Open(record)
                    if record.attributes.run_id.as_deref() == Some(run) =>
                {
                    Some(record.clone())
                }
                _ => None,
            })
            .unwrap();
        let stamp = subc_protocol::scope::ScopeStamp::new(
            Principal::Reserved {
                module_id: PREFRONTAL_MODULE_ID.into(),
            },
            record.scope_ref,
            record.scope_epoch,
            record.kind,
        )
        .with_parent(record.parent)
        .with_attributes(record.attributes);
        crate::codemode_head::resolve_head(
            &f.store,
            &stamp,
            Some(&Principal::Reserved {
                module_id: "basal".into(),
            }),
            PREFRONTAL_MODULE_ID,
            tool,
            NOW,
        )
        .map(|(head, _)| head.scope_ref)
        .map_err(|error| error.code)
    };
    program_tools(&f, &catalog, "running").await;
    accept(
        &f,
        &head_plan(&["ask", "board"], &[], false),
        Policy::NotesUntilRebuild,
    );
    program_tools(&f, &catalog, "next").await;

    assert_eq!(admit("next", "ask"), Ok(f.scope.scope_ref.clone()));
    // A program keeps the tool list it was opened with.
    assert_eq!(admit("running", "board"), Ok(f.scope.scope_ref.clone()));
    assert_eq!(
        admit("running", "ask"),
        Err("codemode_tool_not_granted".into())
    );
}
