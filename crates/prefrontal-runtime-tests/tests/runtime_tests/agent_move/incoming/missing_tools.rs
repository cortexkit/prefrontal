use super::*;
use crate::fetch_plan::{
    plan::{build_plan, PlanItem, PlanSpec},
    preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter},
};
use prefrontal_core_store::agent_move::MovePlanItem;
use std::{future::Future, path::Path, pin::Pin};

const MODULE: &str = "cerebellum";
const TITLE: &str = "Browser and Computer Use";
const CAPABILITY: &str = "browser.use/v1";

struct NoProvider;

impl PreflightPort for NoProvider {
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        panic!("a missing provider cannot be fetched")
    }

    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        panic!("a missing provider cannot be described")
    }
}

pub(super) async fn compose(binding: &RunnerHeadBinding, modules: &[Value]) -> MoveCheckoutPlan {
    let mut spec = PlanSpec::default();
    spec.system_text_items
        .push(PlanItem::new(prefrontal_core::MODULE_ID, "head", json!({})));
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), NoProvider, "test");
    crate::fetch_plan::production::add_cerebellum_head_tools(
        &preflighter,
        &mut spec,
        modules,
        Path::new(&binding.project_root),
        &["browser_use".into()],
    )
    .await;
    let plan = build_plan(&spec).unwrap();
    MoveCheckoutPlan {
        catalog_guard: None,
        project_root: binding.project_root.clone(),
        plan: plan.value,
        identity: plan.identity,
        missing_tool_providers: Default::default(),
        route_projection: plan.head_route_projection,
    }
}

fn source_plan(source: &Rig, need: Option<&str>, plan_items: Value) {
    let plan = json!({"composition":{"providers":[{"provider":MODULE,"tools":[
        {"name":"browser_use","capabilities":[CAPABILITY]}
    ]} ]}});
    let mut plan = plan.as_object().unwrap().clone();
    plan.extend(plan_items.as_object().unwrap().clone());
    source
        .conn()
        .execute(
            "UPDATE runner_head_binding SET plan_json=?1 WHERE agent_id='head'",
            [json!(plan).to_string()],
        )
        .unwrap();
    if let Some(need) = need {
        persona_inputs(source);
        let payload = json!({"manifest":{"capabilities":[{"capability":CAPABILITY,"need":need,"default_delivery":"direct"}]}});
        source
            .conn()
            .execute(
                "INSERT INTO persona_source_revision(source_revision_hash,role,payload_json,template_bundle_digest,created_at)
                 VALUES('move-persona','head',?1,'fixture-template',3)",
                [payload.to_string()],
            )
            .unwrap();
        source.sql("INSERT INTO persona_active_revision VALUES ('agent:head','head','move-persona','fixture-activation',10);");
    }
}

fn receiver(destination: &Rig) -> Receiver {
    let mut receiver = Receiver::new(destination);
    receiver.catalog = Some(vec![json!({"module_id":"runner","ready":true})]);
    receiver
}

fn waits(destination: &Rig) -> BTreeSet<String> {
    destination
        .store
        .heads_waiting_for_move_tools([MODULE].into_iter())
        .unwrap()
}

#[tokio::test]
async fn missing_tool_provider_imports_and_activation_omits_its_tools() {
    let (a, b) = two_stores();
    source_plan(
        &a,
        Some("recommended"),
        json!({"tool_items":[{"provider":MODULE}]}),
    );
    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.providers[0].mandatory_capabilities, Some(vec![]));
    let receiver = receiver(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    assert_eq!(waits(&b), BTreeSet::from([AGENT.into()]));
    assert_eq!(receiver.compose_calls.load(SeqCst), 0);
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    let plan = b.store.runner_head_binding(AGENT).unwrap().unwrap().plan;
    assert_eq!(plan["tool_items"], json!([]));
    assert_eq!(
        plan["system_text_items"][0]["provider"],
        prefrontal_core::MODULE_ID
    );
    assert_eq!(receiver.sent.lock().unwrap().len(), 1);
    assert_eq!(waits(&b), BTreeSet::from([AGENT.into()]));

    b.sql("INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head','held_here',44,51) ON CONFLICT(agent_id) DO UPDATE SET status='held_here',epoch=44;");
    let (onward, onward_door) = export(&b, OTHER_CUT).await;
    let tools: Vec<_> = onward
        .providers
        .iter()
        .filter(|provider| matches!(provider.item, MovePlanItem::Tool))
        .collect();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].module, MODULE);
    assert_eq!(tools[0].mandatory_capabilities, Some(vec![]));
    b.call(
        &onward_door,
        "agent_data.release",
        &release_request(OTHER_CUT, BOX_A),
    )
    .await
    .unwrap();
    assert!(waits(&b).is_empty());
}

fn assert_missing(error: &ErrorBody) -> String {
    assert_eq!(error.code, RefusalCode::Busy);
    let detail = error.detail.as_ref().unwrap();
    assert_eq!(detail["refs"][0]["reason_code"], "move_provider_missing");
    let reason = detail["refs"][0]["reason"].as_str().unwrap();
    assert!(reason.contains(TITLE), "{detail}");
    reason.to_string()
}

#[tokio::test]
async fn missing_mandatory_tool_provider_refuses_import_with_capability_detail() {
    let (a, b) = two_stores();
    source_plan(
        &a,
        Some("mandatory"),
        json!({"tool_items":[{"provider":MODULE,"optional":true}]}),
    );
    let (_, door) = export(&a, CUT).await;
    let receiver = receiver(&b);
    let error = receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap_err();
    assert!(assert_missing(&error).contains(CAPABILITY));
    assert!(b.store.agent_move_incoming(CUT).unwrap().is_none());
    assert!(waits(&b).is_empty());
}

#[tokio::test]
async fn import_still_refuses_missing_non_tool_and_unknown_legacy_tool_providers() {
    for (key, kind) in [
        ("compaction_item", "It keeps this Fonso's history."),
        (
            "step_transform_items",
            "This Fonso's messages go through it.",
        ),
        (
            "system_text_items",
            "It writes a part of this Fonso's instructions.",
        ),
        ("tool_items", "This Fonso uses its tools."),
    ] {
        let (a, b) = two_stores();
        let item = json!({"provider":MODULE});
        let items = if key == "compaction_item" {
            item
        } else {
            json!([item])
        };
        source_plan(&a, None, json!({key:items}));
        let (header, door) = export(&a, CUT).await;
        assert_eq!(header.providers[0].mandatory_capabilities, None);
        let error = receive(&b, &door, &receiver(&b), "agent_data.import", CUT)
            .await
            .unwrap_err();
        assert!(assert_missing(&error).contains(kind));
        assert!(waits(&b).is_empty());
    }
}

/// The Fonso can't be used on either computer while a move stands. So only a module
/// that is about to run keeps it standing; every other gap ends the move with the reason.
#[tokio::test]
async fn a_move_waits_only_for_a_module_that_is_starting() {
    let runner = json!({"module_id":"runner","ready":true,"state":"running"});
    for (module, entry, says) in [
        (
            MODULE,
            json!(null),
            Some((TITLE, "isn't installed", "not_installed")),
        ),
        (
            "word-guard",
            json!(null),
            Some(("Word Guard", "isn't installed", "not_installed")),
        ),
        (
            MODULE,
            json!({"state":"disabled"}),
            Some((TITLE, "is switched off", "switched_off")),
        ),
        (
            MODULE,
            json!({"state":"stopped","configured_enabled":false}),
            Some((TITLE, "is switched off", "switched_off")),
        ),
        (
            MODULE,
            json!({"state":"failed","configured_enabled":true}),
            Some((TITLE, "doesn't run", "not_running")),
        ),
        (
            MODULE,
            json!({"state":"running","ready":true}),
            Some((TITLE, "is too old", "too_old")),
        ),
        (MODULE, json!({"state":"running","ready":false}), None),
        (MODULE, json!({"state":"starting"}), None),
        (MODULE, json!({"state":"restarting"}), None),
    ] {
        let (a, b) = two_stores();
        let transform = json!({"step_transform_items":[{"provider":module}]});
        source_plan(&a, None, transform);
        let (_, door) = export(&a, CUT).await;
        let mut receiver = receiver(&b);
        let mut catalog = vec![runner.clone()];
        if let Some(entry) = entry.as_object() {
            let mut entry = entry.clone();
            entry.insert("module_id".into(), json!(module));
            catalog.push(json!(entry));
        }
        receiver.catalog = Some(catalog);
        let error = receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap_err();
        match says {
            Some((title, says, problem)) => {
                assert_eq!(error.code, RefusalCode::ParticipantFailed, "{entry}");
                assert!(
                    error.message.contains(&format!("{title} {says}")),
                    "{}",
                    error.message
                );
                let detail = error.detail.as_ref().unwrap();
                assert_eq!(detail["reason"], format!("move_provider_missing:{module}"));
                let cause = &detail["causes"][0];
                assert_eq!(cause["code"], "move_part_missing");
                assert_eq!(
                    cause["values"],
                    json!({"module":{"id":module, "name":title}, "problem":problem})
                );
            }
            None => {
                assert_missing(&error);
            }
        }
        assert!(b.store.agent_move_incoming(CUT).unwrap().is_none());
    }
}

#[tokio::test]
async fn aborting_import_removes_missing_tool_records() {
    let (a, b) = two_stores();
    source_plan(
        &a,
        Some("recommended"),
        json!({"tool_items":[{"provider":MODULE}]}),
    );
    let (_, door) = export(&a, CUT).await;
    let receiver = receiver(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    assert!(!waits(&b).is_empty());
    receive(&b, &door, &receiver, "agent_data.abort", CUT)
        .await
        .unwrap();
    assert!(waits(&b).is_empty());
}

#[test]
fn annotated_move_header_decodes_as_the_old_wire_shape() {
    #[derive(serde::Deserialize)]
    struct OldHeader {
        format: String,
        providers: Vec<OldProvider>,
    }
    #[derive(serde::Deserialize)]
    struct OldProvider {
        module: String,
        item: MovePlanItem,
    }
    let a = Rig::new();
    source_plan(
        &a,
        Some("mandatory"),
        json!({"tool_items":[{"provider":MODULE}]}),
    );
    let header = a.freeze();
    assert_eq!(
        header.providers[0].mandatory_capabilities,
        Some(vec![CAPABILITY.into()])
    );
    let old: OldHeader = serde_json::from_slice(&serde_json::to_vec(&header).unwrap()).unwrap();
    assert_eq!(old.format, header.format);
    assert_eq!(old.providers.len(), 1);
    assert_eq!(old.providers[0].module, MODULE);
    assert!(matches!(old.providers[0].item, MovePlanItem::Tool));
}
