use super::*;
use crate::fetch_plan::plan::{build_plan, head_persona_item, FetchPlan, PlanModel, PlanSpec};
use crate::fetch_plan::preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter};
use crate::fetch_plan::production::add_plexus_head_tools;
use crate::runner_head_tools::admitted_plexus_head_search;
use std::path::Path;
use std::sync::Arc;

struct Catalog(Value);

impl PreflightPort for Catalog {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> crate::BoxFuture<'a, Result<Value, PreflightError>> {
        assert_eq!(module, "plexus");
        assert_eq!(request["preset"], "head");
        Box::pin(async { Ok(self.0.clone()) })
    }

    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> crate::BoxFuture<'a, Result<Value, PreflightError>> {
        panic!("the known head provider needs no discovery call")
    }
}

async fn compose(answer: Value) -> FetchPlan {
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), Catalog(answer), "machine");
    let mut spec = PlanSpec::default();
    spec.system_text_items.push(head_persona_item(&PlanModel {
        provider: "test".into(),
        id: "model".into(),
        variant: None,
    }));
    add_plexus_head_tools(
        &preflighter,
        &mut spec,
        &[json!({"module_id":"plexus", "ready":true,
                 "capabilities":{"provides":["tool-provider/v1", "call-modes/v1"]}})],
        Path::new("/project"),
        &admitted_plexus_head_search(&[]),
    )
    .await;
    build_plan(&spec).unwrap()
}

#[tokio::test]
async fn plexus_call_key_catalog_digest_alone_does_not_queue_an_applied_head_plan() {
    use prefrontal_core::rfc8785::canonical_digest;

    let digest = |body: &Value| format!("sha256:{}", canonical_digest(body).unwrap());
    let new_reply: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/plexus-tool-catalog-call-key-v1/tool-catalog-presets/head.reply.json"
    ))
    .unwrap();
    let mut old_reply = new_reply.clone();
    let old_members = old_reply.as_object_mut().unwrap();
    let new_digest = old_members.remove("catalog_digest").unwrap();
    assert_eq!(digest(&old_reply), new_digest);
    assert_eq!(
        old_reply.as_object_mut().unwrap().remove("capabilities"),
        Some(json!({"call_key":true}))
    );
    let old_digest = digest(&old_reply);
    assert_ne!(old_digest, new_digest);
    old_reply["catalog_digest"] = json!(old_digest);

    let old = compose(old_reply).await;
    let new = compose(new_reply).await;
    assert_eq!(old.tool_names, ["code_search", "web_search"]);
    assert_eq!(old.tool_definitions, new.tool_definitions);
    assert_eq!(old.composition_digest, new.composition_digest);
    assert_eq!(old.identity, new.identity);
    assert!(crate::runner_head::changed_plan_items(&old.value, &new.value).is_empty());
    assert_eq!(
        PreparedPlan::content_key(&old.value).unwrap(),
        PreparedPlan::content_key(&new.value).unwrap()
    );
    let old_stamp = &old.provider_fingerprints["plexus"];
    let new_stamp = &new.provider_fingerprints["plexus"];
    assert_eq!(old_stamp.generation, new_stamp.generation);
    assert_eq!(old_stamp.catalog_digest, old_digest);
    assert_eq!(new_stamp.catalog_digest, new_digest);
    assert!(fingerprints_differ(
        Some(&old.provider_fingerprints),
        Some(&new.provider_fingerprints)
    ));

    let (store, mut binding) = setup();
    binding.plan = old.value.clone();
    binding.plan_identity = old.identity.clone();
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &old.identity, 1)
        .unwrap();
    let port = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        baseline_reply(1, 1, None),
        baseline_reply(1, 1, None),
    ]);
    refresh_composed(
        &store,
        &binding,
        &port,
        &old,
        Some(Policy::OnPrefixRebuild),
        false,
        2,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    reconcile(&store, &binding, &port, 3).await.unwrap();
    let state = store.typed_runner_head("head").unwrap().unwrap().state;
    assert_eq!(
        state.details.applied_provider_fingerprints,
        Some(old.provider_fingerprints)
    );

    let outcome = refresh_composed(&store, &binding, &port, &new, None, false, 4)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert_eq!(pending_plan_changes(&outcome.status), (0, None));
    assert!(store
        .typed_runner_head_journal("head", 2)
        .unwrap()
        .is_none());
    let calls = port.calls.lock().unwrap();
    assert_eq!(
        calls.iter().map(|(op, _)| op.as_str()).collect::<Vec<_>>(),
        ["session.refresh", "session.baseline", "session.baseline"]
    );
}
