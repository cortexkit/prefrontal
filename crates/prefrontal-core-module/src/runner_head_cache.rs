use std::path::Path;

use cortexkit_role_llm_runner::capabilities::CACHE_POLICY;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{refuse, ManagerRuntime};
use crate::cache_policy::{decorate_plan, head_plan_policy, never_warm, wire_for_root};
use crate::fetch_plan::plan::FetchPlan;
use crate::runner_head::declares_group;

impl ManagerRuntime {
    /// Every head whose route declares cache_policy, Claude Code included, asks for
    /// the long lifetime with the project's warming settings: providers such as
    /// Claude Code default to five minutes, so an idle head would rebuild its whole
    /// prompt cache after every short pause.
    pub(super) async fn project_head_plan_cache(
        &self,
        plan: &mut FetchPlan,
        root: &Path,
        describe: &Value,
        probe: bool,
    ) -> Result<(), ErrorBody> {
        if !declares_group(describe, CACHE_POLICY) {
            return Ok(());
        }
        crate::persona::workspace_prompt::refresh_index(&self.shared_projects_consumer()).await;
        let mut policy = wire_for_root(root).await?;
        if probe {
            never_warm(&mut policy);
        }
        decorate_plan(plan, head_plan_policy(policy))
            .map_err(|error| refuse(error.code(), error.to_string()))
    }
}

/// The per-send `cache` member is Broca's older request shape. Thalamus runners
/// refuse it as an unsupported parameter, and a refused send blocks every
/// delivery to that head, so only Broca heads get it.
pub(super) async fn project_head_cache(
    runner_module: &str,
    request: &mut Value,
    describe: &Value,
    model: &Value,
    root: &Path,
) -> Result<(), subc_protocol::ErrorBody> {
    if runner_module == crate::session_ref::BROCA_RUNNER {
        crate::cache_policy::project_head_send(request, Some(describe), model, root)
            .await
            .map_err(|refusal| subc_protocol::ErrorBody::new(refusal.token(), refusal.message()))?;
    }
    Ok(())
}

/// A scenario probe's sessions are scratch: each reset starts a new one, so
/// warming the old ones only spends quota on sessions nobody resumes.
pub(super) fn never_warm_probe_send(request: &mut Value) {
    if request.get("keep_warm").is_some() {
        request["keep_warm"] = json!("off");
    }
}

#[cfg(test)]
mod project_head_cache_tests {
    use super::{never_warm_probe_send, project_head_cache};
    use crate::fetch_plan::plan::{build_plan, plan_identity};
    use serde_json::json;

    #[tokio::test]
    async fn head_plans_with_cache_policy_ask_long_ttl_and_the_root_warming() {
        let runtime = crate::manager_runtime::tests::runtime();
        let root = runtime.data_dir().unwrap();
        let declared = json!({"capabilities": ["cache_policy"]});
        let undeclared = json!({"capabilities": []});
        for (describe, probe, expected) in [
            (
                &declared,
                false,
                Some(json!({"ttl": "long", "keep_warm": "auto"})),
            ),
            (
                &declared,
                true,
                Some(json!({"ttl": "long", "keep_warm": "off"})),
            ),
            (&undeclared, false, None),
        ] {
            let mut plan = build_plan(&Default::default()).unwrap();
            let original_identity = plan.identity.clone();
            runtime
                .project_head_plan_cache(&mut plan, root, describe, probe)
                .await
                .unwrap();
            assert_eq!(
                plan.value.get("cache"),
                expected.as_ref(),
                "probe={probe} describe={describe}"
            );
            assert_eq!(plan.identity, plan_identity(&plan.value).unwrap());
            assert_eq!(plan.identity != original_identity, expected.is_some());
        }
    }

    #[tokio::test]
    async fn a_probe_head_send_never_asks_to_be_kept_warm() {
        let model = json!({"provider": "anthropic", "model": "claude-haiku-5-5"});
        let root = prefrontal_test_support::ScratchDir::new("probe-head-cache");
        let mut request = json!({"send_id": "s", "prompt": "hi"});
        project_head_cache(
            crate::session_ref::BROCA_RUNNER,
            &mut request,
            &json!({}),
            &model,
            root.path(),
        )
        .await
        .unwrap();
        assert_eq!(request["keep_warm"], "auto");
        never_warm_probe_send(&mut request);
        assert_eq!(request["keep_warm"], "off");
        assert_eq!(request["cache"], json!({"role": "primary", "ttl": "1h"}));
        let mut thalamus = json!({"send_id": "s", "prompt": "hi"});
        never_warm_probe_send(&mut thalamus);
        assert!(thalamus.get("keep_warm").is_none(), "{thalamus}");
    }

    #[tokio::test]
    async fn only_broca_heads_get_the_legacy_cache_member() {
        let model = json!({"provider": "anthropic", "model": "claude-opus-5-5"});
        let describe = json!({});
        let root = prefrontal_test_support::ScratchDir::new("head-cache-projection");
        let mut broca = json!({"send_id": "s", "prompt": "hi"});
        project_head_cache(
            crate::session_ref::BROCA_RUNNER,
            &mut broca,
            &describe,
            &model,
            root.path(),
        )
        .await
        .unwrap();
        assert_eq!(broca["cache"], json!({"role": "primary", "ttl": "1h"}));
        assert_eq!(broca["keep_warm"], "auto");
        let mut thalamus = json!({"send_id": "s", "prompt": "hi"});
        project_head_cache(
            "thalamus-harness",
            &mut thalamus,
            &describe,
            &model,
            root.path(),
        )
        .await
        .unwrap();
        assert!(thalamus.get("cache").is_none(), "{thalamus}");
        assert!(thalamus.get("keep_warm").is_none(), "{thalamus}");
    }
}
