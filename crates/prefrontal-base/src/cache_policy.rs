//! Global, workspace, then project cache settings precedence and the
//! capability-gated runner cache request.

use std::path::Path;

use cortexkit_role_llm_runner::cache::{self, Cache, Hours, KeepWarm, Ttl};
use serde::Deserialize;
use serde_json::Value;

mod internal_request;
pub use internal_request::project as project_internal_request;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    keep_warm: Option<KeepWarm>,
    hours: Option<Hours>,
}

pub fn config_block(value: &Value) -> Result<Option<Cache>, String> {
    if ["keep_warm", "hours"]
        .iter()
        .any(|key| value.get(*key).is_some_and(Value::is_null))
    {
        return Err("cache settings must omit unset fields rather than use null".into());
    }
    let settings: Settings = serde_json::from_value(value.clone()).map_err(|e| e.to_string())?;
    let mut policy = Cache::new();
    policy.keep_warm = settings.keep_warm;
    if let Some(hours) = &settings.hours {
        let mut scheduled = Cache::new();
        scheduled.keep_warm = Some(KeepWarm::Hours);
        scheduled.hours = Some(hours.clone());
        cache::check(&scheduled).map_err(|e| e.message)?;
        hours
            .tz
            .parse::<chrono_tz::Tz>()
            .map_err(|_| format!("unknown IANA time zone: {}", hours.tz))?;
    }
    // A higher layer can turn warming off while inheriting a dormant window.
    if policy.keep_warm == Some(KeepWarm::Hours) {
        policy.hours = settings.hours;
    }
    cache::check(&policy).map_err(|e| e.message)?;
    Ok(policy.keep_warm.map(|_| policy.clone()))
}

pub async fn for_root(root: &Path) -> Result<Cache, crate::core_config::ConfigRefusal> {
    crate::core_config::applied::refresh_process(root).await?;
    applied_policy(root)
}

pub async fn wire_for_root(root: &Path) -> Result<Cache, subc_protocol::ErrorBody> {
    for_root(root)
        .await
        .map_err(|refusal| subc_protocol::ErrorBody::new(refusal.token(), refusal.message()))
}

fn applied_policy(root: &Path) -> Result<Cache, crate::core_config::ConfigRefusal> {
    let view = crate::core_config::applied::process_effective(Some(root))?;
    let mut policy = Cache::new();
    policy.keep_warm = Some(KeepWarm::Auto);
    Ok(view
        .get("cache")
        .and_then(|value| config_block(value).ok().flatten())
        .unwrap_or(policy))
}

pub fn with_legacy_ttl(mut policy: Cache, legacy: Option<&Value>) -> Cache {
    policy.ttl = match legacy {
        Some(value) if value["mode"] == "none" => Some(Ttl::None),
        Some(value) => match value["ttl"].as_str() {
            Some("1h" | "long") => Some(Ttl::Long),
            Some("5m" | "short") => Some(Ttl::Short),
            Some("none") => Some(Ttl::None),
            _ => None,
        },
        None => None,
    };
    if policy.ttl == Some(Ttl::None) {
        // A session without a cache has nothing to warm, whatever the settings say.
        policy.keep_warm = Some(KeepWarm::Off);
        policy.hours = None;
    }
    policy
}

/// Turn idle warming off whatever the settings say, for sessions nobody will
/// resume (scenario probes).
pub fn never_warm(policy: &mut Cache) {
    policy.keep_warm = Some(KeepWarm::Off);
    policy.hours = None;
}

/// The cache policy a head plan carries on a runner that declares
/// cache_policy. Heads often sit idle longer than five minutes between turns,
/// so every head plan asks for the long lifetime, whatever its provider. A
/// runner whose provider has no lifetime choice ignores it, and a session's
/// lifetime never falls back to a host plugin's own default.
pub fn head_plan_policy(mut policy: Cache) -> Cache {
    policy.ttl = Some(Ttl::Long);
    policy
}

pub fn decorate_plan(
    plan: &mut crate::fetch_plan::plan::FetchPlan,
    policy: Cache,
) -> Result<(), crate::fetch_plan::plan::PlanError> {
    plan.value["cache"] = serde_json::json!(policy);
    plan.identity = crate::fetch_plan::plan::plan_identity(&plan.value)?;
    Ok(())
}

/// Projects a continuation send (one that opens no session) with the default
/// policy, so a request built outside the ordinary send path still drops the
/// legacy cache fields a cache-policy runner refuses.
pub fn project_continuation(request: &mut Value, description: Option<&Value>) {
    project_send(request, description, false, Cache::new());
}

pub fn project_send(
    request: &mut Value,
    description: Option<&Value>,
    creating: bool,
    policy: Cache,
) {
    let declared = description.is_some_and(|reply| {
        crate::llm_runner_consumer::mode3_capability_advertised(
            reply,
            cortexkit_role_llm_runner::capabilities::CACHE_POLICY,
        )
    });
    if !declared {
        if let Some(plan) = request.get_mut("plan").and_then(Value::as_object_mut) {
            plan.remove("cache");
        }
        return;
    }
    let (legacy_keep_warm, legacy) = request
        .as_object_mut()
        .map(|object| (object.remove("keep_warm"), object.remove("cache")))
        .unwrap_or_default();
    if !creating {
        return;
    }
    let fallback = request.pointer("/plan/cache");
    // The send's purpose decides whether its session is warmed at all; the
    // cache settings decide how. Under cache_policy, warming also covers idle
    // time after a run ends, so a session whose purpose asked for none, such
    // as a sidekick lane or a classifier call, is never warmed.
    let warm = match legacy_keep_warm.as_ref().and_then(Value::as_str) {
        Some(requested) => requested == "auto",
        None => fallback
            .and_then(|cache| cache.get("keep_warm"))
            .and_then(Value::as_str)
            .is_some_and(|kept| kept != "off"),
    };
    let mut policy = with_legacy_ttl(policy, legacy.as_ref().or(fallback));
    if !warm {
        never_warm(&mut policy);
    }
    if let Some(plan) = request.get_mut("plan").and_then(Value::as_object_mut) {
        plan.insert("cache".into(), serde_json::json!(policy));
    } else {
        request["cache"] = serde_json::json!(policy);
    }
}

pub async fn project_head_send(
    request: &mut Value,
    description: Option<&Value>,
    model: &Value,
    root: &Path,
) -> Result<(), crate::core_config::ConfigRefusal> {
    if request.get("cache").is_some()
        || description.is_some_and(|reply| {
            crate::llm_runner_consumer::mode3_capability_advertised(
                reply,
                cortexkit_role_llm_runner::capabilities::CACHE_POLICY,
            )
        })
    {
        return Ok(());
    }
    let provider = model["provider"].as_str().unwrap_or_default();
    let id = model["model"]
        .as_str()
        .or_else(|| model["id"].as_str())
        .unwrap_or_default();
    if crate::llm_runner_consumer::is_anthropic_family_from_parts(provider, id) {
        // Legacy runners freeze the cache lifetime per run, not per session.
        let policy = for_root(root).await?;
        request["cache"] = serde_json::json!({"role": "primary", "ttl": "1h"});
        request["keep_warm"] = serde_json::json!(policy.keep_warm);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn worker_creating_send_is_warmed_only_when_its_purpose_asks() {
        use cortexkit_role_llm_runner::cache::{Cache, KeepWarm};
        let described = serde_json::json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["cache_policy"]});
        let mut settings = Cache::new();
        settings.keep_warm = Some(KeepWarm::Auto);
        for (keep_warm, expected) in [(Some("auto"), "auto"), (Some("off"), "off"), (None, "off")] {
            let mut request =
                serde_json::json!({"plan":{"items":[]},"cache":{"role":"primary","ttl":"5m"}});
            if let Some(keep_warm) = keep_warm {
                request["keep_warm"] = serde_json::json!(keep_warm);
            }
            super::project_send(&mut request, Some(&described), true, settings.clone());
            assert!(request.get("keep_warm").is_none() && request.get("cache").is_none());
            assert_eq!(
                request["plan"]["cache"]["keep_warm"], expected,
                "{keep_warm:?}"
            );
            assert_eq!(request["plan"]["cache"]["ttl"], "short");
        }
    }

    #[test]
    fn head_plan_policy_asks_long_lifetime_for_every_head() {
        use cortexkit_role_llm_runner::cache::{Cache, KeepWarm, Ttl};
        let mut settings = Cache::new();
        settings.keep_warm = Some(KeepWarm::Auto);
        let policy = super::head_plan_policy(settings);
        assert_eq!(policy.ttl, Some(Ttl::Long));
        assert_eq!(policy.keep_warm, Some(KeepWarm::Auto));
    }

    #[test]
    fn send_promote_cache_projection_is_unchanged() {
        crate::llm_runner_consumer::send_promote_describe_tests::unchanged(|description| {
            let mut results = Vec::new();
            for creating in [false, true] {
                let mut request =
                    serde_json::json!({"plan":{"cache":{"ttl":"1h"}},"keep_warm":true});
                super::project_send(
                    &mut request,
                    Some(description),
                    creating,
                    Default::default(),
                );
                assert!(request["plan"].get("cache").is_none());
                results.push(request);
            }
            results
        });
    }

    #[test]
    fn fork_answer_cache_projection_is_unchanged() {
        crate::llm_runner_consumer::broca_fork_answer_tests::unchanged(|description| {
            let mut results = Vec::new();
            for creating in [false, true] {
                let mut request =
                    serde_json::json!({"plan":{"cache":{"ttl":"1h"}},"keep_warm":true});
                super::project_send(
                    &mut request,
                    Some(description),
                    creating,
                    Default::default(),
                );
                assert!(request["plan"].get("cache").is_none());
                results.push(request);
            }
            results
        });
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn cache_config_shared_overlay_uses_user_workspace_and_project_precedence() {
        use subc_config::{Layer, LayerValue, ValidationContext};
        let schema = crate::core_config::schema::managed_schema();
        let context = ValidationContext::new(prefrontal_core::MODULE_ID, Some("p".into()));
        let user = LayerValue::new(Layer::User, json!({"cache":{"keep_warm":"always"}}));
        let workspace = LayerValue::new(
            Layer::Workspace,
            json!({"cache":{"keep_warm":"hours","hours":{"from":"22:00","to":"06:00","tz":"Europe/Lisbon"}}}),
        );
        let project = LayerValue::new(Layer::Project, json!({"cache":{"keep_warm":"off"}}));
        let merged = schema
            .review_tuple(&[user.clone(), workspace.clone()], &context)
            .unwrap();
        assert_eq!(
            config_block(&merged.effective["cache"])
                .unwrap()
                .unwrap()
                .keep_warm,
            Some(KeepWarm::Hours)
        );
        let merged = schema
            .review_tuple(&[user, workspace, project], &context)
            .unwrap();
        let applied = config_block(&merged.effective["cache"]).unwrap().unwrap();
        assert_eq!(applied.keep_warm, Some(KeepWarm::Off));
        assert!(applied.hours.is_none());
    }

    #[test]
    fn cache_config_invalid_value_refuses_the_document() {
        for invalid in [
            json!({"keep_warm":null}),
            json!({"keep_warm":"auto","hours":null}),
            json!({"keep_warm":"unknown"}),
            json!({"keep_warm":"hours"}),
            json!({"keep_warm":"hours","hours":{"from":"24:00","to":"19:00","tz":"UTC"}}),
            json!({"keep_warm":"hours","hours":{"from":"09:00","to":"09:00","tz":"UTC"}}),
            json!({"keep_warm":"hours","hours":{"from":"09:00","to":"19:00","tz":"Not/A_Zone"}}),
        ] {
            assert!(
                crate::core_config::parse_config_value(
                    &json!({"cache":invalid,"board":{"enabled":true}})
                )
                .is_err(),
                "{invalid}"
            );
        }
    }

    fn description() -> Value {
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["cache_policy"]})
    }

    #[test]
    fn cache_policy_ttl_none_forces_off_and_other_lifetimes_map_exactly() {
        let mut configured = Cache::new();
        configured.keep_warm = Some(KeepWarm::Hours);
        configured.hours = Some(Hours::new("09:00", "19:00", "UTC"));
        for (legacy, expected) in [
            (
                json!({"mode":"none"}),
                json!({"ttl":"none","keep_warm":"off"}),
            ),
            (
                json!({"role":"primary","ttl":"1h"}),
                json!({"ttl":"long","keep_warm":"hours","hours":{"from":"09:00","to":"19:00","tz":"UTC"}}),
            ),
            (
                json!({"ttl":"5m"}),
                json!({"ttl":"short","keep_warm":"hours","hours":{"from":"09:00","to":"19:00","tz":"UTC"}}),
            ),
            (
                json!({"key":"sibling"}),
                json!({"keep_warm":"hours","hours":{"from":"09:00","to":"19:00","tz":"UTC"}}),
            ),
        ] {
            let policy = with_legacy_ttl(configured.clone(), Some(&legacy));
            cache::check_send(&policy).unwrap();
            assert_eq!(serde_json::to_value(policy).unwrap(), expected);
        }
    }

    #[test]
    fn cache_policy_plan_or_creating_send_has_exact_contract_shape() {
        let mut policy = Cache::new();
        policy.keep_warm = Some(KeepWarm::Auto);
        for planned in [false, true] {
            let mut request = json!({"prompt":"hello","send_id":"first","cache":{"role":"primary","ttl":"1h"},"keep_warm":"auto"});
            if planned {
                request["plan"] = json!({"tool_items":[]});
            }
            project_send(&mut request, Some(&description()), true, policy.clone());
            let expected = json!({"ttl":"long","keep_warm":"auto"});
            if planned {
                assert!(request.get("cache").is_none());
                assert_eq!(request["plan"]["cache"], expected);
                let checked = cache::check_plan(request["plan"].as_object().unwrap())
                    .unwrap()
                    .unwrap();
                assert_eq!(serde_json::to_value(checked).unwrap(), expected);
            } else {
                assert_eq!(request["cache"], expected);
                cache::check_send(&serde_json::from_value(request["cache"].clone()).unwrap())
                    .unwrap();
            }
            assert!(request.get("keep_warm").is_none());
            let send: cortexkit_role_llm_runner::send::SendRequest =
                serde_json::from_value(request).unwrap();
            send.check_cache(true).unwrap();
        }
        let mut continuation =
            json!({"prompt":"next","send_id":"next","cache":{"ttl":"1h"},"keep_warm":"auto"});
        project_send(&mut continuation, Some(&description()), false, policy);
        assert!(continuation.get("cache").is_none());
        assert!(continuation.get("keep_warm").is_none());
    }

    #[test]
    fn cache_policy_undeclared_runner_keeps_legacy_cache_without_adding_it_to_worker_plans() {
        let mut request = json!({"cache":{"role":"primary","ttl":"1h"},"keep_warm":"auto","plan":{"cache":{"keep_warm":"always"}}});
        project_send(&mut request, None, true, Cache::new());
        assert!(request["plan"].get("cache").is_none());
        assert_eq!(request["cache"], json!({"role":"primary","ttl":"1h"}));
        assert_eq!(request["keep_warm"], "auto");
        let mut worker =
            json!({"plan":{"model":{"provider":"anthropic","model":"claude-opus-5-5"}}});
        let plan = worker["plan"].clone();
        let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
        project_send(&mut worker, None, true, Cache::new());
        assert!(worker.get("cache").is_none());
        assert!(worker["plan"].get("cache").is_none());
        assert_eq!(worker["plan"], plan);
        assert_eq!(
            crate::fetch_plan::plan::plan_identity(&worker["plan"]).unwrap(),
            identity
        );
    }

    #[tokio::test]
    async fn cache_policy_legacy_head_projection_preserves_an_explicit_cache() {
        let model = json!({"provider":"anthropic", "model":"claude-opus-5-5"});
        for cache in [
            json!({"key":"shared-prefix", "role":"primary", "ttl":"5m"}),
            json!({"mode":"none"}),
        ] {
            let mut request = json!({"cache":cache});
            let original = request.clone();
            project_head_send(&mut request, None, &model, Path::new("."))
                .await
                .unwrap();
            assert_eq!(request, original);
        }
    }

    #[tokio::test]
    async fn cache_policy_head_projection_leaves_declared_policy_and_non_anthropic_models_unchanged(
    ) {
        let mut declared = json!({"plan":{
            "model":{"provider":"anthropic","model":"claude-opus-5-5"},
            "cache":{"keep_warm":"auto"}
        }});
        let original = declared.clone();
        let model = declared["plan"]["model"].clone();
        project_head_send(&mut declared, Some(&description()), &model, Path::new("."))
            .await
            .unwrap();
        assert_eq!(declared, original);
        assert!(declared.get("cache").is_none());
        assert!(declared.get("keep_warm").is_none());

        let mut other = json!({"plan":{"model":{"provider":"openai","model":"gpt-6.1-sol"}}});
        let original = other.clone();
        let model = other["plan"]["model"].clone();
        project_head_send(&mut other, None, &model, Path::new("."))
            .await
            .unwrap();
        assert_eq!(other, original);
        assert!(other.get("cache").is_none());
        assert!(other.get("keep_warm").is_none());
    }

    #[test]
    fn cache_policy_head_uses_runner_ttl_and_changes_only_plan_identity() {
        let mut plan = crate::fetch_plan::plan::build_plan(&Default::default()).unwrap();
        let identity = plan.identity.clone();
        let composition = plan.composition_digest.clone();
        let mut policy = Cache::new();
        policy.keep_warm = Some(KeepWarm::Auto);
        decorate_plan(&mut plan, policy).unwrap();
        assert_eq!(plan.value["cache"], json!({"keep_warm":"auto"}));
        cache::check_plan(plan.value.as_object().unwrap()).unwrap();
        assert_ne!(plan.identity, identity);
        assert_eq!(plan.composition_digest, composition);
        assert_eq!(
            plan.identity,
            crate::fetch_plan::plan::plan_identity(&plan.value).unwrap()
        );
    }
}
