//! What core does with a plan around `session.send`: whether the runner
//! takes plans at all, putting a plan on a first send, and reading the
//! baseline the runner froze.
//!
//! - **The gate.** Core sends a plan only when the runner's `role.describe`
//!   declares the `llm-runner/v1` major naming the plan op `session.baseline`
//!   and the `plans` capability group (fetch-plan-v1 README, "Rules already
//!   settled"). Without it, a Broca mason does not launch: it fails as
//!   [`PLAN_UNAVAILABLE`], since a mason never runs without its plan. Other
//!   sessions send without a plan as before.
//! - **The first send.** A plan rides only on a session's first send, and
//!   never beside `tools`, `system` or `context_management`. Every send that
//!   carries a plan is checked against the plan model rule first
//!   ([`crate::forwarding_provider::system_text::check_plan_model`]); a
//!   mismatch is core's bug and the send never leaves.
//! - **The baseline.** The admitting send's reply carries `baseline`, what
//!   the runner froze. After a lost reply core reads `session.baseline`
//!   instead of guessing.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::forwarding_provider::system_text::{check_plan_model, PlanModelMismatch};

/// The runner role core consumes.
pub const LLM_RUNNER_V1: &str = "llm-runner/v1";
/// The capability group naming a runner that admits sessions from a plan.
pub const PLANS_GROUP: &str = "plans";
/// The plan op a `plans` runner must list in its major.
pub const OP_SESSION_BASELINE: &str = "session.baseline";

/// Broca's refusal when every fetch did not see the plan's composition.
pub const PLAN_STALE: &str = "plan_stale";
/// Core's own code when a plan was refused stale twice: one re-preflight and
/// one retry, never a loop.
pub const PLAN_STALE_AFTER_RETRY: &str = "plan_stale_after_retry";
/// Core's own code for a send whose plan names another model.
pub const PLAN_MODEL_MISMATCH: &str = "plan_model_mismatch";
/// Core's own code for a Broca mason launch that could not get a fetch plan for its
/// first send. A mason never falls back to a send without one: such a worker would run
/// with the head's toolset and without the worker preset's limits, hiding the defect.
pub const PLAN_UNAVAILABLE: &str = "plan_unavailable";

/// Broca's plan admission and provider-fetch refusals write nothing. A planned first
/// send refused with one of these codes ends the mason's launch by that code (after the
/// single re-preflight a `plan_stale` refusal gets); auth, quota and routing refusals
/// keep their own handling. The runner contract's retry rule comes first: a code it lists
/// as retryable (`fetch_unavailable`) is not one of these, so its send is kept and sent
/// again like any other retryable refusal.
pub fn is_plan_fetch_refusal(code: &str) -> bool {
    (code.starts_with("plan_")
        || code.starts_with("fetch_")
        || code == cortexkit_role_llm_runner::errors::SYSTEM_TEXT_PRESET_REQUIRED)
        && !crate::llm_runner_consumer::refusal_rule::retryable_refusal_code(code)
}

/// The send members a plan replaces; a send never carries them beside one.
pub const MEMBERS_REPLACED_BY_PLAN: &[&str] = &["tools", "system", "context_management"];

fn declares_group(reply: &Value, group: &str) -> bool {
    reply
        .get("capabilities")
        .and_then(Value::as_array)
        .is_some_and(|groups| groups.iter().any(|value| value.as_str() == Some(group)))
}

#[test]
fn fork_answer_plan_admission_is_unchanged() {
    use crate::llm_runner_consumer::broca_fork_answer_tests as samples;
    for (name, [before, after]) in samples::pairs() {
        for group in samples::existing_groups(&before) {
            assert_eq!(
                declares_group(&before, group),
                declares_group(&after, group),
                "{name} {group}"
            );
        }
        let project = |reply: &Value| {
            [
                describe_advertises_plans(reply),
                describe_advertises_optional_tools(reply),
                describe_advertises_system_text_default(reply),
                describe_advertises_tool_upfront(reply),
                describe_advertises_app_readers(reply),
                describe_advertises_sender_succession(reply),
            ]
        };
        assert_eq!(
            project(&before),
            [true, true, true, false, false, true],
            "{name}"
        );
        assert_eq!(project(&before), project(&after), "{name}");
    }
}

#[test]
fn send_promote_plan_admission_is_unchanged() {
    use crate::llm_runner_consumer::send_promote_describe_tests as samples;
    for (name, [before, after]) in samples::pairs() {
        for group in samples::existing_groups(&before) {
            assert_eq!(
                declares_group(&before, group),
                declares_group(&after, group),
                "{name} {group}"
            );
        }
        let project = |reply: &Value| {
            [
                describe_advertises_plans(reply),
                describe_advertises_optional_tools(reply),
                describe_advertises_system_text_default(reply),
                describe_advertises_tool_upfront(reply),
                describe_advertises_app_readers(reply),
                describe_advertises_sender_succession(reply),
            ]
        };
        assert_eq!(
            project(&after),
            [true, false, !name.contains("-pi."), false, true, true],
            "{name}"
        );
        assert_eq!(project(&before), project(&after), "{name}");
    }
}

fn llm_runner_major(reply: &Value) -> Option<&Value> {
    reply
        .get("majors")
        .and_then(Value::as_array)?
        .iter()
        .find(|major| major.get("version").and_then(Value::as_str) == Some(LLM_RUNNER_V1))
}

/// Whether a runner's `role.describe` answer admits sessions from a plan.
pub fn describe_advertises_plans(reply: &Value) -> bool {
    let names_op = llm_runner_major(reply)
        .and_then(|major| major.get("ops"))
        .and_then(Value::as_array)
        .is_some_and(|ops| {
            ops.iter()
                .any(|op| op.as_str() == Some(OP_SESSION_BASELINE))
        });
    names_op && declares_group(reply, PLANS_GROUP)
}

/// Compaction is a separate role, declared in the daemon's module catalog.
pub fn catalog_advertises_compaction(modules: &[Value], runner: &str) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == runner
            && module
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|roles| {
                    roles
                        .iter()
                        .any(|role| role == cortexkit_role_compaction::COMPACTION_RUNNER_PROVIDES)
                })
    })
}

/// The module that must answer before a head plan without a compaction item
/// means that the head gets no compaction provider, or `None` when the plan
/// settles it.
///
/// Composition leaves the item out without an error when the catalog lacks the
/// runner's or the provider's declaration, and both lack theirs while the module
/// restarts. `modules` is the catalog the plan was composed from.
pub fn compaction_undecided(
    plan: &super::plan::FetchPlan,
    modules: &[Value],
    harness: &str,
    runner: &str,
) -> Option<&'static str> {
    use super::provider::ProviderObservation;

    if !plan.value["compaction_item"].is_null() {
        return None;
    }
    let up = |name: &str| {
        modules.iter().find(|module| {
            module["module_id"] == name
                && module.get("state").is_none_or(|state| state == "running")
                && module["ready"] != false
        })
    };
    // A harness without a measured pair never compacts, whoever is away.
    super::plan::head_compaction_benchmarks(harness)
        .iter()
        .filter(|(hosting, _)| *hosting == runner)
        .find_map(|(hosting, provider)| {
            if up(hosting).is_none() {
                return Some(*hosting);
            }
            let unanswered = up(provider).is_none_or(|entry| {
                super::context_provider::claims(entry)
                    && matches!(
                        plan.provider_observations.get(*provider),
                        Some(ProviderObservation::Unavailable { .. })
                    )
            });
            unanswered.then_some(*provider)
        })
}

/// Older plan-capable runners reject optional tool items. Only an explicit
/// advertisement makes it safe to include nonessential tool providers.
pub fn describe_advertises_optional_tools(reply: &Value) -> bool {
    describe_advertises_plans(reply)
        && declares_group(reply, super::plan::OPTIONAL_TOOLS_CAPABILITY)
}

pub fn describe_advertises_system_text_default(reply: &Value) -> bool {
    describe_advertises_plans(reply)
        && declares_group(
            reply,
            cortexkit_role_llm_runner::capabilities::SYSTEM_TEXT_DEFAULT,
        )
}

pub fn describe_advertises_tool_upfront(reply: &Value) -> bool {
    describe_advertises_plans(reply)
        && declares_group(reply, cortexkit_role_llm_runner::capabilities::TOOL_UPFRONT)
}

pub fn describe_advertises_app_readers(reply: &Value) -> bool {
    describe_advertises_plans(reply)
        && declares_group(reply, cortexkit_role_llm_runner::capabilities::APP_READERS)
}

pub fn describe_advertises_sender_succession(reply: &Value) -> bool {
    describe_advertises_plans(reply)
        && declares_group(
            reply,
            cortexkit_role_llm_runner::capabilities::SENDER_SUCCESSION,
        )
}

/// Turn a built `session.send` request into the session's first send with
/// `plan`: drop the members the plan replaces, attach the plan, and check
/// the plan model rule against the send's `model`.
pub fn attach_plan(request: &mut Value, plan: &Value) -> Result<(), PlanModelMismatch> {
    check_plan_model(plan, request.get("model").unwrap_or(&Value::Null))?;
    if let Some(object) = request.as_object_mut() {
        for member in MEMBERS_REPLACED_BY_PLAN {
            object.remove(*member);
        }
        object.insert("plan".to_owned(), plan.clone());
    }
    Ok(())
}

/// Check every send that carries a plan, without changing it: the resend
/// after an auth pause repeats the recorded first send, plan included.
pub fn check_send(request: &Value) -> Result<(), PlanModelMismatch> {
    match request.get("plan") {
        Some(plan) => check_plan_model(plan, request.get("model").unwrap_or(&Value::Null)),
        None => Ok(()),
    }
}

/// The `baseline` an admitting send's reply carries, if it carries one.
pub fn baseline_from_send_reply(reply: &Value) -> Option<Value> {
    reply
        .get("baseline")
        .filter(|baseline| baseline.is_object())
        .cloned()
}

/// What `session.baseline` answered.
#[derive(Debug, Clone, PartialEq)]
pub enum BaselineAnswer {
    /// The session's first send has not been admitted yet.
    NotYet,
    Ready(Value),
}

/// Decode a `session.baseline` reply: `{state: "not_yet"}` or
/// `{state: "ready", baseline}`. Any other state is an error naming it.
pub fn baseline_from_baseline_reply(reply: &Value) -> Result<BaselineAnswer, String> {
    match reply.get("state").and_then(Value::as_str) {
        Some("not_yet") => Ok(BaselineAnswer::NotYet),
        Some("ready") => reply
            .get("baseline")
            .filter(|baseline| baseline.is_object())
            .cloned()
            .map(BaselineAnswer::Ready)
            .ok_or_else(|| "session.baseline answered ready with no baseline".to_owned()),
        other => Err(format!("session.baseline answered state {other:?}")),
    }
}

/// The plan a worker's session was admitted with, kept in its run state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct PlanRecord {
    /// The plan's identity (SHA-256 of its RFC 8785 bytes).
    pub identity: String,
    pub composition_digest: String,
    /// The original admitting send, retained even after a refresh.
    pub send_id: String,
    /// What the runner froze, from the admission reply or `session.baseline`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<Value>,
    /// The codemode grant, only when Basal's tool remains in the admitted composition.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub granted_capabilities: Vec<String>,
}

/// The baseline to check a refreshed plan against, once the runner has applied
/// that refresh. A refresh applied without a prefix rebuild leaves the
/// baseline's top-level `composition_digest` and `absent_items` describing the
/// session's prefix; the applied plan is described under `effective`. This
/// returns the baseline with those two members taken from `effective`, or
/// `None` when `effective` is absent, names another generation, or carries no
/// `composition_digest` (a runner that predates the member). `None` means the
/// refreshed plan can't be verified yet, never that it doesn't match.
pub fn applied_refresh_baseline(baseline: &Value, generation: u64) -> Option<Value> {
    let effective = baseline.get("effective")?;
    if effective.get("generation")?.as_u64()? != generation {
        return None;
    }
    let digest = effective.get("composition_digest")?.as_str()?;
    let mut view = baseline.clone();
    let object = view.as_object_mut()?;
    object.insert(
        "composition_digest".into(),
        Value::String(digest.to_owned()),
    );
    match effective.get("absent_items") {
        Some(absent) => object.insert("absent_items".into(), absent.clone()),
        None => object.remove("absent_items"),
    };
    Some(view)
}

/// Recompute the admitted composition without reconstructing surviving entries:
/// opaque provider members and frozen step transforms participate in its digest.
pub fn admitted_composition(plan: &Value, baseline: &Value) -> Result<Value, String> {
    let mut composition = plan["composition"].clone();
    let providers = composition["providers"]
        .as_array_mut()
        .ok_or("plan_admission_mismatch: missing composition providers")?;
    let tools = plan["tool_items"]
        .as_array()
        .ok_or("plan_admission_mismatch: missing tool items")?;
    if let Some(absent) = baseline.get("absent_items") {
        for item in absent
            .as_array()
            .ok_or("plan_admission_mismatch: absent_items is not an array")?
        {
            if item["kind"] != "tool" {
                continue;
            }
            let provider = item["provider"]
                .as_str()
                .ok_or("plan_admission_mismatch: absent tool has no provider")?;
            if !tools.iter().any(|tool| {
                tool["provider"] == provider && tool["optional"].as_bool() == Some(true)
            }) {
                return Err(format!(
                    "plan_admission_mismatch: absent tool provider {provider} is not optional"
                ));
            }
            providers.retain(|entry| entry["provider"] != provider);
        }
    }
    let expected = super::plan::jcs_digest(&composition).map_err(|error| error.to_string())?;
    if baseline["composition_digest"].as_str() != Some(expected.as_str()) {
        return Err(format!(
            "plan_admission_mismatch: expected composition_digest {expected}, got {}",
            baseline["composition_digest"]
        ));
    }
    Ok(composition)
}

impl PlanRecord {
    /// Recover plan metadata from the immutable wire request, not a new composition.
    /// A restored record still needs a runner baseline before later input is allowed.
    pub fn from_plan(plan: &Value, send_id: &str) -> Result<Self, String> {
        Ok(Self {
            identity: super::plan::plan_identity(plan).map_err(|error| error.to_string())?,
            composition_digest: plan["composition_digest"]
                .as_str()
                .ok_or("recorded plan has no composition_digest")?
                .to_owned(),
            send_id: send_id.to_owned(),
            baseline: None,
            granted_capabilities: Vec::new(),
        })
    }

    pub fn record_baseline(&mut self, plan: &Value, baseline: Value) -> Result<(), String> {
        let composition = admitted_composition(plan, &baseline)?;
        self.granted_capabilities = composition["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|provider| provider["provider"] == "basal")
            .flat_map(|provider| provider["tools"].as_array().into_iter().flatten())
            .filter(|tool| tool["name"] == "codemode")
            .flat_map(|tool| tool["capabilities"].as_array().into_iter().flatten())
            .filter_map(Value::as_str)
            .filter(|tag| *tag == crate::persona::tool_gate::CODEMODE_CAPABILITY)
            .map(str::to_owned)
            .collect();
        self.composition_digest = baseline["composition_digest"]
            .as_str()
            .expect("validated admission digest")
            .to_owned();
        self.baseline = Some(baseline);
        Ok(())
    }
}

/// Recover admitted tools from an accepted refresh or the immutable launch send.
/// Later steers may be the last send, but do not replace the plan's evidence.
pub fn recorded_admitted_composition(
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> Option<Value> {
    recorded_admitted_plan(state).map(|(_, composition)| composition)
}

/// The plan a worker's session was last given, as its run state keeps it.
pub(crate) fn recorded_plan<'a>(
    state: &'a crate::llm_runner_consumer::LlmRunnerRunState,
    record: &PlanRecord,
) -> Option<&'a Value> {
    if let Some(plan) = state.refreshed_plan.as_ref() {
        return Some(plan);
    }
    let send = state
        .send_requests
        .get(&record.send_id)
        .or_else(|| {
            state
                .run_sends
                .values()
                .find(|send| send.send_id == record.send_id)
        })
        .or_else(|| {
            state
                .last_send
                .as_ref()
                .filter(|send| send.send_id == record.send_id)
        })?;
    (send.send_id == record.send_id).then(|| &send.request["plan"])
}

pub(crate) fn recorded_admitted_plan(
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
) -> Option<(&Value, Value)> {
    let record = state.plan.as_ref()?;
    let plan = recorded_plan(state, record)?;
    if super::plan::plan_identity(plan).ok()? != record.identity {
        return None;
    }
    let composition = admitted_composition(plan, record.baseline.as_ref()?).ok()?;
    Some((plan, composition))
}

#[cfg(test)]
mod broca_session_change_tests {
    use super::*;
    use crate::broca_session_change_fixtures as samples;

    #[test]
    fn broca_session_change_admission_send_baselines_remain_untyped() {
        for (name, bytes) in samples::SENDS {
            let reply = samples::result(bytes);
            assert_eq!(
                baseline_from_send_reply(&reply),
                Some(reply["baseline"].clone()),
                "{name}"
            );
        }
    }

    #[test]
    fn broca_session_change_admission_baseline_readers_preserve_all_members() {
        for (name, bytes) in samples::BASELINES {
            let reply = samples::result(bytes);
            assert_eq!(
                baseline_from_baseline_reply(&reply).unwrap(),
                BaselineAnswer::Ready(reply["baseline"].clone()),
                "{name}"
            );
            let plan = serde_json::json!({"composition":{"providers":[]},"tool_items":[]});
            let mut old = reply["baseline"].clone();
            for member in ["rungs", "pending", "effective"] {
                old.as_object_mut().unwrap().remove(member);
            }
            assert_eq!(
                admitted_composition(&plan, &reply["baseline"]),
                admitted_composition(&plan, &old),
                "{name}"
            );
        }
    }

    #[test]
    fn broca_session_change_applied_refresh_is_checked_against_effective() {
        let reply = samples::result(samples::BASELINE_APPLIED_EFFECTIVE);
        let BaselineAnswer::Ready(baseline) = baseline_from_baseline_reply(&reply).unwrap() else {
            panic!("the applied sample is ready");
        };
        let view = applied_refresh_baseline(&baseline, 1).expect("generation 1 is applied");
        // The top level keeps the prefix; the view takes the applied refresh.
        assert_ne!(
            baseline["composition_digest"],
            baseline["effective"]["composition_digest"]
        );
        assert_eq!(
            view["composition_digest"],
            baseline["effective"]["composition_digest"]
        );
        assert_eq!(view["absent_items"], baseline["effective"]["absent_items"]);
        // Another generation, or a runner without the member, can't be verified.
        assert_eq!(applied_refresh_baseline(&baseline, 2), None);
        let mut older = baseline.clone();
        older["effective"]
            .as_object_mut()
            .unwrap()
            .remove("composition_digest");
        assert_eq!(applied_refresh_baseline(&older, 1), None);
        let mut never = baseline;
        never.as_object_mut().unwrap().remove("effective");
        assert_eq!(applied_refresh_baseline(&never, 1), None);
    }

    #[test]
    fn broca_session_change_admission_capabilities_still_discover_plans() {
        let reply = samples::result(samples::DESCRIBE);
        assert!(describe_advertises_plans(&reply));
        assert!(describe_advertises_optional_tools(&reply));
        assert!(describe_advertises_system_text_default(&reply));
        assert!(!catalog_advertises_compaction(&[], "broca"));
    }

    #[test]
    fn compaction_requires_the_runner_role_in_the_daemon_catalog() {
        for (roles, expected) in [
            (vec!["compaction-runner/v1"], true),
            (vec!["compaction"], false),
            (vec![], false),
        ] {
            let modules =
                [serde_json::json!({"module_id":"runner", "capabilities":{"provides":roles}})];
            assert_eq!(catalog_advertises_compaction(&modules, "runner"), expected);
            assert!(!catalog_advertises_compaction(&modules, "other-runner"));
        }
    }
}

#[cfg(test)]
mod compaction_undecided_tests {
    use super::super::{plan::build_plan, provider::ProviderObservation};
    use super::*;
    use serde_json::json;

    /// Composition leaves the item out without a word in all of these. Only the
    /// ones where everybody answered mean "no compaction provider".
    #[test]
    fn a_plan_without_compaction_settles_it_only_when_both_sides_answered() {
        let provides = |module: &str| match module {
            "broca" => json!({"provides":["compaction-runner/v1"]}),
            _ => json!({"provides":["tool-provider/v1", "compaction-provider/v2"]}),
        };
        let up = |module: &str| json!({"module_id":module, "capabilities":provides(module)});
        let with = |mut entry: Value, member: &str, value: Value| {
            entry[member] = value;
            entry
        };
        let (runner, memory) = (up("broca"), up("magic-context"));
        let unavailable = ProviderObservation::Unavailable {
            stage: "tool.catalog",
            error: "warming".into(),
        };
        let bare = json!({"module_id":"magic-context"});
        let cases = [
            (
                "both answered",
                vec![runner.clone(), memory.clone()],
                None,
                None,
            ),
            (
                "the module can't compact",
                vec![runner.clone(), bare.clone()],
                None,
                None,
            ),
            (
                "a module that can't compact isn't asked",
                vec![runner.clone(), bare],
                Some(unavailable.clone()),
                None,
            ),
            (
                "no memory module in the catalog",
                vec![runner.clone()],
                None,
                Some("magic-context"),
            ),
            (
                "it restarts",
                vec![
                    runner.clone(),
                    with(memory.clone(), "state", json!("restarting")),
                ],
                None,
                Some("magic-context"),
            ),
            (
                "it isn't ready",
                vec![runner.clone(), with(memory.clone(), "ready", json!(false))],
                None,
                Some("magic-context"),
            ),
            (
                "it didn't answer",
                vec![runner, memory.clone()],
                Some(unavailable),
                Some("magic-context"),
            ),
            (
                "no runner in the catalog",
                vec![memory],
                None,
                Some("broca"),
            ),
        ];
        for (case, modules, observation, expected) in cases {
            let mut plan = build_plan(&Default::default()).unwrap();
            if let Some(observation) = observation {
                plan.provider_observations
                    .insert("magic-context".into(), observation);
            }
            assert_eq!(
                compaction_undecided(&plan, &modules, "broca", "broca"),
                expected,
                "{case}"
            );
            // Nobody has to answer for a harness that never compacts.
            assert_eq!(
                compaction_undecided(&plan, &modules, "codex", "thalamus-harness"),
                None,
                "{case}"
            );
            plan.value["compaction_item"] = json!({"provider":"magic-context"});
            assert_eq!(
                compaction_undecided(&plan, &modules, "broca", "broca"),
                None,
                "{case}"
            );
        }
    }
}

#[cfg(test)]
mod codemode_tests {
    use super::*;
    use serde_json::json;

    fn record() -> PlanRecord {
        serde_json::from_value(
            json!({"identity":"plan","composition_digest":"digest","send_id":"send"}),
        )
        .unwrap()
    }

    #[test]
    fn old_plan_records_default_to_no_codemode_grant() {
        let old = record();
        assert!(old.granted_capabilities.is_empty());
        assert!(old.baseline.is_none());
    }

    #[test]
    fn codemode_grant_is_recorded_only_for_the_present_admitted_basal_tool() {
        let capability = crate::persona::tool_gate::CODEMODE_CAPABILITY;
        for (provider, tool, tag, absent, expected) in [
            ("basal", "codemode", capability, false, true),
            ("basal", "codemode", capability, true, false),
            ("other", "codemode", capability, false, false),
            ("basal", "other", capability, false, false),
            ("basal", "codemode", "other/v1", false, false),
        ] {
            let composition = json!({"providers":[{"provider":provider,"tools":[{"name":tool,"capabilities":[tag]}]}]});
            let admitted = if absent {
                json!({"providers":[]})
            } else {
                composition.clone()
            };
            let mut baseline =
                json!({"composition_digest":super::super::plan::jcs_digest(&admitted).unwrap()});
            if absent {
                baseline["absent_items"] = json!([{"kind":"tool","provider":provider}]);
            }
            let plan = json!({"composition":composition,"tool_items":[{"provider":provider,"optional":true}]});
            let mut record = record();
            record.record_baseline(&plan, baseline).unwrap();
            assert_eq!(
                record.granted_capabilities.contains(&capability.to_owned()),
                expected,
                "{plan}"
            );
        }
    }
}
