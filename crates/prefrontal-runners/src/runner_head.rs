//! Heads hosted by an llm-runner instead of core's OpenCode plugin.
//!
//! A head moves onto a runner (Thalamus's OpenCode runner, `thalamus-harness`)
//! with `runner_head.adopt`. Core composes the head's plan for the model the
//! head runs on, asks the runner to start the head's host with that plan
//! (`harness.host_start`), and then adopts the session as its owner
//! (`session.adopt`) with byte-identical plan bytes. Both calls go on a route
//! opened under the head's own scope and bound to the harness's native session
//! id, so the runner records core's scope as the owner, never a field in the
//! request.
//!
//! A move with an offline export step prepares first: `runner_head.prepare`
//! composes the same plan adopt would and records it under core's data dir,
//! so the export replays the exact plan and model. A later adopt sends the
//! recorded bytes while the providers still compose them, and refuses with
//! `plan_changed` when any item digest changed since the prepare.
//!
//! The binding is stored before the first call. Each send id is derived from
//! the plan identity, so repeating the op after a crash or a lost reply sends
//! the same requests, and the runner answers an exact repeat from its own
//! record without writing anything.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::CallError;
use subc_protocol::ErrorBody;

use crate::fetch_plan::plan::{self, PlanModel};

/// Replaces the runner's own text for a host that failed to start; the runner's
/// reason stays in `detail.host_error`.
pub const HOST_UNAVAILABLE_MESSAGE: &str = "the runner couldn't start its harness host, so no session was created and this start attempt is over. The host's own error is in detail.host_error. Start again once the host is fixed; a different model is accepted.";

pub fn call_error(method: &str, error: CallError) -> ErrorBody {
    match error {
        CallError::Module(mut body) => {
            if method == crate::runner_head::OP_HOST_START
                && body.code == cortexkit_role_llm_runner::errors::HOST_UNAVAILABLE
            {
                body.message = HOST_UNAVAILABLE_MESSAGE.into();
            }
            body
        }
        CallError::NotSent(error) => ErrorBody::new(
            "runner_head_not_sent",
            format!("{method} was not sent: {error}"),
        ),
        other => ErrorBody::new(
            "runner_head_outcome_unknown",
            format!("{method}: {other}; repeat the op, the runner answers an exact repeat from its record"),
        ),
    }
}

pub const OP_ADOPT: &str = "runner_head.adopt";
pub const OP_START: &str = "runner_head.start";
/// Moves a held Broca head to a new, empty session under the same agent id;
/// the next start binds it and the first send carries core's plan.
pub const OP_FRESH_SESSION: &str = "runner_head.fresh_session";
pub const OP_IMPORT_HISTORY: &str = "runner_head.import_history";
pub const OP_INSTALL_VIEW: &str = "runner_head.install_view";
pub const OP_SET_MODEL: &str = "runner_head.set_model";

/// Whether a runner's refusal says that the chat's program can't use the model, its
/// effort or its service tier. The code is a plain `invalid_params`.
pub fn refuses_the_model(detail: Option<&Value>) -> bool {
    use cortexkit_role_llm_runner::head_selection::{UNSUPPORTED_MODEL, UNSUPPORTED_TIER};
    matches!(
        detail.and_then(|detail| detail["reason"].as_str()),
        Some(UNSUPPORTED_MODEL | UNSUPPORTED_TIER)
    )
}
pub const OP_FLUSH: &str = "runner_head.flush";
pub const OP_PENDING_CHANGES: &str = "runner_head.pending_changes";
pub const OP_MODEL_CHANGE_COSTS: &str = "runner_head.model_change_costs";
pub const OP_LOCATE: &str = "runner_head.locate";

#[path = "runner_head_model_moment.rs"]
pub mod model_moment;
/// Compose the head's plan exactly as [`OP_ADOPT`] would and record it for an
/// offline export step: the export replays the first compaction Setup the
/// runner will send at `harness.host_start`, so it needs the exact plan and
/// model object core will send. A later adopt sends the recorded plan byte
/// for byte while the providers still compose it, and refuses with
/// `plan_changed` when any item digest changed since the prepare.
pub const OP_PREPARE: &str = "runner_head.prepare";
/// Lift the notice hold a prepare placed on a head whose move did not go
/// ahead, so its held notices reach its current session again. An adopt
/// lifts the hold itself.
pub const OP_RELEASE: &str = "runner_head.release";
/// The longest notice hold a prepare may place: one move window with room to
/// spare. The hold also ends by itself when it expires.
pub const MAX_HOLD_MINUTES: u64 = 24 * 60;
/// A runner reports a head session a person started in it, and receives the
/// head's plan. Core attaches the session to the project's registry head, then
/// adopts it. Served only to the runner modules in [`ATTACH_RUNNERS`].
pub const OP_ATTACH: &str = "runner_head.attach";
/// Each runner module that may attach a session, and the harness it hosts.
pub const ATTACH_RUNNERS: &[(&str, &str)] = &[("thalamus-harness", "pi")];
pub const OP_ROLE_DESCRIBE: &str = "role.describe";
pub const OP_HOST_START: &str = "harness.host_start";
pub const OP_SESSION_ADOPT: &str = "session.adopt";
pub const OP_SESSION_SEND: &str = "session.send";
/// The `role.describe` group naming a runner that serves `session.adopt`.
pub const ADOPT_GROUP: &str = "adopt";
pub const ADOPT_IMPORT_GROUP: &str = "adopt_import";

pub fn handles(method: &str) -> bool {
    method == OP_ADOPT
        || method == OP_START
        || method == OP_FRESH_SESSION
        || method == OP_IMPORT_HISTORY
        || method == OP_INSTALL_VIEW
        || method == OP_PREPARE
        || method == OP_RELEASE
        || method == OP_ATTACH
        || method == crate::runner_head_refresh::OP_REFRESH
        || method == crate::runner_head_refresh::OP_REFETCH_ALL
        || method == crate::runner_head_refresh::OP_STATUS
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdoptRequest {
    pub agent_id: String,
    pub runner_module: String,
    pub project_root: String,
    pub model: ModelRef,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartRequest {
    pub agent_id: String,
    pub model: ModelRef,
    pub runner_module: Option<String>,
    pub harness: Option<String>,
    pub project_root: Option<String>,
    pub hold_notice_ms: Option<u64>,
    #[serde(default)]
    pub probe: bool,
    #[serde(default)]
    pub canary: bool,
}

pub fn decode_start_request(params: Value) -> Result<StartRequest, ErrorBody> {
    let request: StartRequest = serde_json::from_value(params).map_err(|_| {
        refusal(
            "invalid_params",
            "runner_head.start takes agent_id, runner_module and the head's model, and an operator may add probe: true.",
        )
    })?;
    if request.canary && !request.probe {
        return Err(refusal(
            "invalid_params",
            "runner_head.start takes `canary: true` only together with `probe: true`. Nothing was started.",
        ));
    }
    if request.agent_id.trim().is_empty()
        || request
            .runner_module
            .as_ref()
            .is_some_and(|module| module.trim().is_empty())
        || request
            .hold_notice_ms
            .is_some_and(|ms| ms == 0 || ms > MAX_HOLD_MINUTES * 60_000)
    {
        return Err(refusal(
            "invalid_params",
            "runner_head.start needs a non-empty agent_id; runner_module, when given, can't be empty; hold_notice_ms, when given, must be from 1 ms to one day.",
        ));
    }
    Ok(request)
}

/// The model the head's host starts on: the wire form `{provider, model,
/// variant?, service_tier?}`. Old bindings omit the tier and mean standard.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ModelRef {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier: Option<cortexkit_role_llm_runner::service_tier::ServiceTier>,
}

impl ModelRef {
    pub fn is_valid(&self) -> bool {
        !self.provider.trim().is_empty()
            && !self.model.trim().is_empty()
            && !self
                .variant
                .as_ref()
                .is_some_and(|variant| variant.trim().is_empty())
    }

    pub fn selection(&self) -> Value {
        let mut value = serde_json::to_value(self).expect("model selection serializes");
        value["service_tier"] = json!(self.service_tier.unwrap_or_default());
        value
    }

    /// The same model in the form the head persona item names it.
    pub fn plan_model(&self) -> PlanModel {
        PlanModel {
            provider: self.provider.clone(),
            id: self.model.clone(),
            variant: self.variant.clone(),
        }
    }
}

/// Refresh acceptance records the whole plan atomically, including its model.
/// Older runners leave selection on the binding instead.
pub fn binding_model(
    binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
) -> Result<ModelRef, ErrorBody> {
    serde_json::from_value(binding.plan.get("model").unwrap_or(&binding.model).clone()).map_err(
        |_| {
            refusal(
                "runner_head_store",
                "The model recorded for this head isn't a valid choice, so core can't use it. Set the head's model again.",
            )
        },
    )
}

/// One call to the runner on the head's scoped route. A refusal is the
/// runner's own error body; a transport failure is mapped to one by the port.
#[async_trait]
pub trait RunnerHeadPort: Send + Sync {
    /// A scoped port keeps its original session even if the agent moves while
    /// a send is waiting for the runner-head lock.
    fn session_identity(&self) -> Option<(&str, &str)> {
        None
    }

    /// The runner accepted a refreshed plan or adopted the head's session;
    /// either event permits a suspended subscription to check read access again.
    fn plan_accepted(&self) {}

    fn declares_plan_notes(&self) -> bool {
        false
    }

    fn declares_refresh_relaunch(&self) -> bool {
        false
    }

    /// The capability groups the runner's last `role.describe` listed, sorted,
    /// or `None` when this port hasn't described the runner.
    fn declared_capabilities(&self) -> Option<Vec<String>> {
        None
    }

    /// The service tiers that the runner's last `role.describe` declared for
    /// `provider`, or `None` when it declared none or this port hasn't
    /// described the runner. See [`declared_service_tiers`].
    fn declared_service_tiers(&self, _provider: &str) -> Option<Value> {
        None
    }

    /// Re-preflight providers after a definite refusal of a frozen plan.
    async fn recompose_plan(
        &self,
        _binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        _refused_plan: &Value,
        _refresh: bool,
    ) -> Result<Option<crate::fetch_plan::plan::FetchPlan>, ErrorBody> {
        Ok(None)
    }

    async fn fetch_system_text(
        &self,
        _item: &Value,
        _plan: &Value,
        _digest_only: bool,
    ) -> Result<Value, ErrorBody> {
        Err(ErrorBody::new(
            "runner_head_text_unavailable",
            "Core couldn't fetch this head's system text.",
        ))
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody>;

    /// A host-start refusal guarantees that no session was created. Ports that
    /// can distinguish a runner refusal from transport loss preserve that fact;
    /// otherwise a failed call conservatively keeps the start replayable.
    async fn host_start(&self, params: Value) -> Result<Value, StartFailure> {
        self.call(OP_HOST_START, params).await.map_err(Into::into)
    }
}

pub fn refusal(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(code, message.into())
}

/// Whether the runner's `role.describe` answer lists `group`.
pub fn declares_group(describe: &Value, group: &str) -> bool {
    describe
        .get("capabilities")
        .and_then(Value::as_array)
        .is_some_and(|groups| groups.iter().any(|value| value.as_str() == Some(group)))
}

/// Every group that the runner's `role.describe` answer lists. `None` when
/// `describe` is no answer at all; one without a list declares no group.
pub fn declared_groups(describe: &Value) -> Option<Vec<String>> {
    let answer = describe.as_object()?;
    let listed = answer.get("capabilities").and_then(Value::as_array);
    let groups = listed.into_iter().flatten().filter_map(Value::as_str);
    Some(groups.map(str::to_owned).collect())
}

/// What the runner's `role.describe` answer declares about `provider`'s service
/// tiers. Older runners declare them per wire API and not per provider, so all of
/// that declaration counts. It does too when the answer doesn't name the
/// provider, because the head's account can belong to another provider than its
/// model.
pub fn declared_service_tiers(describe: &Value, provider: &str) -> Option<Value> {
    let declared = |member: &str| describe.get(member).filter(|tiers| !tiers.is_null());
    declared("service_tiers_by_provider")
        .map(|providers| providers.get(provider).unwrap_or(providers))
        .or_else(|| declared("service_tiers"))
        .cloned()
}

pub fn select_plan_model(
    plan: &mut crate::fetch_plan::plan::FetchPlan,
    describe: &Value,
    model: &ModelRef,
) -> Result<(), ErrorBody> {
    if declares_group(
        describe,
        cortexkit_role_llm_runner::capabilities::HEAD_SELECTION,
    ) {
        plan.value["model"] = model.selection();
        plan.identity = crate::fetch_plan::plan::plan_identity(&plan.value).map_err(|_| {
            refusal(
                "runner_head_plan_unavailable",
                "Core couldn't compute the identity of the head's new plan, so it wasn't sent.",
            )
        })?;
    }
    Ok(())
}

pub fn core_send_request(mut request: Value, describe: &Value) -> Value {
    let urgent = request
        .as_object_mut()
        .and_then(|object| object.remove("core_worker_notice_urgent"))
        == Some(Value::Bool(true));
    let inbox_delivery = crate::inbox::runner_head::project_delivery(&mut request, describe);
    // Ungrouped legacy requests retain their urgent-notice steering. When
    // project_delivery handles an inbox send, do not override its choice.
    if !inbox_delivery
        && urgent
        && (declares_group(describe, "steer") || declares_group(describe, "delivery_order"))
    {
        request["delivery"] = json!("steer");
    }
    crate::message_marks::project(&mut request, Some(describe));
    crate::inbox::runner_head::project_notice_keep(&mut request, describe);
    if declares_group(
        describe,
        cortexkit_role_llm_runner::capabilities::HEAD_SELECTION,
    ) {
        if let Some(object) = request.as_object_mut() {
            object.remove("model");
        }
    }
    request
}

/// The host start for `plan`. Its send id names the plan, so the same plan
/// always repeats the same request and another plan never reuses its id. The
/// variant rides inside `model`, as `session.send` takes it; the runner refuses
/// any other top-level field.
pub fn host_start_request(plan: &Value, plan_identity: &str, model: &ModelRef) -> Value {
    let mut host_model =
        cortexkit_role_llm_runner::host_start::HostStartModel::new(&model.provider, &model.model);
    if let Some(variant) = &model.variant {
        host_model = host_model.with_variant(variant);
    }
    json!({
        "send_id": format!("host-start:{plan_identity}"),
        "plan": plan,
        "model": host_model,
    })
}

/// The adoption under `plan`, with the same plan bytes the host start carried.
pub fn adopt_request(plan: &Value, plan_identity: &str) -> Value {
    json!({"send_id": format!("adopt:{plan_identity}"), "plan": plan})
}

/// Refuse a reply whose applied plan is not the plan core sent: the host or
/// the session would then run with tools and text core never composed.
pub fn check_applied(op: &str, reply: &Value, plan_identity: &str) -> Result<(), ErrorBody> {
    match reply.get("applied_plan_digest").and_then(Value::as_str) {
        Some(applied) if applied == plan_identity => Ok(()),
        Some(applied) => Err(refusal(
            "runner_head_plan_mismatch",
            format!("{op} applied plan {applied}, but core sent plan {plan_identity}; nothing more was sent"),
        )),
        None => Err(refusal(
            "runner_head_reply_invalid",
            format!("{op} answered without applied_plan_digest: {reply}"),
        )),
    }
}

/// What the runner answered.
#[derive(Debug, Clone, PartialEq)]
pub struct StartOutcome {
    pub host_start: Value,
    /// `None` when the runner does not declare `adopt` yet: the host runs
    /// with the plan, and the op is repeated once the runner declares it.
    pub adopt: Option<Value>,
}

/// Start the head's host with `plan`, then adopt the session when the runner
/// declares `adopt`. Nothing is adopted under a plan the host did not apply.
pub async fn start_and_adopt(
    port: &dyn RunnerHeadPort,
    describe: &Value,
    plan: &Value,
    plan_identity: &str,
    model: &ModelRef,
) -> Result<StartOutcome, ErrorBody> {
    start_and_adopt_classified(port, describe, plan, plan_identity, model, false)
        .await
        .map_err(|failure| failure.error)
}

/// Keep an actual host-start refusal distinct from errors after the host
/// may have started, including malformed success replies and adopt refusals.
pub struct StartFailure {
    pub error: ErrorBody,
    pub host_start_refused: bool,
}

pub fn plan_stale(error: &ErrorBody) -> bool {
    error.code == cortexkit_role_llm_runner::errors::PLAN_STALE
}

/// The refusal of a plan that a provider's missing answer would leave
/// incomplete. Its detail names the `provider`.
pub const PROVIDER_LATE: &str = "runner_head_provider_late";

pub fn provider_late(provider: &str, stage: &str) -> ErrorBody {
    let mut error = refusal(
        PROVIDER_LATE,
        format!("The {provider} module didn't answer its {stage} request in time, so the session wasn't started with an incomplete plan. Nothing was sent to the runner. Try again in a minute."),
    );
    error.detail = Some(json!({"provider": provider, "stage": stage, "retryable": true}));
    error
}

impl From<ErrorBody> for StartFailure {
    fn from(error: ErrorBody) -> Self {
        Self {
            error,
            host_start_refused: false,
        }
    }
}

pub async fn start_and_adopt_classified(
    port: &dyn RunnerHeadPort,
    describe: &Value,
    plan: &Value,
    plan_identity: &str,
    model: &ModelRef,
    fresh_probe: bool,
) -> Result<StartOutcome, StartFailure> {
    let host_start = port
        .host_start(host_start_request(plan, plan_identity, model))
        .await?;
    check_applied(OP_HOST_START, &host_start, plan_identity)?;
    if !declares_group(describe, ADOPT_GROUP) {
        return Ok(StartOutcome {
            host_start,
            adopt: None,
        });
    }
    let adopt = adopt_started(port, describe, plan, plan_identity, fresh_probe).await?;
    Ok(StartOutcome {
        host_start,
        adopt: Some(adopt),
    })
}

/// Adopt under the plan the runner already applied during host start.
pub async fn adopt_started(
    port: &dyn RunnerHeadPort,
    describe: &Value,
    plan: &Value,
    plan_identity: &str,
    fresh_probe: bool,
) -> Result<Value, ErrorBody> {
    let mut request = adopt_request(plan, plan_identity);
    if fresh_probe {
        // Thalamus freezes a fresh head's retention at adopt, after host_start
        // and before any session.send. An ordinary adopt leaves it untouched.
        crate::llm_runner_consumer::session_retention::apply_probe(&mut request, describe);
    }
    let adopt = port.call(OP_SESSION_ADOPT, request).await?;
    check_applied(OP_SESSION_ADOPT, &adopt, plan_identity)?;
    port.plan_accepted();
    Ok(adopt)
}

/// Read and check the request before anything is composed or sent.
pub fn decode_request(params: Value) -> Result<AdoptRequest, ErrorBody> {
    let request: AdoptRequest = serde_json::from_value(params)
        .map_err(|error| refusal("invalid_params", format!("{OP_ADOPT}: {error}")))?;
    check_request(OP_ADOPT, &request)?;
    Ok(request)
}

/// Check a resolved move the way an adopt is checked, naming `op`.
fn check_request(op: &str, request: &AdoptRequest) -> Result<(), ErrorBody> {
    let root = Path::new(&request.project_root);
    if !root.is_absolute() || !root.is_dir() {
        return Err(refusal(
            "invalid_params",
            format!(
                "{op}: project_root {} is not an absolute directory",
                request.project_root
            ),
        ));
    }
    if request.runner_module.trim().is_empty() {
        return Err(refusal(
            "invalid_params",
            format!("{op}: runner_module is empty"),
        ));
    }
    Ok(())
}

/// A prepare request names the same move an adopt would make. Every field but
/// the agent may be omitted when the agent already has a recorded runner-head
/// binding, and the recorded value is reused for it; ahead of the first
/// adoption there is no binding, so every field is required.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrepareRequest {
    pub agent_id: String,
    pub runner_module: Option<String>,
    pub project_root: Option<String>,
    pub model: Option<ModelRef>,
    /// Hold the head's notices for this many minutes (1 to
    /// [`MAX_HOLD_MINUTES`]), so nothing reaches its current session while
    /// its history is exported and moved. Adopt lifts the hold, as does
    /// [`OP_RELEASE`]; otherwise it expires.
    #[serde(default)]
    pub hold_notices_minutes: Option<u64>,
}

/// The notice hold a prepare placed, recorded so adopt or release lifts that
/// hold and only that one. The hold is the user's per-agent do-not-disturb
/// layer. When the user had already set that layer, the hold extends it and
/// lifting puts the user's own end time back, unless it has passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoticeHold {
    pub until_ms: i64,
    pub previous_until_ms: Option<i64>,
}

/// Hold a head's notices for `minutes` on the user's per-agent do-not-disturb
/// layer. A user layer that already lasts at least that long covers the window
/// and is left alone, so nothing is recorded to lift.
pub fn place_notice_hold(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent_id: &str,
    minutes: u64,
    now: i64,
) -> Result<Option<NoticeHold>, ErrorBody> {
    if minutes == 0 || minutes > MAX_HOLD_MINUTES {
        return Err(refusal(
            "invalid_params",
            format!("hold_notices_minutes must be 1 to {MAX_HOLD_MINUTES}"),
        ));
    }
    let until_ms = now.saturating_add(minutes as i64 * 60_000);
    place_notice_hold_until(store, agent_id, until_ms, now)
}

pub fn place_notice_hold_until(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent_id: &str,
    until_ms: i64,
    now: i64,
) -> Result<Option<NoticeHold>, ErrorBody> {
    let key = prefrontal_core_store::inbox::DndLayerKey::UserAgent(agent_id.to_owned());
    let existing = store
        .inbox_dnd_layers_for(agent_id)
        .map_err(|error| refusal("runner_head_store", error.to_string()))?
        .into_iter()
        .find(|layer| layer.key == key);
    if existing.as_ref().is_some_and(|layer| {
        layer
            .until_ms
            .is_none_or(|previous| previous > now && previous >= until_ms)
    }) {
        return Ok(None);
    }
    let previous_until_ms = existing
        .and_then(|layer| layer.until_ms)
        .filter(|until| *until > now);
    match store
        .inbox_dnd_set(&key, until_ms, now)
        .map_err(|error| refusal("runner_head_store", error.to_string()))?
    {
        Ok(_) => Ok(Some(NoticeHold {
            until_ms,
            previous_until_ms,
        })),
        Err(refused) => Err(refusal(
            "runner_head_hold_refused",
            format!("core could not hold {agent_id}'s notices: {refused:?}"),
        )),
    }
}

/// Lift a hold a prepare placed. The layer is changed only while it still ends
/// where the hold set it: a layer the user changed since is theirs. When the
/// hold extended a user layer that has not ended yet, that end time comes back
/// instead of a clear. Returns what happened: `lifted`, `restored` or
/// `changed_since`.
pub fn lift_notice_hold(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent_id: &str,
    hold: NoticeHold,
    now: i64,
) -> Result<&'static str, ErrorBody> {
    use prefrontal_core_store::inbox::DndRestore;

    let restored = store
        .inbox_dnd_restore_user_agent(agent_id, hold.until_ms, hold.previous_until_ms, now)
        .map_err(|error| refusal("runner_head_store", error.to_string()))?;
    Ok(match restored {
        DndRestore::ChangedSince => "changed_since",
        DndRestore::Restored => "restored",
        DndRestore::Cleared => "lifted",
    })
}

/// A runner's report of a head session a person started in it.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttachRequest {
    pub harness: String,
    pub session: String,
    pub project_root: String,
    pub model: ModelRef,
}

/// Read an attach from `runner_module` and check it names the harness that
/// runner hosts.
pub fn decode_attach_request(
    runner_module: &str,
    params: Value,
) -> Result<AttachRequest, ErrorBody> {
    let request: AttachRequest = serde_json::from_value(params)
        .map_err(|error| refusal("invalid_params", format!("{OP_ATTACH}: {error}")))?;
    let hosted = ATTACH_RUNNERS
        .iter()
        .find(|(module, _)| *module == runner_module)
        .map(|(_, harness)| *harness);
    if hosted != Some(request.harness.as_str()) {
        return Err(refusal(
            "runner_head_unsupported_harness",
            format!(
                "{OP_ATTACH}: {runner_module} cannot attach a {} session",
                request.harness
            ),
        ));
    }
    if request.session.trim().is_empty() {
        return Err(refusal(
            "invalid_params",
            format!("{OP_ATTACH}: session is empty"),
        ));
    }
    let root = Path::new(&request.project_root);
    if !root.is_absolute() || !root.is_dir() {
        return Err(refusal(
            "invalid_params",
            format!(
                "{OP_ATTACH}: project_root {} is not an absolute directory",
                request.project_root
            ),
        ));
    }
    Ok(request)
}

/// Read a release request: the agent whose hold is lifted.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseRequest {
    pub agent_id: String,
}

pub fn decode_release_request(params: Value) -> Result<ReleaseRequest, ErrorBody> {
    serde_json::from_value(params)
        .map_err(|error| refusal("invalid_params", format!("{OP_RELEASE}: {error}")))
}

/// Read a prepare request without resolving its omitted fields yet.
pub fn decode_prepare_request(params: Value) -> Result<PrepareRequest, ErrorBody> {
    serde_json::from_value(params)
        .map_err(|error| refusal("invalid_params", format!("{OP_PREPARE}: {error}")))
}

/// Fill a prepare request's omitted fields from the agent's recorded binding
/// and check the resolved move the same way an adopt is checked.
pub fn resolve_prepare_request(
    request: &PrepareRequest,
    binding: Option<&prefrontal_core_store::runner_head::RunnerHeadBinding>,
) -> Result<AdoptRequest, ErrorBody> {
    let missing = |field: &str| {
        refusal(
            "invalid_params",
            format!(
                "{OP_PREPARE}: {field} is required without a recorded runner-head binding for agent {}",
                request.agent_id
            ),
        )
    };
    let runner_module = request
        .runner_module
        .clone()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| binding.map(|binding| binding.runner_module.clone()))
        .ok_or_else(|| missing("runner_module"))?;
    let project_root = request
        .project_root
        .clone()
        .filter(|value| !value.is_empty())
        .or_else(|| binding.map(|binding| binding.project_root.clone()))
        .ok_or_else(|| missing("project_root"))?;
    let model = match (&request.model, binding) {
        (Some(model), _) => model.clone(),
        (None, Some(binding)) => binding_model(binding)?,
        (None, None) => return Err(missing("model")),
    };
    let resolved = AdoptRequest {
        agent_id: request.agent_id.clone(),
        runner_module,
        project_root,
        model,
    };
    check_request(OP_PREPARE, &resolved)?;
    Ok(resolved)
}

/// The prepared runner-head plan on disk: the exact plan and model object
/// `runner_head.adopt` will send, so an offline export step can replay the
/// runner's first compaction Setup ahead of the adoption.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PreparedRunnerHeadPlan {
    pub agent_id: String,
    pub runner_module: String,
    pub project_root: String,
    pub model: ModelRef,
    pub plan: Value,
    pub plan_identity: String,
    pub composition_digest: String,
    pub prepared_at_ms: i64,
    /// The notice hold this prepare placed, if it was asked to hold notices
    /// and the user's own layer did not already cover the window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice_hold: Option<NoticeHold>,
}

/// The file a prepared runner-head plan is recorded in, under core's data
/// dir. The agent id names a directory, never a path: separators and
/// dot-segments are refused rather than resolved.
pub fn prepared_plan_path(data_dir: &Path, agent_id: &str) -> Result<PathBuf, ErrorBody> {
    if agent_id.is_empty()
        || agent_id == "."
        || agent_id == ".."
        || agent_id.contains('/')
        || agent_id.contains('\\')
    {
        return Err(refusal(
            "invalid_params",
            format!("{OP_PREPARE}: agent_id {agent_id:?} cannot name a prepared-plan file"),
        ));
    }
    Ok(data_dir
        .join("runner-heads")
        .join(agent_id)
        .join("prepared.json"))
}

/// Record a prepared plan for the offline export step to read.
pub fn write_prepared_plan(
    path: &Path,
    prepared: &PreparedRunnerHeadPlan,
) -> Result<(), ErrorBody> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| {
            refusal(
                "runner_head_prepare_failed",
                format!(
                    "could not create the prepared-plan directory {}: {error}",
                    parent.display()
                ),
            )
        })?;
    }
    let bytes = serde_json::to_vec_pretty(prepared).map_err(|error| {
        refusal(
            "runner_head_prepare_failed",
            format!("could not encode the prepared plan: {error}"),
        )
    })?;
    std::fs::write(path, bytes).map_err(|error| {
        refusal(
            "runner_head_prepare_failed",
            format!("could not write {}: {error}", path.display()),
        )
    })?;
    Ok(())
}

/// Read back a prepared plan, or `None` when the agent has none. A file that
/// does not decode, names another agent, or disagrees with the plan it holds
/// is refused: adopting from it could send bytes the export never saw.
pub fn load_prepared_plan(
    data_dir: &Path,
    agent_id: &str,
) -> Result<Option<PreparedRunnerHeadPlan>, ErrorBody> {
    let path = prepared_plan_path(data_dir, agent_id)?;
    let bytes = match std::fs::read(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(refusal(
                "runner_head_prepare_failed",
                format!("could not read {}: {error}", path.display()),
            ));
        }
        Ok(bytes) => bytes,
    };
    let prepared: PreparedRunnerHeadPlan = serde_json::from_slice(&bytes).map_err(|error| {
        refusal(
            "runner_head_prepared_invalid",
            format!("{} does not hold a prepared plan: {error}", path.display()),
        )
    })?;
    if prepared.agent_id != agent_id {
        return Err(refusal(
            "runner_head_prepared_invalid",
            format!(
                "{} holds a prepared plan for agent {}, not {agent_id}",
                path.display(),
                prepared.agent_id
            ),
        ));
    }
    let identity = plan::plan_identity(&prepared.plan).map_err(|error| {
        refusal(
            "runner_head_prepared_invalid",
            format!(
                "the prepared plan in {} does not canonicalize: {error}",
                path.display()
            ),
        )
    })?;
    if identity != prepared.plan_identity {
        return Err(refusal(
            "runner_head_prepared_invalid",
            format!(
                "the prepared plan in {} disagrees with the plan it holds",
                path.display()
            ),
        ));
    }
    Ok(Some(prepared))
}

/// The canonical digest of one plan item, or `None` when the item is absent.
fn item_digest(item: Option<&Value>) -> Option<String> {
    item.filter(|item| !item.is_null())
        .and_then(|item| plan::jcs_digest(item).ok())
}

/// The items of one plan list by provider, as canonical digests.
fn items_by_provider(plan: &Value, list: &str) -> std::collections::BTreeMap<String, String> {
    plan[list]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    item["provider"].as_str().map(|provider| {
                        // Canonical bytes, so key order can never read as a change.
                        let digest = plan::jcs_digest(item)
                            .map_or_else(|_| item.to_string(), |digest| digest);
                        (provider.to_owned(), digest)
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The composition entries of a plan by provider, as canonical digests.
fn composition_by_provider(plan: &Value) -> std::collections::BTreeMap<String, String> {
    plan["composition"]["providers"]
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    entry["provider"].as_str().map(|provider| {
                        let digest = plan::jcs_digest(entry)
                            .map_or_else(|_| entry.to_string(), |digest| digest);
                        (provider.to_owned(), digest)
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The plan items whose digest changed between the prepared plan and a fresh
/// composition, as `list:provider` names (`tool_items:magic-context`,
/// `system_text_items:prefrontal-core`, `compaction_item`) and
/// `composition:provider` for manifest-only drift, plus `plan` when only
/// untracked bytes changed. Empty exactly when the plans are identical.
pub fn changed_plan_items(prepared: &Value, fresh: &Value) -> Vec<String> {
    let mut changed = Vec::new();
    for list in ["tool_items", "system_text_items"] {
        let before = items_by_provider(prepared, list);
        let after = items_by_provider(fresh, list);
        let mut providers: Vec<&String> = before.keys().chain(after.keys()).collect();
        providers.sort();
        providers.dedup();
        for provider in providers {
            if before.get(provider) != after.get(provider) {
                changed.push(format!("{list}:{provider}"));
            }
        }
    }
    if item_digest(prepared.get("compaction_item")) != item_digest(fresh.get("compaction_item")) {
        changed.push("compaction_item".to_owned());
    }
    // The composition is derived from the manifests, not the items: a provider
    // catalog change adds tools without touching any item. Compare each
    // composition entry by provider so the refusal names it.
    let before = composition_by_provider(prepared);
    let after = composition_by_provider(fresh);
    let mut providers: Vec<&String> = before.keys().chain(after.keys()).collect();
    providers.sort();
    providers.dedup();
    for provider in providers {
        if before.get(provider) != after.get(provider) {
            changed.push(format!("composition:{provider}"));
        }
    }
    if changed.is_empty() && plan::jcs_digest(prepared).ok() != plan::jcs_digest(fresh).ok() {
        changed.push("plan".to_owned());
    }
    changed
}

/// Refuse an adopt whose fresh plan differs from the prepared one: the
/// offline export replayed the prepared plan, so sending another would
/// discard it. Names the changed items and tells the operator to prepare
/// again and redo the export.
pub fn plan_changed_error(agent_id: &str, changed: &[String]) -> ErrorBody {
    refusal(
        "plan_changed",
        format!(
            "the runner-head plan for agent {agent_id} changed since prepare ({}); run runner_head.prepare again and redo the export before adopting",
            changed.join(", ")
        ),
    )
}

/// The plan an adopt sends when a prepared plan exists: the recorded bytes
/// while the fresh composition matches, else a `plan_changed` refusal naming
/// the changed items. Adopt must never send a different plan.
pub fn select_prepared_plan(
    prepared: &PreparedRunnerHeadPlan,
    fresh: &Value,
    agent_id: &str,
) -> Result<Value, ErrorBody> {
    let changed = changed_plan_items(&prepared.plan, fresh);
    if changed.is_empty() {
        Ok(prepared.plan.clone())
    } else {
        Err(plan_changed_error(agent_id, &changed))
    }
}
