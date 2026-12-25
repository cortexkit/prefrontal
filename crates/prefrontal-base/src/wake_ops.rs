//! `wake.create` commits one wake plan: a wake-policy row and, for a schedule,
//! its schedule row.
//!
//! Authority is resolved from the caller's transport identity, stamped by the
//! dispatch loop before the operation runs (`callerHarness`/`callerSession`): the
//! person's own app may write every scope, while any other caller must
//! resolve to exactly one live registry agent and may then write ONLY
//! `scope_kind='agent'` rows keyed to itself. Callers that resolve to neither
//! are refused fail-closed.

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use prefrontal_core::wake_plan::{
    WakePlan, WakePlanPayloadKind, WakePlanScopeKind, WakePlanSourceKind, WakePlanUrgencyAction,
    WakePlanWhenKind,
};
use prefrontal_core_store::wake_policy::{
    CommitWakePlanInput, CreateWakeScheduleInput, UpsertWakePolicyInput, UrgencyAction,
    WakePayloadKind, WakePolicyStoreError, WakeScheduleCreator, WakeScopeKind, WakeSourceKind,
    WakeWhenKind,
};
use prefrontal_core_store::AlfonsoCoreStore;

pub const OP_CREATE: &str = "wake.create";

pub const OPERATIONS: [(&str, ManagementOperationKind); 1] =
    [(OP_CREATE, ManagementOperationKind::Mutate)];

pub fn handles(method: &str) -> bool {
    OPERATIONS.iter().any(|(name, _)| *name == method)
}

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .iter()
        .map(|(name, kind)| ManagementOperation {
            name: (*name).to_owned(),
            kind: kind.clone(),
            // subc-protocol 0.12.x: optional operator-facing description; None until
            // somebody writes real ones: no description is better than a made-up one.
            description: None,
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeOpError {
    pub code: &'static str,
    pub message: String,
}

impl WakeOpError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_request", message)
    }

    fn unauthorized(message: impl Into<String>) -> Self {
        Self::new("unauthorized", message)
    }
}

fn store_error(error: WakePolicyStoreError) -> WakeOpError {
    let code = match error {
        WakePolicyStoreError::Storage(_) => "transient_storage_failure",
        _ => "invalid_request",
    };
    WakeOpError::new(code, error.to_string())
}

// ── caller identity ─────────────────────────────────────────────────────────

/// The transport identity the dispatch loop stamped onto the request. Both
/// fields are transport-derived; callers cannot author them.
#[derive(Debug, Clone, Default)]
pub struct CallerStamp {
    pub harness: Option<String>,
    pub session: Option<String>,
    /// The request came from the person's own app.
    pub person: bool,
}

pub fn take_caller_stamp(params: &mut Value, person: bool) -> CallerStamp {
    let Some(object) = params.as_object_mut() else {
        return CallerStamp {
            person,
            ..CallerStamp::default()
        };
    };
    // Remove first: a caller-supplied copy must never survive when the route
    // carries no bind identity to overwrite it with.
    let mut take = |key: &str| -> Option<String> {
        match object.remove(key) {
            Some(Value::String(raw)) if !raw.is_empty() => Some(raw),
            _ => None,
        }
    };
    let harness = take("callerHarness");
    let session = take("callerSession");
    CallerStamp {
        harness,
        session,
        person,
    }
}

/// Who is asking: the person through their own app, exactly one live registry
/// agent, or nobody the module can name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeCaller {
    Person { session: String },
    Agent { agent_id: String },
    Unauthenticated,
}

pub fn classify_caller(store: &AlfonsoCoreStore, stamp: &CallerStamp) -> WakeCaller {
    if stamp.person {
        return WakeCaller::Person {
            session: stamp.session.clone().unwrap_or_default(),
        };
    }
    if let (Some(harness), Some(session)) = (stamp.harness.as_deref(), stamp.session.as_deref()) {
        if let Ok(Some(agent_id)) = store.find_live_agent_id_by_residence_session(harness, session)
        {
            return WakeCaller::Agent { agent_id };
        }
    }
    WakeCaller::Unauthenticated
}

/// Write authority over one scope coordinate. Agents write only their own
/// agent scope; everything broader is operator/app authored. Unauthenticated
/// callers write nothing (fail closed).
pub fn authorize_scope_write(
    caller: &WakeCaller,
    scope_kind: WakeScopeKind,
    scope_key: &str,
    op: &str,
) -> Result<(), WakeOpError> {
    match caller {
        WakeCaller::Person { .. } => Ok(()),
        WakeCaller::Agent { agent_id } => {
            if scope_kind == WakeScopeKind::Agent && scope_key == agent_id {
                Ok(())
            } else {
                Err(WakeOpError::unauthorized(format!(
                    "{op}: agents may only write scope_kind 'agent' rows keyed to themselves"
                )))
            }
        }
        WakeCaller::Unauthenticated => Err(WakeOpError::unauthorized(format!(
            "{op}: caller identity is required"
        ))),
    }
}

pub fn created_by_stamp(caller: &WakeCaller) -> String {
    match caller {
        WakeCaller::Person { session } => format!("user:{session}"),
        WakeCaller::Agent { agent_id } => format!("agent:{agent_id}"),
        WakeCaller::Unauthenticated => String::new(),
    }
}

// ── wire decoding ───────────────────────────────────────────────────────────

fn decode<T: DeserializeOwned>(params: Value, op: &str) -> Result<T, WakeOpError> {
    serde_json::from_value(params)
        .map_err(|error| WakeOpError::invalid(format!("{op} params: {error}")))
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// Refuse schedule shapes the driver cannot honor. Validation happens before wake.create commits its policy and schedule.
fn validate_schedule_shape(
    op: &str,
    when_kind: WakeWhenKind,
    when_expr: &str,
    tz: Option<&str>,
    condition_ref: Option<&str>,
    payload: &serde_json::Map<String, Value>,
    now: i64,
    one_shot: bool,
) -> Result<(), WakeOpError> {
    // The driver fires from the schedule's due time without evaluating a
    // condition. Refuse rather than store a reference that falsely promises
    // conditional delivery.
    if condition_ref.is_some() {
        return Err(WakeOpError::invalid(format!(
            "{op}: a schedule can't depend on a condition; to wake when something changes, use a Basal watch flow",
        )));
    }
    // The store validates only that a cron expression is non-empty; the driver
    // parses it. Refuse here what the driver would fail on at every pass: a
    // syntax error, or a calendar the expression never matches.
    if when_kind == WakeWhenKind::Cron {
        if let Err(error) = crate::schedule_driver::cron_first_occurrence(when_expr, tz, now) {
            return Err(WakeOpError::invalid(format!(
                "{op}: cron expression cannot be armed: {error}"
            )));
        }
    }
    if let Some(problem) =
        crate::schedule_driver::timed_schedule_problem(when_kind, when_expr, now, one_shot)
    {
        // A too-frequent recurring interval could fire, just too often, so it
        // carries no "can never fire" prefix; every other timed shape does.
        if problem == crate::schedule_driver::RECURRING_INTERVAL_FLOOR_TEXT {
            return Err(WakeOpError::invalid(format!("{op}: {problem}")));
        }
        return Err(WakeOpError::invalid(format!(
            "{op}: this schedule can never fire: {problem}"
        )));
    }
    if let Some(problem) = crate::schedule_driver::schedule_payload_problem(payload) {
        return Err(WakeOpError::invalid(format!(
            "{op}: this schedule can never fire: {problem}"
        )));
    }
    Ok(())
}

// ── wake.create: commit one authored plan ──────────────────────────────────

#[derive(Debug, Deserialize)]
struct CreateRequest {
    plan: WakePlan,
}

fn plan_source_kind(kind: WakePlanSourceKind) -> WakeSourceKind {
    match kind {
        WakePlanSourceKind::Schedule => WakeSourceKind::Schedule,
        WakePlanSourceKind::ExternalEvent => WakeSourceKind::ExternalEvent,
    }
}

fn plan_urgency_action(action: WakePlanUrgencyAction) -> UrgencyAction {
    match action {
        WakePlanUrgencyAction::Wake => UrgencyAction::Wake,
        WakePlanUrgencyAction::Piggyback => UrgencyAction::Piggyback,
        WakePlanUrgencyAction::Silent => UrgencyAction::Silent,
    }
}

fn plan_when_kind(kind: WakePlanWhenKind) -> WakeWhenKind {
    match kind {
        WakePlanWhenKind::Cron => WakeWhenKind::Cron,
        WakePlanWhenKind::Interval => WakeWhenKind::Interval,
        WakePlanWhenKind::Instant => WakeWhenKind::Instant,
    }
}

fn plan_payload_kind(kind: WakePlanPayloadKind) -> WakePayloadKind {
    match kind {
        WakePlanPayloadKind::WakePrompt => WakePayloadKind::WakePrompt,
        WakePlanPayloadKind::MintWork => WakePayloadKind::MintWork,
    }
}

fn plan_scope_kind(kind: WakePlanScopeKind) -> WakeScopeKind {
    match kind {
        WakePlanScopeKind::Global => WakeScopeKind::Global,
        WakePlanScopeKind::Workspace => WakeScopeKind::Workspace,
        WakePlanScopeKind::Project => WakeScopeKind::Project,
        WakePlanScopeKind::Agent => WakeScopeKind::Agent,
    }
}

/// Resolve the scope a plan commits at. A plan that declares a scope is held
/// to it under the caller's authority (an agent declaring a project scope is
/// refused); a plan that declares
/// none is stamped by the caller's authority: agents land on their own agent
/// scope, the person on the global default.
fn resolve_create_scope(
    caller: &WakeCaller,
    plan: &WakePlan,
) -> Result<(WakeScopeKind, String), WakeOpError> {
    let (scope_kind, scope_key) = match plan.policy_row.scope_kind {
        Some(kind) => (
            plan_scope_kind(kind),
            plan.policy_row.scope_key.clone().unwrap_or_default(),
        ),
        None => match caller {
            WakeCaller::Person { .. } => (WakeScopeKind::Global, String::new()),
            WakeCaller::Agent { agent_id } => (WakeScopeKind::Agent, agent_id.clone()),
            WakeCaller::Unauthenticated => {
                return Err(WakeOpError::unauthorized(
                    "wake.create: caller identity is required",
                ))
            }
        },
    };
    let global = scope_kind == WakeScopeKind::Global;
    if global != scope_key.is_empty() {
        return Err(WakeOpError::invalid(if global {
            "wake.create: scope_key must be empty for scope_kind 'global'".to_string()
        } else {
            format!(
                "wake.create: scope_key is required for scope_kind '{}'",
                scope_kind.as_str()
            )
        }));
    }
    authorize_scope_write(caller, scope_kind, &scope_key, OP_CREATE)?;
    Ok((scope_kind, scope_key))
}

struct PreparedWakePlanCommit {
    input: CommitWakePlanInput,
    explanation: String,
}

/// Apply the wake.create authority and shape rules without writing. Both the
/// direct wire op and sidekick's confirm leg feed this exact prepared input to
/// the store, so the prose path cannot weaken the public commit contract.
fn prepare_create(
    caller: &WakeCaller,
    plan: WakePlan,
    now: i64,
) -> Result<PreparedWakePlanCommit, WakeOpError> {
    plan.validate()
        .map_err(|error| WakeOpError::invalid(format!("wake.create: {error}")))?;
    let (scope_kind, scope_key) = resolve_create_scope(caller, &plan)?;
    let created_by = created_by_stamp(caller);

    let policy = UpsertWakePolicyInput {
        scope_kind,
        scope_key: scope_key.clone(),
        source_kind: plan_source_kind(plan.policy_row.source_kind),
        source_key: plan.policy_row.source_key.clone(),
        urgency_action: plan.policy_row.urgency_action.map(plan_urgency_action),
        min_interval_ms: plan.policy_row.min_interval_ms,
        coalesce_window_ms: plan.policy_row.coalesce_window_ms,
        debounce_ms: plan.policy_row.debounce_ms,
        debounce_cap_ms: plan.policy_row.debounce_cap_ms,
        quiet_start_local: plan.policy_row.quiet_start_local.clone(),
        quiet_end_local: plan.policy_row.quiet_end_local.clone(),
        quiet_zone: plan.policy_row.quiet_zone.clone(),
        break_through: Some(plan.policy_row.break_through),
        created_by: created_by.clone(),
        now,
    };

    let schedule = match &plan.schedule {
        Some(schedule) => {
            if let WakeCaller::Agent { .. } = caller {
                // Agent authorship stays pinned to one-shots: cron stays
                // user-authored and the mint-work grant stays a user flag.
                if !schedule.one_shot {
                    return Err(WakeOpError::invalid(
                        "wake.create: agent-authored schedules must set one_shot=true",
                    ));
                }
                if schedule.when_kind == WakePlanWhenKind::Cron {
                    return Err(WakeOpError::invalid(
                        "wake.create: cron schedules are user-authored",
                    ));
                }
                if schedule.mint_work_allowed {
                    return Err(WakeOpError::invalid(
                        "wake.create: mint_work_allowed is a user flag and cannot be agent-granted",
                    ));
                }
            }
            // A fired schedule wakes the Fonso its scope names. The person isn't
            // one, so a wider scope would never reach anybody.
            if matches!(caller, WakeCaller::Person { .. }) && scope_kind != WakeScopeKind::Agent {
                return Err(WakeOpError::invalid(
                    "wake.create: a schedule must name the Fonso it wakes; set scope_kind to \"agent\" and scope_key to its agent id",
                ));
            }
            validate_schedule_shape(
                OP_CREATE,
                plan_when_kind(schedule.when_kind),
                &schedule.when_expr,
                schedule.tz.as_deref(),
                None,
                &schedule.payload,
                now,
                schedule.one_shot,
            )?;
            let payload_json =
                prefrontal_core::rfc8785::canonical_json(&Value::Object(schedule.payload.clone()))
                    .map_err(|error| {
                        WakeOpError::invalid(format!("wake.create: canonicalize payload: {error}"))
                    })?;
            Some(CreateWakeScheduleInput {
                tz: schedule.tz.clone(),
                scope_kind,
                scope_key: scope_key.clone(),
                when_kind: plan_when_kind(schedule.when_kind),
                when_expr: schedule.when_expr.clone(),
                condition_ref: None,
                payload_kind: plan_payload_kind(schedule.payload_kind),
                payload_json,
                mint_work_allowed: schedule.mint_work_allowed,
                created_by_kind: match caller {
                    WakeCaller::Person { .. } => WakeScheduleCreator::User,
                    _ => WakeScheduleCreator::Agent,
                },
                one_shot: schedule.one_shot,
                created_by: created_by.clone(),
                now,
            })
        }
        None => None,
    };

    Ok(PreparedWakePlanCommit {
        input: CommitWakePlanInput { policy, schedule },
        explanation: plan.explanation,
    })
}

fn committed_reply(
    committed: &prefrontal_core_store::wake_policy::CommittedWakePlan,
    explanation: &str,
) -> Value {
    let mut reply = json!({
        "committed": true,
        "policyId": committed.policy.policy_id,
        "explanation": explanation,
    });
    if let Some(schedule) = &committed.schedule {
        reply["scheduleId"] = json!(schedule.schedule_id);
    }
    reply
}

/// Commit one authored plan under the caller's authority: policy row plus
/// (for schedule plans) the schedule row, in one transaction, and a carried
/// registration intent PARKED as pending — never executed here. The reply
/// echoes the plan's explanation so the caller can preview what committed.
fn create(
    store: &AlfonsoCoreStore,
    caller: &WakeCaller,
    request: CreateRequest,
) -> Result<Value, WakeOpError> {
    let prepared = prepare_create(caller, request.plan, now_ms())?;
    let committed = store
        .commit_wake_plan(&prepared.input)
        .map_err(store_error)?;
    Ok(committed_reply(&committed, &prepared.explanation))
}

// ── dispatch ────────────────────────────────────────────────────────────────

/// Route one `wake.*` op. `person` says whether the route is the person's own
/// app. `params` must already carry the transport-stamped
/// caller identity (see the dispatch loop in `main.rs`); the stamp is taken
/// out before decoding so request structs stay `deny_unknown_fields`.
pub fn dispatch(
    method: &str,
    mut params: Value,
    store: &AlfonsoCoreStore,
    person: bool,
) -> Result<Value, WakeOpError> {
    let stamp = take_caller_stamp(&mut params, person);
    let caller = classify_caller(store, &stamp);
    match method {
        OP_CREATE => create(store, &caller, decode(params, OP_CREATE)?),
        _ => Err(WakeOpError::new(
            "unknown_method",
            format!("unknown method '{method}'"),
        )),
    }
}

#[cfg(test)]
pub mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::dev_descriptor;
    use prefrontal_core_store::wake_policy::{
        WakePolicyFilter, WakePolicyRow, WakeScheduleFilter, WakeScheduleRow,
    };
    use rusqlite::Connection;

    use super::*;

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

    fn stored_schedules(store: &AlfonsoCoreStore) -> Vec<WakeScheduleRow> {
        store
            .list_wake_schedules(&WakeScheduleFilter::default())
            .unwrap()
    }

    fn stored_policies(store: &AlfonsoCoreStore) -> Vec<WakePolicyRow> {
        store
            .list_wake_policies(&WakePolicyFilter::default())
            .unwrap()
    }

    fn fresh_store() -> (AlfonsoCoreStore, std::path::PathBuf) {
        let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let scratch = prefrontal_test_support::ScratchDir::new("prefrontal-wake-ops");
        let path = scratch.path().join("wake.sqlite");
        let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("wake-ops-test-{}-{serial}", std::process::id()),
            path.to_string_lossy().to_string(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        Connection::open(&path)
            .unwrap()
            .execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
                 VALUES ('machine-local','local','local')",
                [],
            )
            .unwrap();
        (store, path)
    }

    /// Create a live registry agent whose residence session is `session`, so
    /// the caller-identity classifier can resolve it from a transport stamp.
    fn create_agent(
        store: &AlfonsoCoreStore,
        name: &str,
        session: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
    ) -> String {
        let role = if project_id.is_some() {
            AgentRole::Head
        } else if workspace_id.is_some() {
            AgentRole::WorkspaceHead
        } else {
            AgentRole::Assistant
        };
        let address_json = prefrontal_core::rfc8785::canonical_json(&json!({
            "version": 1,
            "server": "server-1",
            "session": session,
        }))
        .unwrap();
        store
            .create_agent_row(&CreateAgentRow {
                name: name.to_owned(),
                tag: "wake test agent".to_owned(),
                role,
                project_id: project_id.map(str::to_owned),
                workspace_id: workspace_id.map(str::to_owned),
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: "machine-local".to_owned(),
                    harness: ResidenceHarness::OpenCode,
                    address_json,
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id
    }

    fn seed_primary_head(store: &AlfonsoCoreStore, session: &str) {
        store
            .seed_board_boot_agent_for_tests("agent_operator", session, AgentRole::Head)
            .unwrap();
    }

    /// The person's schedule wakes the Fonso its scope names.
    fn name_the_target(plan: &mut Value) {
        plan["policy_row"]["scope_kind"] = json!("agent");
        plan["policy_row"]["scope_key"] = json!("agent_operator");
    }

    /// Only the person's own app writes outside one Fonso, and the board of a
    /// Fonso's session changes nothing about that.
    #[test]
    fn a_head_with_a_primary_board_writes_only_its_own_scope() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "ses-head");
        let plan = json!({
            "intent_prose": "reuse the release watch",
            "plan_kind": "existing_watch",
            "policy_row": {
                "source_kind": "external_event",
                "source_key": "release_watch",
                "urgency_action": "piggyback",
                "scope_kind": "global",
            },
            "explanation": "I will reuse the release watch.",
        });
        let params = caller_params("opencode", "ses-head", json!({ "plan": plan }));
        let refused = dispatch(OP_CREATE, params.clone(), &store, false).unwrap_err();
        assert_eq!(refused.code, "unauthorized");
        assert_eq!(
            dispatch(OP_CREATE, params, &store, true).unwrap()["committed"],
            true
        );

        let schedule: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        let params = caller_params("app", "install", json!({ "plan": schedule }));
        let nobody = dispatch(OP_CREATE, params, &store, true).unwrap_err();
        assert_eq!(nobody.code, "invalid_request");
        assert!(stored_schedules(&store).is_empty());
    }

    fn seed_project_hiree(store: &AlfonsoCoreStore) {
        let agent = create_agent(
            store,
            "Project Writer",
            "session-agent",
            Some("project-1"),
            None,
        );
        store
            .with_board_write_for_test(|conn| {
                conn.execute("UPDATE agent SET role='hiree' WHERE agent_id=?1", [agent])
            })
            .unwrap();
    }

    fn caller_params(harness: &str, session: &str, body: Value) -> Value {
        let mut object = body.as_object().unwrap().clone();
        object.insert("callerHarness".to_owned(), json!(harness));
        object.insert("callerSession".to_owned(), json!(session));
        Value::Object(object)
    }

    // ── wake.create ──────────────────────────────────────────────────────────────

    /// The mocked lane reply: what the wake-author lane hands back for a
    /// one-shot reminder ask. Kept as wire JSON so the test walks the same
    /// bytes a real reply would.
    pub fn lane_reply_schedule_plan() -> String {
        json!({
            "intent_prose": "remind me to check the build at nine tomorrow",
            "plan_kind": "schedule",
            "policy_row": { "source_kind": "schedule", "urgency_action": "wake" },
            "schedule": {
                "when_kind": "instant",
                "when_expr": "2026-08-16T09:00:00Z",
                "payload_kind": "wake_prompt",
                "payload": { "prompt": "check the build" },
                "one_shot": true,
            },
            "explanation": "I will wake you tomorrow at nine to check the build.",
        })
        .to_string()
    }

    #[test]
    fn create_refuses_unarmable_schedules_without_committing_policy_or_schedule() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "ses-target");
        let original_policies = stored_policies(&store);
        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["schedule"]["when_kind"] = json!("cron");
        plan["schedule"]["when_expr"] = json!("0 9 * * *");
        plan["schedule"]["tz"] = json!("Europe/Madrid");
        plan["schedule"]["one_shot"] = json!(false);
        name_the_target(&mut plan);
        let mut impossible = plan.clone();
        impossible["schedule"]["when_expr"] = json!("0 0 31 2 *");
        let mut malformed = plan.clone();
        malformed["schedule"]["when_expr"] = json!("not a cron");
        let mut unknown_zone = plan.clone();
        unknown_zone["schedule"]["tz"] = json!("Mars/Olympus");
        let mut conditional = plan.clone();
        conditional["schedule"]["condition_ref"] = json!("cond_disk_low");
        let mut conditional_instant: Value =
            serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        name_the_target(&mut conditional_instant);
        conditional_instant["schedule"]["condition_ref"] = json!("cond_disk_low");
        for (refused_plan, reason) in [
            (impossible, "cannot be armed"),
            (malformed, "cannot be armed"),
            (unknown_zone, "Mars/Olympus"),
            (conditional, "unknown field `condition_ref`"),
            (conditional_instant, "unknown field `condition_ref`"),
        ] {
            let error = dispatch(
                OP_CREATE,
                caller_params("opencode", "operator", json!({"plan": refused_plan})),
                &store,
                true,
            )
            .expect_err("unarmable schedule must be refused before committing any rows");
            assert_eq!(error.code, "invalid_request");
            assert!(error.message.starts_with("wake.create"));
            assert!(error.message.contains(reason), "{}", error.message);
            // In particular, no impossible cron reaches the driver's repeated
            // recovery scan, and the paired policy is not left behind either.
            assert!(stored_schedules(&store).is_empty());
            assert_eq!(stored_policies(&store), original_policies);
        }
        let reply = dispatch(
            OP_CREATE,
            caller_params("opencode", "operator", json!({"plan": plan})),
            &store,
            true,
        )
        .expect("valid user-authored cron still commits");
        assert_eq!(reply["committed"], true);
        let schedules = stored_schedules(&store);
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].tz.as_deref(), Some("Europe/Madrid"));
        let policies = stored_policies(&store);
        assert!(policies
            .iter()
            .any(|row| reply["policyId"] == row.policy_id));
    }

    #[test]
    fn create_refuses_unfireable_schedule_without_committing() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "ses-target");
        let policies = stored_policies(&store);
        for (kind, expr, payload) in [
            ("instant", "2027-02-29T09:00:00Z", json!({"prompt":"check"})),
            ("instant", "2027-04-31T09:00:00Z", json!({"prompt":"check"})),
            ("instant", "1969-12-31T23:59:59Z", json!({"prompt":"check"})),
            (
                "interval",
                "18446744073709551615",
                json!({"prompt":"check"}),
            ),
            ("interval", "9223372036854775807", json!({"prompt":"check"})),
            ("instant", "2027-03-01T09:00:00Z", json!({})),
            ("instant", "2027-03-01T09:00:00Z", json!({"prompt":"  "})),
            ("instant", "2027-03-01T09:00:00Z", json!({"prompt":1})),
        ] {
            let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
            plan["schedule"]["when_kind"] = json!(kind);
            plan["schedule"]["when_expr"] = json!(expr);
            plan["schedule"]["payload"] = payload;
            name_the_target(&mut plan);
            let error = dispatch(
                OP_CREATE,
                caller_params("opencode", "operator", json!({"plan":plan})),
                &store,
                true,
            )
            .unwrap_err();
            assert_eq!(error.code, "invalid_request");
            assert_eq!(stored_policies(&store), policies);
            assert!(store
                .list_wake_schedules(&WakeScheduleFilter::default())
                .unwrap()
                .is_empty());
        }
    }

    /// The recurring interval floor refuses 59,999 ms with the unit-naming
    /// text (and no "can never fire" prefix, since it could fire, just too
    /// often), accepts exactly one minute, and leaves one-shot intervals
    /// alone.
    #[test]
    fn create_enforces_the_recurring_interval_floor() {
        let (store, _path) = fresh_store();
        seed_primary_head(&store, "ses-target");
        let create = |expr: &str, one_shot: bool| {
            let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
            plan["schedule"]["when_kind"] = json!("interval");
            plan["schedule"]["when_expr"] = json!(expr);
            plan["schedule"]["one_shot"] = json!(one_shot);
            name_the_target(&mut plan);
            dispatch(
                OP_CREATE,
                caller_params("opencode", "operator", json!({ "plan": plan })),
                &store,
                true,
            )
        };
        let error =
            create("59999", false).expect_err("a recurring 59,999 ms interval must be refused");
        assert_eq!(
            error.message,
            "wake.create: the interval is in milliseconds and must be at least 60000 (one minute)",
            "unexpected refusal text: {error:?}"
        );
        create("60000", false).expect("a recurring 60,000 ms interval is accepted");
        create("60", true).expect("a one-shot 60 ms interval stays valid");
    }

    /// PLAN ROUND-TRIP: prose -> mocked lane reply -> wake.create commits a
    /// policy row and a schedule row, scope-stamped by the caller's authority,
    /// and the reply echoes the plan's explanation.
    #[test]
    fn plan_round_trip_commits_w1_shaped_rows() {
        let (store, _path) = fresh_store();
        let agent_id = create_agent(&store, "Author", "session-author", None, None);

        let plan: WakePlan = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();

        let reply = dispatch(
            OP_CREATE,
            caller_params(
                "opencode",
                "session-author",
                json!({ "plan": serde_json::to_value(&plan).unwrap() }),
            ),
            &store,
            false,
        )
        .expect("plan commits");
        assert_eq!(reply["committed"], json!(true));
        assert_eq!(
            reply["explanation"],
            json!("I will wake you tomorrow at nine to check the build.")
        );
        let policy_id = reply["policyId"].as_str().expect("policyId").to_owned();
        let schedule_id = reply["scheduleId"].as_str().expect("scheduleId").to_owned();
        assert!(reply.get("pendingRegistration").is_none());

        // The committed rows carry the requested shapes at the caller's scope.
        let policies = stored_policies(&store)
            .into_iter()
            .filter(|row| row.scope_kind == WakeScopeKind::Agent && row.scope_key == agent_id)
            .collect::<Vec<_>>();
        assert_eq!(policies.len(), 1);
        assert_eq!(policies[0].policy_id, policy_id);
        assert_eq!(policies[0].source_kind, WakeSourceKind::Schedule);
        assert_eq!(policies[0].urgency_action, Some(UrgencyAction::Wake));
        assert_eq!(policies[0].created_by, format!("agent:{agent_id}"));

        let schedules = stored_schedules(&store);
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].schedule_id, schedule_id);
        assert_eq!(schedules[0].when_kind, WakeWhenKind::Instant);
        assert_eq!(schedules[0].when_expr, "2026-08-16T09:00:00Z");
        assert!(schedules[0].one_shot);
        assert_eq!(schedules[0].created_by_kind, WakeScheduleCreator::Agent);
        assert_eq!(schedules[0].payload_kind, WakePayloadKind::WakePrompt);
        assert_eq!(
            serde_json::from_str::<Value>(&schedules[0].payload_json).unwrap(),
            json!({ "prompt": "check the build" })
        );
    }

    /// AUTHORITY: an agent authoring a plan at project scope is
    /// refused, even for its own project — authority is the scope kind, not
    /// familiarity with the key.
    #[test]
    fn agent_authored_plan_declaring_project_scope_is_refused() {
        let (store, _path) = fresh_store();
        seed_project_hiree(&store);
        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["policy_row"]["scope_kind"] = json!("project");
        plan["policy_row"]["scope_key"] = json!("project-1");

        let error = dispatch(
            OP_CREATE,
            caller_params("opencode", "session-agent", json!({ "plan": plan })),
            &store,
            false,
        )
        .expect_err("agent cannot author a project-scope plan");
        assert_eq!(error.code, "unauthorized");

        // No caller identity at all fails closed too.
        let plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        let error = dispatch(OP_CREATE, json!({ "plan": plan }), &store, false)
            .expect_err("unauthenticated plan commit refused");
        assert_eq!(error.code, "unauthorized");
    }

    #[test]
    fn condition_script_plans_are_refused_without_writes() {
        let (store, _path) = fresh_store();
        create_agent(
            &store,
            "Probe Author",
            "session-probe",
            Some("project-1"),
            None,
        );
        let original_policies = stored_policies(&store);
        for target in ["plexus", "condition_runner"] {
            let plan = json!({
                "intent_prose": "watch releases",
                "plan_kind": "condition_script",
                "policy_row": { "source_kind": "condition", "source_key": "release_watch" },
                "script": {
                    "source": "return true;",
                    "return_schema": { "kind": "bool" },
                    "cursor_semantics": "once",
                },
                "registration": {
                    "target": target,
                    "name": "release_watch",
                    "connection_id": "github",
                    "actions": ["releases.list"],
                    "cadence_s": 60,
                },
                "explanation": "I will watch releases.",
            });
            let error = dispatch(
                OP_CREATE,
                caller_params("opencode", "session-probe", json!({ "plan": plan })),
                &store,
                false,
            )
            .expect_err("probe plans cannot commit");
            assert_eq!(error.code, "invalid_request");
            assert!(
                error.message.contains("unknown variant `condition_script`"),
                "{}",
                error.message
            );
            assert_eq!(stored_policies(&store), original_policies);
            assert!(store
                .list_wake_schedules(&WakeScheduleFilter::default())
                .unwrap()
                .is_empty());
        }
    }

    #[test]
    fn existing_watch_plan_parses_and_commits_only_its_policy() {
        let (store, _path) = fresh_store();
        let agent_id = create_agent(&store, "Watch Author", "session-watch", None, None);
        let plan = json!({
            "intent_prose": "reuse the release watch",
            "plan_kind": "existing_watch",
            "policy_row": {
                "source_kind": "external_event",
                "source_key": "release_watch",
                "urgency_action": "piggyback",
            },
            "explanation": "I will reuse the release watch.",
        });
        let plan = serde_json::from_value::<WakePlan>(plan).unwrap();
        let params = caller_params("opencode", "session-watch", json!({"plan": plan}));
        let reply = dispatch(OP_CREATE, params.clone(), &store, false).expect("watch plan commits");
        assert_eq!(reply["committed"], true);
        assert_eq!(reply["explanation"], "I will reuse the release watch.");
        assert!(reply.get("scheduleId").is_none());
        assert!(reply.get("pendingRegistration").is_none());
        let repeated = dispatch(OP_CREATE, params, &store, false).expect("watch policy upserts");
        assert_eq!(reply["policyId"], repeated["policyId"]);
        let policies = store
            .list_wake_policies(&WakePolicyFilter {
                scope_kind: Some(WakeScopeKind::Agent),
                scope_key: Some(agent_id.clone()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(policies.len(), 1);
        let policy = &policies[0];
        assert_eq!(policy.policy_id, reply["policyId"].as_str().unwrap());
        assert_eq!(policy.scope_key, agent_id);
        assert_eq!(policy.source_kind, WakeSourceKind::ExternalEvent);
        assert_eq!(policy.source_key, "release_watch");
        assert_eq!(policy.urgency_action, Some(UrgencyAction::Piggyback));
        assert!(store
            .list_wake_schedules(&WakeScheduleFilter::default())
            .unwrap()
            .is_empty());
    }

    /// The schedule rules for agents: one-shot only, no cron, no agent-granted mint_work.
    #[test]
    fn agent_plan_schedule_rules_match() {
        let (store, _path) = fresh_store();
        let _agent_id = create_agent(&store, "Scheduler", "session-scheduler", None, None);

        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["schedule"]["one_shot"] = json!(false);
        let error = dispatch(
            OP_CREATE,
            caller_params("opencode", "session-scheduler", json!({ "plan": plan })),
            &store,
            false,
        )
        .expect_err("agent schedule must be one-shot");
        assert_eq!(error.code, "invalid_request");

        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["schedule"]["when_kind"] = json!("cron");
        plan["schedule"]["when_expr"] = json!("0 9 * * *");
        let error = dispatch(
            OP_CREATE,
            caller_params("opencode", "session-scheduler", json!({ "plan": plan })),
            &store,
            false,
        )
        .expect_err("agent cron refused");
        assert_eq!(error.code, "invalid_request");

        let mut plan: Value = serde_json::from_str(&lane_reply_schedule_plan()).unwrap();
        plan["schedule"]["payload_kind"] = json!("mint_work");
        plan["schedule"]["mint_work_allowed"] = json!(true);
        let error = dispatch(
            OP_CREATE,
            caller_params("opencode", "session-scheduler", json!({ "plan": plan })),
            &store,
            false,
        )
        .expect_err("agent cannot grant mint_work_allowed");
        assert_eq!(error.code, "invalid_request");
    }
}
