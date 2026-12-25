//! Per-session storage policy and release (llm-runner §9.14, group `session_retention`).
//!
//! A runner that declares `session_retention` in `role.describe` accepts a
//! `retention_policy` on a session's first send, freezes it, and lets the
//! session's starter end it early with `session.release`. Core sends a policy
//! only to runners that declare the group, and then never sends the older
//! §9.1 `retention` seconds field beside it. Runners that do not declare the
//! group get exactly the send core made before this group existed.
//!
//! A session's kind selects its policy and, for workflow sessions, the live
//! setting that supplies its duration. The policy goes on the opening send, or on the adopt
//! following a Thalamus probe's host start. The runner freezes the accepted policy.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};
use serde_json::Value;

use crate::core_config::applied::RegisteredRoots;

/// The `session.send` member that carries the policy.
pub const POLICY_FIELD: &str = "retention_policy";
/// The capability group a runner declares when it accepts [`POLICY_FIELD`].
pub const GROUP: &str = cortexkit_role_llm_runner::capabilities::SESSION_RETENTION;
/// The operation that ends a session before its policy would.
pub const OP_SESSION_RELEASE: &str = cortexkit_role_llm_runner::ops::SESSION_RELEASE;

/// A send whose policy differs from the one the runner froze on the first send.
pub const RETENTION_CONFLICT: &str = "retention_conflict";
/// A send to a session whose release the runner has recorded but not finished.
pub const SESSION_RELEASED: &str = "session_released";
/// The runner cannot back up a single session, so it refuses `backup: true`.
pub const BACKUP_UNSUPPORTED: &str = "backup_unsupported";
/// A conditional `session.release` (one carrying `expect`) refused because the
/// session's head no longer matches `expect`. The refusal released nothing.
pub const REVISION_CHANGED: &str = "revision_changed";
/// A conditional `session.release` refused because a run is active or paused,
/// or a send is queued. The refusal released nothing.
pub const RUN_ACTIVE: &str = "run_active";

/// Whether `code` refuses a conditional release. Sending the same request again
/// cannot succeed: the caller has to read the head again and decide again.
pub fn conditional_release_refusal(code: &str) -> bool {
    matches!(code, REVISION_CHANGED | RUN_ACTIVE)
}

/// A chat kept until the owner releases it, whether or not it has an agent.
pub fn head_policy() -> RetentionPolicy {
    RetainedSessionKind::Head.policy(WorkflowSessionRetention::default())
}

impl super::LlmRunnerConsumer {
    /// A replaced head no longer has a live scope. Call as core using the
    /// exact head bind label, not the namespaced worker-session label.
    pub async fn call_replaced_head<T: serde::de::DeserializeOwned>(
        &self,
        session: &str,
        method: &str,
        params: Value,
    ) -> Result<T, super::LlmRunnerConsumerError> {
        let body = super::session_call_body(method, params)
            .map_err(|error| super::mapped_read_call_error(method, error))?;
        let identity = super::BindIdentity::new(self.worker_placement().harness, session);
        let call = |options| {
            self.managed_call(self.target.clone(), identity.clone(), body.clone(), options)
        };
        let result = if matches!(method, super::OP_RUN_CANCEL | OP_SESSION_RELEASE) {
            super::call_unscoped_abort(method, call).await
        } else {
            call(super::CallOptions {
                timeout: super::CALL_TIMEOUT,
                ..Default::default()
            })
            .await
        };
        let bytes = result.map_err(|error| {
            super::mapped_read_call_error(method, super::normalize_scope_call_error(error))
        })?;
        super::parse_envelope(method, &bytes)
    }
}

const DEFAULT_KEEP_DAYS: u32 = 30;
// The wire policy decoder refuses durations above ten years.
const MAX_KEEP_DAYS: u32 = 3650;

#[derive(Clone, Copy)]
pub struct WorkflowSessionRetention {
    masons: u32,
    athena: u32,
    sidekicks: u32,
}

impl Default for WorkflowSessionRetention {
    fn default() -> Self {
        Self {
            masons: DEFAULT_KEEP_DAYS,
            athena: DEFAULT_KEEP_DAYS,
            sidekicks: DEFAULT_KEEP_DAYS,
        }
    }
}

impl WorkflowSessionRetention {
    fn from_effective(effective: &Value) -> Self {
        let retention = &effective["session_retention"];
        let days = |workflow: &str| {
            // JSON Schema also accepts numbers like 0.0 as integers.
            retention[workflow]
                .as_f64()
                .filter(|value| {
                    value.fract() == 0.0 && (0.0..=f64::from(MAX_KEEP_DAYS)).contains(value)
                })
                .map(|value| value as u32)
                .unwrap_or(DEFAULT_KEEP_DAYS)
        };
        Self {
            masons: days("masons"),
            athena: days("athena"),
            sidekicks: days("sidekicks"),
        }
    }

    pub(super) fn for_root(root: &Path) -> Self {
        crate::core_config::applied::process_effective(Some(root))
            .map(|effective| Self::from_effective(&effective))
            .unwrap_or_default()
    }
}

/// The kinds of runner session core starts, as far as retention is concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetainedSessionKind {
    /// A worker running one execution of a work item (session id = task id).
    Worker,
    /// An Athena consult seat or a V1 spec panel seat.
    ConsultSeat,
    /// A sidekick lead or reader session.
    Sidekick,
    /// A gather-evidence session.
    Gather,
    /// A one-shot utility call.
    Oneshot,
    /// A scenario probe on a session newly reserved by core.
    Probe,
    /// A head session. Core has no path today that starts or adopts a head
    /// on a runner, so no session name maps here; the policy is kept so a
    /// future head driver sends the agreed one.
    #[cfg_attr(not(test), allow(dead_code))]
    Head,
}

impl RetainedSessionKind {
    /// The kind of a session core named, or `None` for a name core does not
    /// recognise (such a session gets no policy).
    pub fn of_session(session: &str) -> Option<Self> {
        let session = super::unwrap_broca_session(session);
        if session.starts_with("bg_") {
            Some(Self::Worker)
        } else if session.starts_with("consult-") {
            Some(Self::ConsultSeat)
        } else if session.starts_with("sidekick-") {
            Some(Self::Sidekick)
        } else if session.starts_with("gather-") {
            Some(Self::Gather)
        } else if session.starts_with("oneshot-") {
            Some(Self::Oneshot)
        } else {
            None
        }
    }

    pub(super) fn configurable(self) -> bool {
        matches!(
            self,
            Self::Worker | Self::ConsultSeat | Self::Gather | Self::Sidekick
        )
    }

    /// The policy core asks for. `archive_after_days` is a required member of
    /// the policy; core sends 0 ("never archive"), which is valid with every
    /// `keep` value and leaves storage tiering to the runner.
    fn policy(self, settings: WorkflowSessionRetention) -> RetentionPolicy {
        let keep_days = |days| {
            if days == 0 {
                Keep::none()
            } else {
                Keep::days(days)
            }
        };
        let keep = match self {
            Self::Worker => keep_days(settings.masons),
            Self::ConsultSeat | Self::Gather => keep_days(settings.athena),
            Self::Sidekick => keep_days(settings.sidekicks),
            Self::Probe => Keep::days(7),
            // One-shot calls have no store row or ending event to hang a
            // durable release on. With keep "none" the runner itself deletes
            // the session `max_unreleased_hold_ms` after its run ends, so
            // nothing outlives that hold even though core never releases it.
            Self::Oneshot => Keep::none(),
            Self::Head => Keep::forever(),
        };
        RetentionPolicy::new(keep, 0, self == Self::Head, false)
    }

    /// Whether core may end a session of this kind early with
    /// `session.release`. Only sessions whose [`Self::policy`] keeps nothing
    /// qualify: a released session's transcript can no longer be read, and
    /// sessions kept for days or forever are kept precisely so people can
    /// read them after they end. One-shot calls qualify too, but core has no
    /// ending event to record their release on, so it never does.
    pub fn may_release(self, settings: WorkflowSessionRetention) -> bool {
        self.policy(settings).keep == Keep::none()
    }
}

/// Whether core may release `session` (see [`RetainedSessionKind::may_release`]).
/// A session core did not name gets no policy, so it is never released.
pub fn may_release(root: &Path, session: &str) -> bool {
    RetainedSessionKind::of_session(session)
        .is_some_and(|kind| kind.may_release(WorkflowSessionRetention::for_root(root)))
}

pub fn opening_policy(root: &Path, session: &str) -> Option<RetentionPolicy> {
    let kind = RetainedSessionKind::of_session(session)?;
    Some(kind.policy(WorkflowSessionRetention::for_root(root)))
}

/// How many days the chat of a worker started in `root` is kept after its last
/// activity, by the policy its opening send asks for. `None` keeps for good, and
/// is also the answer while the settings of the project aren't known: what is
/// deleted with the chat can't be brought back once they arrive.
pub async fn worker_keep_days(root: &Path, registered: &mut RegisteredRoots) -> Option<u32> {
    let effective = crate::core_config::applied::process_delivered(root, registered).await?;
    let settings = WorkflowSessionRetention::from_effective(&effective);
    match RetainedSessionKind::Worker.policy(settings).keep {
        Keep::None => Some(0),
        Keep::Days { days } => Some(days),
        _ => None,
    }
}

/// Whether `description` (a `role.describe` reply) declares `session_retention`
/// on `llm-runner/v1`.
pub fn declared(description: &Value) -> bool {
    let runner_v1 = description["majors"].as_array().is_some_and(|majors| {
        majors
            .iter()
            .any(|major| major["version"].as_str() == Some("llm-runner/v1"))
    });
    runner_v1
        && description["capabilities"]
            .as_array()
            .is_some_and(|groups| groups.iter().any(|group| group.as_str() == Some(GROUP)))
}

pub fn release_expect_declared(description: &Value) -> bool {
    declared(description) && description[GROUP]["release_expect"].as_bool() == Some(true)
}

impl super::LlmRunnerConsumer {
    /// [`Self::release_session`] carrying the reviewed revision
    /// (llm-runner §9.14 `expect`, declared as `release_expect`). The runner
    /// releases only when the chat's head still equals `expect` and no work is
    /// active, paused or queued; otherwise it refuses `revision_changed` or
    /// `run_active` and keeps the chat.
    pub async fn release_session_expecting(
        &self,
        project_root: &Path,
        session: &str,
        expect: Value,
    ) -> Result<
        cortexkit_role_llm_runner::session_retention::ReleaseState,
        super::LlmRunnerConsumerError,
    > {
        let reply: cortexkit_role_llm_runner::session_retention::ReleaseReply = self
            .call_typed(
                project_root,
                session,
                OP_SESSION_RELEASE,
                serde_json::json!({ "expect": expect }),
            )
            .await?;
        let identity = self.route_identity(project_root, session).await;
        self.forget_cached_session(project_root, &identity).await;
        Ok(reply.state)
    }
}

/// A legacy runner defaults to keeping a session forever if its opening send
/// leaves out `retention`. When the runner advertises seconds but not the
/// modern per-session policy, preserve the legacy worker retention window,
/// capped at the runner's maximum.
pub(super) fn apply_legacy_worker_retention(
    session: &str,
    params: &mut Value,
    description: Option<&Value>,
) {
    let Some(description) = description.filter(|description| !declared(description)) else {
        return;
    };
    if RetainedSessionKind::of_session(session) != Some(RetainedSessionKind::Worker) {
        return;
    }
    if let Some(max) = super::send_delivery::legacy_retention_max_seconds(description) {
        let seconds = u64::from(DEFAULT_KEEP_DAYS) * 24 * 60 * 60;
        params["retention"] = Value::from(seconds.min(max));
    }
}

/// The most days the runner keeps a session, when its limits say.
fn max_days(description: &Value) -> Option<u32> {
    description[GROUP]["max_days"]
        .as_u64()
        .and_then(|days| u32::try_from(days).ok())
        .filter(|days| *days > 0)
}

/// The default policy fitted to the runner's `max_days`.
pub fn policy_for(session: &str, description: &Value) -> Option<RetentionPolicy> {
    Some(fit_policy(
        RetainedSessionKind::of_session(session)?,
        description,
        WorkflowSessionRetention::default(),
    ))
}

fn fit_policy(
    kind: RetainedSessionKind,
    description: &Value,
    settings: WorkflowSessionRetention,
) -> RetentionPolicy {
    let mut policy = kind.policy(settings);
    if let (Keep::Days { days }, Some(max)) = (&policy.keep, max_days(description)) {
        if *days > max {
            policy.keep = Keep::days(max);
        }
    }
    policy
}

/// Fit a `session.send` request to the runner's `session_retention` group.
///
/// Returns `false`, leaving the request untouched apart from dropping any
/// stray policy, when the runner does not declare the group: the caller then
/// applies the old §9.1 `retention` field exactly as before. Returns `true`
/// when the group is declared: the old field is removed (a runner refuses a
/// send carrying both), and the policy is attached only when `opens_session`
/// says this is the session's first send.
pub(super) fn apply(
    session: &str,
    params: &mut Value,
    description: Option<&Value>,
    opens_session: bool,
    settings: WorkflowSessionRetention,
) -> bool {
    apply_kind(
        params,
        description,
        opens_session
            .then(|| RetainedSessionKind::of_session(session))
            .flatten(),
        settings,
    )
}

/// Use the same writer for a freshly reserved probe, whose kind is not encoded
/// in its session id.
pub fn apply_probe(params: &mut Value, description: &Value) {
    apply_kind(
        params,
        Some(description),
        Some(RetainedSessionKind::Probe),
        WorkflowSessionRetention::default(),
    );
}

fn apply_kind(
    params: &mut Value,
    description: Option<&Value>,
    kind: Option<RetainedSessionKind>,
    settings: WorkflowSessionRetention,
) -> bool {
    let Some(object) = params.as_object_mut() else {
        return false;
    };
    object.remove(POLICY_FIELD);
    let Some(description) = description.filter(|description| declared(description)) else {
        return false;
    };
    object.remove("retention");
    if let Some(kind) = kind {
        object.insert(
            POLICY_FIELD.to_string(),
            serde_json::to_value(fit_policy(kind, description, settings))
                .expect("retention policy serializes"),
        );
    }
    true
}

/// The same request with only `retention_policy.backup` turned off, when the
/// request asked for backup. A runner that cannot back up one session refuses
/// `backup: true` with `backup_unsupported`; core then repeats that first send
/// once with this request and nothing else changed.
pub fn without_backup(params: &Value) -> Option<Value> {
    if params[POLICY_FIELD]["backup"].as_bool() != Some(true) {
        return None;
    }
    let mut retry = params.clone();
    retry[POLICY_FIELD]["backup"] = Value::Bool(false);
    Some(retry)
}

/// Send a session's first send, and when the runner refuses its `backup: true`
/// with `backup_unsupported`, send it once more with only `backup` turned off.
/// Nothing else is ever retried here. Returns the request that went out last,
/// so the caller can keep repeating exactly that request on later retries of
/// the same send id.
pub async fn send_with_backup_fallback<F, Fut>(
    runner: &str,
    session: &str,
    params: Value,
    mut call: F,
) -> (Value, Result<Vec<u8>, subc_client_rs::CallError>)
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, subc_client_rs::CallError>>,
{
    let result = call(params.clone()).await;
    let refused_backup = matches!(
        &result,
        Err(subc_client_rs::CallError::Module(body)) if body.code == BACKUP_UNSUPPORTED
    );
    if !refused_backup {
        return (params, result);
    }
    let Some(retry) = without_backup(&params) else {
        return (params, result);
    };
    let reason = match &result {
        Err(subc_client_rs::CallError::Module(body)) => body
            .detail
            .as_ref()
            .and_then(|detail| detail.get("reason"))
            .and_then(Value::as_str)
            .unwrap_or("<no reason given>")
            .to_owned(),
        _ => unreachable!("checked above"),
    };
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] WARN: runner {runner} cannot back up session {session} ({reason}); resending its first send with backup off"
    );
    let result = call(retry.clone()).await;
    (retry, result)
}

/// Log a refusal that means core itself did something wrong, once per
/// session and code. `retention_conflict` means core sent a session two
/// different policies; `session_released` means core sent to a session after
/// releasing it. Neither is retried with a different request.
pub fn log_core_defect(session: &str, code: &str, detail: Option<&Value>) -> bool {
    if code != RETENTION_CONFLICT && code != SESSION_RELEASED {
        return false;
    }
    static LOGGED: OnceLock<Mutex<BTreeSet<(String, String)>>> = OnceLock::new();
    let first = prefrontal_core::held_memory::once("runner.retention_log", &LOGGED)
        .lock()
        .map(|mut logged| logged.insert((session.to_owned(), code.to_owned())))
        .unwrap_or(true);
    if first {
        let frozen = detail
            .and_then(|detail| detail.get("frozen"))
            .map(Value::to_string)
            .unwrap_or_else(|| "<absent>".into());
        if code == RETENTION_CONFLICT {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] ERROR: core defect: runner refused session {session} with retention_conflict; core must send one policy per session (frozen={frozen})"
            );
        } else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] ERROR: core defect: runner refused a send to session {session} with session_released; core released a session it still uses"
            );
        }
    }
    first
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm_runner_consumer::LlmRunnerConsumer;
    use serde_json::json;
    use subc_client_rs::CallError;

    #[test]
    fn send_promote_retention_policy_and_projection_are_unchanged() {
        crate::llm_runner_consumer::send_promote_describe_tests::unchanged(|description| {
            assert!(!declared(description));
            let mut projected = Vec::new();
            for session in [
                "bg_worker",
                "sidekick-lead",
                "oneshot-utility",
                "consult-seat",
                "gather-run",
                "head",
            ] {
                for opens in [false, true] {
                    let mut params =
                        json!({"retention": 99, "retention_policy": {"keep":"forever"}});
                    assert!(!apply(
                        session,
                        &mut params,
                        Some(description),
                        opens,
                        WorkflowSessionRetention::default()
                    ));
                    assert_eq!(params, json!({"retention":99}));
                    projected.push((policy_for(session, description), params));
                }
            }
            projected
        });
    }

    /// A runner that declares the old §9.1 `retention` group and, when
    /// `session_retention` is set, the new group too.
    fn describe(session_retention: bool) -> Value {
        let mut capabilities = vec!["retention"];
        if session_retention {
            capabilities.push(GROUP);
        }
        let mut description = json!({
            "majors": [{"version": "llm-runner/v1", "ops": ["session.send"]}],
            "capabilities": capabilities,
            "retention": {"max_seconds": 2_592_000, "delete_within_ms": 3_600_000},
        });
        if session_retention {
            description[GROUP] =
                json!({"max_days": 3650, "max_unreleased_hold_ms": 60_000, "required": false});
        }
        description
    }

    fn project(session: &str, description: Value, opens_session: bool) -> Value {
        let mut params = json!({"send_id": "s1", "prompt": "hello"});
        LlmRunnerConsumer::project_send_capabilities(
            session,
            &mut params,
            Some(description),
            opens_session,
        )
        .unwrap();
        params
    }

    fn policy_json(keep: Value, backup: bool) -> Value {
        json!({"keep": keep, "archive_after_days": 0, "backup": backup, "request_dumps": false})
    }

    #[test]
    fn sidekick_opening_send_defaults_to_thirty_days() {
        let params = project("sidekick-6f1c", describe(true), true);
        assert_eq!(params[POLICY_FIELD]["keep"], json!({"days": 30}));
    }

    #[test]
    fn each_session_kind_gets_its_policy() {
        for (session, keep) in [
            ("bg_0000006789abcdef", json!({"days": 30})),
            ("alfonso:bg_0000006789abcdef", json!({"days": 30})),
            ("consult-cn_1-panel-r1-a1", json!({"days": 30})),
            ("gather-6f1c", json!({"days": 30})),
            ("oneshot-6f1c", json!("none")),
        ] {
            let params = project(session, describe(true), true);
            assert_eq!(params[POLICY_FIELD], policy_json(keep, false), "{session}");
            assert!(
                params.get("retention").is_none(),
                "{session} carried both fields"
            );
            // Every policy core sends is one the contract accepts.
            RetentionPolicy::from_value(&params[POLICY_FIELD]).unwrap();
        }
        let head = RetainedSessionKind::Head.policy(WorkflowSessionRetention::default());
        assert_eq!(
            serde_json::to_value(&head).unwrap(),
            policy_json(json!("forever"), true)
        );
        head.check(3650).unwrap();
    }

    #[test]
    fn only_sessions_kept_for_nothing_may_be_released() {
        let root = prefrontal_test_support::ScratchDir::new("session-retention-release-policy");
        assert!(!may_release(root.path(), "sidekick-6f1c"));
        crate::core_config::applied::fixtures::publish_process_project(
            root.path(),
            json!({"session_retention":{"sidekicks":0.0}}),
        );
        for (session, releasable) in [
            ("sidekick-6f1c", true),
            ("alfonso:sidekick-6f1c", true),
            ("gather-6f1c", false),
            ("oneshot-6f1c", true),
            ("bg_0000006789abcdef", false),
            ("alfonso:bg_0000006789abcdef", false),
            ("consult-cn_1-panel-r1-a1", false),
            ("seat", false),
        ] {
            assert_eq!(may_release(root.path(), session), releasable, "{session}");
        }
        assert!(!RetainedSessionKind::Head.may_release(WorkflowSessionRetention::default()));
    }

    #[tokio::test]
    async fn worker_keep_days_follow_the_project_and_wait_for_its_settings() {
        use crate::core_config::applied::fixtures::publish_process_project;
        let root = prefrontal_test_support::ScratchDir::new("worker-keep-days");
        for (setting, days) in [(json!({"masons": 7}), 7), (json!({"masons": 0}), 0)] {
            publish_process_project(root.path(), json!({ "session_retention": setting }));
            assert_eq!(
                worker_keep_days(root.path(), &mut Default::default()).await,
                Some(days)
            );
            let policy = opening_policy(root.path(), "bg_1").unwrap();
            let chat = match policy.keep {
                Keep::None => 0,
                Keep::Days { days } => days,
                _ => panic!("a worker's chat is not kept for good"),
            };
            assert_eq!(chat, days, "the same days as the chat");
        }
        publish_process_project(root.path(), json!({"session_retention": {"sidekicks": 1}}));
        assert_eq!(
            worker_keep_days(root.path(), &mut Default::default()).await,
            Some(30)
        );
        // The chat falls back to 30 days here. A deletion waits.
        let unknown = prefrontal_test_support::ScratchDir::new("worker-keep-days-unknown");
        assert_eq!(
            worker_keep_days(unknown.path(), &mut Default::default()).await,
            None
        );
    }

    #[test]
    fn an_unrecognised_session_gets_no_policy() {
        let params = project("seat", describe(true), true);
        assert!(params.get(POLICY_FIELD).is_none());
        assert!(params.get("retention").is_none());
    }

    #[test]
    fn no_policy_to_a_runner_without_the_group() {
        // A runner that declares only the old group gets exactly the old field,
        // on first and later sends alike, and never a policy.
        for opens_session in [true, false] {
            let sidekick = project("sidekick-6f1c", describe(false), opens_session);
            assert!(sidekick.get(POLICY_FIELD).is_none(), "{sidekick}");
            assert_eq!(
                sidekick["retention"],
                json!(super::super::send_delivery::SINGLE_USE_RETENTION_SECONDS)
            );
            let worker = project("bg_0000006789abcdef", describe(false), opens_session);
            assert!(worker.get(POLICY_FIELD).is_none(), "{worker}");
            assert!(worker.get("retention").is_none());
        }
        let bare = json!({"majors": [{"version": "llm-runner/v1"}], "capabilities": []});
        let worker = project("bg_0000006789abcdef", bare, true);
        assert!(worker.get(POLICY_FIELD).is_none(), "{worker}");
        // No description at all (discovery failed) sends no policy either.
        let mut params = json!({"send_id": "s1", "prompt": "hello"});
        LlmRunnerConsumer::project_send_capabilities(
            "bg_0000006789abcdef",
            &mut params,
            None,
            true,
        )
        .unwrap();
        assert!(params.get(POLICY_FIELD).is_none());
    }

    #[test]
    fn the_policy_goes_only_on_the_first_send() {
        let later = project("bg_0000006789abcdef", describe(true), false);
        assert!(later.get(POLICY_FIELD).is_none(), "{later}");
        assert!(later.get("retention").is_none());
        let later = project("sidekick-6f1c", describe(true), false);
        assert!(later.get(POLICY_FIELD).is_none(), "{later}");
        assert!(
            later.get("retention").is_none(),
            "a runner declaring session_retention never gets the old field"
        );
    }

    #[test]
    fn days_are_fitted_to_the_runner_limit() {
        let mut description = describe(true);
        description[GROUP]["max_days"] = json!(14);
        let params = project("bg_0000006789abcdef", description.clone(), true);
        assert_eq!(params[POLICY_FIELD]["keep"], json!({"days": 14}));
        let mut params = json!({});
        apply_probe(&mut params, &description);
        assert_eq!(params[POLICY_FIELD]["keep"], json!({"days": 7}));
    }

    fn refusal(code: &str, detail: Value) -> CallError {
        let mut body = subc_protocol::ErrorBody::new(code, "refused");
        body.detail = Some(detail);
        CallError::Module(body)
    }

    fn head_first_send() -> Value {
        json!({
            "send_id": "s1",
            "prompt": "hello",
            "model": {"provider": "p", "model": "m"},
            POLICY_FIELD: RetainedSessionKind::Head.policy(WorkflowSessionRetention::default()),
        })
    }

    #[tokio::test]
    async fn backup_unsupported_resends_the_first_send_once_with_only_backup_off() {
        let first = head_first_send();
        let sent = std::sync::Mutex::new(Vec::new());
        let (last, result) =
            send_with_backup_fallback("thalamus", "head-1", first.clone(), |params| {
                let attempt = {
                    let mut sent = sent.lock().unwrap();
                    sent.push(params);
                    sent.len()
                };
                async move {
                    if attempt == 1 {
                        Err(refusal(
                            BACKUP_UNSUPPORTED,
                            json!({"reason": "no per-session backup"}),
                        ))
                    } else {
                        Ok(b"{}".to_vec())
                    }
                }
            })
            .await;
        assert!(result.is_ok());
        let sent = sent.into_inner().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0], first);
        let mut expected = first.clone();
        expected[POLICY_FIELD]["backup"] = json!(false);
        assert_eq!(sent[1], expected, "only retention_policy.backup may change");
        assert_eq!(last, expected, "later retries repeat the accepted request");
    }

    #[tokio::test]
    async fn only_backup_unsupported_on_a_backup_request_is_retried() {
        // Another refusal is never retried.
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let (_, result) = send_with_backup_fallback("broca", "head-1", head_first_send(), |_| {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async { Err(refusal(RETENTION_CONFLICT, json!({"frozen": {}}))) }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        // A request that did not ask for backup is never retried either.
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let worker = json!({"send_id": "s1", POLICY_FIELD: RetainedSessionKind::Worker.policy(WorkflowSessionRetention::default())});
        let (_, result) = send_with_backup_fallback("broca", "bg_1", worker, |_| {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async { Err(refusal(BACKUP_UNSUPPORTED, json!({"reason": "x"}))) }
        })
        .await;
        assert!(result.is_err());
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[test]
    fn core_defects_are_logged_once_per_session() {
        let frozen = json!({"frozen": policy_json(json!({"days": 30}), false)});
        assert!(log_core_defect(
            "bg_defect_once",
            RETENTION_CONFLICT,
            Some(&frozen)
        ));
        assert!(!log_core_defect(
            "bg_defect_once",
            RETENTION_CONFLICT,
            Some(&frozen)
        ));
        assert!(log_core_defect("bg_defect_once", SESSION_RELEASED, None));
        assert!(!log_core_defect("bg_defect_once", SESSION_RELEASED, None));
        assert!(!log_core_defect("bg_defect_once", "transient", None));
    }
}
