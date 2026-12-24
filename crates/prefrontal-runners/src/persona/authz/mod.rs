use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use prefrontal_core_store::{agent_registry::ResolveSessionAgent, AlfonsoCoreStore};
use serde_json::json;

use super::wire::{codes, AuthenticatedActor, PersonaTarget, WireError};

const AUTHZ_ALLOW_WINDOW: Duration = Duration::from_secs(60);
/// A session idle this long is forgotten, so the allow-dedup map stays bounded; it logs once more if it returns.
const AUTHZ_ALLOW_SESSION_IDLE: Duration = Duration::from_secs(24 * 60 * 60);

static PERSONA_AUTHZ_LOG: OnceLock<Arc<Mutex<PersonaAuthzAggregation>>> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersonaAction {
    Material,
    Render,
    Check,
    Flush,
    Rollback,
    InspectStaged,
    ReadHistorical,
}

impl PersonaAction {
    pub fn wire_name(self) -> &'static str {
        match self {
            Self::Material => "persona.material",
            Self::Render => "persona.render",
            Self::Check => "persona.check",
            Self::Flush => "persona.flush",
            Self::Rollback => "persona.rollback",
            Self::InspectStaged => "persona.inspect_staged",
            Self::ReadHistorical => "persona.read_historical",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaSubject {
    Operator { id: String },
    AgentSelf { agent_id: String },
    HarnessRuntime { hosted_agent_id: Option<String> },
    Ambiguous,
}

impl PersonaSubject {
    pub fn class_name(&self) -> &'static str {
        match self {
            Self::Operator { .. } => "operator",
            Self::AgentSelf { .. } => "agent_self",
            Self::HarnessRuntime { .. } => "harness_runtime",
            Self::Ambiguous => "ambiguous",
        }
    }
}

/// Classify only from the route-bound session. Request fields are deliberately not
/// accepted here, so a denied foreign target is never looked up before the refusal.
pub fn classify_subject(
    actor: &AuthenticatedActor,
    store: &AlfonsoCoreStore,
) -> Result<PersonaSubject, WireError> {
    // The operator class here means the primary board session; the refusal
    // message names that gate even though classification only needs the
    // verdict and discards the text.
    if crate::agent_registry_ops::require_primary_operator_for(
        store,
        Some(&actor.session_id),
        "persona.operator",
    )
    .is_ok()
    {
        return Ok(PersonaSubject::Operator {
            id: actor.session_id.clone(),
        });
    }
    match store
        .resolve_live_agent_id_by_session_id(&actor.session_id)
        .map_err(|error| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()))?
    {
        ResolveSessionAgent::Live(agent_id) => Ok(PersonaSubject::AgentSelf { agent_id }),
        ResolveSessionAgent::Ambiguous => {
            log_session_resolution(&actor.session_id, "ambiguous", "deny");
            Ok(PersonaSubject::Ambiguous)
        }
        ResolveSessionAgent::NotFound => {
            log_session_resolution(
                &actor.session_id,
                "unregistered_harness_runtime",
                "allow_null_identity_only",
            );
            Ok(PersonaSubject::HarnessRuntime {
                hosted_agent_id: None,
            })
        }
    }
}

/// Internal capture authority is assigned by core, never parsed from a request.
#[derive(Clone, Copy)]
pub(super) enum CampaignPinAuthority<'a> {
    ExternalSession,
    InternalCapture { campaign_id: &'a str },
}

/// Catalog roles are ownerless, but external campaign access requires a known
/// caller and proven lineage. Core may capture material for its own campaign.
pub(super) fn authorize_campaign_pin(
    actor: &AuthenticatedActor,
    subject: &PersonaSubject,
    authority: CampaignPinAuthority<'_>,
    store: &AlfonsoCoreStore,
    campaign_id: &str,
) -> Result<(), WireError> {
    use prefrontal_core::manager::store::ManagerTaskStore;
    if let CampaignPinAuthority::InternalCapture {
        campaign_id: internal_campaign_id,
    } = authority
    {
        return if internal_campaign_id == campaign_id {
            Ok(())
        } else {
            Err(WireError::new(
                codes::PERSONA_ROLE_PIN_FORBIDDEN,
                "internal capture authority belongs to a different campaign",
            ))
        };
    }
    let task = store
        .get_task_by_session(&actor.session_id)
        .map_err(|error| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()))?;
    if task.is_none() && matches!(subject, PersonaSubject::HarnessRuntime { .. }) {
        return Err(WireError::new(
            codes::PERSONA_ROLE_PIN_FORBIDDEN,
            "unregistered caller without a task cannot access campaign role pins",
        ));
    }
    if store
        .campaign_role_pin_session_related(campaign_id, &actor.session_id)
        .map_err(|error| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()))?
    {
        return Ok(());
    }
    Err(WireError::new(
        codes::PERSONA_ROLE_PIN_FORBIDDEN,
        "caller is not related to the campaign unit",
    ))
}

pub fn authorize_target(
    subject: &PersonaSubject,
    action: PersonaAction,
    target: &PersonaTarget,
) -> Result<(), WireError> {
    let owns_agent = |agent_id: &str| matches!(target, PersonaTarget::Agent { agent_id: target_id, .. } if target_id == agent_id);
    // Role material (mason, spec.gather, the sidekick lanes) is catalog prose with no
    // owner: a registered head firing a spec campaign fetches it exactly like the
    // worker sessions it dispatches. Ownership is demanded only for agent material.
    let role_material =
        action == PersonaAction::Material && matches!(target, PersonaTarget::Role { .. });
    // Unregistered-agent material is rendered from a null identity (the context validator
    // refuses any agent name or id beside it), so it has no owner either. A session's
    // persona facts are projected and its material fetched in two reads; when the
    // session's registration lands between them, the projection chose this target while
    // the session already classifies as its registered agent. Serving the null-identity
    // material the turn asked for keeps that turn on one identity instead of refusing it.
    // It exposes no agent's own material: these are the same bytes every unregistered
    // session is served. Ambiguous sessions stay refused below.
    let unregistered_material = action == PersonaAction::Material
        && matches!(target, PersonaTarget::UnregisteredAgent { .. });
    let allowed = match subject {
        PersonaSubject::Operator { .. } => true,
        PersonaSubject::AgentSelf { agent_id } => {
            role_material || unregistered_material || owns_agent(agent_id)
        }
        // A harness runtime fetches material for the agent it hosts, and for ROLE
        // targets (mason, explore, librarian): role material is catalog prose with no
        // owner, and every worker session is a harness runtime with no agent of its
        // own, so an ownership demand refused every worker's material on every turn.
        PersonaSubject::HarnessRuntime { hosted_agent_id } => {
            action == PersonaAction::Material
                && (matches!(
                    target,
                    PersonaTarget::Role { .. } | PersonaTarget::UnregisteredAgent { .. }
                ) || hosted_agent_id.as_deref().map(owns_agent).unwrap_or(false))
        }
        PersonaSubject::Ambiguous => false,
    };
    if allowed {
        Ok(())
    } else {
        Err(unauthorized(subject.class_name(), action.wire_name()))
    }
}

#[derive(Default)]
struct AllowWindow {
    count: usize,
    sessions: HashSet<String>,
}
prefrontal_core::held_bytes!(AllowWindow { sessions });

struct PersonaAuthzAggregation {
    window_started: Instant,
    allow_by_verdict: BTreeMap<String, AllowWindow>,
    /// Sessions whose allow detail line was already printed, each with the time of
    /// its latest allow. A session prints that line once, not once per window;
    /// `flush_due` drops sessions idle for `AUTHZ_ALLOW_SESSION_IDLE`.
    seen_allow_sessions: HashMap<String, Instant>,
}
prefrontal_core::held_bytes!(entries(seen_allow_sessions) PersonaAuthzAggregation { allow_by_verdict, seen_allow_sessions });

impl PersonaAuthzAggregation {
    fn new(window_started: Instant) -> Self {
        Self {
            window_started,
            allow_by_verdict: BTreeMap::new(),
            seen_allow_sessions: HashMap::new(),
        }
    }

    fn observe(
        &mut self,
        now: Instant,
        session_id: &str,
        principal: &str,
        verdict: &str,
    ) -> Vec<String> {
        let mut lines = self.flush_due(now);
        if verdict.starts_with("allow") {
            let window = self
                .allow_by_verdict
                .entry(verdict.to_string())
                .or_default();
            window.count += 1;
            window.sessions.insert(session_id.to_string());
            if self
                .seen_allow_sessions
                .insert(session_id.to_string(), now)
                .is_none()
            {
                lines.push(persona_authz_detail_line(session_id, principal, verdict));
            }
        } else {
            lines.push(persona_authz_detail_line(session_id, principal, verdict));
        }
        lines
    }

    fn flush_due(&mut self, now: Instant) -> Vec<String> {
        let elapsed = now
            .checked_duration_since(self.window_started)
            .unwrap_or_default();
        if elapsed < AUTHZ_ALLOW_WINDOW {
            return Vec::new();
        }

        let completed_windows = elapsed.as_secs() / AUTHZ_ALLOW_WINDOW.as_secs();
        self.window_started +=
            Duration::from_secs(completed_windows.saturating_mul(AUTHZ_ALLOW_WINDOW.as_secs()));
        self.seen_allow_sessions.retain(|_, last_allow| {
            now.checked_duration_since(*last_allow).unwrap_or_default() <= AUTHZ_ALLOW_SESSION_IDLE
        });
        std::mem::take(&mut self.allow_by_verdict)
            .into_iter()
            .map(|(verdict, window)| {
                format!(
                    "[{PREFRONTAL_MODULE_ID}] persona.authz summary {}",
                    json!({
                        "verdict": verdict,
                        "count": window.count,
                        "distinct_sessions": window.sessions.len(),
                        "window_seconds": AUTHZ_ALLOW_WINDOW.as_secs(),
                    })
                )
            })
            .collect()
    }
}

fn persona_authz_detail_line(session_id: &str, principal: &str, verdict: &str) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] persona.authz {}",
        json!({
            "session_id": session_id,
            "resolved_principal": principal,
            "verdict": verdict,
        })
    )
}

fn persona_authz_log() -> &'static Arc<Mutex<PersonaAuthzAggregation>> {
    PERSONA_AUTHZ_LOG.get_or_init(|| {
        let aggregation = Arc::new(Mutex::new(PersonaAuthzAggregation::new(Instant::now())));
        let reported = Arc::clone(&aggregation);
        prefrontal_core::held_memory::register(move |report| {
            report.collection("persona.authz_sessions", &reported);
        });
        let timer_aggregation = Arc::clone(&aggregation);
        if let Err(error) = std::thread::Builder::new()
            .name("persona-authz-log".to_string())
            .spawn(move || loop {
                std::thread::sleep(AUTHZ_ALLOW_WINDOW);
                let lines = timer_aggregation
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .flush_due(Instant::now());
                for line in lines {
                    eprintln!("{line}");
                }
            })
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] persona.authz summary timer unavailable: {error}");
        }
        aggregation
    })
}

fn log_session_resolution(session_id: &str, principal: &str, verdict: &str) {
    let lines = persona_authz_log()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .observe(Instant::now(), session_id, principal, verdict);
    for line in lines {
        eprintln!("{line}");
    }
}

pub fn unauthorized(subject_class: &str, action: &str) -> WireError {
    WireError::new(
        codes::PERSONA_UNAUTHORIZED,
        format!("{subject_class} is not authorized for {action}"),
    )
    .with_details(json!({
        "subject_class": subject_class,
        "action": action,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ambiguous_store() -> (AlfonsoCoreStore, std::path::PathBuf) {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = prefrontal_test_support::scratch_root()
            .join(format!("persona-authz-ambiguous-{nonce}.db"));
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                &format!("persona-authz-ambiguous-{nonce}"),
                path.to_string_lossy(),
            ))
            .unwrap();
        (store, path)
    }

    fn agent(id: &str) -> PersonaTarget {
        PersonaTarget::Agent {
            role: "alfonso".to_string(),
            agent_id: id.to_string(),
        }
    }

    #[test]
    fn persona_authz_allow_window_keeps_denials_verbatim() {
        let started = Instant::now();
        let mut aggregation = PersonaAuthzAggregation::new(started);

        let first_allow = aggregation.observe(
            started,
            "session-a",
            "unregistered_harness_runtime",
            "allow_null_identity_only",
        );
        assert_eq!(first_allow.len(), 1);
        assert!(first_allow[0].contains("\"session_id\":\"session-a\""));
        assert!(aggregation
            .observe(
                started + Duration::from_secs(1),
                "session-a",
                "unregistered_harness_runtime",
                "allow_null_identity_only",
            )
            .is_empty());

        let denial = aggregation.observe(
            started + Duration::from_secs(2),
            "denied-session",
            "ambiguous",
            "deny",
        );
        assert_eq!(denial.len(), 1);
        assert!(denial[0].contains("\"session_id\":\"denied-session\""));
        assert!(denial[0].contains("\"verdict\":\"deny\""));

        let second_session = aggregation.observe(
            started + Duration::from_secs(3),
            "session-b",
            "unregistered_harness_runtime",
            "allow_null_identity_only",
        );
        assert_eq!(second_session.len(), 1);
        let rollover = aggregation.observe(
            started + AUTHZ_ALLOW_WINDOW,
            "later-denied-session",
            "ambiguous",
            "deny",
        );
        let summary = rollover
            .iter()
            .find_map(|line| {
                line.strip_prefix(prefrontal_core::module_name!(
                    "[",
                    "] persona.authz summary "
                ))
            })
            .expect("the completed allow window emits a summary");
        let summary: serde_json::Value = serde_json::from_str(summary).unwrap();
        assert_eq!(summary["verdict"], "allow_null_identity_only");
        assert_eq!(summary["count"], 3);
        assert_eq!(summary["distinct_sessions"], 2);
        assert!(rollover.iter().any(|line| {
            line.contains("\"session_id\":\"later-denied-session\"")
                && line.contains("\"verdict\":\"deny\"")
        }));
        assert!(!rollover
            .iter()
            .any(|line| line.contains("summary") && line.contains("\"verdict\":\"deny\"")));
    }

    #[test]
    fn persona_authz_allow_dedup_spans_windows_and_forgets_idle_sessions() {
        let started = Instant::now();
        let mut aggregation = PersonaAuthzAggregation::new(started);
        let allow = |aggregation: &mut PersonaAuthzAggregation, secs: u64| {
            aggregation.observe(
                started + Duration::from_secs(secs),
                "session-a",
                "unregistered_harness_runtime",
                "allow_null_identity_only",
            )
        };
        let detail_lines = |lines: &[String]| {
            lines
                .iter()
                .filter(|line| line.contains("\"session_id\":\"session-a\""))
                .count()
        };

        assert_eq!(detail_lines(&allow(&mut aggregation, 0)), 1);
        // An active session stays deduplicated across several completed windows:
        // the allow at 30s is still in the first window, and each later one rolls a
        // window (printing its summary) but prints no second detail line.
        for secs in [30, 61, 125, 200] {
            assert_eq!(
                detail_lines(&allow(&mut aggregation, secs)),
                0,
                "at {secs}s"
            );
        }
        let last_allow = started + Duration::from_secs(200);
        assert_eq!(
            aggregation.seen_allow_sessions.get("session-a"),
            Some(&last_allow)
        );

        // A flush well inside the idle limit keeps the entry.
        aggregation.flush_due(last_allow + Duration::from_secs(3600));
        assert!(aggregation.seen_allow_sessions.contains_key("session-a"));

        // A flush after 24 hours with no allow drops it.
        aggregation.flush_due(last_allow + AUTHZ_ALLOW_SESSION_IDLE + AUTHZ_ALLOW_WINDOW);
        assert!(aggregation.seen_allow_sessions.is_empty());

        // The session, back after being forgotten, prints its detail line once more.
        let back = 200 + AUTHZ_ALLOW_SESSION_IDLE.as_secs() + 2 * AUTHZ_ALLOW_WINDOW.as_secs();
        assert_eq!(detail_lines(&allow(&mut aggregation, back)), 1);
        assert_eq!(detail_lines(&allow(&mut aggregation, back + 1)), 0);
    }

    #[test]
    fn review_ambiguous_registered_session_cannot_use_null_identity() {
        let (store, path) = ambiguous_store();
        let connection = rusqlite::Connection::open(path).unwrap();
        connection
            .execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('test-machine','remote','never_paired')",
                [],
            )
            .unwrap();
        for (agent_id, harness, project_id) in [
            ("agent-one", "opencode", "project-one"),
            ("agent-two", "broca", "project-two"),
        ] {
            connection
                .execute(
                    "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES (?1,?1,'head','head',?3,'test-machine',?2,'{\"session\":\"shared-session\"}',1,'live',1,1)",
                    rusqlite::params![agent_id, harness, project_id],
                )
                .unwrap();
        }

        let ambiguous = classify_subject(
            &AuthenticatedActor {
                session_id: "shared-session".into(),
            },
            &store,
        )
        .unwrap();
        assert_eq!(ambiguous, PersonaSubject::Ambiguous);
        let unregistered = PersonaTarget::UnregisteredAgent {
            role: "alfonso".into(),
        };
        assert_eq!(
            authorize_target(&ambiguous, PersonaAction::Material, &unregistered)
                .unwrap_err()
                .code,
            codes::PERSONA_UNAUTHORIZED
        );

        let absent = classify_subject(
            &AuthenticatedActor {
                session_id: "unknown-session".into(),
            },
            &store,
        )
        .unwrap();
        assert_eq!(
            absent,
            PersonaSubject::HarnessRuntime {
                hosted_agent_id: None
            }
        );
        assert!(authorize_target(&absent, PersonaAction::Material, &unregistered).is_ok());
    }

    #[test]
    fn registered_session_may_fetch_only_null_identity_material_beside_its_own() {
        let own = PersonaSubject::AgentSelf {
            agent_id: "a1".into(),
        };
        let unregistered = PersonaTarget::UnregisteredAgent {
            role: "alfonso".into(),
        };
        assert!(authorize_target(&own, PersonaAction::Material, &unregistered).is_ok());
        for action in [
            PersonaAction::Render,
            PersonaAction::Check,
            PersonaAction::Flush,
            PersonaAction::Rollback,
            PersonaAction::InspectStaged,
            PersonaAction::ReadHistorical,
        ] {
            assert_eq!(
                authorize_target(&own, action, &unregistered)
                    .unwrap_err()
                    .code,
                codes::PERSONA_UNAUTHORIZED
            );
        }
        assert_eq!(
            authorize_target(&own, PersonaAction::Material, &agent("a2"))
                .unwrap_err()
                .code,
            codes::PERSONA_UNAUTHORIZED
        );
    }

    #[test]
    fn target_matrix_is_fail_closed() {
        let operator = PersonaSubject::Operator { id: "op".into() };
        let own = PersonaSubject::AgentSelf {
            agent_id: "a1".into(),
        };
        let harness = PersonaSubject::HarnessRuntime {
            hosted_agent_id: Some("a1".into()),
        };
        for action in [
            PersonaAction::Material,
            PersonaAction::Render,
            PersonaAction::Check,
            PersonaAction::Flush,
            PersonaAction::Rollback,
            PersonaAction::InspectStaged,
            PersonaAction::ReadHistorical,
        ] {
            assert!(authorize_target(&operator, action, &agent("a2")).is_ok());
            assert!(authorize_target(&own, action, &agent("a1")).is_ok());
            assert_eq!(
                authorize_target(&own, action, &agent("a2"))
                    .unwrap_err()
                    .code,
                codes::PERSONA_UNAUTHORIZED
            );
        }
        assert!(authorize_target(&harness, PersonaAction::Material, &agent("a1")).is_ok());
        // Role material has no owner: any harness runtime (an agent-less worker
        // session included) may fetch it; it may not render, check, or flush it.
        let role = PersonaTarget::Role {
            role: "mason".to_string(),
        };
        let agentless = PersonaSubject::HarnessRuntime {
            hosted_agent_id: None,
        };
        assert!(authorize_target(&agentless, PersonaAction::Material, &role).is_ok());
        assert_eq!(
            authorize_target(&agentless, PersonaAction::Render, &role)
                .unwrap_err()
                .code,
            codes::PERSONA_UNAUTHORIZED
        );
        assert_eq!(
            authorize_target(&agentless, PersonaAction::Material, &agent("a1"))
                .unwrap_err()
                .code,
            codes::PERSONA_UNAUTHORIZED,
            "an agent-less runtime still may not read another agent's material"
        );
        assert_eq!(
            authorize_target(&harness, PersonaAction::Material, &agent("a2"))
                .unwrap_err()
                .envelope(),
            authorize_target(&harness, PersonaAction::Material, &agent("absent"))
                .unwrap_err()
                .envelope()
        );
        assert_eq!(
            authorize_target(&harness, PersonaAction::Render, &agent("a1"))
                .unwrap_err()
                .code,
            codes::PERSONA_UNAUTHORIZED
        );
    }
}
