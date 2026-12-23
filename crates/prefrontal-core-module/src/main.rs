#![forbid(unsafe_code)]
#![recursion_limit = "256"]

//! The prefrontal-core subc module.
//!
//! Owns the Alfonso-specific domains as management surfaces backed by SQLite
//! stores (one module, one DB, per-namespace migration lineages). First surface:
//! `work-graph`. Lifecycle:
//!   1. read `--subc <connection-file>` and let `subc-client-rs` authenticate to subc;
//!   2. serve sends `HELLO { manifest }` registering a ManagementSurface exposing the
//!      `work.*` ops, awaits `HELLO_ACK`, then calls `on_hello_ack`;
//!   3. The serve loop drives settings delivery while startup opens the store and
//!      builds the manager from the first applied user view, before accepting routes.
//!
//! The module is the SOLE WRITER of its DB. It holds the cortexkit-store lease
//! for the module's lifetime, not just at startup or during individual write
//! transactions.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::{
    error::Error,
    fmt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use prefrontal_core_module::boot_breaker;
use prefrontal_core_module::startup_args::{self, StartupMode};
#[cfg(test)]
mod agent_create_reader_tests;
#[cfg(test)]
#[path = "agent_details_vectors_tests.rs"]
mod agent_details_vectors;
#[cfg(test)]
mod artifact_range_tests;
#[cfg(test)]
#[path = "artifact_reader_tests.rs"]
mod artifact_reader_tests;
mod artifact_routes;
mod manifest_capabilities;
use artifact_routes::emit_artifact_lifecycle_from_result;
use manifest_capabilities::capability_declarations;
mod ask_operator;
mod ask_route_identity;
use ask_route_identity::{stamp_plain_ask_head, stamp_supervisor_ask_actor};
mod attestation_runtime;
mod authority;
#[cfg(test)]
#[path = "runtime_tests/others/board_owner_admission.rs"]
mod board_owner_admission;
#[cfg(test)]
mod catalog_consumer_manifest_tests;
mod codemode_head_runtime;
#[cfg(test)]
mod codemode_manifest_tests;
mod core_log;
#[cfg(test)]
#[path = "desktop_operator_vectors_tests.rs"]
mod desktop_operator_vectors;
mod doctor;
mod entrypoint;
#[cfg(test)]
mod folder_browse_vectors_tests;
use ask_operator::stamp_ask_mutation_caller_identity;
mod operator_app_authority;
mod operator_disk_ops;
mod printed_manifest;
mod runner_head_admission;
mod runner_head_maintenance;
use operator_app_authority::{manager_app_read_refusal, paired_app_caller, paired_phone_caller};
#[cfg(test)]
use prefrontal_core_module::room_hub_test_support;
use runner_head_admission::route_runner_head_binding;
mod rooms_admission;
mod route_principal;
mod window_check_wire;
use route_principal::{bind_is_fed_operator, route_principal_label};
mod dispatch;
mod entorhinal_routes;
use dispatch::core_op;
use prefrontal_core_module::op_error;
#[cfg(test)]
mod chat_deliver_tests;
#[cfg(test)]
mod heap_profile_wire_tests;
mod held_worker_asks;
mod inbox_tool_call;
mod management_request;
mod module_route_ops;
use inbox_tool_call::handle_inbox_tool_call;
use module_route_ops::{breaker_method_gate, breaker_refusal, serve_confirmation_push};
mod reply_size;
use reply_size::guard_response_size;
mod request_body;
use request_body::DecodedRequest;
mod fleet_share;
#[cfg(test)]
mod fleet_share_test_support;
#[cfg(test)]
#[path = "operator_file_vectors_tests.rs"]
mod operator_file_vectors;
#[cfg(test)]
#[path = "page_bundle_vectors_tests.rs"]
mod page_bundle_vectors;
#[cfg(test)]
mod page_bundle_wire_tests;
#[cfg(test)]
#[path = "peer_thread_vectors_tests.rs"]
mod peer_thread_vectors;
#[cfg(test)]
#[path = "persona_flows_vectors_tests.rs"]
mod persona_flows_vectors;
#[cfg(test)]
#[path = "presence_delivery_vectors_tests.rs"]
mod presence_delivery_vectors;
#[cfg(test)]
#[path = "review_vectors_tests.rs"]
mod review_vectors;
mod runner_head_rooms;
mod runner_head_tool_runtime;
#[cfg(test)]
mod scope_owner_describe_agent_tests;
mod session_tool_control;
#[cfg(test)]
#[path = "work_graph_vectors_tests.rs"]
mod work_graph_vectors;
mod work_score_report_startup;
#[cfg(test)]
mod work_score_report_vectors_tests;
mod work_tool_runtime;
#[cfg(test)]
mod worker_describe_tests;
#[cfg(test)]
#[path = "workspace_document_vectors_tests.rs"]
mod workspace_document_vectors;
mod workspace_tool;
// The knowhow catalog lives in the library, so the persona substrate resolves
// attached skills using the library's established precedence rules. These
// root-level imports keep library-owned dispatch modules available through this
// binary's module tree.
use prefrontal_core_module::entorhinal_residence_delivery;
use prefrontal_core_module::{agent_registry_ops, knowhow};
mod knowhow_search_runtime;
use knowhow_search_runtime::handle_knowhow_tool_call;
mod app_operation;
mod harness_switch_app;
#[path = "import_run/app/mod.rs"]
mod import_run_app;
use import_run_app::flow_operations_declaration;
mod operation_titles;
mod operator_confirmation;
mod paired_device_operations;
mod payload_archive_worker;
mod phone_watch;
#[cfg(test)]
mod request_pool_tests;
mod stall_watchdog;

use boot_breaker::{BootAttempt, BootDecision, BreakerEvidence};
use cortexkit_store_types::{StorageBackend, StorageDescriptor};
use dispatch::{
    dispatch_room, dispatch_with_identity_and_config_with_workspace_roster, encode_room_last_route,
    manifest_operations, RouteBindingSnapshot,
};
#[cfg(test)]
use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core::{
    ask::{
        store::AskStore,
        types::{AskOption, AskRecipientKind, AskRequest, AskUrgency, RecordAskInput},
    },
    evidence::types::{EvidenceUnitDraft, EVIDENCE_KIND_NAMES},
    manager::{store::ManagerTaskStore, BROCA_SUBSTRATE_OWNER},
};
use prefrontal_core_module::gather_evidence::validation::EvidenceRuntimeError;
use prefrontal_core_module::llm_runner_consumer::oneshot::{LlmOneshotOutcome, LlmOneshotParams};
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use prefrontal_core_module::persona;
use prefrontal_core_module::projects_consumer::ProjectsRegistryConfig;
use prefrontal_core_module::projects_consumer::{
    ProjectStampError, ProjectStampOutcome, SharedProjectsConsumer, UnavailableCause,
};
use prefrontal_core_module::schedule_driver_contract::RecoveryRearmSite;
use prefrontal_core_module::shutdown::RequestLedger;
use prefrontal_core_module::worktree::sha256_hex16;
use prefrontal_core_store::agent_registry::LocalMachineAdoption;
#[cfg(test)]
use prefrontal_core_store::dev_descriptor;
use prefrontal_core_store::{AlfonsoCoreStore, AskAttachment};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{
    async_trait, config::ConfigView, BindDecision, HandlerOutcome, ModuleHandle, ModuleHandler,
    RequestCtx, ResumeRefused, ResumeScopeSync, RouteBindRequest, RouteHandle, SubcModuleError,
};
use subc_protocol::{
    manifest::{
        Bindings, BuildGitShaSource, CapabilityDeclarations, CapabilityNeed, CapabilityRequirement,
        Concurrency, GitTreeState, IdentityBinding, IdentityScope, ManagementOperation,
        ManagementOperationKind, ManifestProvenance, ModuleManifest, ProviderRole, StorageBinding,
        StorageKind, StorageScope, TrustTier,
    },
    MachineId, ModuleHelloAckBody, RouteTarget, PROTOCOL_VERSION,
};

#[cfg(test)]
const DEFAULT_MODULE_ID: &str = prefrontal_core::MODULE_ID;
const OVERSIZED_REPLY_WARN_BYTES: usize = 3_670_016;
const MAX_REPLY_BODY_BYTES: usize = 4_194_304 - 65_536;
const OP_LLM_ONESHOT: &str = "llm.oneshot";
const OP_GATHER_WAIT_STATUS: &str = "gather.wait_status";
const OP_GATHER_CANCEL: &str = "gather.cancel";
/// The tool result of an accepted sidekick `submit`.
const SUBMIT_RECORDED: &str = "Your answer was recorded. This task is done, so end your turn.";
const ASK_ATTACHMENT_TOTAL_BYTES: i64 = 262_144;
const CLASSIFICATION_RETRY_AFTER_MS: u64 = 100;

/// The shared multi-domain store, accessed by spawned data-plane handlers.
/// Single-writer: this module holds the store's one lease for its lifetime.
pub(crate) type SharedStore = Arc<AlfonsoCoreStore>;
type RouteContexts = Arc<std::sync::Mutex<RouteBindings>>;

/// Thalamus uses the native OpenCode harness on tool routes; only its attested
/// carrier under a worker scope identifies those routes as worker calls.
fn is_worker_runner_route(route: &RouteContext) -> bool {
    route.harness == BROCA_TOOL_ROUTE_HARNESS
        || (route.harness == "opencode"
            && route
                .scope
                .as_ref()
                .is_some_and(|stamp| stamp.kind == subc_protocol::scope::ScopeKind::Worker)
            && matches!(&route.carrier, Some(subc_protocol::Principal::Reserved { module_id }) if module_id == "thalamus-harness"))
}

/// Namespace retries by the attested carrier and its bound app identity. Callosum
/// attests the paired device fingerprint, so phone and desktop cannot collide.
fn user_command_caller(route: Option<&RouteContext>) -> Option<String> {
    let route = route?;
    let principal = match route.carrier.as_ref()? {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        subc_protocol::Principal::Direct => "direct".to_string(),
        _ => return None,
    };
    let session = if route.fed_operator {
        ""
    } else {
        route.session.as_str()
    };
    Some(
        serde_json::to_string(&(principal, &route.harness, session))
            .expect("caller tuple serializes"),
    )
}

#[cfg(test)]
mod user_command_route_tests;

/// The `review.*` app operations. They act with the user's authority, so
/// only the daemon-attested operator route (the user's paired phone or other
/// Alfonso app) is admitted; the route, never a param, decides that.
async fn dispatch_review_op(
    state: &Arc<CoreState>,
    method: &str,
    params: Value,
    route: Option<&RouteContext>,
) -> HandlerOutcome {
    if !operator_app_authority::operator_route(route) {
        return error_outcome(
            "operator_route_required",
            format!("{method} is served only to the user's own devices"),
        );
    }
    let store = Arc::clone(&state.store);
    let method = method.to_owned();
    let route = route.cloned();
    // A diff round reads git and a file subject the file system: both block.
    let result = tokio::task::spawn_blocking(move || {
        if method == prefrontal_core_module::reviews::OP_CREATE
            && params["subject"]["kind"] == "artifact"
        {
            return create_attachment_review(
                &params,
                &store,
                route.as_ref().expect("operator route"),
            );
        }
        prefrontal_core_module::reviews::dispatch(&method, &params, &store, now_ms() as i64)
    })
    .await;
    match result {
        Ok(Ok(value)) => result_outcome(value),
        Ok(Err(error)) => review_error_outcome(error),
        Err(error) => error_outcome("executor_error", format!("review worker failed: {error}")),
    }
}

fn create_attachment_review(
    params: &Value,
    store: &SharedStore,
    route: &RouteContext,
) -> Result<Value, prefrontal_core_module::reviews::ReviewError> {
    use prefrontal_core_module::reviews::{self, ArtifactSubject, ReviewError};
    let id = params["subject"]["artifact"].as_str().ok_or_else(|| {
        ReviewError::new(
            "invalid_subject",
            "an artifact subject needs artifact and sha256",
        )
    })?;
    let authorize = |ask: &str| {
        dispatch::authorized_review_attachment(
            store,
            ask,
            id,
            Some(route.session.as_str()),
            route
                .caller_project_from_stamp_or_unstamped_route()
                .project_id,
            operator_app_authority::operator_route(Some(route)),
        )
        .map_err(|e| ReviewError::new(e.code, e.message))
    };
    let (ask, record) = if let Some(ask) = params["subject"].get("ask") {
        let ask_id = ask.as_str().filter(|s| !s.is_empty()).ok_or_else(|| {
            ReviewError::new("invalid_subject", "subject.ask must be a non-empty ask id")
        })?;
        let record = authorize(ask_id)?;
        let ask = prefrontal_core::ask::store::AskStore::get(store.as_ref(), ask_id)
            .map_err(|e| ReviewError::new("store_error", e.to_string()))?
            .ok_or_else(|| ReviewError::new("invalid_request", "attachment not found"))?;
        (ask, record)
    } else {
        let asks = store
            .asks_for_artifact(id)
            .map_err(|e| ReviewError::new("store_error", e.to_string()))?;
        let mut readable = Vec::new();
        let mut refused = ReviewError::new("invalid_request", "attachment not found");
        for ask in asks {
            match authorize(&ask.request_id) {
                Ok(record) => readable.push((ask, record)),
                Err(error) => refused = error,
            }
        }
        if readable.len() > 1 {
            let ids = readable
                .iter()
                .map(|(ask, _)| ask.request_id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(ReviewError::new("ambiguous_attachment_ask", format!("This attachment is on several questions ({ids}); name the one the notes are about with subject.ask.")));
        }
        readable.pop().ok_or(refused)?
    };
    let projection = store
        .ask_wire_projection(&ask)
        .map_err(|e| ReviewError::new("store_error", e.to_string()))?;
    // A worker's ask names its head; a head's own ask names it as the asker.
    let named = projection["headAgentId"]
        .as_str()
        .or(projection["askerAgentID"].as_str());
    let agent = match named {
        Some(agent) => agent.to_string(),
        None => {
            prefrontal_core_module::artifacts_v2::owner_from_session(
                store,
                Some(&ask.asker_session_id),
            )
            .map_err(|e| ReviewError::new(e.code, e.message))?
            .agent_id
        }
    };
    let title = record.title.clone();
    let (revision, question) = store
        .ask_artifact_source_revision(&ask.request_id, id)
        .map_err(|e| ReviewError::new("store_error", e.to_string()))?
        .ok_or_else(|| ReviewError::new("invalid_request", "attachment not found"))?;
    reviews::create_artifact(
        params,
        store,
        now_ms() as i64,
        ArtifactSubject {
            record,
            agent,
            source: json!({"ask": ask.request_id, "revision": revision, "question": question, "title": title}),
        },
    )
}

fn review_error_outcome(error: prefrontal_core_module::reviews::ReviewError) -> HandlerOutcome {
    match error.detail {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code: error.code.to_string(),
            message: error.message,
            detail,
        },
        None => error_outcome(error.code, error.message),
    }
}

/// Replace caller aliases with the route's bound identity, or remove them if
/// there is no route. This does not grant session authority.
fn stamp_transport_caller_identity(
    object: &mut serde_json::Map<String, Value>,
    route: Option<&RouteContext>,
    fields: &[&str],
) {
    for field in fields {
        object.remove(*field);
    }
    if let Some(route) = route {
        object.insert("callerHarness".to_string(), json!(route.harness));
        object.insert("callerSession".to_string(), json!(route.session));
        if fields.contains(&"callerDirectory") {
            object.insert(
                "callerDirectory".to_string(),
                json!(route.caller_project_from_stamp_or_unstamped_route().folder),
            );
        }
    }
}

/// The harness Broca puts on every route it opens to a tool provider, worker
/// tool calls included (broca-subc `TOOL_MODULE_HARNESS`).
const BROCA_TOOL_ROUTE_HARNESS: &str =
    prefrontal_core_module::llm_runner_consumer::BROCA_TOOL_ROUTE_HARNESS;

/// Session authority comes only from a live daemon-stamped scope. Bind names
/// and request aliases are assertions, never credentials.
fn authenticate_session_action(
    state: &CoreState,
    core_module_id: &str,
    route: Option<&RouteContext>,
    params: &Value,
) -> Result<(), subc_protocol::ErrorBody> {
    authenticate_session_action_naming(state, core_module_id, route, params, &[])
}

/// A worker launch is a session action whose `parentSessionId` names the
/// session the worker belongs to, so that parent must be the verified caller.
/// A caller with no scoped route is not a registered head (nor a worker under
/// one); its refusal says so and names what to do instead.
fn authenticate_worker_launch(
    state: &CoreState,
    core_module_id: &str,
    route: Option<&RouteContext>,
    params: &Value,
) -> Result<(), subc_protocol::ErrorBody> {
    authenticate_session_action_naming(
        state,
        core_module_id,
        route,
        params,
        &["parentSessionId", "parentSessionID"],
    )
    .map_err(|error| {
        if error.code == "session_scope_required" {
            subc_protocol::ErrorBody::new(
                prefrontal_core_module::carrier_ops::HEAD_NOT_REGISTERED,
                "this session isn't a registered head, so it can't launch workers (a worker's asks reach only a registered head); run work from a registered head session",
            )
        } else {
            error
        }
    })
}

/// `session_fields` are params, beyond the usual caller fields, that must name
/// the verified calling session when present.
fn authenticate_session_action_naming(
    state: &CoreState,
    core_module_id: &str,
    route: Option<&RouteContext>,
    params: &Value,
    session_fields: &[&str],
) -> Result<(), subc_protocol::ErrorBody> {
    use prefrontal_core_module::forwarding_provider::system_text::{
        check_head_agent, check_scope, GateCodes, ScopeGate, TextRoute,
    };
    use prefrontal_core_store::session_scope::SessionScopeKind;
    use subc_protocol::ErrorBody;
    const CODES: GateCodes = GateCodes {
        scope_required: "session_scope_required",
        scope_not_owned: "session_scope_not_owned",
        scope_epoch_mismatch: "session_scope_epoch_mismatch",
        agent_required: "session_scope_agent_required",
        agent_mismatch: "session_scope_mismatch",
        carrier_not_permitted: "caller_carrier_not_permitted",
    };
    let lookup = |reference: &str| {
        state
            .store
            .session_scope_for_ref(reference)
            .map_err(|e| e.to_string())
    };
    let (row, stamp) = check_scope(&ScopeGate {
        route: TextRoute { carrier: route.and_then(|r| r.carrier.as_ref()), stamp: route.and_then(|r| r.scope.as_ref()) },
        core_module_id,
        scope: &lookup,
        rendering_carriers: &session_state_carriers,
    }, &CODES).map_err(|mut error| {
        if error.code == "session_scope_required" {
            error.message = "head/session actions require a scoped route; restart the host and open core management under this session's scope".into();
        }
        error
    })?;
    if row.kind == SessionScopeKind::Head {
        check_head_agent(&row, stamp, &CODES)?;
    } else {
        let expected =
            prefrontal_core_module::scope_owner::scope_record(&row, core_module_id).parent;
        // A head's residence is fenced by its own epoch: a bump drains head
        // routes with scope_ended. A worker route is fenced by the worker's own
        // epoch (checked above). The daemon deliberately keeps the bind-time
        // parent epoch on worker routes when a sync re-points their live parent.
        let parent_matches =
            expected
                .as_ref()
                .zip(stamp.parent.as_ref())
                .is_some_and(|(current, bound)| {
                    prefrontal_core_module::scope_owner::same_principal(
                        &current.owner,
                        &bound.owner,
                    ) && current.scope_ref == bound.scope_ref
                        && bound.scope_epoch <= current.scope_epoch
                });
        if !parent_matches {
            return Err(ErrorBody::new(
                "session_scope_mismatch",
                "worker scope must name its live owning head at the current epoch",
            ));
        }
    }
    let route = route.expect("scope gate requires a route");
    let bare =
        |s: &str| prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(s).to_string();
    let Some(bound) = row.bound_session.as_deref() else {
        return Err(ErrorBody::new(
            "session_scope_mismatch",
            "scope has no bound session",
        ));
    };
    let (harness, session) = if row.kind == SessionScopeKind::Worker {
        (row.harness.as_str(), bound)
    } else {
        bound.split_once(':').ok_or_else(|| {
            ErrorBody::new(
                "session_scope_mismatch",
                "head scope has no harness-qualified session",
            )
        })?
    };
    // Broca opens a worker's tool calls as a runner: the route's harness is
    // always "runner" there, while the session and the daemon-stamped worker
    // scope still name exactly this worker.
    let harness_matches = route.harness == harness
        || (row.kind == SessionScopeKind::Worker
            && harness == "broca"
            && route.harness == BROCA_TOOL_ROUTE_HARNESS);
    if !harness_matches || bare(&route.session) != bare(session) {
        return Err(ErrorBody::new(
            "session_scope_mismatch",
            "bind identity does not match the daemon-stamped session",
        ));
    }
    for field in ["callerSession", "callerSessionID", "askerSessionID"]
        .iter()
        .chain(session_fields)
    {
        if params
            .get(field)
            .and_then(Value::as_str)
            .is_some_and(|s| s != format!("{harness}:{session}") && bare(s) != bare(session))
        {
            return Err(ErrorBody::new(
                "session_scope_mismatch",
                format!("{field} does not match the daemon-stamped session"),
            ));
        }
    }
    if params
        .get("callerHarness")
        .and_then(Value::as_str)
        .is_some_and(|h| h != harness && !(harness_matches && h == route.harness))
    {
        return Err(ErrorBody::new(
            "session_scope_mismatch",
            "callerHarness does not match the daemon-stamped session",
        ));
    }
    Ok(())
}

/// Whether [`admit_read_request`] runs `stamp_session_state_caller` for a
/// session-state method. `board.versions_watch` skips it: that stamp's
/// `board.versions` branch needs a `sessions` array the watch does not take, so
/// the watch gates each resolved board owner under `board.state` instead.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SessionStateStamp {
    Run,
    Skip,
}

/// Flow routes admit only flow-aware ops. Basal's sink dispatcher additionally
/// checks the current approval owner and the daemon's install identity.
fn flow_scope_refusal(
    route_context: Option<&RouteContext>,
    method: &str,
) -> Option<FlowScopeRefusal> {
    let flow_scoped = route_context
        .and_then(|route| route.scope.as_ref())
        .and_then(|scope| scope.attributes.flow_id.as_deref())
        .is_some_and(|flow| !flow.is_empty());
    let scoped_sink = route_context.is_some_and(|route| {
        route.surface == RouteSurface::Management
            && route.principal.as_deref() == Some("reserved:basal")
            && prefrontal_core_module::flow_sinks::SCOPED_SINKS.contains(&method)
    });
    if !flow_scoped || scoped_sink || prefrontal_core_module::flow_scope_gate::admits(method) {
        return None;
    }
    let refusal = prefrontal_core_module::flow_scope_gate::refusal(method);
    Some(FlowScopeRefusal {
        code: prefrontal_core_module::flow_scope_gate::REFUSED,
        message: refusal["message"].as_str().unwrap_or_default().to_string(),
        detail: refusal["detail"].clone(),
    })
}

/// The refusals [`flow_scope_refusal`] answers with: the code, the sentence built
/// from the allowlist, and the detail naming the refused op and the permitted ones.
struct FlowScopeRefusal {
    code: &'static str,
    message: String,
    detail: Value,
}

/// The admission every management request runs before dispatch, by method name:
/// the trusted-app check for local app operations, session authentication for
/// session-authority methods, the scoped carrier check, the user-ask listing's
/// filter rewrite, and the session-state caller stamp. A watch that replaces a
/// read runs this under the read's method name and params, so it admits exactly
/// the callers the read admits and dispatches the same stamped params. A refusal
/// is returned as the outcome to send.
fn admit_read_request(
    state: &CoreState,
    module_id: &str,
    route_context: Option<&RouteContext>,
    envelope: &mut MethodEnvelope,
    session_state_stamp: SessionStateStamp,
) -> Result<Option<authority::WorkActor>, HandlerOutcome> {
    // Removed methods have no carrier grant. Report their absence even on a
    // scoped route, rather than asking the caller to obtain a permission.
    if matches!(
        envelope.method.as_str(),
        "provider.browser_call" | "provider.computer_call" | "provider.web_search_call"
    ) {
        return Err(error_outcome(
            "unknown_method",
            format!("unknown method '{}'", envelope.method),
        ));
    }
    operator_app_authority::admit_local_app_request(
        &envelope.method,
        &envelope.params,
        route_context,
    )?;
    if envelope.method == prefrontal_core_module::workspace_document::OP {
        return prefrontal_core_module::workspace_document::authorize(
            route_context.and_then(|route| route.carrier.as_ref()),
            route_context.is_some_and(|route| route.surface == RouteSurface::Management),
            route_context.is_some_and(operator_app_authority::operator_desktop),
        )
        .map(|()| None)
        .map_err(|error| error_outcome(error.code, error.message));
    }
    // A scope the daemon stamped for a running flow reaches only operations written
    // to act for a flow (they read the flow's identity, never an agent's); every
    // other operation refuses with a typed error rather than act on its behalf.
    if let Some(refusal) = flow_scope_refusal(route_context, &envelope.method) {
        return Err(HandlerOutcome::ErrorWithDetail {
            code: refusal.code.to_string(),
            message: refusal.message,
            detail: refusal.detail,
        });
    }
    operator_app_authority::admit_fleet_reader(&envelope.method, route_context)?;
    // Operator apps can list pending asks across sessions without a live session
    // scope. A session caller's ask filter is limited to its verified identity.
    let fed_operator = operator_app_authority::operator_route(route_context);
    if envelope.method == "attribution.read"
        && !fed_operator
        && !route_context.is_some_and(|route| {
            route.scope.is_none() && ManagerRuntime::is_attribution_tracker(route.carrier.as_ref())
        })
    {
        return Err(error_outcome(
            "not_permitted",
            "attribution.read is open only to Astrocyte on an unscoped route and to the person's own apps",
        ));
    }
    if envelope.method.starts_with("notice.") && !fed_operator {
        return Err(error_outcome(
            "operator_route_required",
            "Notice operations are for the user's apps. An agent sends a notice with its notify tool.",
        ));
    }
    if envelope.method == prefrontal_core_module::runner_head::OP_LOCATE
        && !fed_operator
        && !route_context.is_some_and(|route| {
            route.scope.is_none()
                && matches!(
                    route.carrier.as_ref(),
                    Some(subc_protocol::Principal::Reserved { .. })
                )
        })
    {
        return Err(error_outcome(
            "not_permitted",
            "runner_head.locate answers only a reserved module on an unscoped route, or the operator's app route. Call it again from such a route.",
        ));
    }
    if envelope.method == prefrontal_core_module::presence_delivery::OP && !fed_operator {
        return Err(error_outcome(
            "operator_route_required",
            "Delivery destinations are available only to your operator app.",
        ));
    }
    // A worker's asks reach only a registered head, so a worker launch needs the
    // caller's registered head route on every route, the operator's included:
    // the operator bypass below never skips it.
    let worker_launch =
        prefrontal_core_module::carrier_ops::is_worker_launch_operation(&envelope.method);
    if prefrontal_core_module::carrier_ops::is_session_authority_operation(&envelope.method)
        && (!fed_operator || worker_launch)
    {
        let authenticated = if worker_launch {
            authenticate_worker_launch(state, module_id, route_context, &envelope.params)
        } else {
            authenticate_session_action(state, module_id, route_context, &envelope.params)
        };
        if let Err(error) = authenticated {
            return Err(error_body_outcome(error));
        }
    }

    let carrier_admission = match authority::manager_task(&envelope.method, &envelope.params) {
        Some(target) => authority::require_work_owner(state, route_context, target).map(Some),
        // The daemon attests the carrier. Delegated artifact calls still check
        // the live scope at dispatch: the carrier's identity alone authorizes
        // no access to the Alfonso's artifacts.
        None if artifact_routes::admits_delegation(route_context, &envelope.method) => Ok(None),
        None => {
            check_scoped_carrier_operation(state, route_context, &envelope.method, &envelope.params)
                .map(|()| None)
        }
    };
    let work_actor = carrier_admission.map_err(error_body_outcome)?;
    if envelope.method == "athena.list_consults" {
        operator_app_authority::admit_consult_list(route_context, &mut envelope.params)?;
    }

    if matches!(
        envelope.method.as_str(),
        "ask.list_pending_for_user" | "ask.get"
    ) {
        if fed_operator {
            let mut params = envelope.params.as_object().cloned().unwrap_or_default();
            params.remove("callerIsHead");
            params.remove("callerSession");
            envelope.params = Value::Object(params);
        } else {
            let Some(route) = route_context else {
                return Err(error_outcome(
                    "session_scope_required",
                    "ask reads require a verified session",
                ));
            };
            // Scope validation rejects session claims that do not match the caller's
            // scope. Only the verified route supplies identity and head-only access.
            let session =
                prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
            let is_head = route
                .scope
                .as_ref()
                .is_some_and(|scope| matches!(scope.kind, subc_protocol::scope::ScopeKind::Head));
            let params = envelope.params.as_object().cloned().unwrap_or_default();
            envelope.params = Value::Object(params);
            envelope.params["callerSession"] = json!(session);
            envelope.params["callerIsHead"] = json!(is_head);
            envelope.params["askerSessionID"] = json!(session);
        }
    }

    if session_state_stamp == SessionStateStamp::Run
        && prefrontal_core_module::carrier_ops::is_session_state_operation(&envelope.method)
    {
        if let Err(body) = stamp_session_state_caller(
            state,
            module_id,
            route_context,
            &envelope.method,
            &mut envelope.params,
        ) {
            return Err(error_body_outcome(body));
        }
    }
    Ok(work_actor)
}

fn content_list_operator(route: Option<&RouteContext>) -> bool {
    route.is_some_and(|route| route.scope.is_none())
        && operator_app_authority::operator_route(route)
}

/// Board and room actions belong to a registered head agent, not to a worker
/// acting under that head. Their routes must carry that agent's live head scope.
fn stamp_session_state_caller(
    state: &CoreState,
    core_module_id: &str,
    route: Option<&RouteContext>,
    method: &str,
    params: &mut Value,
) -> Result<(), subc_protocol::ErrorBody> {
    if method == "board.versions" {
        return dispatch::board::stamp_board_version_reads(state, params, |entry| {
            stamp_session_state_caller(state, core_module_id, route, "board.state", entry)
        });
    }
    use prefrontal_core_module::forwarding_provider::system_text::{
        check_head_agent, check_scope, GateCodes, ScopeGate, TextRoute,
    };
    use prefrontal_core_store::session_scope::SessionScopeKind;
    use subc_protocol::ErrorBody;
    const CODES: GateCodes = GateCodes {
        scope_required: "scoped_route_required",
        scope_not_owned: "caller_scope_not_owned",
        scope_epoch_mismatch: "caller_scope_epoch_mismatch",
        agent_required: "caller_agent_required",
        agent_mismatch: "caller_agent_mismatch",
        carrier_not_permitted: "caller_carrier_not_permitted",
    };
    let mismatch = |field: &str| {
        ErrorBody::new(
            "session_scope_mismatch",
            format!("{field} does not match the route's caller"),
        )
    };
    let (operator, observer) = rooms_admission::stamp_operator_caller(method, params, route)?;
    // Board owner operations use the attested caller; app reads may name a target.
    let board_owner = dispatch::board::requires_caller_identity(method);
    if operator && !observer && !board_owner {
        if let Some(object) = params.as_object_mut() {
            object.remove("callerIsPrimary");
        }
        return Ok(());
    }
    if !operator {
        authenticate_session_action(state, core_module_id, route, params)?;
    }
    let (harness, session, directory) = if operator {
        let route = route.expect("operator route");
        (
            // An operator can name a board to read it, but an owner operation
            // must see a non-head caller even if the app names a head session.
            if board_owner {
                "ck-app".into()
            } else {
                route.harness.clone()
            },
            route.session.clone(),
            json!(route
                .caller_project_from_stamp_or_unstamped_route()
                .folder
                .unwrap_or(Path::new(""))),
        )
    } else {
        let scope = |scope_ref: &str| {
            state
                .store
                .session_scope_for_ref(scope_ref)
                .map_err(|error| error.to_string())
        };
        let gate = ScopeGate {
            route: TextRoute {
                carrier: route.and_then(|route| route.carrier.as_ref()),
                stamp: route.and_then(|route| route.scope.as_ref()),
            },
            core_module_id,
            scope: &scope,
            rendering_carriers: &session_state_carriers,
        };
        let (row, stamp) = check_scope(&gate, &CODES)?;
        if row.kind != SessionScopeKind::Head && !board_owner {
            return Err(ErrorBody::new(
                "caller_not_head",
                "session-state operations require a head scope",
            ));
        }
        let bound = row
            .bound_session
            .as_deref()
            .ok_or_else(|| mismatch("bound_session"))?;
        let (harness, session) = if row.kind == SessionScopeKind::Head {
            check_head_agent(&row, stamp, &CODES)?;
            dispatch::board::check_read_target(state, method, params, &row)?;
            let (harness, session) = bound
                .split_once(':')
                .ok_or_else(|| mismatch("bound_session"))?;
            let route = route.expect("scoped route");
            if route.harness != harness || route.session != session {
                return Err(mismatch("bind identity"));
            }
            (harness, session)
        } else {
            // authenticate_session_action verified the worker's bind and owning scope.
            (row.harness.as_str(), bound)
        };
        let route = route.expect("scoped route");
        (
            harness.to_string(),
            session.to_string(),
            json!(route.caller_project_from_stamp_or_unstamped_route().folder),
        )
    };
    let object = params
        .as_object_mut()
        .ok_or_else(|| ErrorBody::new("invalid_request", "params must be an object"))?;
    for (keys, expected) in [
        (&["harness", "callerHarness"][..], json!(harness)),
        (
            &[
                "session",
                "sessionId",
                "sessionID",
                "session_id",
                "callerSession",
                "callerSessionID",
            ][..],
            json!(session),
        ),
    ] {
        for key in keys {
            // An operator app may send its own install or target identity.
            if !operator && object.get(*key).is_some_and(|value| value != &expected) {
                return Err(mismatch(key));
            }
            object.remove(*key);
        }
    }
    // Stamp the bind's directory; it is not part of caller authority.
    object.remove("callerIsPrimary");
    object.insert("harness".into(), json!(harness));
    object.insert("session".into(), json!(session));
    object.insert("sessionId".into(), json!(session));
    object.insert("callerDirectory".into(), directory);
    Ok(())
}

/// Host plugins are Direct carriers on their head and worker session scopes.
/// They may access session state, not the separate system-text rendering surface.
fn session_state_carriers(
    row: &prefrontal_core_store::session_scope::SessionScopeRow,
) -> Vec<subc_protocol::Principal> {
    use prefrontal_core_store::session_scope::ScopeHarness;
    match row.harness {
        ScopeHarness::OpenCode | ScopeHarness::Pi => vec![subc_protocol::Principal::Direct],
        ScopeHarness::Broca => prefrontal_core_module::scope_owner::rendering_carriers(row),
        _ => Vec::new(),
    }
}

/// The modules core serves a scope's system text to, including the runner a
/// head was adopted onto (see `rendering_carriers_for_runner_head`). The
/// runner comes from core's own binding row, never from the caller. A binding
/// that can't be read adds no runner, so the check stays closed.
fn scope_rendering_carriers(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    row: &prefrontal_core_store::session_scope::SessionScopeRow,
) -> Vec<subc_protocol::Principal> {
    let runner = row
        .agent_id
        .as_deref()
        .and_then(|agent_id| store.runner_head_carrier_module(agent_id).ok().flatten());
    let mut carriers = prefrontal_core_module::scope_owner::rendering_carriers_for_runner_head(
        row,
        runner.as_deref(),
    );
    if let Ok(Some(module)) = prefrontal_core_module::scope_owner::worker_runner_module(store, row)
    {
        carriers.push(subc_protocol::Principal::Reserved {
            module_id: module.into(),
        });
    }
    carriers
}

/// Session used for actor lookup, never taken from request parameters.
fn bound_session(route: Option<&RouteContext>) -> Option<&str> {
    route.map(|route| route.session.as_str())
}

fn stamp_ask_answer_caller_identity(params: &mut Value, route: Option<&RouteContext>) {
    let Some(object) = params.as_object_mut() else {
        return;
    };
    object.remove("callerOperatorAuthenticated");
    object.remove("_coreAnswerChannel");
    if let Some(channel) = operator_app_authority::answer_channel(route) {
        object.insert("_coreAnswerChannel".into(), json!(channel));
    }
    stamp_transport_caller_identity(object, route, &["callerHarness", "callerSession"]);
    // The bind, not the answer's caller fields, establishes operator identity.
    if operator_app_authority::operator_route(route) {
        object.insert("callerOperatorAuthenticated".to_string(), json!(true));
    }
    // Keep a stable desktop attribution rather than recording a caller-chosen name.
    if route.is_some_and(operator_app_authority::operator_desktop) {
        object.insert(
            "answeredBy".to_string(),
            json!(operator_app_authority::LOCAL_DESKTOP_OPERATOR),
        );
    }
}

/// The operator's device reads the evidence attached to an ask addressed to
/// the operator. It is not an agent, so the artifact caller gate cannot admit
/// it; the daemon-attested fed-operator principal is the authority, stamped
/// here as ask.persist_answer stamps it and never taken from the caller.
fn stamp_ask_attachment_operator(params: &mut Value, route: Option<&RouteContext>) {
    let Some(object) = params.as_object_mut() else {
        return;
    };
    object.remove("callerOperatorAuthenticated");
    if operator_app_authority::operator_route(route) {
        object.insert("callerOperatorAuthenticated".to_string(), json!(true));
    }
}

fn stamp_agent_registry_caller_identity(
    method: &str,
    params: &mut Value,
    route: Option<&RouteContext>,
) {
    if method == agent_registry_ops::OP_FLIP_RESIDENCE {
        if let Some(object) = params.as_object_mut() {
            object.remove("callerHarness");
            object.remove("callerSession");
        }
        return;
    }
    if !matches!(
        method,
        agent_registry_ops::OP_SET_GITHUB_IDENTITY
            | agent_registry_ops::OP_SET_AVATAR
            | agent_registry_ops::OP_CREATE
            | agent_registry_ops::OP_RENAME
            | agent_registry_ops::OP_UPDATE_TAG
            | agent_registry_ops::OP_SET_LABELS
            | agent_registry_ops::OP_DISPOSE
            | agent_registry_ops::OP_MERGE
            | agent_registry_ops::OP_IMPORT
            | agent_registry_ops::OP_ADOPT_CUTOVER
    ) {
        return;
    }
    if let Some(object) = params.as_object_mut() {
        stamp_transport_caller_identity(object, route, &["callerHarness", "callerSession"]);
    }
}

/// Route-side identity dispatch after CoreHandler has authenticated the caller's
/// session scope. Caller aliases cannot select another session. `agent.create`
/// also requires its residence to name the calling session, unless the caller
/// is on the operator route.
async fn dispatch_agent_registry_for_route(
    manager: &Arc<ManagerRuntime>,
    _store: &AlfonsoCoreStore,
    method: &str,
    mut params: Value,
    route: Option<&RouteContext>,
) -> Result<Value, agent_registry_ops::RegistryOpError> {
    let caller = authority::registry_caller(route);
    stamp_agent_registry_caller_identity(method, &mut params, route);
    let registration_root = (method == agent_registry_ops::OP_CREATE)
        .then(|| {
            route.and_then(|route| {
                route
                    .caller_project_from_stamp_or_unstamped_route()
                    .folder
                    .and_then(Path::to_str)
            })
        })
        .flatten();
    #[cfg(any(test, feature = "fault-seams"))]
    let historical_fixture = !_store.is_agent_identity_cut();
    #[cfg(not(any(test, feature = "fault-seams")))]
    let historical_fixture = false;
    if !historical_fixture && prefrontal_core_module::agent_identity_relay::handles(method) {
        return manager
            .dispatch_agent_identity_relay_at_root(method, params, registration_root, &caller)
            .await;
    }
    if method == agent_registry_ops::OP_CREATE {
        agent_registry_ops::authorize_create_caller(&caller, &mut params)?;
    }
    let agent_id = params.get("agent_id").cloned();
    manager
        .dispatch_agent_registry_as(method, params, caller)
        .await
        .map_err(|error| agent_registry_ops::RegistryOpError {
            code: error.code,
            message: error.message,
            candidates: Vec::new(),
            detail: (error.code == "agent_not_resident").then(|| json!({"agent_id":agent_id})),
            upstream_code: None,
        })
}

#[derive(Clone)]
struct RouteContext {
    /// Negotiated at bind, never from tool arguments.
    held_reply_v1: bool,
    tool_result_v1: bool,
    call_keepalive_v1: bool,
    call_yield_v1: bool,
    /// Location metadata classified by core, from the daemon's scope on incoming binds.
    /// Read it through `caller_project_from_stamp_or_unstamped_route`.
    route_origin_path: PathBuf,
    /// The project id core classified at bind for the caller's folder (the
    /// scope stamp's folder when the scope is stamped, else the route's).
    /// Read it only through `caller_project_from_stamp_or_unstamped_route`,
    /// which prefers the stamp's own project id.
    classified_project_id: Option<String>,
    provisional: bool,
    provisional_since: Option<i64>,
    generation: Option<u64>,
    active_identity_aware: bool,
    harness: String,
    session: String,
    surface: RouteSurface,
    /// True when the daemon verified that the bind's consumer holds Callosum's
    /// supervised launch nonce. That consumer stamps the paired device's class
    /// in its harness; a harness string without this proof carries no authority.
    fed_operator: bool,
    /// True only for the daemon's `alfonso-desktop` stamp on `route.bind`.
    daemon_stamped_desktop: bool,
    /// The daemon-attested consumer principal of the bind, rendered as
    /// `reserved:<module_id>`, `direct`, or `unverified`; None when the bind
    /// presented no principal. Authority checks read this and never a request
    /// field, because the daemon proves it (launch-nonce possession for
    /// reserved modules) and the caller cannot author it.
    principal: Option<String>,
    /// The same attested principal, typed: scoped dispatch and `system_text`
    /// fetches check this carrier, never caller-authored request fields.
    carrier: Option<subc_protocol::Principal>,
    /// The daemon's stamp of the subc scope this route was admitted under
    /// (owner, ref, epoch, kind, attributes such as `agent_id`), copied from
    /// the bind unchanged. It is the daemon's word, never the opener's, and is
    /// fixed for the route's life: a change that revokes authority closes the
    /// route. `None` for an unscoped route or a daemon that predates scopes.
    /// The `system_text` gate on `tool.catalog` decides whose text a request
    /// gets from this, never from request fields.
    scope: Option<subc_protocol::scope::ScopeStamp>,
}

impl RouteContext {
    #[allow(clippy::too_many_arguments)]
    fn from_project_stamp(
        origin_path: PathBuf,
        harness: String,
        session: String,
        surface: RouteSurface,
        generation: u64,
        stamp: ProjectStampOutcome,
        stamped_at: i64,
        fed_operator: bool,
    ) -> Self {
        let (project_id, provisional) = match stamp {
            ProjectStampOutcome::Resolved { project_id, .. } => (project_id, false),
            ProjectStampOutcome::Unavailable { project_id, .. }
            | ProjectStampOutcome::Disabled { project_id }
            | ProjectStampOutcome::RegistryAbsent { project_id } => (project_id, true),
        };
        Self {
            route_origin_path: origin_path,
            classified_project_id: Some(project_id),
            provisional,
            provisional_since: provisional.then_some(stamped_at),
            generation: Some(generation),
            active_identity_aware: true,
            harness,
            session,
            surface,
            fed_operator,
            held_reply_v1: false,
            daemon_stamped_desktop: false,
            tool_result_v1: false,
            call_keepalive_v1: false,
            call_yield_v1: false,
            principal: None,
            carrier: None,
            scope: None,
        }
    }

    fn active_credential_matches(&self, requested_project_id: &str) -> bool {
        let valid_snapshot = match (self.provisional, self.provisional_since) {
            (false, None) => true,
            (true, Some(timestamp)) => timestamp >= 0,
            _ => false,
        };
        self.active_identity_aware
            && self.generation.is_some()
            && valid_snapshot
            && self
                .caller_project_from_stamp_or_unstamped_route()
                .project_id
                == Some(requested_project_id)
    }

    /// The dispatch binding snapshot for this route, built from the caller's
    /// project and folder; None when no project id is known.
    fn binding_snapshot(&self) -> Option<RouteBindingSnapshot> {
        let caller = self.caller_project_from_stamp_or_unstamped_route();
        let folder = caller.folder?;
        caller.project_id.map(|project_id| RouteBindingSnapshot {
            origin_path: folder.to_path_buf(),
            project_id: project_id.to_string(),
            provisional: self.provisional,
            provisional_since: self.provisional_since,
        })
    }

    /// The caller's project and folder. Every reader of "which project and
    /// folder is this caller in" goes through here, never the fields.
    ///
    /// The daemon's scope stamp is authoritative for live routes. Internal
    /// callers can also carry location metadata already classified by core.
    /// Incoming project-free binds without a stamped folder use `/` as the
    /// no-project sentinel and expose neither a caller folder nor a project.
    fn caller_project_from_stamp_or_unstamped_route(&self) -> CallerProject<'_> {
        match stamped_workdir(self.scope.as_ref()) {
            Some(folder) => CallerProject {
                folder: Some(folder),
                project_id: stamped_project_id(self.scope.as_ref())
                    .or(self.classified_project_id.as_deref()),
            },
            None if self.has_no_project_folder() => CallerProject {
                folder: None,
                project_id: None,
            },
            None => CallerProject {
                folder: Some(&self.route_origin_path),
                project_id: self.classified_project_id.as_deref(),
            },
        }
    }

    fn has_no_project_folder(&self) -> bool {
        stamped_workdir(self.scope.as_ref()).is_none() && self.route_origin_path.as_os_str() == "/"
    }
}

/// Where a route's caller works: see
/// `RouteContext::caller_project_from_stamp_or_unstamped_route`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CallerProject<'a> {
    folder: Option<&'a Path>,
    project_id: Option<&'a str>,
}

/// The folder the daemon stamped on the caller's scope, when it is an
/// absolute path. Core stamps only absolute folders; anything else is treated
/// as no stamp.
fn stamped_workdir(scope: Option<&subc_protocol::scope::ScopeStamp>) -> Option<&Path> {
    scope
        .and_then(|scope| scope.workdir.as_deref())
        .map(Path::new)
        .filter(|folder| folder.is_absolute())
}

/// The project id stamped on a scope that also names its folder. A project id
/// without a folder is not a stamp core writes, so it is ignored.
fn stamped_project_id(scope: Option<&subc_protocol::scope::ScopeStamp>) -> Option<&str> {
    stamped_workdir(scope)?;
    scope
        .and_then(|scope| scope.project_id.as_deref())
        .filter(|project_id| !project_id.is_empty())
}

fn oneshot_caller_project(route: &RouteContext) -> Option<&str> {
    stamped_project_id(route.scope.as_ref()).or_else(|| {
        (!route.provisional)
            .then(|| {
                route
                    .caller_project_from_stamp_or_unstamped_route()
                    .project_id
            })
            .flatten()
    })
}

/// The caller folder is supplied only by the daemon's session scope stamp.
fn bind_caller_folder_from_stamp_or_unstamped_route(req: &RouteBindRequest) -> PathBuf {
    stamped_workdir(req.scope.as_ref())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("/"))
}

/// persist_answer and prompt_campaign check the answer against the verified
/// project directory. record and update_user_ask use it when the route binding
/// has no origin: it names the caller directory and the project whose silence
/// settings apply, and config is ensured there before the write. Ask reads never
/// need it, so they skip the session-checkout lookup (which reads manager_task).
fn ask_method_needs_verified_root(method: &str) -> bool {
    matches!(
        method,
        "ask.record" | "ask.update_user_ask" | "ask.persist_answer" | "ask.prompt_campaign"
    )
}

mod route_root;
pub(crate) use route_root::{knowhow_route_root, route_project_root};

use live_upgrade::routes::{retired_bind, RouteBindings};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RouteSurface {
    Management,
    ToolProvider,
    CatalogConsumer,
    AgentData,
    Other,
}

impl RouteSurface {
    fn from_target(target: &RouteTarget) -> Self {
        match target {
            RouteTarget::ManagementSurface { .. } => Self::Management,
            RouteTarget::ToolProvider { .. } => Self::ToolProvider,
            RouteTarget::InternalService { service_id, .. }
                if service_id == prefrontal_core_module::agent_move::SERVICE_ID =>
            {
                Self::AgentData
            }
            _ => Self::Other,
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RouteStampError {
    Origin(ProjectStampError),
    ClassificationUnavailable(UnavailableCause),
}

struct ClassificationUnavailableRefusal {
    code: &'static str,
    message: String,
}

/// A state name that overstates its own permanence costs the reader a wrong
/// decision: a caller that believes a terminal verdict never retries, so the
/// message manufactures the permanence it claims to describe.
fn classification_unavailable_refusal(
    cause: UnavailableCause,
    last_successful_classify: Option<i64>,
    observed_at: i64,
) -> ClassificationUnavailableRefusal {
    let observation = last_successful_classify.map_or_else(
        || "no successful classify observation".to_string(),
        |successful_at| {
            let age_seconds = observed_at.saturating_sub(successful_at).max(0) / 1_000;
            format!("last successful classify {age_seconds}s ago")
        },
    );
    ClassificationUnavailableRefusal {
        code: "classification_unavailable",
        message: format!(
            "project classification unavailable (cause={cause:?}); {observation}; retry_after_ms={CLASSIFICATION_RETRY_AFTER_MS}"
        ),
    }
}

#[allow(clippy::too_many_arguments)]
async fn stamp_route_context(
    projects_consumer: &SharedProjectsConsumer,
    origin_path: PathBuf,
    harness: String,
    session: String,
    surface: RouteSurface,
    generation: u64,
    stamped_at: i64,
    fed_operator: bool,
) -> Result<RouteContext, RouteStampError> {
    let stamp = projects_consumer
        .stamp_project_id(&origin_path)
        .await
        .map_err(RouteStampError::Origin)?;
    match stamp {
        // A registry that is down or restarting recovers, so the client's
        // retry is the right answer.
        ProjectStampOutcome::Unavailable { cause, .. } => {
            return Err(RouteStampError::ClassificationUnavailable(cause));
        }
        // Entorhinal is a required capability, so a daemon without it is in an
        // outage, not a configuration: the daemon itself holds new routes to
        // this module until entorhinal registers. A bind stamped with the
        // directory-derived id meanwhile keeps that id for the route's whole
        // life, while peer messages are filed under the recipient agent's
        // registered id, so the recipient's queue could never be claimed.
        // Refuse retryably; the client binds again once entorhinal is back.
        ProjectStampOutcome::RegistryAbsent { .. } => {
            return Err(RouteStampError::ClassificationUnavailable(
                UnavailableCause::UnknownModule,
            ));
        }
        ProjectStampOutcome::Resolved { .. } | ProjectStampOutcome::Disabled { .. } => {}
    }
    Ok(RouteContext::from_project_stamp(
        origin_path,
        harness,
        session,
        surface,
        generation,
        stamp,
        stamped_at,
        fed_operator,
    ))
}

fn main() -> Result<std::process::ExitCode, ModuleError> {
    entrypoint::main()
}

fn remove_idle_build_output(store_path: &Path, dry_run: bool) -> Result<(), ModuleError> {
    let descriptor = prefrontal_core_store::production_descriptor(store_path.to_string_lossy());
    let store = open_store_read_only(&descriptor)?;
    let config = match store.load_module_config("worktrees") {
        Ok(Some(raw)) => {
            let params = serde_json::from_str::<Value>(&raw).map_err(ModuleError::Json)?;
            prefrontal_core_module::worktree::WorktreesConfig::from_json(Some(
                params.get("worktrees").unwrap_or(&params),
            ))
        }
        Ok(None) => prefrontal_core_module::worktree::WorktreesConfig::default(),
        Err(error) => {
            return Err(ModuleError::Message(format!(
                "read the stored worktrees config: {error}"
            )))
        }
    };
    let reports = prefrontal_core_module::manager_runtime::remove_idle_build_output_read_only(
        &store,
        &config,
        now_ms() as i64,
        dry_run,
    )
    .map_err(ModuleError::Message)?;
    let mut total = 0_u64;
    for report in &reports {
        for (path, bytes) in &report.entries {
            total = total.saturating_add(*bytes);
            println!(
                "{}\t{}\t{}/{path}\t{bytes}\t{}",
                if dry_run { "would-remove" } else { "removed" },
                report.task_id,
                report.worktree_path,
                prefrontal_core_module::worktree::human_bytes(*bytes)
            );
        }
        for error in &report.errors {
            println!("error\t{}\t{error}", report.task_id);
        }
    }
    println!(
        "{} {} across {} task worktree(s)",
        if dry_run { "would free" } else { "freed" },
        prefrontal_core_module::worktree::human_bytes(total),
        reports.len()
    );
    Ok(())
}

struct ModuleConfig {
    connection_file_path: PathBuf,
    module_id: String,
}

impl ModuleConfig {
    fn from_env(connection_file_path: PathBuf) -> Result<Self, ModuleError> {
        // One resolution for the whole process, so the scopes core publishes
        // and the relay contexts that name them agree on the owner.
        let module_id = prefrontal_core_module::scope_owner::own_module_id();
        Ok(Self {
            connection_file_path,
            module_id,
        })
    }
}

/// The store the CortexKit service names in `HELLO_ACK.storage`. Without one, core
/// refuses to start: an empty store somewhere else would look like lost data.
fn resolve_storage_descriptor(
    ack_storage: &Option<Value>,
) -> Result<StorageDescriptor, ModuleError> {
    let value = ack_storage.as_ref().ok_or_else(|| {
        ModuleError::Message(
            "the CortexKit service named no place for this module's store, so nothing was opened"
                .to_owned(),
        )
    })?;
    serde_json::from_value(value.clone()).map_err(ModuleError::Json)
}

#[cfg(feature = "fault-seams")]
fn historical_fixture_path_allowed(path: &Path) -> bool {
    let Ok(path) = path.canonicalize() else {
        return false;
    };
    // Daemon tests give child commands a TMPDIR inside the parent's fixture.
    // Accept that enclosing prefrontal-tests root so the child can open the
    // connection file and store created by its parent, not just its own TMPDIR.
    let Ok(candidate) = prefrontal_core_store::shared_scratch_root().canonicalize() else {
        return false;
    };
    let root = candidate
        .ancestors()
        .filter(|p| p.file_name().is_some_and(|n| n == "prefrontal-tests"))
        .last()
        .unwrap_or(&candidate);
    path.starts_with(root)
}

fn open_store(descriptor: &StorageDescriptor) -> Result<SharedStore, ModuleError> {
    #[cfg(all(feature = "fault-seams", not(test)))]
    {
        let cortexkit_store_types::StorageBackend::Sqlite { path } = &descriptor.backend else {
            return Err(ModuleError::Message(
                "fault_seams_binary: SQLite test scratch descriptor required".into(),
            ));
        };
        if !historical_fixture_path_allowed(
            Path::new(path).parent().unwrap_or_else(|| Path::new(".")),
        ) {
            return Err(ModuleError::Message(
                "fault_seams_binary: refusing a store outside test scratch".into(),
            ));
        }
    }
    // The test-template opener restricts all worktree operations to test scratch.
    // Production must open the cut store directly so real worktrees stay usable.
    #[cfg(not(any(test, feature = "fault-seams")))]
    let store = prefrontal_core_module::data_folder::open_cut_release(descriptor)
        .map_err(|e| ModuleError::Message(format!("open prefrontal-core store: {e}")))?;
    #[cfg(any(test, feature = "fault-seams"))]
    let store = prefrontal_core_store::open_migrated_for_tests(descriptor)
        .map_err(|e| ModuleError::Message(format!("open prefrontal-core store: {e}")))?;
    store
        .restart_run_scopes()
        .map_err(|e| ModuleError::Message(format!("retire abandoned codemode scopes: {e}")))?;
    store
        .resolve_remote_head_retirement_breaker(now_ms() as i64)
        .map_err(|e| ModuleError::Message(format!("resolve retirement breaker notice: {e}")))?;
    // Historical fixtures activate their local registry. Production activates
    // only the imported Entorhinal replica.
    #[cfg(any(test, feature = "fault-seams"))]
    if !store.is_agent_identity_cut() {
        match store.activate_registry_without_ceremony(now_ms() as i64) {
            Ok(true) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] agent registry activated without ceremony")
            }
            Ok(false) => {}
            Err(error) => {
                return Err(ModuleError::Message(format!(
                    "registry activation failed: {error}"
                )))
            }
        }
    }
    Ok(Arc::new(store))
}

/// Name the local machine by the id the daemon sent on HELLO_ACK.
///
/// A valid id re-keys the store's local machine row to it (see
/// `AlfonsoCoreStore::adopt_daemon_machine_id`). No id, or one that does not
/// parse, means the daemon predates the machine id: the stored id is kept and a
/// store without one refuses to create it, because a module must never mint a
/// substitute for the daemon's name.
fn adopt_daemon_machine_id(
    store: &AlfonsoCoreStore,
    acked_machine_id: Option<&str>,
) -> Result<(), ModuleError> {
    let Some(machine_id) = acked_machine_id.and_then(|id| MachineId::parse(id).ok()) else {
        store.record_daemon_predates_machine_id();
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: the daemon reported no machine id; keeping the stored local machine id"
        );
        return Ok(());
    };
    match store.adopt_daemon_machine_id(machine_id.as_str(), now_ms() as i64) {
        Ok(LocalMachineAdoption::Unchanged) => {}
        Ok(LocalMachineAdoption::Created) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] local machine named {machine_id} by the daemon")
        }
        Ok(LocalMachineAdoption::Rekeyed {
            from,
            agents,
            residence_flips,
            harness_instances,
        }) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] local machine re-keyed {from} -> {machine_id}: \
             {agents} agent(s), {residence_flips} residence flip column(s), \
             {harness_instances} harness instance(s)"
        ),
        Err(error) => {
            return Err(ModuleError::Message(format!(
                "adopt the daemon machine id {machine_id}: {error}"
            )))
        }
    }
    Ok(())
}

fn open_store_read_only(descriptor: &StorageDescriptor) -> Result<SharedStore, ModuleError> {
    prefrontal_core_store::AlfonsoCoreStore::open_read_only(descriptor)
        .map(Arc::new)
        .map_err(|error| {
            ModuleError::Message(format!("open prefrontal-core store read-only: {error}"))
        })
}

mod live_upgrade;
mod module_health;
use module_health::{augment_foreign_key_scan_health, breaker_health_report};

#[derive(Clone)]
struct CoreHandler {
    inner: Arc<CoreHandlerInner>,
}

type InitialConfig = (
    subc_protocol::config::ConfigView,
    tokio::sync::oneshot::Sender<Result<(), Vec<String>>>,
);

struct CoreHandlerInner {
    #[cfg(test)]
    display_port:
        OnceLock<Arc<dyn prefrontal_core_module::forwarding_provider::tool_display::DisplayPort>>,
    projects_registry: ProjectsRegistryConfig,
    module_id: String,
    connection_file_path: PathBuf,
    state: OnceLock<Arc<CoreState>>,
    startup_ack: OnceLock<ModuleHelloAckBody>,
    #[cfg(test)]
    startup_hold: OnceLock<startup::StartupHold>,
    initial_config: OnceLock<tokio::sync::mpsc::Sender<InitialConfig>>,
    live_upgrade: live_upgrade::Lifecycle,
    scope_apply_supported: AtomicBool,
    activity_supported: AtomicBool,
    confirm_handle: OnceLock<subc_client_rs::ModuleHandle>,
    /// Where `inbox.post` asks the daemon whether a module served a scope:
    /// the daemon connection once serving starts.
    served_by: OnceLock<Arc<dyn prefrontal_core_module::inbox::module_post::ServedByPort>>,
    /// Every data request in flight, so the exit line can name what it left.
    requests: Arc<RequestLedger>,
    dispatch_markers: stall_watchdog::DispatchMarkers,
    /// The latest health report, computed off the request path; see `health`.
    health_cache: HealthCache,
    runtime_lag: prefrontal_core_module::runtime_lag::RuntimeLagProbe,
    /// The phone watch operations open on this handler (see `phone_watch`).
    phone_watches: Arc<phone_watch::WatchRegistry>,
    tool_call_order: tool_call_order::Ordering,
}

/// Health answers come from this cache, refreshed once a second by a
/// dedicated OS thread. Computing the report takes several in-memory locks
/// that request handlers also hold, and the serve helper's contract forbids
/// blocking on the health path: when a slow handler held one of those locks,
/// health.check missed its 5 s deadline and the supervisor restarted a module
/// that was alive but busy, which made the load worse. A cache that stops
/// refreshing is itself reported as degraded, so a wedged refresher is visible
/// without the probe ever waiting on it.
#[derive(Default)]
struct HealthCache {
    latest: std::sync::Mutex<Option<(i64, subc_client_rs::HealthReport)>>,
    refresher_started: std::sync::atomic::AtomicBool,
}

const HEALTH_CACHE_REFRESH_MS: u64 = 1_000;

struct CoreState {
    tool_control: session_tool_control::Controls,
    store: SharedStore,
    catalog: Option<Arc<prefrontal_core_module::catalog_consumer::CatalogConsumer>>,
    manager: Arc<ManagerRuntime>,
    harness_switch_drivers: OnceLock<prefrontal_base::harness_move::DriverRegistry>,
    breaker: RuntimeBreaker,
    _background_tasks: BackgroundTasks,
    bus_health: prefrontal_core_module::bus::health::SharedHealth,
    // Binding and provider registration both load this atomically replaced projects
    // authority, avoiding a configuration lock while the bind hot path awaits it.
    projects_consumer: SharedProjectsConsumer,
    route_contexts: RouteContexts,
}

/// Boot and post-start integrity failures publish the same sticky evidence.
/// Once set, the breaker cannot be cleared within this process.
#[derive(Default)]
struct RuntimeBreaker(std::sync::OnceLock<BreakerEvidence>);

impl RuntimeBreaker {
    fn as_ref(&self) -> Option<&BreakerEvidence> {
        self.0.get()
    }
    fn is_some(&self) -> bool {
        self.as_ref().is_some()
    }
    fn is_none(&self) -> bool {
        self.as_ref().is_none()
    }
}

impl From<Option<BreakerEvidence>> for RuntimeBreaker {
    fn from(evidence: Option<BreakerEvidence>) -> Self {
        let breaker = Self::default();
        if let Some(evidence) = evidence {
            let _ = breaker.0.set(evidence);
        }
        breaker
    }
}

async fn run_background_foreign_key_check(state: &CoreState, ledger_path: &std::path::Path) {
    run_background_foreign_key_check_with(
        state,
        ledger_path,
        || {
            let store = Arc::clone(&state.store);
            async move {
                tokio::task::spawn_blocking(move || store.scan_foreign_keys())
                    .await
                    .map_err(|error| {
                        prefrontal_core_store::CoreStoreError::new(error.to_string())
                    })?
            }
        },
        tokio::time::sleep,
    )
    .await;
}

// Three attempts in total: one immediate scan and two delayed reader retries.
const FOREIGN_KEY_RETRY_DELAYS: [std::time::Duration; 2] = [
    std::time::Duration::from_secs(30),
    std::time::Duration::from_secs(120),
];

async fn run_background_foreign_key_check_with<Scan, ScanFuture, Wait, WaitFuture>(
    state: &CoreState,
    ledger_path: &std::path::Path,
    mut scan: Scan,
    mut wait: Wait,
) where
    Scan: FnMut() -> ScanFuture,
    ScanFuture: std::future::Future<
        Output = Result<
            prefrontal_core_store::foreign_keys::ForeignKeyScan,
            prefrontal_core_store::CoreStoreError,
        >,
    >,
    Wait: FnMut(std::time::Duration) -> WaitFuture,
    WaitFuture: std::future::Future<Output = ()>,
{
    use prefrontal_core_store::foreign_keys::{
        BackgroundOutcome, BackgroundReport, ForeignKeyScan,
    };
    let start = std::time::Instant::now();
    let mut attempts = 0;
    let outcome = loop {
        attempts += 1;
        match scan().await {
            Ok(ForeignKeyScan::Clean) => break BackgroundOutcome::Clean,
            Ok(ForeignKeyScan::Violations(error)) => {
                break BackgroundOutcome::Violations(error.to_string());
            }
            Err(error) => {
                let Some(delay) = FOREIGN_KEY_RETRY_DELAYS.get(attempts - 1) else {
                    break BackgroundOutcome::Incomplete(error.to_string());
                };
                wait(*delay).await;
            }
        }
    };
    let elapsed = start.elapsed();
    if let BackgroundOutcome::Violations(error) = &outcome {
        // Drain writers before exposing the route refusal. Existing background
        // callbacks also hit SQLite's read-only fence, even if already admitted.
        if let Err(error) = state.store.enter_read_only() {
            tracing::error!(%error, "broken references found, but the store could not switch to read-only: write routes are refused, background writers may still reach the store");
        }
        let evidence = boot_breaker::trip_after_start(ledger_path, error, now_ms());
        let _ = state.breaker.0.set(evidence);
        state._background_tasks.abort_all();
        state.manager.stop_activity_ledger();
    }
    match &outcome {
        BackgroundOutcome::Clean => tracing::info!(
            elapsed_ms = elapsed.as_millis() as u64,
            "full foreign key check after start: clean"
        ),
        BackgroundOutcome::Violations(error) => {
            tracing::error!(%error, elapsed_ms = elapsed.as_millis() as u64, "full foreign key check after start found broken references; the store now serves reads only");
        }
        BackgroundOutcome::Incomplete(error) => {
            tracing::error!(%error, attempts, elapsed_ms = elapsed.as_millis() as u64, "full foreign key check after start could not finish; writes stay available");
        }
    }
    state
        .store
        .record_background_foreign_key_report(BackgroundReport {
            completed_at_ms: now_ms() as i64,
            elapsed,
            attempts,
            outcome,
        });
}

fn start_background_tasks(
    manager: &Arc<ManagerRuntime>,
    store: SharedStore,
    breaker_active: bool,
) -> BackgroundTasks {
    // A tripped boot breaker serves reads only, so no background loop starts.
    if breaker_active {
        return BackgroundTasks::default();
    }

    // Every background pass below records a panic in the manager's cadence-panic ledger under
    // its pass name (health shows it). The periodic loops keep their schedule after a panic;
    // the one-shot boot recovery ends instead (see below).
    // Build the fleet view now, so the first fleet read after boot does not
    // wait for it.
    manager.fleet_view().start();
    let (fast, slow, recovery, drains) = manager.spawn_cadence();
    let attribution_backfill = attribution_startup::spawn(&manager, Arc::clone(&store));
    let work_score_scorer_backfill = work_score_report_startup::spawn(manager, Arc::clone(&store));
    let snapshot_index_store = Arc::clone(&store);
    let consult_snapshot_indexes = manager
        .spawn_startup_index_builder("consult_snapshot_indexes", move || {
            snapshot_index_store.prepare_consult_snapshot_indexes()
        });
    let archive = payload_archive_worker::spawn(manager, Arc::clone(&store));
    let ledger_store = Arc::clone(&store);
    let retention_store = Arc::clone(&store);
    let relay_result_retention = manager.spawn_supervised_cadence(
        "relay_result_retention",
        std::time::Duration::from_secs(3 * 60),
        move || {
            let store = Arc::clone(&retention_store);
            async move {
                match tokio::task::spawn_blocking(move || {
                    store.sweep_relay_results(prefrontal_core_module::relay_custody::now_ms())
                })
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: relay result retention: {error}")
                    }
                    Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                    Err(error) => {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: relay result retention: {error}")
                    }
                }
            }
        },
    );
    let write_ledger = manager.spawn_supervised_cadence(
        "write_ledger_fold",
        std::time::Duration::from_secs(60),
        move || {
            let store = Arc::clone(&ledger_store);
            async move {
                let folded = tokio::task::spawn_blocking(move || store.fold_write_ledger()).await;
                // Re-raise a panic from the blocking pool so the pass records it.
                if let Err(error) = folded {
                    if error.is_panic() {
                        std::panic::resume_unwind(error.into_panic());
                    }
                }
            }
        },
    );
    let flows = Arc::clone(&manager.flows);
    // The first tick is immediate: recover durable markers on startup.
    let flow_recovery = manager.spawn_supervised_cadence(
        "flow_recovery",
        std::time::Duration::from_secs(5),
        move || {
            let flows = Arc::clone(&flows);
            async move {
                if let Err(error) = flows.run_flow_recovery().await {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] flow recovery: {error:?}");
                }
            }
        },
    );
    let boot = Arc::clone(manager);
    let boot_pass = async move {
        boot.work.run_paused_stop_recovery().await;
        let recovered = boot.run_completing_recovery_on_boot().await;
        if recovered > 0 {
            eprintln!("[{PREFRONTAL_MODULE_ID}] recovered {recovered} completing task(s) to terminal on boot");
        }
        let created = boot.run_settled_create_recovery().await;
        if created > 0 {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] recovered {created} settled-create task(s) on boot"
            );
        }
        let cascaded = boot.drain_session_deleted_tombstones().await;
        if cascaded > 0 {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] redrove {cascaded} pending session-deleted cascade(s) on boot"
            );
        }
        let child_cascaded = boot.drain_terminal_child_cascades().await;
        if child_cascaded > 0 {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] redrove {child_cascaded} pending terminal-child cascade(s) on boot"
            );
        }
        let reconciled = boot
            .work
            .run_stranded_work_execution_reconciliation(&boot.work_context())
            .await;
        if reconciled > 0 {
            eprintln!("[{PREFRONTAL_MODULE_ID}] reconciled {reconciled} stranded work execution(s) on boot");
        }
        let retired = boot
            .work
            .run_replaced_execution_retirement(boot.owned_work_context(), None)
            .await;
        if retired > 0 {
            eprintln!("[{PREFRONTAL_MODULE_ID}] retired {retired} replaced execution(s) on boot");
        }
        let _ = boot.run_completed_delivery_backfill().await;
    };
    // Latch: boot recovery runs once, so nothing re-runs it to finish cleanly. A panic here
    // keeps health degraded for the life of this process; only a core restart, which runs boot
    // recovery again, clears this latch. See CadencePanicLedger.
    let boot_ledger = Arc::clone(manager);
    let boot_recovery = tokio::spawn(async move {
        boot_ledger
            .run_cadence_pass("boot_recovery", boot_pass)
            .await;
    });
    BackgroundTasks {
        _handles: vec![
            manager.spawn_presence_watch(),
            prefrontal_core_module::manager_runtime::spawn_watcher(Arc::clone(manager)),
            fast,
            slow,
            recovery,
            manager.spawn_inbox_owner(),
            manager
                .campaign()
                .spawn_consult_owner(manager.owned_campaign_ports()),
            manager
                .campaign()
                .spawn_campaign_maintenance(manager.owned_campaign_ports()),
            drains,
            boot_recovery,
            flow_recovery,
            write_ledger,
            relay_result_retention,
            attribution_backfill,
            work_score_scorer_backfill,
            consult_snapshot_indexes,
        ]
        .into_iter()
        .chain(archive)
        .collect(),
        ..BackgroundTasks::default()
    }
}

fn breaker_allows_method(method: &str) -> bool {
    use subc_protocol::manifest::ManagementOperationKind;

    manager_manifest_operations()
        .into_iter()
        .chain(dispatch::manifest_operations())
        .any(|operation| {
            operation.name == method && matches!(operation.kind, ManagementOperationKind::Query)
        })
}

fn breaker_tool_refusal(evidence: &BreakerEvidence) -> HandlerOutcome {
    tool_error_json(
        "breaker_active",
        evidence.message(now_ms()),
        json!({
            "code": "breaker_active",
            "boot_error": evidence.boot_error,
            "attempts": evidence.attempts,
            "first_failure_at_ms": evidence.first_failure_at_ms,
            "first_failure_age_ms": now_ms().saturating_sub(evidence.first_failure_at_ms),
        }),
    )
}

fn plan_ask_transition_pushes(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    method: &str,
    params: &Value,
    result: &Value,
) -> Result<Vec<prefrontal_core_module::push_sender::PlannedAskPush>, String> {
    let read_error = std::cell::RefCell::new(None);
    let transitions = prefrontal_core_module::push_sender::plan_ask_push_transitions(
        method,
        params,
        result,
        |id| match store.get(id) {
            Ok(ask) => ask,
            Err(error) => {
                *read_error.borrow_mut() = Some(format!("ask {id}: {error}"));
                None
            }
        },
        |id, kind| match store.ask_has_accepted_push(id, kind.as_str()) {
            Ok(accepted) => accepted,
            Err(error) => {
                *read_error.borrow_mut() = Some(format!("accepted push for ask {id}: {error}"));
                false
            }
        },
    );
    match read_error.into_inner() {
        Some(error) => Err(error),
        None => Ok(transitions),
    }
}

fn maybe_push_ask_transition(state: &Arc<CoreState>, method: &str, params: &Value, result: &Value) {
    let planned = plan_ask_transition_pushes(&state.store, method, params, result);
    if let Err(error) = &planned {
        eprintln!("[push] ask transition read failed; deferring push: {error}");
    }
    // A failed read must not drop the pushes: nothing else plans settlement
    // pushes, so retry the plan from the committed result a few times.
    let retry = planned.is_err().then(|| {
        let state = Arc::clone(state);
        let (method, params, result) = (method.to_owned(), params.clone(), result.clone());
        move || plan_ask_transition_pushes(&state.store, &method, &params, &result)
    });
    // The ask is already durable; route lookup and APNs must not hold its reply open.
    let manager = Arc::clone(&state.manager);
    tokio::spawn(async move {
        let transitions = match (planned, retry) {
            (Ok(transitions), _) => transitions,
            (Err(_), Some(retry)) => {
                match replan_after_read_failure(retry, ASK_PUSH_REPLAN_DELAYS).await {
                    Some(transitions) => transitions,
                    None => return,
                }
            }
            (Err(_), None) => return,
        };
        for transition in transitions {
            manager
                .push_ask_transition(&transition, now_ms() as i64)
                .await;
        }
    });
}

/// How long to wait before each new attempt to plan an ask's pushes after
/// the store read failed.
const ASK_PUSH_REPLAN_DELAYS: &[std::time::Duration] = &[
    std::time::Duration::from_secs(1),
    std::time::Duration::from_secs(5),
    std::time::Duration::from_secs(30),
    std::time::Duration::from_secs(120),
];

/// Run `plan` after each delay until it succeeds; `None` once every attempt failed.
async fn replan_after_read_failure<T>(
    mut plan: impl FnMut() -> Result<T, String>,
    delays: &[std::time::Duration],
) -> Option<T> {
    for delay in delays {
        tokio::time::sleep(*delay).await;
        match plan() {
            Ok(planned) => return Some(planned),
            Err(error) => eprintln!("[push] ask transition read failed; deferring push: {error}"),
        }
    }
    None
}

#[cfg(test)]
mod ask_push_replan_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_failed_plan_read_is_planned_again_after_a_delay() {
        let mut attempts = 0;
        let planned = replan_after_read_failure(
            || {
                attempts += 1;
                if attempts == 1 {
                    Err("store busy".to_owned())
                } else {
                    Ok(attempts)
                }
            },
            ASK_PUSH_REPLAN_DELAYS,
        )
        .await;
        assert_eq!(planned, Some(2));
        let mut never = || Err::<(), _>("store gone".to_owned());
        assert_eq!(
            replan_after_read_failure(&mut never, ASK_PUSH_REPLAN_DELAYS).await,
            None
        );
    }
}

fn policy_write_committed(state: &CoreState) {
    state
        .manager
        .rearm_recovery(RecoveryRearmSite::WakePolicyChange);
}

/// Emit one event per held request. The client re-subscribes after every frame,
/// while the bounded session ring retains events that arrive between holds.
async fn handle_harness_v1_subscribe(
    ctx: RequestCtx,
    params: Value,
    manager: Arc<ManagerRuntime>,
) -> HandlerOutcome {
    let session_id = match manager.prepare_harness_subscription(&params) {
        Ok(session_id) => session_id,
        Err(error) => return error_outcome(error.code, error.message),
    };
    tokio::select! {
        frame = manager.next_harness_v1_frame(&session_id) => match frame {
            Ok(frame) => {
                if let Err(error) = ctx.emit(frame).await {
                    eprintln!("[harness] harness_v1 emit failed for {session_id}: {error}");
                }
                HandlerOutcome::Streamed
            }
            Err(error) => error_outcome(error.code, error.message),
        },
        _ = ctx.cancelled() => HandlerOutcome::Streamed,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InitializationPhase {
    StoreOpen,
    MachineIdentity,
    CoreConfig,
    ManagerRehydrate,
}

impl InitializationPhase {
    fn ledger_key(self) -> &'static str {
        match self {
            Self::StoreOpen => "store_open",
            Self::MachineIdentity => "machine_identity",
            Self::CoreConfig => "core_config",
            Self::ManagerRehydrate => "manager_rehydrate",
        }
    }

    fn failure(self, error: ModuleError) -> InitializationFailure {
        InitializationFailure { phase: self, error }
    }
}

#[derive(Debug)]
struct InitializationFailure {
    phase: InitializationPhase,
    error: ModuleError,
}

impl InitializationFailure {
    fn record(&self, attempt: &BootAttempt) {
        attempt.record_failure(self.phase.ledger_key(), &self.to_string());
    }
}

impl fmt::Display for InitializationFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl CoreHandler {
    fn new(
        module_id: String,
        connection_file_path: PathBuf,
        requests: Arc<RequestLedger>,
        projects_registry: ProjectsRegistryConfig,
    ) -> Self {
        Self {
            inner: Arc::new(CoreHandlerInner {
                #[cfg(test)]
                display_port: OnceLock::new(),
                projects_registry,
                module_id,
                connection_file_path,
                state: OnceLock::new(),
                startup_ack: OnceLock::new(),
                #[cfg(test)]
                startup_hold: OnceLock::new(),
                initial_config: OnceLock::new(),
                live_upgrade: live_upgrade::Lifecycle::default(),
                scope_apply_supported: AtomicBool::new(false),
                activity_supported: AtomicBool::new(false),
                confirm_handle: OnceLock::new(),
                served_by: OnceLock::new(),
                requests,
                dispatch_markers: stall_watchdog::DispatchMarkers::default(),
                health_cache: HealthCache::default(),
                runtime_lag: prefrontal_core_module::runtime_lag::RuntimeLagProbe::default(),
                phone_watches: Arc::default(),
                tool_call_order: tool_call_order::Ordering::default(),
            }),
        }
    }

    /// Compute the full report; this may wait on in-memory locks, so it runs
    /// only on the refresher thread, never on the health.check path.
    fn compute_health(state: &CoreState) -> subc_client_rs::HealthReport {
        let mut report = match state.breaker.as_ref() {
            Some(evidence) => breaker_health_report(evidence),
            None => state.manager.domain_health(),
        };
        prefrontal_core_module::bus::health::augment(
            &mut report,
            &state.bus_health,
            now_ms() as i64,
        );
        augment_spawn_route(&mut report);
        augment_foreign_key_scan_health(&mut report, &state.store);
        report
    }

    fn start_health_refresher(&self, state: Arc<CoreState>) {
        use std::sync::atomic::Ordering;
        if self
            .inner
            .health_cache
            .refresher_started
            .swap(true, Ordering::SeqCst)
        {
            return;
        }
        let inner = Arc::downgrade(&self.inner);
        let runtime_lag = self.inner.runtime_lag.clone();
        let spawned = std::thread::Builder::new()
            .name("core-health".into())
            .spawn(move || loop {
                let Some(inner) = inner.upgrade() else { return };
                let mut report = Self::compute_health(&state);
                let metrics = report.metrics.get_or_insert_with(|| serde_json::json!({}));
                metrics["runtimeSchedulingLagMax5mMs"] =
                    serde_json::json!(runtime_lag.max_lag_5m_ms());
                inner.dispatch_markers.augment_health(&mut report);
                if let Ok(mut latest) = inner.health_cache.latest.lock() {
                    *latest = Some((now_ms() as i64, report));
                }
                drop(inner);
                std::thread::sleep(std::time::Duration::from_millis(HEALTH_CACHE_REFRESH_MS));
            });
        if let Err(error) = spawned {
            eprintln!("[{PREFRONTAL_MODULE_ID}] health refresher thread unavailable: {error}");
            self.inner
                .health_cache
                .refresher_started
                .store(false, Ordering::SeqCst);
        }
    }

    fn state(&self) -> Option<Arc<CoreState>> {
        self.inner.state.get().cloned()
    }
}

mod attribution_startup;
mod startup;
use startup::BackgroundTasks;

/// Prefrontal's tools act as the agent, and a fork answers whoever asked it.
const FORK_CALL_REFUSAL: &str =
    "This tool acts as the agent, so a fork can't call it. Answer from what you already have, or use a read-only tool.";

mod managed_settings;
use managed_settings::{
    check_core_config_files, check_current_tool_config, check_head_tool_config,
    project_config_refusal,
};

#[async_trait]
impl ModuleHandler for CoreHandler {
    fn config_declaration(&self) -> Option<subc_client_rs::config::ConfigDeclareRequest> {
        Some(managed_settings::declaration())
    }

    async fn config_review(
        &self,
        request: subc_client_rs::config::ConfigReviewRequest,
    ) -> subc_client_rs::config::ConfigReviewReply {
        prefrontal_core_module::core_config::review::review(request)
    }

    async fn config_apply(&self, view: ConfigView) -> Result<(), Vec<String>> {
        self.apply_daemon_config(view).await
    }

    async fn on_config_state(&self, state: subc_client_rs::config::ConfigState) {
        self.observe_daemon_config_state(state);
    }

    async fn on_project_config_state(
        &self,
        project_id: String,
        state: subc_client_rs::config::ConfigState,
    ) {
        managed_settings::log_project_config_state(&project_id, state);
    }

    async fn on_config_error(&self, error: subc_client_rs::config::ConfigError) {
        managed_settings::log_delivery_error(error);
    }

    fn request_pools(&self) -> subc_client_rs::RequestPools {
        use prefrontal_core_module::request_liveness::{classify_request, LONG_HELD_REQUEST_LIMIT};
        subc_client_rs::RequestPools::new()
            .with_long_held(LONG_HELD_REQUEST_LIMIT, classify_request)
    }

    async fn on_hello_ack(&self, ack: &ModuleHelloAckBody) {
        self.record_startup_ack(ack);
    }

    async fn on_upgrading(&self, notice: subc_client_rs::UpgradeNotice) {
        self.on_upgrade_notice(notice.deadline);
    }

    // The SDK has installed the replacement ACK but has not started its writer.
    // Reject incompatibility here, before even the first scope sync can go out.
    async fn check_resume(&self, handle: &ModuleHandle) -> Result<(), ResumeRefused> {
        self.check_replacement(handle)
    }

    async fn resume_scope_sync(&self, handle: &ModuleHandle) -> Option<ResumeScopeSync> {
        self.make_resume_scope_sync(handle).await
    }

    async fn on_reconnected(
        &self,
        _: &ModuleHandle,
        outcome: Option<Result<subc_client_rs::ScopeSyncReply, subc_client_rs::ScopeCallError>>,
    ) {
        self.finish_resume_scope_sync(outcome);
    }

    async fn on_connection_end(&self, end: subc_client_rs::ConnectionEnd) {
        self.inner.live_upgrade.connection_end(end).await;
    }

    async fn on_bind(&self, req: &RouteBindRequest) -> BindDecision {
        // Location is supplied by the daemon's scope, never by bind labels.
        let caller_folder = bind_caller_folder_from_stamp_or_unstamped_route(req);
        // The daemon uses a literal slash for an unscoped route with no folder.
        // Do not classify it as a project or grant filesystem access to it.
        let daemon_stamped_desktop = req
            .peer
            .operator_app
            .as_ref()
            .is_some_and(|stamp| stamp.app == operator_app_authority::DESKTOP_APP);
        let mut unstamped_route = RouteContext {
            route_origin_path: caller_folder.clone(),
            classified_project_id: None,
            provisional: false,
            provisional_since: None,
            generation: None,
            active_identity_aware: false,
            harness: req.identity.harness.clone(),
            session: req.identity.session.clone(),
            surface: RouteSurface::from_target(&req.target),
            fed_operator: bind_is_fed_operator(req.principal.as_ref()),
            daemon_stamped_desktop,
            held_reply_v1: false,
            tool_result_v1: false,
            call_keepalive_v1: false,
            call_yield_v1: false,
            principal: route_principal_label(req.principal.as_ref()),
            carrier: req.principal.clone(),
            scope: req.scope.clone(),
        };
        let no_project = unstamped_route.has_no_project_folder();
        if !no_project && matches!(&req.target, RouteTarget::ToolProvider { .. }) {
            if let Err(error) = prefrontal_core_module::project_root_guard::check_project_root(
                &caller_folder,
                "core::on_bind",
            ) {
                return BindDecision::reject(error.code, error.message);
            }
        }
        let Some(state) = self.state() else {
            return BindDecision::reject_with_detail(
                subc_protocol::error_codes::BIND_BUSY,
                "prefrontal-core module has not completed initialization",
                json!({"reason": "startup", "retry_after_ms": CLASSIFICATION_RETRY_AFTER_MS}),
            );
        };
        let connection = self.route_connection();

        if let Some(decision) = entorhinal_routes::bind(req, &state, &unstamped_route, connection) {
            return decision;
        }

        let generation = {
            let mut bindings = state
                .route_contexts
                .lock()
                .expect("route bindings poisoned");
            if bindings.connection != connection {
                return retired_bind();
            }
            bindings.next_identity_generation = bindings.next_identity_generation.saturating_add(1);
            bindings.next_identity_generation
        };

        // Classify an actual caller folder once and stamp its project identity.
        // A folderless route needs no answer from the project registry.
        let mut route_context = if no_project {
            unstamped_route.generation = Some(generation);
            unstamped_route
        } else {
            match stamp_route_context(
                &state.projects_consumer,
                caller_folder.clone(),
                req.identity.harness.clone(),
                req.identity.session.clone(),
                RouteSurface::from_target(&req.target),
                generation,
                now_ms() as i64,
                bind_is_fed_operator(req.principal.as_ref()),
            )
            .await
            {
                Ok(route_context) => route_context,
                Err(RouteStampError::ClassificationUnavailable(cause)) => {
                    let observed_at = now_ms() as i64;
                    let last_successful_classify = state
                        .route_contexts
                        .lock()
                        .expect("route bindings poisoned")
                        .last_successful_classify
                        .get(&caller_folder)
                        .copied();
                    let refusal = classification_unavailable_refusal(
                        cause,
                        last_successful_classify,
                        observed_at,
                    );
                    eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] route.bind retryable origin={} harness={} session={} code={} message={}",
                    caller_folder.display(),
                    req.identity.harness,
                    req.identity.session,
                    refusal.code,
                    refusal.message,
                );
                    return BindDecision::reject(refusal.code, refusal.message);
                }
                Err(RouteStampError::Origin(error)) => {
                    if error == ProjectStampError::OriginUnclassifiable {
                        let mut bindings = state
                            .route_contexts
                            .lock()
                            .expect("route bindings poisoned");
                        if bindings.connection != connection {
                            return retired_bind();
                        }
                        bindings
                            .last_successful_classify
                            .insert(caller_folder.clone(), now_ms() as i64);
                    }
                    eprintln!(
                        "{}",
                        error.route_bind_log_line(
                            &caller_folder,
                            &req.identity.harness,
                            &req.identity.session,
                        )
                    );
                    return BindDecision::reject(
                        error.route_bind_code(),
                        "route bind origin could not be stamped",
                    );
                }
            }
        };
        route_context.principal = route_principal_label(req.principal.as_ref());
        route_context.carrier = req.principal.clone();
        route_context.daemon_stamped_desktop = daemon_stamped_desktop;
        route_context.scope =
            operator_app_authority::authorization_scope(req.scope.clone(), req.principal.as_ref());
        route_context.call_yield_v1 = req.consumer_capabilities.as_ref().is_some_and(|caps| {
            caps.iter()
                .any(|cap| cap == cortexkit_role_tool_provider::CALL_YIELD_V1)
        });
        route_context.held_reply_v1 = cortexkit_role_tool_provider::consumer_reads_held_reply_v1(
            req.consumer_capabilities.as_deref(),
        );
        route_context.tool_result_v1 = req.consumer_capabilities.as_ref().is_some_and(|caps| {
            caps.iter()
                .any(|cap| cap == cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY)
        });
        route_context.call_keepalive_v1 = req.consumer_capabilities.as_ref().is_some_and(|caps| {
            caps.iter()
                .any(|cap| cap == prefrontal_core_module::call_keepalive::CAPABILITY)
        });
        // Retain the daemon-stamped location behind the shared caller-project accessor.
        route_context.route_origin_path = caller_folder.clone();
        let classified_at = (!no_project && !route_context.provisional).then(|| now_ms() as i64);

        let mut bindings = state
            .route_contexts
            .lock()
            .expect("route bindings poisoned");
        if bindings.connection != connection {
            return retired_bind();
        }
        if let Some(classified_at) = classified_at {
            bindings
                .last_successful_classify
                .insert(caller_folder.clone(), classified_at);
        }
        if bindings
            .published_success_generation
            .is_some_and(|published| generation <= published)
        {
            return BindDecision::reject(
                "binding_project_mismatch",
                "a newer route bind is already active",
            );
        }
        if let Some(active) = bindings.active_handle.take() {
            if let Some(previous) = bindings.records.get_mut(&active) {
                previous.active_identity_aware = false;
            }
        }
        bindings.published_success_generation = Some(generation);
        bindings.active_handle = Some(req.handle);
        bindings.records.insert(req.handle, route_context);
        BindDecision::accept()
    }

    async fn on_draining(&self, _reason: subc_client_rs::RouteCloseReason, _deadline: SystemTime) {
        self.inner.requests.start_draining();
        self.inner.phone_watches.end_all();
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.sdk_route_gone(handle);
    }

    /// Domain health for the daemon's prober. Distills the manager's honest-health surface
    /// (the same gauges `manager.status` serves) into ok/degraded + metrics: a wedged handler
    /// (stuck in-flight request), a completing-recovery backlog, or a deep unsettled-intent
    /// queue reads DEGRADED with the culprit named in `detail`. Pre-initialization reads ok: boot
    /// is the supervisor's crash budget's concern, and the probe already proves the dispatch path
    /// round-trips. That ok doesn't mean prefrontal can serve: `ready` tells the daemon that.
    async fn health(&self) -> subc_client_rs::HealthReport {
        let Some(state) = self.state() else {
            let mut report = prefrontal_core_module::health_report::healthy_report();
            report.metrics = Some(
                serde_json::json!({"bus": prefrontal_core_module::bus::health::BusHealth::default().detail(now_ms() as i64)}),
            );
            return report;
        };
        if let Some(evidence) = state.breaker.as_ref() {
            return self
                .inner
                .live_upgrade
                .augment_health(breaker_health_report(evidence));
        }
        self.start_health_refresher(Arc::clone(&state));
        // try_lock: the refresher holds this lock only to swap in a finished
        // report, but the health path must never wait on anything.
        let cached = match self.inner.health_cache.latest.try_lock() {
            Ok(latest) => latest.clone(),
            Err(_) => None,
        };
        let mut report = live_upgrade::health::cached_report(cached, now_ms() as i64);
        prefrontal_core_module::lock_recovery::process().augment_health(&mut report);
        augment_foreign_key_scan_health(&mut report, &state.store);
        self.inner.live_upgrade.augment_health(report)
    }

    /// Keep requests running even if their consumer closes its route. The client
    /// bounds its writer on module GOODBYE or EOF; unfinished requests are named
    /// by the shutdown ledger before the runtime releases their tasks.
    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        if let Some(error) = prefrontal_core_module::lock_recovery::process().failure() {
            return prefrontal_core_module::lock_recovery::RefuseLock::refuse(error.clone());
        }
        let state = self.state();
        let (connection, route) = state
            .as_ref()
            .map(|state| state.dispatch_route(&ctx.route_handle()))
            .unwrap_or_default();
        let tool_provider = route
            .as_ref()
            .is_some_and(|route| route.surface == RouteSurface::ToolProvider);
        let request = match DecodedRequest::decode(&body, tool_provider) {
            Ok(request) => request,
            Err(refusal) => return refusal,
        };
        let call = match &request {
            DecodedRequest::Tool(Ok(call)) => Some(call),
            _ => None,
        };
        let method = request.label();
        let display = route
            .as_ref()
            .zip(call)
            .filter(|(_, call)| !call.fork_id_present)
            .and_then(|(route, call)| {
                route_runner_head_binding(state.as_deref()?, route)
                    .ok()
                    .flatten()?;
                prefrontal_core_module::forwarding_provider::tool_display::Capture::for_call(
                    route.carrier.as_ref()?,
                    &call.name,
                    &call.arguments,
                    call.call_key.as_deref()?,
                    call.schema_pin.as_str()?,
                )
            });
        let (channel, corr) = (ctx.route_handle().channel, ctx.corr().to_string());
        let session = route.as_ref().map(|route| route.session.clone());
        let cancelled = ctx.cancellation_token();
        self.inner
            .dispatch_markers
            .track(async {
                let entry = self.inner.requests.begin(method.clone());
                let request = prefrontal_core::write_ledger::store_labelled(
                    method.clone(),
                    self.handle_request(ctx, body, route.as_ref(), request, connection),
                );
                let outcome = match &display {
                    Some(capture) => capture.scope(request).await,
                    None => request.await,
                };
                if let Some(error) = prefrontal_core_module::lock_recovery::process().failure() {
                    entry.complete();
                    return prefrontal_core_module::lock_recovery::RefuseLock::refuse(
                        error.clone(),
                    );
                }
                let outcome = guard_response_size(
                    outcome,
                    &method,
                    channel,
                    &corr,
                    session.as_deref(),
                    |line| {
                        eprintln!("{line}");
                    },
                );
                log_tool_error(&outcome, &method, |line| eprintln!("{line}"));
                if let (Some(capture), Some(state)) = (display, self.state()) {
                    self.after_tool_reply(&state, capture.finish(&outcome));
                }
                entry.finish(cancelled.is_cancelled());
                outcome
            })
            .await
    }
}

impl CoreHandler {
    fn after_tool_reply(
        &self,
        state: &CoreState,
        write: Option<cortexkit_role_tool_display::DisplayWrite>,
    ) {
        #[cfg(test)]
        if let Some(port) = self.inner.display_port.get() {
            prefrontal_core_module::forwarding_provider::tool_display::after_reply(
                Arc::clone(port),
                write,
            );
            return;
        }
        if write.is_some() {
            prefrontal_core_module::forwarding_provider::tool_display::after_reply(
                Arc::new(state.manager.core_display_port()),
                write,
            );
        }
    }

    async fn handle_request_inner(
        &self,
        ctx: RequestCtx,
        body: Vec<u8>,
        connection: u64,
        dispatch_surface: Option<RouteSurface>,
        request: DecodedRequest,
    ) -> HandlerOutcome {
        let Some(state) = self.state() else {
            return error_outcome(
                "module_not_initialized",
                "prefrontal-core module has not completed initialization",
            );
        };

        let Some(route_context) = state.route_on(connection, &ctx.route_handle()) else {
            return HandlerOutcome::Streamed;
        };
        if route_context.as_ref().map(|route| route.surface) != dispatch_surface {
            return HandlerOutcome::Streamed;
        }
        let push = serve_confirmation_push(&state, route_context.as_ref(), request).await;
        let request = match push {
            Ok(request) => request,
            Err(outcome) => return outcome,
        };
        if request.method() == Some(prefrontal_core_module::flow_sinks::BOARD_REPORTS_CHECK_IN_OP) {
            use prefrontal_core_module::flow_sinks::reports_check_in;
            if matches!(request, DecodedRequest::Tool(_)) {
                let error = reports_check_in::not_permitted();
                return tool_error_json(error.code, error.message, json!({"code": error.code}));
            }
            let admission = route_context
                .as_ref()
                .filter(|route| route.surface == RouteSurface::Management)
                .ok_or_else(reports_check_in::not_permitted)
                .and_then(|route| {
                    reports_check_in::require_scope(
                        route.principal.as_deref(),
                        route.scope.as_ref(),
                    )
                });
            if let Err(error) = admission {
                return error_body_outcome(error.into());
            }
        }
        if let DecodedRequest::Management(Ok(envelope)) = &request {
            if let Some(outcome) = fleet_share::dispatch(&state, route_context.as_ref(), envelope) {
                return outcome;
            }
        }
        if let Some(refusal) =
            operator_app_authority::refuse_paired_computer(route_context.as_ref())
        {
            return refusal;
        }
        // Register on the incoming route, before admission or a handler can
        // suspend. An earlier refusal or relay still counts as having arrived.
        let arrival = match (&request, &route_context) {
            (DecodedRequest::Tool(Ok(call)), Some(route)) => {
                match self.inner.tool_call_order.register(&ctx, route, call) {
                    Ok(arrival) => arrival,
                    Err(error) => return error_body_outcome(error),
                }
            }
            _ => None,
        };
        // Imports check their desktop stamp before the other route gates.
        if let Some(app) = import_run_app::Request::from_decoded(&request) {
            return app
                .serve(self, &state, route_context.as_ref(), ctx, connection)
                .await;
        }
        // A fork must not leave a display record or execute a tool as its parent session.
        if matches!(&request, DecodedRequest::Tool(Ok(call)) if call.fork_id_present) {
            return error_outcome("fork_calls_unsupported", FORK_CALL_REFUSAL);
        }
        let method_for_gate = request.method();
        if matches!(request, DecodedRequest::Tool(_))
            && method_for_gate == Some(prefrontal_core_module::inbox::chat::OP)
        {
            let refusal = prefrontal_core_module::inbox::chat::not_permitted();
            return tool_error_json(
                &refusal.code,
                refusal.message,
                json!({"code":"not_permitted"}),
            );
        }
        if let Some(outcome) = module_route_ops::serve_awaited_work(
            self,
            &state,
            route_context.as_ref(),
            method_for_gate,
            &body,
        )
        .await
        {
            return outcome;
        }
        // Worker sandbox-escape requests, like awaited work, come from a module
        // on the worker's own scope and apply their own admission.
        if let Some(outcome) = module_route_ops::serve_worker_escape(
            &state,
            route_context.as_ref(),
            method_for_gate,
            &body,
        )
        .await
        {
            return outcome;
        }
        // Awaited work applies its own scope rules; other calls on flow scopes use the flow allowlist.
        if let Some(method) = method_for_gate {
            if let Some(refusal) = flow_scope_refusal(route_context.as_ref(), method) {
                // The refusal is the same fact on both surfaces; only the envelope
                // differs, so a tool caller gets a tool error and everyone else the
                // management error frame with the same detail.
                return if matches!(request, DecodedRequest::Tool(_)) {
                    // A tool error is the tool surface's shape, so the code rides in
                    // the structured payload beside the detail a tool caller reads.
                    let mut structured = refusal.detail;
                    structured["code"] = json!(refusal.code);
                    tool_error_json(refusal.code, refusal.message, structured)
                } else {
                    HandlerOutcome::ErrorWithDetail {
                        code: refusal.code.to_string(),
                        message: refusal.message,
                        detail: refusal.detail,
                    }
                };
            }
        }

        let envelope = match request {
            DecodedRequest::Tool(call) => {
                if let Some(evidence) = state.breaker.as_ref() {
                    return breaker_tool_refusal(evidence);
                }
                if let Some(refusal) =
                    project_config_refusal(&state.manager, route_context.as_ref(), None).await
                {
                    if !route_context
                        .as_ref()
                        .and_then(|route| route.scope.as_ref())
                        .is_some_and(|scope| {
                            scope.kind == subc_protocol::scope::ScopeKind::Ephemeral
                        })
                    {
                        return tool_error_json(
                            refusal.token(),
                            refusal.message(),
                            json!({ "code": refusal.token() }),
                        );
                    }
                }
                let call = match call {
                    Ok(call) => call,
                    Err(error) => {
                        return tool_error_result(
                            "invalid_request",
                            format!("invalid tool_call request: {error}"),
                        )
                    }
                };
                let route = route_context.expect("checked above");
                let keepalive = tool_call_keepalive::sender(&ctx, &route);
                let held_for = match &arrival {
                    Some(arrival) if arrival.should_wait() => {
                        match arrival.wait_on_wire(&ctx, keepalive.as_deref()).await {
                            Ok(held_for) => held_for,
                            Err(outcome) => return outcome,
                        }
                    }
                    _ => std::time::Duration::ZERO,
                };
                // Construct the tool future on a separate frame so a worker
                // launch does not poll beneath its construction stack slot.
                let call = prefrontal_base::heap_future::heap_future(|| {
                    handle_tool_call(
                        ctx,
                        call,
                        body,
                        state,
                        route,
                        keepalive,
                        &self.inner.module_id,
                        &self.inner.connection_file_path,
                    )
                });
                return prefrontal_core_module::tool_wait_budget::with_hold(held_for, call).await;
            }
            DecodedRequest::Management(envelope) => envelope,
        };
        let chat_request_hash = envelope
            .as_ref()
            .ok()
            .filter(|envelope| envelope.method == prefrontal_core_module::inbox::chat::OP)
            .map(|_| request_body::chat_params_hash(&body));
        drop(body);
        let phone_attachment_method = envelope.as_ref().ok().and_then(|envelope| {
            operator_app_authority::phone_attachment_read(route_context.as_ref(), &envelope.method)
        });
        // The management operations live in their own function, entered through
        // a boxed future: a tool call then does not reserve their stack slots.
        let outcome = prefrontal_base::heap_future::heap_future(|| {
            self.handle_management_request(
                ctx,
                envelope,
                state,
                route_context,
                connection,
                chat_request_hash,
            )
        })
        .await;
        operator_app_authority::log_phone_attachment_refusal(phone_attachment_method, &outcome);
        outcome
    }
}

#[cfg(test)]
mod confirmation_push_route_tests;
#[cfg(test)]
mod tool_error_logging_tests;

mod campaign_ingress;
use campaign_ingress::finish_spec_refire;

mod owned_tool_admission;
mod tool_call_keepalive;
mod tool_call_order;
use owned_tool_admission::ToolCallEnvelope;

mod tool_call_dispatch;
use tool_call_dispatch::{handle_tool_call, log_tool_error};

/// A head's inbox and DND tools.
async fn handle_say_tool_call(
    state: &CoreState,
    route: &RouteContext,
    arguments: Value,
    call_key: &str,
    runner: Option<&str>,
    display: Option<cortexkit_role_tool_display::DisplayWrite>,
) -> HandlerOutcome {
    let project = route.caller_project_from_stamp_or_unstamped_route();
    let caller = prefrontal_core_module::say::Caller {
        scope: route.scope.as_ref(),
        call_key,
        session: &route.session,
        harness: &route.harness,
        runner,
        project_id: project.project_id,
        folder: project.folder,
        display,
    };
    json_response(
        state
            .manager
            .say_call(
                caller,
                arguments,
                now_ms() as i64,
                &state.manager.core_display_port(),
            )
            .await,
    )
}

/// A head's `review` tool. A worker route cannot call it, and the bound
/// session must resolve to one live head. A `request` writes
/// the review, then files its ask through `ask.record`, the path the `ask`
/// tool uses, so the ask lists, pushes and falls back to its default like
/// any other.
mod review_tool_runtime;
#[cfg(test)]
use review_tool_runtime::handle_review_tool_call;
use review_tool_runtime::handle_review_tool_call_controlled;

/// Write a requested review, then file its ask. If the ask can't be filed,
/// the review is removed again, so a review request never exists without
/// its ask.
struct FiledReviewRequest {
    /// The tool's result: the review and its ask.
    reply: Value,
    ask_params: Value,
    /// What `ask.record` replied.
    ask: Value,
}

fn file_review_request(
    store: &SharedStore,
    route_directory: &Path,
    prepared: prefrontal_core_module::reviews::tool::PreparedRequest,
) -> Result<FiledReviewRequest, prefrontal_core_module::reviews::ReviewError> {
    use prefrontal_core_module::reviews::ReviewError;
    let store_error = |error: String| ReviewError::new("store_error", error);
    let outcome = store.review_create(&prepared.review);
    prefrontal_core_module::reviews::collect_snapshot_garbage(store);
    let write = outcome
        .map_err(ReviewError::write_store)?
        .map_err(|_| store_error("the review could not be written".into()))?;
    let params = prepared.ask_params;
    let recorded = dispatch::record_review_request_ask(
        params.clone(),
        store,
        Some(route_directory),
        prepared.review.file_path.as_deref().map(Path::new),
    );
    let result = match recorded {
        Ok(result) => result,
        Err(error) => {
            if let Err(discard) =
                prefrontal_core_module::reviews::discard_unfiled(store, &write.review_id)
            {
                eprintln!(
                    "[reviews] review {} cleanup incomplete after ask filing failed: {}",
                    write.review_id, discard.message
                );
            }
            return Err(ReviewError::new(error.code, error.message));
        }
    };
    let ask_id = prepared
        .review
        .ask_request_id
        .as_deref()
        .unwrap_or_default();
    let attachments = result["request"]["attachments"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let artifact_count = attachments
        .iter()
        .filter(|attachment| attachment.get("artifactId").is_some())
        .count();
    eprintln!(
        "[reviews] filed review={} ask={} attachments={} bytes={} form={}",
        write.review_id,
        ask_id,
        attachments.len(),
        attachments
            .iter()
            .filter_map(|attachment| attachment["byteCount"].as_i64())
            .sum::<i64>(),
        if artifact_count == 0 {
            "inline"
        } else if artifact_count == attachments.len() {
            "artifact"
        } else {
            "inline+artifact"
        },
    );
    Ok(FiledReviewRequest {
        reply: json!({
            "review": write.review_id,
            "ask": prepared.review.ask_request_id,
        }),
        ask_params: params,
        ask: result,
    })
}

mod sidekick_route;
use sidekick_route::sidekick_tool_caller;
fn json_response(value: Value) -> HandlerOutcome {
    match serde_json::to_vec(&value) {
        Ok(body) => HandlerOutcome::Response(body),
        Err(error) => error_outcome("encode_failed", error.to_string()),
    }
}

/// The same carrier table guards management methods and tool-provider names,
/// including the Broca-only shell restriction on unscoped routes.
/// Bind authority comes from RouteContext, not the request body.
fn check_scoped_carrier_operation(
    state: &CoreState,
    route: Option<&RouteContext>,
    operation: &str,
    params: &Value,
) -> Result<(), subc_protocol::ErrorBody> {
    check_scoped_carrier_grant(state, route, operation, params)
}

fn check_scoped_carrier_grant(
    state: &CoreState,
    route: Option<&RouteContext>,
    operation: &str,
    params: &Value,
) -> Result<(), subc_protocol::ErrorBody> {
    use prefrontal_core_module::carrier_ops;
    let Some(route) = route else {
        return carrier_ops::check(None, None, &[], operation, params);
    };
    // A head adopted onto a runner: its runner module fetches the plan and
    // runs the plan's core tools under the head's scope. Other carriers on a
    // runner head (the host plugin, Entorhinal, Cerebellum) keep the general
    // table below.
    if let Some(result) = runner_head_admission::check_runner_head_grant(state, route, operation)? {
        return result;
    }
    if carrier_ops::needs_session_plan(operation) {
        if let Some(stamp) = route.scope.as_ref() {
            let row = state
                .store
                .session_scope_for_ref(&stamp.scope_ref)
                .map_err(|error| subc_protocol::ErrorBody::new("store_error", error.to_string()))?;
            let sidekick = match row.as_ref().filter(|row| {
                row.kind == prefrontal_core_store::session_scope::SessionScopeKind::Worker
                    && row.task_id.is_none()
            }) {
                Some(row) => state
                    .store
                    .sidekick_scope_binding(&row.scope_ref)
                    .map_err(|error| {
                        subc_protocol::ErrorBody::new("store_error", error.to_string())
                    })?
                    .is_some(),
                None => false,
            };
            // A sidekick map or explore session runs under a scope of its own,
            // which its tool calls carry and its codemode runs are opened
            // under. Its calls to core keep the access the same session has
            // unscoped: each of those tools serves only sidekick sessions core
            // registered.
            if sidekick {
                return carrier_ops::check(route.carrier.as_ref(), None, &[], operation, params);
            }
            // Taskless worker subjects use their own durable composition for
            // core tool checks.
            if let Some(session) = row
                .as_ref()
                .filter(|row| {
                    row.kind == prefrontal_core_store::session_scope::SessionScopeKind::Worker
                        && row.task_id.is_none()
                })
                .and_then(|row| row.bound_session.as_deref())
            {
                if let Some(composition) = state.manager.repository_session_composition(session) {
                    return carrier_ops::check_session_plan(
                        route.carrier.as_ref(),
                        &composition?,
                        operation,
                    );
                }
            }
        }
    }
    let rendering_carriers = if let Some(stamp) = route
        .scope
        .as_ref()
        .filter(|_| carrier_ops::needs_rendering_carriers(operation, params))
    {
        state
            .store
            .session_scope_for_ref(&stamp.scope_ref)
            .map_err(|error| subc_protocol::ErrorBody::new("store_error", error.to_string()))?
            .map(|row| {
                if carrier_ops::is_session_state_operation(operation)
                    || carrier_ops::is_session_authority_operation(operation)
                {
                    let mut carriers = session_state_carriers(&row);
                    carriers.extend(scope_rendering_carriers(&state.store, &row));
                    carriers
                } else {
                    scope_rendering_carriers(&state.store, &row)
                }
            })
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    carrier_ops::check(
        route.carrier.as_ref(),
        route.scope.as_ref(),
        &rendering_carriers,
        operation,
        params,
    )
}

/// An Error frame carrying `body` as it is, detail included.
fn catalog_refusal_outcome(
    refusal: prefrontal_core_module::catalog_generation::CatalogRefusal,
) -> HandlerOutcome {
    HandlerOutcome::ErrorWithDetail {
        code: refusal.code,
        message: refusal.message,
        detail: refusal.detail,
    }
}

fn catalog_session_agent(
    state: &CoreState,
    session: &str,
) -> Result<Option<String>, prefrontal_core_module::catalog_generation::CatalogRefusal> {
    use prefrontal_core_store::agent_registry::ResolveSessionAgent;
    match state.store.resolve_live_agent_id_by_session_id(session) {
        Ok(ResolveSessionAgent::Live(agent)) => Ok(Some(agent)),
        Ok(ResolveSessionAgent::NotFound) => Ok(None),
        Ok(ResolveSessionAgent::Ambiguous) => Err(
            prefrontal_core_module::catalog_generation::CatalogRefusal::named(
                "catalog_agent_ambiguous",
                json!({"session":session}),
            ),
        ),
        Err(error) => Err(
            prefrontal_core_module::catalog_generation::CatalogRefusal::named(
                "catalog_store_error",
                json!({"error":error.to_string()}),
            ),
        ),
    }
}

fn catalog_route_agent(
    state: &CoreState,
    route: &RouteContext,
) -> Result<Option<String>, prefrontal_core_module::catalog_generation::CatalogRefusal> {
    if let Some(agent) = route
        .scope
        .as_ref()
        .and_then(|scope| scope.attributes.agent_id.clone())
    {
        return Ok(Some(agent));
    }
    catalog_session_agent(state, &route.session)
}

fn project_required() -> subc_protocol::ErrorBody {
    subc_protocol::ErrorBody::new(
        "project_required",
        "This tool works on a project's files, and this session isn't bound to a project, so it can't run here.",
    )
}

fn error_body_outcome(body: subc_protocol::ErrorBody) -> HandlerOutcome {
    match body.detail {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code: body.code,
            message: body.message,
            detail,
        },
        None => error_outcome(body.code, body.message),
    }
}

/// The forwarding tools core serves now, read from the daemon catalog because
/// Cerebellum's descriptors are the source of the browser and computer schemas.
async fn forwarding_tools_now(
    state: &CoreState,
) -> Result<prefrontal_core_module::forwarding_provider::ServedTools, HandlerOutcome> {
    match state.manager.daemon_catalog_modules().await {
        Ok(modules) => Ok(
            prefrontal_core_module::forwarding_provider::ServedTools::from_catalog_modules(
                &modules,
            ),
        ),
        Err(error) => Err(error_outcome(
            "catalog_unavailable",
            format!(
                "prefrontal-core could not read the daemon catalog for its forwarding tools: {}",
                error.message
            ),
        )),
    }
}

/// `tool.catalog` on the tool route. A `system_text` item is served through
/// the scope gate (`forwarding_provider::system_text`), from the route's
/// attested carrier and scope stamp, core's own scope rows and the persona
/// resolution.
async fn handle_tool_catalog(
    state: &CoreState,
    route: &RouteContext,
    core_module_id: &str,
    arguments: &Value,
) -> HandlerOutcome {
    if sidekick_route::foreign_worker_owner(route).is_some() {
        return match sidekick_route::module_sidekick_catalog(state, route, arguments).await {
            Ok(answer) => json_response(answer),
            Err(error) => error_body_outcome(error),
        };
    }
    if arguments["params"].get("default_root").is_some() {
        return error_body_outcome(
            prefrontal_core_module::tool_provider_errors::invalid_request(
                prefrontal_core_module::forwarding_provider::SIDEKICK_DEFAULT_ROOT_FIELD,
                "params.default_root is only for sessions a module starts; it can't be set here.",
            ),
        );
    }
    if let Some(answer) = app_operation::quick_sessions::serve_catalog(state, route, arguments)
        .or_else(|| serve_repository_session_catalog(state, route, arguments))
    {
        return answer;
    }
    if let Some(answer) = serve_sidekick_lane_catalog(state, route, arguments) {
        return answer;
    }
    let served = match forwarding_tools_now(state).await {
        Ok(served) => served,
        Err(outcome) => return outcome,
    };
    serve_tool_catalog(state, route, core_module_id, arguments, &served)
}

/// Serve live tools and check the caller principal and scope for system text.
fn serve_tool_catalog(
    state: &CoreState,
    route: &RouteContext,
    core_module_id: &str,
    arguments: &Value,
    served: &prefrontal_core_module::forwarding_provider::ServedTools,
) -> HandlerOutcome {
    if let Some(answer) = serve_repository_session_catalog(state, route, arguments) {
        return answer;
    }
    if let Some(answer) = serve_sidekick_lane_catalog(state, route, arguments) {
        return answer;
    }
    // Only the adopted runner under the head's scope sees the runner-head preset.
    let requested = arguments.get("preset").and_then(Value::as_str);
    let offer_runner_head =
        requested.is_none() && matches!(route_runner_head_binding(state, route), Ok(Some(_)));
    let runner_head = if requested == Some(prefrontal_core_module::runner_head_tools::PRESET) {
        match route_runner_head_binding(state, route) {
            Ok(Some(binding)) => Some(binding),
            Ok(None) => {
                return error_body_outcome(prefrontal_core_module::tool_provider_errors::invalid_request(
                    "preset",
                    format!(
                        "prefrontal serves the {} preset only to a head's runner, under that head's scope",
                        prefrontal_core_module::runner_head_tools::PRESET
                    ),
                ))
            }
            Err(error) => return error_body_outcome(error),
        }
    } else {
        None
    };
    use prefrontal_core_module::forwarding_provider::system_text::TextFetch;
    let scope = |scope_ref: &str| {
        state
            .store
            .session_scope_for_ref(scope_ref)
            .map_err(|error| error.to_string())
    };
    let fetch = TextFetch {
        route: prefrontal_core_module::forwarding_provider::system_text::TextRoute {
            carrier: route.carrier.as_ref(),
            stamp: route.scope.as_ref(),
        },
        core_module_id,
        scope: &scope,
        rendering_carriers: &|row| scope_rendering_carriers(&state.store, row),
        source: state.manager.as_ref(),
    };
    // The persona resolution reads the store and renders templates
    // synchronously, so it runs off the async workers.
    let answer = || {
        let mut request = arguments.clone();
        if held_worker_asks::advertised(route) {
            request["digest_only"] = json!(false);
        }
        let configured;
        let served = if let Some(binding) = runner_head.as_ref() {
            let root = route
                .caller_project_from_stamp_or_unstamped_route()
                .folder
                .unwrap_or_else(|| Path::new(&binding.project_root));
            configured = state.manager.runner_head_route_tools(
                served,
                &mut request,
                &binding.agent_id,
                root,
            )?;
            &configured
        } else {
            served
        };
        prefrontal_core_module::forwarding_provider::answer_catalog_offering(
            &request,
            served,
            Some(&fetch),
            offer_runner_head,
        )
        .map(|answer| {
            if held_worker_asks::advertised(route) {
                prefrontal_core_module::forwarding_provider::held_worker_catalog(
                    answer,
                    arguments["digest_only"] == true,
                )
            } else {
                answer
            }
        })
    };
    let multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    let outcome = if multi_thread {
        tokio::task::block_in_place(answer)
    } else {
        answer()
    };
    match outcome {
        Ok(answer) => json_response(answer),
        Err(body) => error_body_outcome(body),
    }
}

/// Repository sessions serve frozen tools and role text only to their recorded
/// runner under the session's worker scope.
fn serve_repository_session_catalog(
    state: &CoreState,
    route: &RouteContext,
    arguments: &Value,
) -> Option<HandlerOutcome> {
    let session = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
    let answer =
        state
            .manager
            .repository_session_catalog(session, route.scope.as_ref(), arguments)?;
    let placement = state
        .store
        .transient_worker_placement(session)
        .ok()
        .flatten()
        .unwrap_or_default();
    if route.harness
        != prefrontal_core_module::llm_runner_consumer::tool_route_harness(&placement.harness)
        || !matches!(&route.carrier, Some(subc_protocol::Principal::Reserved { module_id }) if module_id == &placement.module)
    {
        return Some(error_outcome(
            "repository_session_carrier_mismatch",
            "this repository session belongs to a different runner or harness than the one the worker was placed on",
        ));
    }
    Some(match answer {
        Ok(answer) => json_response(answer),
        Err(error) => error_body_outcome(error),
    })
}

/// A sidekick session opened from a fetch plan answers `tool.catalog`
/// from the tools that plan froze. Other sessions use the ordinary catalog.
fn serve_sidekick_lane_catalog(
    state: &CoreState,
    route: &RouteContext,
    arguments: &Value,
) -> Option<HandlerOutcome> {
    let session = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
    if !session.starts_with("sidekick-") {
        return None;
    }
    state
        .manager
        .sidekick_lane_catalog(session, arguments)
        .map(|answer| match answer {
            Ok(answer) => json_response(answer),
            Err(error) => error_body_outcome(error),
        })
}

mod forwarding_tool_runtime;
use forwarding_tool_runtime::handle_forwarding_call;

async fn handle_module_edit_tool_call(
    route: RouteContext,
    call: ToolCallEnvelope,
) -> HandlerOutcome {
    let Some(folder) = route.caller_project_from_stamp_or_unstamped_route().folder else {
        return error_body_outcome(project_required());
    };
    let Some(arguments) = call.arguments.as_object() else {
        return tool_error_result("invalid_request", "edit arguments must be an object");
    };
    let file_path = match required_string(arguments, "filePath") {
        Ok(value) => value,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let old = match arguments.get("oldString").and_then(Value::as_str) {
        Some(value) => value.to_string(),
        None => return tool_error_result("invalid_request", "oldString is required for edit"),
    };
    let new = match arguments.get("newString").and_then(Value::as_str) {
        Some(value) => value.to_string(),
        None => return tool_error_result("invalid_request", "newString is required for edit"),
    };
    let path = match prefrontal_core_module::manager_runtime::tool_provider::resolve_worktree_path(
        folder, &file_path,
    ) {
        Ok(path) => path,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    use prefrontal_core_module::call_keepalive::blocking;
    let result = blocking::run_until_cancel(None, move || -> Result<String, String> {
        blocking::check().map_err(|error| error.to_string())?;
        let content = std::fs::read_to_string(&path)
            .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
        let matches = content.match_indices(&old).count();
        if matches != 1 {
            return Err(format!(
                "edit expected one match for oldString, found {matches}"
            ));
        }
        blocking::check().map_err(|error| error.to_string())?;
        std::fs::write(&path, content.replacen(&old, &new, 1))
            .map_err(|error| format!("cannot write {}: {error}", path.display()))?;
        Ok(format!("edited {}", path.display()))
    })
    .await;
    match result {
        Ok(Ok(message)) => tool_result(message, None, None),
        Ok(Err(message)) => tool_error_result("invalid_request", message),
        Err(error) => {
            tool_error_result("edit_worker_failed", format!("edit worker failed: {error}"))
        }
    }
}

mod legacy_bash;
#[cfg(test)]
use legacy_bash::handle_module_bash_tool_call;
use legacy_bash::handle_module_bash_tool_call_with_control;

async fn handle_ask_append_tool_call(
    state: Arc<CoreState>,
    route: &RouteContext,
    args: &serde_json::Map<String, Value>,
) -> HandlerOutcome {
    let request_id = args
        .get("request_id")
        .or_else(|| args.get("requestID"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let Some(request_id) = request_id else {
        return tool_error_result("invalid_request", "request_id is required for ask append");
    };
    // Only the session that filed the ask may add context to it: otherwise any
    // local caller that learns another task's pending request id could rewrite
    // the context the operator reads before answering. The caller is the
    // route's bound session, never an argument. This runs before every other
    // store read so a missing id and a foreign id get the same refusal.
    match state.store.get(request_id) {
        Ok(Some(ask))
            if prefrontal_core_module::broca_ask::session_is_asker(&ask, &route.session) => {}
        Ok(_) => return ask_not_owner_refusal(),
        Err(error) => {
            return tool_error_result("store_error", format!("could not read ask: {error}"))
        }
    }
    let text = match required_string(args, "text") {
        Ok(value) => value,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let parsed_attachments = match parse_tool_attachments(args) {
        Ok(value) => value,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let existing_bytes = match state.store.ask_attachment_total_bytes(request_id) {
        Ok(Some(value)) => value,
        Ok(None) => return tool_error_result("ask_not_found", "ask not found"),
        Err(error) => {
            return tool_error_result(
                "store_error",
                format!("could not read ask attachments: {error}"),
            )
        }
    };
    let added_bytes: i64 = parsed_attachments
        .inline
        .iter()
        .map(|attachment| attachment.byte_count)
        .sum();
    if existing_bytes.saturating_add(added_bytes) > ASK_ATTACHMENT_TOTAL_BYTES {
        return tool_error_result(
            "ask_attachments_too_large",
            format!(
                "ask attachments exceed the total limit of {ASK_ATTACHMENT_TOTAL_BYTES} raw bytes"
            ),
        );
    }
    let (attachments, artifact_plan) =
        match plan_tool_artifacts(state.as_ref(), route, parsed_attachments) {
            Ok(value) => value,
            Err(error) => return tool_error_result(error.code, error.message),
        };
    // The duplicate check runs before the store write mints anything; the
    // write's own transaction still rolls back every mint if it fails later.
    let written = write_with_tool_artifacts(state.as_ref(), &artifact_plan, |associations| {
        for association in &associations {
            let prefrontal_core_store::ArtifactAssociation::Existing(artifact_id) = association
            else {
                continue;
            };
            match state.store.ask_has_artifact(request_id, artifact_id) {
                Ok(true) => {
                    return Err(tool_error_result("ask_artifact_duplicate", format!(
                        "artifact {artifact_id} failed the duplicate-association check for ask {request_id}"
                    )))
                }
                Ok(false) => {}
                Err(error) => {
                    return Err(tool_error_result("store_error", format!(
                        "could not read ask artifacts: {error}"
                    )))
                }
            }
        }
        state
            .store
            .append_ask_context_with_associations(
                request_id,
                &text,
                &attachments,
                &associations,
                ASK_ATTACHMENT_TOTAL_BYTES,
                now_ms() as i64,
            )
            .map_err(|error| match error {
                // A refusal is a decision about the ask, not a storage failure:
                // report its code and sentence, such as an ask that was already
                // answered.
                prefrontal_core_store::AskWriteError::Refused(refusal) => tool_error_json(
                    refusal.code,
                    refusal.to_string(),
                    json!({ "code": refusal.code }),
                ),
                error => tool_error_result(
                    "store_error",
                    format!("could not append ask context: {error}"),
                ),
            })
    });
    match written {
        Ok(Ok((thread, artifact_ids))) => {
            let minted_ids = &artifact_ids[artifact_plan.artifact_ids.len()..];
            let refresh = prefrontal_core_module::ask_attachment_refresh::refresh(
                &state.store,
                request_id,
                &route.session,
                prefrontal_core_module::artifacts_v2::caller_from_route(
                    &state.store,
                    Some(&route.session),
                    route
                        .caller_project_from_stamp_or_unstamped_route()
                        .project_id,
                ),
                &artifact_ids,
                now_ms() as i64,
            );
            let pointers = match state.store.ask_artifact_pointers(request_id) {
                Ok(pointers) => pointers,
                Err(error) => {
                    return tool_error_result(
                        "store_error",
                        format!("could not read ask artifacts: {error}"),
                    )
                }
            };
            let mut result = json!({
                "requestID": request_id,
                "thread": thread,
                "attachments": pointers,
            });
            prefrontal_core_module::ask_attachment_refresh::add_to_reply(&mut result, refresh);
            if !minted_ids.is_empty() {
                result["artifact_ids"] = json!(minted_ids);
                if minted_ids.len() == 1 {
                    result["artifact_id"] = json!(minted_ids[0]);
                }
                for artifact_id in minted_ids {
                    if let Ok(Some(record)) = state.store.artifact(artifact_id) {
                        state.manager.emit_artifact_created(&route.session, &record);
                    }
                }
            }
            maybe_push_ask_transition(
                &state,
                "ask.append_context",
                &json!({ "requestID": request_id }),
                &result,
            );
            tool_success_record(result)
        }
        Ok(Err(outcome)) => outcome,
        Err(error) => tool_error_result(error.code, error.message),
    }
}

/// One refusal for an ask the caller did not file and for an id that does not
/// exist, so the reply never says whether another task's request is live.
fn ask_not_owner_refusal() -> HandlerOutcome {
    use prefrontal_core_module::broca_ask::ASK_NOT_OWNER;
    tool_error_json(
        ASK_NOT_OWNER,
        format!("{ASK_NOT_OWNER}: only the session that filed an ask may append to it"),
        json!({ "code": ASK_NOT_OWNER }),
    )
}

async fn handle_ask_tool_call(
    ctx: RequestCtx,
    state: Arc<CoreState>,
    route: RouteContext,
    call: ToolCallEnvelope,
    keepalive: Option<Arc<dyn prefrontal_core_module::call_keepalive::Keepalive>>,
) -> HandlerOutcome {
    let fallback_tool_call_id = wire_tool_call_fallback_id(ctx.route_handle(), ctx.corr());
    handle_ask_tool_call_until_cancelled(
        state,
        route,
        call,
        fallback_tool_call_id,
        prefrontal_core_module::tool_wait_budget::remaining(
            prefrontal_core_module::broca_ask::TOOL_WAIT_LIMIT,
        ),
        keepalive.as_deref(),
        ctx.cancelled(),
    )
    .await
}

async fn handle_ask_tool_call_until_cancelled(
    state: Arc<CoreState>,
    route: RouteContext,
    call: ToolCallEnvelope,
    fallback_tool_call_id: String,
    wait_limit: std::time::Duration,
    keepalive: Option<&dyn prefrontal_core_module::call_keepalive::Keepalive>,
    cancelled: impl std::future::Future<Output = ()>,
) -> HandlerOutcome {
    if held_worker_asks::negotiated(&route) {
        // A route closing is not a durable cancellation of the carrier's call.
        // Only tool.withdraw releases provider custody after the hold is recorded.
        return handle_ask_tool_call_with_fallback_id(
            state,
            route,
            call,
            fallback_tool_call_id,
            wait_limit,
            keepalive,
        )
        .await;
    }
    tokio::select! {
        biased;
        _ = cancelled => tool_error_result("ask_cancelled", "ask was canceled."),
        result = handle_ask_tool_call_with_fallback_id(state, route, call, fallback_tool_call_id, wait_limit, keepalive) => result,
    }
}

async fn handle_ask_tool_call_with_fallback_id(
    state: Arc<CoreState>,
    route: RouteContext,
    call: ToolCallEnvelope,
    fallback_tool_call_id: String,
    wait_limit: std::time::Duration,
    keepalive: Option<&dyn prefrontal_core_module::call_keepalive::Keepalive>,
) -> HandlerOutcome {
    let Some(args) = call.arguments.as_object() else {
        return tool_error_result("invalid_request", "ask arguments must be a JSON object");
    };

    match optional_string(args, "action") {
        Ok(Some(value)) if value == "append" => {
            return handle_ask_append_tool_call(state, &route, args).await
        }
        Ok(Some(value)) if value == "create" => {}
        Ok(Some(_)) => {
            return tool_error_result("invalid_request", "action must be create or append")
        }
        Ok(None) => {}
        Err(message) => return tool_error_result("invalid_request", message),
    }

    let question = match required_string(args, "question") {
        Ok(question) => question,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let context = match optional_string(args, "context") {
        Ok(v) => v,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let why_it_matters = match optional_string(args, "why_it_matters") {
        Ok(v) => v,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let urgency = match optional_string(args, "urgency") {
        Ok(Some(value)) => match value.as_str() {
            "low" => AskUrgency::Low,
            "normal" => AskUrgency::Normal,
            "high" => AskUrgency::High,
            _ => {
                return tool_error_result(
                    "invalid_request",
                    "urgency must be one of: low, normal, high",
                )
            }
        },
        Ok(None) => AskUrgency::Normal,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let options = match parse_options(args.get("options")) {
        Ok(v) => v,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let parsed_attachments = match parse_tool_attachments(args) {
        Ok(v) => v,
        Err(message) => return tool_error_result("invalid_request", message),
    };

    let tool_call_id = call
        .tool_call_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
        .map(str::trim)
        .map(str::to_string)
        .or_else(|| {
            args.get("tool_call_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
        })
        .unwrap_or(fallback_tool_call_id);
    // Broca opens a worker's tool routes under its bound session, `alfonso:<task>`,
    // while the task and every ask it records are keyed by the bare session. The
    // request id is derived from the bare form too, so a replayed call gets the
    // same id whichever spelling the route carries.
    let asker_session =
        prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
    let hold = match held_worker_asks::hold(&route, call.call_key.as_deref()) {
        Ok(hold) => hold,
        Err(error) => return error,
    };
    let request_id = match &hold {
        Some(hold) => deterministic_tool_ask_request_id(
            prefrontal_core_store::held_worker_ask::BROCA,
            hold.call_key,
        ),
        None => deterministic_tool_ask_request_id(asker_session, &tool_call_id),
    };

    let _delivery_guard = if hold.is_some() {
        state
            .manager
            .inbox
            .lock_broca_ask_delivery(&request_id)
            .await
    } else if let Some(guard) = state.manager.inbox.try_lock_broca_ask_delivery(&request_id) {
        guard
    } else {
        return ask_waiting_reply(&request_id);
    };

    // A Broca worker's dispatch is recorded under Broca's call key before the ask is
    // created, so a run interrupted with this call in doubt can be told it reached core.
    if is_worker_runner_route(&route) {
        if let Some(call_key) = call
            .call_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
        {
            if let Err(error) = state.store.admit_worker_tool_call(
                asker_session,
                call_key,
                Some(&tool_call_id),
                "ask",
                &request_id,
                now_ms() as i64,
            ) {
                return tool_error_result(
                    "store_error",
                    format!("could not record the ask call, so it was not created: {error}"),
                );
            }
        }
    }

    match state.store.get(&request_id) {
        Ok(Some(_)) => {
            return if hold.is_some() {
                held_worker_asks::reply()
            } else {
                finish_broca_ask(&state, &request_id, wait_limit, json!({}), keepalive).await
            }
        }
        Ok(None) => {}
        Err(e) => {
            return tool_error_result("store_error", format!("could not check existing ask: {e}"))
        }
    }

    let task = match state.store.get_task_by_session(asker_session) {
        Ok(Some(task)) => task,
        Ok(None) => {
            return tool_error_result(
                "ask_managed_task_required",
                format!(
                    "ask is only available from a managed background task session: {}",
                    route.session
                ),
            )
        }
        Err(e) => {
            return tool_error_result(
                "store_error",
                format!("could not resolve asking session: {e}"),
            )
        }
    };
    let task_state = task
        .task_state
        .as_deref()
        .unwrap_or(task.status_snapshot.as_str());
    if task_state != "running" {
        return tool_error_result(
            "ask_task_not_running",
            format!(
                "ask requires a running background task: {} is {task_state}",
                task.background_task_id
            ),
        );
    }
    if !prefrontal_core::manager::WorkerSubstrate::parse(task.substrate.as_deref())
        .is_some_and(|substrate| substrate.is_llm_runner())
    {
        return tool_error_result(
            "ask_substrate_unsupported",
            "ask ToolProvider calls are only available to llm-runner substrate tasks",
        );
    }
    // A task may hold only one unanswered blocking question to its parent (the
    // ask_requests_one_active_per_task index enforces it). A worker may re-ask
    // after a bounded wait expires. Point it at the existing question instead
    // of failing the insert or waking the parent a second time.
    match state.store.get_active_for_task(&task.background_task_id) {
        Ok(Some(open)) => return already_open_ask_reply(&open),
        Ok(None) => {}
        Err(e) => {
            return tool_error_result("store_error", format!("could not check open asks: {e}"))
        }
    }
    match state
        .store
        .resumed_tool_permission_steer(&task.background_task_id)
    {
        Ok(Some((id, steer))) => return resumed_permission_ask_reply(&id, &steer),
        Ok(None) => {}
        Err(e) => {
            return tool_error_result(
                "store_error",
                format!("could not check permission steer: {e}"),
            )
        }
    }

    let (attachments, artifact_plan) =
        match plan_tool_artifacts(state.as_ref(), &route, parsed_attachments) {
            Ok(value) => value,
            Err(error) => return tool_error_result(error.code, error.message),
        };

    let input = RecordAskInput {
        request_id: Some(request_id.clone()),
        recipient_kind: AskRecipientKind::ParentSession,
        // The bare session: answer delivery prompts this session and the
        // completion gate matches pending asks against the task's session.
        asker_session_id: asker_session.to_string(),
        task_id: Some(task.background_task_id.clone()),
        parent_session_id: task.parent_session_id.clone(),
        owner_instance_id: Some(BROCA_SUBSTRATE_OWNER.to_string()),
        question,
        context,
        why_it_matters,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options,
        answer_kind: None,
        urgency: Some(urgency),
        blocking: Some(true),
        asked_at: Some(now_ms() as i64),
    };

    // Staged uploads are minted inside the ask's own transaction: if the insert
    // loses to a concurrent question for this task, no artifact is left behind
    // and the uploads stay committed for the retry.
    let recorded = match write_with_tool_artifacts(state.as_ref(), &artifact_plan, |associations| {
        if let Some(hold) = &hold {
            return state.store.record_held_worker_ask(
                &input,
                &attachments,
                &associations,
                ASK_ATTACHMENT_TOTAL_BYTES,
                hold,
            );
        }
        state.store.record_with_attachments_and_associations(
            &input,
            &attachments,
            &associations,
            ASK_ATTACHMENT_TOTAL_BYTES,
        )
    }) {
        Ok(recorded) => recorded,
        Err(error) => return tool_error_result(error.code, error.message),
    };
    match recorded {
        Ok((_, artifact_ids)) => {
            let minted_ids = &artifact_ids[artifact_plan.artifact_ids.len()..];
            if let Some(scope) = &route.scope {
                if let Some(head) = state.manager.plain_ask_head_agent(scope).await {
                    let _ = state.store.bind_ask_head_agent(&request_id, &head);
                }
            }
            let manager = Arc::clone(&state.manager);
            let wake_request_id = request_id.clone();
            tokio::spawn(async move {
                dispatch_parent_wake_with(
                    wake_request_id.clone(),
                    || async {
                        manager
                            .wake_parent_for_ask(json!({ "requestId": wake_request_id }))
                            .await
                            .map_err(|error| format!("{}: {}", error.code, error.message))
                    },
                    |message| eprintln!("{message}"),
                )
                .await;
            });
            let mut result = json!({});
            if !minted_ids.is_empty() {
                result["artifact_ids"] = json!(minted_ids);
                if minted_ids.len() == 1 {
                    result["artifact_id"] = json!(minted_ids[0]);
                }
                for artifact_id in minted_ids {
                    if let Ok(Some(record)) = state.store.artifact(artifact_id) {
                        state.manager.emit_artifact_created(&route.session, &record);
                    }
                }
            }
            if hold.is_some() {
                held_worker_asks::reply()
            } else {
                finish_broca_ask(&state, &request_id, wait_limit, result, keepalive).await
            }
        }
        Err(e) => match state.store.get(&request_id) {
            Ok(Some(_)) => {
                if hold.is_some() {
                    held_worker_asks::reply()
                } else {
                    finish_broca_ask(&state, &request_id, wait_limit, json!({}), keepalive).await
                }
            }
            // A concurrent ask for the same task won the one-open-question index
            // between the check above and this insert: report that question too.
            _ => match state.store.get_active_for_task(&task.background_task_id) {
                Ok(Some(open)) => already_open_ask_reply(&open),
                _ => tool_error_result("store_error", format!("could not record ask: {e}")),
            },
        },
    }
}

async fn dispatch_parent_wake_with<F, Fut, E, L>(request_id: String, dispatch: F, log: L)
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<Value, E>>,
    E: fmt::Display,
    L: FnOnce(String),
{
    if let Err(error) = dispatch().await {
        log(format!(
            "[ask] parent wake dispatch failed for request {request_id}: {error}"
        ));
    }
}

#[cfg(test)]
mod ask_parent_wake_visibility_tests {
    use super::dispatch_parent_wake_with;
    use serde_json::Value;

    #[tokio::test]
    async fn failed_parent_wake_dispatch_is_reported_with_request_and_error() {
        let mut reported = None;
        dispatch_parent_wake_with(
            "ask-123".to_string(),
            || async { Err::<Value, _>("manager unavailable") },
            |message| reported = Some(message),
        )
        .await;

        assert_eq!(
            reported.as_deref(),
            Some("[ask] parent wake dispatch failed for request ask-123: manager unavailable")
        );
    }
}

async fn finish_broca_ask(
    state: &CoreState,
    request_id: &str,
    wait_limit: std::time::Duration,
    metadata: Value,
    keepalive: Option<&dyn prefrontal_core_module::call_keepalive::Keepalive>,
) -> HandlerOutcome {
    use prefrontal_core_module::broca_ask::WaitOutcome;
    match state.manager.wait_for_broca_ask_with_keepalive(request_id, wait_limit, keepalive).await {
        Ok(WaitOutcome::Answer(answer)) => {
            json_response(prefrontal_core_store::held_worker_ask::answer_result(request_id, &answer, metadata))
        }
        Ok(WaitOutcome::Cancelled) => json_response(prefrontal_core_store::held_worker_ask::cancelled_result()),
        Ok(WaitOutcome::StillWaiting) => ask_waiting_reply(request_id),
        Ok(WaitOutcome::MessageDelivery) => tool_success_text(
            format!("The answer to {request_id} is already being delivered or was delivered. Do not ask again; continue only from that answer."),
            json!({"request_id": request_id, "status": "message_delivery"}),
        ),
        Err(error) => tool_error_result("ask_wait_failed", format!("could not wait for ask: {error}")),
    }
}

fn ask_waiting_reply(request_id: &str) -> HandlerOutcome {
    tool_success_text(
        format!("Still waiting for the answer to {request_id}. The held call's wait window has ended, and your ask stays open. Do not ask again. End your turn now; the answer arrives as your next message and starts a new turn."),
        json!({"parked": true, "request_id": request_id, "status": "still_waiting"}),
    )
}

/// Non-error reply for an ask made while the task already has an unanswered
/// question to its parent: names that question and tells the worker to wait for
/// its answer rather than asking again.
fn already_open_ask_reply(open: &AskRequest) -> HandlerOutcome {
    let note = format!(
        "You already have an open question to your parent ({id}): {question:?}. Only one can be \
         open at a time. Do not ask again. Its answer arrives on the held call or as your next message; end your turn now and continue \
         when it arrives. If this is a different question, include it in your reply after the \
         answer.",
        id = open.request_id,
        question = open.question,
    );
    // The model reads the note as text; the fields stay in structuredContent
    // for programs and tests.
    tool_success_text(
        note.clone(),
        json!({
            "parked": true,
            "request_id": open.request_id,
            "already_open": true,
            "note": note,
        }),
    )
}

/// An unanswered permission decision does not re-park a worker after its parent
/// agent restarted it to work around the refused call. The parent's instruction
/// to continue does not grant the refused access.
fn resumed_permission_ask_reply(id: &str, steer: &str) -> HandlerOutcome {
    let note = format!(
        "Permission ask {id} is still open, but your head has steered you to continue: {steer:?}. \
         Follow that steer and continue without the refused permission. Do not wait for this \
         permission ask or ask it again. The steer does not grant access; only Cingulate can settle the decision."
    );
    tool_success_text(
        note.clone(),
        json!({
            "parked": false,
            "request_id": id,
            "already_open": true,
            "status": "head_steered",
            "steer": steer,
            "note": note,
        }),
    )
}

fn handle_emit_section_tool_call(
    ctx: RequestCtx,
    state: Arc<CoreState>,
    route: RouteContext,
    call: ToolCallEnvelope,
) -> HandlerOutcome {
    let Some(args) = call.arguments.as_object() else {
        return tool_error_result(
            "invalid_request",
            "emit_section arguments must be a JSON object",
        );
    };
    if let Some(field) = args
        .keys()
        .find(|field| !matches!(field.as_str(), "section_name" | "body"))
    {
        return tool_error_result(
            "invalid_request",
            format!("unknown field '{field}' for emit_section; use only section_name and body"),
        );
    }
    let section_name = match required_string(args, "section_name") {
        Ok(value) => value,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    let body = match required_string(args, "body") {
        Ok(value) => value,
        Err(message) => return tool_error_result("invalid_request", message),
    };
    // Broca does not carry a tool_call_id on every provider path (a round-2 opus merge
    // lost all five section bodies to a strict requirement here). The id only keys
    // retry dedup, so a missing one falls back to the wire call identity.
    // Content-identical replays still fold to one emission.
    let tool_call_id = match call.tool_call_id.filter(|id| !id.trim().is_empty()) {
        Some(id) => id,
        None => {
            // Recorded on every firing: once the producer emits the id this line
            // must go silent, and a fallback that keeps firing is the report.
            let derived = wire_tool_call_fallback_id(ctx.route_handle(), ctx.corr());
            eprintln!(
                "[spec] emit_section tool_call_id absent on the wire; derived {derived} for session {}",
                route.session
            );
            derived
        }
    };
    match state.manager.campaign().emit_spec_section_for_tool_call(
        state.manager.campaign_ports(),
        &route.session,
        Some(&tool_call_id),
        &section_name,
        &body,
    ) {
        Ok(call_count) => emit_section_success(&section_name, call_count),
        Err(error) => tool_error_result(error.code, format!("{}: {}", error.code, error.message)),
    }
}

async fn handle_record_evidence_tool_call(
    state: Arc<CoreState>,
    route: RouteContext,
    call: ToolCallEnvelope,
) -> HandlerOutcome {
    let kind = {
        let Some(args) = call.arguments.as_object() else {
            return tool_error_result(
                "invalid_request",
                "record_evidence arguments must be a JSON object",
            );
        };
        let Some(kind) = args.get("kind").and_then(Value::as_str) else {
            return tool_error_result(
                "invalid_request",
                format!(
                    "record_evidence requires a string kind; use one of: {}",
                    EVIDENCE_KIND_NAMES.join(", ")
                ),
            );
        };
        if !EVIDENCE_KIND_NAMES.contains(&kind) {
            return tool_error_result("invalid_request", format!(
                "unknown evidence kind '{kind}'. Use one of: {}. There is intentionally no finding, hypothesis, or summary kind; record only source-backed evidence.",
                EVIDENCE_KIND_NAMES.join(", ")
            ));
        }
        let allowed = record_evidence_allowed_fields(kind);
        if let Some(field) = args.keys().find(|field| !allowed.contains(&field.as_str())) {
            return tool_error_result("invalid_request", format!(
                "unknown field '{field}' for {kind} evidence. Use only this kind's schema fields; conclusions and hypotheses have no field on purpose."
            ));
        }
        kind.to_string()
    };

    if evidence_value_contains_canary(&call.arguments) {
        let rejection_count = match state
            .manager
            .campaign().reject_canary_evidence_for_tool_call(state
            .manager
            .campaign_ports(), &route.session, call.tool_call_id.as_deref())
        {
            Ok(count) => count,
            Err(EvidenceRuntimeError::NoActiveGather(_)) => {
                return tool_error_result("no_active_gather", format!(
                    "no active gather for this session: {}. Start or register a gather before calling record_evidence; otherwise the evidence package has nowhere to store this unit.",
                    route.session
                ))
            }
            Err(error @ (EvidenceRuntimeError::Invalid(_) | EvidenceRuntimeError::OutsideFrozenExcerpt { .. } | EvidenceRuntimeError::ExcludedPath(_))) => return tool_error_result(error.caller_code(), error.to_string()),
            Err(EvidenceRuntimeError::Store(error)) => {
                return tool_error_result("store_error", format!("could not count canary rejection: {error}"))
            }
        };
        return tool_error_json(
            "canary_rejected",
            "record_evidence rejected an example canary string from the system prompt; reread real tool output and record only repository evidence.",
            json!({ "code": "canary_rejected", "canaryRejections": rejection_count }),
        );
    }

    let mut arguments = call.arguments;
    // Weak models sometimes double-encode nested objects as JSON strings
    // ("source": "{\"tool\": ...}"). Unwrap one level before decoding.
    if let Some(obj) = arguments.as_object_mut() {
        for key in ["source", "from", "to"] {
            if let Some(serde_json::Value::String(raw)) = obj.get(key) {
                if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw) {
                    if parsed.is_object() {
                        obj.insert(key.to_string(), parsed);
                    }
                }
            }
        }
    }
    let draft: EvidenceUnitDraft = match serde_json::from_value(arguments) {
        Ok(draft) => draft,
        Err(error) => {
            // Weak models loop on descriptive rejections; a fill-the-blank resend shape
            // closes the correction loop in one step instead of six.
            return tool_error_result("invalid_request", format!(
                "invalid {kind} evidence unit: {error}. Resend with this exact shape (fill the <...> values): {}",
                evidence_resend_shape(&kind)
            ));
        }
    };

    match state
        .manager
        .campaign().record_evidence_for_tool_call(state
        .manager
        .campaign_ports(), &route.session, call.tool_call_id.as_deref(), draft)
    {
        Ok(recorded) => record_evidence_success(&recorded),
        Err(EvidenceRuntimeError::NoActiveGather(_)) => tool_error_result("no_active_gather", format!(
            "no active gather for this session: {}. Start or register a gather before calling record_evidence; otherwise the evidence package has nowhere to store this unit.",
            route.session
        )),
        Err(EvidenceRuntimeError::Store(error)) => tool_error_result("store_error", format!(
            "record_evidence rejected the unit: {error}. Fix the unit and call record_evidence again; anything not recorded does not exist in the evidence package."
        )),
        Err(error @ (EvidenceRuntimeError::Invalid(_) | EvidenceRuntimeError::OutsideFrozenExcerpt { .. } | EvidenceRuntimeError::ExcludedPath(_))) => tool_error_result(error.caller_code(), error.to_string()),
    }
}

fn evidence_value_contains_canary(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains("example/CANARY-do-not-emit.rs"),
        Value::Array(items) => items.iter().any(evidence_value_contains_canary),
        Value::Object(map) => map.values().any(evidence_value_contains_canary),
        _ => false,
    }
}

fn deterministic_tool_ask_request_id(session: &str, tool_call_id: &str) -> String {
    format!(
        "ask_tool_{}",
        sha256_hex16(&format!("{session}:{tool_call_id}"))
    )
}

fn wire_tool_call_fallback_id(route_handle: RouteHandle, correlation: impl fmt::Display) -> String {
    wire_tool_call_fallback_id_with_route_identity(&route_handle, route_handle.channel, correlation)
}

fn wire_tool_call_fallback_id_with_route_identity(
    route_identity: &impl std::hash::Hash,
    channel: impl fmt::Display,
    correlation: impl fmt::Display,
) -> String {
    // The RouteHandle hash includes the daemon-issued connection token, so
    // fallback IDs distinguish connections while remaining the same when a
    // message is retransmitted on the same connection.
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(route_identity, &mut hasher);
    format!(
        "wire-{channel}-{correlation}-{:016x}",
        std::hash::Hasher::finish(&hasher)
    )
}

#[cfg(test)]
mod wire_tool_call_fallback_id_tests {
    use super::wire_tool_call_fallback_id_with_route_identity;

    #[test]
    fn omitted_tool_ids_are_stable_within_connection_and_distinct_across_epochs() {
        #[derive(Hash)]
        struct RouteIdentity {
            channel: u64,
            connection_token: u64,
        }

        let first_connection = RouteIdentity {
            channel: 7,
            connection_token: 101,
        };
        let next_connection = RouteIdentity {
            channel: 7,
            connection_token: 102,
        };
        let first = wire_tool_call_fallback_id_with_route_identity(&first_connection, 7, 42);
        let retry = wire_tool_call_fallback_id_with_route_identity(&first_connection, 7, 42);
        let after_reconnect =
            wire_tool_call_fallback_id_with_route_identity(&next_connection, 7, 42);

        assert_eq!(first, retry);
        assert_ne!(first, after_reconnect);
        assert!(first.starts_with("wire-7-42-"));
        assert!(after_reconnect.starts_with("wire-7-42-"));
    }
}

fn required_string(args: &serde_json::Map<String, Value>, key: &str) -> Result<String, String> {
    match optional_string(args, key)? {
        Some(value) => Ok(value),
        None => Err(format!("{key} is required")),
    }
}

fn optional_string(
    args: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Some(_) => Err(format!("{key} must be a string")),
    }
}

#[derive(Debug, Default)]
struct ParsedToolAttachments {
    inline: Vec<AskAttachment>,
    staged: Vec<dispatch::StagedAskAttachment>,
    artifact_ids: Vec<String>,
}

/// The ask tool's rules for reading `attachments`. Unlike the `ask.*`
/// management operations it refuses `null`, refuses a staged upload named
/// twice, and refuses an over-limit inline total while parsing.
const TOOL_ATTACHMENT_RULES: dispatch::AskAttachmentRules = dispatch::AskAttachmentRules {
    null_is_absent: false,
    refuse_duplicate_staged: true,
    inline_total_cap: Some(ASK_ATTACHMENT_TOTAL_BYTES),
};

/// The ask tool's sentence for a refused attachment field. Only the missing
/// title and mime wording differs from the management operations.
fn tool_attachment_error(error: dispatch::AskAttachmentError) -> String {
    match error {
        dispatch::AskAttachmentError::MissingTitle => {
            "each attachment requires a non-empty title".to_string()
        }
        dispatch::AskAttachmentError::MissingMime => {
            "each attachment requires a non-empty mime".to_string()
        }
        other => other.to_string(),
    }
}

fn parse_tool_attachments(
    args: &serde_json::Map<String, Value>,
) -> Result<ParsedToolAttachments, String> {
    let artifact_ids = dispatch::parse_ask_artifact_ids(args.get("artifact_ids"))
        .map_err(tool_attachment_error)?;
    let attachments =
        dispatch::parse_ask_attachments(args.get("attachments"), TOOL_ATTACHMENT_RULES)
            .map_err(tool_attachment_error)?;
    Ok(ParsedToolAttachments {
        inline: attachments.inline,
        staged: attachments.staged,
        artifact_ids,
    })
}

/// Planned artifact associations for an ask. Referenced and inline-file artifacts
/// already exist; staged uploads are minted only inside the ask write itself.
struct ToolArtifactPlan {
    caller: Option<prefrontal_core_module::artifacts_v2::ArtifactCaller>,
    artifact_ids: Vec<String>,
    staged: Vec<prefrontal_core_module::artifacts_v2::StagedAdoption>,
}

fn worker_ask_inline_owner(
    state: &CoreState,
    route: &RouteContext,
) -> Option<prefrontal_core_module::artifacts_v2::ArtifactCaller> {
    let scoped_broca = held_worker_asks::advertised(route)
        && route
            .scope
            .as_ref()
            .is_some_and(|stamp| stamp.kind == subc_protocol::scope::ScopeKind::Worker);
    if !is_worker_runner_route(route) && !scoped_broca {
        return None;
    }
    let session = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(&route.session);
    let task = state.store.get_task_by_session(session).ok()??;
    if !prefrontal_core::manager::WorkerSubstrate::parse(task.substrate.as_deref())
        .is_some_and(|substrate| substrate.is_llm_runner())
    {
        return None;
    }
    let parent = task.parent_session_id.as_deref()?;
    prefrontal_core_module::head_directory::HeadDirectory::resolve_head(
        state.store.as_ref(),
        parent,
    )
    .ok()?;
    prefrontal_core_module::artifacts_v2::owner_from_session(state.store.as_ref(), Some(parent))
        .ok()
}

fn plan_tool_artifacts(
    state: &CoreState,
    route: &RouteContext,
    parsed: ParsedToolAttachments,
) -> Result<
    (Vec<AskAttachment>, ToolArtifactPlan),
    prefrontal_core_module::artifacts_v2::ArtifactOpError,
> {
    if parsed.artifact_ids.is_empty() && parsed.staged.is_empty() && parsed.inline.is_empty() {
        return Ok((
            parsed.inline,
            ToolArtifactPlan {
                caller: None,
                artifact_ids: Vec::new(),
                staged: Vec::new(),
            },
        ));
    }
    let caller = prefrontal_core_module::artifacts_v2::caller_from_route(
        state.store.as_ref(),
        Some(&route.session),
        route
            .caller_project_from_stamp_or_unstamped_route()
            .project_id,
    )
    .or_else(|error| {
        // A live head in the managed task's parent session may own new inline
        // files, but cannot authorize existing artifacts or staged uploads for
        // the worker.
        if error.code == "artifact_identity_required"
            && parsed.artifact_ids.is_empty()
            && parsed.staged.is_empty()
        {
            if let Some(owner) = worker_ask_inline_owner(state, route) {
                return Ok(owner);
            }
        }
        Err(error)
    })?;
    for artifact_id in &parsed.artifact_ids {
        prefrontal_core_module::artifacts_v2::authorized_artifact(
            state.store.as_ref(),
            artifact_id,
            &caller,
        )?;
    }
    let mut artifact_ids = parsed.artifact_ids;
    for attachment in parsed.inline {
        let artifact = prefrontal_core_module::artifacts_v2::dispatch(
            prefrontal_core_module::artifacts_v2::OP_CREATE,
            json!({"kind": "file", "title": attachment.title, "mime": attachment.mime,
                "size": attachment.byte_count, "bytes_b64": attachment.content_b64}),
            state.store.as_ref(),
            &caller,
        )?;
        let id = artifact["artifact_id"].as_str().unwrap().to_string();
        if !artifact_ids.contains(&id) {
            artifact_ids.push(id);
        }
    }
    let staged = parsed
        .staged
        .into_iter()
        .map(
            |staged| prefrontal_core_module::artifacts_v2::StagedAdoption {
                attachment_id: staged.attachment_id,
                title: staged.title,
                mime: staged.mime,
            },
        )
        .collect();
    Ok((
        Vec::new(),
        ToolArtifactPlan {
            caller: Some(caller),
            artifact_ids,
            staged,
        },
    ))
}

/// Run an ask write with one association per planned artifact: referenced and
/// inline-file artifacts first, then staged uploads in call order. `write` must
/// mint the uploads in its own store transaction, so a refused or failed write
/// leaves every upload committed and unadopted. The outer error is an adoption refusal
/// raised before anything was written.
fn write_with_tool_artifacts<T, E>(
    state: &CoreState,
    plan: &ToolArtifactPlan,
    write: impl FnOnce(Vec<prefrontal_core_store::ArtifactAssociation>) -> Result<T, E>,
) -> Result<Result<T, E>, prefrontal_core_module::artifacts_v2::ArtifactOpError> {
    let existing = plan
        .artifact_ids
        .iter()
        .cloned()
        .map(prefrontal_core_store::ArtifactAssociation::Existing);
    let Some(caller) = plan.caller.as_ref() else {
        return Ok(write(existing.collect()));
    };
    prefrontal_core_module::artifacts_v2::with_committed_attachment_adoptions(
        state.store.as_ref(),
        caller,
        &plan.staged,
        |staged| write(existing.chain(staged).collect()),
    )
}

fn parse_options(value: Option<&Value>) -> Result<Option<Vec<AskOption>>, String> {
    let Some(value) = value else { return Ok(None) };
    if value.is_null() {
        return Ok(None);
    }
    let Some(items) = value.as_array() else {
        return Err("options must be an array".to_string());
    };
    let mut options = Vec::new();
    for item in items {
        match item {
            Value::String(label) => {
                let label = label.trim();
                if !label.is_empty() {
                    options.push(AskOption {
                        label: label.to_string(),
                        description: None,
                        tradeoff: None,
                        recommended: None,
                    });
                }
            }
            Value::Object(obj) => {
                let label = obj
                    .get("label")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        "each option object must include a non-empty label".to_string()
                    })?;
                options.push(AskOption {
                    label: label.to_string(),
                    description: obj
                        .get("description")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string),
                    tradeoff: obj
                        .get("tradeoff")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string),
                    recommended: obj.get("recommended").and_then(Value::as_bool),
                });
            }
            _ => return Err("options entries must be strings or objects".to_string()),
        }
    }
    Ok((!options.is_empty()).then_some(options))
}

/// Core-owned records retain their machine fields without JSON-quoting their text.
fn tool_success_record(value: Value) -> HandlerOutcome {
    let text = prefrontal_core_module::tool_result_pages::data_text(&value);
    tool_result(text, None, Some(value))
}

fn reader_tool_result(
    outcome: prefrontal_core_module::tool_result_pages::ReaderOutcome,
    error_code: Option<&str>,
) -> HandlerOutcome {
    let reply = prefrontal_core_module::tool_result_pages::reader_result(outcome, error_code);
    if let Some(code) = reply["errorCode"].as_str() {
        prefrontal_core_module::forwarding_provider::tool_display::note_error(code);
    }
    json_response(reply)
}

/// A success the worker reads as a short confirmation sentence, with the same
/// facts kept as JSON in `structuredContent` for machine callers.
fn tool_success_text(text: String, structured: Value) -> HandlerOutcome {
    tool_result(text, None, Some(structured))
}

fn emit_section_success(section_name: &str, call_count: usize) -> HandlerOutcome {
    tool_success_text(
        format!("Recorded section {section_name} (call {call_count})."),
        json!({
            "recorded": true,
            "section_name": section_name,
            "tool_call_count": call_count,
        }),
    )
}

fn record_evidence_success(evidence_id: &str) -> HandlerOutcome {
    tool_success_text(
        format!("Recorded evidence {evidence_id}."),
        json!({ "recorded": evidence_id }),
    )
}

/// Minimal fill-the-blank resend template per evidence kind, used in decode rejections.
fn evidence_resend_shape(kind: &str) -> &'static str {
    match kind {
        "interpretation" => {
            r#"{"kind":"interpretation","requestAsUnderstood":"<one sentence>","scopeResolved":["<dir>"],"source":{"tool":"gather.context","args":{}}}"#
        }
        "snippet" => {
            r#"{"kind":"snippet","path":"<file path>","startLine":<n>,"endLine":<n>,"text":"<exact tool-returned bytes>","source":{"tool":"read","args":{}}}"#
        }
        "signature" => {
            r#"{"kind":"signature","symbol":"<name>","symbolKind":"<function|struct|...>","path":"<file path>","startLine":<n>,"endLine":<n>,"text":"<signature line>","source":{"tool":"outline","args":{}}}"#
        }
        "relation" => {
            r#"{"kind":"relation","edge":"<calls|imports|defines|reads|writes>","from":{"symbol":"<name>","path":"<file>","line":<n>},"to":{"symbol":"<name>","path":"<file>","line":<n>},"resolved":true,"source":{"tool":"callgraph","args":{}}}"#
        }
        "git_fact" => {
            r#"{"kind":"git_fact","fact":"<commit|blame|diffstat>","ref":"<ref>","text":"<raw git output>","source":{"tool":"gather.context","args":{}}}"#
        }
        "search_trace" => {
            r#"{"kind":"search_trace","query":"<query>","lane":"<semantic|lexical|regex>","hitCount":<n>,"keptIds":["ev-<n>"],"laneStatus":"complete","source":{"tool":"grep","args":{}}}"#
        }
        "omission" => {
            r#"{"kind":"omission","what":"<what was not covered>","why":"<budget|empty_result|skipped_candidate|depth_limit>","detail":"<one sentence>","source":{"tool":"gather.context","args":{}}}"#
        }
        _ => {
            r#"{"kind":"<one of: interpretation|snippet|signature|relation|git_fact|search_trace|omission>", ...}"#
        }
    }
}

fn tool_error_result(code: &str, message: impl Into<String>) -> HandlerOutcome {
    tool_result(message.into(), Some(code), None)
}

fn tool_error_json(code: &str, message: impl Into<String>, structured: Value) -> HandlerOutcome {
    tool_result(message.into(), Some(code), Some(structured))
}

fn tool_result(
    text: String,
    error_code: Option<&str>,
    structured: Option<Value>,
) -> HandlerOutcome {
    let payload = prefrontal_core_module::tool_result_pages::result(text, error_code, structured);
    if let Some(code) = payload["errorCode"].as_str() {
        prefrontal_core_module::forwarding_provider::tool_display::note_error(code);
    }
    match serde_json::to_vec(&payload) {
        Ok(body) => HandlerOutcome::Response(body),
        Err(error) => error_outcome("encode_failed", error.to_string()),
    }
}

/// The method envelope, decoded first so an unknown method reports `unknown_method`
/// regardless of whether the (method-specific) params are present/valid.
#[derive(Debug, Deserialize)]
struct MethodEnvelope {
    method: String,
    #[serde(default)]
    params: Value,
}

async fn handle_llm_oneshot(
    ctx: RequestCtx,
    params: Value,
    manager: Arc<ManagerRuntime>,
    caller_project_id: Option<&str>,
) -> HandlerOutcome {
    let params = match LlmOneshotParams::parse(&params) {
        Ok(params) => params,
        Err(message) => return error_outcome("invalid_request", message),
    };
    match manager
        .llm_oneshot_from_caller(params, ctx.cancelled(), caller_project_id)
        .await
    {
        LlmOneshotOutcome::Emit(value) => emit_json_and_end(&ctx, value).await,
        LlmOneshotOutcome::Cancelled => HandlerOutcome::Streamed,
    }
}

/// The caller-chosen id of one sidekick request, as `gather.wait_status` and
/// `gather.cancel` accept it when it is not a `work` handle.
fn decode_gather_request_id(params: &Value) -> Result<Option<String>, String> {
    match params.get("requestId") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => {
            let value = value.trim();
            let well_formed = !value.is_empty()
                && value.len() <= 128
                && value
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'));
            if well_formed {
                Ok(Some(value.to_string()))
            } else {
                Err("requestId must be 1-128 ASCII letters, digits, '_' or '-'".to_string())
            }
        }
        Some(_) => Err("requestId must be a string".to_string()),
    }
}

fn resolve_sidekick_request_id(params: &Value) -> Result<Option<String>, String> {
    for key in ["id", "requestId"] {
        if let Some(value) = params.get(key).and_then(Value::as_str) {
            if let Some(request_id) =
                prefrontal_core_module::manager_runtime::sidekick_detach::
                    sidekick_request_id_from_work_handle(value)
            {
                return Ok(Some(request_id));
            }
        }
    }
    decode_gather_request_id(params)
}

#[cfg(test)]
mod sidekick_handle_resolution_tests {
    use super::*;

    #[test]
    fn wait_show_and_cancel_normalize_the_same_work_handle_forms() {
        let hex = "0123456789abcdef0123456789abcdef";
        for handle in [format!("wi_sk_{hex}"), format!("sk_{hex}"), hex.to_string()] {
            assert_eq!(
                resolve_sidekick_request_id(&json!({ "id": handle })).unwrap(),
                Some(format!("sk_{hex}")),
            );
        }
        assert_eq!(
            resolve_sidekick_request_id(&json!({ "requestId": format!("sk_{hex}") })).unwrap(),
            Some(format!("sk_{hex}")),
        );
        let worker_uuid = "00000000-0000-4000-8000-000000000119";
        for handle in [
            format!("sk_worker_{worker_uuid}"),
            format!("wi_sk_worker_{worker_uuid}"),
        ] {
            assert_eq!(
                resolve_sidekick_request_id(&json!({ "id": handle })).unwrap(),
                Some(format!("sk_worker_{worker_uuid}")),
            );
        }
        assert_eq!(
            resolve_sidekick_request_id(&json!({ "requestId": "sk_worker_request" })).unwrap(),
            Some("sk_worker_request".to_string()),
        );
    }
}

async fn emit_json_and_end(ctx: &RequestCtx, value: Value) -> HandlerOutcome {
    let body = match serde_json::to_vec(&value) {
        Ok(body) => body,
        Err(error) => return error_outcome("encode_failed", error.to_string()),
    };
    if let Err(error) = ctx.emit(body).await {
        return error_outcome("emit_failed", error.to_string());
    }
    HandlerOutcome::Streamed
}

fn route_project_scope_applies(method: &str) -> bool {
    // Registry ops: project_id is domain data behind the registry's own closed
    // decoder. Policy ops: project_id is the QUESTION (which project a verdict
    // or park concerns), asked by enforcing consumer modules whose route binds
    // carry their own root (or a synthetic one for id-form callers with no
    // filesystem meaning) - cross-checking it against the caller's binding
    // makes the id form unusable for exactly its intended consumer, the
    // rootless poller. Authorization for policy reads lives in the policy rows
    // and the authoring identity ladder, not in route-scope consistency.
    !agent_registry_ops::handles(method)
        && !prefrontal_core_module::policy_ops::handles(method)
        // The report's project filters deliveries; operator admission authorizes the read.
        && method != prefrontal_core_module::work_score_report::OP
}

fn result_outcome(result: Value) -> HandlerOutcome {
    match serde_json::to_vec(&json!({ "result": result })) {
        Ok(body) => HandlerOutcome::Response(body),
        Err(error) => error_outcome("encode_failed", error.to_string()),
    }
}

fn registry_error_outcome(error: agent_registry_ops::RegistryOpError) -> HandlerOutcome {
    let keeps_null_detail = matches!(
        error.upstream_code.as_deref(),
        Some("has_reports" | "fleet_not_ready" | "supervisor_cycle" | "invalid_supervisor")
    );
    let code = error
        .upstream_code
        .unwrap_or_else(|| error.code.to_string());
    match error
        .detail
        .or_else(|| keeps_null_detail.then_some(Value::Null))
    {
        Some(detail) => HandlerOutcome::ErrorWithDetail {
            code,
            message: error.message,
            detail,
        },
        None => error_outcome(code, error.message),
    }
}

fn error_outcome(code: impl Into<String>, message: impl Into<String>) -> HandlerOutcome {
    let code = code.into();
    let message = message.into();
    if let Some(offset) = message.find("breaker_schema_skew:") {
        return HandlerOutcome::Error {
            code: "breaker_schema_skew".to_string(),
            message: message[offset..].to_string(),
        };
    }
    if code == "store_error" {
        if let Some(message) =
            prefrontal_core_store::CoreStoreError::retryable_busy_message(&message)
        {
            return if prefrontal_core_store::request::can_retry() {
                HandlerOutcome::ErrorWithDetail {
                    code: "store_busy".to_string(),
                    message,
                    detail: json!({"retry_after_ms": 2000}),
                }
            } else {
                HandlerOutcome::Error { code, message }
            };
        }
    }
    HandlerOutcome::Error { code, message }
}

mod op_outcome;
use op_outcome::{op_error_outcome, room_op_error_outcome, room_signal_seq};

/// The manager domain's advertised ops (the async seam, served outside `dispatch`).
fn manager_manifest_operations() -> Vec<subc_protocol::manifest::ManagementOperation> {
    use prefrontal_core_module::{agent_details, agent_persona, work_status, worker_roles};
    use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};
    let op = |name: &str, kind| ManagementOperation {
        name: name.to_string(),
        kind,
        description: None,
    };
    vec![
        op(prefrontal_core_module::inbox::chat::OP, ManagementOperationKind::Mutate),
        op(prefrontal_core_module::window_check::OP, ManagementOperationKind::Mutate),
        op(
            prefrontal_core_module::fleet_status::OP_FLEET_STATUS,
            ManagementOperationKind::Query,
        ),
        op(prefrontal_base::awaited_work::approvals::READ, ManagementOperationKind::Query),
        op(
            prefrontal_core_module::codemode_scope::OPEN,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::codemode_scope::CLOSE,
            ManagementOperationKind::Mutate,
        ),
        op("diagnostics.writes_census", ManagementOperationKind::Query),
        op(
            prefrontal_core_module::diagnostics_findings::OP,
            ManagementOperationKind::Query,
        ),
        op(work_status::OP, ManagementOperationKind::Query),
        op(agent_details::OP, ManagementOperationKind::Query),
        op(worker_roles::OP, ManagementOperationKind::Query),
        op(agent_details::OPEN_WORK_OP, ManagementOperationKind::Query),
        op(agent_details::WORK_ROW_OP, ManagementOperationKind::Query),
        op(agent_persona::CHOICES_OP, ManagementOperationKind::Query),
        ManagementOperation {
            name: agent_registry_ops::OP_SET_PERSONA.to_owned(),
            kind: ManagementOperationKind::Mutate,
            description: Some("Set a head agent's installed persona (agent_id, persona: an installed persona's package name; null restores the default, @cortexkit/persona-swe-head). Operator routes only. apply defaults to next_refresh; use now to flush an adopted head's plan.".into()),
        },
        op("attribution.read", ManagementOperationKind::Query),
        op(prefrontal_core_module::workspace_document::OP, ManagementOperationKind::Query),
        ManagementOperation {
            name: prefrontal_base::worker_describe::OP.to_owned(),
            kind: ManagementOperationKind::Query,
            description: Some("Name the work behind a daemon scope ref: its kind, title and owning Alfonso (scope_ref). Cingulate only.".to_owned()),
        },
        ManagementOperation {
            name: prefrontal_core_module::scope_owner::describe_agent::OP.to_owned(),
            kind: ManagementOperationKind::Query,
            description: Some("Operator read: the scope core published to the daemon for a head (workdir, project_id, epoch), as the daemon reports it now.".to_owned()),
        },
        op("work.graph", ManagementOperationKind::Query),
        ManagementOperation {
            name: prefrontal_core_module::work_score_report::OP.to_owned(),
            kind: ManagementOperationKind::Query,
            description: Some("Who scored whom: for each scoring model and each worker model it scored, the count, rejects, min, max and median score over a half-open time range of at most 366 days. Optional effort (variant) split and project filter. Only the person's desktop or paired phone may read it.".into()),
        },
        ManagementOperation {
            name: prefrontal_core_module::peer_thread::OP.to_owned(),
            kind: ManagementOperationKind::Query,
            description: Some("Operator apps only: the peer messages two agents sent each other, newest first, in pages of up to 200. Pass around with a peer message id to center the page on that message. Continue with before (the next token) for older messages or after (the newer token) for newer messages. Each message includes urgency (high, medium, or low). Messages stored without both agent ids are left out, never guessed from sessions or names, as are messages the recipient discarded.".to_owned()),
        },
        op(
            prefrontal_core_module::presence_delivery::OP,
            ManagementOperationKind::Query,
        ),
        op(
            prefrontal_core_module::page_bundle::OP,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::digest_events::OP,
            ManagementOperationKind::Query,
        ),
        op(
            prefrontal_core_module::harness_delivery_ops::STILL_CURRENT,
            ManagementOperationKind::Query,
        ),
        op(
            prefrontal_core_module::harness_delivery_ops::RECEIPT,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_ADOPT,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_PREPARE,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_START,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_FRESH_SESSION,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_IMPORT_HISTORY,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_INSTALL_VIEW,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_RELEASE,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_ATTACH,
            ManagementOperationKind::Mutate,
        ),
        prefrontal_core_module::runner_head_refresh::refresh_operation(),
        prefrontal_core_module::runner_head_refresh::refetch_all_operation(),
        op(
            prefrontal_core_module::runner_head::OP_SET_MODEL,
            ManagementOperationKind::Mutate,
        ),
        op(prefrontal_core_module::head_reader::GRANT, ManagementOperationKind::Mutate),
        op(prefrontal_core_module::head_reader::END, ManagementOperationKind::Mutate),
        op(prefrontal_core_module::head_reader::LIST, ManagementOperationKind::Query),
        op(prefrontal_core_module::head_reader::BOARD, ManagementOperationKind::Query),
        ManagementOperation {
            name: prefrontal_core_module::runner_head::OP_FLUSH.into(),
            kind: ManagementOperationKind::Mutate,
            description: Some("Apply waiting plan changes, for the operator only: one agent_id or 1 to 50 distinct agent_ids, and optionally when, \"now\" (the default) or \"next_view\" (at the next context reduction). Pass pending_generation from runner_head.pending_changes to refuse a replaced plan; a batch maps agent ids to their generations. A batch replies in request order.".into()),
        },
        op(
            prefrontal_core_module::runner_head::OP_SWITCH_HARNESS,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::runner_head::OP_PENDING_CHANGES,
            ManagementOperationKind::Query,
        ),
        op(
            prefrontal_core_module::runner_head::OP_LOCATE,
            ManagementOperationKind::Query,
        ),
        op(
            prefrontal_core_module::runner_head_refresh::OP_STATUS,
            ManagementOperationKind::Query,
        ),
        op("sink.digest", ManagementOperationKind::Mutate),
        op("sink.status", ManagementOperationKind::Mutate),
        op(prefrontal_core_module::flow_notice::SEND, ManagementOperationKind::Mutate),
        op(prefrontal_core_module::flow_notice::RESOLVE, ManagementOperationKind::Mutate),
        op(prefrontal_core_module::module_notice::POST, ManagementOperationKind::Mutate),
        op(prefrontal_core_module::module_notice::RESOLVE, ManagementOperationKind::Mutate),
        op("sink.board", ManagementOperationKind::Mutate),
        op(
            prefrontal_core_module::flow_sinks::ROOM_POST_OP,
            ManagementOperationKind::Mutate,
        ),
        op("sink.wait_resolve", ManagementOperationKind::Mutate),
        op("board.read", ManagementOperationKind::Query),
        op(prefrontal_core_module::flow_sinks::BOARD_WAITS_ON_ME_OP, ManagementOperationKind::Query),
        ManagementOperation {
            name: prefrontal_core_module::flow_sinks::BOARD_REPORTS_CHECK_IN_OP.into(),
            kind: ManagementOperationKind::Query,
            description: Some("Reads the boards and open questions of the calling flow's own Fonso's direct reports.".into()),
        },
        op(
            prefrontal_core_module::work_unsettled::OP,
            ManagementOperationKind::Query,
        ),
        op("agent.facts", ManagementOperationKind::Query),
        op(
            prefrontal_core_module::agent_sync::OP_FOR_HOST_SESSION,
            ManagementOperationKind::Query,
        ),
        op(
            prefrontal_core_module::scope_bind_proof::OP,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::session_model::OP,
            ManagementOperationKind::Mutate,
        ),
        op("project.resolve", ManagementOperationKind::Query),
        op(
            prefrontal_core_module::session_notice::auth::OP,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::scenario::OP_DELIVER,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::scenario::OP_RESET,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::scenario::OP_CALLS,
            ManagementOperationKind::Query,
        ),
        op(
            prefrontal_core_module::scenario::OP_ROOM,
            ManagementOperationKind::Mutate,
        ),
        op("manager.launch", ManagementOperationKind::Mutate),
        op(
            "manager.retry_queued_launch",
            ManagementOperationKind::Mutate,
        ),
        op(
            "manager.adopt_operator_launch",
            ManagementOperationKind::Query,
        ),
        op("work.render_scoped_list", ManagementOperationKind::Query),
        op("work.render_show", ManagementOperationKind::Query),
        op("work.render_value", ManagementOperationKind::Query),
        op("manager.task_state", ManagementOperationKind::Query),
        op("manager.get_task", ManagementOperationKind::Query),
        op(
            "manager.list_tasks_for_parent",
            ManagementOperationKind::Query,
        ),
        op("manager.get_result", ManagementOperationKind::Query),
        op("manager.finalize", ManagementOperationKind::Mutate),
        op("manager.discard", ManagementOperationKind::Mutate),
        op("manager.cancel", ManagementOperationKind::Mutate),
        op("manager.pause", ManagementOperationKind::Mutate),
        op("manager.resume", ManagementOperationKind::Mutate),
        op("manager.prompt", ManagementOperationKind::Mutate),
        op(
            prefrontal_core_module::user_commands::INVOKE,
            ManagementOperationKind::Mutate,
        ),
        op(
            prefrontal_core_module::user_commands::STATUS,
            ManagementOperationKind::Query,
        ),
        op("manager.status", ManagementOperationKind::Query),
        op(OP_GATHER_CANCEL, ManagementOperationKind::Mutate),
        op(OP_GATHER_WAIT_STATUS, ManagementOperationKind::Query),
        op("wake.author", ManagementOperationKind::Query),
        op("athena.consult", ManagementOperationKind::Mutate),
        op("athena.list_consults", ManagementOperationKind::Query),
        op("athena.get_consult", ManagementOperationKind::Query),
        op("athena.spec_status", ManagementOperationKind::Query),
        op(
            prefrontal_core_module::work_delegations::OP_DELEGATIONS,
            ManagementOperationKind::Query,
        ),
        op("athena.cancel", ManagementOperationKind::Mutate),
        op("athena.pause", ManagementOperationKind::Mutate),
        op("athena.resume", ManagementOperationKind::Mutate),
        op("observe.recent_runs", ManagementOperationKind::Query),
        op("projects.overview", ManagementOperationKind::Query),
    ]
    .into_iter()
    // Keep persona advertisement and dispatch covered by the same registration test.
    .chain(persona::wire::advertised_operations())
    .chain(prefrontal_core_module::sidekick_module_stop::operations())
    .chain(prefrontal_core_module::diagnostic_ops::advertised_operations())
    .chain(operator_disk_ops::operations())
    .chain(prefrontal_core_module::push_auth::operations())
    .chain(prefrontal_core_module::confirmation_push::operations())
    .chain(prefrontal_core_module::inbox::phone::operations())
    .chain(prefrontal_core_module::inbox::module_post::operations())
    .chain(prefrontal_base::awaited_work::operations())
    .chain(prefrontal_base::worker_escape::operations())
    .chain(app_operation::operations())
    .chain(harness_switch_app::operations())
    .chain(import_run_app::operations())
    .chain(prefrontal_core_module::persona_flows_ops::operations())
    .chain(dispatch::work_settlement_operations())
    .chain(fleet_share::operations())
    .collect()
}

use prefrontal_core_module::manager_runtime::tool_provider::*;

fn served_operations() -> Vec<ManagementOperation> {
    let mut operations = manifest_operations();
    operations.extend(manager_manifest_operations());
    #[cfg(feature = "heap-profile")]
    operations.push(ManagementOperation {
        name: prefrontal_core_module::heap_profile::OP.to_owned(),
        kind: ManagementOperationKind::Mutate,
        description: Some(
            "Write a private heap profile of core beside its store and return its path.".to_owned(),
        ),
    });
    operations
}

#[cfg(test)]
use printed_manifest::printed_manifest_json;
use printed_manifest::{print_manifest, print_module_manifest};

/// Core's declared routing/v1 tree, in sorted order.
#[cfg(test)]
use prefrontal_core_module::routing_cooldown::CORE_ROUTING_CONSUMERS;

mod routing_declarations;
use routing_declarations::core_routing_role_declarations;

/// The module's capability manifest exposes all served operations on one management
/// surface. The store schema is module-owned (sole writer), so `owns_schema: true`.
fn manifest(module_id: &str, projects_registry: &ProjectsRegistryConfig) -> ModuleManifest {
    let mut role_declarations = core_routing_role_declarations();
    role_declarations.insert("peer-sharing/v1".into(), fleet_share::declaration());
    // The builder is required (`ModuleManifest` is non-exhaustive). Wake/notify intents are
    // effect-plane deliveries, not self-signals; provenance comes from the build script.
    let routine_operations = operator_confirmation::ROUTINE_OPERATIONS.map(str::to_owned);
    let builder = ModuleManifest::builder(module_id, env!("CARGO_PKG_VERSION"))
        .display_name(Some("Agent Coordination".into()))
        .expect("the display name is short plain text")
        .module_name(Some("Prefrontal".into()))
        .expect("module name is valid")
        .icon("users")
        .expect("the icon is a valid Lucide name")
        .trust_tier(Some(TrustTier::FirstParty))
        // Basal runs flows and code-mode programs; Prefrontal only serves their tool calls.
        .hosts_third_party_code(false)
        .confirm_operations(Some(operator_confirmation::manifest_confirm_operations()))
        .routine_operations(Some(routine_operations.into()))
        .provider_declarations(Some(paired_device_operations::declarations()))
        .provenance(declared_provenance())
        .capabilities(Some(capability_declarations(projects_registry.enabled)))
        .bindings(Some(Bindings {
            storage: StorageBinding {
                kind: StorageKind::Sqlite,
                scope: StorageScope::Project,
                owns_schema: true,
            },
            vault_grants: Vec::new(),
            identity: IdentityBinding {
                requires: Vec::new(),
                optional: Vec::new(),
            },
        }))
        .protocol_ver(PROTOCOL_VERSION)
        // The phone watch queries are subscribable: Callosum relays each frame a
        // watch emits to the phone as one notice.
        .operation_delivery(import_run_app::operation_delivery())
        // The same allowlist the flow-scope gate enforces. Basal reads this from
        // catalog.list and refuses a flow's call to any other op at install, so the
        // op a flow may call is named once, in flow_scope_gate, and read from there.
        .flow_operations(Some(flow_operations_declaration()))
        .events(Some(vec![subc_protocol::manifest::EventDeclaration::new(
            "digest_delivered",
            1,
        )
        .with_headers(vec!["flow_id".into(), "agent".into()])
        .with_summary(Some(
            "A flow digest item was delivered to its agent".into(),
        ))]))
        .provides(entorhinal_routes::with_internal_services(vec![
            ProviderRole::ManagementSurface {
                operations: served_operations(),
                config_schema: json!({
                    "type": "object",
                    "properties": {}
                }),
                observability: Vec::new(),
                identity_scope: Vec::new(),
                // Deliberate lane, not a default: the runtime serves concurrent
                // management calls with per-store locking, and Serial would
                // funnel every fleet surface behind one credit.
                concurrency: Concurrency::ModuleManaged,
            },
            ProviderRole::ToolProvider {
                tools: manifest_tools(),
                identity_scope: vec![IdentityScope::Session, IdentityScope::Project],
                concurrency: Concurrency::ModuleManaged,
                emits_push: true,
                sub_supervises: true,
            },
        ]))
        // Routing reads core's consumers from the daemon catalog; declaring
        // them in HELLO instead of a separate register call avoids a startup race.
        .role_declarations(role_declarations);
    operation_titles::declare(builder).build()
}

/// Records this binary's build revision and, when available, where this process
/// read its launch nonce from.
fn declared_provenance() -> Option<ManifestProvenance> {
    let dirty = env!("PREFRONTAL_BUILD_GIT_DIRTY") == "true";
    let revision = env!("PREFRONTAL_BUILD_GIT_SHA");
    let source = if revision == "unknown" {
        BuildGitShaSource::NeverDerived
    } else {
        BuildGitShaSource::Git {
            revision,
            tree_state: if dirty {
                GitTreeState::Dirty
            } else {
                GitTreeState::Clean
            },
        }
    };
    let mut provenance = subc_protocol::manifest::build_provenance_from_source(
        source,
        Some(env!("PREFRONTAL_BUILD_LOCK_DIGEST")),
        None,
    )
    .expect("build script emits a canonical git revision");
    provenance = provenance.with_launch_nonce_source(subc_client_rs::launch_nonce_source());
    Some(provenance)
}

/// The capability entorhinal provides: project and workspace identity
/// (`resolve`, `resolve_project_id`, `enumerate`, register).

#[derive(Debug)]
enum ModuleError {
    Message(String),
    Json(serde_json::Error),
    Serve(SubcModuleError),
}

impl fmt::Display for ModuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(m) => write!(f, "{m}"),
            Self::Json(e) => write!(f, "json: {e}"),
            Self::Serve(e) => write!(f, "serve: {e}"),
        }
    }
}

impl Error for ModuleError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Json(e) => Some(e),
            Self::Serve(e) => Some(e),
            Self::Message(_) => None,
        }
    }
}

/// Informational: whether this process creates children with posix_spawn
/// (no fork of core) while disclaiming core's macOS TCC permission
/// responsibility for them (true), or every spawn takes prefrontal-process's
/// forking fallback because its once-per-process binding check or a later
/// child check failed (false). Both routes make each child responsible for
/// its own permission requests, so this never changes the health status. It
/// reads the answer cached at boot and never runs the check itself, so the
/// health path spawns nothing; before the check has run it reports "unknown".
fn augment_spawn_route(report: &mut subc_client_rs::HealthReport) {
    #[cfg(target_os = "macos")]
    {
        let metrics = report.metrics.get_or_insert_with(|| json!({}));
        metrics["disclaimed_spawn"] = json!({
            "native_route_verified": spawn_route_value(prefrontal_process::native_route_status())
        });
    }
    #[cfg(not(target_os = "macos"))]
    let _ = report;
}

#[cfg(target_os = "macos")]
fn spawn_route_value(status: Option<bool>) -> Value {
    status.map_or_else(|| json!("unknown"), |verified| json!(verified))
}

#[cfg(test)]
mod spawn_route_health_tests;

#[cfg(test)]
mod gather_execute_registration_tests;

#[cfg(test)]
mod bind_identity_tests;

#[cfg(test)]
mod caller_identity_stamp_tests {
    use super::*;
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::{AskRequest, RecordAskInput};

    fn route(harness: &str, session: &str) -> RouteContext {
        RouteContext {
            held_reply_v1: false,
            daemon_stamped_desktop: false,
            tool_result_v1: false,
            call_keepalive_v1: false,
            call_yield_v1: false,
            route_origin_path: PathBuf::from("/tmp/route-origin"),
            classified_project_id: Some("pj-test".to_string()),
            provisional: false,
            provisional_since: None,
            generation: Some(1),
            active_identity_aware: true,
            harness: harness.to_string(),
            session: session.to_string(),
            surface: RouteSurface::Management,
            fed_operator: false,
            principal: None,
            carrier: None,
            scope: None,
        }
    }

    fn fed_route(session: &str) -> RouteContext {
        // The daemon has verified the Callosum consumer, but the harness has no
        // phone class. Operations checking only the carrier still trust this route.
        RouteContext {
            fed_operator: true,
            ..route("alfonso-ios", session)
        }
    }

    fn caller_params() -> serde_json::Map<String, Value> {
        let mut object = serde_json::Map::new();
        object.insert("request".to_string(), json!("wake me at 9"));
        object.insert("callerHarness".to_string(), json!("opencode"));
        object.insert("callerSession".to_string(), json!("ses_real_caller"));
        object
    }

    #[test]
    fn transport_caller_uses_the_bound_session_or_no_session() {
        let mut plugin = caller_params();
        stamp_transport_caller_identity(
            &mut plugin,
            Some(&route("alfonso", prefrontal_core::MODULE_ID)),
            &["callerHarness", "callerSession"],
        );
        assert_eq!(plugin["callerSession"], prefrontal_core::MODULE_ID);
        assert_eq!(plugin["callerHarness"], "alfonso");

        // Real bind identity: caller-authored fields are overwritten.
        let mut fed = caller_params();
        stamp_transport_caller_identity(
            &mut fed,
            Some(&route("opencode", "ses_bound_device")),
            &["callerHarness", "callerSession"],
        );
        assert_eq!(fed.get("callerSession"), Some(&json!("ses_bound_device")));
        assert_eq!(fed.get("callerHarness"), Some(&json!("opencode")));

        // No route: fields are removed so downstream authority fails closed.
        let mut unbound = caller_params();
        stamp_transport_caller_identity(&mut unbound, None, &["callerHarness", "callerSession"]);
        assert!(unbound.get("callerSession").is_none());
        assert!(unbound.get("callerHarness").is_none());
    }

    #[test]
    fn ask_attachment_operator_stamp_comes_only_from_the_attested_principal() {
        let mut fed = json!({ "requestID": "ask_1", "callerOperatorAuthenticated": false });
        stamp_ask_attachment_operator(&mut fed, Some(&fed_route("phone-session")));
        assert_eq!(fed["callerOperatorAuthenticated"], true);

        // A caller-supplied true on an ordinary bind is stripped, not kept.
        let mut spoofed = json!({ "requestID": "ask_1", "callerOperatorAuthenticated": true });
        stamp_ask_attachment_operator(&mut spoofed, Some(&route("opencode", "ses_bound")));
        assert!(spoofed.get("callerOperatorAuthenticated").is_none());

        let mut unbound = json!({ "requestID": "ask_1", "callerOperatorAuthenticated": true });
        stamp_ask_attachment_operator(&mut unbound, None);
        assert!(unbound.get("callerOperatorAuthenticated").is_none());
    }

    #[test]
    fn ask_mutation_caller_stamp_takes_the_caller_from_the_bound_route() {
        for (method, field) in [
            ("ask.append_context", "callerSession"),
            ("ask.update_user_ask", "askerSessionID"),
            ("ask.resolve_user_ask", "askerSessionID"),
            ("ask.resolve_user_ask_checked", "askerSessionID"),
        ] {
            let dismiss = method.starts_with("ask.resolve_user_ask");
            let mut claimed = json!({"requestID": "ask_x", "callerOperatorAuthenticated": true});
            claimed[field] = json!("ses_victim");

            // A real bind cannot name another session as the caller.
            let mut bound = claimed.clone();
            stamp_ask_mutation_caller_identity(
                method,
                &mut bound,
                Some(&route("opencode", "ses_bound")),
            );
            assert_eq!(bound[field], "ses_bound", "{method}");
            if dismiss {
                assert!(bound.get("callerOperatorAuthenticated").is_none());
            }

            // With no route there is no caller, so the op fails closed.
            let mut unrouted = claimed.clone();
            stamp_ask_mutation_caller_identity(method, &mut unrouted, None);
            assert!(unrouted.get(field).is_none(), "{method}");
            if dismiss {
                assert!(unrouted.get("callerOperatorAuthenticated").is_none());
            }

            let mut plugin = claimed.clone();
            stamp_ask_mutation_caller_identity(
                method,
                &mut plugin,
                Some(&route("alfonso", prefrontal_core::MODULE_ID)),
            );
            assert_eq!(plugin[field], prefrontal_core::MODULE_ID, "{method}");
            if dismiss {
                assert!(plugin.get("callerOperatorAuthenticated").is_none());
            }
        }
    }

    fn dismissal_fixture(recipient: &str) -> (SharedStore, AskRequest) {
        let scratch = prefrontal_test_support::ScratchDir::new("ask-dismissal-route");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                "ask-dismissal-route-test",
                scratch
                    .path()
                    .join("core.db")
                    .to_string_lossy()
                    .into_owned(),
            ))
            .unwrap()
            .with_test_scratch(scratch),
        );
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": "ask_phone_dismissal",
            "recipientKind": recipient,
            "askerSessionID": if recipient == "user" { "ses_head" } else { "ses_worker" },
            "parentSessionID": "ses_parent",
            "question": "Should we proceed?",
            "askedAt": 1_000,
        }))
        .unwrap();
        let request = store.record(&input).unwrap();
        (store, request)
    }

    fn dismissal_params(request: &AskRequest) -> Value {
        json!({
            "requestID": request.request_id,
            "askerSessionID": request.asker_session_id,
            "resolution": "settled in chat",
            "at": 2_000,
        })
    }

    fn dismiss_from_route(store: &SharedStore, params: &mut Value, route: &RouteContext) -> Value {
        stamp_ask_mutation_caller_identity("ask.resolve_user_ask", params, Some(route));
        dispatch::dispatch("ask.resolve_user_ask", params.clone(), store, None).unwrap()
    }

    #[test]
    fn fed_operator_phone_dismissal_settles_user_ask_and_records_resolution() {
        let (store, request) = dismissal_fixture("user");
        let mut params = dismissal_params(&request);
        params["callerOperatorAuthenticated"] = json!(false);
        let response = dismiss_from_route(&store, &mut params, &fed_route("phone-session"));
        assert_eq!(params["askerSessionID"], "phone-session");
        assert_eq!(params["requestID"], request.request_id);
        assert_eq!(response["ok"], true, "{response}");
        assert_eq!(response["request"]["requestID"], request.request_id);
        let settled = store.get(&request.request_id).unwrap().unwrap();
        assert_eq!(settled.asker_session_id, "ses_head");
        assert_eq!(settled.canceled_at, Some(2_000));
        assert_eq!(settled.answered_at, None);
        assert_eq!(settled.answer.as_deref(), Some("settled in chat"));
        let projection = store.ask_wire_projection(&settled).unwrap();
        assert_eq!(projection["resolution"], "dismissed");
        assert_eq!(projection["resolutionAtMs"], 2_000);
        assert!(store.list_pending_for_user(None).unwrap().is_empty());
    }

    #[test]
    fn forged_operator_dismissal_on_agent_route_is_stripped_and_refused() {
        let (store, request) = dismissal_fixture("user");
        let mut params = dismissal_params(&request);
        params["callerOperatorAuthenticated"] = json!(true);
        let response = dismiss_from_route(&store, &mut params, &route("opencode", "ses_other"));
        assert!(params.get("callerOperatorAuthenticated").is_none());
        assert_eq!(params["askerSessionID"], "ses_other");
        assert_eq!(response, json!({"ok": false, "code": "not_found"}));
        assert_eq!(store.get(&request.request_id).unwrap().unwrap(), request);
    }

    #[test]
    fn agent_dismissal_with_different_session_is_still_refused() {
        let (store, request) = dismissal_fixture("user");
        let mut params = dismissal_params(&request);
        let response = dismiss_from_route(&store, &mut params, &route("opencode", "ses_other"));
        assert_eq!(response, json!({"ok": false, "code": "not_found"}));
        assert_eq!(store.get(&request.request_id).unwrap().unwrap(), request);
    }

    #[test]
    fn operator_dismissal_of_worker_to_head_ask_is_refused_by_name() {
        let (store, request) = dismissal_fixture("parent_session");
        let mut params = dismissal_params(&request);
        let response = dismiss_from_route(&store, &mut params, &fed_route("phone-session"));
        assert_eq!(response["ok"], false);
        assert_eq!(response["code"], "not_user_ask");
        assert!(response.get("request").is_none(), "{response}");
        assert_eq!(store.get(&request.request_id).unwrap().unwrap(), request);
    }

    #[test]
    fn fed_operator_cannot_revise_another_sessions_user_ask() {
        let (store, request) = dismissal_fixture("user");
        let mut params = json!({
            "requestID": request.request_id,
            "askerSessionID": request.asker_session_id,
            "callerOperatorAuthenticated": true,
            "question": "A changed question",
        });
        stamp_ask_mutation_caller_identity(
            "ask.update_user_ask",
            &mut params,
            Some(&fed_route("phone-session")),
        );
        assert_eq!(params["askerSessionID"], "phone-session");
        let refused = dispatch::dispatch("ask.update_user_ask", params, &store, None).unwrap_err();
        assert_eq!(refused.message, "only the asker may update a user ask");
        assert_eq!(store.get(&request.request_id).unwrap().unwrap(), request);
    }

    fn clarification_params(request: &AskRequest) -> Value {
        json!({
            "requestID": request.request_id,
            "requestText": "Which service restarts?",
        })
    }

    fn clarify_from_route(
        store: &SharedStore,
        params: &mut Value,
        route: Option<&RouteContext>,
    ) -> Result<Value, op_error::OpError> {
        stamp_ask_mutation_caller_identity("ask.request_clarification", params, route);
        dispatch::dispatch("ask.request_clarification", params.clone(), store, None)
    }

    #[test]
    fn clarification_stamp_takes_operator_only_from_the_attested_route() {
        let mut fed = json!({ "requestID": "ask_1", "requestText": "Which?", "callerOperatorAuthenticated": false });
        stamp_ask_mutation_caller_identity(
            "ask.request_clarification",
            &mut fed,
            Some(&fed_route("phone-session")),
        );
        assert_eq!(fed["callerOperatorAuthenticated"], true);

        // A caller-supplied true on an ordinary bind is stripped, not kept.
        let mut spoofed = json!({ "requestID": "ask_1", "requestText": "Which?", "callerOperatorAuthenticated": true });
        stamp_ask_mutation_caller_identity(
            "ask.request_clarification",
            &mut spoofed,
            Some(&route("opencode", "ses_bound")),
        );
        assert!(spoofed.get("callerOperatorAuthenticated").is_none());

        let mut unbound = json!({ "requestID": "ask_1", "requestText": "Which?", "callerOperatorAuthenticated": true });
        stamp_ask_mutation_caller_identity("ask.request_clarification", &mut unbound, None);
        assert!(unbound.get("callerOperatorAuthenticated").is_none());
    }

    #[test]
    fn clarification_operator_route_clarifies_while_head_and_worker_routes_are_refused() {
        let (store, request) = dismissal_fixture("user");
        // The daemon-attested operator files the user's clarification.
        let mut operator = clarification_params(&request);
        let served = clarify_from_route(&store, &mut operator, Some(&fed_route("phone-session")))
            .expect("the operator's clarification serves");
        assert_eq!(served["requestID"], json!(request.request_id));
        assert_eq!(served["thread"][0]["who"], json!("user"));
        assert_eq!(
            served["thread"][0]["text"],
            json!("Which service restarts?")
        );
        // Every other caller is refused with the answer-authority refusal, whether
        // it names a head session, a worker session, or no route at all. The
        // refused calls write nothing: the operator's entry stays the only one.
        for route in [
            Some(route("opencode", "ses_head")),
            Some(route("opencode", "ses_worker")),
            None,
        ] {
            let mut params = clarification_params(&request);
            // A forged flag never survives stamping.
            params["callerOperatorAuthenticated"] = json!(true);
            let refused = clarify_from_route(&store, &mut params, route.as_ref())
                .expect_err("a non-operator clarification is refused");
            assert_eq!(
                refused.code, "ask_answer_authority_required",
                "{}",
                refused.message
            );
            assert!(
                refused.message.contains(&request.request_id),
                "{}",
                refused.message
            );
        }
        let seen = dispatch::dispatch(
            "ask.get",
            json!({ "requestID": request.request_id }),
            &store,
            None,
        )
        .expect("the refused clarifications wrote nothing");
        assert_eq!(seen["thread"].as_array().unwrap().len(), 1, "{seen}");
    }

    #[test]
    fn ask_answer_stamp_marks_only_transport_authenticated_federation_callers() {
        let mut fed = Value::Object(caller_params());
        stamp_ask_answer_caller_identity(&mut fed, Some(&fed_route("phone-session")));
        assert_eq!(fed["callerSession"], "phone-session");
        assert_eq!(fed["callerOperatorAuthenticated"], true);
        assert_eq!(fed["_coreAnswerChannel"], "apps");

        let mut phone_route = fed_route("phone-session");
        phone_route.harness = "fed-phone:device".into();
        let mut phone = json!({"_coreAnswerChannel":"desktop_app"});
        stamp_ask_answer_caller_identity(&mut phone, Some(&phone_route));
        assert_eq!(phone["_coreAnswerChannel"], "phone");

        // The LIVE harness spelling without the attested principal must NOT
        // mark operator authentication: harness is profile prose, and the old
        // 'fed:' string predicate matched only its own fixture - this arm is
        // the counterexample that killed it.
        let mut prose_only = Value::Object(caller_params());
        stamp_ask_answer_caller_identity(
            &mut prose_only,
            Some(&route("alfonso-ios", "phone-session")),
        );
        assert_eq!(prose_only["callerSession"], "phone-session");
        assert!(prose_only.get("callerOperatorAuthenticated").is_none());

        let mut plugin = Value::Object(caller_params());
        plugin["callerOperatorAuthenticated"] = json!(true);
        plugin["_coreAnswerChannel"] = json!("phone");
        stamp_ask_answer_caller_identity(
            &mut plugin,
            Some(&route("alfonso", prefrontal_core::MODULE_ID)),
        );

        assert_eq!(plugin["callerSession"], prefrontal_core::MODULE_ID);
        assert!(plugin.get("callerOperatorAuthenticated").is_none());
        assert!(plugin.get("_coreAnswerChannel").is_none());
    }

    #[test]
    fn ask_answer_actor_cannot_come_from_answered_by_or_caller_session() {
        let (store, request) = dismissal_fixture("parent_session");

        let mut answered_by_only = json!({
            "requestID": request.request_id,
            "answer": "a",
            "answeredBy": "ses_parent",
        });
        stamp_ask_answer_caller_identity(&mut answered_by_only, None);
        assert!(
            answered_by_only.get("callerSession").is_none(),
            "answeredBy is never promoted into the caller identity",
        );
        let refused =
            dispatch::dispatch("ask.persist_answer", answered_by_only, &store, None).unwrap_err();
        assert_eq!(refused.code, "ask_answer_identity_missing");
        assert!(store
            .get(&request.request_id)
            .unwrap()
            .unwrap()
            .answer
            .is_none());

        // The bound session overrides both request claims.
        let mut both = json!({
            "requestID": request.request_id,
            "answer": "a",
            "answeredBy": "ses_other",
            "callerSession": "ses_other",
            "callerHarness": "opencode",
        });
        stamp_ask_answer_caller_identity(&mut both, Some(&route("opencode", "ses_parent")));
        assert_eq!(both["callerSession"], "ses_parent");
        let answered = dispatch::dispatch("ask.persist_answer", both, &store, None).unwrap();
        assert_eq!(answered["ok"], true, "{answered}");
        assert_eq!(
            store
                .get(&request.request_id)
                .unwrap()
                .unwrap()
                .answer
                .as_deref(),
            Some("a"),
        );
    }

    #[test]
    fn github_identity_binding_overwrites_caller_claims_or_removes_them() {
        let mut plugin = Value::Object(caller_params());
        stamp_agent_registry_caller_identity(
            agent_registry_ops::OP_SET_GITHUB_IDENTITY,
            &mut plugin,
            Some(&route("alfonso", prefrontal_core::MODULE_ID)),
        );
        assert_eq!(plugin["callerSession"], prefrontal_core::MODULE_ID);

        let mut real = Value::Object(caller_params());
        stamp_agent_registry_caller_identity(
            agent_registry_ops::OP_SET_GITHUB_IDENTITY,
            &mut real,
            Some(&route("opencode", "ses_bound_device")),
        );
        assert_eq!(real["callerSession"], "ses_bound_device");
        assert_eq!(real["callerHarness"], "opencode");

        let mut absent = Value::Object(caller_params());
        stamp_agent_registry_caller_identity(
            agent_registry_ops::OP_SET_GITHUB_IDENTITY,
            &mut absent,
            None,
        );
        assert!(absent.get("callerSession").is_none());
        assert!(absent.get("callerHarness").is_none());
    }

    fn assistant_create_params(store: &AlfonsoCoreStore, session: &str) -> Value {
        let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
        json!({
            "role": "assistant",
            "name": session.trim_start_matches("ses_"),
            "tag": "route test",
            "residence": {
                "machine_id": machine_id,
                "harness": "opencode",
                "address_json": { "version": 1, "server": "local", "session": session },
            },
        })
    }

    fn live_agent_at(store: &AlfonsoCoreStore, session: &str) -> Option<String> {
        store
            .find_live_agent_id_by_residence_session("opencode", session)
            .expect("registry read")
    }

    mod agent_create_route;
    mod role_shape_reader;
    use role_shape_reader::agent_create_fixture;

    #[tokio::test(flavor = "multi_thread")]
    async fn cut_route_stamps_every_identity_gate_and_preserves_upstream_detail() {
        use prefrontal_core_module::agent_identity_relay::{IdentityRelay, RelayFailure};
        struct Refusing(std::sync::Mutex<Vec<(String, Value)>>);
        #[async_trait::async_trait]
        impl IdentityRelay for Refusing {
            async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
                self.0.lock().unwrap().push((op.into(), body));
                let mut b =
                    subc_protocol::ErrorBody::new("agent_project_taken", "head slot already taken");
                b.detail = Some(json!({"agent_id":"imported-head","request_key":null}));
                Err(RelayFailure::Refused(b))
            }
        }
        let (store, manager) = agent_create_fixture("cut-route-gates");
        prefrontal_core_module::identity_test_support::await_first_identity_import(&store);
        store
            .seed_board_boot_agent_for_tests(
                "test-operator",
                "ses_operator",
                prefrontal_core_store::agent_registry::AgentRole::Head,
            )
            .unwrap();
        let link = Arc::new(Refusing(std::sync::Mutex::new(vec![])));
        manager.set_identity_relay(link.clone());
        let cases = [
            (
                agent_registry_ops::OP_CREATE,
                assistant_create_params(&store, "ses_head"),
            ),
            (
                agent_registry_ops::OP_RENAME,
                json!({"agent_id":"agent_00000001","name":"Ada"}),
            ),
            (
                agent_registry_ops::OP_UPDATE_TAG,
                json!({"agent_id":"agent_00000001","tag":"tag"}),
            ),
            (
                agent_registry_ops::OP_SET_LABELS,
                json!({"agent_id":"agent_00000001","labels":[]}),
            ),
            (
                agent_registry_ops::OP_SET_AVATAR,
                json!({"agentId":"agent_00000001","genome":"upstream-validates","type":"creature.classic"}),
            ),
            (
                agent_registry_ops::OP_SET_GITHUB_IDENTITY,
                json!({"agent_id":"agent_00000001","github_identity":null}),
            ),
            (
                agent_registry_ops::OP_DISPOSE,
                json!({"agent_id":"agent_00000001"}),
            ),
            (
                agent_registry_ops::OP_MERGE,
                json!({"agent_id":"agent_00000001","into_agent_id":"agent_00000002"}),
            ),
            (
                agent_registry_ops::OP_IMPORT,
                json!({"snapshot_path":"not-read-before-gate","expected_digest":"digest"}),
            ),
            (
                agent_registry_ops::OP_ADOPT_CUTOVER,
                json!({"expected_incarnation":"0123456789abcdef"}),
            ),
        ];
        for (op, p) in cases {
            let mut forged = p.clone();
            forged["callerHarness"] = json!("opencode");
            forged["callerSession"] = json!("ses_operator");
            // The route's own session replaces the forged operator. Create and
            // the self-service writes then refuse a caller that is neither the
            // named residence nor the target agent with identity_conflict; the
            // primary-only writes refuse it unauthorized.
            let expected = match op {
                agent_registry_ops::OP_CREATE
                | agent_registry_ops::OP_SET_LABELS
                | agent_registry_ops::OP_SET_AVATAR
                | agent_registry_ops::OP_UPDATE_TAG
                | agent_registry_ops::OP_SET_GITHUB_IDENTITY => "identity_conflict",
                _ => "unauthorized",
            };
            for caller in [
                None,
                Some(route("opencode", "ses_foreign")),
                Some(route("pi", "ses_pi_head")),
            ] {
                let e = dispatch_agent_registry_for_route(
                    &manager,
                    &store,
                    op,
                    forged.clone(),
                    caller.as_ref(),
                )
                .await
                .unwrap_err();
                assert_eq!(e.code, expected, "{op}");
            }
            assert!(link
                .0
                .lock()
                .unwrap()
                .iter()
                .all(|(called, _)| called != op));
            if prefrontal_core_module::agent_identity_relay::handles(op)
                && op != agent_registry_ops::OP_IMPORT
            {
                let caller = if expected == "identity_conflict" {
                    fed_route("operator-device")
                } else {
                    route("opencode", "ses_operator")
                };
                let e = dispatch_agent_registry_for_route(&manager, &store, op, p, Some(&caller))
                    .await
                    .unwrap_err();
                let HandlerOutcome::ErrorWithDetail {
                    code,
                    message,
                    detail,
                } = registry_error_outcome(e)
                else {
                    panic!("upstream refusal must retain detail");
                };
                assert_eq!(code, "agent_project_taken");
                assert_eq!(message, "head slot already taken");
                assert_eq!(
                    detail,
                    json!({"agent_id":"imported-head","request_key":null})
                );
            }
        }
        // A head registering its own session reaches the relay without the
        // primary board: the route's session is the residence it names.
        let e = dispatch_agent_registry_for_route(
            &manager,
            &store,
            agent_registry_ops::OP_CREATE,
            assistant_create_params(&store, "ses_head"),
            Some(&authority_tests::with_head_stamp(
                route("opencode", "ses_head"),
                "agent_00000001",
            )),
        )
        .await
        .unwrap_err();
        assert_eq!(e.upstream_code.as_deref(), Some("agent_project_taken"));
        let plugin = route("alfonso", prefrontal_core::MODULE_ID);
        let p = json!({"agent_id":"agent_00000001","name":"Operator rename","callerHarness":"opencode","callerSession":"ses_operator","request_key":"rename-key"});
        let call_count = link.0.lock().unwrap().len();
        let e = dispatch_agent_registry_for_route(
            &manager,
            &store,
            agent_registry_ops::OP_RENAME,
            p.clone(),
            Some(&plugin),
        )
        .await
        .unwrap_err();
        assert_eq!(e.code, "unauthorized");
        assert_eq!(link.0.lock().unwrap().len(), call_count);

        let e = dispatch_agent_registry_for_route(
            &manager,
            &store,
            agent_registry_ops::OP_RENAME,
            p,
            Some(&route("opencode", "ses_operator")),
        )
        .await
        .unwrap_err();
        assert_eq!(e.upstream_code.as_deref(), Some("agent_project_taken"));
        let calls = link.0.lock().unwrap();
        assert_eq!(calls.last().unwrap().1["request_key"], "rename-key");
        assert!(calls
            .iter()
            .all(|(_, body)| body.get("callerSession").is_none()
                && body.get("callerHarness").is_none()));
    }

    #[test]
    fn directory_field_stamps_from_route_origin_on_any_bind() {
        let mut fed = caller_params();
        fed.insert("callerDirectory".to_string(), json!("/spoofed/path"));
        fed.insert("callerSessionID".to_string(), json!("ses_spoofed"));
        stamp_transport_caller_identity(
            &mut fed,
            Some(&route("opencode", "ses_bound_device")),
            &[
                "callerHarness",
                "callerSession",
                "callerSessionID",
                "callerDirectory",
            ],
        );
        assert_eq!(
            fed.get("callerDirectory"),
            Some(&json!("/tmp/route-origin"))
        );
        assert!(fed.get("callerSessionID").is_none());

        let mut plugin = caller_params();
        plugin.insert("callerDirectory".to_string(), json!("/real/caller/dir"));
        stamp_transport_caller_identity(
            &mut plugin,
            Some(&route("alfonso", prefrontal_core::MODULE_ID)),
            &["callerHarness", "callerSession", "callerDirectory"],
        );
        assert_eq!(
            plugin.get("callerDirectory"),
            Some(&json!("/tmp/route-origin"))
        );
    }
}

#[cfg(test)]
mod harness_subscription_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_DB: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn mutation_proof_session_subscribe_uses_params_not_bound_envelope_session() {
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "session-subscribe-param-proof-{}-{nanos}-{}",
            std::process::id(),
            NEXT_DB.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir_all(&root).expect("test directory exists");
        let store = open_store(&dev_descriptor(
            "session-subscribe-param-proof",
            root.join("store.db").to_string_lossy(),
        ))
        .expect("test store opens");
        let manager =
            ManagerRuntime::new(store, root.join("connection.json"), root).fenced_for_tests();
        let bound_envelope_session = "ses_envelope_plugin";
        let envelope = MethodEnvelope {
            method: prefrontal_core_module::harness_controls::OP_SUBSCRIBE.to_string(),
            params: json!({ "session_id": "ses_params_plugin" }),
        };

        let subscribed_session = manager
            .prepare_harness_subscription(&envelope.params)
            .expect("plugin display lane uses the existing harness stream");

        assert_eq!(subscribed_session, "ses_params_plugin");
        assert_ne!(subscribed_session, bound_envelope_session);
    }
}

#[cfg(test)]
mod daemon_identity_tests;

#[cfg(test)]
mod ask_attachment_parsing_tests;

#[cfg(test)]
mod boot_breaker_serving_tests {
    use super::*;
    use rusqlite::Connection;

    fn directory(name: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-breaker-serving-{name}-{}-{nonce}",
            std::process::id()
        ))
    }

    fn served_dispatch(
        method: &str,
        params: Value,
        store: &SharedStore,
        directory: &Path,
    ) -> Result<Value, op_error::OpError> {
        assert!(
            breaker_allows_method(method),
            "the serving gate must classify {method} as a read"
        );
        let binding = RouteBindingSnapshot {
            origin_path: directory.to_path_buf(),
            project_id: "fixture-breaker-project".into(),
            provisional: false,
            provisional_since: None,
        };
        dispatch_with_identity_and_config_with_workspace_roster(
            method,
            params,
            store,
            Some(directory),
            None,
            Some(binding),
            None,
            false,
        )
    }

    fn background_state(
        orphan: bool,
    ) -> (Arc<CoreState>, prefrontal_test_support::ScratchDir, PathBuf) {
        let scratch = prefrontal_test_support::ScratchDir::new("background-foreign-keys");
        let sqlite_path = scratch.path().join("store.db");
        let descriptor = dev_descriptor("background-fk", sqlite_path.to_string_lossy());
        drop(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        if orphan {
            Connection::open(&sqlite_path).unwrap().execute_batch(
                "PRAGMA foreign_keys=OFF; INSERT INTO consult_usage_model
                (consult_id, model_key, calls, unmeasured, input_tokens, cached_input, cache_write, output_tokens, reasoning_tokens, retries_used)
                VALUES ('ct_background_orphan', 'test/model', 1, 0, 1, 0, 0, 1, 0, 0);"
            ).unwrap();
        }
        let store = Arc::new(
            AlfonsoCoreStore::open(&descriptor)
                .expect("untouched foreign key violations must not block start"),
        );
        assert_eq!(store.pre_start_foreign_key_report().checks, 0);
        let manager = Arc::new(ManagerRuntime::new_for_tests(
            Arc::clone(&store),
            scratch.path().join("subc.json"),
            sqlite_path.clone(),
            scratch.path().to_path_buf(),
        ));
        let state = Arc::new(CoreState {
            tool_control: Default::default(),
            store,
            catalog: None,
            manager: Arc::clone(&manager),
            harness_switch_drivers: Default::default(),
            breaker: Default::default(),
            _background_tasks: BackgroundTasks::default(),
            bus_health: Arc::new(std::sync::Mutex::new(
                prefrontal_core_module::bus::health::BusHealth::default(),
            )),
            projects_consumer: manager.shared_projects_consumer(),
            route_contexts: Default::default(),
        });
        let ledger = boot_breaker::ledger_path_for_store(&sqlite_path);
        (state, scratch, ledger)
    }

    fn foreign_key_finding(state: &CoreState) -> Option<Value> {
        let findings = prefrontal_core_module::diagnostics_findings::reply(
            prefrontal_core_module::diagnostics_findings::Inputs {
                store: &state.store,
                activity:
                    &prefrontal_core_module::session_activity::SessionActivityTracker::default(),
                report: &subc_client_rs::HealthReport::ok(),
                now: now_ms() as i64,
                candidacy: &Default::default(),
                unshipped_settled_work: &[],
            },
            json!({}),
            &prefrontal_core_module::diagnostics_findings::IdleChecks {
                awaiting: &|_| false,
                paused: &|_| false,
            },
        )
        .unwrap();
        findings["findings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|finding| finding["check"] == "store_foreign_keys")
            .cloned()
    }

    struct IntegrityLog(Arc<std::sync::Mutex<Vec<String>>>);
    impl tracing::Subscriber for IntegrityLog {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    use std::fmt::Write;
                    write!(self.0, " {}={value:?}", field.name()).unwrap();
                }
            }
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            if fields.0.contains("full foreign key check after start") {
                self.0.lock().unwrap().push(fields.0);
            }
        }
    }

    #[tokio::test]
    async fn untouched_orphan_starts_then_background_check_trips_persistent_breaker() {
        let (state, scratch, ledger) = background_state(true);
        assert!(state.breaker.is_none());
        state
            .store
            .set_cadence_silence_loops_enabled(now_ms() as i64)
            .unwrap();
        let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let capture = tracing::subscriber::set_default(IntegrityLog(Arc::clone(&logs)));
        run_background_foreign_key_check(&state, &ledger).await;
        drop(capture);
        let evidence = state
            .breaker
            .as_ref()
            .expect("background check must trip the serving breaker");
        assert!(
            evidence
                .boot_error
                .contains("consult_usage_model rowid 1 -> consult_usage_summary"),
            "{}",
            evidence.boot_error
        );
        assert!(state.store.is_read_only());
        assert!(state
            .store
            .set_cadence_silence_loops_enabled(now_ms() as i64)
            .unwrap_err()
            .to_string()
            .contains("readonly"));
        let refusal = breaker_method_gate(state.breaker.as_ref(), "work.create").unwrap();
        assert!(
            matches!(refusal, HandlerOutcome::Error { code, message } if code == "breaker_active" && message.contains(&evidence.boot_error))
        );
        assert!(breaker_method_gate(state.breaker.as_ref(), "work.list").is_none());
        assert!(
            served_dispatch("work.list", json!({}), &state.store, scratch.path())
                .unwrap()
                .is_array()
        );
        let handler = CoreHandler::new(
            prefrontal_core::MODULE_ID.into(),
            scratch.path().join("subc.json"),
            RequestLedger::new(),
            ProjectsRegistryConfig::default(),
        );
        assert!(handler.inner.state.set(Arc::clone(&state)).is_ok());
        let health = handler.health().await;
        assert_eq!(health.status, subc_client_rs::HealthStatus::Degraded);
        assert!(health.detail.unwrap().contains(&evidence.boot_error));
        let persisted: boot_breaker::StrikeLedger =
            serde_json::from_slice(&std::fs::read(&ledger).unwrap()).unwrap();
        assert!(
            persisted.breaker_tripped_at_ms.is_some(),
            "deploy-module.sh reads this marker"
        );
        assert_eq!(
            persisted.attempts.last().unwrap().error,
            evidence.boot_error
        );
        assert!(matches!(
            BootAttempt::begin(ledger, now_ms()).decision(),
            BootDecision::Breaker(_)
        ));
        let report = state.store.background_foreign_key_report().unwrap();
        assert_eq!(
            report.outcome,
            prefrontal_core_store::foreign_keys::BackgroundOutcome::Violations(
                evidence.boot_error.clone()
            )
        );
        let finding = foreign_key_finding(&state).unwrap();
        assert_eq!(finding["key"], "store_foreign_keys");
        assert_eq!(finding["summary"], evidence.boot_error);
        let logs = logs.lock().unwrap();
        assert_eq!(logs.len(), 1, "{logs:?}");
        assert!(
            logs[0].contains(&evidence.boot_error) && logs[0].contains("elapsed_ms="),
            "{logs:?}"
        );
    }

    #[tokio::test]
    async fn scan_errors_exhaust_retries_without_breaker_or_write_refusal() {
        use prefrontal_core_store::foreign_keys::BackgroundOutcome;
        let (state, scratch, ledger) = background_state(false);
        let mut attempts = 0;
        let mut delays = Vec::new();
        let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let capture = tracing::subscriber::set_default(IntegrityLog(Arc::clone(&logs)));
        run_background_foreign_key_check_with(
            &state,
            &ledger,
            || {
                attempts += 1;
                std::future::ready(Err(prefrontal_core_store::CoreStoreError::new(format!(
                    "injected reader failure {attempts}"
                ))))
            },
            |delay| {
                delays.push(delay);
                assert!(!state.store.is_read_only());
                state
                    .store
                    .set_cadence_silence_loops_enabled(now_ms() as i64)
                    .unwrap();
                std::future::ready(())
            },
        )
        .await;
        drop(capture);
        assert!(
            state.breaker.is_none(),
            "scan failures are unknown integrity, not breaker evidence"
        );
        assert!(!state.store.is_read_only());
        assert!(
            !ledger.exists(),
            "an incomplete scan must not persist a boot strike"
        );
        assert!(breaker_method_gate(state.breaker.as_ref(), "work.create").is_none());
        state
            .store
            .set_cadence_silence_loops_enabled(now_ms() as i64)
            .unwrap();
        assert_eq!(attempts, 3);
        assert_eq!(
            delays,
            [
                std::time::Duration::from_secs(30),
                std::time::Duration::from_secs(120)
            ]
        );
        let report = state.store.background_foreign_key_report().unwrap();
        assert_eq!(report.attempts, 3);
        assert_eq!(
            report.outcome,
            BackgroundOutcome::Incomplete("prefrontal store: injected reader failure 3".into())
        );
        let finding = foreign_key_finding(&state).unwrap();
        assert!(finding["summary"]
            .as_str()
            .unwrap()
            .contains("could not finish"));
        assert!(finding["summary"]
            .as_str()
            .unwrap()
            .contains("injected reader failure 3"));
        assert_eq!(finding["samples"][0]["scan_complete"], false);
        assert_eq!(finding["samples"][0]["attempts"], 3);
        assert_eq!(
            finding["samples"][0]["error"],
            "prefrontal store: injected reader failure 3"
        );
        let handler = CoreHandler::new(
            prefrontal_core::MODULE_ID.into(),
            scratch.path().join("subc.json"),
            RequestLedger::new(),
            ProjectsRegistryConfig::default(),
        );
        assert!(handler.inner.state.set(Arc::clone(&state)).is_ok());
        let health = handler.health().await;
        assert_eq!(health.status, subc_client_rs::HealthStatus::Degraded);
        let detail = health.detail.unwrap();
        assert!(
            detail.contains("could not finish") && detail.contains("injected reader failure 3"),
            "{detail}"
        );
        assert!(!ledger.exists());
        state
            .store
            .set_cadence_silence_loops_enabled(now_ms() as i64)
            .unwrap();
        let logs = logs.lock().unwrap();
        assert_eq!(logs.len(), 1, "{logs:?}");
        assert!(
            logs[0].contains("full foreign key check after start could not finish")
                && logs[0].contains("injected reader failure 3")
        );
    }

    #[tokio::test]
    async fn scan_error_retry_stops_on_clean_result_without_a_finding() {
        use prefrontal_core_store::foreign_keys::{BackgroundOutcome, ForeignKeyScan};
        let (state, _scratch, ledger) = background_state(false);
        let mut attempts = 0;
        let mut delays = Vec::new();
        run_background_foreign_key_check_with(
            &state,
            &ledger,
            || {
                attempts += 1;
                std::future::ready(if attempts == 1 {
                    Err(prefrontal_core_store::CoreStoreError::new(
                        "injected busy read".into(),
                    ))
                } else {
                    Ok(ForeignKeyScan::Clean)
                })
            },
            |delay| {
                delays.push(delay);
                std::future::ready(())
            },
        )
        .await;
        assert_eq!(attempts, 2);
        assert_eq!(delays, [std::time::Duration::from_secs(30)]);
        assert!(state.breaker.is_none());
        assert!(!state.store.is_read_only());
        assert!(!ledger.exists());
        state
            .store
            .set_cadence_silence_loops_enabled(now_ms() as i64)
            .unwrap();
        let report = state.store.background_foreign_key_report().unwrap();
        assert_eq!(report.attempts, 2);
        assert_eq!(report.outcome, BackgroundOutcome::Clean);
        assert!(foreign_key_finding(&state).is_none());
    }

    #[tokio::test]
    async fn clean_background_check_logs_once_and_keeps_writes_working() {
        let (state, _scratch, ledger) = background_state(false);
        let writer_before = state.store.writer_access_call_count();
        let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let capture = tracing::subscriber::set_default(IntegrityLog(Arc::clone(&logs)));
        run_background_foreign_key_check(&state, &ledger).await;
        drop(capture);
        assert_eq!(
            state.store.writer_access_call_count(),
            writer_before,
            "the scan must never enter the writer"
        );
        assert!(state.breaker.is_none());
        assert!(!state.store.is_read_only());
        assert!(!ledger.exists());
        state
            .store
            .set_cadence_silence_loops_enabled(now_ms() as i64)
            .unwrap();
        state
            .store
            .set_cadence_silence_loops_enabled(now_ms() as i64)
            .unwrap();
        assert_eq!(
            state.store.background_foreign_key_report().unwrap().outcome,
            prefrontal_core_store::foreign_keys::BackgroundOutcome::Clean
        );
        let logs = logs.lock().unwrap();
        assert_eq!(logs.len(), 1, "{logs:?}");
        assert!(
            logs[0].contains("full foreign key check after start: clean")
                && logs[0].contains("elapsed_ms="),
            "{logs:?}"
        );
    }

    #[tokio::test]
    async fn tripped_boot_serves_cross_seat_reads_and_refuses_writes_without_cadences() {
        let directory = directory("trip");
        std::fs::create_dir_all(&directory).unwrap();
        let sqlite_path = directory.join(prefrontal_core::module_name!(".db"));
        let descriptor = dev_descriptor("breaker-serving-test", sqlite_path.to_string_lossy());
        // A degraded boot can read an existing board, but cannot register one.
        // Seed the live head residence and board while the store is writable;
        // caller-supplied primary flags do not confer registry authority.
        {
            use prefrontal_core_store::agent_registry::{
                AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
            };
            let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
            let binding = store.ensure_local_machine_binding().unwrap();
            store
                .create_agent_row(&CreateAgentRow {
                    name: "Board owner".into(),
                    tag: "breaker-board-owner".into(),
                    role: AgentRole::WorkspaceHead,
                    project_id: None,
                    workspace_id: Some("breaker-workspace".into()),
                    persona_ref: None,
                    residence: AgentResidence {
                        machine_id: binding.machine_id,
                        harness: ResidenceHarness::OpenCode,
                        address_json:
                            json!({"version": 1, "server": "breaker", "session": "seat-a"})
                                .to_string(),
                        epoch: 0,
                        state: ResidenceState::Live,
                    },
                    created_at_ms: 1,
                })
                .unwrap();
        }
        let schema_version_before: i64 = Connection::open(&sqlite_path)
            .unwrap()
            .query_row("PRAGMA schema_version", [], |row| row.get(0))
            .unwrap();

        let ledger_path = boot_breaker::ledger_path_for_store(&sqlite_path);
        let boot_error = "migration 115 refused stored spec document prose";
        for at_ms in [10, 20] {
            let attempt = BootAttempt::begin(ledger_path.clone(), at_ms);
            assert_eq!(attempt.decision(), &BootDecision::Normal);
            attempt.record_failure("store_open", boot_error);
        }
        let third = BootAttempt::begin(ledger_path, 30);
        let BootDecision::Breaker(evidence) = third.decision() else {
            panic!("third same-signature attempt did not trip");
        };

        let store = open_store_read_only(&descriptor).unwrap();
        assert!(store.is_read_only());
        let schema_version_after: i64 =
            Connection::open_with_flags(&sqlite_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap()
                .query_row("PRAGMA schema_version", [], |row| row.get(0))
                .unwrap();
        assert_eq!(schema_version_after, schema_version_before);

        let agent = store
            .find_live_agent_id_by_residence_session("opencode", "seat-a")
            .unwrap()
            .unwrap();
        let board =
            served_dispatch("board.state", json!({"agentId":agent}), &store, &directory).unwrap();
        assert!(board.get("blocks").is_some());
        assert!(served_dispatch(
            "peer.list_inbox",
            json!({
                "toSessionID": "seat-b",
                "callerDirectory": directory,
                "limit": 20,
            }),
            &store,
            &directory,
        )
        .unwrap()
        .is_array());
        assert_eq!(
            served_dispatch(
                "ask.get",
                json!({ "requestID": "ask-missing" }),
                &store,
                &directory,
            )
            .unwrap(),
            Value::Null
        );
        assert!(served_dispatch("work.list", json!({}), &store, &directory)
            .unwrap()
            .is_array());

        let manager = Arc::new(ManagerRuntime::new_for_tests(
            Arc::clone(&store),
            directory.join("subc.json"),
            sqlite_path,
            directory.clone(),
        ));
        assert!(manager
            .dispatch(
                "athena.list_consults",
                json!({"callerSession": "breaker-test"}),
            )
            .await
            .unwrap()
            .get("consults")
            .is_some());

        let health = breaker_health_report(evidence);
        assert_eq!(health.status, subc_client_rs::HealthStatus::Degraded);
        assert!(health
            .detail
            .as_deref()
            .is_some_and(|detail| detail.contains(boot_error)));
        assert_eq!(health.metrics.as_ref().unwrap()["attempts"], 2);

        assert!(!breaker_allows_method("work.create"));
        match breaker_method_gate(Some(evidence), "work.create").unwrap() {
            HandlerOutcome::Error { code, message } => {
                assert_eq!(code, "breaker_active");
                assert!(message.contains(boot_error));
                assert!(message.contains("after 2 failed boots"));
                assert!(!message.contains("attempts:"));
                assert!(message.contains("first_failure_at_ms: 10"));
            }
            _ => panic!("write gate returned an unexpected outcome"),
        }

        match error_outcome(
            "store_error",
            "query failed: breaker_schema_skew: no such column: newer_field",
        ) {
            HandlerOutcome::Error { code, message } => {
                assert_eq!(code, "breaker_schema_skew");
                assert!(message.starts_with("breaker_schema_skew:"));
                assert!(message.contains("no such column: newer_field"));
            }
            _ => panic!("schema skew did not produce a typed error"),
        }

        let tasks = start_background_tasks(&manager, Arc::clone(&store), true);
        assert!(tasks._handles.is_empty());
    }
}

#[test]
fn only_the_store_that_the_service_names_is_opened() {
    let named = serde_json::to_value(prefrontal_core_store::dev_descriptor("named", "x.db"));
    let descriptor = resolve_storage_descriptor(&Some(named.unwrap())).unwrap();
    assert!(matches!(descriptor.backend, StorageBackend::Sqlite { path } if path == "x.db"));
    let refusal = resolve_storage_descriptor(&None).unwrap_err().to_string();
    assert!(refusal.contains("named no place"), "{refusal}");
}

#[cfg(test)]
mod print_manifest_tests;

#[cfg(test)]
#[path = "runtime_tests/room_driver_contract.rs"]
mod room_driver_contract;
#[cfg(test)]
mod rooms_read_tests;

#[cfg(test)]
#[path = "rooms_read_vectors_tests.rs"]
mod rooms_read_vectors;

#[cfg(test)]
mod ask_push_reply_tests;
#[cfg(test)]
#[path = "runtime_tests/others/authority.rs"]
mod authority_tests;
#[cfg(test)]
mod awaited_work_route_tests;
#[cfg(test)]
mod inbox_module_post_tests;
#[cfg(test)]
mod worker_escape_route_tests;

#[cfg(test)]
mod broca_ask_tool_tests {
    use super::*;
    include!("held_worker_ask_tests.rs");
    mod ask_head_agent_vector;
    mod runner_head_ask_tests;
    use prefrontal_core::manager::RecordTaskInput;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    const TASK_ID: &str = "bg_broca_ask";
    const SESSION: &str = "ses_broca_child";

    /// A CoreState over a fresh migrated store holding one running Broca task
    /// bound to `SESSION`. No background cadences are started.
    fn state_with_running_broca_task() -> Arc<CoreState> {
        state_with_running_broca_task_with_database().0
    }

    fn state_with_running_broca_task_with_database() -> (Arc<CoreState>, PathBuf) {
        let root = prefrontal_test_support::scratch_root().join(format!(
            "broca-ask-tool-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&root).unwrap();
        let sqlite_path = root.join("store.sqlite");
        let store: SharedStore = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                "broca-ask-tool-test",
                sqlite_path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: TASK_ID.into(),
                    parent_session_id: Some("ses_parent".into()),
                    agent: Some("mason".into()),
                    substrate: Some("broca".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .set_task_session(TASK_ID, SESSION, task.row_version, 2)
            .unwrap();
        // The running worker has already received its planned initial send.
        store.set_task_substrate_run_json(TASK_ID, Some(&json!({
            "plan": {"identity": "fixture", "composition_digest": "fixture", "send_id": "initial", "baseline": {"state": "loaded"}}
        }).to_string()), 2).unwrap();
        let manager = Arc::new(ManagerRuntime::new_for_tests(
            Arc::clone(&store),
            root.join("subc.json"),
            sqlite_path.clone(),
            root.clone(),
        ));
        let projects_consumer = manager.shared_projects_consumer();
        let state = Arc::new(CoreState {
            tool_control: Default::default(),
            store,
            catalog: None,
            manager: Arc::clone(&manager),
            harness_switch_drivers: Default::default(),
            breaker: Default::default(),
            _background_tasks: BackgroundTasks::default(),
            bus_health: Arc::new(std::sync::Mutex::new(
                prefrontal_core_module::bus::health::BusHealth::default(),
            )),
            projects_consumer,
            route_contexts: Arc::new(std::sync::Mutex::new(RouteBindings::default())),
        });
        (state, sqlite_path)
    }

    fn route(session: &str) -> RouteContext {
        RouteContext {
            held_reply_v1: false,
            daemon_stamped_desktop: false,
            tool_result_v1: false,
            call_keepalive_v1: false,
            call_yield_v1: false,
            route_origin_path: PathBuf::from("/tmp/route-origin"),
            classified_project_id: Some("pj-test".to_string()),
            provisional: false,
            provisional_since: None,
            generation: Some(1),
            active_identity_aware: true,
            harness: "broca".to_string(),
            session: session.to_string(),
            surface: RouteSurface::Management,
            fed_operator: false,
            principal: None,
            carrier: None,
            scope: None,
        }
    }

    async fn ask(
        state: &Arc<CoreState>,
        session: &str,
        tool_call_id: &str,
        question: &str,
    ) -> Value {
        ask_with_limit(
            state,
            session,
            tool_call_id,
            question,
            std::time::Duration::ZERO,
        )
        .await
    }

    async fn ask_with_limit(
        state: &Arc<CoreState>,
        session: &str,
        tool_call_id: &str,
        question: &str,
        limit: std::time::Duration,
    ) -> Value {
        let call = ToolCallEnvelope {
            name: "ask".into(),
            arguments: json!({ "question": question }),
            tool_call_id: Some(tool_call_id.into()),
            ..Default::default()
        };
        let outcome = handle_ask_tool_call_for_test(
            Arc::clone(state),
            route(session),
            call,
            "unused-fallback".into(),
            limit,
        )
        .await;
        match outcome {
            HandlerOutcome::Response(body) => serde_json::from_slice(&body).unwrap(),
            _ => panic!("ask tool returned a non-response outcome"),
        }
    }

    async fn wait_until_recorded(state: &CoreState, id: &str) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while state.store.get(id).unwrap().is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ask must be recorded before it waits");
    }

    fn pending_ids(state: &Arc<CoreState>) -> Vec<String> {
        state
            .store
            .list_pending_parent_asks_for_task(TASK_ID)
            .unwrap()
            .into_iter()
            .map(|ask| ask.request_id)
            .collect()
    }

    #[tokio::test]
    async fn elicitation_c9_worker_ask_tool_persists_its_verified_owning_head() {
        use subc_protocol::scope::{
            ParentState, ScopeAttributes, ScopeKind, ScopeParent, ScopeStamp,
        };
        use subc_protocol::Principal;
        let state = state_with_running_broca_task();
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };
        let machine = state.store.ensure_local_machine_binding().unwrap();
        let agent = state
            .store
            .claim_for_create(
                &CreateAgentRow {
                    name: "ALF".into(),
                    tag: "alf".into(),
                    role: AgentRole::Assistant,
                    project_id: None,
                    workspace_id: None,
                    persona_ref: None,
                    residence: AgentResidence {
                        machine_id: machine.machine_id,
                        harness: ResidenceHarness::OpenCode,
                        address_json: json!({"server":"srv","session":"ses_parent","version":1})
                            .to_string(),
                        epoch: 0,
                        state: ResidenceState::Live,
                    },
                    created_at_ms: 1,
                },
                None,
            )
            .unwrap()
            .agent_id;
        state
            .store
            .reconcile_session_scopes(now_ms() as i64, 60_000)
            .unwrap();
        let head = state
            .store
            .session_scope_for_agent(&agent)
            .unwrap()
            .unwrap();
        let worker = state
            .store
            .session_scope_for_task(TASK_ID)
            .unwrap()
            .unwrap();
        let owner = Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        };
        let head_stamp = ScopeStamp::new(
            owner.clone(),
            head.scope_ref.clone(),
            head.scope_epoch,
            ScopeKind::Head,
        )
        .with_attributes(
            ScopeAttributes::new()
                .with_agent_id(Some(agent.clone()))
                .with_delegates(true),
        )
        .with_owner_authorized(true);
        struct Reader(ScopeStamp);
        #[async_trait]
        impl prefrontal_core_module::ask_head::AskHeadScopeReader for Reader {
            async fn parent(&self, _: &ScopeParent) -> Result<ScopeStamp, String> {
                Ok(self.0.clone())
            }
        }
        state
            .manager
            .set_ask_head_scope_reader(Arc::new(Reader(head_stamp)));
        let mut route = route(SESSION);
        route.scope = Some(
            ScopeStamp::new(
                owner.clone(),
                worker.scope_ref,
                worker.scope_epoch,
                ScopeKind::Worker,
            )
            .with_parent(Some(ScopeParent::new(
                owner,
                head.scope_ref,
                head.scope_epoch,
            )))
            .with_parent_state(Some(ParentState::Linked))
            .with_owner_authorized(true),
        );
        handle_ask_tool_call_for_test(
            state.clone(),
            route,
            ToolCallEnvelope {
                name: "ask".into(),
                arguments: json!({"question":"Which route?"}),
                tool_call_id: Some("placement".into()),
                ..Default::default()
            },
            "unused".into(),
            std::time::Duration::ZERO,
        )
        .await;
        let id = deterministic_tool_ask_request_id(SESSION, "placement");
        let projection =
            dispatch::dispatch("ask.get", json!({"requestID":id}), &state.store, None).unwrap();
        assert_eq!(projection["headAgentId"], agent);
        assert_eq!(projection["askerSessionID"], SESSION);
    }

    #[tokio::test]
    async fn scoped_broca_worker_ask_returns_the_parent_answer_as_tool_result() {
        use subc_protocol::scope::{ScopeKind, ScopeStamp};
        use subc_protocol::Principal;
        let state = state_with_running_broca_task();
        let route = RouteContext {
            surface: RouteSurface::ToolProvider,
            principal: Some("reserved:broca".into()),
            carrier: Some(Principal::Reserved {
                module_id: "broca".into(),
            }),
            scope: Some(
                ScopeStamp::new(
                    Principal::Reserved {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    "0123456789abcdef0123456789abcdef",
                    1,
                    ScopeKind::Worker,
                )
                .with_owner_authorized(true),
            ),
            ..route(SESSION)
        };
        let call = ToolCallEnvelope {
            name: "ask".into(),
            arguments: json!({"question": "Which public route owns this operation?"}),
            tool_call_id: Some("scoped-question".into()),
            ..Default::default()
        };
        check_scoped_carrier_operation(&state, Some(&route), &call.name, &call.arguments).unwrap();
        let held = tokio::spawn(handle_ask_tool_call_for_test(
            Arc::clone(&state),
            route,
            call,
            "unused".into(),
            std::time::Duration::from_secs(2),
        ));
        let id = deterministic_tool_ask_request_id(SESSION, "scoped-question");
        wait_until_recorded(&state, &id).await;
        assert!(
            !held.is_finished(),
            "ask returned before its parent answered"
        );
        state
            .store
            .persist_answer(&id, "Use the project route.", now_ms() as i64)
            .unwrap();
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(1), held)
            .await
            .expect("answer must release held ask")
            .unwrap();
        let HandlerOutcome::Response(body) = outcome else {
            panic!("scoped worker ask must reach its normal handler");
        };
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["isError"], false, "{reply}");
        assert_eq!(
            reply["content"][0]["text"], "Use the project route.",
            "{reply}"
        );
        assert!(pending_ids(&state).is_empty());
        assert!(state.store.get(&id).unwrap().unwrap().consumed_at.is_some());
        assert_eq!(
            state.store.get(&id).unwrap().unwrap().question,
            "Which public route owns this operation?"
        );
    }

    #[tokio::test]
    async fn worker_tool_ask_accepts_questions_over_user_question_limit() {
        let state = state_with_running_broca_task();
        let question = "🧭".repeat(241);
        let reply = ask(&state, SESSION, "long-question", &question).await;

        assert_eq!(reply["isError"], json!(false), "{reply}");
        assert_eq!(reply["structuredContent"]["status"], "still_waiting");
        let id = deterministic_tool_ask_request_id(SESSION, "long-question");
        let stored = state
            .store
            .get(&id)
            .unwrap()
            .expect("worker tool asks are stored");
        assert_eq!(stored.question.chars().count(), 241);
    }

    #[tokio::test(start_paused = true)]
    async fn held_ask_wakes_on_commit_without_fast_polling() {
        use prefrontal_core_module::broca_ask::WaitOutcome;
        use std::future::Future;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Poll, Wake, Waker};
        use std::time::Duration;

        #[derive(Default)]
        struct WakeCount(AtomicUsize);
        impl Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let state = state_with_running_broca_task();
        let reply = ask(&state, SESSION, "commit-wake", "Pick a route?").await;
        assert_eq!(reply["structuredContent"]["status"], "still_waiting");
        let id = deterministic_tool_ask_request_id(SESSION, "commit-wake");
        let _gate = state
            .manager
            .inbox
            .try_lock_broca_ask_delivery(&id)
            .unwrap();
        let mut held = Box::pin(
            state
                .manager
                .wait_for_broca_ask(&id, Duration::from_secs(2)),
        );
        let wakes = Arc::new(WakeCount::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut context = Context::from_waker(&waker);
        assert!(held.as_mut().poll(&mut context).is_pending());

        // An idle ask must not wake every 100 ms, but an answer must wake it
        // without advancing the clock to the backstop or the tool deadline.
        tokio::time::advance(Duration::from_millis(200)).await;
        assert_eq!(wakes.0.load(Ordering::SeqCst), 0, "idle ask polled");
        state
            .store
            .persist_answer(&id, "project route", now_ms() as i64)
            .unwrap();
        assert!(
            wakes.0.load(Ordering::SeqCst) > 0,
            "answer did not wake ask"
        );
        assert!(matches!(
            held.as_mut().poll(&mut context),
            Poll::Ready(Ok(WaitOutcome::Answer(answer))) if answer == "project route"
        ));
    }

    #[tokio::test]
    async fn tool_answer_is_not_also_injected_as_a_message() {
        let state = state_with_running_broca_task();
        let worker_state = Arc::clone(&state);
        let held = tokio::spawn(async move {
            ask_with_limit(
                &worker_state,
                &format!("alfonso:{SESSION}"),
                "call-1",
                "Pick a route?",
                std::time::Duration::from_secs(2),
            )
            .await
        });
        let id = deterministic_tool_ask_request_id(SESSION, "call-1");
        wait_until_recorded(&state, &id).await;
        state
            .store
            .persist_answer(&id, "project route", now_ms() as i64)
            .unwrap();
        // Attempt message delivery while the call still owns the ask, then
        // again after the tool result has consumed it.
        state
            .manager
            .work
            .deliver_answered_llm_runner_parent_asks(&state.manager.work_context(), now_ms() as i64)
            .await;
        let reply = held.await.unwrap();
        assert_eq!(reply["content"][0]["text"], "project route");
        state
            .manager
            .work
            .deliver_answered_llm_runner_parent_asks(&state.manager.work_context(), now_ms() as i64)
            .await;
        let item = state
            .store
            .inbox_core_item_by_source("parent_answer_to_worker", "key", &id)
            .unwrap()
            .expect("the producer transaction retains its historical edition");
        assert_eq!(
            item.state,
            cortexkit_role_agent_inbox::read::ItemState::Retired
        );
        assert_eq!(item.retired_reason.as_deref(), Some("obsolete"));
        assert!(
            item.attempt_id.is_none(),
            "a tool-delivered answer cannot acquire message custody"
        );
        // Replaying the same call must not return a second copy either.
        let replay = ask(&state, SESSION, "call-1", "Pick a route?").await;
        assert_eq!(replay["structuredContent"]["status"], "message_delivery");
        assert!(!replay["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("project route"));
    }

    #[tokio::test]
    async fn worker_cancel_releases_the_held_ask() {
        let state = state_with_running_broca_task();
        let worker_state = Arc::clone(&state);
        let held = tokio::spawn(async move {
            ask_with_limit(
                &worker_state,
                SESSION,
                "call-1",
                "Pick?",
                std::time::Duration::from_secs(2),
            )
            .await
        });
        let id = deterministic_tool_ask_request_id(SESSION, "call-1");
        wait_until_recorded(&state, &id).await;
        state
            .store
            .mark_canceled_for_task(TASK_ID, now_ms() as i64)
            .unwrap();
        let reply = tokio::time::timeout(std::time::Duration::from_secs(1), held)
            .await
            .expect("task cancel must release held ask")
            .unwrap();
        assert_eq!(
            reply["content"][0]["text"],
            prefrontal_core_module::broca_ask::CANCELLED_PROCEED_TEXT
        );
        assert!(state
            .manager
            .inbox
            .try_lock_broca_ask_delivery(&id)
            .is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn route_cancel_drops_the_wait_and_releases_delivery_gate() {
        use prefrontal_core_module::call_keepalive::testing::Recording;
        use tokio::time::{Duration, Instant};

        let state = state_with_running_broca_task();
        let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
        let pulses = Arc::new(Recording::default());
        let wire = pulses.clone();
        let started = Instant::now();
        let worker = state.clone();
        let held = tokio::spawn(async move {
            handle_ask_tool_call_until_cancelled(
                worker,
                route(SESSION),
                ToolCallEnvelope {
                    name: "ask".into(),
                    arguments: json!({"question": "Pick?"}),
                    tool_call_id: Some("call-1".into()),
                    ..Default::default()
                },
                "unused".into(),
                Duration::from_secs(110),
                Some(wire.as_ref()),
                async move {
                    let _ = cancelled.await;
                },
            )
            .await
        });
        let id = deterministic_tool_ask_request_id(SESSION, "call-1");
        wait_until_recorded(&state, &id).await;
        for _ in 0..2 {
            tokio::time::advance(Duration::from_secs(30)).await;
            tokio::task::yield_now().await;
        }
        cancel.send(()).unwrap();
        let HandlerOutcome::Response(body) =
            tokio::time::timeout(std::time::Duration::from_secs(1), held)
                .await
                .expect("route cancel must release held ask")
                .unwrap()
        else {
            panic!("expected tool reply")
        };
        let reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(reply["isError"], true);
        assert_eq!(reply["content"][0]["text"], "ask was canceled.");
        assert!(state.store.get(&id).unwrap().unwrap().canceled_at.is_none());
        assert!(state
            .store
            .persist_answer(&id, "Still answerable", now_ms() as i64)
            .is_ok());
        tokio::time::advance(Duration::from_secs(90)).await;
        let frames = pulses.0.lock().unwrap();
        assert_eq!(frames.len(), 2);
        for (index, (at, body)) in frames.iter().enumerate() {
            assert!((*at - started).as_millis() <= (index as u128 + 1) * 30_000 + 100);
            assert_eq!(body.as_slice(), br#"{"kind":"keepalive"}"#);
        }
        assert!(state
            .manager
            .inbox
            .try_lock_broca_ask_delivery(&id)
            .is_some());
    }

    #[tokio::test]
    async fn expired_wait_leaves_the_message_fallback_available() {
        let state = state_with_running_broca_task();
        let reply = ask_with_limit(
            &state,
            SESSION,
            "call-1",
            "Pick?",
            std::time::Duration::from_millis(10),
        )
        .await;
        assert_eq!(reply["structuredContent"]["status"], "still_waiting");
        let text = reply["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("answer arrives as your next message")
                && text.contains("Do not ask again")
        );
        let id = deterministic_tool_ask_request_id(SESSION, "call-1");
        assert!(state.store.get(&id).unwrap().unwrap().consumed_at.is_none());
        state
            .store
            .persist_answer(&id, "project route", now_ms() as i64)
            .unwrap();
        state
            .manager
            .work
            .deliver_answered_llm_runner_parent_asks(&state.manager.work_context(), now_ms() as i64)
            .await;
        let item = state
            .store
            .inbox_core_item_by_source("parent_answer_to_worker", "key", &id)
            .unwrap()
            .expect("expired tool wait retains the actual worker inbox unit");
        assert_eq!(
            item.state,
            cortexkit_role_agent_inbox::read::ItemState::Pending
        );
        assert_eq!(item.source["message_delivery_owned"], true);
        assert!(item.attempt_id.is_none());
        assert!(state.store.get(&id).unwrap().unwrap().consumed_at.is_none());
        let replay = ask(&state, SESSION, "call-1", "Pick?").await;
        assert_eq!(replay["structuredContent"]["status"], "message_delivery");
        assert!(!replay["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("project route"));
    }

    #[tokio::test]
    async fn auto_proceed_releases_the_held_ask_with_the_default() {
        let state = state_with_running_broca_task();
        let id = deterministic_tool_ask_request_id(SESSION, "call-1");
        // Broca currently has no default_decision argument. Replaying a durable
        // ask with a recorded policy default still follows the same held path.
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": id, "recipientKind": "parent_session", "askerSessionID": SESSION,
            "taskID": TASK_ID, "parentSessionID": "ses_parent", "ownerInstanceID": BROCA_SUBSTRATE_OWNER,
            "question": "Pick?", "defaultDecision": "Use the safe route.", "blocking": true,
        })).unwrap();
        state.store.record(&input).unwrap();
        let worker_state = Arc::clone(&state);
        let held = tokio::spawn(async move {
            ask_with_limit(
                &worker_state,
                SESSION,
                "call-1",
                "Pick?",
                std::time::Duration::from_secs(2),
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while state
                .manager
                .inbox
                .try_lock_broca_ask_delivery(&id)
                .is_some()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("replayed ask must hold the delivery gate");
        state
            .store
            .mark_auto_proceeded(&id, now_ms() as i64)
            .unwrap();
        let reply = tokio::time::timeout(std::time::Duration::from_secs(1), held)
            .await
            .expect("auto-proceed must release held ask")
            .unwrap();
        assert_eq!(reply["content"][0]["text"], "Use the safe route.");
        assert!(state.store.get(&id).unwrap().unwrap().consumed_at.is_some());
    }

    #[tokio::test]
    async fn second_ask_while_one_is_open_names_the_open_request_and_records_nothing() {
        let state = state_with_running_broca_task();
        let first = ask(&state, SESSION, "call-1", "Opt-in or opt-out?").await;
        assert_eq!(first["isError"], json!(false), "{first}");
        let first_id = first["structuredContent"]["request_id"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(first["structuredContent"].get("already_open").is_none());

        // The Broca route spelling of the session must resolve to the same task.
        let second = ask(
            &state,
            &format!("alfonso:{SESSION}"),
            "call-2",
            "Which route owns it?",
        )
        .await;
        assert_eq!(second["isError"], json!(false), "{second}");
        let structured = &second["structuredContent"];
        assert_eq!(structured["parked"], json!(true));
        assert_eq!(structured["already_open"], json!(true));
        assert_eq!(structured["request_id"], json!(first_id));
        let note = structured["note"].as_str().unwrap();
        assert!(note.contains(&first_id), "{note}");
        assert!(note.contains("Opt-in or opt-out?"), "{note}");
        // The model reads the note as plain text, not the reply as JSON.
        assert_eq!(second["content"][0]["text"], json!(note), "{second}");

        assert_eq!(pending_ids(&state), vec![first_id]);
        let second_id = deterministic_tool_ask_request_id(SESSION, "call-2");
        assert!(state.store.get(&second_id).unwrap().is_none());
    }

    #[tokio::test]
    async fn ask_after_the_open_one_is_answered_records_normally() {
        let state = state_with_running_broca_task();
        let first = ask(&state, SESSION, "call-1", "Opt-in or opt-out?").await;
        let first_id = first["structuredContent"]["request_id"]
            .as_str()
            .unwrap()
            .to_string();
        state
            .store
            .persist_answer(&first_id, "opt-in", now_ms() as i64)
            .unwrap();

        let second = ask(&state, SESSION, "call-2", "Which route owns it?").await;
        assert_eq!(second["isError"], json!(false), "{second}");
        let structured = &second["structuredContent"];
        assert!(structured.get("already_open").is_none(), "{second}");
        let second_id = deterministic_tool_ask_request_id(SESSION, "call-2");
        assert_eq!(structured["request_id"], json!(second_id));
        assert_eq!(pending_ids(&state), vec![second_id.clone()]);
        assert_eq!(
            state.store.get(&second_id).unwrap().unwrap().question,
            "Which route owns it?"
        );
    }

    fn record_permission_steer(state: &CoreState, acknowledged: bool) -> String {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::{IntentOutcome, RecordIntentInput};
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID":"acc_still_open","recipientKind":"parent_session",
            "askerSessionID":SESSION,"taskID":TASK_ID,"parentSessionID":"ses_parent",
            "question":"glob returned access_pending","blocking":true,"askedAt":3
        }))
        .unwrap();
        state
            .store
            .record_tool_permission_notice(
                "acc_still_open",
                "head_ask",
                "{}",
                Some(&input),
                None,
                &[],
                3,
            )
            .unwrap();
        let steer = "Drop the refused glob; continue from the candidate in your worktree.";
        state
            .store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "permission-steer".into(),
                    task_id: Some(TASK_ID.into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some(SESSION.into()),
                    owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    reconcile_deadline: None,
                    payload_json: json!({"tool_permission_steer_id":"acc_still_open",
                "parts":[{"type":"text","text":steer}]})
                    .to_string(),
                },
                4,
            )
            .unwrap();
        if acknowledged {
            state
                .store
                .settle_intent(
                    "permission-steer",
                    0,
                    &IntentOutcome::Completed {
                        result_json:
                            json!({"tool_permission_steer_admitted":true,"run_id":"new-turn"})
                                .to_string(),
                    },
                    5,
                )
                .unwrap();
        }
        steer.into()
    }

    #[tokio::test]
    async fn permission_steered_worker_ask_quotes_head_and_does_not_repark() {
        let state = state_with_running_broca_task();
        let steer = record_permission_steer(&state, true);
        let reply = ask(
            &state,
            SESSION,
            "after-permission-steer",
            "What about acc_still_open?",
        )
        .await;
        let structured = &reply["structuredContent"];
        assert_eq!(reply["isError"], false, "{reply}");
        assert_eq!(structured["parked"], false, "{reply}");
        assert_eq!(structured["status"], "head_steered");
        assert_eq!(structured["request_id"], "acc_still_open");
        assert_eq!(structured["steer"], steer);
        let note = structured["note"].as_str().unwrap();
        assert!(
            note.contains(&steer) && note.contains("continue without the refused permission"),
            "{note}"
        );
        assert!(!note.contains("end your turn"), "{note}");
        assert!(state
            .store
            .get(&deterministic_tool_ask_request_id(
                SESSION,
                "after-permission-steer"
            ))
            .unwrap()
            .is_none());
        let permission = state.store.get("acc_still_open").unwrap().unwrap();
        assert!(permission.answered_at.is_none() && permission.canceled_at.is_none());

        let prose: RecordAskInput = serde_json::from_value(json!({
            "requestID":"ask_new_decision","recipientKind":"parent_session",
            "askerSessionID":SESSION,"taskID":TASK_ID,"parentSessionID":"ses_parent",
            "question":"A new decision?","blocking":true
        }))
        .unwrap();
        state.store.record(&prose).unwrap();
        let reply = ask(&state, SESSION, "after-prose-ask", "Which decision?").await;
        assert_eq!(reply["structuredContent"]["parked"], true);
        assert_eq!(reply["structuredContent"]["request_id"], "ask_new_decision");
    }

    #[tokio::test]
    async fn permission_ask_without_acknowledged_steer_still_parks() {
        let state = state_with_running_broca_task();
        record_permission_steer(&state, false);
        let reply = ask(
            &state,
            SESSION,
            "before-permission-steer",
            "What about the permission?",
        )
        .await;
        assert_eq!(reply["structuredContent"]["parked"], true, "{reply}");
        assert_eq!(reply["structuredContent"]["request_id"], "acc_still_open");
        assert!(reply["structuredContent"]["note"]
            .as_str()
            .unwrap()
            .contains("end your turn"));
    }

    #[tokio::test]
    async fn ask_from_an_unknown_session_is_still_refused() {
        let state = state_with_running_broca_task();
        let reply = ask(&state, "ses_nobody", "call-1", "Anyone there?").await;
        assert_eq!(reply["isError"], json!(true), "{reply}");
        assert!(reply["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("only available from a managed background task session"));
        assert!(pending_ids(&state).is_empty());
    }

    async fn append(state: &Arc<CoreState>, session: &str, request_id: &str, text: &str) -> Value {
        let call = ToolCallEnvelope {
            name: "ask".into(),
            arguments: json!({ "action": "append", "request_id": request_id, "text": text }),
            tool_call_id: Some(format!("append-{text}")),
            ..Default::default()
        };
        let outcome = handle_ask_tool_call_for_test(
            Arc::clone(state),
            route(session),
            call,
            "unused-fallback".into(),
            std::time::Duration::ZERO,
        )
        .await;
        match outcome {
            HandlerOutcome::Response(body) => serde_json::from_slice(&body).unwrap(),
            _ => panic!("ask append returned a non-response outcome"),
        }
    }

    #[tokio::test]
    async fn appending_to_another_tasks_pending_ask_is_refused_like_a_missing_id() {
        let state = state_with_running_broca_task();
        let asked = ask(&state, SESSION, "call-1", "Opt-in or opt-out?").await;
        let request_id = asked["structuredContent"]["request_id"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(pending_ids(&state), vec![request_id.clone()]);

        // Another task's worker, its Broca route spelling, and the shared plugin
        // marker all know the id but did not file the ask.
        let foreign = append(&state, "ses_other_worker", &request_id, "forged").await;
        let foreign_broca =
            append(&state, "alfonso:ses_other_worker", &request_id, "forged-2").await;
        let marker = append(&state, prefrontal_core::MODULE_ID, &request_id, "forged-3").await;
        let missing = append(&state, "ses_other_worker", "ask_does_not_exist", "probe").await;
        for reply in [&foreign, &foreign_broca, &marker, &missing] {
            assert_eq!(reply["isError"], json!(true), "{reply}");
            assert_eq!(
                reply["structuredContent"]["code"], "ask_not_owner",
                "{reply}"
            );
        }
        // A missing id and a foreign one are indistinguishable to the caller.
        assert_eq!(foreign, missing);
        assert_eq!(foreign, marker);

        // The asking worker still appends, under either route spelling, and the
        // thread holds only its entries.
        let own = append(&state, SESSION, &request_id, "owner context").await;
        assert_eq!(own["isError"], json!(false), "{own}");
        let own_broca = append(
            &state,
            &format!("alfonso:{SESSION}"),
            &request_id,
            "owner more",
        )
        .await;
        assert_eq!(own_broca["isError"], json!(false), "{own_broca}");
        let texts: Vec<&str> = own_broca["structuredContent"]["thread"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["text"].as_str().unwrap())
            .collect();
        assert_eq!(texts, vec!["owner context", "owner more"]);
    }

    #[tokio::test]
    async fn appending_to_an_answered_ask_names_its_state_not_a_storage_error() {
        let state = state_with_running_broca_task();
        let asked = ask(&state, SESSION, "call-1", "Opt-in or opt-out?").await;
        let request_id = asked["structuredContent"]["request_id"]
            .as_str()
            .unwrap()
            .to_string();
        prefrontal_core::ask::store::AskStore::persist_answer(
            state.store.as_ref(),
            &request_id,
            "opt-in",
            1_786_900_000_000,
        )
        .unwrap();
        let reply = append(&state, SESSION, &request_id, "late context").await;
        assert_eq!(reply["isError"], json!(true), "{reply}");
        assert_eq!(
            reply["structuredContent"]["code"], "ask_not_open",
            "{reply}"
        );
        let text = reply["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("already answered at 2026-08-16T17:06:40Z"),
            "{text}"
        );
        assert!(!text.contains("Invalid parameter name"), "{text}");
    }
}

#[cfg(test)]
mod ask_form_legacy_vector_tests {
    use super::*;
    use prefrontal_core_module::inbox::{
        runner_head::{RunnerHeadAdapter, RunnerHeadSender},
        scheduler::{InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity, TargetKind},
    };
    use prefrontal_core_store::inbox::{InboxResidence, InboxTarget, RUNNER_HEAD_ADAPTER};
    use subc_protocol::ErrorBody;

    #[derive(Default)]
    pub(crate) struct Runner(std::sync::Mutex<Vec<Value>>);
    #[async_trait::async_trait]
    impl RunnerHeadSender for Runner {
        async fn send(&self, _: &str, request: Value) -> Result<Value, ErrorBody> {
            self.0.lock().unwrap().push(request);
            Ok(json!({"state":"active","run_id":"legacy-answer"}))
        }
    }
    struct NoActivity;
    impl InboxObserver for NoActivity {
        fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
            None
        }
    }

    fn vector_directory() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/ask-form-v1")
    }

    /// Pretty-printed JSON with a final newline: the byte form every file in
    /// `test-vectors/ask-form-v1/` is stored in.
    fn vector_bytes(value: &Value) -> String {
        format!("{}\n", serde_json::to_string_pretty(value).unwrap())
    }

    #[tokio::test]
    async fn ask_form_legacy_single_vectors_are_read_only() {
        assert_legacy_vectors_unchanged(&capture_legacy_vectors().await);
    }

    const REVISED_LEGACY_FILE: &str = "persist-answer-revised-legacy-conflict.json";

    fn revised_legacy_conflict() -> Value {
        serde_json::from_str(
            &std::fs::read_to_string(vector_directory().join(REVISED_LEGACY_FILE)).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn ask_form_revised_legacy_conflict_is_read_only() {
        let reply = revised_legacy_conflict();
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["code"], "conflict");
        assert_eq!(reply["request"]["requestID"], "ask_form_v1_two_round");
        assert_eq!(reply["request"]["round"], 2);
        assert!(reply["request"]["answeredAt"].is_null());
        assert!(reply["request"]["answer"].is_null());
        assert!(reply.get("delivery").is_none());
    }

    /// Fields ask replies gained after the legacy files were frozen. Each is
    /// additive: a reader that predates it ignores it. The oracle compares
    /// every other byte, so a change to any frozen field still fails.
    /// `askerAgentID` names the agent that asked; `deliver` says where a user
    /// ask alerts the user; `answerPhotos` says whether its answer accepts photos.
    const FIELDS_ADDED_AFTER_FREEZE: &[&str] = &["askerAgentID", "deliver", "answerPhotos"];

    fn without_later_fields(value: &mut Value) {
        match value {
            Value::Object(object) => {
                for field in FIELDS_ADDED_AFTER_FREEZE {
                    object.remove(*field);
                }
                object.values_mut().for_each(without_later_fields);
            }
            Value::Array(items) => items.iter_mut().for_each(without_later_fields),
            _ => {}
        }
    }

    /// Legacy bytes are an independent pre-form oracle. Nothing writes these
    /// files; in particular UPDATE_ASK_FORM_VECTOR never enables writes to them.
    fn assert_legacy_vectors_unchanged(vectors: &[(&'static str, String)]) {
        for (name, actual) in vectors {
            let mut value: Value = serde_json::from_str(actual).unwrap();
            without_later_fields(&mut value);
            assert_eq!(
                std::fs::read_to_string(vector_directory().join(name)).unwrap(),
                vector_bytes(&value),
                "legacy ask bytes differ from {name}; legacy vectors must never be regenerated"
            );
        }
    }

    /// Runs today's single-with-options ask through the real store, dispatch
    /// and answered-ask delivery pass, and returns each legacy file name with
    /// the bytes current code produces for it.
    async fn capture_legacy_vectors() -> Vec<(&'static str, String)> {
        const ASK_ID: &str = "ask_form_legacy_single_v1";
        const SESSION: &str = "ses_ask_form_legacy";
        let scratch = prefrontal_test_support::ScratchDir::new("ask-form-legacy-vector");
        let root = scratch.path().to_path_buf();
        let sqlite_path = root.join("core.db");
        let store: SharedStore = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                "ask-form-legacy-vector",
                sqlite_path.to_string_lossy(),
            ))
            .unwrap()
            .with_test_scratch(scratch),
        );
        store
            .register_inbox_test_head("legacy-vector-head", "pi", SESSION)
            .unwrap();
        // Seed the silence policy through the store so the operator's local autonomy
        // configuration cannot change these phone-facing legacy bytes.
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": ASK_ID,
            "recipientKind": "user",
            "askerSessionID": SESSION,
            "question": "Which route should I use?",
            "whyItMatters": "The route decides who owns the endpoint.",
            "options": [
                {"label": "Use the admin route"},
                {"label": "Use the project route", "recommended": true}
            ],
            "defaultDecision": "Use the project route",
            "urgency": "normal",
            "blocking": false,
            "silencePolicy": {"mode": "block", "effectiveAutonomy": 0.0},
            "askedAt": 1_000
        }))
        .unwrap();
        store.record(&input).unwrap();
        let get =
            dispatch::dispatch("ask.get", json!({"requestID": ASK_ID}), &store, None).unwrap();
        assert_eq!(get["answerKind"], "single");
        let pending =
            dispatch::dispatch("ask.list_pending_for_user", json!({}), &store, None).unwrap();
        assert_eq!(pending.as_array().unwrap().len(), 1);
        let reply = dispatch::dispatch(
            "ask.persist_answer",
            json!({
                "requestID": ASK_ID,
                "answer": "Use the project route",
                "callerOperatorAuthenticated": true,
                "answeredAt": 2_000
            }),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["alreadyAnswered"], false);
        let answered =
            dispatch::dispatch("ask.get", json!({"requestID": ASK_ID}), &store, None).unwrap();

        store
            .record_runner_head_plan(
                &prefrontal_core_store::runner_head::RunnerHeadBinding {
                    agent_id: "legacy-vector-head".into(),
                    runner_module: "thalamus-harness".into(),
                    harness: "pi".into(),
                    native_session: SESSION.into(),
                    project_root: root.to_string_lossy().into_owned(),
                    model: json!({}),
                    plan: json!({}),
                    plan_identity: "legacy-answer".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                1,
            )
            .unwrap();
        assert!(store
            .mark_runner_head_adopted("legacy-vector-head", "legacy-answer", 1)
            .unwrap());
        let runner = Arc::new(Runner::default());
        let scheduler = InboxScheduler::new(
            store.clone(),
            Arc::new(NoActivity),
            Arc::new(prefrontal_core_module::inbox::family_a::CoreTemplates::new(
                store.clone(),
            )),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(
            TargetKind::Head,
            RUNNER_HEAD_ADAPTER,
            Arc::new(RunnerHeadAdapter::new(store.clone(), runner.clone())),
        );
        store.set_cadence_silence_loops_enabled(2_000).unwrap();
        scheduler.run_pass(2_001).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while runner.0.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the answered user ask must queue an agent notification");
        let deliveries = runner.0.lock().unwrap();
        assert_eq!(deliveries.len(), 1);
        let delivery = deliveries[0]["prompt"].as_str().unwrap();
        // The legacy body bytes remain pinned; only the inbox attribution line
        // is new protocol framing, not part of the sender's answer text.
        let prefix =
            "<system-reminder>\nInbox wake notice from user via user_answer (user_answer)\n";
        let legacy_answer = format!(
            "<system-reminder>\n{}",
            delivery
                .strip_prefix(prefix)
                .expect("inbox attribution framing")
        );

        let vectors = [
            (
                "legacy-records.json",
                json!({"get": get, "list_pending_for_user": pending, "answered_get": answered}),
            ),
            ("legacy-replies.json", json!({"persist_answer": reply})),
            ("legacy-answer-text.json", json!({"answer": legacy_answer})),
        ];
        vectors
            .into_iter()
            .map(|(name, value)| (name, vector_bytes(&value)))
            .collect()
    }

    const FORM_SESSION: &str = "ses_ask_form_v1";
    const FORM_FILES: [&str; 4] = [
        "records.json",
        "replies.json",
        "answer-text.json",
        "push.json",
    ];
    const LEGACY_FILES: [&str; 3] = [
        "legacy-records.json",
        "legacy-replies.json",
        "legacy-answer-text.json",
    ];
    // The X25519 key pair from RFC 7748 section 6.1, used only to open the
    // sealed form pushes this test captures.
    const PUSH_PRIVATE_KEY: &str =
        "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a";
    const PUSH_PUBLIC_KEY: &str =
        "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";

    fn block_policy() -> Value {
        json!({"mode": "block", "effectiveAutonomy": 0.0})
    }

    fn veto_policy(wait_until: i64) -> Value {
        json!({"mode": "veto_window", "waitUntil": wait_until, "effectiveAutonomy": 0.6})
    }

    /// Record a form through the store with a fixed silence policy, so the
    /// operator's local autonomy configuration cannot change these bytes.
    fn record_form(
        store: &SharedStore,
        id: &str,
        title: &str,
        questions: Value,
        policy: Value,
        asked_at: i64,
    ) {
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": id,
            "recipientKind": "user",
            "askerSessionID": FORM_SESSION,
            "question": title,
            "whyItMatters": "The release plan sets what ships first.",
            "reversibility": 0.5,
            "urgency": "normal",
            "blocking": false,
            "silencePolicy": policy,
            "askedAt": asked_at
        }))
        .unwrap();
        store
            .record_form_with_attachments_and_artifacts(
                &input,
                &json!(title),
                &questions,
                &[],
                &[],
                ASK_ATTACHMENT_TOTAL_BYTES,
            )
            .unwrap_or_else(|error| panic!("recording {id} failed: {error:?}"));
    }

    fn get_ask(store: &SharedStore, id: &str) -> Value {
        dispatch::dispatch("ask.get", json!({"requestID": id}), store, None).unwrap()
    }

    fn persist_answers(
        store: &SharedStore,
        id: &str,
        answers: Value,
        revision: i64,
        at: i64,
    ) -> Value {
        dispatch::dispatch(
            "ask.persist_answer",
            json!({
                "requestID": id,
                "answers": answers,
                "expectedRevision": revision,
                "callerOperatorAuthenticated": true,
                "answeredAt": at
            }),
            store,
            None,
        )
        .unwrap()
    }

    fn hex_bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).unwrap())
            .collect()
    }

    struct ReadyPhone;

    impl prefrontal_core_module::callosum_consumer::PushTargetsLookup for ReadyPhone {
        fn read(&self) -> prefrontal_core_module::callosum_consumer::PushTargetsLookupFuture<'_> {
            use prefrontal_core_module::callosum_consumer::{
                PushDeviceReadResult, PushDeviceRoute, PushRouteEnvironment, PushTarget,
            };
            Box::pin(async {
                Ok(vec![PushTarget {
                    fingerprint: "ask-form-v1-fingerprint".into(),
                    name: "ask-form-v1-phone".into(),
                    target_x25519_pubkey_hex: "11".repeat(32),
                    push: PushDeviceReadResult::Ready {
                        push_seal_pubkey: PUSH_PUBLIC_KEY.into(),
                        routes: vec![PushDeviceRoute {
                            environment: PushRouteEnvironment::Sandbox,
                            platform_token: "ask-form-v1-token".into(),
                        }],
                    },
                }])
            })
        }

        fn machine_id(&self) -> Option<String> {
            Some("machine-ask-form-v1".into())
        }
    }

    /// Keeps every sealed submission so the test can open the exact plaintext
    /// the push sender built.
    #[derive(Default)]
    struct CapturingTransport(
        std::sync::Mutex<Vec<prefrontal_core_module::push_sender::PushSubmission>>,
    );

    impl prefrontal_core_module::push_sender::PushTransport for CapturingTransport {
        fn submit<'a>(
            &'a self,
            submission: prefrontal_core_module::push_sender::PushSubmission,
        ) -> prefrontal_core_module::push_sender::PushFuture<'a, Value> {
            self.0.lock().unwrap().push(submission);
            Box::pin(async { json!({"ok": true}) })
        }
    }

    struct FormPushVault;

    impl prefrontal_core_module::push_auth::SenderKeyVault for FormPushVault {
        fn public_key<'a>(
            &'a self,
            _record_id: &'a str,
        ) -> prefrontal_core_module::push_sender::PushFuture<
            'a,
            Result<cortexkit_claustrum_client::CredentialPublicKey, String>,
        > {
            Box::pin(async {
                Ok(cortexkit_claustrum_client::CredentialPublicKey {
                    algorithm: cortexkit_claustrum_client::PublicKeyAlgorithm::X25519,
                    key_id: push_sender_key_id(),
                    public_key_hex: PUSH_PUBLIC_KEY.into(),
                })
            })
        }

        fn seal<'a>(
            &'a self,
            request: cortexkit_claustrum_client::SealRequest<'a>,
        ) -> prefrontal_core_module::push_sender::PushFuture<
            'a,
            Result<
                cortexkit_claustrum_client::CredentialSeal,
                cortexkit_claustrum_client::CredentialResolverError,
            >,
        > {
            Box::pin(async move {
                let envelope = cortexkit_push_seal::seal_auth(
                    &hex_bytes(PUSH_PRIVATE_KEY),
                    &hex_bytes(PUSH_PUBLIC_KEY),
                    request.recipient_public_key,
                    request.plaintext,
                )
                .unwrap();
                Ok(cortexkit_claustrum_client::CredentialSeal {
                    key_id: push_sender_key_id(),
                    enc: envelope[9..41].to_vec(),
                    ciphertext: envelope[41..].to_vec(),
                })
            })
        }
    }

    fn push_sender_key_id() -> String {
        cortexkit_push_seal::sender_key_id(&hex_bytes(PUSH_PUBLIC_KEY))
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    /// Push one form through the manager's real delivery path and return the
    /// opened plaintext: the exact sealed string and its decoded object.
    async fn capture_form_push(
        manager: &ManagerRuntime,
        transport: &CapturingTransport,
        store: &SharedStore,
        id: &str,
    ) -> Value {
        let ask = store.get(id).unwrap().unwrap();
        let projection = store.ask_wire_projection(&ask).unwrap();
        let event_at = if projection["round"].as_i64().unwrap_or(1) > 1 {
            projection["updatedAtMs"].as_i64().unwrap()
        } else {
            ask.asked_at
        };
        manager
            .push_ask(
                &ask,
                prefrontal_core_module::push_sender::PushKind::Delivery,
                event_at,
                event_at,
            )
            .await;
        let submission = transport
            .0
            .lock()
            .unwrap()
            .pop()
            .expect("a ready phone must receive the form delivery push");
        let wire = String::from_utf8(
            cortexkit_push_seal::open_auth(
                &hex_bytes(PUSH_PRIVATE_KEY),
                &hex_bytes(PUSH_PUBLIC_KEY),
                &submission.sealed_payload,
            )
            .unwrap(),
        )
        .unwrap();
        assert!(
            wire.len() < 2_048,
            "{id} push exceeds the sealed cap: {wire}"
        );
        let plaintext: Value = serde_json::from_str(&wire).unwrap();
        json!({"plaintext": plaintext, "wire": wire})
    }

    /// `<sha256>  <name>` lines for every legacy and form vector, sorted by
    /// name, in the format `shasum -a 256 -c SHA256SUMS` reads. The digests are
    /// taken from the files on disk.
    fn expected_sha256sums() -> String {
        use sha2::{Digest, Sha256};
        let mut names = LEGACY_FILES
            .iter()
            .chain(FORM_FILES.iter())
            .copied()
            .chain(std::iter::once(REVISED_LEGACY_FILE))
            .collect::<Vec<_>>();
        names.sort_unstable();
        names
            .into_iter()
            .map(|name| {
                let bytes = std::fs::read(vector_directory().join(name)).unwrap();
                format!("{:x}  {name}\n", Sha256::digest(bytes))
            })
            .collect()
    }

    /// Producer for the `ask-form-v1` form files. Every record, reply, answer
    /// block and push comes from real store, dispatch and push code with fixed
    /// ids and timestamps; only the unknown-kind definition is written through
    /// the store's test helper, because today's validator refuses that kind.
    /// `UPDATE_ASK_FORM_VECTOR=1` rewrites the four form files and SHA256SUMS,
    /// but only after the legacy bytes still match, so a changed legacy result
    /// fails here before anything is written.
    #[tokio::test]
    async fn ask_form_v1_form_vectors_are_produced_from_real_code() {
        assert_legacy_vectors_unchanged(&capture_legacy_vectors().await);

        let scratch = prefrontal_test_support::ScratchDir::new("ask-form-v1-vector");
        let root = scratch.path().to_path_buf();
        let sqlite_path = root.join("core.db");
        let store: SharedStore = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
                "ask-form-v1-vector",
                sqlite_path.to_string_lossy(),
            ))
            .unwrap()
            .with_test_scratch(scratch),
        );

        let mut manager = ManagerRuntime::new_for_tests(
            Arc::clone(&store),
            root.join("subc.json"),
            sqlite_path,
            root.clone(),
        );
        let transport = Arc::new(CapturingTransport::default());
        manager
            .push_auth()
            .replace_vault_for_test(Arc::new(FormPushVault));
        manager
            .push_auth()
            .serve_phone_op(
                prefrontal_core_module::push_auth::OP_SENDER_KEY_ACK,
                &json!({"keyIds": [push_sender_key_id()]}),
                Some("ask-form-v1-fingerprint"),
                1,
            )
            .await
            .unwrap();
        manager.configure_push_sender_transport_for_test(Arc::new(ReadyPhone), transport.clone());

        // An open form using every question kind, with and without a subtitle.
        // Its silence policy is a veto window (it resolves to the recommended
        // answers at waitUntil unless the person answers first), so the
        // delivery push captured below carries that time as deadlineAtMs.
        record_form(
            &store,
            "ask_form_v1_kinds",
            "Plan the release",
            json!([
                {"id": "route", "kind": "single", "title": "Choose the endpoint route",
                 "subtitle": "The route decides who owns the endpoint.",
                 "options": [
                    {"id": "admin", "label": "Use the admin route"},
                    {"id": "project", "label": "Use the project route",
                     "detail": "Keeps the change inside the project scope."}
                 ],
                 "recommended": "project"},
                {"id": "platforms", "kind": "multi", "title": "Pick the platforms to ship",
                 "options": [
                    {"id": "ios", "label": "Ship on iOS"},
                    {"id": "mac", "label": "Ship on Mac"},
                    {"id": "web", "label": "Ship on the web"}
                 ],
                 "recommended": ["ios", "mac"]},
                {"id": "codename", "kind": "text", "title": "Name the release",
                 "recommended": "Harbor"},
                {"id": "notes", "kind": "long_text", "title": "Write the tester notes",
                 "subtitle": "Testers read these before they start.", "recommended": ""},
                {"id": "retry_window", "kind": "number", "title": "Set the retry window",
                 "min": 5, "max": 60, "integer": true, "step": 5, "unit": "minutes",
                 "recommended": 15},
                {"id": "rollout", "kind": "number", "title": "Set the first rollout share",
                 "min": 0, "max": 1, "step": 0.25, "recommended": 0.5}
            ]),
            veto_policy(601_000),
            1_000,
        );
        let kinds = get_ask(&store, "ask_form_v1_kinds");
        let pending =
            dispatch::dispatch("ask.list_pending_for_user", json!({}), &store, None).unwrap();
        assert_eq!(pending, json!([kinds.clone()]));

        // An answered form with mixed sources: a multiline option label and a
        // multiline text value chosen by the person, an empty multi choice, and
        // one question left to its recommended value.
        record_form(
            &store,
            "ask_form_v1_answered",
            "Confirm the release plan",
            json!([
                {"id": "route", "kind": "single", "title": "Choose the endpoint route",
                 "options": [
                    {"id": "admin", "label": "Use the admin route"},
                    {"id": "split", "label": "Split the route\nbetween two owners"}
                 ],
                 "recommended": "admin"},
                {"id": "codename", "kind": "text", "title": "Name the release",
                 "recommended": "Harbor"},
                {"id": "platforms", "kind": "multi", "title": "Pick the platforms to ship",
                 "options": [
                    {"id": "ios", "label": "Ship on iOS"},
                    {"id": "mac", "label": "Ship on Mac"}
                 ],
                 "recommended": ["ios"]},
                {"id": "retry_window", "kind": "number", "title": "Set the retry window",
                 "min": 5, "max": 60, "step": 5, "unit": "minutes", "recommended": 15}
            ]),
            block_policy(),
            2_000,
        );
        let invalid_answers = persist_answers(
            &store,
            "ask_form_v1_answered",
            json!({"retry_window": 17, "route": "nowhere", "ghost": 1}),
            1,
            2_500,
        );
        assert_eq!(
            invalid_answers["code"], "invalid_answers",
            "{invalid_answers}"
        );
        let persisted = persist_answers(
            &store,
            "ask_form_v1_answered",
            json!({"route": "split", "codename": "Harbor\nsecond line", "platforms": []}),
            1,
            3_000,
        );
        assert_eq!(persisted["ok"], true, "{persisted}");
        assert_eq!(persisted["alreadyAnswered"], false, "{persisted}");
        let conflict = persist_answers(
            &store,
            "ask_form_v1_answered",
            json!({"route": "admin"}),
            1,
            3_500,
        );
        assert_eq!(conflict["code"], "conflict", "{conflict}");
        let answered = get_ask(&store, "ask_form_v1_answered");

        // A form resolved on silence when its veto window elapsed.
        record_form(
            &store,
            "ask_form_v1_silence",
            "Pick the rollout defaults",
            json!([
                {"id": "route", "kind": "single", "title": "Choose the endpoint route",
                 "options": [
                    {"id": "admin", "label": "Use the admin route"},
                    {"id": "project", "label": "Use the project route"}
                 ],
                 "recommended": "project"},
                {"id": "retry_window", "kind": "number", "title": "Set the retry window",
                 "min": 5, "max": 60, "step": 5, "unit": "minutes", "recommended": 15}
            ]),
            veto_policy(64_000),
            4_000,
        );
        let marked = dispatch::dispatch(
            "ask.mark_auto_proceeded",
            json!({"requestID": "ask_form_v1_silence", "at": 64_000, "expectedRevision": 1}),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(marked, json!(true));
        let silence = get_ask(&store, "ask_form_v1_silence");

        // A two-round form: round 1 answered, a follow-up round opened, then
        // the round-2 submit that also revises one round-1 answer.
        record_form(
            &store,
            "ask_form_v1_two_round",
            "Schedule the launch",
            json!([
                {"id": "codename", "kind": "text", "title": "Name the release",
                 "recommended": "Harbor"},
                {"id": "route", "kind": "single", "title": "Choose the endpoint route",
                 "options": [
                    {"id": "admin", "label": "Use the admin route"},
                    {"id": "project", "label": "Use the project route"}
                 ],
                 "recommended": "project"}
            ]),
            block_policy(),
            5_000,
        );
        let round_one = persist_answers(
            &store,
            "ask_form_v1_two_round",
            json!({"codename": "Lighthouse"}),
            1,
            6_000,
        );
        assert_eq!(round_one["ok"], true, "{round_one}");
        let round_one_revision = round_one["request"]["revision"].as_i64().unwrap();
        let input_policy: prefrontal_core::ask::types::AskSilencePolicy =
            serde_json::from_value(block_policy()).unwrap();
        store
            .follow_up_user_ask_form(
                "ask_form_v1_two_round",
                FORM_SESSION,
                &json!([
                    {"id": "launch_day", "kind": "single", "title": "Pick the launch day",
                     "options": [
                        {"id": "monday", "label": "Launch on Monday"},
                        {"id": "friday", "label": "Launch on Friday"}
                     ],
                     "recommended": "monday"},
                    {"id": "beta_seats", "kind": "number", "title": "Set the beta seat count",
                     "min": 10, "max": 500, "integer": true, "recommended": 100}
                ]),
                Some(round_one_revision),
                Some(input_policy),
                7_000,
            )
            .unwrap_or_else(|error| panic!("follow-up failed: {error:?}"));
        let two_round_open = get_ask(&store, "ask_form_v1_two_round");
        assert_eq!(two_round_open["round"], 2, "{two_round_open}");
        let revised = persist_answers(
            &store,
            "ask_form_v1_two_round",
            json!({"codename": "Lighthouse"}),
            round_one_revision,
            7_500,
        );
        assert_eq!(revised["code"], "ask_revised", "{revised}");
        assert!(revised["request"]["answeredAt"].is_null(), "{revised}");
        assert_eq!(revised["request"], two_round_open);
        let mut legacy_revised = revised_legacy_conflict();
        legacy_revised["code"] = json!("ask_revised");
        assert_eq!(revised, legacy_revised);
        // Deliver the follow-up while it is open. A settled ask no longer
        // sends a delivery push, even when the event time predates settlement.
        let round_push =
            capture_form_push(&manager, &transport, &store, "ask_form_v1_two_round").await;
        assert_eq!(round_push["plaintext"]["round"], 2);
        assert_eq!(round_push["plaintext"]["questionCount"], 2);
        let round_two = persist_answers(
            &store,
            "ask_form_v1_two_round",
            json!({"launch_day": "friday", "route": "admin"}),
            two_round_open["revision"].as_i64().unwrap(),
            8_000,
        );
        assert_eq!(round_two["ok"], true, "{round_two}");
        let two_round_answered = get_ask(&store, "ask_form_v1_two_round");

        // A question kind from a newer client. Today's validator refuses it, so
        // the definition is inserted through the store's test helper.
        record_form(
            &store,
            "ask_form_v1_unknown_kind",
            "Style the release card",
            json!([{"id": "note", "kind": "text", "title": "Add a note", "recommended": ""}]),
            block_policy(),
            9_000,
        );
        store
            .set_ask_form_for_tests(
                "ask_form_v1_unknown_kind",
                &prefrontal_core::ask::form::AskForm {
                    title: "Style the release card".into(),
                    revision: 1,
                    round: 1,
                    rounds: vec![prefrontal_core::ask::form::FormRound {
                        round: 1,
                        answers: None,
                        questions: vec![
                            prefrontal_core::ask::form::FormQuestion(json!({
                                "id": "shade", "kind": "color", "title": "Pick the card colour",
                                "recommended": {"hex": "#336699"}
                            })),
                            prefrontal_core::ask::form::FormQuestion(json!({
                                "id": "note", "kind": "text", "title": "Add a note",
                                "recommended": ""
                            })),
                        ],
                    }],
                },
            )
            .unwrap();
        let unknown_kind_open = get_ask(&store, "ask_form_v1_unknown_kind");
        let unknown_kind_sent = persist_answers(
            &store,
            "ask_form_v1_unknown_kind",
            json!({"shade": "#000000"}),
            1,
            9_500,
        );
        assert_eq!(
            unknown_kind_sent["errors"],
            json!([{"question_id": "shade", "reason": "wrong_type"}])
        );
        let unknown_kind_answer = persist_answers(
            &store,
            "ask_form_v1_unknown_kind",
            json!({"note": "Keep it calm"}),
            1,
            10_000,
        );
        assert_eq!(unknown_kind_answer["ok"], true, "{unknown_kind_answer}");
        let unknown_kind_answered = get_ask(&store, "ask_form_v1_unknown_kind");

        // A title longer than the push keeps: 32 ASCII scalars plus 140
        // four-byte scalars, 172 in all.
        let long_title = format!(
            "Approve the staged rollout plan {}",
            "\u{1D11E}".repeat(140)
        );
        record_form(
            &store,
            "ask_form_v1_long_title",
            &long_title,
            json!([{"id": "note", "kind": "text", "title": "Add a note", "recommended": ""}]),
            block_policy(),
            11_000,
        );

        // The `ask.record` refusal a direct caller gets for an invalid form.
        let invalid_form = dispatch::dispatch(
            "ask.record",
            json!({
                "requestID": "ask_form_v1_invalid",
                "recipientKind": "user",
                "askerSessionID": FORM_SESSION,
                "title": "Plan the release",
                "questions": [
                    {"kind": "text", "title": "Name the release", "recommended": ""},
                    {"id": "route", "kind": "single", "title": "Choose the endpoint route",
                     "options": [{"id": "admin", "label": "Use the admin route"}],
                     "recommended": "project"},
                    {"id": "retry_window", "kind": "number", "title": "Set the retry window",
                     "min": 60, "max": 5, "unit": "minutes", "recommended": 15},
                    {"id": "route", "kind": "color", "title": "Pick the card colour",
                     "recommended": "blue"}
                ]
            }),
            &store,
            None,
        )
        .unwrap();
        assert_eq!(invalid_form["code"], "invalid_form", "{invalid_form}");
        assert!(get_ask(&store, "ask_form_v1_invalid").is_null());

        let delivery_push =
            capture_form_push(&manager, &transport, &store, "ask_form_v1_kinds").await;
        assert_eq!(delivery_push["plaintext"]["deadlineAtMs"], 601_000);
        let long_title_push =
            capture_form_push(&manager, &transport, &store, "ask_form_v1_long_title").await;
        let pushed_title = long_title_push["plaintext"]["title"].as_str().unwrap();
        assert_eq!(pushed_title.chars().count(), 150);
        assert!(pushed_title.ends_with('…'), "{pushed_title}");
        let blocks = json!({
            "answered": answered["answer"],
            "silence": silence["answer"],
            "two_round": two_round_answered["answer"],
            "unknown_kind": unknown_kind_answered["answer"],
        });
        let answered_block = blocks["answered"].as_str().unwrap();
        assert!(
            answered_block.contains("Split the route\n    between two owners (answered)"),
            "{answered_block}"
        );
        assert!(
            answered_block.contains("Harbor\n    second line (answered)"),
            "{answered_block}"
        );
        assert!(
            blocks["unknown_kind"]
                .as_str()
                .unwrap()
                .contains("{\"hex\":\"#336699\"} (recommended default)"),
            "{blocks}"
        );

        let vectors = [
            (
                "records.json",
                json!({
                    "kinds_get": kinds,
                    "list_pending_for_user": pending,
                    "answered_get": answered,
                    "silence_resolved_get": silence,
                    "two_round_open_get": two_round_open,
                    "two_round_answered_get": two_round_answered,
                    "unknown_kind_get": unknown_kind_open,
                    "unknown_kind_answered_get": unknown_kind_answered,
                }),
            ),
            (
                "replies.json",
                json!({
                    "record_invalid_form": invalid_form,
                    "persist_answer_success": persisted,
                    "persist_answer_conflict": conflict,
                    "persist_answer_revised": revised,
                    "persist_answer_invalid_answers": invalid_answers,
                    "persist_answer_unknown_kind_sent": unknown_kind_sent,
                }),
            ),
            ("answer-text.json", blocks),
            (
                "push.json",
                json!({"delivery": delivery_push, "long_title_delivery": long_title_push, "round_delivery": round_push}),
            ),
        ];
        assert_eq!(
            vectors.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
            FORM_FILES
        );
        let directory = vector_directory();
        let regenerate = std::env::var_os("UPDATE_ASK_FORM_VECTOR").is_some();
        for (name, value) in &vectors {
            let actual = vector_bytes(value);
            if regenerate {
                std::fs::write(directory.join(name), &actual).unwrap();
            }
            assert_eq!(
                std::fs::read_to_string(directory.join(name)).unwrap(),
                actual,
                "form ask bytes differ from {name}; regenerate with UPDATE_ASK_FORM_VECTOR=1"
            );
        }
        let sums = directory.join("SHA256SUMS");
        if regenerate {
            std::fs::write(&sums, expected_sha256sums()).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(&sums).unwrap(),
            expected_sha256sums(),
            "SHA256SUMS must list every legacy and form file with its current digest"
        );
    }
}

#[cfg(test)]
mod board_flow_manifest_tests;
#[cfg(test)]
mod facts_manifest_tests;

#[cfg(test)]
mod worker_tool_reply_text_tests {
    use serde_json::{json, Value};

    use super::{
        emit_section_success, record_evidence_success, tool_success_record, HandlerOutcome,
    };

    fn decode(outcome: HandlerOutcome) -> Value {
        match outcome {
            HandlerOutcome::Response(body) => serde_json::from_slice(&body).unwrap(),
            _ => panic!("a tool success is a response"),
        }
    }

    #[test]
    fn core_record_replies_keep_fields_and_show_unescaped_text() {
        for structured in [
            json!({"requestID":"ask-1", "thread":"thread-1", "attachments":[]}),
            json!({"review":"review-1", "note":{"text":"quoted \"evidence\"\nsecond line"}}),
            json!({"recorded":true, "section":"design", "text":"implementation\nnotes"}),
        ] {
            let reply = decode(tool_success_record(structured.clone()));
            let shown = reply["content"][0]["text"].as_str().unwrap();
            assert!(serde_json::from_str::<Value>(shown).is_err(), "{shown}");
            assert_eq!(reply["structuredContent"], structured);
            assert_eq!(reply["isError"], false);
            if let Some(text) = structured["note"]["text"]
                .as_str()
                .or_else(|| structured["text"].as_str())
            {
                assert!(shown.contains(text), "{shown}");
            }
        }
    }

    /// The worker reads the text part; machine callers read structuredContent.
    /// The text must be a sentence with no serialized JSON in it, and the
    /// structured value must still carry every field.
    #[test]
    fn worker_recording_tools_answer_in_a_sentence_and_keep_structured_json() {
        for (outcome, text, structured) in [
            (
                record_evidence_success("ev-1"),
                "Recorded evidence ev-1.",
                json!({ "recorded": "ev-1" }),
            ),
            (
                emit_section_success("acceptance_sketch", 1),
                "Recorded section acceptance_sketch (call 1).",
                json!({
                    "recorded": true,
                    "section_name": "acceptance_sketch",
                    "tool_call_count": 1,
                }),
            ),
        ] {
            let reply = decode(outcome);
            let shown = reply["content"][0]["text"].as_str().unwrap();
            assert_eq!(shown, text);
            assert!(!shown.contains("{\""), "agent text holds JSON: {shown}");
            assert_eq!(reply["isError"], json!(false));
            assert_eq!(reply["structuredContent"], structured);
        }
    }
}

#[cfg(test)]
mod reply_size_tests;
#[cfg(test)]
mod supervisor_refusal_tests;

#[cfg(test)]
mod serving_hygiene_tests;

/// A flow-carried scope must not reach any op core has not made flow-correct,
/// whichever surface the route arrived on. These drive `handle_request` through
/// the real bind path, because the gate's whole point is that no surface branch
/// above it can run first.
#[cfg(test)]
mod flow_scope_gate_tests;

#[test]
fn project_free_binds_and_scoped_locations_are_advertised() {
    for registry_enabled in [false, true] {
        let capabilities = capability_declarations(registry_enabled);
        for required in ["bind-no-project/v1", "scope-workdir/v1"] {
            assert!(
                capabilities.provides.iter().any(|cap| cap == required),
                "{required}"
            );
        }
    }
}
