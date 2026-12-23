//! Consequential state changes, not a transcript of calls. The bounded queue
//! keeps daemon availability and rate limits out of the action's success path.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, RwLock,
};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use subc_client_rs::{ActivityOn, ActivityRecordRequest, ActivitySubject, ModuleHandle};
use tokio::sync::mpsc;

pub use subc_client_rs::{ActivityRecordError as ActivityError, ActivityScope as ScopeCitation};
pub use subc_control::{
    ACTIVITY_ACTOR_UNKNOWN, ACTIVITY_KIND_FORBIDDEN, ACTIVITY_LEDGER_CAPABILITY as CAPABILITY,
    ACTIVITY_MALFORMED, ACTIVITY_RATE_LIMITED, ACTIVITY_TOO_LARGE, ACTIVITY_UNAVAILABLE,
};

const QUEUE_CAPACITY: usize = 64;
pub const SEND_TIMEOUT: Duration = Duration::from_secs(10);
const RATE_LIMIT_BACKOFF: Duration = Duration::from_secs(1);
const MAX_DETAILS_BYTES: usize = 4096;

/// Domain event builders use the SDK's request type so core cannot drift from
/// the daemon's field names, optional fields or scope citation encoding.
pub struct Activity;

impl Activity {
    fn new(
        name: &'static str,
        summary: String,
        subject_type: &'static str,
        id: &str,
        details: Value,
    ) -> ActivityRecordRequest {
        ActivityRecordRequest {
            kind: name.to_owned(),
            summary: summary.chars().take(200).collect(),
            subject: Some(ActivitySubject {
                subject_type: subject_type.to_owned(),
                id: id.to_owned(),
            }),
            details: Some(
                details
                    .as_object()
                    .expect("activity details are objects")
                    .clone(),
            ),
            on: None,
        }
    }

    fn worker(
        name: &'static str,
        summary: String,
        execution_id: &str,
        item_id: Option<&str>,
        mut details: Value,
    ) -> ActivityRecordRequest {
        details["execution"] = json!(execution_id);
        let (subject_type, subject_id) = match item_id {
            Some(item_id) => ("work_item", item_id),
            None => {
                // Work-launched executions should always have a work item; keep the
                // execution subject only for legacy or otherwise unlinked executions.
                ("worker", execution_id)
            }
        };
        Self::new(name, summary, subject_type, subject_id, details)
    }

    pub fn worker_launched(id: &str, title: &str) -> ActivityRecordRequest {
        Self::worker(
            prefrontal_core::module_name!(".worker_launched"),
            format!("Worker launched: {title}"),
            id,
            None,
            json!({}),
        )
    }

    pub fn worker_launched_with_context(
        title: &str,
        item_id: Option<&str>,
        execution_id: &str,
        model_route: Option<&str>,
        project: Option<&str>,
    ) -> ActivityRecordRequest {
        let mut details = serde_json::Map::new();
        if let Some(model_route) = model_route {
            details.insert("model_route".into(), json!(model_route));
        }
        if let Some(project) = project {
            details.insert("project".into(), json!(project));
        }
        Self::worker(
            prefrontal_core::module_name!(".worker_launched"),
            format!("Worker launched: {title}"),
            execution_id,
            item_id,
            Value::Object(details),
        )
    }

    pub fn worker_finished(
        execution_id: &str,
        item_id: Option<&str>,
        title: &str,
    ) -> ActivityRecordRequest {
        Self::worker(
            prefrontal_core::module_name!(".worker_finished"),
            format!("Worker finished: {title}"),
            execution_id,
            item_id,
            json!({"outcome": "finished"}),
        )
    }

    pub fn worker_failed(
        execution_id: &str,
        item_id: Option<&str>,
        title: &str,
        outcome: &str,
    ) -> ActivityRecordRequest {
        Self::worker(
            prefrontal_core::module_name!(".worker_failed"),
            format!("Worker failed: {title}"),
            execution_id,
            item_id,
            json!({"outcome": outcome, "score": null}),
        )
    }

    pub fn worker_settled(
        execution_id: &str,
        item_id: Option<&str>,
        title: &str,
        outcome: &str,
        score: Option<i64>,
        merged_ref: Option<&str>,
        unintegrated: bool,
    ) -> ActivityRecordRequest {
        let mut details = json!({"outcome": outcome, "score": score});
        if let Some(merged_ref) = merged_ref {
            details["merged_ref"] = json!(merged_ref);
        }
        let summary = if unintegrated {
            format!("Worker settled unintegrated: {title}")
        } else if let Some(score) = score {
            format!("Worker settled · score {score}: {title}")
        } else {
            format!("Worker settled: {title}")
        };
        Self::worker(
            prefrontal_core::module_name!(".worker_settled"),
            summary,
            execution_id,
            item_id,
            details,
        )
    }

    pub fn worker_rejected(
        execution_id: &str,
        item_id: Option<&str>,
        title: &str,
        score: Option<i64>,
    ) -> ActivityRecordRequest {
        Self::worker(
            prefrontal_core::module_name!(".worker_rejected"),
            format!("Worker rejected: {title}"),
            execution_id,
            item_id,
            json!({"outcome": "rejected", "score": score}),
        )
    }

    pub fn worker_cancelled(
        execution_id: &str,
        item_id: Option<&str>,
        title: &str,
    ) -> ActivityRecordRequest {
        Self::worker(
            prefrontal_core::module_name!(".worker_cancelled"),
            format!("Worker cancelled: {title}"),
            execution_id,
            item_id,
            json!({"outcome": "cancelled"}),
        )
    }

    pub fn worker_discarded(
        execution_id: &str,
        item_id: Option<&str>,
        title: &str,
    ) -> ActivityRecordRequest {
        Self::worker(
            prefrontal_core::module_name!(".worker_discarded"),
            format!("Worker discarded: {title}"),
            execution_id,
            item_id,
            json!({"outcome": "discarded"}),
        )
    }

    pub fn worker_allow_paths_granted(
        execution_id: &str,
        item_id: Option<&str>,
        path_count: usize,
    ) -> ActivityRecordRequest {
        Self::worker(
            prefrontal_core::module_name!(".grant_given"),
            format!("Grant given: worker {execution_id}"),
            execution_id,
            item_id,
            json!({"grant_type": "allow_paths", "grantee": format!("worker {execution_id}"), "path_count": path_count}),
        )
    }

    pub fn campaign_fired(id: &str, title: &str, draft: Option<&str>) -> ActivityRecordRequest {
        let mut details = json!({});
        if let Some(draft) = draft.and_then(|path| {
            std::path::Path::new(path)
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
        }) {
            details["draft"] = json!(draft);
        }
        Self::new(
            prefrontal_core::module_name!(".campaign_fired"),
            format!("Spec campaign fired: {title}"),
            "campaign",
            id,
            details,
        )
    }

    pub fn ask_filed(id: &str, question: &str) -> ActivityRecordRequest {
        Self::new(
            prefrontal_core::module_name!(".ask_filed"),
            format!(
                "Ask filed: {}",
                question.chars().take(120).collect::<String>()
            ),
            "ask",
            id,
            json!({}),
        )
    }

    pub fn ask_answered(id: &str, question: &str, option: Option<&str>) -> ActivityRecordRequest {
        let mut details = json!({});
        if let Some(option) = option {
            details["option"] = json!(option);
        }
        Self::new(
            prefrontal_core::module_name!(".ask_answered"),
            format!(
                "Ask answered: {}",
                question.chars().take(120).collect::<String>()
            ),
            "ask",
            id,
            details,
        )
    }

    pub fn campaign_minted(id: &str, title: &str, slice_count: usize) -> ActivityRecordRequest {
        Self::campaign_minted_with_added_waits(id, title, slice_count, &[])
    }

    /// Summarize mint-added fence waits in one line so even a fully overlapping
    /// campaign fits within the ledger's details limit.
    pub fn campaign_minted_with_added_waits(
        id: &str,
        title: &str,
        slice_count: usize,
        added_waits: &[prefrontal_core::work_graph::types::MintFenceWait],
    ) -> ActivityRecordRequest {
        let mut details = json!({"slice_count": slice_count});
        if let Some(notice) = crate::work_view_render::mint_wait_notice(added_waits, slice_count) {
            details["added_waits_total"] = json!(added_waits.len());
            details["added_waits"] = json!([notice]);
        }
        Self::new(
            prefrontal_core::module_name!(".campaign_minted"),
            format!("Spec campaign minted: {title}"),
            "campaign",
            id,
            details,
        )
    }

    /// The campaign owner dropped the waits mint added to hold one slice.
    pub fn campaign_slice_unblocked(
        id: &str,
        slice: &str,
        no_longer_waits_for: &[String],
    ) -> ActivityRecordRequest {
        Self::new(
            prefrontal_core::module_name!(".campaign_slice_unblocked"),
            format!(
                "Campaign slice {slice} no longer waits for {}",
                no_longer_waits_for.join(", ")
            ),
            "campaign",
            id,
            json!({"slice": slice, "no_longer_waits_for": no_longer_waits_for}),
        )
    }

    pub fn campaign_closed(id: &str, title: &str, outcome: &str) -> ActivityRecordRequest {
        Self::new(
            prefrontal_core::module_name!(".campaign_closed"),
            format!("Spec campaign closed ({outcome}): {title}"),
            "campaign",
            id,
            json!({"outcome": outcome}),
        )
    }

    pub fn flow_installed(
        name: &str,
        version: &str,
        approval_kind: &str,
        card_id: Option<&str>,
        rule: Option<&str>,
    ) -> ActivityRecordRequest {
        let mut details = json!({"version": version, "approval_kind": approval_kind});
        if let Some(card_id) = card_id {
            details["card_id"] = json!(card_id);
        }
        if let Some(rule) = rule {
            details["rule"] = json!(rule);
        }
        Self::new(
            prefrontal_core::module_name!(".flow_installed"),
            format!("Flow installed: {name} {version}"),
            "flow",
            name,
            details,
        )
    }

    pub fn flow_enabled(name: &str, version: Option<&str>) -> ActivityRecordRequest {
        Self::flow_state("flow_enabled", "enabled", name, version)
    }

    pub fn flow_disabled(name: &str, version: Option<&str>) -> ActivityRecordRequest {
        Self::flow_state("flow_disabled", "disabled", name, version)
    }

    pub fn flow_removed(name: &str, version: Option<&str>) -> ActivityRecordRequest {
        Self::flow_state("flow_removed", "removed", name, version)
    }

    fn flow_state(
        kind: &str,
        state: &str,
        name: &str,
        version: Option<&str>,
    ) -> ActivityRecordRequest {
        let mut details = json!({"state": state});
        if let Some(version) = version {
            details["version"] = json!(version);
        }
        Self::new(
            match kind {
                "flow_enabled" => prefrontal_core::module_name!(".flow_enabled"),
                "flow_disabled" => prefrontal_core::module_name!(".flow_disabled"),
                _ => prefrontal_core::module_name!(".flow_removed"),
            },
            format!("Flow {state}: {name}"),
            "flow",
            name,
            details,
        )
    }

    pub fn package_approved(name: &str, version: &str) -> ActivityRecordRequest {
        Self::new(
            prefrontal_core::module_name!(".package_approved"),
            format!("Package approved: {name} {version}"),
            "package",
            name,
            json!({"version": version}),
        )
    }

    pub fn package_published(name: &str, version: i64) -> ActivityRecordRequest {
        Self::package_event("package_published", name, version, None)
    }

    pub fn package_installed(
        name: &str,
        version: i64,
        agent_id: Option<&str>,
    ) -> ActivityRecordRequest {
        let mut details = json!({"version": version});
        if let Some(agent_id) = agent_id {
            details["agent_id"] = json!(agent_id);
        }
        Self::new(
            prefrontal_core::module_name!(".package_installed"),
            format!("Package installed: {name} {version}"),
            "package",
            name,
            details,
        )
    }

    pub fn package_upgraded(
        name: &str,
        version: i64,
        previous_version: i64,
        agent_id: Option<&str>,
    ) -> ActivityRecordRequest {
        let mut details = json!({"version": version, "previous_version": previous_version});
        if let Some(agent_id) = agent_id {
            details["agent_id"] = json!(agent_id);
        }
        Self::new(
            prefrontal_core::module_name!(".package_upgraded"),
            format!("Package upgraded: {name} {version}"),
            "package",
            name,
            details,
        )
    }

    pub fn package_denied(name: &str, version: i64) -> ActivityRecordRequest {
        Self::new(
            prefrontal_core::module_name!(".package_denied"),
            format!("Package denied: {name} {version}"),
            "package",
            name,
            json!({"version": version}),
        )
    }

    fn package_event(
        kind: &str,
        name: &str,
        version: i64,
        previous_version: Option<i64>,
    ) -> ActivityRecordRequest {
        let mut details = json!({"version": version});
        if let Some(previous_version) = previous_version {
            details["previous_version"] = json!(previous_version);
        }
        let kind = match kind {
            "package_published" => prefrontal_core::module_name!(".package_published"),
            "package_installed" => prefrontal_core::module_name!(".package_installed"),
            _ => prefrontal_core::module_name!(".package_upgraded"),
        };
        let action = kind.rsplit('_').next().unwrap_or("published");
        Self::new(
            kind,
            format!("Package {action}: {name} {version}"),
            "package",
            name,
            details,
        )
    }

    pub fn grant_given(
        id: &str,
        grant_type: &str,
        grantee: &str,
        path_count: Option<usize>,
    ) -> ActivityRecordRequest {
        let mut details = json!({"grant_type": grant_type, "grantee": grantee});
        if let Some(path_count) = path_count {
            details["path_count"] = json!(path_count);
        }
        Self::new(
            prefrontal_core::module_name!(".grant_given"),
            format!("Grant given: {grantee}"),
            "grant",
            id,
            details,
        )
    }

    pub fn grant_revoked(id: &str) -> ActivityRecordRequest {
        Self::new(
            prefrontal_core::module_name!(".grant_revoked"),
            format!("Grant revoked: {id}"),
            "grant",
            id,
            json!({}),
        )
    }
}

fn encoded(request: &ActivityRecordRequest) -> Option<Vec<u8>> {
    if request.summary.is_empty() || request.summary.chars().count() > 200 {
        return None;
    }
    if let Some(details) = &request.details {
        if serde_json::to_vec(details).ok()?.len() > MAX_DETAILS_BYTES {
            return None;
        }
    }
    serde_json::to_vec(request).ok()
}

/// The production sender must use core's registered module connection: a
/// separate consumer connection would stamp the wrong actor in the ledger.
#[async_trait]
pub trait ActivitySender: Send + Sync + 'static {
    async fn send(&self, request: ActivityRecordRequest) -> Result<(), ActivityError>;
}

pub struct ModuleActivitySender(pub ModuleHandle);

#[async_trait]
impl ActivitySender for ModuleActivitySender {
    async fn send(&self, request: ActivityRecordRequest) -> Result<(), ActivityError> {
        match self.0.record_activity(request).await {
            // An older daemon has not opted into the ledger. Quietly skip the
            // notice rather than logging failures for otherwise valid actions.
            Ok(_) | Err(ActivityError::NotSupported) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

#[derive(Clone, Default)]
pub struct ActivityLedger {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    queue: RwLock<Queue>,
    dropped: Arc<AtomicU64>,
}

#[derive(Default)]
enum Queue {
    #[default]
    Dormant,
    Stopped,
    Running {
        sender: mpsc::Sender<TrackedActivity>,
        task: tokio::task::JoinHandle<()>,
        retired: Arc<std::sync::Mutex<bool>>,
    },
}

impl Drop for Queue {
    fn drop(&mut self) {
        if let Self::Running { task, retired, .. } = self {
            *retired.lock().unwrap_or_else(|error| error.into_inner()) = true;
            task.abort();
        }
    }
}

// Retiring the daemon connection aborts the drain. A queued record and a
// record awaiting a reply both still own their count until they settle.
struct TrackedActivity {
    pending: PendingActivity,
    count: DropCount,
}

struct DropCount(Option<Arc<AtomicU64>>);

impl DropCount {
    fn settle(&mut self, reason: Option<&str>) {
        if let (Some(counter), Some(reason)) = (self.0.take(), reason) {
            drop_event(&counter, reason);
        }
    }
}

impl Drop for DropCount {
    fn drop(&mut self) {
        self.settle(Some("connection retired before record settled"));
    }
}

struct PendingActivity {
    activity: ActivityRecordRequest,
    actor: Actor,
}

enum Actor {
    Scope(Option<ScopeCitation>),
    Session(Arc<prefrontal_core_store::AlfonsoCoreStore>, String),
}

impl ActivityLedger {
    /// Install only after HELLO_ACK advertises the ledger. Older daemons must
    /// not receive an unknown operation, even when actions keep succeeding.
    pub fn start(&self, capabilities: &[String], sender: Arc<dyn ActivitySender>) {
        let mut queue = self.inner.queue.write().unwrap_or_else(|e| e.into_inner());
        if !capabilities
            .iter()
            .any(|capability| capability == CAPABILITY)
        {
            if matches!(*queue, Queue::Running { .. }) {
                *queue = Queue::Stopped;
            }
            return;
        }
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        let retired = Arc::new(std::sync::Mutex::new(false));
        *queue = Queue::Running {
            sender: tx,
            task: tokio::spawn(drain(rx, sender, Arc::clone(&retired))),
            retired,
        };
    }

    pub fn stop(&self) {
        let mut queue = self.inner.queue.write().unwrap_or_else(|e| e.into_inner());
        if matches!(*queue, Queue::Running { .. }) {
            *queue = Queue::Stopped;
        }
    }

    pub fn observe_store(&self, store: &prefrontal_core_store::AlfonsoCoreStore) {
        let ledger = self.clone();
        store.set_approval_observer(Arc::new(move |activity| {
            use prefrontal_core_store::approval_activity::{flow_grant_id, ApprovalActivity};
            match activity {
                ApprovalActivity::FlowApproved {
                    flow_id,
                    version,
                    rule,
                    scope,
                    grants,
                } => {
                    let scope = scope.map(|(scope_ref, epoch)| ScopeCitation { scope_ref, epoch });
                    let approval_kind = if rule.is_some() { "policy" } else { "card" };
                    ledger.record(
                        Activity::flow_installed(
                            &flow_id,
                            &version.to_string(),
                            approval_kind,
                            None,
                            rule.as_deref(),
                        ),
                        scope.clone(),
                    );
                    for grant in grants {
                        ledger.record(
                            Activity::grant_given(
                                &flow_grant_id(&grant),
                                "flow_install",
                                &flow_id,
                                None,
                            ),
                            scope.clone(),
                        );
                    }
                }
                ApprovalActivity::FlowRemoved { flow_id, version } => {
                    let version = version.map(|version| version.to_string());
                    ledger.record(Activity::flow_removed(&flow_id, version.as_deref()), None);
                }
                ApprovalActivity::FlowStateChanged {
                    flow_id,
                    version,
                    enabled,
                    scope,
                } => {
                    let scope = scope.map(|(scope_ref, epoch)| ScopeCitation { scope_ref, epoch });
                    let version = version.map(|version| version.to_string());
                    let activity = if enabled {
                        Activity::flow_enabled(&flow_id, version.as_deref())
                    } else {
                        Activity::flow_disabled(&flow_id, version.as_deref())
                    };
                    ledger.record(activity, scope);
                }
                ApprovalActivity::CampaignMinted {
                    campaign_id,
                    title,
                    slice_count,
                    scope,
                } => {
                    ledger.record(
                        Activity::campaign_minted(&campaign_id, &title, slice_count),
                        Some(ScopeCitation {
                            scope_ref: scope.0,
                            epoch: scope.1,
                        }),
                    );
                }
                ApprovalActivity::CampaignFired {
                    campaign_id,
                    title,
                    draft,
                    scope,
                } => {
                    ledger.record(
                        Activity::campaign_fired(&campaign_id, &title, draft.as_deref()),
                        Some(ScopeCitation {
                            scope_ref: scope.0,
                            epoch: scope.1,
                        }),
                    );
                }
                ApprovalActivity::CampaignClosed {
                    campaign_id,
                    title,
                    outcome,
                    scope,
                    spend,
                } => {
                    let mut request=Activity::campaign_closed(&campaign_id, &title, &outcome);
                    request.details=json!({"outcome":outcome,"spend":spend,"spend_text":prefrontal_core::campaign::spend::spend_text(&spend)}).as_object().cloned();
                    ledger.record(
                        request,
                        Some(ScopeCitation {
                            scope_ref: scope.0,
                            epoch: scope.1,
                        }),
                    );
                }
                ApprovalActivity::PackageApproved {
                    package,
                    version,
                    manifest_json,
                } => {
                    ledger.record(
                        Activity::package_approved(&package, &version.to_string()),
                        None,
                    );
                    for grant in package_grants(&package, version, &manifest_json) {
                        ledger.record(
                            Activity::grant_given(
                                &flow_grant_id(&grant),
                                "flow_package",
                                &package,
                                None,
                            ),
                            None,
                        );
                    }
                }
                ApprovalActivity::PackagePublished { package, version } => {
                    ledger.record(Activity::package_published(&package, version), None);
                }
                ApprovalActivity::PackageUpgraded {
                    package,
                    version,
                    previous_version,
                    agent_id,
                } => {
                    ledger.record(
                        Activity::package_upgraded(
                            &package,
                            version,
                            previous_version,
                            agent_id.as_deref(),
                        ),
                        None,
                    );
                }
                ApprovalActivity::PackageInstalled {
                    package,
                    version,
                    agent_id,
                } => {
                    ledger.record(
                        Activity::package_installed(&package, version, Some(&agent_id)),
                        None,
                    );
                }
                ApprovalActivity::PackageDenied { package, version } => {
                    ledger.record(Activity::package_denied(&package, version), None);
                }
                ApprovalActivity::PackageRevoked {
                    package,
                    version,
                    manifest_json,
                } => {
                    for grant in package_grants(&package, version, &manifest_json) {
                        ledger.record(Activity::grant_revoked(&flow_grant_id(&grant)), None);
                    }
                }
                ApprovalActivity::GrantRevoked { id } => {
                    ledger.record(Activity::grant_revoked(&id), None)
                }
            }
        }));
        let ledger = self.clone();
        store.set_user_ask_observer(Arc::new(move |activity| {
            use prefrontal_core_store::user_ask_activity::UserAskActivity;
            let request = match activity {
                UserAskActivity::Filed {
                    request_id,
                    question,
                } => Activity::ask_filed(&request_id, &question),
                UserAskActivity::Answered {
                    request_id,
                    question,
                    option,
                } => Activity::ask_answered(&request_id, &question, option.as_deref()),
            };
            ledger.record(request, None);
        }));
    }

    /// Call after the state transaction commits. No network wait, retry or
    /// refusal can turn the committed action into a failure for its caller.
    pub fn record(&self, activity: ActivityRecordRequest, scope: Option<ScopeCitation>) {
        self.enqueue(PendingActivity {
            activity,
            actor: Actor::Scope(scope),
        });
    }

    /// Resolve the acting head's scope citation off the request path. A missing scope
    /// drops the notice instead of attributing an agent's action to core.
    pub fn record_for_session(
        &self,
        activity: ActivityRecordRequest,
        store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
        session: Option<&str>,
    ) {
        let actor = match session {
            Some(session) => Actor::Session(store, session.to_owned()),
            None => Actor::Scope(None),
        };
        self.enqueue(PendingActivity { activity, actor });
    }

    fn enqueue(&self, pending: PendingActivity) {
        let queue = self.inner.queue.read().unwrap_or_else(|e| e.into_inner());
        match &*queue {
            Queue::Dormant => {}
            Queue::Stopped => self.drop_event("ledger stopped"),
            Queue::Running { sender, .. } => {
                let tracked = TrackedActivity {
                    pending,
                    count: DropCount(Some(Arc::clone(&self.inner.dropped))),
                };
                if let Err(error) = sender.try_send(tracked) {
                    error
                        .into_inner()
                        .count
                        .settle(Some("queue full or closed"));
                }
            }
        }
    }

    fn drop_event(&self, reason: &str) {
        drop_event(&self.inner.dropped, reason);
    }

    pub fn dropped(&self) -> u64 {
        self.inner.dropped.load(Ordering::Relaxed)
    }
}

fn package_grants(
    package: &str,
    version: i64,
    manifest_json: &str,
) -> Vec<prefrontal_core_store::flow_install::FlowInstallGrant> {
    use prefrontal_core_store::flow_install::FlowInstallCard;
    let card = FlowInstallCard {
        install_id: None,
        flow_id: package.to_owned(),
        version,
        manifest_json: manifest_json.to_owned(),
        code_hash: String::new(),
        script: String::new(),
        author: json!({"operator": true}),
        placement: None,
        warnings: Value::Null,
        dry_run_summary: Value::Null,
        token_usage: Value::Null,
        dry_run_text: None,
        flow_identity: None,
        secrets: None,
    };
    serde_json::from_str(manifest_json)
        .ok()
        .and_then(|manifest| card.grants(&manifest).ok())
        .unwrap_or_default()
}

fn drop_event(counter: &AtomicU64, reason: &str) {
    let dropped = counter.fetch_add(1, Ordering::Relaxed) + 1;
    tracing::warn!(dropped, reason, "activity ledger event dropped");
}

async fn drain(
    mut queue: mpsc::Receiver<TrackedActivity>,
    sender: Arc<dyn ActivitySender>,
    retired: Arc<std::sync::Mutex<bool>>,
) {
    while let Some(TrackedActivity { pending, mut count }) = queue.recv().await {
        let scope = match pending.actor {
            Actor::Scope(scope) => scope,
            Actor::Session(store, session) => {
                let Some((scope_ref, epoch)) = store.current_head_activity_scope(&session) else {
                    count.settle(Some("acting session has no live scope"));
                    continue;
                };
                Some(ScopeCitation { scope_ref, epoch })
            }
        };
        let mut request = pending.activity;
        request.on = scope.map(ActivityOn::Scope);
        if encoded(&request).is_none() {
            count.settle(Some("invalid request"));
            continue;
        }
        // Aborting a task cannot stop a poll already in progress. Serialize
        // the first send poll with retirement so a queued record cannot
        // capture a wire after its ledger has stopped.
        let send = async {
            let mut send = sender.send(request);
            let first = std::future::poll_fn(|cx| {
                let retired = retired.lock().unwrap_or_else(|error| error.into_inner());
                std::task::Poll::Ready(
                    (!*retired).then(|| std::future::Future::poll(send.as_mut(), cx)),
                )
            })
            .await;
            match first {
                None => None,
                Some(std::task::Poll::Ready(result)) => Some(result),
                Some(std::task::Poll::Pending) => Some(send.await),
            }
        };
        match tokio::time::timeout(SEND_TIMEOUT, send).await {
            Ok(None) => break,
            Ok(Some(Ok(()))) => count.settle(None),
            Ok(Some(Err(ActivityError::Refused { body, .. })))
                if body.code == ACTIVITY_RATE_LIMITED =>
            {
                // Drop the refused event rather than retrying a potentially
                // committed write. Pause subsequent sends so a burst can drain.
                tracing::warn!(
                    code = body.code,
                    "activity ledger rate limited; backing off"
                );
                count.settle(Some("rate limited"));
                tokio::time::sleep(RATE_LIMIT_BACKOFF).await;
            }
            Ok(Some(Err(error))) => {
                tracing::warn!(
                    ?error,
                    "activity ledger recording refused or outcome unknown"
                );
                count.settle(Some("refused or outcome unknown"));
            }
            Err(_) => count.settle(Some("timed out; outcome unknown")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct FakeSender {
        calls: Mutex<Vec<Vec<u8>>>,
        responses: Mutex<std::collections::VecDeque<Result<(), ActivityError>>>,
        hang: bool,
    }

    impl FakeSender {
        fn new(responses: Vec<Result<(), ActivityError>>) -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(Vec::new()),
                responses: Mutex::new(responses.into()),
                hang: false,
            })
        }
    }

    #[async_trait]
    impl ActivitySender for FakeSender {
        async fn send(&self, request: ActivityRecordRequest) -> Result<(), ActivityError> {
            self.calls.lock().unwrap().push(encoded(&request).unwrap());
            if self.hang {
                std::future::pending().await
            } else {
                self.responses.lock().unwrap().pop_front().unwrap_or(Ok(()))
            }
        }
    }

    #[tokio::test]
    async fn real_module_sender_skips_unsupported_without_frames_or_retries() {
        use subc_client_rs::{
            test_support::ModuleHarness, HandlerOutcome, ModuleHandler, RequestCtx,
        };
        struct Echo;
        #[async_trait]
        impl ModuleHandler for Echo {
            async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
                HandlerOutcome::Response(body)
            }
        }
        let handle = Arc::new(Mutex::new(None));
        let captured = handle.clone();
        let mut daemon = ModuleHarness::start(
            move |live| {
                *captured.lock().unwrap() = Some(live);
                Echo
            },
            [],
        )
        .await;
        let live = handle.lock().unwrap().take().unwrap();
        assert!(matches!(
            live.record_activity(Activity::worker_launched("w1", "Routing fix"))
                .await,
            Err(ActivityError::NotSupported)
        ));
        let sender = Arc::new(ModuleActivitySender(live));
        assert!(sender
            .send(Activity::worker_launched("w1", "Routing fix"))
            .await
            .is_ok());

        let ledger = ActivityLedger::default();
        // Deliberately exercise the sender even when core's capability snapshot
        // and the handle disagree; the SDK must still send nothing.
        ledger.start(&[CAPABILITY.into()], sender);
        ledger.record(Activity::worker_launched("w2", "Another fix"), None);
        tokio::task::yield_now().await;
        assert_eq!(ledger.dropped(), 0, "unsupported must be a quiet skip");
        assert!(
            tokio::time::timeout(Duration::from_millis(25), daemon.next_frame())
                .await
                .is_err()
        );
        assert!(
            daemon.observed_frames().is_empty(),
            "no activity request or retry reached the daemon"
        );
        ledger.stop();
        daemon.shutdown().await;
    }

    #[test]
    fn exact_request_bytes_for_every_kind() {
        let cases = [
            (
                Activity::worker_launched("w1", "Routing fix"),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_launched","summary":"Worker launched: Routing fix","subject":{"type":"worker","id":"w1"},"details":{"execution":"w1"}}"#,
            ),
            (
                Activity::worker_launched_with_context(
                    "Routing fix",
                    Some("wi1"),
                    "ex1",
                    Some("openai/gpt-5"),
                    Some("/repo"),
                ),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_launched","summary":"Worker launched: Routing fix","subject":{"type":"work_item","id":"wi1"},"details":{"execution":"ex1","model_route":"openai/gpt-5","project":"/repo"}}"#,
            ),
            (
                Activity::worker_finished("bg_1", Some("wi1"), "Routing fix"),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_finished","summary":"Worker finished: Routing fix","subject":{"type":"work_item","id":"wi1"},"details":{"execution":"bg_1","outcome":"finished"}}"#,
            ),
            (
                Activity::worker_failed("bg_1", Some("wi1"), "Routing fix", "failed"),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_failed","summary":"Worker failed: Routing fix","subject":{"type":"work_item","id":"wi1"},"details":{"execution":"bg_1","outcome":"failed","score":null}}"#,
            ),
            (
                Activity::worker_settled(
                    "bg_1",
                    Some("wi1"),
                    "Routing fix",
                    "settled",
                    Some(86),
                    Some("abc123"),
                    false,
                ),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_settled","summary":"Worker settled · score 86: Routing fix","subject":{"type":"work_item","id":"wi1"},"details":{"execution":"bg_1","merged_ref":"abc123","outcome":"settled","score":86}}"#,
            ),
            (
                Activity::worker_settled(
                    "bg_2",
                    Some("wi2"),
                    "Partial review",
                    "settled",
                    Some(79),
                    None,
                    true,
                ),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_settled","summary":"Worker settled unintegrated: Partial review","subject":{"type":"work_item","id":"wi2"},"details":{"execution":"bg_2","outcome":"settled","score":79}}"#,
            ),
            (
                Activity::worker_rejected("bg_1", Some("wi1"), "Routing fix", Some(5)),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_rejected","summary":"Worker rejected: Routing fix","subject":{"type":"work_item","id":"wi1"},"details":{"execution":"bg_1","outcome":"rejected","score":5}}"#,
            ),
            (
                Activity::worker_cancelled("bg_1", Some("wi1"), "Routing fix"),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_cancelled","summary":"Worker cancelled: Routing fix","subject":{"type":"work_item","id":"wi1"},"details":{"execution":"bg_1","outcome":"cancelled"}}"#,
            ),
            (
                Activity::worker_discarded("bg_1", Some("wi1"), "Routing fix"),
                r#"{"op":"activity.record","kind":"prefrontal-core.worker_discarded","summary":"Worker discarded: Routing fix","subject":{"type":"work_item","id":"wi1"},"details":{"execution":"bg_1","outcome":"discarded"}}"#,
            ),
            (
                Activity::worker_allow_paths_granted("bg_1", Some("wi1"), 2),
                r#"{"op":"activity.record","kind":"prefrontal-core.grant_given","summary":"Grant given: worker bg_1","subject":{"type":"work_item","id":"wi1"},"details":{"execution":"bg_1","grant_type":"allow_paths","grantee":"worker bg_1","path_count":2}}"#,
            ),
            (
                Activity::campaign_fired("c1", "Routing", Some("/Users/example/drafts/draft.md")),
                r#"{"op":"activity.record","kind":"prefrontal-core.campaign_fired","summary":"Spec campaign fired: Routing","subject":{"type":"campaign","id":"c1"},"details":{"draft":"draft.md"}}"#,
            ),
            (
                Activity::ask_filed("ask_1", "Approve the revised routing?"),
                r#"{"op":"activity.record","kind":"prefrontal-core.ask_filed","summary":"Ask filed: Approve the revised routing?","subject":{"type":"ask","id":"ask_1"},"details":{}}"#,
            ),
            (
                Activity::ask_answered("ask_1", "Approve the revised routing?", Some("Approve")),
                r#"{"op":"activity.record","kind":"prefrontal-core.ask_answered","summary":"Ask answered: Approve the revised routing?","subject":{"type":"ask","id":"ask_1"},"details":{"option":"Approve"}}"#,
            ),
            (
                Activity::ask_answered("ask_2", "What should the report say?", None),
                r#"{"op":"activity.record","kind":"prefrontal-core.ask_answered","summary":"Ask answered: What should the report say?","subject":{"type":"ask","id":"ask_2"},"details":{}}"#,
            ),
            (
                Activity::campaign_minted("c1", "Routing", 4),
                r#"{"op":"activity.record","kind":"prefrontal-core.campaign_minted","summary":"Spec campaign minted: Routing","subject":{"type":"campaign","id":"c1"},"details":{"slice_count":4}}"#,
            ),
            (
                Activity::campaign_minted_with_added_waits(
                    "c1",
                    "Routing",
                    3,
                    &[prefrontal_core::work_graph::types::MintFenceWait {
                        earlier: 1,
                        later: 3,
                        shared_paths: vec!["Cargo.lock".into()],
                    }],
                ),
                r#"{"op":"activity.record","kind":"prefrontal-core.campaign_minted","summary":"Spec campaign minted: Routing","subject":{"type":"campaign","id":"c1"},"details":{"added_waits":["Mint added 1 waits where slice fences overlap; the longest chain is 2 slices."],"added_waits_total":1,"slice_count":3}}"#,
            ),
            (
                Activity::campaign_slice_unblocked(
                    "c1",
                    "s3",
                    &["s1".to_string(), "s2".to_string()],
                ),
                r#"{"op":"activity.record","kind":"prefrontal-core.campaign_slice_unblocked","summary":"Campaign slice s3 no longer waits for s1, s2","subject":{"type":"campaign","id":"c1"},"details":{"no_longer_waits_for":["s1","s2"],"slice":"s3"}}"#,
            ),
            (
                Activity::campaign_closed("c1", "Routing", "completed"),
                r#"{"op":"activity.record","kind":"prefrontal-core.campaign_closed","summary":"Spec campaign closed (completed): Routing","subject":{"type":"campaign","id":"c1"},"details":{"outcome":"completed"}}"#,
            ),
            (
                Activity::flow_installed("triage", "1.2.0", "policy", None, Some("trusted")),
                r#"{"op":"activity.record","kind":"prefrontal-core.flow_installed","summary":"Flow installed: triage 1.2.0","subject":{"type":"flow","id":"triage"},"details":{"approval_kind":"policy","rule":"trusted","version":"1.2.0"}}"#,
            ),
            (
                Activity::flow_enabled("triage", Some("1.2.0")),
                r#"{"op":"activity.record","kind":"prefrontal-core.flow_enabled","summary":"Flow enabled: triage","subject":{"type":"flow","id":"triage"},"details":{"state":"enabled","version":"1.2.0"}}"#,
            ),
            (
                Activity::flow_disabled("triage", Some("1.2.0")),
                r#"{"op":"activity.record","kind":"prefrontal-core.flow_disabled","summary":"Flow disabled: triage","subject":{"type":"flow","id":"triage"},"details":{"state":"disabled","version":"1.2.0"}}"#,
            ),
            (
                Activity::flow_removed("triage", Some("1.2.0")),
                r#"{"op":"activity.record","kind":"prefrontal-core.flow_removed","summary":"Flow removed: triage","subject":{"type":"flow","id":"triage"},"details":{"state":"removed","version":"1.2.0"}}"#,
            ),
            (
                Activity::package_approved("triage", "1.2.0"),
                r#"{"op":"activity.record","kind":"prefrontal-core.package_approved","summary":"Package approved: triage 1.2.0","subject":{"type":"package","id":"triage"},"details":{"version":"1.2.0"}}"#,
            ),
            (
                Activity::package_published("triage", 1),
                r#"{"op":"activity.record","kind":"prefrontal-core.package_published","summary":"Package published: triage 1","subject":{"type":"package","id":"triage"},"details":{"version":1}}"#,
            ),
            (
                Activity::package_installed("triage", 1, None),
                r#"{"op":"activity.record","kind":"prefrontal-core.package_installed","summary":"Package installed: triage 1","subject":{"type":"package","id":"triage"},"details":{"version":1}}"#,
            ),
            (
                Activity::package_installed("triage", 1, Some("ag1")),
                r#"{"op":"activity.record","kind":"prefrontal-core.package_installed","summary":"Package installed: triage 1","subject":{"type":"package","id":"triage"},"details":{"agent_id":"ag1","version":1}}"#,
            ),
            (
                Activity::package_upgraded("triage", 2, 1, None),
                r#"{"op":"activity.record","kind":"prefrontal-core.package_upgraded","summary":"Package upgraded: triage 2","subject":{"type":"package","id":"triage"},"details":{"previous_version":1,"version":2}}"#,
            ),
            (
                Activity::package_denied("triage", 1),
                r#"{"op":"activity.record","kind":"prefrontal-core.package_denied","summary":"Package denied: triage 1","subject":{"type":"package","id":"triage"},"details":{"version":1}}"#,
            ),
            (
                Activity::grant_given("g1", "flow_install", "triage", None),
                r#"{"op":"activity.record","kind":"prefrontal-core.grant_given","summary":"Grant given: triage","subject":{"type":"grant","id":"g1"},"details":{"grant_type":"flow_install","grantee":"triage"}}"#,
            ),
            (
                Activity::grant_given("g1", "consent_always", "worker w1", Some(2)),
                r#"{"op":"activity.record","kind":"prefrontal-core.grant_given","summary":"Grant given: worker w1","subject":{"type":"grant","id":"g1"},"details":{"grant_type":"consent_always","grantee":"worker w1","path_count":2}}"#,
            ),
            (
                Activity::grant_given("g2", "consent_always", "ag1", None),
                r#"{"op":"activity.record","kind":"prefrontal-core.grant_given","summary":"Grant given: ag1","subject":{"type":"grant","id":"g2"},"details":{"grant_type":"consent_always","grantee":"ag1"}}"#,
            ),
            (
                Activity::grant_revoked("g1"),
                r#"{"op":"activity.record","kind":"prefrontal-core.grant_revoked","summary":"Grant revoked: g1","subject":{"type":"grant","id":"g1"},"details":{}}"#,
            ),
        ];
        for (event, expected) in cases {
            let bytes = encoded(&event).unwrap();
            assert_eq!(
                bytes,
                expected
                    .replace(
                        prefrontal_core::LEGACY_MODULE_ID,
                        prefrontal_core::MODULE_ID
                    )
                    .as_bytes()
            );
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            let kind = request["kind"].as_str().unwrap();
            let (module, name) = kind.split_once('.').unwrap();
            assert_eq!(module, prefrontal_core::MODULE_ID);
            assert!(!name.is_empty() && name.len() <= 64);
            assert!(name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'));
        }
    }

    #[test]
    fn ask_activity_summaries_bound_questions_and_exclude_free_text() {
        let question = "q".repeat(130);
        let filed: Value =
            serde_json::from_slice(&encoded(&Activity::ask_filed("ask_1", &question)).unwrap())
                .unwrap();
        assert_eq!(filed["summary"], format!("Ask filed: {}", "q".repeat(120)));

        let free_text = "private answer text must never reach the ledger";
        let answered = Activity::ask_answered("ask_2", "What should the report say?", None);
        let bytes = encoded(&answered).unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains(free_text));
        let answered: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(answered["details"], json!({}));
        assert_eq!(answered["subject"], json!({"type":"ask","id":"ask_2"}));

        let choice = Activity::ask_answered("ask_3", "Approve?", Some("Approve"));
        let choice: Value = serde_json::from_slice(&encoded(&choice).unwrap()).unwrap();
        assert_eq!(choice["details"], json!({"option":"Approve"}));
    }

    #[test]
    fn scope_citation_has_no_body_actor_or_unknown_fields() {
        let mut request = Activity::worker_launched("w1", "Routing fix");
        request.on = Some(ActivityOn::Scope(ScopeCitation {
            scope_ref: "head:alf".into(),
            epoch: 7,
        }));
        let bytes = encoded(&request).unwrap();
        assert_eq!(bytes, r#"{"op":"activity.record","kind":"prefrontal-core.worker_launched","summary":"Worker launched: Routing fix","subject":{"type":"worker","id":"w1"},"details":{"execution":"w1"},"on":{"scope":{"ref":"head:alf","epoch":7}}}"#.replace(prefrontal_core::LEGACY_MODULE_ID, prefrontal_core::MODULE_ID).as_bytes());
    }

    #[test]
    fn requests_bound_summary_characters_and_details_bytes() {
        let mut event = Activity::worker_launched("w1", &"é".repeat(300));
        assert_eq!(event.summary.chars().count(), 200);
        assert!(encoded(&event).is_some());
        event.details = Some(
            json!({"blob": "x".repeat(4096)})
                .as_object()
                .unwrap()
                .clone(),
        );
        assert!(encoded(&event).is_none());
    }

    /// An oversized minted event would be dropped whole; summarizing keeps the
    /// serial warning visible even for a dense overlap graph.
    #[test]
    fn minted_added_waits_stay_within_the_details_limit() {
        let waits = (1..=24)
            .flat_map(|later| {
                (1..later).map(
                    move |earlier| prefrontal_core::work_graph::types::MintFenceWait {
                        earlier,
                        later,
                        shared_paths: vec!["crates/occipital-lang/".into()],
                    },
                )
            })
            .collect::<Vec<_>>();
        let event = Activity::campaign_minted_with_added_waits("c1", "Routing", 24, &waits);
        assert!(encoded(&event).is_some());
        let details = event.details.as_ref().unwrap();
        assert_eq!(details["added_waits_total"], 276);
        assert_eq!(
            details["added_waits"],
            json!([
            "Every slice waits on the one before it, so this campaign runs one slice at a time."
        ])
        );
    }

    #[test]
    fn minted_serial_notice_requires_a_chain_covering_every_slice() {
        let wait = |earlier, later| prefrontal_core::work_graph::types::MintFenceWait {
            earlier,
            later,
            shared_paths: vec![format!("src/{earlier}.rs")],
        };
        let notice = |count, waits: &[_]| {
            Activity::campaign_minted_with_added_waits("c1", "Routing", count, waits)
                .details
                .unwrap()
        };
        let serial = json!([
            "Every slice waits on the one before it, so this campaign runs one slice at a time."
        ]);
        assert_eq!(notice(3, &[wait(2, 3), wait(1, 2)])["added_waits"], serial);
        assert_eq!(
            notice(4, &[wait(1, 2), wait(2, 3)])["added_waits"],
            json!([
                "Mint added 2 waits where slice fences overlap; the longest chain is 3 slices."
            ])
        );
        assert_eq!(
            notice(3, &[wait(1, 2), wait(1, 3)])["added_waits"],
            json!([
                "Mint added 2 waits where slice fences overlap; the longest chain is 2 slices."
            ])
        );
        assert_eq!(
            notice(4, &[wait(1, 2), wait(3, 4)])["added_waits"],
            json!([
                "Mint added 2 waits where slice fences overlap; the longest chain is 2 slices."
            ])
        );
        assert!(!notice(1, &[]).contains_key("added_waits"));
    }

    #[tokio::test]
    async fn worker_activity_from_an_opencode2_head_cites_the_head_scope() {
        assert_worker_activity_cites_head_scope("opencode2").await;
    }

    #[tokio::test]
    async fn worker_activity_from_a_claude_code_head_cites_the_head_scope() {
        assert_worker_activity_cites_head_scope("claude-code").await;
    }

    #[tokio::test]
    async fn worker_activity_from_a_broca_head_cites_the_head_scope() {
        assert_worker_activity_cites_head_scope("broca").await;
    }

    async fn assert_worker_activity_cites_head_scope(harness: &str) {
        let fixture = crate::scope_owner::tests::Fixture::new(harness);
        fixture.add_head("head", harness, "ses_head");
        let store = fixture.store();
        store.register_head_session_scope("head", 10).unwrap();
        let head_scope = store.session_scope_for_agent("head").unwrap().unwrap();
        if harness == "broca" {
            use prefrontal_core_store::session_scope::ScopeHarness;
            assert!(store
                .session_scope_for_host_session(ScopeHarness::Broca, "ses_head")
                .unwrap()
                .is_none());
        }

        let ledger = ActivityLedger::default();
        let sender = FakeSender::new(vec![]);
        ledger.start(&[CAPABILITY.into()], sender.clone());
        ledger.record_for_session(
            Activity::worker_launched("w1", "Routing fix"),
            Arc::clone(store),
            Some("ses_head"),
        );
        for _ in 0..200 {
            if ledger.dropped() > 0 || !sender.calls.lock().unwrap().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            ledger.dropped(),
            0,
            "worker launch from {harness} was dropped"
        );
        let calls = sender.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        let event: Value = serde_json::from_slice(&calls[0]).unwrap();
        assert_eq!(
            event["on"]["scope"],
            json!({
                "ref": head_scope.scope_ref, "epoch": head_scope.scope_epoch,
            })
        );
    }

    #[tokio::test]
    async fn capability_absent_sends_nothing() {
        let ledger = ActivityLedger::default();
        let sender = FakeSender::new(vec![]);
        ledger.start(&["other/v1".into()], sender.clone());
        ledger.record(Activity::worker_launched("w1", "Routing fix"), None);
        tokio::task::yield_now().await;
        assert!(sender.calls.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limit_backs_off_before_next_event() {
        let ledger = ActivityLedger::default();
        let sender = FakeSender::new(vec![
            Err(ActivityError::Refused {
                reason: subc_client_rs::ActivityRefusal::RateLimited,
                body: Box::new(subc_protocol::ErrorBody::new(
                    ACTIVITY_RATE_LIMITED,
                    "rate limited",
                )),
            }),
            Ok(()),
        ]);
        ledger.start(&[CAPABILITY.into()], sender.clone());
        ledger.record(Activity::worker_launched("w1", "first"), None);
        ledger.record(Activity::worker_launched("w2", "second"), None);
        tokio::task::yield_now().await;
        assert_eq!(sender.calls.lock().unwrap().len(), 1);
        tokio::time::advance(Duration::from_millis(999)).await;
        tokio::task::yield_now().await;
        assert_eq!(sender.calls.lock().unwrap().len(), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(sender.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn refusal_and_timeout_do_not_stop_queue() {
        let ledger = ActivityLedger::default();
        let sender = FakeSender::new(vec![
            Err(ActivityError::Refused {
                reason: subc_client_rs::ActivityRefusal::Unavailable,
                body: Box::new(subc_protocol::ErrorBody::new(
                    ACTIVITY_UNAVAILABLE,
                    "unavailable",
                )),
            }),
            Ok(()),
        ]);
        ledger.start(&[CAPABILITY.into()], sender.clone());
        ledger.record(Activity::worker_launched("w1", "first"), None);
        ledger.record(Activity::worker_launched("w2", "second"), None);
        tokio::task::yield_now().await;
        assert_eq!(sender.calls.lock().unwrap().len(), 2);

        let hanging = Arc::new(FakeSender {
            hang: true,
            calls: Mutex::new(vec![]),
            responses: Mutex::new(Default::default()),
        });
        ledger.start(&[CAPABILITY.into()], hanging.clone());
        ledger.record(Activity::worker_launched("w3", "third"), None);
        ledger.record(Activity::worker_launched("w4", "fourth"), None);
        tokio::task::yield_now().await;
        assert_eq!(hanging.calls.lock().unwrap().len(), 1);
        tokio::time::advance(SEND_TIMEOUT).await;
        tokio::task::yield_now().await;
        assert_eq!(hanging.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn full_queue_drops_with_a_count_without_waiting() {
        let ledger = ActivityLedger::default();
        let sender = FakeSender::new(vec![]);
        ledger.start(&[CAPABILITY.into()], sender);
        for _ in 0..QUEUE_CAPACITY + 3 {
            ledger.record(Activity::grant_revoked("g1"), None);
        }
        assert_eq!(ledger.dropped(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn upgrade_drops_and_counts_each_pending_record_without_replay() {
        let ledger = ActivityLedger::default();
        let old = Arc::new(FakeSender {
            hang: true,
            calls: Mutex::new(vec![]),
            responses: Mutex::new(Default::default()),
        });
        ledger.start(&[CAPABILITY.into()], old.clone());
        ledger.record(Activity::worker_launched("in-flight", "first"), None);
        ledger.record(Activity::worker_launched("queued", "second"), None);
        tokio::task::yield_now().await;
        assert_eq!(old.calls.lock().unwrap().len(), 1);
        ledger.stop();
        ledger.record(Activity::worker_launched("gap", "third"), None);
        tokio::task::yield_now().await;
        assert_eq!(
            ledger.dropped(),
            3,
            "old reply, queued record, and gap record"
        );

        let new = FakeSender::new(vec![
            Err(ActivityError::Refused {
                reason: subc_client_rs::ActivityRefusal::Unavailable,
                body: Box::new(crate::scope_owner::upgrade_readiness::tests::upgrade_refusal()),
            }),
            Ok(()),
        ]);
        ledger.start(&[CAPABILITY.into()], new.clone());
        ledger.record(Activity::worker_launched("refused", "fourth"), None);
        ledger.record(Activity::worker_launched("committed", "fifth"), None);
        tokio::task::yield_now().await;
        assert_eq!(ledger.dropped(), 4);
        assert_eq!(old.calls.lock().unwrap().len(), 1);
        assert_eq!(new.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn package_authority_changes_record_approval_and_grants_once() {
        use prefrontal_core_store::flow_package::PackageApprovalState;
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
        let scratch = prefrontal_test_support::ScratchDir::new("activity-package");
        let store = open_migrated_for_tests(&dev_descriptor(
            "activity-package",
            scratch.path().join("core.db").to_string_lossy(),
        ))
        .unwrap();
        let ledger = ActivityLedger::default();
        let sender = FakeSender::new(vec![Err(ActivityError::ConnectionClosed)]);
        ledger.start(&[CAPABILITY.into()], sender.clone());
        ledger.observe_store(&store);
        let manifest =
            json!({"id":"owner-triage","version":1,"purpose":"Triage","status":["$self"]})
                .to_string();
        store
            .register_flow_package("owner-triage", 1, &"a".repeat(64), &manifest, 1)
            .unwrap();
        store
            .register_flow_package("owner-triage", 1, &"a".repeat(64), &manifest, 1)
            .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(
            sender.calls.lock().unwrap().len(),
            1,
            "one publication per inserted version"
        );
        store
            .set_flow_package_approval("owner-triage", 1, PackageApprovalState::Approved, 2)
            .unwrap();
        store
            .set_flow_package_approval("owner-triage", 1, PackageApprovalState::Approved, 3)
            .unwrap();
        assert_eq!(
            store
                .flow_package("owner-triage", 1)
                .unwrap()
                .unwrap()
                .approval_state,
            PackageApprovalState::Approved
        );
        tokio::task::yield_now().await;
        assert_eq!(sender.calls.lock().unwrap().len(), 3);
        let calls: Vec<Value> = sender
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|bytes| serde_json::from_slice(bytes).unwrap())
            .collect();
        assert_eq!(
            calls[0]["kind"],
            prefrontal_core::module_name!(".package_published")
        );
        assert_eq!(
            calls[1]["kind"],
            prefrontal_core::module_name!(".package_approved")
        );
        assert_eq!(
            calls[2]["kind"],
            prefrontal_core::module_name!(".grant_given")
        );
        assert_eq!(ledger.dropped(), 1);
        store
            .set_flow_package_approval("owner-triage", 1, PackageApprovalState::Revoked, 4)
            .unwrap();
        store
            .set_flow_package_approval("owner-triage", 1, PackageApprovalState::Revoked, 5)
            .unwrap();
        tokio::task::yield_now().await;
        assert_eq!(sender.calls.lock().unwrap().len(), 4);
        let revoked: Value = serde_json::from_slice(&sender.calls.lock().unwrap()[3]).unwrap();
        assert_eq!(
            revoked["kind"],
            prefrontal_core::module_name!(".grant_revoked")
        );
    }

    #[tokio::test]
    async fn package_publication_and_denial_are_recorded_after_distinct_commits() {
        use prefrontal_core_store::flow_package::PackageApprovalState;
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
        let scratch = prefrontal_test_support::ScratchDir::new("activity-package-upgrade");
        let store = open_migrated_for_tests(&dev_descriptor(
            "activity-package-upgrade",
            scratch.path().join("core.db").to_string_lossy(),
        ))
        .unwrap();
        let ledger = ActivityLedger::default();
        let sender = FakeSender::new(vec![]);
        ledger.start(&[CAPABILITY.into()], sender.clone());
        ledger.observe_store(&store);
        for version in [1, 2] {
            let manifest = json!({"id":"owner-triage","version":version,"purpose":"Triage","status":["$self"]}).to_string();
            store
                .register_flow_package(
                    "owner-triage",
                    version,
                    &format!("{version:x}").repeat(64),
                    &manifest,
                    version,
                )
                .unwrap();
        }
        store
            .set_flow_package_approval("owner-triage", 2, PackageApprovalState::Declined, 3)
            .unwrap();
        store
            .set_flow_package_approval("owner-triage", 2, PackageApprovalState::Declined, 4)
            .unwrap();
        tokio::task::yield_now().await;
        let calls: Vec<Value> = sender
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|bytes| serde_json::from_slice(bytes).unwrap())
            .collect();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls[0]["kind"],
            prefrontal_core::module_name!(".package_published")
        );
        assert_eq!(
            calls[1]["kind"],
            prefrontal_core::module_name!(".package_published")
        );
        assert_eq!(
            calls[2]["kind"],
            prefrontal_core::module_name!(".package_denied")
        );
    }
}
