use prefrontal_core::held_memory::HeldBytes;
use std::time::{Duration, Instant};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex, RwLock},
};

use cortexkit_bus_trait::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use subc_protocol::ErrorBody;

use crate::basal_core_client::{BasalCoreClient, BasalCoreError};
use crate::bus::module_events::{self, BodyFetcher, Notice, ReadError};

/// Reads the daemon catalog to check that Basal owns flow approvals.
#[async_trait::async_trait]
pub trait FlowCatalogSource: Send + Sync {
    async fn read(&self) -> Result<Vec<Value>, ErrorBody>;

    async fn read_basal_owner(&self) -> Result<bool, ErrorBody> {
        Ok(basal_owns_approvals(&self.read().await?))
    }
}

pub const CAPABILITY: &str = "flow-approvals/v1";
pub const OWNER_NOT_READY: &str = "module_not_ready";
pub const CAPABILITY_REQUIRED: &str = "basal_flow_approvals_required";
pub const CAPABILITY_REQUIRED_MESSAGE: &str =
    "The running Basal doesn't advertise flow-approvals/v1, and prefrontal no longer approves or serves flows itself. Upgrade Basal.";
pub const VERSION_EVENT: &str = "flow_version_changed";

pub fn basal_owns_approvals(modules: &[Value]) -> bool {
    modules.iter().any(|module| {
        module["module_id"] == crate::flow_relay::BASAL_MODULE_ID
            && module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| provides.iter().any(|cap| cap == CAPABILITY))
    })
}

pub struct ApprovalOwner {
    catalog: Arc<dyn FlowCatalogSource>,
    last: Mutex<Option<bool>>,
}

pub struct OwnerObservation {
    pub basal: bool,
    pub fresh: bool,
}

impl ApprovalOwner {
    pub fn new(catalog: Arc<dyn FlowCatalogSource>) -> Self {
        Self {
            catalog,
            last: Mutex::new(None),
        }
    }

    pub async fn require_basal(&self) -> Result<(), ErrorBody> {
        if self.read().await?.basal {
            Ok(())
        } else {
            Err(subc_protocol::ErrorBody::new(
                CAPABILITY_REQUIRED,
                CAPABILITY_REQUIRED_MESSAGE,
            ))
        }
    }

    pub async fn read(&self) -> Result<OwnerObservation, ErrorBody> {
        match self.catalog.read_basal_owner().await {
            Ok(basal) => {
                *self.last.lock().unwrap() = Some(basal);
                Ok(OwnerObservation { basal, fresh: true })
            }
            Err(error) if error.code == CAPABILITY_REQUIRED => {
                *self.last.lock().unwrap() = None;
                Err(error)
            }
            Err(error) => {
                tracing::debug!(code = %error.code, "could not read the flow approval owner from the catalog");
                self.last
                    .lock()
                    .unwrap()
                    .map(|basal| OwnerObservation {
                        basal,
                        fresh: false,
                    })
                    .ok_or_else(|| {
                        subc_protocol::ErrorBody::new(
                            "catalog_unavailable",
                            "The module list couldn't be read, and no earlier answer is known.",
                        )
                    })
            }
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_for_tests(&self, basal: bool) {
        *self.last.lock().unwrap() = Some(basal);
    }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VersionKind {
    Flow,
    Package,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VersionState {
    Active,
    Revoked,
}

#[derive(Debug, Deserialize)]
pub struct VersionChange {
    pub kind: VersionKind,
    pub flow_id: String,
    pub version: u32,
    pub code_hash: String,
    pub install_id: String,
    pub state: VersionState,
    pub at_ms: i64,
    pub seq: u64,
}

pub async fn read_version_change(
    fetcher: &dyn BodyFetcher,
    message: &Message,
    payload: Option<&[u8]>,
) -> Result<VersionChange, ReadError> {
    let content = || {
        ReadError::Content("a flow version change notice must carry no body of its own; its body comes from events_get".into())
    };
    if payload.is_some_and(|payload| !payload.is_empty()) {
        return Err(content());
    }
    let flow = message
        .headers
        .get("flow_id")
        .filter(|s| !s.is_empty())
        .ok_or_else(content)?;
    let seq = message
        .headers
        .get("seq")
        .and_then(|n| n.parse::<u64>().ok())
        .ok_or_else(content)?;
    let notice = Notice {
        module_id: crate::flow_relay::BASAL_MODULE_ID.into(),
        event_name: VERSION_EVENT.into(),
        version: 1,
        event_key: message.id.clone(),
        digest: message.digest.to_string(),
        headers: Default::default(),
    };
    let reply = module_events::fetch_verified(fetcher, &notice).await?;
    let event: VersionChange = serde_json::from_str(&reply.body).map_err(|_| content())?;
    if event.flow_id != *flow
        || event.seq != seq
        || event.version == 0
        || event.install_id.is_empty()
        || message.id != format!("{}:{}:{}", event.flow_id, event.version, event.seq)
    {
        return Err(ReadError::IdentityMismatch);
    }
    Ok(event)
}

#[derive(Debug, Serialize)]
pub struct RevokedPageRequest<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
pub struct RevokedPage {
    pub install_ids: Vec<String>,
    pub next: Option<String>,
}

const REFILL_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const REFILL_MAX_BACKOFF: Duration = Duration::from_millis(500);

#[derive(Default)]
pub struct RevokedInstalls {
    state: RwLock<Revocations>,
    refill_lock: tokio::sync::Mutex<()>,
}

impl RevokedInstalls {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("flow.revoked_installs", &self.state, |state, meter| {
            (state.ids.len(), state.ids.held_bytes(meter))
        });
    }
}

#[derive(Default)]
struct Revocations {
    ids: HashSet<String>,
    ready: bool,
    revision: u64,
    deliveries: usize,
    refill_task: Option<tokio::task::AbortHandle>,
    refused_writes: Mutex<Option<RefusedWrites>>,
}

struct RefusedWrites {
    since: Instant,
    count: u64,
}

impl Revocations {
    fn invalidate(&mut self) {
        self.ready = false;
        self.revision = self.revision.wrapping_add(1);
        if let Some(task) = self.refill_task.take() {
            task.abort();
        }
    }

    fn record_refusal(&self) {
        let mut refused = self.refused_writes.lock().unwrap();
        if let Some(refused) = refused.as_mut() {
            refused.count = refused.count.saturating_add(1);
        } else {
            *refused = Some(RefusedWrites {
                since: Instant::now(),
                count: 1,
            });
            tracing::warn!(
                "Flow writes to agents are being refused until the revoked install list loads"
            );
        }
    }
}

pub struct RevocationDelivery(Arc<RevokedInstalls>);

impl Drop for RevocationDelivery {
    fn drop(&mut self) {
        let mut state = self.0.state.write().unwrap();
        state.deliveries -= 1;
        if state.deliveries == 0 {
            state.invalidate();
        }
    }
}

impl RevokedInstalls {
    pub fn attach_delivery(self: &Arc<Self>, client: &Arc<BasalCoreClient>) -> RevocationDelivery {
        let mut state = self.state.write().unwrap();
        state.deliveries += 1;
        self.ensure_refill(&mut state, client);
        RevocationDelivery(Arc::clone(self))
    }

    pub fn invalidate(self: &Arc<Self>, client: &Arc<BasalCoreClient>) {
        let mut state = self.state.write().unwrap();
        state.invalidate();
        self.ensure_refill(&mut state, client);
    }

    pub fn refill_if_needed(self: &Arc<Self>, client: &Arc<BasalCoreClient>) {
        self.ensure_refill(&mut self.state.write().unwrap(), client);
    }

    fn ensure_refill(self: &Arc<Self>, state: &mut Revocations, client: &Arc<BasalCoreClient>) {
        if state.ready
            || state.deliveries == 0
            || state
                .refill_task
                .as_ref()
                .is_some_and(|task| !task.is_finished())
        {
            return;
        }
        let cache = Arc::clone(self);
        let client = Arc::clone(client);
        let revision = state.revision;
        state.refill_task = Some(
            tokio::spawn(async move { cache.retry_refill(&client, revision).await }).abort_handle(),
        );
    }

    async fn retry_refill(&self, client: &BasalCoreClient, revision: u64) {
        // Aborting a Tokio task does not wait for it to stop. A replacement
        // must not start a refill while the previous task still owns one.
        let _refill = self.refill_lock.lock().await;
        let mut delay = REFILL_INITIAL_BACKOFF;
        loop {
            {
                let state = self.state.read().unwrap();
                if state.revision != revision || state.ready {
                    return;
                }
            }
            match self.refill(client, revision).await {
                Ok(()) => return,
                Err(error) if delay == REFILL_INITIAL_BACKOFF => {
                    tracing::debug!(%error, "Could not load Basal's revoked install list; will retry");
                }
                Err(_) => {}
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(REFILL_MAX_BACKOFF);
        }
    }

    pub fn apply(&self, event: &VersionChange) {
        if event.state == VersionState::Revoked {
            self.state
                .write()
                .unwrap()
                .ids
                .insert(event.install_id.clone());
        }
    }

    pub fn check(&self, id: Option<&str>) -> Result<(), &'static str> {
        self.while_unrevoked(id, false, || ())
    }

    pub fn while_unrevoked<T>(
        &self,
        id: Option<&str>,
        is_write: bool,
        write: impl FnOnce() -> T,
    ) -> Result<T, &'static str> {
        let id = id
            .filter(|id| !id.is_empty())
            .ok_or("sink_install_id_required")?;
        let state = self.state.read().unwrap();
        if state.ids.contains(id) {
            Err("sink_install_revoked")
        } else if !state.ready {
            if is_write {
                state.record_refusal();
            }
            Err("sink_revocations_unavailable")
        } else {
            // Keep admission ordered with applying a revocation, including
            // while the sink waits for the store's writer lock.
            Ok(write())
        }
    }

    async fn refill(&self, client: &BasalCoreClient, revision: u64) -> Result<(), BasalCoreError> {
        let mut after = None;
        let mut seen = HashSet::new();
        loop {
            let request = RevokedPageRequest {
                after: after.as_deref(),
            };
            let page =
                tokio::time::timeout(Duration::from_secs(5), client.revoked_install_ids(&request))
                    .await
                    .map_err(|_| {
                        BasalCoreError::RouteLost(
                            "Basal did not answer flow.revoked_install_ids within 5 seconds".into(),
                        )
                    })??;
            let mut state = self.state.write().unwrap();
            if state.revision != revision {
                return Ok(());
            }
            state.ids.extend(page.install_ids);
            let Some(next) = page.next else {
                state.ready = true;
                if let Some(refused) = state.refused_writes.get_mut().unwrap().take() {
                    tracing::info!(
                        waited_ms = refused.since.elapsed().as_millis() as u64,
                        writes_refused = refused.count,
                        "Flow writes to agents can resume now that the revoked install list is loaded"
                    );
                }
                return Ok(());
            };
            if !seen.insert(next.clone()) {
                return Err(BasalCoreError::UnreadableReply {
                    method: "flow.revoked_install_ids",
                    detail:
                        "the revoked install id pages repeat a cursor, so the list would never end"
                            .into(),
                });
            }
            after = Some(next);
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
#[path = "flow_approvals/fixture_tests.rs"]
pub mod fixture;
#[cfg(test)]
mod tests;
