//! Core's consent/v1 owner route. Catalog identity and daemon scope stamps are
//! authority; request-body labels are not. There is no legacy card fallback.
//!
//! The small control ledger lives in module_config until the action/outcome
//! stores arrive. Writers commit before publishing an immutable health snapshot;
//! supervisor probes never take the ledger lock or touch SQLite.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::ArcSwap;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{async_trait, CallError, CallOptions, ConsumerOptions, RouteHandle};
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
use subc_protocol::{BindIdentity, ErrorBody, Principal, RouteTarget};

use crate::catalog_follower::CatalogConsumer;
use crate::outbound_scope::ScopedOpen;
use crate::upgrade_readiness as readiness;
use crate::upgrade_readiness::current_readiness_owner;

mod catalog;
pub use catalog::ConsentCatalog;

pub const CAPABILITY: &str = "consent/v1";
/// A consent provider that advertises this shows a card's source script and
/// Basal's plain dry-run text, so `consent.request` may carry the top-level
/// `source` and `dry_run_text` keys. Its request object is closed, so a
/// provider without it would refuse them; `call` removes both keys then.
/// The string must match the one Cingulate advertises.
pub const CAP_CONSENT_CARD_TEXT_V1: &str = "consent-card-text/v1";
pub const CAP_CONSENT_CARD_EXPLANATIONS_V1: &str = "consent-card-explanations/v1";
/// Cingulate accepts flow and package cards without a deadline when it
/// advertises this capability.
pub const CAP_CONSENT_NO_EXPIRY_V1: &str = "consent-no-expiry/v1";
pub const CAP_FLOW_INSTALL_SECRETS_V1: &str = "flow-install-secrets/v1";
/// The `consent.request` keys that only a provider with
/// [`CAP_CONSENT_CARD_TEXT_V1`] accepts.
pub const CARD_TEXT_KEYS: [&str; 2] = ["source", "dry_run_text"];
const LEDGER_KEY: &str = "consent_client/v1";
const CORE: &str = prefrontal_core::MODULE_ID;
const TIMEOUT: Duration = Duration::from_secs(5);
pub const INTAKE_GRACE_MS: i64 = 15 * 60 * 1000;
pub const OUTCOME_GAP_MS: i64 = 24 * 60 * 60 * 1000;
// After restart the 24-hour gap check can use a success stamp up to an hour old.
const OUTCOME_SUCCESS_CHECKPOINT_MS: i64 = 60 * 60 * 1000;

fn unavailable(cause: &str) -> ErrorBody {
    ErrorBody::new(
        "consent_unavailable",
        format!("consent unavailable: {cause}"),
    )
    .with_detail(json!({"cause":cause}))
}

pub fn answer_feed(scope: Option<&ScopeStamp>) -> String {
    match scope {
        None => "answers".into(),
        Some(scope) => format!("answers:{}:{}", scope.scope_ref, scope.scope_epoch),
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutstandingWork {
    pub pending_intents: u64,
    pub unprocessed_answers: u64,
    pub unreported_executions: u64,
    pub unconsumed_outcomes: u64,
}

impl OutstandingWork {
    fn is_empty(&self) -> bool {
        self.pending_intents == 0
            && self.unprocessed_answers == 0
            && self.unreported_executions == 0
            && self.unconsumed_outcomes == 0
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FeedProgress {
    pub observed: u64,
    pub safe: u64,
    pub regressed_to: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlockedIntake {
    pub qualified_id: String,
    pub since_ms: i64,
    pub cursor_start: u64,
    pub cursor_end: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutcomePoll {
    pub last_success_ms: i64,
    pub cursor_start: u64,
    pub cursor_end: u64,
    pub owners: Vec<String>,
}

/// Future intake, notice and retirement writers update these facts, not health
/// strings. All conditions are derived in one place and survive process restart.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ConsentLedger {
    pub generation: Option<String>,
    pub selected: Option<String>,
    pub ambiguous: Vec<String>,
    pub unavailable_cause: Option<String>,
    pub replacement_refused: Option<String>,
    pub outstanding: BTreeMap<String, OutstandingWork>,
    pub feeds: BTreeMap<String, BTreeMap<String, FeedProgress>>,
    pub blocked_intake: BTreeMap<String, BlockedIntake>,
    pub outcome_poll: Option<OutcomePoll>,
}

impl ConsentLedger {
    /// A missing optional provider is an idle deployment state until durable
    /// owner work or an unsafe feed cursor needs that provider to advance.
    pub fn has_outstanding_work(&self) -> bool {
        self.outstanding.values().any(|work| !work.is_empty())
            || self
                .feeds
                .values()
                .flat_map(|feeds| feeds.values())
                .any(|feed| feed.safe < feed.observed || feed.regressed_to.is_some())
            || !self.blocked_intake.is_empty()
    }

    pub fn findings(&self, now: i64) -> Vec<String> {
        let mut findings = Vec::new();
        let outstanding = self.has_outstanding_work();
        if let Some(cause) = self.unavailable_cause.as_ref().filter(|_| outstanding) {
            findings.push(format!("consent: unavailable ({cause})"));
        }
        if self.selected.is_none()
            && self.ambiguous.is_empty()
            && self.unavailable_cause.is_none()
            && outstanding
        {
            findings.push(
                "consent: no consent/v1 provider bound; outstanding work cannot advance".into(),
            );
        }
        if self.ambiguous.len() > 1 {
            findings.push(format!(
                "consent: ambiguous consent/v1 providers: {}",
                self.ambiguous.join(", ")
            ));
        }
        if let Some(provider) = &self.replacement_refused {
            findings.push(format!(
                "consent: replacement by {provider} refused; generation {} has outstanding work",
                self.generation.as_deref().unwrap_or("unknown")
            ));
        }
        for (generation, feeds) in &self.feeds {
            for (feed, progress) in feeds {
                if let Some(cursor) = progress.regressed_to {
                    findings.push(format!("consent: {generation} {feed} cursor regressed from {} to {cursor}; ack blocked", progress.observed));
                }
            }
        }
        for blocked in self
            .blocked_intake
            .values()
            .filter(|b| now.saturating_sub(b.since_ms) > INTAKE_GRACE_MS)
        {
            findings.push(format!(
                "consent: retryable intake {} blocked cursor {}..{} for over fifteen minutes",
                blocked.qualified_id, blocked.cursor_start, blocked.cursor_end
            ));
        }
        if let Some(poll) = self.outcome_poll.as_ref().filter(|p| {
            (self.selected.is_some() || outstanding)
                && now.saturating_sub(p.last_success_ms) > OUTCOME_GAP_MS
        }) {
            findings.push(format!(
                "consent: outcomes poll gap over 24 hours; cursor {}..{}; owners {}",
                poll.cursor_start,
                poll.cursor_end,
                if poll.owners.is_empty() {
                    "unknown".into()
                } else {
                    poll.owners.join(", ")
                }
            ));
        }
        findings
    }

    pub fn metrics(&self, now: i64) -> Value {
        json!({"provider_generation":self.generation,"provider":self.selected,
            "ambiguous_providers":self.ambiguous,"unavailable_cause":self.unavailable_cause,
            "replacement_refused":self.replacement_refused,"outstanding":self.outstanding,
            "feeds":self.feeds,"blocked_intake":self.blocked_intake,
            "outcome_poll":self.outcome_poll,
            "conditions":self.findings(now)})
    }
}

pub type SharedConsentHealth = Arc<ArcSwap<ConsentLedger>>;

#[async_trait]
pub trait ConsentTransport: Send + Sync {
    async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody>;
    /// Drop any catalog read the transport is still reusing, so the next
    /// `catalog` call asks the daemon again. Transports that keep no copy
    /// have nothing to drop.
    fn forget_catalog(&self) {}
    async fn call(
        &self,
        provider: &str,
        scope: Option<&ScopeStamp>,
        body: Value,
    ) -> Result<Value, ErrorBody>;
}

pub struct ConsentClient {
    store: Arc<AlfonsoCoreStore>,
    transport: Arc<dyn ConsentTransport>,
    ledger: Mutex<ConsentState>,
    pub health: SharedConsentHealth,
    // The write side is held only for a binding change. Replacement cannot race
    // an in-flight old-generation call, even before it has a durable intent.
    generation_gate: tokio::sync::RwLock<()>,
    scope_supported: std::sync::atomic::AtomicBool,
}

struct ConsentState {
    durable: ConsentLedger,
    last_outcome_success_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionWithdrawal {
    Closed,
    NotOwner,
}

impl ConsentClient {
    /// The ledger has progress marks for every scope that ever got an answer.
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("consent.ledger", &self.ledger, |state, _| {
            let ledger = &state.durable;
            let feeds: usize = ledger.feeds.values().map(BTreeMap::len).sum();
            (
                ledger.outstanding.len() + ledger.blocked_intake.len() + feeds,
                prefrontal_core::held_memory::serialized_bytes(ledger),
            )
        });
    }

    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        transport: Arc<dyn ConsentTransport>,
    ) -> Result<Self, ErrorBody> {
        let ledger = store
            .load_module_config(LEDGER_KEY)
            .map_err(|e| unavailable(&format!("store: {e}")))?
            .map(|raw| {
                serde_json::from_str::<ConsentLedger>(&raw)
                    .map_err(|e| unavailable(&format!("store_decode: {e}")))
            })
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            store,
            transport,
            health: Arc::new(ArcSwap::from_pointee(ledger.clone())),
            ledger: Mutex::new(ConsentState {
                durable: ledger,
                last_outcome_success_ms: None,
            }),
            generation_gate: tokio::sync::RwLock::new(()),
            scope_supported: std::sync::atomic::AtomicBool::new(true),
        })
    }

    /// The closure describes durable facts only. A failed save publishes nothing.
    /// Action/notice writers must commit their own rows before marking work safe.
    pub fn update(
        &self,
        now: i64,
        change: impl FnOnce(&mut ConsentLedger) -> Result<(), ErrorBody>,
    ) -> Result<(), ErrorBody> {
        self.update_ledger(now, change, None)
    }

    /// Keep health current after every successful pass without writing a fresh checkpoint.
    pub fn record_outcome_poll_success(&self, now: i64) -> Result<(), ErrorBody> {
        self.update_ledger(
            now,
            |ledger| {
                if let Some(poll) = &mut ledger.outcome_poll {
                    if now.saturating_sub(poll.last_success_ms) > OUTCOME_SUCCESS_CHECKPOINT_MS {
                        poll.last_success_ms = now;
                    }
                }
                Ok(())
            },
            Some(now),
        )
    }

    fn update_ledger(
        &self,
        now: i64,
        change: impl FnOnce(&mut ConsentLedger) -> Result<(), ErrorBody>,
        outcome_success_ms: Option<i64>,
    ) -> Result<(), ErrorBody> {
        let mut state = self.ledger.lock().expect("consent ledger poisoned");
        let mut next = state.durable.clone();
        change(&mut next)?;
        if state.durable != next {
            self.store
                .save_module_config(LEDGER_KEY, &serde_json::to_string(&next).unwrap(), now)
                .map_err(|e| unavailable(&format!("store: {e}")))?;
        }
        state.last_outcome_success_ms = outcome_success_ms.or(state.last_outcome_success_ms);
        state.durable = next;
        let mut health = state.durable.clone();
        if let (Some(poll), Some(success_ms)) =
            (&mut health.outcome_poll, state.last_outcome_success_ms)
        {
            poll.last_success_ms = success_ms;
        }
        self.health.store(Arc::new(health));
        Ok(())
    }

    pub fn provider(&self) -> Option<String> {
        self.health.load().selected.clone()
    }

    pub fn scope_unsupported(&self, now: i64) -> Result<(), ErrorBody> {
        self.scope_supported
            .store(false, std::sync::atomic::Ordering::Release);
        self.update(now, |l| {
            l.unavailable_cause = Some("scope_unsupported".into());
            Ok(())
        })
    }

    pub async fn refresh_catalog(&self, now: i64) -> Result<(), ErrorBody> {
        self.refresh_catalog_entries(now).await.map(|_| ())
    }

    /// Hold from provider selection through durable disposition of an outcome page.
    /// Catalog refresh refuses a replacement rather than waiting on the pin.
    pub async fn pin_generation(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.generation_gate.read().await
    }

    /// Refreshes the binding and returns the provider capabilities from the same snapshot.
    async fn refresh_catalog_entries(&self, now: i64) -> Result<ConsentCatalog, ErrorBody> {
        let catalog = match self.transport.catalog().await {
            Ok(catalog) => catalog,
            Err(_) => {
                self.update(now, |l| {
                    l.selected = None;
                    l.ambiguous.clear();
                    l.unavailable_cause = Some("catalog_unreadable".into());
                    Ok(())
                })?;
                return Err(unavailable("catalog_unreadable"));
            }
        };
        // A healthy binding to the same sole provider needs no ledger update.
        // Capabilities still come from the snapshot we just read, even if they changed.
        if let Some(provider) = catalog.sole_provider() {
            let ledger = self.health.load();
            if ledger.generation.as_deref() == Some(provider)
                && ledger.selected.as_deref() == Some(provider)
                && ledger.ambiguous.is_empty()
                && ledger.unavailable_cause.is_none()
                && ledger.replacement_refused.is_none()
                && self
                    .scope_supported
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                return Ok(catalog);
            }
        }
        let gate = self.generation_gate.try_write();
        self.update(now, |l| {
            l.ambiguous = catalog.providers().cloned().collect();
            l.selected = None;
            l.unavailable_cause = None;
            l.replacement_refused = None;
            if let Some(provider) = catalog.sole_provider() {
                if l.generation.as_deref().is_some_and(|old| old != provider)
                    && (gate.is_err()
                        || l.generation
                            .as_ref()
                            .and_then(|old| l.outstanding.get(old))
                            .is_some_and(|work| !work.is_empty())
                        || l.generation
                            .as_ref()
                            .and_then(|old| l.feeds.get(old))
                            .is_some_and(|feeds| {
                                feeds
                                    .values()
                                    .any(|f| f.safe < f.observed || f.regressed_to.is_some())
                            }))
                {
                    l.replacement_refused = Some(provider.to_owned());
                    return Ok(());
                }
                l.generation = Some(provider.to_owned());
                l.selected = Some(provider.to_owned());
                l.ambiguous.clear();
                if !self
                    .scope_supported
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    l.unavailable_cause = Some("scope_unsupported".into());
                }
            }
            Ok(())
        })?;
        let ready = self.readiness();
        if ready.is_err() {
            // A reused catalog is only worth keeping while it binds a usable
            // provider. Otherwise the next operation reads again, so a provider
            // that registers or recovers is bound at once rather than after
            // the transport's freshness window.
            self.transport.forget_catalog();
        }
        ready.map(|_| catalog)
    }

    pub fn readiness(&self) -> Result<String, ErrorBody> {
        let l = self.health.load();
        if l.replacement_refused.is_some() {
            return Err(unavailable("generation_outstanding"));
        }
        if let Some(cause) = &l.unavailable_cause {
            return Err(unavailable(cause));
        }
        l.selected.clone().ok_or_else(|| {
            ErrorBody::new(
                "consent_not_bound",
                "no single consent/v1 provider is bound",
            )
        })
    }

    /// Record a high-water mark before intake. Regression commits a finding but
    /// never rewinds either cursor. A later consistent poll can clear the finding.
    pub fn observe_cursor(
        &self,
        generation: &str,
        feed: &str,
        cursor: u64,
        now: i64,
    ) -> Result<(), ErrorBody> {
        let mut regression = false;
        self.update(now, |l| {
            let f = l
                .feeds
                .entry(generation.into())
                .or_default()
                .entry(feed.into())
                .or_default();
            if cursor < f.observed {
                f.regressed_to = Some(cursor);
                regression = true;
            } else {
                f.observed = cursor;
                f.regressed_to = None;
            }
            Ok(())
        })?;
        if regression {
            Err(unavailable("cursor_regressed"))
        } else {
            Ok(())
        }
    }

    /// Called only after durable dispositions (and execution reports for answers).
    pub fn mark_safe(
        &self,
        generation: &str,
        feed: &str,
        cursor: u64,
        now: i64,
    ) -> Result<(), ErrorBody> {
        self.update(now, |l| {
            let f = l
                .feeds
                .get_mut(generation)
                .and_then(|feeds| feeds.get_mut(feed))
                .ok_or_else(|| unavailable("cursor_unobserved"))?;
            if f.regressed_to.is_some() || cursor < f.safe || cursor > f.observed {
                return Err(unavailable("cursor_unsafe"));
            }
            f.safe = cursor;
            Ok(())
        })
    }

    /// Send as the daemon-authenticated Core module, without attaching a worker
    /// session. The permission provider matches Core to the session owner saved
    /// when the ask was created; an already-answered ask is returned unchanged.
    pub async fn withdraw_tool_permission(
        &self,
        id: &str,
        now: i64,
    ) -> Result<PermissionWithdrawal, ErrorBody> {
        let reply = match self
            .call("consent.withdraw", json!({"elicitation_id":id}), None, now)
            .await
        {
            Ok(reply) => reply,
            Err(error) if error.code == "elicitation_not_owner" => {
                return Ok(PermissionWithdrawal::NotOwner);
            }
            Err(error) => return Err(error),
        };
        if reply["elicitation_id"] != id
            || reply["kind"] != "tool_permission"
            || !reply["state"].as_str().is_some_and(|state| {
                matches!(state, "settled" | "expired") || state.starts_with("refused:")
            })
        {
            return Err(unavailable("withdraw_reply"));
        }
        Ok(PermissionWithdrawal::Closed)
    }

    pub async fn call(
        &self,
        method: &str,
        params: Value,
        scope: Option<&ScopeStamp>,
        now: i64,
    ) -> Result<Value, ErrorBody> {
        self.call_with_capabilities(method, params, scope, now)
            .await
            .map(|(value, _)| value)
    }

    fn check_flow_install_secrets(
        catalog: &ConsentCatalog,
        provider: &str,
    ) -> Result<(), ErrorBody> {
        if !catalog
            .capabilities(provider)
            .iter()
            .any(|cap| cap == CAP_FLOW_INSTALL_SECRETS_V1)
        {
            return Err(ErrorBody::new(
                "invalid_params",
                format!("consent provider {provider} does not advertise flow-install-secrets/v1"),
            ));
        }
        Ok(())
    }

    /// What the provider that takes cards now declares, before a card is filed
    /// that an older one would refuse.
    pub async fn provider_capabilities(&self, now: i64) -> Result<Vec<String>, ErrorBody> {
        let catalog = self.refresh_catalog_entries(now).await?;
        let provider = self.readiness()?;
        Ok(catalog.capabilities(&provider).to_vec())
    }

    /// Return capabilities from the same catalog snapshot that selected the
    /// called provider, so feed semantics cannot come from another generation.
    pub async fn call_with_capabilities(
        &self,
        method: &str,
        mut params: Value,
        scope: Option<&ScopeStamp>,
        now: i64,
    ) -> Result<(Value, Vec<String>), ErrorBody> {
        if !matches!(
            method,
            "consent.request"
                | "consent.get"
                | "consent.await"
                | "consent.answers"
                | "consent.ack"
                | "consent.report_execution"
                | "consent.withdraw"
                | "consent.answer"
                | "consent.list_pending"
                | "consent.outcomes"
        ) {
            return Err(ErrorBody::new(
                "consent_method_invalid",
                "unknown consent operation",
            ));
        }
        for field in ["subject", "agent_id", "requester", "__elicitation_route"] {
            if params.get(field).is_some() {
                return Err(ErrorBody::new(
                    "consent_identity_in_body",
                    format!("{field} is not subject authority"),
                ));
            }
        }
        if method == "consent.request"
            && !matches!(
                params["kind"].as_str(),
                Some("flow_install" | "package" | "consent")
            )
        {
            return Err(ErrorBody::new(
                "consent_kind_not_owner",
                "core raises only flow_install, package and consent cards",
            ));
        }
        if let Some(scope) = scope {
            if scope.kind != ScopeKind::Head {
                return Err(ErrorBody::new(
                    "consent_worker_carriage",
                    "worker carriage has no subject authority",
                ));
            }
            crate::outbound_scope::check_attributes(&scope.attributes, CAPABILITY)
                .map_err(|e| e.error_body())?;
            if scope.owner
                != (Principal::Reserved {
                    module_id: CORE.into(),
                })
            {
                return Err(ErrorBody::new(
                    "consent_scope_not_owner",
                    "core does not own this scope",
                ));
            }
            let live = self
                .store
                .list_live_session_scopes()
                .map_err(|e| unavailable(&format!("store: {e}")))?;
            if !live.iter().any(|row| {
                row.scope_ref == scope.scope_ref
                    && row.scope_epoch == scope.scope_epoch
                    && row.kind == prefrontal_core_store::session_scope::SessionScopeKind::Head
            }) {
                return Err(ErrorBody::new(
                    "flow_install_scope_ended",
                    "author scope is not live at the attested epoch",
                ));
            }
        }
        let catalog = self.refresh_catalog_entries(now).await?;
        let _generation = self.generation_gate.read().await;
        let provider = self.readiness()?;
        let capabilities = catalog.capabilities(&provider).to_vec();
        if method == "consent.request" {
            if params["flow_install"].get("secrets").is_some() {
                // Recheck at send time: a recovered card must never lose its
                // vault approval requirements after a provider catalog change.
                Self::check_flow_install_secrets(&catalog, &provider)?;
                params.as_object_mut().unwrap().remove("expires_in_ms");
            }
            // No card that the kind guard above lets through needs a deadline.
            if provider == "cingulate"
                && capabilities
                    .iter()
                    .any(|cap| cap == CAP_CONSENT_NO_EXPIRY_V1)
            {
                if let Some(object) = params.as_object_mut() {
                    object.remove("expires_in_ms");
                }
            }
            let card_text = capabilities
                .iter()
                .any(|cap| cap == CAP_CONSENT_CARD_TEXT_V1);
            // A plain `consent` card can't carry these keys.
            let carries_card_text =
                matches!(params["kind"].as_str(), Some("flow_install" | "package"));
            if !card_text || !carries_card_text {
                if let Some(object) = params.as_object_mut() {
                    for key in CARD_TEXT_KEYS {
                        object.remove(key);
                    }
                }
            }
            if !carries_card_text
                || !capabilities
                    .iter()
                    .any(|cap| cap == CAP_CONSENT_CARD_EXPLANATIONS_V1)
            {
                if let Some(object) = params.as_object_mut() {
                    object.remove("explanation");
                    object.remove("changes");
                }
            }
        }
        if method == "consent.answer"
            && params["elicitation_id"]
                .as_str()
                .is_some_and(|id| id.starts_with("acc_"))
            && provider != "cingulate"
        {
            return Err(ErrorBody::new(
                "consent_not_bound",
                "tool-permission answers require Cingulate",
            ));
        }
        if method == "consent.ack" {
            let l = self.health.load();
            let cursor = params["cursor"]
                .as_u64()
                .ok_or_else(|| unavailable("cursor_unsafe"))?;
            let progress = l
                .feeds
                .get(&provider)
                .and_then(|feeds| feeds.get(&answer_feed(scope)));
            if progress.is_none_or(|f| f.regressed_to.is_some() || cursor > f.safe)
                || l.outstanding
                    .get(&provider)
                    .is_some_and(|w| w.unprocessed_answers > 0 || w.unreported_executions > 0)
            {
                return Err(unavailable("cursor_unsafe"));
            }
        }
        let result = self
            .transport
            .call(&provider, scope, json!({"method":method,"params":params}))
            .await;
        let value = match result {
            Ok(value) => value,
            Err(error) => {
                if error.code == "consent_unavailable" {
                    if error
                        .detail
                        .as_ref()
                        .is_some_and(|d| d["cause"] == "scope_unsupported")
                    {
                        self.scope_supported
                            .store(false, std::sync::atomic::Ordering::Release);
                    }
                    self.update(now, |l| {
                        l.unavailable_cause = Some(
                            error
                                .detail
                                .as_ref()
                                .and_then(|d| d["cause"].as_str())
                                .unwrap_or("provider_down")
                                .into(),
                        );
                        Ok(())
                    })?;
                }
                return Err(error);
            }
        };
        // The provider's envelope is unwrapped exactly once; nested result data
        // stays data rather than being interpreted as another envelope.
        let value = value
            .get("result")
            .cloned()
            .ok_or_else(|| unavailable("reply_envelope"))?;
        if matches!(method, "consent.answers" | "consent.outcomes") {
            let cursor = value["cursor"]
                .as_u64()
                .ok_or_else(|| unavailable("feed_decode"))?;
            let feed = if method == "consent.answers" {
                answer_feed(scope)
            } else {
                "outcomes".into()
            };
            self.observe_cursor(&provider, &feed, cursor, now)?;
        }
        Ok((value, capabilities))
    }
}

/// The SDK uses the daemon-issued registration channel to identify this consumer
/// as core. The transport opens a
/// fresh route for each call, so authority/epoch changes cannot reuse an old
/// scope. An uncertain request is returned to the durable action layer, never
/// automatically re-sent here.
///
/// The daemon connection under those routes is dialled once and shared by
/// every operation; it is dropped and dialled again only after the connection
/// itself fails. A catalog read is reused for [`CATALOG_FRESHNESS`], and is
/// dropped early when a call fails for a reason the catalog might explain.
pub struct SubcConsentTransport {
    connection_file: PathBuf,
    // Held across the dial, so concurrent first operations share one dial.
    consumer: tokio::sync::Mutex<Option<Arc<dyn ConsentConsumer>>>,
    catalog: Mutex<Option<CatalogRead>>,
    #[cfg(any(test, feature = "test-support"))]
    connector: Option<TestConnector>,
}

/// How long one catalog read answers further operations. A feed poll's
/// answers, execution reports and ack fall inside one window and share one
/// read. A provider swap is still noticed within the window, and at once when
/// a call to the old provider fails, because that failure drops the read.
const CATALOG_FRESHNESS: Duration = Duration::from_secs(2);

struct CatalogRead {
    // tokio's clock, so tests can move time with a paused runtime.
    read_at: tokio::time::Instant,
    entries: ConsentCatalog,
}

#[cfg(any(test, feature = "test-support"))]
type TestConnector = Box<dyn Fn() -> Result<Arc<dyn ConsentConsumer>, ErrorBody> + Send + Sync>;

impl SubcConsentTransport {
    pub fn new(connection_file: PathBuf) -> Self {
        Self {
            connection_file,
            consumer: tokio::sync::Mutex::new(None),
            catalog: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            connector: None,
        }
    }

    /// The shared connection, dialling it first if there is none.
    async fn consumer(&self) -> Result<Arc<dyn ConsentConsumer>, ErrorBody> {
        let mut slot = self.consumer.lock().await;
        if let Some(consumer) = slot.as_ref() {
            return Ok(Arc::clone(consumer));
        }
        let consumer = self.dial().await?;
        *slot = Some(Arc::clone(&consumer));
        Ok(consumer)
    }

    async fn dial(&self) -> Result<Arc<dyn ConsentConsumer>, ErrorBody> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(connect) = &self.connector {
            return connect();
        }
        let consumer = CatalogConsumer::connect(&self.connection_file, ConsumerOptions::default())
            .await
            .map_err(|_| unavailable("transport"))?;
        Ok(Arc::new(consumer))
    }

    /// Stop sharing a connection that failed, so the next operation dials
    /// again. Another operation may already have replaced it; that newer
    /// connection is kept.
    async fn connection_lost(&self, lost: &Arc<dyn ConsentConsumer>) {
        let mut slot = self.consumer.lock().await;
        if slot
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, lost))
        {
            *slot = None;
        }
        drop(slot);
        self.forget_catalog();
    }
}

/// The SDK boundary, below route selection and scope-selector construction.
/// Tests record these operations rather than replacing the consent transport,
/// so discarding a scope would visibly change open_scoped into call.
#[async_trait]
trait ConsentConsumer: Send + Sync {
    fn catalog_watch_open(&self) -> bool {
        false
    }
    async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody>;
    async fn open_scoped(
        &self,
        open: &ScopedOpen,
        provider: &str,
        attributes: &ScopeAttributes,
        options: CallOptions,
    ) -> Result<RouteHandle, crate::route_open::RouteOpenFailure>;
    async fn request(
        &self,
        handle: &RouteHandle,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError>;
    async fn call(
        &self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError>;
    async fn close(&self, handle: &RouteHandle);
}

#[async_trait]
impl ConsentConsumer for CatalogConsumer {
    fn catalog_watch_open(&self) -> bool {
        CatalogConsumer::catalog_watch_open(self)
    }
    async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
        tokio::time::timeout(TIMEOUT, self.consent_catalog())
            .await
            .map_err(|_| unavailable("catalog_unreadable"))?
            .map_err(|_| unavailable("catalog_unreadable"))
    }
    async fn open_scoped(
        &self,
        open: &ScopedOpen,
        provider: &str,
        attributes: &ScopeAttributes,
        options: CallOptions,
    ) -> Result<RouteHandle, crate::route_open::RouteOpenFailure> {
        crate::outbound_scope::check_attributes(attributes, provider)
            .map_err(|error| error.route_open_failure())?;
        open.wire_open(self, options)
            .await
            .map_err(crate::route_open::route_open_failure)
    }
    async fn request(
        &self,
        handle: &RouteHandle,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        subc_client_rs::SubcConsumer::request(self, handle, body, options).await
    }
    async fn call(
        &self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        crate::route_open::call(self, target, identity, body, options).await
    }
    async fn close(&self, handle: &RouteHandle) {
        let _ = self
            .close_handle(handle, subc_client_rs::CloseRouteOptions::default())
            .await;
    }
}

#[async_trait]
impl ConsentTransport for SubcConsentTransport {
    async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
        let consumer = self.consumer().await?;
        if consumer.catalog_watch_open() {
            return consumer.catalog().await;
        }
        let fresh = self
            .catalog
            .lock()
            .expect("consent catalog poisoned")
            .as_ref()
            .filter(|read| read.read_at.elapsed() < CATALOG_FRESHNESS)
            .map(|read| read.entries.clone());
        if let Some(entries) = fresh {
            return Ok(entries);
        }
        match consumer.catalog().await {
            Ok(entries) => {
                *self.catalog.lock().expect("consent catalog poisoned") = Some(CatalogRead {
                    read_at: tokio::time::Instant::now(),
                    entries: entries.clone(),
                });
                Ok(entries)
            }
            Err(error) => {
                // The catalog is the daemon's own answer, so failing to read
                // it is treated as a failed connection.
                self.connection_lost(&consumer).await;
                Err(error)
            }
        }
    }
    fn forget_catalog(&self) {
        *self.catalog.lock().expect("consent catalog poisoned") = None;
    }

    async fn call(
        &self,
        provider: &str,
        scope: Option<&ScopeStamp>,
        body: Value,
    ) -> Result<Value, ErrorBody> {
        let target = RouteTarget::ManagementSurface {
            module_id: provider.into(),
        };
        let identity = BindIdentity::new(CORE, "consent-owner");
        // `consent.await` answers when its own time is over at the latest.
        let wait = match body["method"].as_str() {
            Some("consent.await") => body["params"]["timeout_ms"].as_u64().unwrap_or(0),
            _ => 0,
        };
        let options = CallOptions {
            timeout: TIMEOUT + Duration::from_millis(wait),
            ..CallOptions::default()
        };
        let bytes = serde_json::to_vec(&body).map_err(|_| unavailable("request_encode"))?;
        let (consumer, response, lost) = if let Some(scope) = scope {
            let selector = crate::outbound_scope::core_scope_selector(
                &scope.scope_ref,
                scope.scope_epoch,
                &scope.attributes,
                provider,
            )
            .map_err(|error| error.error_body())?;
            let open = ScopedOpen::new(
                target,
                provider,
                identity,
                selector,
                &scope.attributes,
                options.clone(),
            )
            .map_err(consent_call_error)?;
            let owner = current_readiness_owner();
            let mut turn = open
                .turn(owner.as_deref(), readiness::deadline(TIMEOUT))
                .await
                .map_err(consent_call_error)?;
            let wait_error = |error| consent_call_error(CallError::from(error));
            turn.ready(Some(open.selector()))
                .await
                .map_err(wait_error)?;
            let consumer = self.consumer().await?;
            let (response, lost) = loop {
                let generation = turn
                    .ready(Some(open.selector()))
                    .await
                    .map_err(wait_error)?;
                let open_request = consumer.open_scoped(
                    &open,
                    provider,
                    &scope.attributes,
                    turn.options(options.clone()),
                );
                let Some(bound) = turn.start(generation, false, open_request).await else {
                    continue;
                };
                if !readiness::is_current(generation) {
                    continue;
                }
                break match bound {
                    Err(error) => {
                        let lost = matches!(
                            error,
                            crate::route_open::RouteOpenFailure::ConnectionLost { .. }
                        );
                        (Err(scoped_open_error(error)), lost)
                    }
                    Ok(handle) => {
                        let request =
                            consumer.request(&handle, bytes.clone(), turn.options(options.clone()));
                        let Some(result) = turn.start(generation, true, request).await else {
                            continue;
                        };
                        if readiness::is_current(generation) {
                            consumer.close(&handle).await;
                        }
                        let lost = result.as_ref().is_err_and(transport_lost);
                        (result.map_err(consent_call_error), lost)
                    }
                };
            };
            (consumer, response, lost)
        } else {
            let consumer = self.consumer().await?;
            let result = consumer.call(target, identity, bytes, options).await;
            let lost = result.as_ref().is_err_and(transport_lost);
            (consumer, result.map_err(consent_call_error), lost)
        };
        if lost {
            self.connection_lost(&consumer).await;
        } else if response
            .as_ref()
            .is_err_and(|error| error.code == "consent_unavailable")
        {
            // The provider may have gone or been replaced, so the next
            // operation reads the catalog again instead of reusing this one.
            self.forget_catalog();
        }
        serde_json::from_slice(&response?).map_err(|_| unavailable("reply_decode"))
    }
}

fn scoped_open_error(error: crate::route_open::RouteOpenFailure) -> ErrorBody {
    use crate::route_open::RouteOpenFailure;
    match error {
        RouteOpenFailure::Refused {
            code,
            message,
            detail,
        } => {
            if matches!(
                code.as_str(),
                "not_supported" | "scope_not_supported" | "scope_unsupported"
            ) {
                unavailable("scope_unsupported")
            // These are route.open refusals, not verdicts about an established
            // channel. Keep the provider availability mapping for open errors.
            } else if matches!(code.as_str(), "unknown_channel" | "stale_route_epoch")
                || provider_outage_code(&code)
                || matches!(
                    code.as_str(),
                    "module_not_found" | "module_not_ready" | "target_unavailable"
                )
            {
                unavailable("provider_down")
            } else {
                let mut error = ErrorBody::new(code, message);
                error.detail = detail;
                error
            }
        }
        RouteOpenFailure::TargetRejected { code, message } => ErrorBody::new(code, message),
        _ => unavailable("provider_down"),
    }
}

fn provider_outage_code(code: &str) -> bool {
    use subc_protocol::error_codes::{MODULE_RELOADING, MODULE_REMOVED};
    matches!(code, MODULE_RELOADING | MODULE_REMOVED)
}

/// Whether a failed call means the daemon connection itself is gone, rather
/// than the provider refusing, the route ending, or the reply running late.
fn transport_lost(error: &CallError) -> bool {
    use subc_client_rs::OutcomeUnknownCause;
    match error {
        // A daemon refusal of the route open still came over a working
        // connection; anything else unsent means the connection failed.
        CallError::NotSent(_) => crate::route_open::refusal_body(&error).is_none(),
        CallError::OutcomeUnknown(_) => !matches!(
            error.outcome_cause(),
            Some(OutcomeUnknownCause::Deadline | OutcomeUnknownCause::RouteEnded)
        ),
        CallError::StaleRouteHandle(_) => true,
        _ => false,
    }
}

fn consent_call_error(error: CallError) -> ErrorBody {
    match error {
        CallError::Module(body) if !provider_outage_code(&body.code) => body,
        _ => unavailable("provider_down"),
    }
}

#[cfg(test)]
#[path = "consent_client/route_fixture_tests.rs"]
pub mod route_fixture;

#[cfg(any(test, feature = "test-support"))]
pub mod tests {
    use super::*;
    #[cfg(test)]
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    pub fn owner_withdraw_vector(name: &str) -> Value {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/consent-owner-withdraw-v1")
            .join(name);
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    }

    #[cfg(test)]
    #[test]
    fn owner_withdraw_vector_bytes_match_pinned_sha256() {
        use sha2::{Digest, Sha256};
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/consent-owner-withdraw-v1");
        let manifest = std::fs::read(root.join("SHA256SUMS")).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&manifest)),
            "1c478dffdb799853cb76e44fdb23c99d3e6687cea3c3b110f8506b24c28c10ff"
        );
        let mut names = std::collections::BTreeSet::new();
        for line in std::str::from_utf8(&manifest).unwrap().lines() {
            let (hash, name) = line.split_once("  ").unwrap();
            assert!(names.insert(name.to_string()));
            assert_eq!(
                format!(
                    "{:x}",
                    Sha256::digest(std::fs::read(root.join(name)).unwrap())
                ),
                hash,
                "{name}"
            );
        }
        let actual = std::fs::read_dir(root)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.ends_with(".json"))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(names, actual);
        assert_eq!(names.len(), 10);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn owner_withdraw_pins_request_and_accepts_unchanged_settled_reply() {
        for case in ["scope-owner", "settled"] {
            let f = Fixture::new();
            f.bind("cingulate");
            let request = owner_withdraw_vector(&format!("{case}-withdraw-request.json"));
            *f.wire.reply.lock().unwrap() = Ok(owner_withdraw_vector(&format!(
                "{case}-withdraw-reply.json"
            )));
            assert_eq!(
                f.client
                    .withdraw_tool_permission(
                        request["params"]["elicitation_id"].as_str().unwrap(),
                        100
                    )
                    .await
                    .unwrap(),
                PermissionWithdrawal::Closed
            );
            let calls = f.wire.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, "cingulate");
            assert!(calls[0].1.is_none());
            assert_eq!(calls[0].2, request);
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn owner_withdraw_pins_not_owner_refusal_and_rejects_malformed_success() {
        let f = Fixture::new();
        f.bind("cingulate");
        let refusal = owner_withdraw_vector("non-owner-withdraw-refusal.json");
        *f.wire.reply.lock().unwrap() = Err(serde_json::from_value(refusal).unwrap());
        assert_eq!(
            f.client
                .withdraw_tool_permission("acc_5", 100)
                .await
                .unwrap(),
            PermissionWithdrawal::NotOwner
        );
        *f.wire.reply.lock().unwrap() = Ok(json!({"result":{"ok":true}}));
        assert_eq!(
            f.client
                .withdraw_tool_permission("acc_5", 101)
                .await
                .unwrap_err()
                .detail
                .unwrap()["cause"],
            "withdraw_reply"
        );
    }

    #[cfg(test)]
    struct RecordingConsumer {
        refuse_scope: bool,
        operations: Mutex<Vec<Value>>,
    }

    #[cfg(test)]
    impl RecordingConsumer {
        fn record(&self, operation: &str, target: RouteTarget, options: CallOptions) -> Value {
            let RouteTarget::ManagementSurface { module_id } = target else {
                panic!("consent must target a management surface");
            };
            assert!(options.consumer_identity.is_none());
            json!({"operation":operation,"provider":module_id})
        }
    }

    #[cfg(test)]
    #[async_trait]
    impl ConsentConsumer for RecordingConsumer {
        async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
            Ok(ConsentCatalog::from_modules(&[provider("scratch-consent")]))
        }

        async fn open_scoped(
            &self,
            open: &ScopedOpen,
            provider: &str,
            attributes: &ScopeAttributes,
            options: CallOptions,
        ) -> Result<RouteHandle, crate::route_open::RouteOpenFailure> {
            let mut operation = self.record("open_scoped", open.target().clone(), options);
            assert_eq!(provider, "scratch-consent");
            let identity = open.identity();
            assert_eq!(identity.harness, CORE);
            assert_eq!(identity.session, "consent-owner");
            let selector = open.selector();
            operation["scope"] = json!({"owner":selector.owner,"ref":selector.scope_ref,"epoch":selector.scope_epoch,"attributes":attributes});
            self.operations.lock().unwrap().push(operation);
            if self.refuse_scope {
                Err(crate::route_open::RouteOpenFailure::Refused {
                    code: "not_supported".into(),
                    message: "daemon refuses scoped carriage".into(),
                    detail: None,
                })
            } else {
                Ok(RouteHandle::detached(7, 9))
            }
        }

        async fn request(
            &self,
            handle: &RouteHandle,
            body: Vec<u8>,
            options: CallOptions,
        ) -> Result<Vec<u8>, CallError> {
            assert!(options.consumer_identity.is_none());
            self.operations.lock().unwrap().push(
                json!({"operation":"request","channel":handle.channel,"epoch":handle.epoch,
                "body":serde_json::from_slice::<Value>(&body).unwrap()}),
            );
            Ok(br#"{"result":{"elicitation_id":"card-1"}}"#.to_vec())
        }

        async fn call(
            &self,
            target: RouteTarget,
            _identity: BindIdentity,
            body: Vec<u8>,
            options: CallOptions,
        ) -> Result<Vec<u8>, CallError> {
            let mut operation = self.record("call", target, options);
            operation["body"] = serde_json::from_slice(&body).unwrap();
            self.operations.lock().unwrap().push(operation);
            Ok(br#"{"result":{"elicitation_id":"card-1"}}"#.to_vec())
        }

        async fn close(&self, handle: &RouteHandle) {
            self.operations
                .lock()
                .unwrap()
                .push(json!({"operation":"close","channel":handle.channel,"epoch":handle.epoch}));
        }
    }

    #[cfg(test)]
    fn recording_transport(refuse_scope: bool) -> (SubcConsentTransport, Arc<RecordingConsumer>) {
        let consumer = Arc::new(RecordingConsumer {
            refuse_scope,
            operations: Mutex::new(vec![]),
        });
        let mut transport = SubcConsentTransport::new(PathBuf::from("unused-consent-fixture"));
        let shared: Arc<dyn ConsentConsumer> = consumer.clone();
        transport.connector = Some(Box::new(move || Ok(Arc::clone(&shared))));
        (transport, consumer)
    }

    #[cfg(test)]
    fn transport_head_stamp() -> ScopeStamp {
        serde_json::from_value(json!({
            "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
            "ref":"0123456789abcdef0123456789abcdef","scope_epoch":42,"kind":"head",
            "attributes":{"agent_id":"head-agent","delegates":true},"owner_authorized":true,
        }))
        .unwrap()
    }

    #[cfg(test)]
    #[tokio::test]
    async fn production_transport_opens_the_attested_head_scope_and_never_calls_unscoped() {
        let (transport, consumer) = recording_transport(false);
        let result = transport
            .call(
                "scratch-consent",
                Some(&transport_head_stamp()),
                json!({"method":"consent.request","params":{"kind":"flow_install"}}),
            )
            .await
            .unwrap();
        assert_eq!(result, json!({"result":{"elicitation_id":"card-1"}}));
        assert_eq!(
            *consumer.operations.lock().unwrap(),
            vec![
                json!({"operation":"open_scoped","provider":"scratch-consent",
                "scope":{"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":"0123456789abcdef0123456789abcdef","epoch":42,"attributes":{"agent_id":"head-agent","delegates":true}}}),
                json!({"operation":"request","channel":7,"epoch":9,
                "body":{"method":"consent.request","params":{"kind":"flow_install"}}}),
                json!({"operation":"close","channel":7,"epoch":9}),
            ]
        );
    }

    #[cfg(test)]
    #[tokio::test]
    async fn production_transport_scope_refusal_never_calls_unscoped() {
        let (transport, consumer) = recording_transport(true);
        let error = transport
            .call(
                "scratch-consent",
                Some(&transport_head_stamp()),
                json!({"method":"consent.request","params":{"kind":"flow_install"}}),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "consent_unavailable");
        assert_eq!(error.detail.unwrap()["cause"], "scope_unsupported");
        assert_eq!(
            *consumer.operations.lock().unwrap(),
            vec![
                json!({"operation":"open_scoped","provider":"scratch-consent",
                "scope":{"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":"0123456789abcdef0123456789abcdef","epoch":42,"attributes":{"agent_id":"head-agent","delegates":true}}}),
            ]
        );
    }

    #[cfg(test)]
    #[tokio::test]
    async fn production_transport_explicitly_unscoped_owner_call_is_supervised() {
        let (transport, consumer) = recording_transport(false);
        transport
            .call(
                "scratch-consent",
                None,
                json!({"method":"consent.get","params":{"elicitation_id":"card-1"}}),
            )
            .await
            .unwrap();
        assert_eq!(
            *consumer.operations.lock().unwrap(),
            vec![json!({"operation":"call","provider":"scratch-consent",
                "body":{"method":"consent.get","params":{"elicitation_id":"card-1"}}}),]
        );
    }

    /// Answers every unscoped call with an empty feed page, or with the next
    /// queued failure, and counts catalog reads.
    #[cfg(test)]
    #[derive(Default)]
    struct SharedConnectionConsumer {
        catalog_reads: std::sync::atomic::AtomicUsize,
        methods: Mutex<Vec<String>>,
        failures: Mutex<std::collections::VecDeque<CallError>>,
    }

    #[cfg(test)]
    #[async_trait]
    impl ConsentConsumer for SharedConnectionConsumer {
        async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
            self.catalog_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(ConsentCatalog::from_modules(&[provider("scratch-consent")]))
        }

        async fn open_scoped(
            &self,
            _open: &ScopedOpen,
            _provider: &str,
            _attributes: &ScopeAttributes,
            _options: CallOptions,
        ) -> Result<RouteHandle, crate::route_open::RouteOpenFailure> {
            unreachable!("these tests send only unscoped owner calls")
        }

        async fn request(
            &self,
            _handle: &RouteHandle,
            _body: Vec<u8>,
            _options: CallOptions,
        ) -> Result<Vec<u8>, CallError> {
            unreachable!("these tests send only unscoped owner calls")
        }

        async fn call(
            &self,
            _target: RouteTarget,
            _identity: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> Result<Vec<u8>, CallError> {
            let body: Value = serde_json::from_slice(&body).unwrap();
            self.methods
                .lock()
                .unwrap()
                .push(body["method"].as_str().unwrap().into());
            if let Some(error) = self.failures.lock().unwrap().pop_front() {
                return Err(error);
            }
            Ok(br#"{"result":{"records":[],"cursor":0}}"#.to_vec())
        }

        async fn close(&self, _handle: &RouteHandle) {}
    }

    /// The production transport over [`SharedConnectionConsumer`], with a
    /// counter of how many connections it opened. The test connector stands in
    /// for dialling the daemon, so each count is one dial in production.
    #[cfg(test)]
    fn counted_transport() -> (
        Arc<dyn ConsentTransport>,
        Arc<SharedConnectionConsumer>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let consumer = Arc::new(SharedConnectionConsumer::default());
        let dials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut transport = SubcConsentTransport::new(PathBuf::from("unused-consent-fixture"));
        let shared: Arc<dyn ConsentConsumer> = consumer.clone();
        let counter = dials.clone();
        transport.connector = Some(Box::new(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Arc::clone(&shared))
        }));
        (Arc::new(transport), consumer, dials)
    }

    #[cfg(test)]
    fn count(counter: &std::sync::atomic::AtomicUsize) -> usize {
        counter.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(test)]
    #[tokio::test(start_paused = true)]
    async fn one_connection_and_one_catalog_read_serve_a_whole_answer_poll() {
        let scratch = ScratchDir::new("consent-client");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "consent-test",
                scratch.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let (transport, consumer, dials) = counted_transport();
        let client = ConsentClient::new(store, transport).unwrap();
        client
            .call("consent.answers", json!({"since":0}), None, 10)
            .await
            .unwrap();
        client
            .mark_safe("scratch-consent", "answers", 0, 11)
            .unwrap();
        client
            .call(
                "consent.report_execution",
                json!({"elicitation_id":"card-1"}),
                None,
                12,
            )
            .await
            .unwrap();
        client
            .call("consent.ack", json!({"cursor":0}), None, 13)
            .await
            .unwrap();
        assert_eq!(
            *consumer.methods.lock().unwrap(),
            ["consent.answers", "consent.report_execution", "consent.ack"]
        );
        assert_eq!(count(&dials), 1);
        assert_eq!(count(&consumer.catalog_reads), 1);

        // Once the read is older than the window, the catalog is read again
        // over the same connection.
        tokio::time::advance(CATALOG_FRESHNESS).await;
        client
            .call("consent.get", json!({"elicitation_id":"card-1"}), None, 14)
            .await
            .unwrap();
        assert_eq!(count(&consumer.catalog_reads), 2);
        assert_eq!(count(&dials), 1);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn a_lost_connection_is_dialled_again_but_a_provider_refusal_keeps_it() {
        let (transport, consumer, dials) = counted_transport();
        let get = || {
            transport.call(
                "scratch-consent",
                None,
                json!({"method":"consent.get","params":{"elicitation_id":"card-1"}}),
            )
        };
        get().await.unwrap();
        consumer
            .failures
            .lock()
            .unwrap()
            .push_back(CallError::Module(ErrorBody::new(
                "elicitation_not_found",
                "no such card",
            )));
        assert_eq!(get().await.unwrap_err().code, "elicitation_not_found");
        get().await.unwrap();
        assert_eq!(
            count(&dials),
            1,
            "a provider refusal is not a lost connection"
        );

        consumer
            .failures
            .lock()
            .unwrap()
            .push_back(CallError::NotSent(Box::new(std::io::Error::other(
                "connection reset",
            ))));
        assert_eq!(
            get().await.unwrap_err().detail.unwrap()["cause"],
            "provider_down"
        );
        assert_eq!(count(&dials), 1);
        get().await.unwrap();
        assert_eq!(count(&dials), 2, "the next call dials a new connection");
        get().await.unwrap();
        assert_eq!(count(&dials), 2);
    }

    pub struct FixtureTransport {
        pub catalog: Mutex<Result<Vec<Value>, String>>,
        pub reply: Mutex<Result<Value, ErrorBody>>,
        pub calls: Mutex<Vec<(String, Option<ScopeStamp>, Value)>>,
    }

    impl Default for FixtureTransport {
        fn default() -> Self {
            Self {
                catalog: Mutex::new(Ok(vec![])),
                reply: Mutex::new(Ok(json!({"result":{"elicitation_id":"card-1"}}))),
                calls: Mutex::new(vec![]),
            }
        }
    }

    pub fn provider(id: &str) -> Value {
        json!({"module_id":id,"capabilities":{"provides":["consent/v1"]}})
    }

    #[async_trait]
    impl ConsentTransport for FixtureTransport {
        async fn catalog(&self) -> Result<ConsentCatalog, ErrorBody> {
            self.catalog
                .lock()
                .unwrap()
                .as_deref()
                .map(ConsentCatalog::from_modules)
                .map_err(|_| unavailable("catalog_unreadable"))
        }

        async fn call(
            &self,
            provider: &str,
            scope: Option<&ScopeStamp>,
            body: Value,
        ) -> Result<Value, ErrorBody> {
            self.calls
                .lock()
                .unwrap()
                .push((provider.into(), scope.cloned(), body));
            self.reply.lock().unwrap().clone()
        }
    }

    #[cfg(test)]
    struct Fixture {
        scratch: ScratchDir,
        store: Arc<AlfonsoCoreStore>,
        wire: Arc<FixtureTransport>,
        client: ConsentClient,
    }

    #[cfg(test)]
    impl Fixture {
        fn new() -> Self {
            let scratch = ScratchDir::new("consent-client");
            let store = Arc::new(
                open_migrated_for_tests(&dev_descriptor(
                    "consent-test",
                    scratch.path().join("core.sqlite").to_string_lossy(),
                ))
                .unwrap(),
            );
            let wire = Arc::new(FixtureTransport::default());
            let client = ConsentClient::new(store.clone(), wire.clone()).unwrap();
            Self {
                scratch,
                store,
                wire,
                client,
            }
        }
        fn bind(&self, id: &str) {
            *self.wire.catalog.lock().unwrap() = Ok(vec![provider(id)]);
        }
        async fn get(&self) -> Result<Value, ErrorBody> {
            self.client
                .call("consent.get", json!({"elicitation_id":"card-1"}), None, 100)
                .await
        }
    }

    #[cfg(test)]
    fn card_text_request(kind: &str) -> Value {
        json!({"kind":kind,"title":"t","source":{"language":"typescript","text":"return 1;"},
            "dry_run_text":{"problems":[],"summary":"s","would":[]}})
    }

    #[cfg(test)]
    #[tokio::test]
    async fn repeated_consent_catalog_does_not_republish_a_healthy_binding() {
        let f = Fixture::new();
        f.bind("cingulate");
        f.client.refresh_catalog(100).await.unwrap();
        let health = f.client.health.load_full();
        for _ in 0..20 {
            f.client.refresh_catalog(100).await.unwrap();
        }
        assert!(Arc::ptr_eq(&health, &f.client.health.load_full()));
        assert_eq!(f.client.provider().as_deref(), Some("cingulate"));

        *f.wire.catalog.lock().unwrap() = Ok(vec![provider("second"), provider("cingulate")]);
        assert_eq!(
            f.client.refresh_catalog(100).await.unwrap_err().code,
            "consent_not_bound"
        );
        assert_eq!(f.client.health.load().ambiguous, ["cingulate", "second"]);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn explanation_keys_are_capability_gated_and_legacy_requests_stay_byte_identical() {
        for advertised in [false, true] {
            let f = Fixture::new();
            let mut entry = provider("cingulate");
            if advertised {
                entry["capabilities"]["provides"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(CAP_CONSENT_CARD_EXPLANATIONS_V1));
            }
            *f.wire.catalog.lock().unwrap() = Ok(vec![
                entry,
                json!({"module_id":"unrelated", "capabilities":{"provides":[CAP_CONSENT_CARD_EXPLANATIONS_V1]}}),
            ]);
            for kind in ["flow_install", "package"] {
                let legacy = json!({"kind":kind,"title":"t", "facts":[],
                    "preview":{"label":"Summary","text":"s"}, "expires_in_ms":1000});
                let mut explained = legacy.clone();
                explained["explanation"] = json!({"label":"What it does","text":"λ🙂\n"});
                explained["changes"] =
                    json!({"label":"What changed","text":"- The script is unchanged."});
                f.client
                    .call("consent.request", legacy.clone(), None, 100)
                    .await
                    .unwrap();
                f.client
                    .call("consent.request", explained.clone(), None, 100)
                    .await
                    .unwrap();
                let calls = f.wire.calls.lock().unwrap();
                let previous = &calls[calls.len() - 2].2;
                let current = &calls[calls.len() - 1].2;
                if advertised {
                    assert_eq!(current["params"], explained);
                } else {
                    assert_eq!(
                        serde_json::to_vec(current).unwrap(),
                        serde_json::to_vec(previous).unwrap()
                    );
                    assert_eq!(current["params"], legacy);
                    assert!(current["params"].get("explanation").is_none());
                    assert!(current["params"].get("changes").is_none());
                }
            }
            f.client
                .call(
                    "consent.request",
                    json!({"kind":"consent",
                "explanation":{"label":"What it does","text":"λ"},
                "changes":{"label":"What changed","text":"λ"}}),
                    None,
                    100,
                )
                .await
                .unwrap();
            let calls = f.wire.calls.lock().unwrap();
            assert_eq!(calls.last().unwrap().2["params"], json!({"kind":"consent"}));
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn card_text_keys_reach_only_a_provider_that_advertises_them() {
        for advertised in [false, true] {
            let f = Fixture::new();
            let mut entry = provider("cingulate");
            if advertised {
                entry["capabilities"]["provides"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(CAP_CONSENT_CARD_TEXT_V1));
            }
            *f.wire.catalog.lock().unwrap() = Ok(vec![entry]);
            for kind in ["flow_install", "package"] {
                f.client
                    .call("consent.request", card_text_request(kind), None, 100)
                    .await
                    .unwrap();
            }
            let calls = f.wire.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            for (_, _, body) in calls.iter() {
                for key in CARD_TEXT_KEYS {
                    assert_eq!(
                        body["params"].get(key).is_some(),
                        advertised,
                        "{key}: {body}"
                    );
                }
                assert_eq!(body["params"]["title"], "t");
            }
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn no_expiry_capability_omits_deadline_for_flow_and_package_cards() {
        for advertised in [false, true] {
            let f = Fixture::new();
            let mut entry = provider("cingulate");
            if advertised {
                entry["capabilities"]["provides"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(CAP_CONSENT_NO_EXPIRY_V1));
            }
            *f.wire.catalog.lock().unwrap() = Ok(vec![entry]);

            for kind in ["flow_install", "package"] {
                f.client
                    .call(
                        "consent.request",
                        json!({"kind":kind,"expires_in_ms":86_400_000}),
                        None,
                        100,
                    )
                    .await
                    .unwrap();
            }

            let calls = f.wire.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            for (_, _, body) in calls.iter() {
                let expiry = body["params"].get("expires_in_ms");
                if advertised {
                    assert!(expiry.is_none(), "{}", body["params"]);
                } else {
                    assert_eq!(expiry, Some(&json!(86_400_000)), "{}", body["params"]);
                }
            }
        }

        let f = Fixture::new();
        let mut entry = provider("other-consent-provider");
        entry["capabilities"]["provides"]
            .as_array_mut()
            .unwrap()
            .push(json!(CAP_CONSENT_NO_EXPIRY_V1));
        *f.wire.catalog.lock().unwrap() = Ok(vec![entry]);
        f.client
            .call(
                "consent.request",
                json!({"kind":"flow_install","expires_in_ms":86_400_000}),
                None,
                100,
            )
            .await
            .unwrap();
        assert_eq!(
            f.wire.calls.lock().unwrap()[0].2["params"]["expires_in_ms"],
            json!(86_400_000)
        );
    }

    /// Cingulate refuses `dry_run_text` on a `consent` card, so the card is filed
    /// without it. This is its own request from the consent-card-text-v1 corpus.
    #[cfg(test)]
    #[tokio::test]
    async fn dry_run_text_is_never_sent_on_a_consent_card() {
        let f = Fixture::new();
        let mut entry = provider("cingulate");
        entry["capabilities"]["provides"]
            .as_array_mut()
            .unwrap()
            .push(json!(CAP_CONSENT_CARD_TEXT_V1));
        *f.wire.catalog.lock().unwrap() = Ok(vec![entry]);
        let vector: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/consent-card-text-v1/dry-run-text-on-consent-request.json"
        ))
        .unwrap();
        assert_eq!(vector["params"]["kind"], "consent");
        assert!(vector["params"].get("dry_run_text").is_some());
        f.client
            .call("consent.request", vector["params"].clone(), None, 100)
            .await
            .unwrap();
        let mut filed = vector["params"].clone();
        filed.as_object_mut().unwrap().remove("dry_run_text");
        assert_eq!(f.wire.calls.lock().unwrap()[0].2["params"], filed);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn only_the_kinds_that_prefrontal_raises_are_sent() {
        let f = Fixture::new();
        *f.wire.catalog.lock().unwrap() = Ok(vec![provider("cingulate")]);
        for kind in ["flow_decision", "secret_use", "tool_permission"] {
            let error = f
                .client
                .call("consent.request", json!({"kind":kind}), None, 100)
                .await
                .unwrap_err();
            assert_eq!(error.code, "consent_kind_not_owner");
        }
        assert!(f.wire.calls.lock().unwrap().is_empty());
    }

    #[cfg(test)]
    #[tokio::test]
    async fn zero_providers_is_not_bound_and_creates_no_legacy_card() {
        let f = Fixture::new();
        assert_eq!(f.get().await.unwrap_err().code, "consent_not_bound");
        assert!(f.wire.calls.lock().unwrap().is_empty());
    }

    #[cfg(test)]
    #[tokio::test]
    async fn one_provider_is_bound_by_capability_not_name_and_unwraps_once() {
        let f = Fixture::new();
        f.bind("scratch-consent");
        *f.wire.reply.lock().unwrap() =
            Ok(json!({"result":{"result":{"elicitation_id":"card-1"}}}));
        assert_eq!(
            f.get().await.unwrap(),
            json!({"result":{"elicitation_id":"card-1"}})
        );
        assert_eq!(f.client.provider().as_deref(), Some("scratch-consent"));
        let calls = f.wire.calls.lock().unwrap();
        assert_eq!(calls[0].0, "scratch-consent");
        assert!(calls[0].1.is_none());
    }

    #[cfg(test)]
    #[tokio::test]
    async fn two_providers_are_not_bound_and_health_names_both_without_picking_one() {
        let f = Fixture::new();
        *f.wire.catalog.lock().unwrap() = Ok(vec![provider("second"), provider("first")]);
        assert_eq!(f.get().await.unwrap_err().code, "consent_not_bound");
        assert!(f.wire.calls.lock().unwrap().is_empty());
        let health = Arc::new(Mutex::new(crate::bus::health::BusHealth {
            consent: Some(f.client.health.clone()),
            ..Default::default()
        }));
        let mut report = subc_client_rs::HealthReport::ok();
        crate::bus::health::augment(&mut report, &health, 100);
        assert_eq!(report.status, subc_client_rs::HealthStatus::Degraded);
        assert_eq!(
            report.metrics.unwrap()["consent"]["ambiguous_providers"],
            json!(["first", "second"])
        );
        assert!(report.detail.unwrap().contains("first, second"));
        let reopened = ConsentClient::new(f.store.clone(), f.wire.clone()).unwrap();
        assert_eq!(reopened.health.load().ambiguous, ["first", "second"]);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn unreadable_catalog_is_unavailable_and_clears_binding() {
        let f = Fixture::new();
        f.bind("scratch-consent");
        f.get().await.unwrap();
        *f.wire.catalog.lock().unwrap() = Err("unreadable".into());
        let error = f.get().await.unwrap_err();
        assert_eq!(error.code, "consent_unavailable");
        assert_eq!(error.detail.unwrap()["cause"], "catalog_unreadable");
        assert_eq!(f.client.provider(), None);
        assert_eq!(f.wire.calls.lock().unwrap().len(), 1);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn down_provider_is_unavailable_and_creates_no_legacy_card() {
        let f = Fixture::new();
        f.bind("scratch-consent");
        *f.wire.reply.lock().unwrap() = Err(unavailable("provider_down"));
        let error = f.get().await.unwrap_err();
        assert_eq!(error.code, "consent_unavailable");
        assert_eq!(error.detail.unwrap()["cause"], "provider_down");
        assert_eq!(f.wire.calls.lock().unwrap().len(), 1);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn scope_unsupported_never_downgrades_to_an_unscoped_call() {
        let f = Fixture::new();
        f.bind("scratch-consent");
        f.client.scope_unsupported(10).unwrap();
        let error = f.get().await.unwrap_err();
        assert_eq!(error.code, "consent_unavailable");
        assert_eq!(error.detail.unwrap()["cause"], "scope_unsupported");
        assert!(f.wire.calls.lock().unwrap().is_empty());
    }

    #[cfg(test)]
    #[tokio::test]
    async fn replacement_is_refused_for_each_old_generation_obligation_and_survives_restart() {
        let f = Fixture::new();
        f.bind("old");
        f.get().await.unwrap();
        for work in [
            OutstandingWork {
                pending_intents: 1,
                ..Default::default()
            },
            OutstandingWork {
                unprocessed_answers: 1,
                ..Default::default()
            },
            OutstandingWork {
                unreported_executions: 1,
                ..Default::default()
            },
            OutstandingWork {
                unconsumed_outcomes: 1,
                ..Default::default()
            },
        ] {
            f.client
                .update(110, |l| {
                    l.outstanding.insert("old".into(), work);
                    Ok(())
                })
                .unwrap();
            f.bind("new");
            assert_eq!(
                f.get().await.unwrap_err().detail.unwrap()["cause"],
                "generation_outstanding"
            );
            assert_eq!(f.client.health.load().generation.as_deref(), Some("old"));
            let restarted = ConsentClient::new(f.store.clone(), f.wire.clone()).unwrap();
            assert_eq!(
                restarted
                    .refresh_catalog(120)
                    .await
                    .unwrap_err()
                    .detail
                    .unwrap()["cause"],
                "generation_outstanding"
            );
        }
        f.client
            .update(130, |l| {
                l.outstanding.clear();
                Ok(())
            })
            .unwrap();
        f.get().await.unwrap();
        assert_eq!(f.client.health.load().generation.as_deref(), Some("new"));
        assert_eq!(f.wire.calls.lock().unwrap().len(), 2);
    }

    #[cfg(test)]
    #[tokio::test]
    async fn regressed_feed_raises_durable_health_and_never_acks() {
        let f = Fixture::new();
        f.bind("scratch-consent");
        *f.wire.reply.lock().unwrap() = Ok(json!({"result":{"records":[],"cursor":10}}));
        f.client
            .call("consent.answers", json!({"since":0}), None, 10)
            .await
            .unwrap();
        f.client
            .mark_safe("scratch-consent", "answers", 10, 11)
            .unwrap();
        *f.wire.reply.lock().unwrap() = Ok(json!({"result":{"records":[],"cursor":9}}));
        assert_eq!(
            f.client
                .call("consent.answers", json!({"since":10}), None, 12)
                .await
                .unwrap_err()
                .detail
                .unwrap()["cause"],
            "cursor_regressed"
        );
        assert!(f
            .client
            .call("consent.ack", json!({"cursor":10}), None, 13)
            .await
            .is_err());
        assert!(f.client.health.load().findings(14)[0].contains("cursor regressed from 10 to 9"));
        assert_eq!(
            f.client.health.load().feeds["scratch-consent"]["answers"].safe,
            10
        );
        let restarted = ConsentClient::new(f.store.clone(), f.wire.clone()).unwrap();
        assert!(restarted
            .call("consent.ack", json!({"cursor":10}), None, 15)
            .await
            .is_err());
        assert!(f
            .wire
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|(_, _, body)| body["method"] != "consent.ack"));
    }

    #[cfg(test)]
    #[tokio::test]
    async fn feed_safety_blocks_unprocessed_or_unreported_ack_and_generation_replacement() {
        let f = Fixture::new();
        f.bind("old");
        *f.wire.reply.lock().unwrap() = Ok(json!({"result":{"records":[],"cursor":10}}));
        f.client
            .call("consent.answers", json!({"since":0}), None, 10)
            .await
            .unwrap();
        assert!(f.client.mark_safe("old", "answers", 11, 11).is_err());
        assert!(f
            .client
            .call("consent.ack", json!({"cursor":10}), None, 12)
            .await
            .is_err());
        f.bind("new");
        assert_eq!(
            f.get().await.unwrap_err().detail.unwrap()["cause"],
            "generation_outstanding"
        );
        f.bind("old");
        f.client.mark_safe("old", "answers", 10, 13).unwrap();
        for work in [
            OutstandingWork {
                unprocessed_answers: 1,
                ..Default::default()
            },
            OutstandingWork {
                unreported_executions: 1,
                ..Default::default()
            },
        ] {
            f.client
                .update(14, |l| {
                    l.outstanding.insert("old".into(), work);
                    Ok(())
                })
                .unwrap();
            assert!(f
                .client
                .call("consent.ack", json!({"cursor":10}), None, 15)
                .await
                .is_err());
        }
        f.client
            .update(16, |l| {
                l.outstanding.clear();
                Ok(())
            })
            .unwrap();
        f.client
            .call("consent.ack", json!({"cursor":10}), None, 17)
            .await
            .unwrap();
        f.bind("new");
        f.get().await.unwrap();
        assert_eq!(f.client.health.load().generation.as_deref(), Some("new"));
    }

    #[cfg(test)]
    #[test]
    fn scoped_route_authorization_errors_keep_their_codes() {
        use crate::route_open::RouteOpenFailure;
        for code in [
            "scope_ended",
            "scope_not_carrier",
            "scope_epoch_mismatch",
            "elicitation_not_owner",
        ] {
            assert_eq!(
                scoped_open_error(RouteOpenFailure::Refused {
                    code: code.into(),
                    message: "refused".into(),
                    detail: None,
                })
                .code,
                code
            );
        }
        assert_eq!(
            scoped_open_error(RouteOpenFailure::Refused {
                code: "not_supported".into(),
                message: "refused".into(),
                detail: None,
            })
            .detail
            .unwrap()["cause"],
            "scope_unsupported"
        );
    }

    #[cfg(test)]
    #[test]
    fn provider_transport_outages_are_unavailable_but_named_refusals_survive() {
        use subc_protocol::error_codes::{
            MODULE_RELOADING, MODULE_REMOVED, STALE_ROUTE_EPOCH, UNKNOWN_CHANNEL,
        };
        let route_dead = [UNKNOWN_CHANNEL, STALE_ROUTE_EPOCH].map(|code| {
            CallError::RouteDead(Box::new(ErrorBody::new(code, "daemon ended the route")))
        });
        let module_outage = [MODULE_RELOADING, MODULE_REMOVED]
            .map(|code| CallError::Module(ErrorBody::new(code, "provider outage")));
        for error in route_dead.into_iter().chain(module_outage) {
            let error = consent_call_error(error);
            assert_eq!(error.code, "consent_unavailable");
            assert_eq!(error.detail.unwrap()["cause"], "provider_down");
        }
        for code in [
            "elicitation_not_owner",
            "elicitation_invalid_body",
            "elicitation_not_found",
        ] {
            assert_eq!(
                consent_call_error(CallError::Module(ErrorBody::new(code, "provider refusal")))
                    .code,
                code
            );
        }
    }

    #[cfg(test)]
    #[tokio::test]
    async fn forged_identity_fields_in_core_requests_grant_nothing() {
        let f = Fixture::new();
        f.bind("scratch-consent");
        for field in ["subject", "agent_id", "requester", "__elicitation_route"] {
            let mut params = json!({"kind":"flow_install","body":{}});
            params[field] = json!("forged");
            assert_eq!(
                f.client
                    .call("consent.request", params, None, 10)
                    .await
                    .unwrap_err()
                    .code,
                "consent_identity_in_body"
            );
        }
        assert!(f.wire.calls.lock().unwrap().is_empty());
    }

    #[cfg(test)]
    #[test]
    fn consent_health_is_memory_only_even_while_sqlite_is_write_locked() {
        let f = Fixture::new();
        f.client
            .update(10, |l| {
                l.blocked_intake.insert(
                    "provider:id".into(),
                    BlockedIntake {
                        qualified_id: "provider:id".into(),
                        since_ms: 0,
                        cursor_start: 2,
                        cursor_end: 5,
                    },
                );
                l.outcome_poll = Some(OutcomePoll {
                    last_success_ms: 0,
                    cursor_start: 7,
                    cursor_end: 8,
                    owners: vec![],
                });
                Ok(())
            })
            .unwrap();
        let reopened = ConsentClient::new(f.store.clone(), f.wire.clone()).unwrap();
        let conn = rusqlite::Connection::open(f.scratch.path().join("core.sqlite")).unwrap();
        conn.execute_batch("BEGIN EXCLUSIVE").unwrap();
        // Poison the writer lock as well: even a SQLite read that WAL permits,
        // or an attempted ledger read through the client, cannot hide here.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = reopened.ledger.lock().unwrap();
            panic!("poison writer");
        }));
        let health = Arc::new(Mutex::new(crate::bus::health::BusHealth {
            consent: Some(reopened.health.clone()),
            ..Default::default()
        }));
        let mut report = subc_client_rs::HealthReport::ok();
        crate::bus::health::augment(&mut report, &health, OUTCOME_GAP_MS + 1);
        assert_eq!(report.status, subc_client_rs::HealthStatus::Degraded);
        let conditions = report.metrics.unwrap()["consent"]["conditions"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(conditions.len(), 3);
        let detail = report.detail.unwrap();
        assert!(detail.contains("no consent/v1 provider bound; outstanding work cannot advance"));
        assert!(detail.contains("provider:id blocked cursor 2..5"));
        assert!(detail.contains("cursor 7..8; owners unknown"));
        conn.execute_batch("ROLLBACK").unwrap();
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn scoped_consent_holds_before_dial_and_failure_does_not_send() {
    use readiness::{
        tests::{Owner, Registered},
        Publication, Readiness,
    };
    let owner = Arc::new(Owner::new(Readiness::Waiting));
    let _registered = Registered::install(owner.clone());
    let mut transport = SubcConsentTransport::new(PathBuf::new());
    transport.connector = Some(Box::new(|| {
        panic!("a failed reconnect must not dial or send consent")
    }));
    let scope = crate::outbound_scope::test_stamp(None);
    let mut call =
        Box::pin(transport.call("cingulate", Some(&scope), json!({"method":"consent.list"})));
    assert!(futures_util::poll!(&mut call).is_pending());
    owner.set(Readiness::Ready(1), Publication::Pending);
    assert!(futures_util::poll!(&mut call).is_pending());
    owner.set(Readiness::Failed, Publication::Current);
    assert!(call.await.is_err());
}
