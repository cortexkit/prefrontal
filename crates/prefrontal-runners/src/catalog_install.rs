//! Prefrontal's verified projection of Entorhinal's computer-wide install target.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::{watch, Mutex, Notify};

use prefrontal_core_store::catalog_reconcile::Selections;
use prefrontal_core_store::{catalog_generation::BlockedCatalogPin, AlfonsoCoreStore};

use crate::bus::entorhinal_changes::Refresh;
use crate::catalog_blob::{BlobCache, CatalogWire};
use crate::catalog_consumer::InstalledFlows;
use crate::catalog_generation::{
    decode_result, pin_status, CatalogPin, CatalogRefusal, GenerationError, GenerationState,
    PackageKind, PinState, PinnedStatus, ACK_ACTIVATION_OP,
};
use crate::catalog_package_persona::{install, PackageReads, RoleRefusal};

pub use crate::catalog_package_persona::install::{
    revision_capabilities, InstallPersonaFlow, InstalledPersona,
};

/// How long core waits for Entorhinal to answer a relayed identity call.
pub const RELAY_TIMEOUT_MS: u64 = 4_000;

pub const INSTALL_GENERATION_OP: &str = "catalog.install_generation";
// Match the retry cadence of the long-lived Entorhinal identity reader.
const READ_RETRY_INITIAL: Duration = Duration::from_millis(100);
const READ_RETRY_MAX: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Target {
    Install,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct InstallGeneration {
    #[serde(rename = "target")]
    _target: Target,
    pub generation_id: String,
    pub state: GenerationState,
    pub pin_digest: String,
    pub closure: Vec<CatalogPin>,
    #[serde(default)]
    pub pinned_status: Vec<PinnedStatus>,
    pub error: Option<GenerationError>,
}

impl InstallGeneration {
    pub fn status(&self, pin: &CatalogPin) -> Option<PinnedStatus> {
        pin_status(pin, &self.pinned_status, self.error.as_ref())
    }

    #[cfg(test)]
    fn blocked(&self, pin: &CatalogPin) -> bool {
        self.status(pin)
            .is_some_and(|status| status.state.blocked())
    }

    fn active(&self) -> bool {
        matches!(
            self.state,
            GenerationState::Active | GenerationState::Degraded
        )
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
pub struct LockedPackage {
    pub name: String,
    pub incarnation: String,
}

/// Entorhinal's install target as of one applied read, independent of local staging.
#[derive(Debug, Deserialize)]
pub struct InstallTarget {
    /// The registry journal number, used to ignore replies older than the one
    /// applied. Releases of the Agents and Projects module (Entorhinal) before
    /// its install-set release don't send it; those replies read as 0, so they
    /// are always applied in arrival order.
    #[serde(default)]
    pub generation: u64,
    pub locked: Vec<LockedPackage>,
    pub active: Option<InstallGeneration>,
    pub ready: Vec<InstallGeneration>,
    /// Absent when there is no pending error.
    #[serde(default)]
    pub pending_error: Option<Value>,
}

impl InstallTarget {
    fn same_projection(&self, previous: &Self) -> bool {
        // A pending preparation error is returned to callers, not published.
        self.generation == previous.generation
            && self.active == previous.active
            && self.ready == previous.ready
            && (self.locked == previous.locked
                || self.locked.iter().collect::<BTreeSet<_>>()
                    == previous.locked.iter().collect::<BTreeSet<_>>())
    }

    pub fn selected(&self) -> Option<&InstallGeneration> {
        self.ready.last().or(self.active.as_ref())
    }

    pub fn locked_pin(&self, pin: &CatalogPin) -> bool {
        self.locked.iter().any(|locked| {
            locked.name == pin.name && pin.incarnation.as_ref() == Some(&locked.incarnation)
        })
    }

    fn root_persona(&self, pin: &CatalogPin) -> bool {
        pin.root
            && self.selected().is_some_and(|generation| {
                generation.closure.iter().any(|selected| {
                    selected.name == pin.name
                        && selected.kind == PackageKind::Persona
                        && selected.root
                        && selected.incarnation == pin.incarnation
                })
            })
    }
}

#[derive(Deserialize)]
struct ActivationReply {
    generation: InstallGeneration,
}

/// Only pins in this snapshot are exposed for new resolutions. The manifest
/// and archive bytes live in the verified, digest-addressed blob cache.
#[derive(Debug, Default)]
pub struct InstalledPackages {
    generation_id: Option<String>,
    source: Option<InstallGeneration>,
    pins: Vec<CatalogPin>,
    by_contract: BTreeMap<String, RoleEntry>,
    persona_keys: BTreeMap<String, String>,
    personas: BTreeMap<String, Arc<InstalledPersona>>,
    composition_base: Option<Arc<InstalledPersona>>,
    last_persona_versions: BTreeMap<String, String>,
    statuses: BTreeMap<String, PinnedStatus>,
    needs_restaging: bool,
    eligible_roots: BTreeSet<String>,
    skill_descriptions: BTreeMap<String, String>,
    skill_titles: BTreeMap<String, String>,
    /// Skills without their folder in the shared skills folder, and why.
    skill_placement: BTreeMap<String, CatalogRefusal>,
    flows: Option<watch::Receiver<Option<Arc<InstalledFlows>>>>,
}

pub type InstalledRoles = InstalledPackages;

mod private_persona;

impl InstalledPackages {
    /// Why an installed skill, named by GitHub reference or package, has no
    /// folder of its own. A skill whose folder a package took isn't missing.
    pub fn skill_placement_failure(&self, name: &str) -> Option<&CatalogRefusal> {
        self.skill_placement.get(name)
    }

    /// GitHub references whose folder an installed skill package took, each with
    /// that package. The package stands in for such a reference.
    pub fn replaced_skills(&self) -> impl Iterator<Item = (&str, &str)> {
        self.skill_placement
            .iter()
            .filter_map(|(reference, refusal)| {
                if refusal.code != crate::catalog_github_skill::REPLACED {
                    return None;
                }
                let package = refusal.detail["replaced_by"].as_str()?;
                self.pins()
                    .any(|pin| pin.name == package)
                    .then_some((reference.as_str(), package))
            })
    }

    pub fn skill_title(&self, package: &str) -> Option<&str> {
        self.skill_titles.get(package).map(String::as_str)
    }
    /// The catalog flows active on this computer, `None` until they were read.
    ///
    /// `pins` never holds a flow: Entorhinal shows each module only the package
    /// kinds it consumes, and flows are Automations' (Basal). They come from
    /// `catalog.installed`, a separate read, so this is always the newest list
    /// and not the one from when this snapshot was published.
    pub fn flows(&self) -> Option<Arc<InstalledFlows>> {
        self.flows.as_ref()?.borrow().clone()
    }
    pub fn skill_description(&self, package: &str) -> Option<&str> {
        self.skill_descriptions.get(package).map(String::as_str)
    }
    pub fn pins(&self) -> impl Iterator<Item = &CatalogPin> {
        self.pins
            .iter()
            .filter(|pin| pin.kind != PackageKind::Persona || self.persona(&pin.name).is_some())
    }

    pub(crate) fn cache_pins(&self) -> &[CatalogPin] {
        &self.pins
    }

    pub fn persona(&self, package: &str) -> Option<&InstalledPersona> {
        Some(self.personas.get(self.persona_keys.get(package)?)?.as_ref())
    }

    /// A persona's own title. The shared base is usually installed only as a part of others, so
    /// it isn't among the personas that can be chosen.
    pub fn persona_title(&self, package: &str) -> Option<&str> {
        self.persona(package)
            .or_else(|| self.composition_parent(package))
            .map(InstalledPersona::display_title)
    }

    pub(crate) fn composition_parent(&self, package: &str) -> Option<&InstalledPersona> {
        use crate::persona::catalog::loader::{BASE_HEAD_PERSONA, DEFAULT_HEAD_PERSONA};
        match package {
            BASE_HEAD_PERSONA => self.persona(package).or(self.composition_base.as_deref()),
            DEFAULT_HEAD_PERSONA => self.persona(package),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn test_composition_base(persona: InstalledPersona) -> Self {
        Self {
            composition_base: Some(Arc::new(persona)),
            ..Self::default()
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn from_test_head_manifest(source: &str) -> Self {
        use crate::persona::catalog::loader::DEFAULT_HEAD_PERSONA;
        use crate::persona::manifest::{
            compose_catalog_manifest, parse_catalog_manifest_layer, split_frontmatter, CatalogTier,
        };
        use crate::persona::revision::{
            CatalogRevisionCapabilities, CatalogRevisionPin, PreparedSourceRevision,
            SourceRevisionPayload,
        };
        let role = "cortexkit.persona-swe-head";
        let (frontmatter, prompt) = split_frontmatter(source).unwrap();
        let layer =
            parse_catalog_manifest_layer(&frontmatter, role, None, CatalogTier::Registry, true)
                .unwrap();
        let manifest = compose_catalog_manifest(role, &[layer]).unwrap();
        let sha = crate::catalog_blob::digest(source.as_bytes());
        let pin = CatalogPin {
            name: DEFAULT_HEAD_PERSONA.into(),
            version: format!("{}.0.0", manifest.version),
            incarnation: Some("41".repeat(16)),
            kind: PackageKind::Persona,
            manifest_sha256: sha.clone(),
            archive_sha256: sha.clone(),
            publisher_fingerprint: sha,
            publisher: None,
            root: true,
            github: None,
        };
        let catalog_pin = CatalogRevisionPin::new(
            &pin,
            [],
            None,
            [],
            [],
            CatalogRevisionCapabilities::new(vec![], vec![]),
            None,
        )
        .unwrap();
        let material_key = catalog_pin.material_key();
        let payload =
            SourceRevisionPayload::new_catalog(role, None, &manifest, vec![], catalog_pin).unwrap();
        let revision = PreparedSourceRevision {
            source_revision_hash: payload.source_revision_hash(),
            payload,
            templates: crate::persona::template::catalog_prompt(prompt).unwrap(),
        };
        let persona = InstalledPersona::test_fixture(revision, material_key.clone(), "SWE head");
        Self {
            pins: vec![pin],
            persona_keys: BTreeMap::from([(DEFAULT_HEAD_PERSONA.into(), material_key.clone())]),
            personas: BTreeMap::from([(material_key, Arc::new(persona))]),
            ..Self::default()
        }
    }

    pub fn persona_pin(&self, package: &str) -> Option<&CatalogPin> {
        self.pins()
            .find(|pin| pin.kind == PackageKind::Persona && pin.root && pin.name == package)
    }

    pub fn last_persona_version(&self, package: &str) -> Option<&str> {
        self.last_persona_versions.get(package).map(String::as_str)
    }

    pub fn status(&self, pin: &CatalogPin) -> Option<&PinnedStatus> {
        self.statuses.get(&pin.archive_sha256)
    }

    /// Whether the published generation carries a pin for `package` that a
    /// revoked or tombstoned status has unserved. Such a pin is no longer in
    /// `pins()`, so this is how a reader tells a blocked package from one that
    /// is simply not installed.
    pub fn blocked_package(&self, package: &str) -> bool {
        self.source
            .iter()
            .flat_map(|generation| &generation.closure)
            .chain(&self.pins)
            .any(|pin| {
                pin.name == package
                    && self
                        .status(pin)
                        .is_some_and(|status| status.state.blocked())
            })
    }

    pub fn generation_id(&self) -> Option<&str> {
        self.generation_id.as_deref()
    }

    pub(crate) fn is_degraded(&self) -> bool {
        self.source
            .as_ref()
            .is_some_and(|generation| generation.state == GenerationState::Degraded)
    }

    pub fn role(&self, contract: &str) -> Option<&CatalogPin> {
        let entry = self.by_contract.get(contract)?;
        entry
            .invalid_rule
            .is_none()
            .then(|| &self.pins[entry.index])
    }

    /// An installed pin that cannot launch, with the code of the rule it failed.
    pub fn invalid_role(&self, contract: &str) -> Option<(&CatalogPin, &str)> {
        let entry = self.by_contract.get(contract)?;
        Some((&self.pins[entry.index], entry.invalid_rule.as_deref()?))
    }
}

#[derive(Debug, Clone)]
struct RoleEntry {
    index: usize,
    invalid_rule: Option<String>,
}

struct CheckedRoles {
    by_contract: BTreeMap<String, RoleEntry>,
    card_lines: Vec<crate::catalog_consumer::card_section::ReviewLine>,
}

async fn verify_roles(
    pins: &[CatalogPin],
    present: &BTreeSet<&str>,
    reads: &PackageReads<'_>,
    already_active: bool,
) -> Result<CheckedRoles, CatalogRefusal> {
    let mut by_contract = BTreeMap::new();
    let mut card_lines = Vec::new();
    let mixed = pins.iter().any(|pin| pin.kind == PackageKind::Persona);
    for (index, pin) in pins.iter().enumerate() {
        if pin.kind != PackageKind::Role || (mixed && !pin.root) {
            continue;
        }
        let identify = |mut error: CatalogRefusal| {
            if !error.detail.is_object() {
                error.detail = json!({});
            }
            error.detail["name"] = json!(pin.name);
            error.detail["version"] = json!(pin.version);
            error
        };
        let checked = reads.role(pin).await.map_err(identify)?;
        let (role, _) = &*checked;
        let (contract, invalid_rule) = match (role.contract(), role.check(None)) {
            (_, Ok(contract)) => (contract, None),
            (
                Some(contract),
                Err(refusal @ (RoleRefusal::CapabilityRefused | RoleRefusal::TemplateInvalid(_))),
            ) if already_active => {
                let detail = refusal.detail();
                let rule = detail["check"].as_str().unwrap_or_else(|| refusal.code());
                (contract, Some(rule.to_owned()))
            }
            (_, Err(refusal)) => {
                return Err(identify(CatalogRefusal {
                    code: refusal.code().into(),
                    message: refusal.message().into(),
                    detail: refusal.detail(),
                }));
            }
        };
        if present.contains(pin.name.as_str()) {
            continue;
        }
        if by_contract
            .insert(
                contract.id.into(),
                RoleEntry {
                    index,
                    invalid_rule,
                },
            )
            .is_some()
        {
            return Err(identify(CatalogRefusal {
                code: "role_default_ambiguous".into(),
                message: RoleRefusal::AMBIGUOUS_MESSAGE.into(),
                detail: json!({"field": "body.implements", "contract": contract.id}),
            }));
        }
        use crate::catalog_consumer::card_section::{PackageLine, ReviewLine};
        card_lines.push(ReviewLine::package(pin, &role.summary, PackageLine::Role));
    }
    Ok(CheckedRoles {
        by_contract,
        card_lines,
    })
}

pub(crate) async fn check_roles(
    pins: &[CatalogPin],
    present: &BTreeSet<&str>,
    reads: &PackageReads<'_>,
) -> Result<Vec<crate::catalog_consumer::card_section::ReviewLine>, CatalogRefusal> {
    Ok(verify_roles(pins, present, reads, false).await?.card_lines)
}

#[derive(Default)]
struct Progress {
    acknowledged: Option<String>,
    pending_ack: Option<InstallGeneration>,
    rejected: HashSet<String>,
    logged_generations: HashSet<String>,
    read_failed: bool,
    applied: Option<Arc<InstallTarget>>,
    blocks: BTreeMap<String, BlockedCatalogPin>,
    reconcile_pending: bool,
    served_flows_pending: bool,
    retired: BTreeMap<String, Arc<InstalledPersona>>,
}

impl Progress {
    fn log_failure(&mut self, generation: &str, error: &CatalogRefusal) {
        if self.logged_generations.insert(generation.to_owned()) {
            tracing::warn!(
                generation, code = %error.code, detail = %error.detail,
                "computer-wide catalog generation not activated"
            );
        }
    }
}

/// A successful read can publish an empty snapshot. Failed refreshes never
/// replace a published snapshot, even after the install target goes offline.
#[derive(Debug, Clone, Default)]
pub enum InstallRoleReadState {
    #[default]
    Unattempted,
    Failed(CatalogRefusal),
    Ready(Arc<InstalledRoles>),
}

pub(crate) struct InstallRoleConsumer {
    state: watch::Sender<InstallRoleReadState>,
    progress: Mutex<Progress>,
    store: OnceLock<Arc<AlfonsoCoreStore>>,
    reread: Notify,
    ack_due: Notify,
    selections_changed: watch::Sender<u64>,
    pub(crate) flows: watch::Sender<Option<Arc<InstalledFlows>>>,
    read_requested: std::sync::atomic::AtomicU64,
    read_applied: watch::Sender<Option<(u64, Arc<InstallTarget>)>>,
}

impl Default for InstallRoleConsumer {
    fn default() -> Self {
        Self {
            state: watch::channel(InstallRoleReadState::default()).0,
            progress: Mutex::default(),
            store: OnceLock::new(),
            reread: Notify::new(),
            ack_due: Notify::new(),
            selections_changed: watch::channel(0).0,
            flows: watch::channel(None).0,
            read_requested: std::sync::atomic::AtomicU64::new(0),
            read_applied: watch::channel(None).0,
        }
    }
}

impl InstallRoleConsumer {
    pub(crate) fn publications(&self) -> watch::Receiver<InstallRoleReadState> {
        self.state.subscribe()
    }

    pub(crate) fn selection_changes(&self) -> watch::Receiver<u64> {
        self.selections_changed.subscribe()
    }

    pub(crate) fn applied_install(&self) -> Option<Arc<InstallTarget>> {
        self.read_applied
            .borrow()
            .as_ref()
            .map(|(_, target)| Arc::clone(target))
    }
    pub(crate) fn request_reread(&self) {
        self.reread.notify_one();
    }

    /// Read the install target again and wait until that read was applied. A
    /// request that comes in while an earlier read is being installed waits for
    /// that installation, too.
    pub(crate) async fn fresh_applied_read(
        &self,
        wait: Duration,
    ) -> Result<Arc<InstallTarget>, CatalogRefusal> {
        use std::sync::atomic::Ordering;

        let mut applied = self.read_applied.subscribe();
        let ticket = self.read_requested.fetch_add(1, Ordering::SeqCst) + 1;
        self.request_reread();
        let result = tokio::time::timeout(
            wait,
            applied.wait_for(|state| {
                state
                    .as_ref()
                    .is_some_and(|(sequence, _)| *sequence >= ticket)
            }),
        )
        .await;
        let Ok(Ok(read)) = result else {
            return Err(CatalogRefusal::named("catalog_read_pending", json!({})));
        };
        Ok(Arc::clone(
            &read.as_ref().expect("applied read matched the request").1,
        ))
    }
    pub(crate) fn attach_store(&self, store: Arc<AlfonsoCoreStore>) {
        let _ = self.store.set(store);
    }

    pub(crate) fn store(&self) -> Option<&AlfonsoCoreStore> {
        self.store.get().map(Arc::as_ref)
    }
    pub(crate) fn read_state(&self) -> InstallRoleReadState {
        self.state.borrow().clone()
    }

    pub(crate) fn ready_snapshot(&self) -> Option<Arc<InstalledRoles>> {
        match self.read_state() {
            InstallRoleReadState::Ready(snapshot) => Some(snapshot),
            _ => None,
        }
    }

    pub(crate) fn active(&self) -> Arc<InstalledRoles> {
        self.ready_snapshot().unwrap_or_default()
    }

    pub(crate) async fn wait_ready(&self) {
        let mut state = self.state.subscribe();
        let _ = state
            .wait_for(|state| matches!(state, InstallRoleReadState::Ready(_)))
            .await;
    }

    fn record_failure(&self, error: CatalogRefusal) {
        self.state.send_if_modified(|state| {
            if matches!(state, InstallRoleReadState::Ready(_)) {
                return false;
            }
            *state = InstallRoleReadState::Failed(error);
            true
        });
    }

    fn publish_snapshot(&self, mut snapshot: InstalledRoles, progress: &mut Progress) {
        snapshot.flows = Some(self.flows.subscribe());
        if let Some(previous) = self.ready_snapshot() {
            snapshot
                .last_persona_versions
                .clone_from(&previous.last_persona_versions);
            for (key, material) in &previous.personas {
                if !snapshot.personas.contains_key(key) {
                    progress.retired.insert(key.clone(), Arc::clone(material));
                }
            }
        }
        progress
            .retired
            .retain(|key, _| !snapshot.personas.contains_key(key));
        snapshot.last_persona_versions.extend(
            snapshot
                .pins
                .iter()
                .filter(|pin| {
                    pin.kind == PackageKind::Persona
                        && pin.root
                        && snapshot.persona_keys.contains_key(&pin.name)
                })
                .map(|pin| (pin.name.clone(), pin.version.clone())),
        );
        let publish = || {
            self.state
                .send_replace(InstallRoleReadState::Ready(Arc::new(snapshot)));
        };
        if let Some(store) = self.store.get() {
            store.publish_catalog_projection(publish);
        } else {
            publish();
        }
    }

    pub(crate) async fn follow(&self, cache: &BlobCache, wire: &dyn CatalogWire, wake: &Refresh) {
        let mut backoff = READ_RETRY_INITIAL;
        loop {
            if self.refresh(cache, wire).await.is_ok() {
                let hire_owes_read = self.store.get().is_some_and(|store| {
                    store
                        .catalog_hire_read_obligations()
                        .is_ok_and(|due| !due.is_empty())
                });
                if hire_owes_read {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(READ_RETRY_MAX);
                    continue;
                }
                backoff = READ_RETRY_INITIAL;
                loop {
                    let pending = self.progress.lock().await.pending_ack.is_some();
                    tokio::select! {
                        biased;
                        _ = self.reread.notified() => break,
                        _ = wake.wait() => break,
                        _ = self.ack_due.notified(), if !pending => continue,
                        _ = tokio::time::sleep(backoff), if pending => {
                            let mut progress = self.progress.lock().await;
                            self.try_ack(&mut progress, &PackageReads::new(cache, wire))
                                .await;
                            backoff = (backoff * 2).min(READ_RETRY_MAX);
                        }
                    }
                }
            } else {
                // Retry a failed read without waiting for another marker change.
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(READ_RETRY_MAX);
            }
        }
    }

    pub(crate) async fn refresh(
        &self,
        cache: &BlobCache,
        wire: &dyn CatalogWire,
    ) -> Result<Arc<InstallTarget>, CatalogRefusal> {
        let mut progress = self.progress.lock().await;
        let ticket = self
            .read_requested
            .load(std::sync::atomic::Ordering::SeqCst);
        let owed = self
            .store
            .get()
            .map(|store| store.catalog_hire_read_obligations())
            .transpose()
            .map_err(crate::catalog_consumer::store_error)?
            .unwrap_or_default();
        let read = wire.call(INSTALL_GENERATION_OP, json!({})).await;
        let target = match read.and_then(|bytes| decode_result::<InstallTarget>(&bytes)) {
            Ok(target) => Arc::new(target),
            Err(error) => {
                if !progress.read_failed {
                    tracing::warn!(code = %error.code, "could not read the computer-wide install target from Entorhinal; the current projection stays published");
                }
                progress.read_failed = true;
                self.record_failure(error.clone());
                return Err(error);
            }
        };
        if let Some(current) = &progress.applied {
            if target.generation < current.generation {
                return Err(CatalogRefusal::named(
                    "catalog_generation_stale",
                    json!({"received": target.generation, "applied": current.generation}),
                ));
            }
        }
        let previous_blocks = progress.blocks.clone();
        let observed = self.observe_blocks(&target, &mut progress);
        progress.reconcile_pending |= progress
            .applied
            .as_ref()
            .is_none_or(|current| !target.same_projection(current))
            || progress.blocks != previous_blocks;
        let store = self.store();
        let reconcile = progress.reconcile_pending
            || !owed.is_empty()
            || observed.as_ref().map_or(true, |new| !new.is_empty())
            || store
                .map(AlfonsoCoreStore::catalog_use_read_due)
                .transpose()
                .map_err(crate::catalog_consumer::store_error)?
                .unwrap_or(false);
        let restricted = if reconcile {
            let applying = store.map(AlfonsoCoreStore::applying_catalog_read);
            let (restricted, published) = self.restrict_published(&target, &mut progress);
            let mut changed = published;
            let result = async {
                let observed = observed?;
                if let Some(store) = store {
                    store
                        .catalog_observe_blocked(&observed)
                        .map_err(crate::catalog_consumer::store_error)?;
                    let selections =
                        reconcile_selections(&target, &progress.blocks, cache, wire).await;
                    store
                        .reconcile_catalog_selections(selections, crate::clock::now_ms())
                        .map_err(crate::catalog_consumer::store_error)?;
                    if progress.reconcile_pending && !published {
                        // The store's lock and selection are part of the projection,
                        // even when the served packages did not change.
                        store.publish_catalog_projection(|| {});
                        changed = true;
                    }
                    store
                        .settle_catalog_hire_reads(&owed)
                        .map_err(crate::catalog_consumer::store_error)?;
                }
                Ok::<_, CatalogRefusal>(())
            }
            .await;
            drop(applying);
            if changed || result.is_ok() {
                self.selections_changed.send_modify(|value| *value += 1);
            }
            result?;
            progress.reconcile_pending = false;
            restricted
        } else {
            self.ready_snapshot().is_some_and(|s| s.needs_restaging)
        };
        progress.read_failed = false;
        // The journal number can stay unchanged when preparation or pin status changes.
        progress.applied = Some(Arc::clone(&target));
        self.read_applied
            .send_replace(Some((ticket, Arc::clone(&target))));
        progress.served_flows_pending |= reconcile;
        let reads = PackageReads::new(cache, wire);
        self.apply(&target, restricted, &mut progress, &reads).await;
        self.reclaim_retired(&mut progress, cache);
        Ok(target)
    }

    fn observe_blocks(
        &self,
        target: &InstallTarget,
        progress: &mut Progress,
    ) -> Result<Vec<BlockedCatalogPin>, CatalogRefusal> {
        let generations = target.active.iter().chain(&target.ready);
        let mut observed: Vec<_> = generations
            .clone()
            .flat_map(|generation| {
                generation.closure.iter().filter_map(|pin| {
                    if pin.github.is_some() {
                        return None;
                    }
                    let status = generation
                        .status(pin)
                        .filter(|status| status.state.blocked())?;
                    Some(BlockedCatalogPin {
                        archive_sha256: pin.archive_sha256.clone(),
                        name: pin.name.clone(),
                        version: pin.version.clone(),
                        state: if status.state == PinState::Tombstoned {
                            "tombstoned"
                        } else {
                            "revoked"
                        }
                        .into(),
                        reason: status.reason,
                    })
                })
            })
            .collect();
        for pin in &observed {
            let entry = progress
                .blocks
                .entry(pin.archive_sha256.clone())
                .or_insert_with(|| pin.clone());
            if entry.state == "revoked" && pin.state == "tombstoned" {
                *entry = pin.clone();
            }
        }
        if let Some(store) = self.store.get() {
            let current = self.ready_snapshot();
            let digests = generations
                .flat_map(|generation| &generation.closure)
                .chain(current.iter().flat_map(|snapshot| &snapshot.pins))
                .filter(|pin| pin.github.is_none())
                .map(|pin| pin.archive_sha256.as_str());
            let mut persisted = store
                .catalog_blocked_pins(digests)
                .map_err(crate::catalog_consumer::store_error)?;
            observed.retain(|pin| {
                if persisted
                    .get(&pin.archive_sha256)
                    .is_none_or(|saved| saved.state == "revoked" && pin.state == "tombstoned")
                {
                    persisted.insert(pin.archive_sha256.clone(), pin.clone());
                    true
                } else {
                    false
                }
            });
            progress.blocks.extend(persisted);
        } else {
            observed.clear();
        }
        Ok(observed)
    }

    // Hide newly unserved material before fetching any replacement bytes. Restaging can
    // make a persona available again without its newly blocked pinned skills.
    fn restrict_published(&self, target: &InstallTarget, progress: &mut Progress) -> (bool, bool) {
        let Some(current) = self.ready_snapshot() else {
            return (false, false);
        };
        let mut next = InstalledRoles {
            generation_id: current.generation_id.clone(),
            source: current.source.clone(),
            statuses: statuses(target, &progress.blocks),
            needs_restaging: current.needs_restaging,
            skill_placement: current.skill_placement.clone(),
            ..InstalledRoles::default()
        };
        let mut indices = BTreeMap::new();
        for (index, pin) in current.pins.iter().enumerate() {
            if target.locked_pin(pin) && !progress.blocks.contains_key(&pin.archive_sha256) {
                indices.insert(index, next.pins.len());
                next.pins.push(pin.clone());
                if let Some(description) = current.skill_description(&pin.name) {
                    next.skill_descriptions
                        .insert(pin.name.clone(), description.to_owned());
                }
                if let Some(title) = current.skill_title(&pin.name) {
                    next.skill_titles.insert(pin.name.clone(), title.to_owned());
                }
            }
        }
        for (contract, entry) in &current.by_contract {
            if let Some(&index) = indices.get(&entry.index) {
                next.by_contract.insert(
                    contract.clone(),
                    RoleEntry {
                        index,
                        invalid_rule: entry.invalid_rule.clone(),
                    },
                );
            }
        }
        for pin in next
            .pins
            .iter()
            .filter(|pin| pin.kind == PackageKind::Persona && target.root_persona(pin))
        {
            next.eligible_roots.insert(pin.name.clone());
            if let Some(material) = current.persona(&pin.name) {
                let revision = material.pin();
                if revision
                    .chain
                    .iter()
                    .chain(&revision.skills)
                    .all(|dependency| {
                        next.pins.iter().any(|pin| {
                            pin.name == dependency.name
                                && if pin.github.is_some() {
                                    crate::persona::revision::CatalogPackageDigest::from(pin)
                                        == *dependency
                                } else {
                                    pin.archive_sha256 == dependency.archive_sha256
                                }
                        })
                    })
                {
                    next.persona_keys
                        .insert(pin.name.clone(), material.material_key.clone());
                    next.personas.insert(
                        material.material_key.clone(),
                        Arc::clone(&current.personas[&material.material_key]),
                    );
                }
            }
        }
        if let Some(base) = &current.composition_base {
            let revision = base.pin();
            let dependencies_available = std::iter::once(&revision.head)
                .chain(&revision.chain)
                .chain(&revision.skills)
                .all(|dependency| {
                    next.pins.iter().any(|pin| {
                        crate::persona::revision::CatalogPackageDigest::from(pin) == *dependency
                    })
                });
            if dependencies_available {
                next.composition_base = Some(Arc::clone(base));
            }
        }
        let changed = next.pins != current.pins
            || next.persona_keys != current.persona_keys
            || next.eligible_roots != current.eligible_roots;
        next.needs_restaging |= changed;
        let needs_restaging = next.needs_restaging;
        let published = changed || next.statuses != current.statuses;
        if published {
            self.publish_snapshot(next, progress);
        }
        (needs_restaging, published)
    }

    async fn apply(
        &self,
        generations: &InstallTarget,
        restricted: bool,
        progress: &mut Progress,
        reads: &PackageReads<'_>,
    ) {
        // Entorhinal orders ready entries by creation time and generation id.
        let ready = generations.ready.last();
        let staged = ready.is_some_and(|generation| {
            self.ready_snapshot().is_some_and(|snapshot| {
                snapshot.generation_id.as_ref() == Some(&generation.generation_id)
            })
        });
        let blocked = ready.is_some_and(|ready| {
            progress.rejected.contains(&ready.generation_id)
                || ready
                    .closure
                    .iter()
                    .any(|pin| progress.blocks.contains_key(&pin.archive_sha256))
        });
        progress.pending_ack = None;
        let published_candidate_blocked = self.ready_snapshot().is_some_and(|snapshot| {
            snapshot.source.as_ref().is_some_and(|source| {
                source.state == GenerationState::Ready
                    && source
                        .closure
                        .iter()
                        .any(|pin| progress.blocks.contains_key(&pin.archive_sha256))
            })
        });
        if published_candidate_blocked || (staged && blocked) {
            self.fallback(generations, progress, reads).await;
        } else if ready.is_none()
            || self.ready_snapshot().is_none_or(|snapshot| {
                snapshot
                    .source
                    .as_ref()
                    .is_none_or(|source| source.active() && generations.active.is_some())
            })
        {
            if let Some(active) = &generations.active {
                if let Err(error) = self
                    .publish(active, generations, progress, reads, false)
                    .await
                {
                    progress.log_failure(&active.generation_id, &error);
                    self.record_failure(error);
                }
            } else if ready.is_none() || blocked {
                self.publish_empty(generations, progress, reads).await;
            }
        } else if restricted && !staged {
            if let Some(previous) = self
                .ready_snapshot()
                .and_then(|snapshot| snapshot.source.clone())
            {
                // A candidate can be waiting while the previous projection loses a pin.
                if let Err(error) = self
                    .publish(&previous, generations, progress, reads, false)
                    .await
                {
                    progress.log_failure(&previous.generation_id, &error);
                }
            }
        }

        let Some(ready) = ready else {
            progress.acknowledged = None;
            return;
        };
        if blocked {
            return;
        }
        // Publishing the whole projection is the local activation. A failed
        // check never changes it, and acknowledgements never precede it.
        if let Err(error) = self
            .publish(ready, generations, progress, reads, true)
            .await
        {
            progress.log_failure(&ready.generation_id, &error);
            self.record_failure(error);
            return;
        }
        if progress.acknowledged.as_ref() == Some(&ready.generation_id) {
            return;
        }
        progress.pending_ack = Some(ready.clone());
        self.try_ack(progress, reads).await;
    }

    async fn try_ack(&self, progress: &mut Progress, reads: &PackageReads<'_>) {
        let Some(ready) = progress.pending_ack.take() else {
            return;
        };
        let target = Arc::clone(
            progress
                .applied
                .as_ref()
                .expect("an ack follows an applied read"),
        );
        let ack = acknowledge(reads.wire, &ready).await;
        match ack {
            Ok(()) => progress.acknowledged = Some(ready.generation_id),
            Err(error) if error.code == "activation_blocked" => {
                progress.rejected.insert(ready.generation_id.clone());
                progress.log_failure(&ready.generation_id, &error);
                self.fallback(&target, progress, reads).await;
                self.reread.notify_one();
            }
            // A plugin-only change normally has no acknowledgement row for
            // Prefrontal. Still ask: removing the last role can need an ack
            // even if it was only present in a superseded ready generation.
            Err(error)
                if error.code == "caller_forbidden"
                    && ready.closure.is_empty()
                    && target.active.as_ref().is_none_or(|g| g.closure.is_empty()) =>
            {
                progress.acknowledged = Some(ready.generation_id);
            }
            Err(error) => {
                progress.log_failure(&ready.generation_id, &error);
                progress.pending_ack = Some(ready);
                self.ack_due.notify_one();
            }
        }
    }

    async fn fallback(
        &self,
        target: &InstallTarget,
        progress: &mut Progress,
        reads: &PackageReads<'_>,
    ) {
        self.publish_empty(target, progress, reads).await;
        if let Some(active) = &target.active {
            if let Err(error) = self.publish(active, target, progress, reads, false).await {
                progress.log_failure(&active.generation_id, &error);
            }
        }
    }

    async fn publish_empty(
        &self,
        target: &InstallTarget,
        progress: &mut Progress,
        reads: &PackageReads<'_>,
    ) {
        let statuses = statuses(target, &progress.blocks);
        let skill_placement = place_skills(reads, target, &progress.blocks, &[]).await;
        if self.ready_snapshot().is_some_and(|current| {
            current.generation_id.is_none()
                && current.statuses == statuses
                && current.skill_placement == skill_placement
        }) {
            return;
        }
        self.publish_snapshot(
            InstalledRoles {
                statuses,
                skill_placement,
                ..InstalledRoles::default()
            },
            progress,
        );
        self.selections_changed.send_modify(|value| *value += 1);
    }

    pub(crate) async fn reclaim(&self, cache: &BlobCache) {
        self.reclaim_retired(&mut *self.progress.lock().await, cache);
    }

    fn reclaim_retired(&self, progress: &mut Progress, cache: &BlobCache) {
        if progress.retired.is_empty() {
            return;
        }
        let Some(store) = self.store.get() else {
            return;
        };
        let _commit = crate::catalog_package_persona::activation::commit_lock();
        if let Err(error) = self.reclaim_unreferenced(progress, cache, store) {
            tracing::warn!(code = %error.code, "could not reclaim retired catalog persona material");
        }
    }

    fn reclaim_unreferenced(
        &self,
        progress: &mut Progress,
        cache: &BlobCache,
        store: &AlfonsoCoreStore,
    ) -> Result<(), CatalogRefusal> {
        let mut references = store
            .applied_catalog_persona_pins()
            .map_err(crate::catalog_consumer::store_error)?;
        references.extend(
            store
                .quick_session_catalog_pins()
                .map_err(crate::catalog_consumer::store_error)?,
        );
        let applied = references
            .iter()
            .map(|pin| serde_json::from_str::<crate::persona::revision::CatalogRevisionPin>(pin))
            .collect::<Result<Vec<_>, _>>()
            .map_err(crate::catalog_consumer::store_error)?;
        let keys: BTreeSet<_> = applied.iter().map(|pin| pin.material_key()).collect();
        let snapshot = self.active();
        let mut protected: BTreeSet<_> = snapshot
            .pins
            .iter()
            .flat_map(|pin| [&pin.manifest_sha256, &pin.archive_sha256])
            .collect();
        protected.extend(
            applied
                .iter()
                .flat_map(|pin| {
                    std::iter::once(&pin.head)
                        .chain(&pin.chain)
                        .chain(&pin.skills)
                        .chain(&pin.flows)
                })
                .flat_map(|pin| [&pin.manifest_sha256, &pin.archive_sha256]),
        );
        for (key, material) in &progress.retired {
            if !keys.contains(key) {
                for digest in &material.persona_blobs {
                    if !protected.contains(digest) {
                        cache.remove(digest)?;
                    }
                }
            }
        }
        progress.retired.retain(|key, _| keys.contains(key));
        Ok(())
    }

    async fn publish(
        &self,
        generation: &InstallGeneration,
        target: &InstallTarget,
        progress: &mut Progress,
        reads: &PackageReads<'_>,
        pending: bool,
    ) -> Result<(), CatalogRefusal> {
        let expected_state = if pending {
            generation.state == GenerationState::Ready
        } else {
            generation.active()
                || self.ready_snapshot().is_some_and(|snapshot| {
                    snapshot.generation_id.as_ref() == Some(&generation.generation_id)
                })
        };
        if !expected_state {
            return Err(CatalogRefusal::named(
                "catalog_generation_mismatch",
                Value::Null,
            ));
        }
        let mut pins = Vec::new();
        let mut unavailable = BTreeSet::new();
        for pin in &generation.closure {
            if progress.blocks.contains_key(&pin.archive_sha256) {
                if pending {
                    return Err(CatalogRefusal::named(
                        "catalog_pin_blocked",
                        json!({"name": pin.name, "version": pin.version}),
                    ));
                }
                unavailable.insert(pin.name.as_str());
            } else if !target.locked_pin(pin) {
                unavailable.insert(pin.name.as_str());
            } else {
                pins.push(pin.clone());
            }
        }
        let mut skill_placement = None;
        if let Some(current) = self.ready_snapshot().filter(|current| {
            current.generation_id.as_ref() == Some(&generation.generation_id)
                && current.pins == pins
                && current
                    .source
                    .as_ref()
                    .is_some_and(|source| source.state == generation.state)
                && !current.needs_restaging
                && (!pending
                    || current
                        .by_contract
                        .values()
                        .all(|entry| entry.invalid_rule.is_none()))
        }) {
            // Placement can fail or recover without any change to the pins. Keep
            // the published dependency state in step with the placement result.
            if pins.iter().any(|pin| pin.kind == PackageKind::Skill)
                || !current.skill_placement.is_empty()
            {
                let placement = place_skills(reads, target, &progress.blocks, &pins).await;
                if placement != current.skill_placement {
                    skill_placement = Some(placement);
                }
            }
            if skill_placement.is_none() {
                if progress.served_flows_pending {
                    self.reconcile_served_flows(&current, progress)?;
                }
                return Ok(());
            }
        }
        let mut skill_ids = BTreeSet::new();
        let mut skill_descriptions = BTreeMap::new();
        let mut skill_titles = BTreeMap::new();
        for pin in &pins {
            if pin.github.is_some() {
                continue;
            }
            match pin.kind {
                PackageKind::Skill => {
                    let skill = reads.skill(pin).await?;
                    skill_descriptions.insert(pin.name.clone(), skill.summary.clone());
                    if let Some(title) = &skill.title {
                        skill_titles.insert(pin.name.clone(), title.clone());
                    }
                    if !skill_ids.insert(skill.id.clone()) {
                        return Err(CatalogRefusal::named("id_bound", json!({"name": pin.name})));
                    }
                }
                // Basal validates and stages flows. Persona material keeps only
                // the flow references declared by its persona layers. The
                // install set is shared, so memory profiles, abilities and
                // kinds this build doesn't know belong to other consumers.
                PackageKind::Role
                | PackageKind::Persona
                | PackageKind::Flow
                | PackageKind::MemoryProfile
                | PackageKind::Ability
                | PackageKind::Unknown => {}
            }
        }
        use crate::persona::catalog::loader::BASE_HEAD_PERSONA;
        let staged = install::stage(&generation.closure, &unavailable, reads, !pending, |pin| {
            pin.root || pin.name == BASE_HEAD_PERSONA
        })
        .await?;
        let mut persona_keys = BTreeMap::new();
        let mut personas = BTreeMap::new();
        let mut composition_base = None;
        let eligible_roots: BTreeSet<_> = pins
            .iter()
            .filter(|pin| pin.kind == PackageKind::Persona && target.root_persona(pin))
            .map(|pin| pin.name.clone())
            .collect();
        for persona in staged.roots {
            if eligible_roots.contains(&persona.pin().head.name) {
                persona_keys.insert(
                    persona.pin().head.name.clone(),
                    persona.material_key.clone(),
                );
                personas.insert(persona.material_key.clone(), Arc::new(persona));
            } else if persona.pin().head.name == BASE_HEAD_PERSONA {
                composition_base = Some(Arc::new(persona));
            }
        }
        let checked = verify_roles(&pins, &BTreeSet::new(), reads, !pending).await?;
        let skill_placement = match skill_placement {
            Some(placement) => placement,
            None => place_skills(reads, target, &progress.blocks, &pins).await,
        };
        let snapshot = InstalledRoles {
            generation_id: Some(generation.generation_id.clone()),
            source: Some(generation.clone()),
            pins,
            by_contract: checked.by_contract,
            persona_keys,
            personas,
            composition_base,
            statuses: statuses(target, &progress.blocks),
            needs_restaging: false,
            eligible_roots,
            skill_descriptions,
            skill_titles,
            skill_placement,
            last_persona_versions: BTreeMap::new(),
            flows: None,
        };
        // A flow sender must see the new desired state together with its
        // matching persona list, not dispatch from the outgoing projection.
        let applying = self.store.get().map(|store| store.applying_catalog_read());
        self.reconcile_served_flows(&snapshot, progress)?;
        self.publish_snapshot(snapshot, progress);
        drop(applying);
        self.selections_changed.send_modify(|value| *value += 1);
        Ok(())
    }

    fn reconcile_served_flows(
        &self,
        snapshot: &InstalledPackages,
        progress: &mut Progress,
    ) -> Result<(), CatalogRefusal> {
        progress.served_flows_pending = true;
        if let Some(store) = self.store.get() {
            let personas = snapshot.persona_keys.keys().filter_map(|name| {
                let material = snapshot.persona(name)?;
                Some((name.as_str(), material.listed_flows()))
            });
            store
                .reconcile_served_catalog_flows(personas, crate::clock::now_ms())
                .map_err(crate::catalog_consumer::store_error)?;
        }
        progress.served_flows_pending = false;
        Ok(())
    }
}

/// Bring the shared skills folder in line with `pins`, for GitHub skills and
/// skill packages alike.
async fn place_skills(
    reads: &PackageReads<'_>,
    target: &InstallTarget,
    blocks: &BTreeMap<String, BlockedCatalogPin>,
    pins: &[CatalogPin],
) -> BTreeMap<String, CatalogRefusal> {
    use crate::catalog_github_skill::{notice, Wanted};

    let PackageReads { cache, wire, .. } = *reads;
    let sources = cache.github_skills();
    let wanted: Vec<_> = pins
        .iter()
        .filter_map(|pin| Wanted::from_pin(pin, cache))
        .collect();
    // An install set without skills has no files to change. Don't make its
    // installation or acknowledgement wait on a blocking worker.
    if wanted.is_empty() && !sources.has_placement_records() {
        return BTreeMap::new();
    }
    for pin in pins
        .iter()
        .filter(|pin| pin.kind == PackageKind::Skill && pin.github.is_none())
    {
        // Placement reads the archive on a worker without a connection. If it
        // can't be fetched, placement reports that for this package.
        let _ = cache.ensure(wire, &pin.archive_sha256).await;
    }
    // A blocked package loses its folder even while the install set holds it.
    let blocked: BTreeSet<_> = target
        .active
        .iter()
        .chain(&target.ready)
        .flat_map(|generation| &generation.closure)
        .filter(|pin| pin.github.is_none() && blocks.contains_key(&pin.archive_sha256))
        .map(|pin| pin.name.as_str())
        .collect();
    let locked = target
        .locked
        .iter()
        .map(|pin| pin.name.as_str())
        .filter(|name| !blocked.contains(name))
        .map(str::to_owned)
        .collect();
    let failed: Vec<_> = wanted
        .iter()
        .map(|entry| (entry.name().to_owned(), entry.placement_conflict()))
        .collect();
    tokio::task::spawn_blocking(move || sources.reconcile_locked(&wanted, &locked))
        .await
        .unwrap_or_else(|_| {
            failed
                .into_iter()
                .inspect(|(_, error)| notice(error))
                .collect()
        })
}

async fn reconcile_selections(
    target: &InstallTarget,
    blocks: &BTreeMap<String, BlockedCatalogPin>,
    cache: &BlobCache,
    wire: &dyn CatalogWire,
) -> Selections {
    let mut selections = Selections {
        generation: target.generation,
        locked: target
            .locked
            .iter()
            .map(|locked| (locked.name.clone(), locked.incarnation.clone()))
            .collect(),
        ..Selections::default()
    };
    let Some(selected) = target.selected() else {
        return selections;
    };
    let pins: BTreeMap<_, _> = selected
        .closure
        .iter()
        .filter(|pin| target.locked_pin(pin))
        .map(|pin| (pin.name.as_str(), pin))
        .collect();
    let blocked = |pin: &CatalogPin| blocks.contains_key(&pin.archive_sha256);
    let chain_blocked = pins
        .values()
        .any(|pin| matches!(pin.kind, PackageKind::Persona | PackageKind::Role) && blocked(pin));
    for head in pins
        .values()
        .copied()
        .filter(|pin| pin.kind == PackageKind::Persona)
    {
        selections
            .persona_versions
            .insert(head.name.clone(), head.version.clone());
        if !head.root {
            selections.dependency_personas.insert(head.name.clone());
        }
        if blocked(head) {
            selections.detach_personas.insert(head.name.clone());
        } else if chain_blocked {
            let mut next = head;
            let mut visited = BTreeSet::new();
            while next.kind == PackageKind::Persona && visited.insert(next.name.as_str()) {
                // Follow the selected manifest's `extends` links; unrelated blocked
                // packages in the same closure do not affect this prompt.
                // Never fetch an archive just to decide whether to detach it.
                let Ok(Some(base)) =
                    crate::catalog_package_persona::install_extends(next, cache, wire).await
                else {
                    break;
                };
                let Some(base) = pins.get(base.as_str()).copied() else {
                    break;
                };
                if blocked(base) {
                    selections.detach_personas.insert(head.name.clone());
                    break;
                }
                next = base;
            }
        }
    }
    selections
}

fn statuses(
    target: &InstallTarget,
    blocks: &BTreeMap<String, BlockedCatalogPin>,
) -> BTreeMap<String, PinnedStatus> {
    let mut statuses: BTreeMap<_, _> = target
        .active
        .iter()
        .chain(&target.ready)
        .flat_map(|generation| {
            generation.closure.iter().filter_map(|pin| {
                generation
                    .status(pin)
                    .map(|status| (pin.archive_sha256.clone(), status))
            })
        })
        .collect();
    statuses.extend(blocks.iter().map(|(digest, block)| {
        (
            digest.clone(),
            PinnedStatus {
                name: block.name.clone(),
                version: block.version.clone(),
                reason: block.reason.clone(),
                state: if block.state == "tombstoned" {
                    PinState::Tombstoned
                } else {
                    PinState::Revoked
                },
                stale_since_ms: None,
            },
        )
    }));
    statuses
}

async fn acknowledge(
    wire: &dyn CatalogWire,
    ready: &InstallGeneration,
) -> Result<(), CatalogRefusal> {
    let reply = wire
        .call(
            ACK_ACTIVATION_OP,
            json!({"target": "install", "generation": ready.generation_id}),
        )
        .await?;
    let ack: ActivationReply = decode_result(&reply)?;
    let ack = ack.generation;
    if ack.generation_id != ready.generation_id
        || ack.pin_digest != ready.pin_digest
        || ack.closure != ready.closure
        || !(ack.state == GenerationState::Ready || ack.active())
    {
        return Err(CatalogRefusal::named(
            "catalog_generation_mismatch",
            Value::Null,
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "catalog_install_tests.rs"]
mod tests;
