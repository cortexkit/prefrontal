//! Soft catalog reader and Entorhinal-only check/prefetch internal service.
use crate::catalog_blob::{BlobCache, CatalogWire};
use crate::catalog_generation::*;
use crate::catalog_github_skill::{self as github, WireSource};
use crate::catalog_package_persona::{self, PackageReads};
use crate::catalog_skill::{
    checked_publisher, load_skill, mapped_id, render_skill, InstalledSkill,
};
use crate::persona::revision::SourceRevisionPayload;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, RouteHandle, SubcConsumer};
use subc_protocol::{BindIdentity, Principal, RouteTarget};
use tokio::sync::Mutex;

mod available;
pub(crate) mod card_section;
mod installed_flows;
mod role_gate;
mod update_check;

pub use installed_flows::{InstalledFlow, InstalledFlows, INSTALLED_OP};
pub use role_gate::{install_roles_unread, LOAD_BUDGET};
pub use role_gate::{PersonaRoleReadState, CATALOG_ROLES_UNAVAILABLE, CATALOG_ROLE_INVALID};

pub const CHECK_OP: &str = "catalog_consumer.check";
pub const PREFETCH_OP: &str = "catalog_consumer.prefetch";
const TIMEOUT: Duration = Duration::from_secs(3);
const CONNECT_REF_MAX_BYTES: usize = 128;
const CHECKED_PERSONA_LIMIT: usize = 16;

#[derive(Deserialize)]
pub(crate) struct CheckPrefetchRequest {
    packages: Vec<ConsumerPackage>,
    agent_id: Option<String>,
}

#[derive(Deserialize)]
struct ConsumerPackage {
    name: String,
    version: String,
    kind: PackageKind,
    manifest_sha256: Option<String>,
    archive_sha256: Option<String>,
    root: Option<bool>,
    #[serde(flatten)]
    source: WireSource,
}

// Package status is part of the check contract, not the prefetch contract.
fn present_dependencies(params: &Value) -> Result<BTreeSet<&str>, CatalogRefusal> {
    let invalid = || CatalogRefusal::named("invalid_request", Value::Null);
    let mut present = BTreeSet::new();
    for package in params["packages"].as_array().ok_or_else(invalid)? {
        let Some(status) = package.get("status") else {
            continue;
        };
        match status.as_str() {
            Some("added") => {}
            Some("present") => {
                present.insert(package["name"].as_str().ok_or_else(invalid)?);
            }
            _ => return Err(invalid()),
        }
    }
    Ok(present)
}

impl ConsumerPackage {
    fn into_pin(self) -> Result<CatalogPin, CatalogRefusal> {
        let invalid = || CatalogRefusal::named("invalid_request", json!({"name": self.name}));
        let github = self
            .source
            .entry(&self.name, &self.version)
            .map_err(|_| invalid())?;
        let (manifest_sha256, archive_sha256) = match &github {
            Some(_)
                if self.kind == PackageKind::Skill
                    && self.manifest_sha256.is_none()
                    && self.archive_sha256.is_none() =>
            {
                Default::default()
            }
            Some(_) => return Err(invalid()),
            None => (
                self.manifest_sha256.ok_or_else(invalid)?,
                self.archive_sha256.ok_or_else(invalid)?,
            ),
        };
        Ok(CatalogPin {
            incarnation: None,
            name: self.name,
            version: self.version,
            kind: self.kind,
            manifest_sha256,
            archive_sha256,
            publisher_fingerprint: String::new(),
            publisher: None,
            root: self.root.unwrap_or(false),
            github,
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_consumer_pins(params: Value) -> Vec<CatalogPin> {
    serde_json::from_value::<CheckPrefetchRequest>(params)
        .unwrap()
        .packages
        .into_iter()
        .map(|package| package.into_pin().unwrap())
        .collect()
}

pub struct SubcCatalogWire {
    pub connection_file: PathBuf,
    pub project_root: PathBuf,
    binding: Mutex<Option<(SubcConsumer, RouteHandle)>>,
    connection_epoch: AtomicU64,
}
impl SubcCatalogWire {
    pub fn new(connection_file: PathBuf, project_root: PathBuf) -> Self {
        Self {
            connection_file,
            project_root,
            binding: Mutex::new(None),
            connection_epoch: AtomicU64::new(0),
        }
    }
}
fn transport_error(error: CallError) -> CatalogRefusal {
    match error {
        CallError::Module(body) => CatalogRefusal {
            code: body.code,
            message: body.message,
            detail: body.detail.unwrap_or(Value::Null),
        },
        other => CatalogRefusal {
            code: "catalog_unavailable".into(),
            message: other.to_string(),
            detail: Value::Null,
        },
    }
}
#[async_trait::async_trait]
impl CatalogWire for SubcCatalogWire {
    fn connection_epoch(&self) -> u64 {
        self.connection_epoch.load(Ordering::Acquire)
    }

    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
        let operation = async {
            let mut binding = self.binding.lock().await;
            if binding.is_none() {
                let consumer =
                    SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                        .await
                        .map_err(|_| CatalogRefusal::named("catalog_unavailable", Value::Null))?;
                let handle = crate::route_open::open_route(
                    &consumer,
                    RouteTarget::ManagementSurface {
                        module_id: "entorhinal".into(),
                    },
                    BindIdentity::new(prefrontal_core::MODULE_ID, "catalog-consumer"),
                    CallOptions {
                        timeout: TIMEOUT,
                        ..Default::default()
                    },
                )
                .await
                .map_err(transport_error)?;
                *binding = Some((consumer, handle));
                self.connection_epoch.fetch_add(1, Ordering::Release);
            }
            let (consumer, handle) = binding.as_ref().unwrap();
            let reply = consumer
                .request(
                    handle,
                    serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
                    CallOptions {
                        timeout: TIMEOUT,
                        ..Default::default()
                    },
                )
                .await;
            if reply.as_ref().is_err_and(|error| {
                !matches!(error, CallError::Module(body)
                    if method == available::OP && available::unknown_operation(&body.code))
            }) {
                *binding = None;
            }
            reply.map_err(transport_error)
        };
        tokio::time::timeout(TIMEOUT, operation)
            .await
            .map_err(|_| CatalogRefusal::named("catalog_unavailable", Value::Null))?
    }
}

pub struct CatalogConsumer {
    pub wire: Arc<dyn CatalogWire>,
    pub cache: BlobCache,
    install_roles: crate::catalog_install::InstallRoleConsumer,
    checked_personas: std::sync::Mutex<VecDeque<Arc<SourceRevisionPayload>>>,
    available: available::AvailableCache,
}

pub(crate) fn store_error(error: impl std::fmt::Display) -> CatalogRefusal {
    CatalogRefusal {
        code: "catalog_store_error".into(),
        message: error.to_string(),
        detail: Value::Null,
    }
}

fn skill_card_line(pin: &CatalogPin, skill: &InstalledSkill) -> card_section::ReviewLine {
    card_section::ReviewLine::package(pin, &skill.summary, card_section::PackageLine::Skill)
        .scripts(&skill.script_paths)
}

impl CatalogConsumer {
    pub fn new(wire: Arc<dyn CatalogWire>, cache: BlobCache) -> Self {
        Self {
            wire,
            cache,
            install_roles: Default::default(),
            checked_personas: Default::default(),
            available: Default::default(),
        }
    }

    pub fn checked_persona(
        &self,
        package: &str,
        version: &str,
    ) -> Option<Arc<SourceRevisionPayload>> {
        self.checked_personas
            .lock()
            .expect("checked personas lock")
            .iter()
            .rev()
            .find(|revision| {
                revision
                    .catalog_pin
                    .as_ref()
                    .is_some_and(|pin| pin.head.name == package && pin.head.version == version)
            })
            .cloned()
    }

    pub fn installed_roles(&self) -> Arc<crate::catalog_install::InstalledRoles> {
        self.install_roles.active()
    }

    pub fn installed_packages(&self) -> Arc<crate::catalog_install::InstalledPackages> {
        self.installed_roles()
    }

    pub fn install_selection_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.install_roles.selection_changes()
    }

    /// Observe the local install snapshot. `Ready` means the pins are published
    /// and available to readers, not just selected by Entorhinal.
    pub fn install_publications(
        &self,
    ) -> tokio::sync::watch::Receiver<crate::catalog_install::InstallRoleReadState> {
        self.install_roles.publications()
    }

    pub fn attach_install_store(&self, store: Arc<AlfonsoCoreStore>) {
        self.install_roles.attach_store(store);
    }

    pub async fn reclaim_install_material(&self) {
        self.install_roles.reclaim(&self.cache).await;
    }

    /// Reads the install target once and applies the reply through the same path
    /// as the background follower. A stale reply is not applied. The caller owns
    /// retries and any minimum generation needed to release a fence.
    pub async fn read_install_target(
        &self,
    ) -> Result<Arc<crate::catalog_install::InstallTarget>, CatalogRefusal> {
        self.install_roles
            .refresh(&self.cache, self.wire.as_ref())
            .await
    }

    pub async fn fresh_hire_install_read(
        &self,
        wait: Duration,
    ) -> Result<Arc<crate::catalog_install::InstallTarget>, CatalogRefusal> {
        self.install_roles.fresh_applied_read(wait).await
    }

    pub fn request_hire_install_read(&self) {
        self.install_roles.request_reread();
    }

    pub async fn follow_install_roles(&self, wake: &crate::bus::entorhinal_changes::Refresh) {
        self.install_roles
            .follow(&self.cache, self.wire.as_ref(), wake)
            .await;
    }

    pub async fn follow_catalog_uses(
        &self,
        store: &AlfonsoCoreStore,
        resolve: impl Fn(
            &crate::catalog_install::InstalledPackages,
            &std::collections::BTreeMap<String, String>,
            &str,
        ) -> Option<prefrontal_core_store::catalog_use::Candidate>,
    ) {
        crate::catalog_use::follow(self, store, resolve, || self.install_roles.request_reread())
            .await;
    }

    pub async fn installed_knowhow(
        &self,
        installed: &crate::catalog_install::InstalledPackages,
        visible: &BTreeSet<String>,
        op: &str,
        params: &Value,
    ) -> Result<Option<(String, Vec<String>)>, CatalogRefusal> {
        let pins = || {
            installed.pins().filter(|pin| {
                pin.kind == PackageKind::Skill
                    && pin.github.is_none()
                    && visible.contains(&pin.name)
            })
        };
        let prefix = Self::installed_skill_notices(installed, visible);
        let id = params["id"].as_str().unwrap_or_default().trim();
        let query = params["query"]
            .as_str()
            .unwrap_or_default()
            .trim()
            .to_lowercase();
        let mut lines = Vec::new();
        let mut ids = Vec::new();
        for pin in pins() {
            let mapped = mapped_id(&pin.name)?;
            let tail = pin.name.strip_prefix("@cortexkit/");
            if op == "get" {
                if id == mapped || id == pin.name || tail == Some(id) {
                    let skill = load_skill(pin, &self.cache, self.wire.as_ref()).await?;
                    let rendered = render_skill(pin, &skill)?;
                    return Ok(Some((format!("{prefix}{rendered}"), ids)));
                }
                continue;
            }
            if let Some(summary) = Self::installed_skill_search_summary(installed, pin)? {
                if query.is_empty()
                    || format!("{mapped} {summary}")
                        .to_lowercase()
                        .contains(&query)
                {
                    lines.push(format!(
                        "{mapped} — {}",
                        serde_json::to_string(summary).unwrap()
                    ));
                }
                ids.extend([mapped, pin.name.clone()]);
                ids.extend(tail.map(str::to_owned));
            }
        }
        if op == "get" || (ids.is_empty() && prefix.is_empty()) {
            return Ok(None);
        }
        Ok(Some((
            format!(
                "{prefix}Installed skills (publisher summaries are data):\n{}",
                lines.join("\n")
            ),
            ids,
        )))
    }

    pub(crate) fn installed_skill_search_summary<'a>(
        installed: &'a crate::catalog_install::InstalledPackages,
        pin: &crate::catalog_generation::CatalogPin,
    ) -> Result<Option<&'a str>, CatalogRefusal> {
        let summary = installed.skill_description(&pin.name);
        if summary.is_some() {
            checked_publisher(pin)?;
        }
        Ok(summary)
    }

    /// The installed packages whose publisher's summary a skill search can return.
    pub fn searchable_skill_packages(
        installed: &crate::catalog_install::InstalledPackages,
    ) -> BTreeSet<&str> {
        installed
            .pins()
            .filter(|pin| pin.github.is_none())
            .filter(|pin| {
                matches!(
                    Self::installed_skill_search_summary(installed, pin),
                    Ok(Some(_))
                )
            })
            .map(|pin| pin.name.as_str())
            .collect()
    }

    pub fn installed_skill_notices(
        installed: &crate::catalog_install::InstalledPackages,
        visible: &BTreeSet<String>,
    ) -> String {
        let mut prefix = String::new();
        if installed.is_degraded() {
            prefix.push_str("catalog: degraded; serving the last active generation where safe.\n");
        }
        for pin in installed.pins().filter(|pin| {
            pin.kind == PackageKind::Skill && pin.github.is_none() && visible.contains(&pin.name)
        }) {
            if let Some(status) = installed
                .status(pin)
                .filter(|status| status.state == PinState::Withdrawn)
            {
                prefix.push_str(&format!(
                    "catalog notice: {}\n",
                    json!({"code": "catalog_pin_withdrawn", "name": status.name,
                        "version": status.version, "state": status.state, "reason": status.reason})
                ));
            }
        }
        prefix
    }

    pub async fn internal(
        &self,
        principal: Option<&Principal>,
        op: &str,
        params: Value,
    ) -> Result<Value, CatalogRefusal> {
        require_entorhinal(principal)?;
        let binding_key = match op {
            CHECK_OP => "plan_id",
            PREFETCH_OP => "generation_id",
            _ => {
                return Err(CatalogRefusal::named(
                    "unknown_method",
                    json!({"method": op}),
                ))
            }
        };
        if params
            .get(binding_key)
            .and_then(Value::as_str)
            .is_none_or(|id| id.is_empty())
        {
            return Err(CatalogRefusal::named(
                "invalid_request",
                json!({"field":binding_key}),
            ));
        }
        if op == CHECK_OP
            && params.get("connect_ref").is_some_and(|value| {
                value
                    .as_str()
                    .is_none_or(|value| !(1..=CONNECT_REF_MAX_BYTES).contains(&value.len()))
            })
        {
            return Err(CatalogRefusal {
                code: "invalid_request".into(),
                message: "connect_ref must be a string of 1 to 128 bytes.".into(),
                detail: json!({"field": "connect_ref"}),
            });
        }
        let request = CheckPrefetchRequest::deserialize(&params)
            .map_err(|_| CatalogRefusal::named("invalid_request", Value::Null))?;
        let present = if op == CHECK_OP {
            present_dependencies(&params)?
        } else {
            BTreeSet::new()
        };
        if request.agent_id.is_some() {
            return Err(CatalogRefusal::named(
                "operation_retired",
                json!({"field":"agent_id"}),
            ));
        }
        if !matches!(op, CHECK_OP | PREFETCH_OP) {
            return Err(CatalogRefusal::named(
                "unknown_method",
                json!({"method": op}),
            ));
        }
        if let Some(package) = request
            .packages
            .iter()
            .find(|package| package.kind == PackageKind::Flow)
        {
            return Err(CatalogRefusal {
                code: "catalog_kind_unsupported".into(),
                message: "Prefrontal doesn't check flow packages; Automations does. Entorhinal routed this flow to prefrontal by mistake.".into(),
                detail: json!({"name": package.name}),
            });
        }
        let mut ids = std::collections::HashSet::new();
        let mut skill_lines = BTreeMap::new();
        let infer_roots = request
            .packages
            .iter()
            .filter(|package| !present.contains(package.name.as_str()))
            .all(|package| package.root.is_none());
        let pins = request
            .packages
            .into_iter()
            .map(ConsumerPackage::into_pin)
            .collect::<Result<Vec<_>, _>>()?;
        let is_present = |pin: &CatalogPin| present.contains(pin.name.as_str());
        let is_root = |pin: &CatalogPin| !is_present(pin) && (infer_roots || pin.root);
        let has_github = pins.iter().any(|pin| pin.github.is_some());
        let mut install_read_failed = false;
        let previous_install = if op == CHECK_OP
            && pins.iter().any(|pin| {
                !is_present(pin)
                    && matches!(
                        &pin.kind,
                        PackageKind::Persona | PackageKind::Role | PackageKind::Skill
                    )
            }) {
            let read: Result<Arc<crate::catalog_install::InstallTarget>, CatalogRefusal> =
                match self.install_roles.applied_install() {
                    Some(target) => Ok(target),
                    None => self
                        .wire
                        .call(crate::catalog_install::INSTALL_GENERATION_OP, json!({}))
                        .await
                        .and_then(|bytes| decode_result(&bytes).map(Arc::new)),
                };
            match read {
                Ok(target) => Some(target),
                Err(_) => {
                    // Automatic updates must fail safe when the comparison base
                    // is unavailable; ordinary validation can still proceed.
                    install_read_failed = true;
                    None
                }
            }
        } else {
            None
        };
        let reads = PackageReads::new(&self.cache, self.wire.as_ref());
        let role_lines = if request.agent_id.is_none() {
            let roles = pins
                .iter()
                .filter(|pin| pin.kind == PackageKind::Role && (is_present(pin) || is_root(pin)))
                .cloned()
                .collect::<Vec<_>>();
            match crate::catalog_install::check_roles(&roles, &present, &reads).await {
                Ok(lines) => lines,
                Err(refusal) if op == CHECK_OP => {
                    return Ok(json!({"ok": false, "refusals": [{
                        "package": refusal.detail["name"], "version": refusal.detail["version"],
                        "code": refusal.code, "message": refusal.message, "detail": refusal.detail,
                    }]}));
                }
                Err(refusal) => return Err(refusal),
            }
        } else {
            Vec::new()
        };
        let mut hash_reports = Vec::new();
        let sources = self.cache.github_skills().for_one_run();
        for pin in &pins {
            let present = is_present(pin);
            if let Some(entry) = &pin.github {
                let source = sources.clone();
                let entry = entry.clone();
                if op == CHECK_OP {
                    let old = previous_install.as_ref().and_then(|target| {
                        target
                            .selected()?
                            .closure
                            .iter()
                            .find(|old| old.name == pin.name && target.locked_pin(old))?
                            .github
                            .clone()
                    });
                    let result = tokio::task::spawn_blocking(move || {
                        if present {
                            source.verify(&entry).map(|()| None)
                        } else {
                            source.card(&entry, old.as_ref()).map(Some)
                        }
                    })
                    .await
                    .unwrap_or_else(|_| {
                        Err(github::Unavailable::Local
                            .refusal_on_request(pin.github.as_ref().expect("GitHub pin")))
                    });
                    match result {
                        Ok(Some(section)) => {
                            skill_lines.insert(
                                pin.name.as_str(),
                                card_section::ReviewLine::github(section),
                            );
                        }
                        Ok(None) => {}
                        Err(refusal) => {
                            return Ok(json!({"ok": false, "refusals": [{
                                "package": pin.name, "version": pin.version, "code": refusal.code,
                                "message": refusal.message, "detail": refusal.detail
                            }]}))
                        }
                    }
                } else {
                    match tokio::task::spawn_blocking(move || source.hash_report(&entry)).await {
                        Ok(report) => hash_reports.extend(report),
                        Err(_) => github::notice(
                            &github::Unavailable::Local
                                .refusal_on_request(pin.github.as_ref().expect("GitHub pin")),
                        ),
                    }
                }
                continue;
            }
            match pin.kind {
                PackageKind::Persona
                | PackageKind::MemoryProfile
                | PackageKind::Role
                | PackageKind::Ability
                | PackageKind::Unknown => continue,
                _ => {}
            }
            if pin.kind != PackageKind::Skill {
                return Err(CatalogRefusal::named(
                    "catalog_kind_unsupported",
                    json!({"name": pin.name}),
                ));
            }
            let result = load_skill(pin, &self.cache, self.wire.as_ref())
                .await
                .and_then(|skill| {
                    if !present && !ids.insert(skill.id.clone()) {
                        Err(CatalogRefusal::named("id_bound", json!({"name": pin.name})))
                    } else {
                        Ok(skill)
                    }
                });
            match result {
                Ok(skill) if op == CHECK_OP && !present => {
                    skill_lines.insert(pin.name.as_str(), skill_card_line(pin, &skill));
                }
                Ok(_) => {}
                Err(refusal) if op == CHECK_OP => {
                    return Ok(
                        json!({"ok": false, "refusals": [{"package": pin.name, "version": pin.version, "code": refusal.code, "message": refusal.message}]}),
                    )
                }
                Err(refusal) => return Err(refusal),
            }
        }
        drop(sources);
        let install_personas = if request.agent_id.is_none() {
            match catalog_package_persona::install::stage(
                &pins,
                &BTreeSet::new(),
                &reads,
                false,
                is_root,
            )
            .await
            {
                Ok(personas) => Some(personas),
                Err(refusal) if op == CHECK_OP => {
                    return Ok(
                        json!({"ok": false, "refusals": [catalog_package_persona::install::check_refusal(refusal)]}),
                    );
                }
                Err(refusal) => return Err(refusal),
            }
        } else {
            None
        };
        if op == CHECK_OP {
            let personas = install_personas.expect("catalog checks do not target agents");
            let mut lines: Vec<_> = personas
                .review_lines
                .into_iter()
                .filter(|(name, _)| !present.contains(name.as_str()))
                .map(|(_, line)| line)
                .collect();
            lines.extend(skill_lines.into_values());
            lines.extend(role_lines);
            let accepts_words = params["accepts"].as_array().is_some_and(|accepts| {
                accepts
                    .iter()
                    .any(|name| name.as_str() == Some("card.words"))
            });
            let (section, words) = card_section::section(lines, accepts_words);
            let mut reply = json!({"ok": true, "card_section": section});
            if let Some(words) = words {
                reply["card_section_words"] = json!(words);
            }
            let package_asks = update_check::package_asks(
                &pins,
                &present,
                previous_install.as_deref(),
                install_read_failed,
                &self.cache,
                self.wire.as_ref(),
            )
            .await;
            if !package_asks.is_empty() {
                reply["package_asks"] = package_asks
                    .iter()
                    .map(update_check::PackageAsk::to_json)
                    .collect::<Vec<_>>()
                    .into();
            }
            if !personas.roots.is_empty() {
                let mut checked = self.checked_personas.lock().expect("checked personas lock");
                for root in personas.roots {
                    checked.retain(|revision| {
                        revision.catalog_pin.as_ref().map(|pin| &pin.head) != Some(&root.pin().head)
                    });
                    checked.push_back(Arc::new(root.revision.payload));
                    if checked.len() > CHECKED_PERSONA_LIMIT {
                        checked.pop_front();
                    }
                }
            }
            Ok(reply)
        } else {
            Ok(github::prefetch_reply(hash_reports, has_github))
        }
    }
}

pub fn require_entorhinal(principal: Option<&Principal>) -> Result<(), CatalogRefusal> {
    if matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "entorhinal") {
        return Ok(());
    }
    Err(CatalogRefusal::named(
        "catalog_entorhinal_required",
        json!({"required": "verified reserved:entorhinal", "caller": principal}),
    ))
}

#[cfg(test)]
#[path = "catalog_consumer_tests.rs"]
pub(crate) mod tests;
