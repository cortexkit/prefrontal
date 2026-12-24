use super::{ErrorBody, RefetchClaim, RefetchKey, Value};
use crate::fetch_plan::{preflight::PreflightPort, production::SubcPreflightPort};
use crate::flow_relay::HeadScope;
use std::{collections::BTreeMap, path::Path, sync::Mutex};

pub const FLEET_LIMIT: usize = 4;
pub const OPERATOR_REFUSAL: &str =
    "Only the operator can refetch tools fleet-wide: from the Alfonso app, or from `ck` in a terminal with the person's confirmation, never from a session.";
pub static FLEET_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(FLEET_LIMIT);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Skip {
    Parked,
    Unsupported,
    BindingChanged,
    InFlight,
    ProviderNotInPlan,
    AlreadyRefreshed,
    AlreadyCurrentPin,
}

impl Skip {
    pub fn code(self) -> &'static str {
        match self {
            Self::Parked => "parked",
            Self::Unsupported => "tool_versions_unadvertised",
            Self::BindingChanged => "binding_changed",
            Self::InFlight => "refetch_in_flight",
            Self::ProviderNotInPlan => "provider_not_in_plan",
            Self::AlreadyRefreshed => "already_refreshed",
            Self::AlreadyCurrentPin => "already_current_pin",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pass {
    Refreshed,
    Skipped(Skip),
}

/// A fleet cue remembers the last successful scoped catalog digest for a live
/// session only in this process. It cannot see launches or other refreshes.
/// An operator should cue it once after the provider's tool window is ready.
#[derive(Default)]
pub struct FleetCatalogs(Mutex<BTreeMap<RefetchKey, String>>);

impl FleetCatalogs {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("work.refetch_catalogs", &self.0);
    }
}

impl FleetCatalogs {
    pub fn already_refreshed(&self, claim: &RefetchClaim, digest: &str) -> bool {
        self.0
            .lock()
            .unwrap()
            .get(&claim.0)
            .is_some_and(|last| last == digest)
    }

    pub fn record(&self, claim: &RefetchClaim, digest: String) {
        self.0.lock().unwrap().insert(claim.0.clone(), digest);
    }
}

pub fn plan_item<'a>(plan: &'a Value, provider: &str) -> Option<&'a Value> {
    plan.get("tool_items")?
        .as_array()?
        .iter()
        .find(|item| item["provider"] == provider)
}

pub async fn scoped_catalog_digest(
    connection_file: &Path,
    scope: HeadScope,
    root: &Path,
    provider: &str,
    item: &Value,
) -> Result<String, ErrorBody> {
    catalog_digest(
        &SubcPreflightPort::new(connection_file).with_head_scope(scope),
        root,
        provider,
        item,
    )
    .await
}

async fn catalog_digest(
    port: &impl PreflightPort,
    root: &Path,
    provider: &str,
    item: &Value,
) -> Result<String, ErrorBody> {
    let mut request = cortexkit_role_tool_provider::catalog::CatalogRequest::new(
        item["params"].as_object().cloned().unwrap_or_default(),
    )
    .with_digest_only(true);
    if let Some(preset) = item["preset"].as_str() {
        request = request.with_preset(preset);
    }
    let answer = port
        .catalog(provider, root, serde_json::json!(request))
        .await
        .map_err(|error| ErrorBody::new(error.code(), error.to_string()))?;
    answer["catalog_digest"]
        .as_str()
        .filter(|digest| !digest.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            ErrorBody::new(
                "catalog_digest_missing",
                "The provider's catalog for this session came back without a digest, so nothing was refreshed.",
            )
        })
}
