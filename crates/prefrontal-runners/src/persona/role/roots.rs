//! Built-in role roots and the identities retained in stored role captures.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::embedded_base;
use super::id::is_valid_role_id;
use crate::catalog_generation::CatalogPin;
use crate::catalog_install::InstalledRoles;

/// The catalog loader's rejected typographic character (U+2014 em-dash).
pub const REJECTED_CHARACTER: char = '\u{2014}';

/// Role source tier. Global, workspace and project are retained to decode old snapshots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoleTier {
    Base,
    Global,
    Workspace,
    Project,
    Catalog,
}

impl RoleTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Base => "base",
            Self::Global => "global",
            Self::Workspace => "workspace",
            Self::Project => "project",
            Self::Catalog => "catalog",
        }
    }
}

/// Root location of a role layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleLayerRoot {
    Embedded {
        role: String,
        persona_md: &'static str,
    },
    Filesystem(PathBuf),
    Catalog {
        package: String,
        version: String,
        manifest_sha256: String,
    },
}

/// A resolved role layer ready for loading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRoleLayer {
    pub tier: RoleTier,
    pub origin: String,
    pub root: RoleLayerRoot,
}

/// A selected catalog role or an unchanged embedded role.
#[derive(Debug, PartialEq, Eq)]
pub enum SelectedRoleLayer<'a> {
    CatalogBase(&'a CatalogPin),
    Existing(ResolvedRoleLayer),
}

/// Select a catalog base for a known worker contract without binding that
/// contract to a worker. The caller supplies `delegate` only when the agent
/// launching the worker has a verified `delegates_to` pin for this contract.
pub fn select_role_layers<'a>(
    contract: &str,
    delegate: Option<&'a CatalogPin>,
    installed: &'a InstalledRoles,
    layers: Vec<ResolvedRoleLayer>,
) -> Vec<SelectedRoleLayer<'a>> {
    if let Some(pin) = delegate.or_else(|| installed.role(contract)) {
        return vec![SelectedRoleLayer::CatalogBase(pin)];
    }
    layers
        .into_iter()
        .filter(|layer| {
            layer.tier == RoleTier::Base && matches!(layer.root, RoleLayerRoot::Embedded { .. })
        })
        .map(SelectedRoleLayer::Existing)
        .collect()
}

/// Inputs used to discover and resolve role roots across the host environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleRootInputs {
    pub home: PathBuf,
    pub project_root: Option<PathBuf>,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
}

impl RoleRootInputs {
    pub fn from_environment(project_root: Option<&Path>) -> Self {
        Self {
            home: std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
                .unwrap_or_default(),
            project_root: project_root.map(Path::to_path_buf),
            project_id: None,
            workspace_id: None,
        }
    }
}

/// Keep last-known-good history for the project, not the checkout of one dispatch.
/// Linked checkouts can reuse the project's history after the workers that served it exit.
pub fn derive_resolution_scope(inputs: &RoleRootInputs) -> String {
    let base = "base";
    let global = if !inputs.home.as_os_str().is_empty() {
        inputs
            .home
            .join(".config/cortexkit/roles")
            .to_string_lossy()
            .to_string()
    } else {
        "global".to_string()
    };
    let workspace = inputs
        .workspace_id
        .as_deref()
        .map(|w| format!("workspace:{w}"))
        .unwrap_or_else(|| "none".to_string());
    let project = inputs
        .project_root
        .as_deref()
        .map(crate::remote_workspaces::settings_root)
        .map(|p| format!("project:{}", p.to_string_lossy()))
        .unwrap_or_else(|| "none".to_string());
    format!("({base}, {global}, {workspace}, {project})")
}

/// Error during role layer resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleResolutionError {
    InvalidRoleId(String),
}

impl std::fmt::Display for RoleResolutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRoleId(role) => write!(f, "invalid role id `{role}`"),
        }
    }
}

impl std::error::Error for RoleResolutionError {}

/// Resolve the embedded source for a built-in role, if the binary ships one.
pub fn resolve_role_layers(
    _inputs: &RoleRootInputs,
    role: &str,
) -> Result<Vec<ResolvedRoleLayer>, RoleResolutionError> {
    if !is_valid_role_id(role) {
        return Err(RoleResolutionError::InvalidRoleId(role.to_string()));
    }

    Ok(embedded_base::find(role)
        .map(|persona_md| ResolvedRoleLayer {
            tier: RoleTier::Base,
            origin: "base".to_string(),
            root: RoleLayerRoot::Embedded {
                role: role.to_string(),
                persona_md,
            },
        })
        .into_iter()
        .collect())
}

/// Logical path used in layer digests and revisions.
pub fn role_layer_logical_path(
    inputs: &RoleRootInputs,
    role: &str,
    layer: &ResolvedRoleLayer,
) -> String {
    match layer.tier {
        RoleTier::Base => format!("roles/base/{role}"),
        RoleTier::Global => format!("roles/global/{role}"),
        RoleTier::Workspace => format!(
            "workspaces/{}/roles/{role}",
            inputs.workspace_id.as_deref().unwrap_or("unknown")
        ),
        RoleTier::Project => format!("projects/current/roles/{role}"),
        RoleTier::Catalog => format!("roles/catalog/{role}"),
    }
}
