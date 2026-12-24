//! Catalog layer roots and role composition.
//!
//! This loader is separate from the legacy seat repository. Catalog layers
//! fold from registry to agent, while the legacy repository intentionally
//! retains winner-takes-all precedence for compatibility.

use crate::persona::role::capture::{CapturedLayer, CapturedSourceSet};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use super::super::manifest::{
    compose_catalog_manifest, failure_class, is_valid_persona_id, parse_catalog_manifest_layer,
    split_frontmatter, CatalogManifest, CatalogManifestLayer, CatalogTier, ManifestFailure,
    ToolCatalog,
};
use super::super::template::{codes as template_codes, TemplateBundle, SOURCE_BYTES_LIMIT};
use crate::core_config::paths::PersonFolders;

pub const DEFAULT_HEAD_PERSONA: &str =
    prefrontal_core_store::catalog_reconcile::SWE_HEAD_CATALOG_PERSONA;
pub const BASE_HEAD_PERSONA: &str = "@cortexkit/persona-base";

pub fn legacy_swe_head_package(persona: &str) -> Option<&'static str> {
    matches!(persona, "swe-head" | "alfonso" | "alfonso-say").then_some(DEFAULT_HEAD_PERSONA)
}

/// Old registry references named a built-in instead of a package. The retired
/// Alfonso variants already selected SWE head before it moved to the catalog.
pub fn head_persona_package(persona_ref: Option<&str>) -> &str {
    match persona_ref {
        Some(persona) => legacy_swe_head_package(persona).unwrap_or_else(|| match persona {
            "base" => BASE_HEAD_PERSONA,
            package if package.starts_with('@') && package.contains('/') => package,
            _ => DEFAULT_HEAD_PERSONA,
        }),
        _ => DEFAULT_HEAD_PERSONA,
    }
}

/// Old local packages keep their original bytes and digest. Normalize only the
/// parent identity when reading the immutable package.
pub fn local_parent_package(parent: &str) -> &str {
    match parent {
        "base" => BASE_HEAD_PERSONA,
        "swe-head" => DEFAULT_HEAD_PERSONA,
        _ => parent,
    }
}

#[test]
fn legacy_head_references_resolve_to_catalog_packages() {
    for reference in [None, Some("swe-head"), Some("alfonso"), Some("alfonso-say")] {
        assert_eq!(
            head_persona_package(reference),
            "@cortexkit/persona-swe-head"
        );
    }
    assert_eq!(
        head_persona_package(Some("base")),
        "@cortexkit/persona-base"
    );
    assert_eq!(
        head_persona_package(Some("@other/persona")),
        "@other/persona"
    );
    assert_eq!(local_parent_package("base"), "@cortexkit/persona-base");
    assert_eq!(
        local_parent_package("swe-head"),
        "@cortexkit/persona-swe-head"
    );
}

pub const REJECTED_CHARACTER: char = '\u{2014}';

pub fn head_persona_role(persona_ref: Option<&str>) -> String {
    head_persona_package(persona_ref)
        .trim_start_matches('@')
        .replace('/', ".")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRootInputs {
    /// `None` leaves out every layer that isn't in the project.
    pub folders: Option<PersonFolders>,
    pub project_root: Option<PathBuf>,
    pub workspace_id: Option<String>,
    pub agent_id: Option<String>,
}

impl CatalogRootInputs {
    pub fn from_environment(project_root: Option<&Path>) -> Self {
        Self {
            folders: PersonFolders::from_environment(),
            project_root: project_root.map(Path::to_path_buf),
            workspace_id: None,
            agent_id: None,
        }
    }

    fn settings_root(&self) -> Option<&Path> {
        self.folders
            .as_ref()
            .map(|folders| folders.settings.as_path())
    }

    fn registry_root(&self) -> Option<PathBuf> {
        let folders = self.folders.as_ref()?;
        Some(
            folders
                .data_home
                .join(prefrontal_core::DATA_DIRECTORY)
                .join("personas/registry"),
        )
    }

    fn agent_personas_root(&self) -> Option<PathBuf> {
        let agent = self.agent_id.as_ref()?;
        Some(
            self.settings_root()?
                .join("agents")
                .join(agent)
                .join("personas"),
        )
    }

    /// Root for tiers with sibling `personas` and `flows` directories.
    pub(crate) fn local_scope_root(&self, tier: CatalogTier) -> Option<PathBuf> {
        match tier {
            CatalogTier::Global => Some(self.settings_root()?.to_path_buf()),
            CatalogTier::Workspace => Some(
                self.settings_root()?
                    .join("workspaces")
                    .join(self.workspace_id.as_ref()?),
            ),
            CatalogTier::Project => Some(self.project_root.as_ref()?.join(".cortexkit")),
            CatalogTier::Registry | CatalogTier::Agent => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogLayerRoot {
    Embedded {
        role: String,
        persona_md: &'static str,
    },
    Filesystem(PathBuf),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCatalogLayer {
    pub tier: CatalogTier,
    pub origin: String,
    pub root: CatalogLayerRoot,
}

/// Map old repository labels without preserving the old precedence names in
/// catalog identities.
pub fn legacy_origin_tier(origin: &str) -> Option<CatalogTier> {
    match origin {
        "user" | "global" => Some(CatalogTier::Global),
        "shared" | "registry" => Some(CatalogTier::Registry),
        "workspace" => Some(CatalogTier::Workspace),
        "project" => Some(CatalogTier::Project),
        "agent" => Some(CatalogTier::Agent),
        _ => None,
    }
}

/// Resolve all present roots for one role in least-to-most-specific order.
pub fn resolve_catalog_layers(inputs: &CatalogRootInputs, role: &str) -> Vec<ResolvedCatalogLayer> {
    let mut layers = Vec::new();
    let registry = inputs
        .registry_root()
        .map(|root| root.join(role))
        .filter(|root| root.join("PERSONA.md").is_file());
    if let Some(registry) = registry {
        layers.push(ResolvedCatalogLayer {
            tier: CatalogTier::Registry,
            origin: "registry".to_string(),
            root: CatalogLayerRoot::Filesystem(registry),
        });
    }

    let candidates = [
        (
            CatalogTier::Global,
            inputs
                .local_scope_root(CatalogTier::Global)
                .map(|root| root.join("personas").join(role)),
        ),
        (
            CatalogTier::Workspace,
            inputs
                .local_scope_root(CatalogTier::Workspace)
                .map(|root| root.join("personas").join(role)),
        ),
        (
            CatalogTier::Project,
            inputs
                .local_scope_root(CatalogTier::Project)
                .map(|root| root.join("personas").join(role)),
        ),
        (
            CatalogTier::Agent,
            inputs.agent_personas_root().map(|root| root.join(role)),
        ),
    ];
    for (tier, root) in candidates {
        let Some(root) = root else {
            continue;
        };
        if root.join("PERSONA.md").is_file() {
            layers.push(ResolvedCatalogLayer {
                tier,
                origin: tier.as_str().to_string(),
                root: CatalogLayerRoot::Filesystem(root),
            });
        }
    }
    layers
}

pub fn discover_staged_roles(inputs: &CatalogRootInputs) -> BTreeSet<String> {
    let local = [
        CatalogTier::Global,
        CatalogTier::Workspace,
        CatalogTier::Project,
    ]
    .map(|tier| Some(inputs.local_scope_root(tier)?.join("personas")));
    let roots = [inputs.registry_root(), inputs.agent_personas_root()]
        .into_iter()
        .chain(local)
        .flatten();
    let mut roles = BTreeSet::new();
    for root in roots {
        let Ok(entries) = std::fs::read_dir(root) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(role) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if path.is_dir() && is_valid_persona_id(role) {
                roles.insert(role.to_string());
            }
        }
    }
    roles
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogFailure {
    pub code: &'static str,
    pub message: String,
    pub details: Value,
}

impl CatalogFailure {
    fn manifest(failure: ManifestFailure) -> Self {
        Self {
            code: template_codes::PARSE_FAILURE,
            message: failure.message,
            details: json!({ "failure_class": failure.failure_class }),
        }
    }

    fn unreadable(message: impl Into<String>) -> Self {
        Self::manifest(ManifestFailure::new(
            failure_class::MANIFEST_UNREADABLE,
            message,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedCatalogRole {
    pub role: String,
    pub manifest: CatalogManifest,
    pub templates: TemplateBundle,
    pub layer_origins: Vec<String>,
    pub capture: CapturedSourceSet<CatalogTier, CatalogLayerRoot>,
    pub skills: Vec<crate::persona::revision::ResolvedSkillDigest>,
}

struct LayerDocument {
    tier: CatalogTier,
    origin: String,
    root: CatalogLayerRoot,
    body: String,
    persona_md_bytes: Vec<u8>,
    fragments: BTreeMap<String, Vec<u8>>,
    manifest: CatalogManifestLayer,
}

pub fn load_catalog_role(
    inputs: &CatalogRootInputs,
    role: &str,
    tool_catalog: Option<&ToolCatalog>,
) -> Result<Option<LoadedCatalogRole>, CatalogFailure> {
    if !is_valid_persona_id(role) {
        return Err(CatalogFailure::manifest(ManifestFailure::new(
            failure_class::PERSONA_ID_INVALID,
            format!("invalid catalog role `{role}`"),
        )));
    }
    let roots = resolve_catalog_layers(inputs, role);
    if roots.is_empty() {
        return Ok(None);
    }
    let documents = roots
        .into_iter()
        .enumerate()
        .map(|(index, layer)| read_layer_document(layer, role, tool_catalog, index == 0))
        .collect::<Result<Vec<_>, _>>()?;
    assemble_catalog_role(role, documents, inputs.project_root.as_deref()).map(Some)
}

fn read_layer_document(
    layer: ResolvedCatalogLayer,
    role: &str,
    tool_catalog: Option<&ToolCatalog>,
    lowest: bool,
) -> Result<LayerDocument, CatalogFailure> {
    reject_sidecars(&layer.root)?;
    let raw = read_layer_source(&layer.root)?;
    if raw.len() > SOURCE_BYTES_LIMIT {
        return Err(CatalogFailure {
            code: template_codes::TEMPLATE_LIMIT,
            message: format!(
                "{} PERSONA.md is {} bytes; limit is {SOURCE_BYTES_LIMIT}",
                layer.origin,
                raw.len()
            ),
            details: json!({ "limit": "source_bytes" }),
        });
    }
    if raw.contains(REJECTED_CHARACTER) {
        return Err(CatalogFailure {
            code: template_codes::TEXT_FORBIDDEN_CHAR,
            message: format!("{} PERSONA.md contains forbidden U+2014", layer.origin),
            details: json!({}),
        });
    }
    let (frontmatter, body) = split_frontmatter(&raw).map_err(CatalogFailure::manifest)?;
    let manifest =
        parse_catalog_manifest_layer(&frontmatter, role, tool_catalog, layer.tier, lowest)
            .map_err(CatalogFailure::manifest)?;
    if lowest && body.trim().is_empty() {
        return Err(CatalogFailure::manifest(ManifestFailure::new(
            failure_class::EMPTY_PROMPT,
            "lowest catalog layer must contain a template body",
        )));
    }
    Ok(LayerDocument {
        tier: layer.tier,
        origin: layer.origin,
        root: layer.root,
        body,
        persona_md_bytes: raw.into_bytes(),
        fragments: BTreeMap::new(),
        manifest,
    })
}

fn assemble_catalog_role(
    role: &str,
    mut documents: Vec<LayerDocument>,
    project_root: Option<&Path>,
) -> Result<LoadedCatalogRole, CatalogFailure> {
    let layers = documents
        .iter()
        .map(|document| document.manifest.clone())
        .collect::<Vec<_>>();
    let manifest = compose_catalog_manifest(role, &layers).map_err(CatalogFailure::manifest)?;
    validate_flow_instances(&manifest, &documents)?;
    let mut templates = compose_templates(role, &manifest, &mut documents)?;
    let skills =
        crate::persona::revision::resolve_skill_includes(project_root, &manifest, &mut templates)
            .map_err(|failure| CatalogFailure::unreadable(failure.message))?;
    let capture = CapturedSourceSet {
        role: role.to_string(),
        section_source_hash: None,
        layers: documents
            .iter()
            .map(|document| CapturedLayer {
                tier: document.tier,
                origin: document.origin.clone(),
                root: document.root.clone(),
                persona_md_bytes: document.persona_md_bytes.clone(),
                fragments: document.fragments.clone(),
            })
            .collect(),
    };
    Ok(LoadedCatalogRole {
        role: role.to_string(),
        manifest,
        templates,
        capture,
        skills,
        layer_origins: documents
            .iter()
            .map(|document| document.origin.clone())
            .collect(),
    })
}

fn validate_flow_instances(
    manifest: &CatalogManifest,
    documents: &[LayerDocument],
) -> Result<(), CatalogFailure> {
    use crate::flow_package_resolve::{embedded, instance_lifetime};

    for flow in manifest.flows.iter().filter(|flow| flow.instance.is_some()) {
        let invalid = |message| {
            CatalogFailure::manifest(ManifestFailure::new(
                failure_class::PERSONA_MANIFEST_FLOWS_INVALID,
                message,
            ))
        };
        let layer = documents
            .iter()
            .find(|layer| layer.tier == flow.winning_tier);
        let source = match layer.map(|layer| (&layer.root, layer.tier)) {
            Some((CatalogLayerRoot::Embedded { .. }, CatalogTier::Registry)) => {
                embedded::read(&flow.package, flow.version, "manifest.json").map(str::to_owned)
            }
            Some((CatalogLayerRoot::Filesystem(root), CatalogTier::Project)) => {
                std::fs::read_to_string(
                    root.join("../../flows")
                        .join(&flow.package)
                        .join(flow.version.to_string())
                        .join("manifest.json"),
                )
            }
            _ => {
                return Err(invalid(format!(
                    "flow {} version {} declares `instance`, but its template can't be found in the layer that supplies it",
                    flow.package, flow.version
                )))
            }
        }
        .map_err(|error| {
            invalid(format!(
                "can't read the template for flow {} version {}: {error}",
                flow.package, flow.version
            ))
        })?;
        let template: Value = serde_json::from_str(&source).map_err(|error| {
            invalid(format!(
                "the template for flow {} version {} isn't valid JSON: {error}",
                flow.package, flow.version
            ))
        })?;
        if template["id"].as_str() != Some(flow.package.as_str())
            || template["version"].as_u64() != Some(flow.version)
        {
            return Err(invalid(format!(
                "the template found for flow {} version {} names a different id or version",
                flow.package, flow.version
            )));
        }
        instance_lifetime(flow, &template).map_err(invalid)?;
    }
    Ok(())
}

fn read_layer_source(root: &CatalogLayerRoot) -> Result<String, CatalogFailure> {
    match root {
        CatalogLayerRoot::Embedded { persona_md, .. } => Ok((*persona_md).to_string()),
        CatalogLayerRoot::Filesystem(root) => std::fs::read_to_string(root.join("PERSONA.md"))
            .map_err(|error| {
                CatalogFailure::unreadable(format!(
                    "cannot read {}: {error}",
                    root.join("PERSONA.md").display()
                ))
            }),
    }
}

fn reject_sidecars(root: &CatalogLayerRoot) -> Result<(), CatalogFailure> {
    let CatalogLayerRoot::Filesystem(root) = root else {
        return Ok(());
    };
    let entries = std::fs::read_dir(root).map_err(|error| {
        CatalogFailure::unreadable(format!("cannot read {}: {error}", root.display()))
    })?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if entry.path().is_file() && name.starts_with("prompt.") && name.ends_with(".md") {
            return Err(CatalogFailure::manifest(ManifestFailure::new(
                failure_class::PERSONA_MANIFEST_SIDECAR_PRESENT,
                format!("catalog bundle contains legacy sidecar `{name}`"),
            )));
        }
    }
    Ok(())
}

fn compose_templates(
    role: &str,
    manifest: &CatalogManifest,
    documents: &mut [LayerDocument],
) -> Result<TemplateBundle, CatalogFailure> {
    let mut bundle = TemplateBundle::new(String::new());
    let mut previous: Option<String> = None;
    for document in documents.iter() {
        if document.body.trim().is_empty() {
            continue;
        }
        let name = format!("_layer:{}", document.tier.as_str());
        let parent = document.manifest.extends.as_ref().map(|extends| {
            documents.iter().find(|candidate| candidate.tier == extends.tier && !candidate.body.trim().is_empty())
                .map(|candidate| format!("_layer:{}", candidate.tier.as_str()))
                .ok_or_else(|| CatalogFailure {
                    code: template_codes::PARSE_FAILURE,
                    message: format!("declared extends tier `{}` has no template body in scope", extends.tier.as_str()),
                    details: json!({ "failure_class": failure_class::PERSONA_MANIFEST_INCLUDE_INVALID }),
                })
        }).transpose()?
        // Undeclared inheritance retains the existing immediate-parent default.
        .or_else(|| previous.clone());
        add_template(&mut bundle, &name, &document.body, role, parent.as_deref())?;
        previous = Some(name);
    }
    let entry = previous.ok_or_else(|| {
        CatalogFailure::manifest(ManifestFailure::new(
            failure_class::EMPTY_PROMPT,
            "composed catalog has no template body",
        ))
    })?;
    bundle.entry = entry.clone();

    for fragment in &manifest.fragments {
        let mut found = None;
        for document in documents.iter_mut().rev() {
            if let CatalogLayerRoot::Filesystem(root) = &document.root {
                let path = root.join("fragments").join(format!("{fragment}.md"));
                if path.is_file() {
                    let source = std::fs::read_to_string(&path).map_err(|error| {
                        CatalogFailure::unreadable(format!(
                            "cannot read {}: {error}",
                            path.display()
                        ))
                    })?;
                    document
                        .fragments
                        .insert(fragment.clone(), source.as_bytes().to_vec());
                    found = Some(source);
                    break;
                }
            }
        }
        let Some(source) = found else {
            return Err(CatalogFailure::manifest(ManifestFailure::new(
                failure_class::PERSONA_MANIFEST_INCLUDE_INVALID,
                format!("declared fragment `{fragment}` has no source file"),
            )));
        };
        bundle.allowed_includes.insert(fragment.clone());
        bundle.add_source(fragment.clone(), source);
    }

    if !manifest.disabled_blocks.is_empty() {
        let source = bundle
            .sources
            .get_mut(&entry)
            .expect("entry source was inserted");
        for block in &manifest.disabled_blocks {
            source.push_str(&format!("\n{{% block {block} %}}{{% endblock %}}"));
        }
    }
    Ok(bundle)
}

fn add_template(
    bundle: &mut TemplateBundle,
    name: &str,
    body: &str,
    expected_base: &str,
    parent: Option<&str>,
) -> Result<(), CatalogFailure> {
    let body = crate::persona::template::bind_extends(body, expected_base, parent)
        .map_err(template_failure)?;
    if let Some(parent) = parent {
        bundle.allowed_extends.insert(parent.to_owned());
    }
    bundle.add_source(name, body);
    Ok(())
}

fn template_failure(failure: crate::persona::template::TemplateFailure) -> CatalogFailure {
    CatalogFailure {
        code: failure.code,
        message: failure.message,
        details: failure.details,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_rejects_unknown_flow_instance_binding_and_parameter() {
        let dir = prefrontal_test_support::ScratchDir::new("flow-instance-catalog");
        let inputs = CatalogRootInputs {
            folders: None,
            project_root: Some(dir.path().into()),
            workspace_id: None,
            agent_id: None,
        };
        let role = dir.path().join(".cortexkit/personas/swe-head");
        let template = dir.path().join(".cortexkit/flows/docs-proposals/2");
        std::fs::create_dir_all(&role).unwrap();
        std::fs::create_dir_all(&template).unwrap();
        std::fs::write(
            template.join("manifest.json"),
            include_str!("../../../../prefrontal-core-module/flows/docs-proposals/2/manifest.json"),
        )
        .unwrap();
        for (param, binding, expected) in [
            ("project_id", "$project_id", None),
            (
                "project_id",
                "$other_project",
                Some("unknown binding `$other_project`"),
            ),
            (
                "not_a_param",
                "$project_id",
                Some("undeclared parameter `not_a_param`"),
            ),
        ] {
            std::fs::write(role.join("PERSONA.md"), format!("---\nname: swe-head\nversion: 1\ndisplay_name: Flow fixture\nlifecycle: both\nrouting: {{iq: 0, eq: 0}}\ntools: []\nidentity: {{source: registry}}\nactivation:\n  target: agent\n  contexts:\n    - {{model_family: any, harness: any}}\nflows:\n  - package: docs-proposals\n    version: 2\n    instance: {{params: {{{param}: \"{binding}\"}}}}\n---\nTest prompt.\n")).unwrap();
            let result = load_catalog_role(&inputs, "swe-head", None);
            if let Some(expected) = expected {
                let e = result.err().expect("catalog should refuse the declaration");
                assert_eq!(
                    e.details["failure_class"],
                    failure_class::PERSONA_MANIFEST_FLOWS_INVALID
                );
                assert!(e.message.contains(expected), "{}", e.message);
            } else {
                let bundle = result.unwrap().unwrap();
                let flow = bundle
                    .manifest
                    .flows
                    .iter()
                    .find(|f| f.package == "docs-proposals")
                    .unwrap();
                assert_eq!(
                    flow.instance.as_ref().unwrap().params["project_id"],
                    "$project_id"
                );
            }
        }
    }

    fn with_isolated_catalog_home(
        test: &str,
        check: impl FnOnce(CatalogRootInputs, PathBuf, bool),
    ) {
        const CHILD_CASE: &str = "PREFRONTAL_CATALOG_HOME_TEST_CASE";
        if let Ok(case) = std::env::var(CHILD_CASE) {
            let root = std::env::current_dir().unwrap();
            let mut inputs = CatalogRootInputs::from_environment(Some(&root));
            let has_home = case == "present";
            assert_eq!(
                inputs.folders,
                has_home.then(|| PersonFolders::under_home(&root))
            );
            inputs.workspace_id = Some("workspace".to_string());
            inputs.agent_id = Some("agent".to_string());
            check(inputs, root, has_home);
            return;
        }

        let scratch = prefrontal_test_support::ScratchDir::new("catalog-home");
        let root = scratch.path().join("cwd");
        for (directory, role) in [
            (
                prefrontal_core::module_name!(".local/share/cortexkit/", "/personas/registry"),
                "registry-only",
            ),
            (".config/cortexkit/personas", "global-only"),
            (
                ".config/cortexkit/workspaces/workspace/personas",
                "workspace-only",
            ),
            (".config/cortexkit/agents/agent/personas", "agent-only"),
            (".cortexkit/personas", "project-only"),
        ] {
            for role in ["swe-head", role] {
                let path = root.join(directory).join(role);
                std::fs::create_dir_all(&path).unwrap();
                std::fs::write(path.join("PERSONA.md"), "cwd catalog fixture").unwrap();
            }
        }

        let name = format!("{}::{test}", module_path!());
        let name = name.strip_prefix("prefrontal_runners::").unwrap();
        let mut failures = Vec::new();
        for case in ["present", "missing", "empty"] {
            let mut child =
                std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap());
            child
                .args(["--exact", name, "--nocapture"])
                .current_dir(&root)
                .env(CHILD_CASE, case);
            // Every variable that can name the folders, with its value for the fixture's.
            let named: &[(&str, &str)] = if cfg!(windows) {
                &[
                    ("XDG_CONFIG_HOME", ".config"),
                    ("XDG_DATA_HOME", ".local/share"),
                    ("APPDATA", ".config"),
                    ("LOCALAPPDATA", ".local/share"),
                    ("USERPROFILE", ""),
                    ("HOME", ""),
                ]
            } else {
                &[("HOME", "")]
            };
            for (variable, folder) in named {
                match case {
                    "present" => child.env(variable, root.join(folder)),
                    "missing" => child.env_remove(variable),
                    "empty" => child.env(variable, ""),
                    _ => unreachable!(),
                };
            }
            let output = child.output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            if !output.status.success() || !stdout.contains("1 passed") {
                failures.push(format!(
                    "HOME {case}:\n{stdout}\n{}",
                    String::from_utf8_lossy(&output.stderr)
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn catalog_layers_ignore_cwd_roots_when_home_is_unavailable() {
        with_isolated_catalog_home(
            "catalog_layers_ignore_cwd_roots_when_home_is_unavailable",
            |inputs, root, has_home| {
                let layers = resolve_catalog_layers(&inputs, "swe-head");
                let tiers: Vec<_> = layers.iter().map(|layer| layer.tier).collect();
                if has_home {
                    assert_eq!(
                        tiers,
                        vec![
                            CatalogTier::Registry,
                            CatalogTier::Global,
                            CatalogTier::Workspace,
                            CatalogTier::Project,
                            CatalogTier::Agent,
                        ]
                    );
                    assert_eq!(
                        layers[0].root,
                        CatalogLayerRoot::Filesystem(root.join(prefrontal_core::module_name!(
                            ".local/share/cortexkit/",
                            "/personas/registry/swe-head"
                        )))
                    );
                } else {
                    assert_eq!(tiers, vec![CatalogTier::Project]);
                    assert_eq!(
                        layers[0].root,
                        CatalogLayerRoot::Filesystem(root.join(".cortexkit/personas/swe-head"))
                    );
                    let without_project = CatalogRootInputs {
                        project_root: None,
                        ..inputs.clone()
                    };
                    let layers = resolve_catalog_layers(&without_project, "swe-head");
                    assert!(layers.is_empty());
                }
                for (role, tier) in [
                    ("registry-only", CatalogTier::Registry),
                    ("global-only", CatalogTier::Global),
                    ("workspace-only", CatalogTier::Workspace),
                    ("agent-only", CatalogTier::Agent),
                ] {
                    let layers = resolve_catalog_layers(&inputs, role);
                    if has_home {
                        assert_eq!(layers.len(), 1, "{role}");
                        assert_eq!(layers[0].tier, tier, "{role}");
                    } else {
                        assert!(layers.is_empty(), "{role}: {layers:?}");
                    }
                }
                let project = resolve_catalog_layers(&inputs, "project-only");
                assert_eq!(project.len(), 1);
                assert_eq!(project[0].tier, CatalogTier::Project);
            },
        );
    }

    #[test]
    fn staged_roles_ignore_cwd_roots_when_home_is_unavailable() {
        with_isolated_catalog_home(
            "staged_roles_ignore_cwd_roots_when_home_is_unavailable",
            |inputs, _, has_home| {
                let expected = if has_home {
                    BTreeSet::from([
                        "swe-head".to_string(),
                        "registry-only".to_string(),
                        "global-only".to_string(),
                        "workspace-only".to_string(),
                        "agent-only".to_string(),
                        "project-only".to_string(),
                    ])
                } else {
                    BTreeSet::from(["swe-head".to_string(), "project-only".to_string()])
                };
                assert_eq!(discover_staged_roles(&inputs), expected);
                if !has_home {
                    let without_project = CatalogRootInputs {
                        project_root: None,
                        ..inputs
                    };
                    assert!(discover_staged_roles(&without_project).is_empty());
                }
            },
        );
    }
}
