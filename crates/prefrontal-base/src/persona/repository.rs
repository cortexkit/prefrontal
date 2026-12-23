//! Layered persona bundle discovery.
//!
//! Personas mirror the knowhow skill layers: `<project>/.cortexkit/personas/`
//! > `~/.cortexkit/personas/` > `~/.agents/personas/`, discovered as
//! > `<id>/PERSONA.md` bundles and re-read on every load request so an operator
//! > can add or override a persona without restarting the module.
//!
//! Precedence is decided at the DIRECTORY level: the first layer containing a
//! directory for an id reserves that id before parsing. If the winning bundle
//! is malformed it is reported and EXCLUDED: a valid lower-precedence copy is
//! never exposed in its place, because silently seating the shadowed copy
//! would hand out a persona the operator believed they had replaced.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use super::manifest::{
    failure_class, is_valid_persona_id, parse_manifest, split_frontmatter, ManifestFailure,
    PersonaManifest, ToolCatalog,
};
use super::prompt::{parse_prompt_filename, PromptSelector};

/// One persona source layer, ordered by precedence in the layer list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaLayer {
    pub directory: PathBuf,
    /// Stable origin label: `project`, `user`, or `shared` for the default
    /// layers; tests and future remote sources may use their own labels.
    pub origin: String,
}

/// A fully validated persona bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaBundle {
    pub id: String,
    /// Origin label of the winning layer.
    pub layer: String,
    /// The bundle directory on disk.
    pub root: PathBuf,
    pub manifest: PersonaManifest,
    /// The `PERSONA.md` body: the base/generic fallback prompt.
    pub base_prompt: String,
    /// Typed prompt sidecars, sorted by selector for deterministic order.
    pub prompt_variants: Vec<(PromptSelector, String)>,
}

/// One excluded persona: the id, where the winning bundle lives, and why it
/// failed. `failure_class` is a stable machine string from
/// [`failure_class`](super::manifest::failure_class).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaLoadError {
    pub persona_id: String,
    pub layer: String,
    pub source_path: PathBuf,
    pub failure_class: String,
    pub message: String,
}

/// The result of one load request: valid personas plus a named error for each
/// excluded id. Failures are isolated per persona: one malformed bundle never
/// hides its siblings.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersonaLoadReport {
    /// Valid personas, sorted by id.
    pub personas: Vec<PersonaBundle>,
    /// Excluded personas in discovery order.
    pub errors: Vec<PersonaLoadError>,
}

impl PersonaLoadReport {
    pub fn persona(&self, id: &str) -> Option<&PersonaBundle> {
        self.personas.iter().find(|bundle| bundle.id == id)
    }

    pub fn error_for(&self, id: &str) -> Option<&PersonaLoadError> {
        self.errors.iter().find(|error| error.persona_id == id)
    }
}

/// Load every persona visible through `layers`, reading the filesystem fresh
/// (no caching: reload-on-request is the freshness contract). `catalog` is
/// the host-supplied permission catalog used to validate declared tools.
pub fn load_personas(layers: &[PersonaLayer], catalog: Option<&ToolCatalog>) -> PersonaLoadReport {
    let mut reserved: BTreeSet<String> = BTreeSet::new();
    let mut personas: Vec<PersonaBundle> = Vec::new();
    let mut errors: Vec<PersonaLoadError> = Vec::new();

    for layer in layers {
        let entries = match std::fs::read_dir(&layer.directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN persona: cannot read layer {}: {error}",
                    layer.directory.display()
                );
                continue;
            }
        };
        let mut roots = entries
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| path.is_dir())
            .collect::<Vec<_>>();
        roots.sort();
        for root in roots {
            let Some(id) = root.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            // Dot-directories (VCS metadata, editor droppings) are never
            // persona bundles; they are skipped without reserving an id.
            if id.starts_with('.') {
                continue;
            }
            // Winning-layer reservation happens BEFORE parsing: once a higher
            // layer owns this id, lower layers never contribute, even when the
            // winner turns out to be malformed.
            if !reserved.insert(id.to_string()) {
                continue;
            }
            match load_bundle(&root, id, &layer.origin, catalog) {
                Ok(bundle) => personas.push(bundle),
                Err(failure) => errors.push(PersonaLoadError {
                    persona_id: id.to_string(),
                    layer: layer.origin.clone(),
                    source_path: root.clone(),
                    failure_class: failure.failure_class.to_string(),
                    message: failure.message,
                }),
            }
        }
    }

    personas.sort_by(|a, b| a.id.cmp(&b.id));
    PersonaLoadReport { personas, errors }
}

fn load_bundle(
    root: &Path,
    id: &str,
    layer: &str,
    catalog: Option<&ToolCatalog>,
) -> Result<PersonaBundle, ManifestFailure> {
    if !is_valid_persona_id(id) {
        return Err(ManifestFailure::new(
            failure_class::PERSONA_ID_INVALID,
            format!("`{id}` does not match ^[a-z0-9][a-z0-9._-]{{0,127}}$"),
        ));
    }

    let manifest_path = root.join("PERSONA.md");
    let content = match std::fs::read_to_string(&manifest_path) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(ManifestFailure::new(
                failure_class::MANIFEST_MISSING,
                format!("{} does not exist", manifest_path.display()),
            ));
        }
        Err(error) => {
            return Err(ManifestFailure::new(
                failure_class::MANIFEST_UNREADABLE,
                format!("cannot read {}: {error}", manifest_path.display()),
            ));
        }
    };

    let (frontmatter, base_prompt) = split_frontmatter(&content)?;
    let manifest = parse_manifest(&frontmatter, id, catalog)?;
    if base_prompt.trim().is_empty() {
        return Err(ManifestFailure::new(
            failure_class::EMPTY_PROMPT,
            "PERSONA.md body must contain at least one non-whitespace character",
        ));
    }

    let prompt_variants = load_prompt_variants(root)?;

    Ok(PersonaBundle {
        id: id.to_string(),
        layer: layer.to_string(),
        root: root.to_path_buf(),
        manifest,
        base_prompt,
        prompt_variants,
    })
}

fn load_prompt_variants(root: &Path) -> Result<Vec<(PromptSelector, String)>, ManifestFailure> {
    let entries = std::fs::read_dir(root).map_err(|error| {
        ManifestFailure::new(
            failure_class::MANIFEST_UNREADABLE,
            format!("cannot read bundle directory {}: {error}", root.display()),
        )
    })?;
    let mut files = entries
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.is_file())
        .collect::<Vec<_>>();
    files.sort();

    let mut variants: Vec<(PromptSelector, String)> = Vec::new();
    for path in files {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name == "PERSONA.md" {
            continue;
        }
        let Some(parsed) = parse_prompt_filename(name) else {
            // Not in the prompt namespace (README, notes, …): ignored.
            continue;
        };
        let selector = parsed?;
        // Two filenames normalizing to the same typed selector are ambiguous:
        // resolution could not pick between them deterministically.
        if variants.iter().any(|(existing, _)| existing == &selector) {
            return Err(ManifestFailure::new(
                failure_class::DUPLICATE_PROMPT_VARIANT,
                format!("`{name}` duplicates prompt selector `{}`", selector.label()),
            ));
        }
        let content = std::fs::read_to_string(&path).map_err(|error| {
            ManifestFailure::new(
                failure_class::PROMPT_VARIANT_UNREADABLE,
                format!("cannot read {}: {error}", path.display()),
            )
        })?;
        variants.push((selector, content));
    }
    variants.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(variants)
}
