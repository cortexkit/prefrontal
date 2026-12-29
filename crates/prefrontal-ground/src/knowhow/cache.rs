//! Reconcile stored vectors with the local skill catalog.

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use prefrontal_core_store::knowhow_vectors::{Piece, PieceKind, VectorUses};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use sha2::{Digest, Sha256};

use super::provider::ModelIdentity;
use super::{
    load_catalog_for_search, online_catalog, pieces, read_bundle, source_directories, CatalogEntry,
    Skill, SkillSourceDirectory,
};

pub struct CachedCatalog {
    pub entries: Vec<Skill>,
    pub vectors: Vec<CurrentVector>,
    pub missing: Vec<PreparedPiece>,
    /// The generated vectors among `vectors`. Mark them as used once the search
    /// is answered, to keep them out of the unused-vector sweep.
    pub used: VectorUses,
}

/// A vector for the winning skill, its current text and the requested model.
pub struct CurrentVector {
    pub skill_id: String,
    pub kind: PieceKind,
    pub values: Vec<f32>,
}

/// Text ready to send to the provider. The identity and input limit stay with
/// the piece so a reply cannot be saved under a newly selected model.
#[derive(Clone)]
pub struct PreparedPiece {
    version: PieceVersion,
    text: String,
    model: Arc<CacheModel>,
}

/// The input before any provider-specific corrective cut.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct PieceVersion {
    directory: PathBuf,
    skill_id: String,
    kind: PieceKind,
    text_sha256: [u8; 32],
    generated: bool,
    file_root: Option<PathBuf>,
}

struct CacheModel {
    key: String,
    max_input_tokens: NonZeroUsize,
}

impl PreparedPiece {
    pub fn key(&self) -> Piece<'_> {
        self.version.key()
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn text_sha256(&self) -> &[u8; 32] {
        &self.version.text_sha256
    }

    pub(super) fn version(&self) -> &PieceVersion {
        &self.version
    }

    /// Save a reply only if the text prepared for this piece still has the
    /// same hash. Read the original bundle, not the current winner by id.
    pub fn save_if_current(
        &self,
        store: &AlfonsoCoreStore,
        vector: &[f32],
    ) -> Result<bool, CoreStoreError> {
        let Some(hash) = self.validated_hash(self.text.len()) else {
            return Ok(false);
        };
        self.save_validated_vector(store, &hash, vector)?;
        Ok(true)
    }

    pub(super) fn save_validated_vector(
        &self,
        store: &AlfonsoCoreStore,
        hash: &[u8; 32],
        vector: &[f32],
    ) -> Result<(), CoreStoreError> {
        store.knowhow_save_vector(self.key(), &self.model.key, hash, vector)
    }

    pub(super) fn validated_hash(&self, submitted_bytes: usize) -> Option<[u8; 32]> {
        let key = self.key();
        let Some(root) = &self.version.file_root else {
            // Metadata and generated pieces are addressed by their full text
            // hash. A different listing cannot overwrite this version.
            return self.text.get(..submitted_bytes).map(text_hash);
        };
        #[cfg(test)]
        {
            let pause = REVALIDATION_PAUSE.lock().unwrap().take();
            if let Some(pause) = pause {
                pause();
            }
        }
        let content = std::fs::read_to_string(root.join("SKILL.md")).ok()?;
        let (skill, _) = read_bundle(key.skill_id, "", &content, root.clone()).ok()?;
        let text = pieces::text(&skill, key.kind, self.model.max_input_tokens);
        if &text_hash(&text) != self.text_sha256() {
            return None;
        }
        // The whole version must still match, even if an edit kept the retry's prefix.
        text.get(..submitted_bytes).map(text_hash)
    }
}

#[cfg(test)]
static REVALIDATION_PAUSE: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
pub(super) fn pause_next_revalidation(pause: impl FnOnce() + Send + 'static) {
    *REVALIDATION_PAUSE.lock().unwrap() = Some(Box::new(pause));
}

impl PieceVersion {
    pub(super) fn new(entry: &CatalogEntry, kind: PieceKind, text: &str) -> Self {
        let text_sha256 = text_hash(text);
        let qualified = crate::skill_inventory::is_row_id_key(&entry.skill.id);
        let generated = entry.skill.source == super::TOOL_SKILL_SOURCE
            || entry.skill.source == online_catalog::SOURCE
            || qualified;
        // This is a cache key, not a filesystem path. The file-source scan
        // never prunes generated pieces when one caller can't see them.
        let directory = if generated {
            Path::new(GENERATED_ROOT).join(URL_SAFE_NO_PAD.encode(text_sha256))
        } else {
            entry.directory.clone()
        };
        Self {
            directory,
            skill_id: entry.skill.id.clone(),
            kind,
            text_sha256,
            generated,
            file_root: if qualified {
                // Without a name in the file, the title or the description can
                // come from the skill's package, so the file alone can't
                // reproduce this text. The text hash in the key is enough.
                (!entry.skill.root.as_os_str().is_empty() && entry.skill.name.is_some())
                    .then(|| entry.skill.root.clone())
            } else {
                (!generated).then(|| entry.directory.join(&entry.skill.id))
            },
        }
    }

    fn key(&self) -> Piece<'_> {
        Piece {
            directory: &self.directory,
            skill_id: &self.skill_id,
            kind: self.kind,
        }
    }
}

impl CacheModel {
    fn new(identity: &ModelIdentity, max_input_tokens: NonZeroUsize) -> Self {
        Self {
            key: serde_json::to_string(identity).expect("model identity contains only JSON values"),
            max_input_tokens,
        }
    }
}

pub(super) fn bind_bootstrap_piece(
    entry: &CatalogEntry,
    text: String,
    identity: &ModelIdentity,
    max_input_tokens: NonZeroUsize,
) -> PreparedPiece {
    PreparedPiece {
        version: PieceVersion::new(entry, PieceKind::TitleAndSummary, &text),
        text,
        model: Arc::new(CacheModel::new(identity, max_input_tokens)),
    }
}

/// Call only when semantic ranking is enabled and the provider settings permit
/// vector work. This may delete missing pieces; words-only searches must use
/// [`super::prepare_search`] instead.
pub fn load_cached_catalog(
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    identity: &ModelIdentity,
    max_input_tokens: NonZeroUsize,
) -> Result<CachedCatalog, CoreStoreError> {
    load_with_tools(
        store,
        source_directories(project_root),
        &[],
        identity,
        max_input_tokens,
        |_| None,
    )
}

#[cfg(test)]
fn load_from_sources(
    store: &AlfonsoCoreStore,
    sources: impl IntoIterator<Item = SkillSourceDirectory>,
    identity: &ModelIdentity,
    max_input_tokens: NonZeroUsize,
    cut_length: impl Fn(&PieceVersion) -> Option<usize>,
) -> Result<CachedCatalog, CoreStoreError> {
    load_with_tools(store, sources, &[], identity, max_input_tokens, cut_length)
}

pub(super) fn load_with_tools(
    store: &AlfonsoCoreStore,
    sources: impl IntoIterator<Item = SkillSourceDirectory>,
    tool_skills: &[Skill],
    identity: &ModelIdentity,
    max_input_tokens: NonZeroUsize,
    cut_length: impl Fn(&PieceVersion) -> Option<usize>,
) -> Result<CachedCatalog, CoreStoreError> {
    let entries = load_catalog_for_search(sources, tool_skills, |directory, skills| {
        prune_missing(store, directory, skills)
    })?;
    load_entries(store, entries, identity, max_input_tokens, cut_length)
}

pub(super) fn load_entries(
    store: &AlfonsoCoreStore,
    entries: Vec<CatalogEntry>,
    identity: &ModelIdentity,
    max_input_tokens: NonZeroUsize,
    cut_length: impl Fn(&PieceVersion) -> Option<usize>,
) -> Result<CachedCatalog, CoreStoreError> {
    let model = Arc::new(CacheModel::new(identity, max_input_tokens));
    let mut catalog = CachedCatalog {
        entries: Vec::with_capacity(entries.len()),
        vectors: Vec::new(),
        missing: Vec::new(),
        used: VectorUses::default(),
    };
    for entry in entries {
        let skill = &entry.skill;
        for kind in pieces::KINDS {
            if kind == PieceKind::WholeSkill
                && (crate::skill_inventory::is_row_id_key(&skill.id)
                    || skill.source == online_catalog::SOURCE)
                && skill.root.as_os_str().is_empty()
            {
                continue;
            }
            let text = pieces::text(skill, kind, max_input_tokens);
            let version = PieceVersion::new(&entry, kind, &text);
            let submitted_hash = cut_length(&version)
                .and_then(|bytes| text.get(..bytes))
                .map_or(version.text_sha256, text_hash);
            if let Some(values) =
                store.knowhow_read_vector(version.key(), &model.key, &submitted_hash)?
            {
                if version.generated {
                    catalog.used.add(version.key(), &model.key);
                }
                catalog.vectors.push(CurrentVector {
                    skill_id: skill.id.clone(),
                    kind,
                    values,
                });
            } else {
                catalog.missing.push(PreparedPiece {
                    version,
                    text,
                    model: Arc::clone(&model),
                });
            }
        }
        catalog.entries.push(entry.skill);
    }
    Ok(catalog)
}

fn prune_missing(
    store: &AlfonsoCoreStore,
    directory: &Path,
    skills: &[Skill],
) -> Result<(), CoreStoreError> {
    // Both piece kinds exist for every skill. Test against this directory's
    // scan, where even a skill shadowed by another directory is still present.
    let present: HashSet<_> = skills.iter().map(|skill| skill.id.as_str()).collect();
    for piece in store.knowhow_list_pieces(directory)? {
        if !present.contains(piece.skill_id.as_str()) {
            store.knowhow_delete_piece(Piece {
                directory,
                skill_id: &piece.skill_id,
                kind: piece.kind,
            })?;
        }
    }
    Ok(())
}

fn text_hash(text: &str) -> [u8; 32] {
    Sha256::digest(text.as_bytes()).into()
}

/// Generated tool-skill pieces are stored under this directory key, one
/// subdirectory per text hash. It is a cache key, not a filesystem path.
const GENERATED_ROOT: &str = "knowhow-generated-tool";

/// A generated vector unused this long belongs to a tool-skill text no head
/// shows any more (a provider release or a plan change replaced it).
const GENERATED_UNUSED_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;
const GENERATED_SWEEP_LIMIT: usize = 256;

/// Delete a bounded batch of generated tool-skill vectors unused for thirty
/// days. File-skill pieces are pruned by their directory scans instead.
pub fn prune_unused_generated(store: &AlfonsoCoreStore, now: i64) -> Result<usize, CoreStoreError> {
    store.knowhow_sweep_unused(
        Path::new(GENERATED_ROOT),
        now.saturating_sub(GENERATED_UNUSED_RETENTION_MS),
        GENERATED_SWEEP_LIMIT,
    )
}

#[cfg(test)]
mod tests;
