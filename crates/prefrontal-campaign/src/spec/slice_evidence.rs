//! Frozen campaign evidence carried across the worker's repository fence.
//!
//! A slice worker reads only its own worktree, so the bytes the reviewed spec
//! leans on are copied into it before launch. Two sources feed that copy:
//! - the campaign's frozen evidence pack (front matter `evidence.include`,
//!   frozen at the campaign's pinned revision, registered sibling roots and
//!   `path:START-END` excerpts included), all of it;
//! - paths the reviewed spec explicitly attaches to a commit SHA, read
//!   from the named registered root at exactly that revision through Git's
//!   object store, never from any working tree.
//!
//! Mint freezes cited bytes and refuses unresolved evidence. Campaigns minted
//! before that rule resolve citations again at each launch; any gaps they still
//! have are listed in the manifest rather than refused. Fixing their citations
//! would mean re-running the spec review and minting a new plan, which cancels
//! the slices already under way, so refusing at launch would strand them.
//!
//! A backticked path is pinned only by an attached revision: `REPO@COMMIT:PATH`
//! in one span, a following "at [REPO] commit COMMIT", "at COMMIT" or "at REPO@COMMIT", or
//! a lead-in ending with a colon such as "pinned at commons commit COMMIT:".
//! A colon pins paths later on that line and the list items directly below a
//! lead-in line ending with the colon. Bare hashes and nearby prose do not pin
//! paths. A standalone `REPO at FULL_SHA: PATH` line also pins its path without
//! backticks. Front-matter `evidence.include` is the separate frozen pack input.

use crate::consult::evidence_images::attachment_bytes;
use crate::consult::runtime::parse_evidence_includes;
use prefrontal_base::projects_consumer::SharedProjectsConsumer;
use prefrontal_base::revision_token::is_commit_id;
use prefrontal_base::worktree::carried_paths::SPACED_PATH_OMISSION_REASON;
use prefrontal_core::campaign::spec::{SpecDocument, SpecSlicePlan};
use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::consult::{evidence_record_to_unit, store::ConsultStore};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
mod frozen_tests;
mod reviewed;

pub const EVIDENCE_FOLDER: &str = ".cortexkit/prefrontal/evidence/slice";
pub const BRIEF_NOTICE: &str = "Frozen cited evidence: .cortexkit/prefrontal/evidence/slice/manifest.json (relative to your worktree). Read-only copies of the campaign's frozen evidence, including foreign repositories, and of every path the reviewed spec cites at a pinned commit or tag; the manifest names each source root, revision, path, range and sha256. Read these copies, never the source checkout. Excerpts retain the frozen pack's line numbers. References core could not hydrate are listed under `unresolved` with the reason; ask only about those.";
const FROZEN_INCLUDE_BRIEF_LIMIT: usize = 40;

/// Total bytes one slice's evidence folder may hold. It matches the campaign
/// pack's own intake ceiling, so a full pack always fits. A standalone pin
/// that would be cut fails evidence validation. For other citations, the file
/// is cut or omitted and the manifest records how many bytes were kept.
pub const SLICE_EVIDENCE_BYTE_CAP: u64 = 8 * 1024 * 1024;

/// Every Git read is an object-store read in a registered checkout; none of
/// them should take long, and a hung one must not hold the worker's launch.
const GIT_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct FrozenFile {
    pub path: String,
    pub bytes: Vec<u8>,
    pub provenance: Value,
}

impl FrozenFile {
    fn context_path(&self) -> String {
        format!("{EVIDENCE_FOLDER}/{}", self.path)
    }

    fn local_internal_doc(&self) -> Option<&String> {
        let include = self.provenance.get("frozenInclude")?;
        // A foreign document or an excerpt has no equivalent whole local file.
        (self.provenance["kind"] == "campaignInclude"
            && include["foreign"].is_null()
            && include["selection"]["excerpt"] != true
            && self.provenance["truncated"].is_null()
            && self.provenance["path"].as_str() == Some(self.path.as_str())
            && Path::new(&self.path)
                .parent()
                .is_some_and(|parent| parent.starts_with(prefrontal_base::internal_docs::ROOT))
            && prefrontal_base::worktree::is_safe_relative_path(&self.path))
        .then_some(&self.path)
    }
}

#[derive(Clone, Deserialize, Serialize)]
struct OmittedFile {
    path: String,
    provenance: Value,
}

impl From<FrozenFile> for OmittedFile {
    fn from(mut file: FrozenFile) -> Self {
        if let Some(fields) = file.provenance.as_object_mut() {
            fields.remove("sha256");
        }
        Self {
            path: file.path,
            provenance: file.provenance,
        }
    }
}

/// What one slice's evidence folder receives: the files, cap omissions, and
/// references that could not be hydrated with the reason for each.
pub struct SliceEvidence {
    pub files: Vec<FrozenFile>,
    omitted: Vec<OmittedFile>,
    pub unresolved: Vec<Value>,
    pub internal_docs: Vec<String>,
}

impl SliceEvidence {
    /// The source and checkout spellings covered by the frozen pack. Omitting a
    /// file at the pack's cap must not fall back to a live copy of its source.
    pub fn frozen_inputs(&self) -> BTreeSet<String> {
        let mut paths = BTreeSet::from([format!("{EVIDENCE_FOLDER}/manifest.json")]);
        for file in &self.files {
            paths.insert(file.context_path());
            paths.insert(
                file.provenance["path"]
                    .as_str()
                    .unwrap_or(&file.path)
                    .to_owned(),
            );
        }
        for file in &self.omitted {
            paths.insert(
                file.provenance["path"]
                    .as_str()
                    .unwrap_or(&file.path)
                    .to_owned(),
            );
        }
        paths
    }

    pub fn brief_frozen_includes(&self) -> String {
        use std::fmt::Write as _;

        let mut includes = self
            .files
            .iter()
            .filter(|file| file.provenance["kind"] == "campaignInclude")
            .peekable();
        if includes.peek().is_none() {
            return String::new();
        }
        let mut brief = String::from(
            "\n\nFiles the campaign froze for you (original path -> frozen copy in your checkout). A whole internal document is also at its original path, with the same frozen bytes:\n",
        );
        for file in includes.by_ref().take(FROZEN_INCLUDE_BRIEF_LIMIT) {
            let source = file.provenance["path"].as_str().unwrap_or(&file.path);
            let _ = writeln!(
                brief,
                "- source:{source:?} -> checkout:{:?}",
                file.context_path()
            );
        }
        let remaining = includes.count();
        if remaining > 0 {
            let _ = writeln!(
                brief,
                "{remaining} more frozen files are listed in `{EVIDENCE_FOLDER}/manifest.json`."
            );
        }
        brief
    }

    pub fn brief_internal_docs(&self) -> String {
        if self.internal_docs.is_empty() {
            return String::new();
        }
        format!(
            "\n\nInternal documents cited by the reviewed spec (core hydrates each available file into your worktree):\n{}\n",
            self.internal_docs
                .iter()
                .map(|path| format!("- {}", prefrontal_base::worktree::carried_paths::render_path(path)))
                .collect::<Vec<_>>()
                .join("\n")
        )
    }

    /// The brief's list of gaps, empty when everything was hydrated whole.
    pub fn brief_gaps(&self) -> String {
        let truncated = self
            .files
            .iter()
            .filter(|file| file.provenance.get("truncated").is_some())
            .collect::<Vec<_>>();
        if self.unresolved.is_empty() && truncated.is_empty() && self.omitted.is_empty() {
            return String::new();
        }
        let mut text = String::new();
        if !self.unresolved.is_empty() {
            text.push_str("\n\nUnresolved evidence references (core could not hydrate these; the evidence manifest lists them under `unresolved`). Ask about these only:\n");
            for entry in &self.unresolved {
                text.push_str(&format!(
                    "- {}: {}\n",
                    entry["reference"].as_str().unwrap_or("reference"),
                    entry["reason"].as_str().unwrap_or("unresolved")
                ));
            }
        }
        if !truncated.is_empty() || !self.omitted.is_empty() {
            text.push_str(&format!(
                "\nTruncated by the per-slice evidence cap of {SLICE_EVIDENCE_BYTE_CAP} bytes (the manifest names the original size and sha256):\n"
            ));
            for file in truncated {
                text.push_str(&format!("- {EVIDENCE_FOLDER}/{}\n", file.path));
            }
            for file in &self.omitted {
                text.push_str(&format!("- {} (omitted; no copy was written)\n", file.path));
            }
        }
        text
    }
}

pub use prefrontal_base::task_lifecycle::brief_validation::pinned_references::{
    extract_pinned_references, PinnedReference, Revision,
};
use prefrontal_base::task_lifecycle::brief_validation::pinned_references::{
    extract_pinned_references_with_prefixes, RefPrefixes,
};

/// The store-side half of a slice's evidence: the verified pack files, the
/// pack records with no frozen bytes, and the spec's pinned references.
pub struct SlicePlan {
    campaign_root: PathBuf,
    pack: Vec<FrozenFile>,
    unresolved: Vec<Value>,
    references: Vec<PinnedReference>,
    frozen_references: Option<Arc<reviewed::FrozenReferences>>,
    internal_docs: Vec<String>,
}

#[derive(Default)]
pub(super) struct DispatchEvidencePaths {
    pub local_reads: BTreeSet<String>,
    pub context: BTreeSet<String>,
}

/// Source paths in other repositories are not inputs to the integration tree.
pub(super) fn dispatch_read_paths(
    consult: &prefrontal_core::consult::types::ConsultRecord,
    campaign: &prefrontal_core::campaign::CampaignRecord,
    root: &Path,
) -> DispatchEvidencePaths {
    let mut paths = DispatchEvidencePaths::default();
    // The worker brief already reports unreadable evidence metadata when preparing the evidence pack.
    for record in parse_evidence_includes(consult)
        .unwrap_or_default()
        .into_iter()
        .filter(|record| record.is_frozen())
    {
        // An include deliberately frozen from an untracked file lives in the
        // evidence pack, not in any integration tree.
        if let Some(source) = record.foreign {
            paths.context.insert(source.original_path);
        } else if record
            .selection
            .as_ref()
            .is_some_and(|selection| selection.untracked)
        {
            paths.context.insert(record.path);
        } else {
            paths.local_reads.insert(record.path);
        }
    }
    if let Ok(document) = reviewed::load(&campaign.spec_document_json, campaign.spec_rounds_used) {
        if let Ok(Some(frozen)) = &document.frozen {
            let canonical_root = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
            // The project's folder can be a subfolder of the checkout at `root`; the
            // paths frozen from it still start at the top.
            let project =
                prefrontal_core::stored_path::resolve_stored_path(consult.repository_root());
            for file in &frozen.files {
                if let (Some(source), Some(path)) = (
                    file.provenance["sourceRoot"].as_str(),
                    file.provenance["path"].as_str(),
                ) {
                    let source = Path::new(source);
                    if source == root || source == canonical_root || source == project {
                        paths.local_reads.insert(path.to_owned());
                    } else {
                        paths
                            .context
                            .insert(source.join(path).to_string_lossy().into_owned());
                    }
                }
            }
        }
    }
    paths
}

/// Read the durable pack, not a live foreign checkout or a mutable gather cache.
/// Every frozen include travels: the campaign's evidence list is what the
/// reviewed spec was written against, whether or not a slice's brief repeats
/// each path. The pack's intake limit and the per-slice cap bound the bytes.
pub fn plan(store: &AlfonsoCoreStore, item_id: &str) -> Result<Option<SlicePlan>, String> {
    let Some((campaign_id, _, role)) = store
        .work_item_campaign(item_id)
        .map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    if crate::spec::slice_reports::slice_number(role.as_deref()).is_none() {
        return Ok(None);
    }
    let item = store
        .get_item(item_id)
        .map_err(|e| e.to_string())?
        .ok_or("slice item missing")?;
    campaign_plan(
        store,
        &campaign_id,
        vec![
            item.title.clone(),
            item.acceptance_criteria.unwrap_or_default(),
            item.description.unwrap_or_default(),
        ],
    )
    .map(Some)
}

fn campaign_plan(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
    texts: Vec<String>,
) -> Result<SlicePlan, String> {
    campaign_plan_with_fold(store, campaign_id, texts, None)
}

fn campaign_plan_with_fold(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
    texts: Vec<String>,
    fold: Option<(&SpecDocument, Option<&SpecSlicePlan>)>,
) -> Result<SlicePlan, String> {
    let campaign = store
        .get_campaign(campaign_id)
        .map_err(|e| e.to_string())?
        .ok_or("slice campaign missing")?;
    let consult = store
        .get_consult(campaign_id)
        .map_err(|e| e.to_string())?
        .ok_or("slice consult missing")?;
    let document = match fold {
        Some((document, _)) => Arc::new(reviewed::ReviewedDocument::from_value(
            serde_json::to_value(document).map_err(|e| format!("folded spec document: {e}"))?,
            campaign.spec_rounds_used,
        )),
        None => reviewed::load(&campaign.spec_document_json, campaign.spec_rounds_used)?,
    };
    let slice_plan = match fold {
        Some((_, plan)) => plan.cloned(),
        None => campaign
            .slice_plan_json
            .as_deref()
            .map(serde_json::from_str::<SpecSlicePlan>)
            .transpose()
            .map_err(|e| format!("slice plan: {e}"))?,
    };
    let output_fences = slice_plan
        .iter()
        .flat_map(|plan| &plan.slices)
        .flat_map(|slice| &slice.file_fence)
        .collect::<Vec<_>>();
    let campaign_root =
        prefrontal_core::stored_path::resolve_stored_path(consult.repository_root());
    let mut internal_docs = Vec::new();
    let cited_docs = resolve_context_paths(&document.cited_docs, &campaign_root);
    let mut unresolved = cited_docs.omitted.into_iter().map(|path| json!({
        "kind": "internalDoc",
        "reference": format!("{} cited by the reviewed spec", omitted_context_reference(&path)),
        "sourceRoot": campaign_root.to_string_lossy(),
        "path": path,
        "reason": SPACED_PATH_OMISSION_REASON,
    })).collect::<Vec<_>>();
    for doc in prefrontal_base::internal_docs::inspect_prompt_docs(
        &campaign_root,
        &cited_docs.paths.into_iter().collect::<Vec<_>>(),
    ) {
        let missing = matches!(
            doc.reason.as_deref(),
            Some("internal document does not exist" | "internal-docs root does not exist")
        );
        // A missing document owned by this plan is a future output, not an
        // evidence input. Existing files remain inputs; unsafe or unreadable
        // paths must still be reported.
        if missing
            && output_fences
                .iter()
                .any(|fence| fence_covers_internal_doc(fence, &doc.path))
        {
            continue;
        }
        internal_docs.push(doc.path.clone());
        if let Some(reason) = doc.reason {
            unresolved.push(json!({
                "kind": "internalDoc",
                "reference": format!("`{}` cited by the reviewed spec", doc.path),
                "sourceRoot": campaign_root.to_string_lossy(),
                "path": doc.path,
                "reason": reason,
            }));
        }
    }

    let frozen_references = document.frozen.clone()?;
    let references = if frozen_references.is_some() {
        Vec::new()
    } else {
        let ref_prefixes = RefPrefixes::new(&campaign_root);
        let mut references = texts
            .iter()
            .chain(&document.legacy_sections)
            .flat_map(|text| extract_pinned_references_with_prefixes(text, &ref_prefixes))
            .collect::<Vec<_>>();
        references.sort();
        references.dedup();
        references
    };

    let records = parse_evidence_includes(&consult)
        .map_err(|error| format!("slice evidence manifest: {}", error.message))?;
    let units = if records.is_empty() {
        Vec::new()
    } else {
        store
            .list_consult_include_evidence(campaign_id)
            .map_err(|e| e.to_string())?
            .iter()
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut pack = Vec::new();
    for record in records.into_iter().filter(|record| record.is_frozen()) {
        let path = record.path.as_str();
        let origin = record.foreign.as_ref();
        let source_path = origin.map_or(path, |source| &source.original_path);
        let root = origin.map_or_else(
            || consult.repository_root(),
            |source| source.repository.clone(),
        );
        let revision = origin
            .map(|source| source.head_sha.as_str())
            .or(consult.evidence_head_sha.as_deref());
        let bytes = units
            .iter()
            .find_map(|unit| attachment_bytes(&record, &unit.payload))
            .transpose()?;
        let Some(bytes) = bytes else {
            unresolved.push(json!({
                "kind": "campaignInclude", "reference": format!("`{source_path}` from the campaign evidence list"),
                "sourceRoot": root, "revision": revision, "path": source_path,
                "reason": "the campaign's frozen evidence pack holds no bytes for this include",
            }));
            continue;
        };
        let sha256 = sha256_hex(&bytes);
        if record.sha256 != sha256 || record.bytes != bytes.len() as u64 {
            return Err(format!(
                "frozen evidence is incomplete or corrupt: {source_path}"
            ));
        }
        pack.push(FrozenFile {
            path: path.into(), bytes,
            provenance: json!({"kind": "campaignInclude", "sourceRoot": root, "revision": revision, "path": source_path,
                "ranges": record.selection.as_ref().map(|selection| &selection.ranges), "sha256": sha256, "frozenInclude": record}),
        });
    }
    pack.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(SlicePlan {
        campaign_root,
        pack,
        unresolved,
        references,
        frozen_references,
        internal_docs,
    })
}

/// Freeze the reviewed document's citations and every slice's citations once,
/// before the graph is minted. The mint transaction stores these bytes with the
/// document so moving tags or a vanished sibling cannot change later launches.
pub async fn freeze_for_mint(
    store: &Arc<AlfonsoCoreStore>,
    consumer: &SharedProjectsConsumer,
    campaign_id: &str,
    slice_texts: Vec<String>,
) -> Result<String, CitationFailure> {
    let campaign = store
        .get_campaign(campaign_id)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "slice campaign missing".to_string())?;
    let plan = campaign_plan(store, campaign_id, slice_texts)?;
    let evidence = gather_plan(consumer, plan).await?;
    require_checked(&evidence)?;
    require_resolved(&evidence)?;
    let mut document: Value = serde_json::from_str(&campaign.spec_document_json)
        .map_err(|e| format!("slice spec document: {e}"))?;
    document["frozenSliceEvidence"] = reviewed::freeze(evidence, campaign.spec_rounds_used);
    serde_json::to_string(&document).map_err(|e| e.to_string().into())
}

/// Why a spec's citations weren't accepted.
#[derive(Debug)]
pub enum CitationFailure {
    /// Some citation is wrong; the text names each one.
    Unresolved(String),
    Unchecked(UncheckedCitations),
}

/// Citations that nobody could check, because the project registry or Git gave no
/// answer. They may all be right.
#[derive(Debug)]
pub struct UncheckedCitations {
    service: String,
    pub reason: String,
}

impl UncheckedCitations {
    /// What `work show` says while the campaign waits.
    pub(crate) fn wait_text(&self, since_ms: i64) -> String {
        let since = chrono::DateTime::from_timestamp_millis(since_ms)
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_else(|| since_ms.to_string());
        let Self { service, reason } = self;
        let citations = if service == GIT {
            "citations"
        } else {
            "citations of other repositories"
        };
        format!("Waiting for {service} since {since}: {citations} can't be checked ({reason}). The campaign resumes by itself.")
    }
}

impl From<String> for CitationFailure {
    fn from(message: String) -> Self {
        Self::Unresolved(message)
    }
}

impl std::fmt::Display for CitationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unresolved(message) => f.write_str(message),
            Self::Unchecked(unchecked) => write!(f, "{}", unchecked.reason),
        }
    }
}

/// Resolve citations in the proposed folded spec before accepting its round. The plan
/// also contributes acceptance text and identifies internal documents it will
/// create, so those future outputs are not mistaken for missing evidence inputs.
pub async fn validate_fold(
    store: &Arc<AlfonsoCoreStore>,
    consumer: &SharedProjectsConsumer,
    campaign_id: &str,
    document: &SpecDocument,
    slice_plan: Option<&SpecSlicePlan>,
) -> Result<(), CitationFailure> {
    let slice_texts = slice_plan
        .into_iter()
        .flat_map(|plan| plan.slices.iter())
        .flat_map(|slice| {
            std::iter::once(slice.id.clone()).chain(slice.acceptance_criteria.iter().cloned())
        })
        .collect();
    let plan = campaign_plan_with_fold(
        store,
        campaign_id,
        slice_texts,
        Some((document, slice_plan)),
    )?;
    let evidence = gather_plan(consumer, plan).await?;
    require_checked(&evidence)?;
    if evidence.unresolved.is_empty() {
        Ok(())
    } else {
        Err(CitationFailure::Unresolved(format!(
            "Some citations in the folded spec don't resolve. Reword or remove each one. A path pinned to a moving ref such as main or HEAD, or to a revision that doesn't exist, can't be checked: {}",
            unresolved_details(&evidence)
        )))
    }
}

pub(crate) async fn preflight_standalone_pins(
    consumer: &SharedProjectsConsumer,
    root: &Path,
    sections: &BTreeMap<String, String>,
    includes: &[crate::consult::service_items::FrozenEvidenceInclude],
) -> String {
    use crate::spec::SPEC_REFIRE_RULINGS_SECTION;

    let ref_prefixes = RefPrefixes::new(root);
    let references: BTreeSet<_> = sections
        .iter()
        .filter(|(section, _)| spec_section_key(section) != SPEC_REFIRE_RULINGS_SECTION)
        .flat_map(|(_, text)| extract_pinned_references_with_prefixes(text, &ref_prefixes))
        .collect();
    let standalone: BTreeSet<_> = references
        .iter()
        .filter(|reference| reference.standalone)
        .map(PinnedReference::describe)
        .collect();
    if standalone.is_empty() {
        return String::new();
    }
    // At mint, frozen non-image includes fill the slice budget before citations.
    let used = includes
        .iter()
        .filter(|include| {
            let record = &include.record;
            let path = record
                .foreign
                .as_ref()
                .map_or(&record.path, |source| &source.original_path);
            record.is_text() && refused_secret(path).is_none()
        })
        .map(|include| include.bytes.len() as u64)
        .sum::<u64>()
        .min(SLICE_EVIDENCE_BYTE_CAP);
    let plan = SlicePlan {
        campaign_root: root.to_path_buf(),
        references: references.into_iter().collect(),
        pack: Vec::new(),
        unresolved: Vec::new(),
        frozen_references: None,
        internal_docs: Vec::new(),
    };
    match gather_plan_with_used(consumer, plan, used).await {
        Ok(mut evidence) => {
            // A citation nobody could check yet is no gap to fix; mint waits for it.
            evidence.unresolved.retain(|entry| {
                entry["unchecked"].is_null()
                    && entry["reference"]
                        .as_str()
                        .is_some_and(|pin| standalone.contains(pin))
            });
            unresolved_details(&evidence)
        }
        Err(error) => format!(
            "{}: {error}",
            standalone.into_iter().collect::<Vec<_>>().join(", ")
        ),
    }
}

/// While some citation is unchecked, the wrong ones can't all be named yet, so the
/// wait comes first.
fn require_checked(evidence: &SliceEvidence) -> Result<(), CitationFailure> {
    let unchecked = evidence.unresolved.iter().find_map(|entry| {
        Some(UncheckedCitations {
            service: entry["unchecked"].as_str()?.to_owned(),
            reason: entry["reason"].as_str().unwrap_or("no answer").to_owned(),
        })
    });
    unchecked.map_or(Ok(()), |unchecked| {
        Err(CitationFailure::Unchecked(unchecked))
    })
}

fn require_resolved(evidence: &SliceEvidence) -> Result<(), String> {
    if evidence.unresolved.is_empty() {
        return Ok(());
    }
    Err(format!(
        "Spec evidence couldn't be resolved, so nothing was minted or launched. Fix or remove each citation, then refire: {}",
        unresolved_details(evidence)
    ))
}

fn unresolved_details(evidence: &SliceEvidence) -> String {
    evidence
        .unresolved
        .iter()
        .map(|entry| {
            format!(
                "{}: {}",
                entry["reference"].as_str().unwrap_or("evidence entry"),
                entry["reason"].as_str().unwrap_or("unresolved")
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// Placeholders and globs describe a family of paths, not a concrete citation.
pub fn is_path_pattern(path: &str) -> bool {
    path.contains(['*', '?']) || has_enclosed(path, &[('<', '>'), ('{', '}'), ('[', ']')])
}

/// A named placeholder such as `<version>` or `{crate}`: a path still to be named,
/// never a citation of existing files. A glob is not one: it stands for files that
/// exist, so the spec's fence checks still read it.
pub fn is_path_placeholder(path: &str) -> bool {
    has_enclosed(path, &[('<', '>'), ('{', '}')])
}

fn has_enclosed(path: &str, pairs: &[(char, char)]) -> bool {
    pairs.iter().any(|&(open, close)| {
        path.split(open)
            .skip(1)
            .any(|tail| tail.find(close).is_some_and(|end| end > 0))
    })
}

fn cited_internal_docs(document: &Value) -> Vec<ContextPathCandidate> {
    context_path_candidates(
        document["sections"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(section, _)| !is_ruling_section(section))
            .filter_map(|(_, text)| text.as_str()),
        &[prefrontal_base::internal_docs::ROOT],
        None,
    )
}

pub(super) struct ContextPathCandidate {
    path: String,
    lookahead: Option<String>,
}

fn context_path_candidates<'a>(
    texts: impl IntoIterator<Item = &'a str>,
    roots: &[&str],
    checkout: Option<&Path>,
) -> Vec<ContextPathCandidate> {
    use prefrontal_base::worktree::carried_paths::{prompt_words, quoted_literal_path};
    let roots: Vec<_> = roots.iter().map(|root| format!("{root}/")).collect();
    texts
        .into_iter()
        .flat_map(prompt_words)
        // A placeholder's closing bracket may be stripped as wrapping punctuation.
        .filter(|word| {
            !roots.iter().any(|root| {
                word.text
                    .find(root)
                    .is_some_and(|start| is_path_pattern(&word.text[start..]))
            })
        })
        .flat_map(|word| {
            let tokens = if word.quoted_space {
                quoted_literal_path(word.text)
                    .then(|| word.text.to_owned())
                    .into_iter()
                    .collect()
            } else {
                crate::consult::named_paths::prompt_tokens(word.text)
            };
            tokens
                .into_iter()
                .map(move |token| (token, word.path_prefix(), word.path_lookahead()))
        })
        .filter_map(|(token, prefix, following)| {
            let lookahead = (prefix == Some(token.as_str())).then(|| following.to_owned());
            let path = token
                .split(':')
                .next()
                .unwrap_or(&token)
                .trim_start_matches("./");
            let path = if Path::new(path).is_absolute() {
                Path::new(path).strip_prefix(checkout?).ok()?.to_str()?
            } else {
                path
            };
            let path = prefrontal_process::git_relative_key(path);
            (!is_path_pattern(&path)
                && roots.iter().any(|root| path.starts_with(root))
                && prefrontal_base::worktree::is_safe_relative_path(&path)
                && Path::new(path.as_ref())
                    .components()
                    .all(|part| matches!(part, std::path::Component::Normal(_))))
            .then(|| ContextPathCandidate {
                path: path.into_owned(),
                lookahead,
            })
        })
        .collect()
}

#[derive(Default)]
struct ResolvedContextPaths {
    paths: BTreeSet<String>,
    omitted: BTreeSet<String>,
}

fn resolve_context_paths(
    candidates: &[ContextPathCandidate],
    checkout: &Path,
) -> ResolvedContextPaths {
    use prefrontal_base::worktree::carried_paths::{resolve_spaced_path, SpacedPath};
    let mut resolved = ResolvedContextPaths::default();
    for candidate in candidates {
        if let Some(following) = &candidate.lookahead {
            match resolve_spaced_path(checkout, &candidate.path, following) {
                SpacedPath::Exact(len) => {
                    resolved
                        .paths
                        .insert(format!("{}{}", candidate.path, &following[..len]));
                    continue;
                }
                SpacedPath::Omitted(_) => {
                    resolved.omitted.insert(candidate.path.clone());
                    continue;
                }
                SpacedPath::Unchanged => {}
            }
        }
        resolved.paths.insert(candidate.path.clone());
    }
    resolved
}

fn cited_context_paths<'a>(
    texts: impl IntoIterator<Item = &'a str>,
    roots: &[&str],
    checkout: &Path,
) -> ResolvedContextPaths {
    resolve_context_paths(
        &context_path_candidates(texts, roots, Some(checkout)),
        checkout,
    )
}

fn omitted_context_reference(path: &str) -> String {
    // The final prompt is parsed again for hydration. Label the omitted path
    // so the diagnostic cannot become a citation to an existing directory.
    format!("path={path}")
}

/// Name supplementary files in the final launch prompt so they share the brief's
/// normal worktree hydration, including its file checks and copy limits.
pub fn dispatch_context_notice<'a>(
    checkout: &Path,
    brief: &str,
    spec_context: impl IntoIterator<Item = &'a str>,
    output_fences: impl IntoIterator<Item = &'a str>,
) -> String {
    let roots = prefrontal_base::internal_docs::CARRIED_ROOTS;
    let brief_paths = cited_context_paths([brief], roots, checkout);
    let spec_paths = cited_context_paths(spec_context, roots, checkout);
    let output_fences: Vec<_> = output_fences.into_iter().collect();
    let mut inputs = Vec::new();
    let mut skipped = brief_paths
        .omitted
        .union(&spec_paths.omitted)
        .map(|path| {
            prefrontal_base::worktree::HydrationOmission::new(
                omitted_context_reference(path),
                None,
                SPACED_PATH_OMISSION_REASON,
            )
        })
        .collect::<Vec<_>>();
    for path in brief_paths
        .paths
        .union(&spec_paths.paths)
        .filter(|path| !path.ends_with('/'))
    {
        match checkout.join(path).symlink_metadata() {
            Ok(metadata) if metadata.is_dir() => continue,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !output_fences
                    .iter()
                    .any(|fence| fence_covers_internal_doc(fence, path))
                {
                    skipped.push(prefrontal_base::worktree::HydrationOmission::new(
                        path,
                        None,
                        "named in the spec, but not in the repository",
                    ));
                }
            }
            _ if !brief_paths.paths.contains(path) => inputs.push(format!(
                "- {}",
                prefrontal_base::worktree::carried_paths::render_path(path)
            )),
            _ => {}
        }
    }
    let mut notice = String::new();
    if !inputs.is_empty() {
        notice.push_str(&format!(
            "\n\nThe campaign's spec names these files, so they were copied into your checkout too:\n{}\n",
            inputs.join("\n")
        ));
    }
    if !skipped.is_empty() {
        notice.push_str(&format!(
            "\n\nThe spec also names these files, but they could not be copied. If you need one, ask your parent:\n{}\n",
            prefrontal_base::worktree::render_hydration_omissions(&skipped)
        ));
    }
    notice
}

fn fence_covers_internal_doc(fence: &str, path: &str) -> bool {
    let fence = fence.trim().trim_start_matches("./");
    let directory = fence
        .strip_suffix("/**")
        .or_else(|| fence.strip_suffix('/'));
    match directory {
        Some(directory) => path
            .strip_prefix(directory)
            .is_some_and(|suffix| suffix.starts_with('/')),
        None => path == fence,
    }
}

/// Everything a slice's evidence folder receives. Registry questions are
/// asked here; Git reads run on a blocking thread.
pub async fn gather(
    store: &Arc<AlfonsoCoreStore>,
    consumer: &SharedProjectsConsumer,
    item_id: &str,
) -> Result<Option<SliceEvidence>, String> {
    let Some(plan) = plan(store.as_ref(), item_id)? else {
        return Ok(None);
    };
    gather_plan(consumer, plan).await.map(Some)
}

async fn gather_plan(
    consumer: &SharedProjectsConsumer,
    plan: SlicePlan,
) -> Result<SliceEvidence, String> {
    gather_plan_with_used(consumer, plan, 0).await
}

async fn gather_plan_with_used(
    consumer: &SharedProjectsConsumer,
    plan: SlicePlan,
    used: u64,
) -> Result<SliceEvidence, String> {
    let hints = plan
        .references
        .iter()
        .filter_map(|reference| reference.root_hint.clone())
        .collect();
    let roots = registered_roots(consumer, &plan.campaign_root, hints).await;
    tokio::task::spawn_blocking(move || {
        resolve_with_used(plan, &roots, SLICE_EVIDENCE_BYTE_CAP, used)
    })
    .await
    .map_err(|error| format!("slice evidence resolution crashed: {error}"))
}

use prefrontal_base::task_lifecycle::launch_admission::root_name;
pub use prefrontal_base::task_lifecycle::launch_admission::{
    registered_checkout_for_read, registered_roots, RootDirectory,
};

/// Read every pinned reference at its revision and apply the secret deny
/// list and the byte cap. The campaign pack fills the cap first: it is the
/// evidence list the campaign declared, while spec citations supplement it.
pub fn resolve(plan: SlicePlan, roots: &RootDirectory, cap: u64) -> SliceEvidence {
    resolve_with_used(plan, roots, cap, 0)
}

fn resolve_with_used(
    plan: SlicePlan,
    roots: &RootDirectory,
    cap: u64,
    mut used: u64,
) -> SliceEvidence {
    let mut unresolved = plan.unresolved;
    let mut candidates = Vec::new();
    for file in plan.pack {
        let source = file.provenance["path"]
            .as_str()
            .unwrap_or(&file.path)
            .to_string();
        if let Some(reason) = refused_secret(&source) {
            unresolved.push(json!({
                "kind": "campaignInclude", "reference": format!("`{source}` from the campaign evidence list"),
                "sourceRoot": file.provenance["sourceRoot"], "revision": file.provenance["revision"],
                "path": source, "reason": reason,
            }));
            continue;
        }
        candidates.push((file, BTreeSet::new()));
    }
    let mut pinned = resolve_references(&plan.references, roots, &mut unresolved);
    let mut omitted = Vec::new();
    if let Some(frozen) = plan.frozen_references {
        pinned.extend(
            frozen
                .files
                .iter()
                .cloned()
                .map(|file| (file, BTreeSet::new())),
        );
        omitted.extend(frozen.omitted.iter().cloned());
    }
    pinned.sort_by(|(a, _), (b, _)| a.path.cmp(&b.path));
    candidates.extend(pinned);
    let internal_docs = plan.internal_docs;

    let mut files = Vec::new();
    let mut over_cap = BTreeSet::new();
    for (mut file, standalone) in candidates {
        // Images already fit the campaign's image budget and must remain usable files.
        if file.provenance["frozenInclude"]["image"] == true {
            files.push(file);
            continue;
        }
        let length = file.bytes.len() as u64;
        if used + length > cap {
            let reason = format!("the per-slice evidence cap of {cap} bytes was reached");
            for citation in standalone {
                if over_cap.insert(citation) {
                    unresolved.push(pin_gap(
                        citation,
                        file.provenance["sourceRoot"].as_str().map(Path::new),
                        &reason,
                    ));
                }
            }
            let kept = cap.saturating_sub(used);
            file.provenance["truncated"] = json!({
                "originalBytes": length, "originalSha256": file.provenance["sha256"], "keptBytes": kept,
                "reason": reason,
            });
            if kept == 0 {
                omitted.push(file.into());
                continue;
            }
            file.bytes.truncate(kept as usize);
            file.provenance["sha256"] = json!(sha256_hex(&file.bytes));
        }
        used += file.bytes.len() as u64;
        files.push(file);
    }
    SliceEvidence {
        files,
        omitted,
        unresolved,
        internal_docs,
    }
}

struct TreeEntry {
    mode: String,
    kind: String,
    object: String,
    path: String,
}

const REGISTRY: &str = "the project registry";
const GIT: &str = "Git";

/// Why a citation has no frozen copy.
#[derive(Clone, Debug)]
enum Gap {
    /// The citation is wrong.
    Unresolved(String),
    /// The project registry or Git didn't answer, which says nothing about it.
    Unchecked(&'static str, String),
}

impl From<String> for Gap {
    fn from(reason: String) -> Self {
        Self::Unresolved(reason)
    }
}

impl Gap {
    fn entry(self, build: impl FnOnce(&str) -> Value) -> Value {
        match self {
            Self::Unresolved(reason) => build(&reason),
            Self::Unchecked(service, reason) => {
                let mut entry = build(&reason);
                entry["unchecked"] = json!(service);
                entry
            }
        }
    }
}

fn pin_gap(reference: &PinnedReference, root: Option<&Path>, reason: &str) -> Value {
    json!({
        "kind": "pinnedReference", "reference": reference.describe(),
        "sourceRoot": root.map(|root| root.to_string_lossy().into_owned()).or_else(|| reference.root_hint.clone()),
        "revision": reference.revision.describe(), "path": reference.path, "reason": reason,
    })
}

struct PinnedBlob<'a> {
    object: String,
    requested: String,
    ranges: Option<Vec<(u32, u32)>>,
    standalone: BTreeSet<&'a PinnedReference>,
}

fn resolve_references<'a>(
    references: &'a [PinnedReference],
    roots: &RootDirectory,
    unresolved: &mut Vec<Value>,
) -> Vec<(FrozenFile, BTreeSet<&'a PinnedReference>)> {
    let mut revisions = BTreeMap::<(PathBuf, Revision), Result<String, Gap>>::new();
    let mut listings = BTreeMap::<(PathBuf, String), Result<Vec<TreeEntry>, Gap>>::new();
    // One copy per file at one revision; several citations of the same file
    // merge their ranges, and any whole-file citation wins.
    let mut groups = BTreeMap::<(PathBuf, String, String), PinnedBlob<'_>>::new();
    for reference in references {
        let mut gap = |root: Option<&Path>, gap: Gap| {
            unresolved.push(gap.entry(|reason| pin_gap(reference, root, reason)));
        };
        if !prefrontal_base::worktree::is_safe_relative_path(&reference.path) {
            gap(
                None,
                format!(
                    "unsafe repository-relative evidence path: {}",
                    reference.path
                )
                .into(),
            );
            continue;
        }
        let root = match reference.root_hint.as_deref() {
            Some(hint) if hint != root_name(&roots.own) && Path::new(hint) != roots.own => {
                match roots.named.get(hint) {
                    Some(Ok(root)) => root.clone(),
                    Some(Err(reason)) => {
                        gap(None, reason.clone().into());
                        continue;
                    }
                    None if !reference.explicit_root_hint && roots.registry_gap.is_none() => {
                        roots.own.clone()
                    }
                    None => {
                        let unknown = format!("`{hint}` names no registered sibling root");
                        gap(
                            None,
                            match &roots.registry_gap {
                                Some(silence) => Gap::Unchecked(REGISTRY, silence.clone()),
                                None => unknown.into(),
                            },
                        );
                        continue;
                    }
                }
            }
            _ => roots.own.clone(),
        };
        let commit = revisions
            .entry((root.clone(), reference.revision.clone()))
            .or_insert_with(|| resolve_revision(&root, &reference.revision))
            .clone();
        let commit = match commit {
            Ok(commit) => commit,
            Err(reason) => {
                gap(Some(&root), reason);
                continue;
            }
        };
        let listing = listings
            .entry((root.clone(), commit.clone()))
            .or_insert_with(|| list_tree(&root, &commit));
        let listing = match listing {
            Ok(listing) => listing,
            Err(reason) => {
                gap(Some(&root), reason.clone());
                continue;
            }
        };
        let mut matched = match_paths(listing, &reference.path);
        if matched.is_empty() {
            if let Some(directory) = &reference.context_dir {
                matched = match_paths(listing, &format!("{directory}/{}", reference.path));
            }
        }
        if matched.is_empty() {
            gap(
                Some(&root),
                format!(
                    "no such path at {} ({commit})",
                    reference.revision.describe()
                )
                .into(),
            );
            continue;
        }
        for entry in matched {
            if let Some(reason) = refused_secret(&entry.path) {
                gap(Some(&root), format!("{}: {reason}", entry.path).into());
                continue;
            }
            if entry.kind != "blob" || !matches!(entry.mode.as_str(), "100644" | "100755") {
                gap(
                    Some(&root),
                    format!(
                        "{} is not a regular file at {commit} (mode {})",
                        entry.path, entry.mode
                    )
                    .into(),
                );
                continue;
            }
            let group = groups
                .entry((root.clone(), commit.clone(), entry.path.clone()))
                .or_insert_with(|| PinnedBlob {
                    object: entry.object.clone(),
                    requested: reference.revision.describe(),
                    ranges: Some(Vec::new()),
                    standalone: BTreeSet::new(),
                });
            if reference.standalone {
                group.standalone.insert(reference);
            }
            match (&mut group.ranges, reference.ranges.is_empty()) {
                (_, true) => group.ranges = None,
                (Some(ranges), false) => ranges.extend(reference.ranges.iter().copied()),
                (None, false) => {}
            }
        }
    }

    let mut files = Vec::new();
    for (
        (root, commit, path),
        PinnedBlob {
            object,
            requested,
            ranges,
            standalone,
        },
    ) in groups
    {
        let mut gap = |gap: Gap| {
            if standalone.is_empty() {
                unresolved.push(gap.entry(|reason| json!({
                "kind": "pinnedReference", "reference": format!("`{path}` at {requested}"),
                "sourceRoot": root.to_string_lossy(), "revision": commit, "path": path, "reason": reason,
                })));
            } else {
                for citation in &standalone {
                    unresolved.push(gap.clone().entry(|reason| {
                        pin_gap(citation, Some(&root), &format!("{path}: {reason}"))
                    }));
                }
            }
        };
        let bytes = match git(&root, &["show", &format!("{commit}:{path}")]) {
            Ok(bytes) => bytes,
            Err(reason) => {
                gap(reason);
                continue;
            }
        };
        if bytes.contains(&0) || std::str::from_utf8(&bytes).is_err() {
            gap("binary file; only text evidence is hydrated"
                .to_string()
                .into());
            continue;
        }
        let (bytes, ranges) = match ranges {
            None => (bytes, Value::Null),
            Some(ranges) => match excerpt(&bytes, &ranges) {
                Ok((excerpt, selected)) => (excerpt, json!(selected)),
                Err(reason) => {
                    gap(reason.into());
                    continue;
                }
            },
        };
        let label = root_name(&root);
        let label = if label.is_empty() {
            "root".to_string()
        } else {
            label
        };
        let sha256 = sha256_hex(&bytes);
        files.push((FrozenFile {
            path: format!("pinned/{label}/{}/{path}", &commit[..commit.len().min(12)]),
            provenance: json!({
                "kind": "pinnedReference", "sourceRoot": root.to_string_lossy(), "revision": commit,
                "requested": requested, "path": path, "ranges": ranges, "blob": object, "sha256": sha256,
            }),
            bytes,
        }, standalone));
    }
    files
}

/// The cited lines with the source's own line numbers, matching the frozen
/// pack's excerpt format so a worker reads both kinds of copy the same way.
fn excerpt(bytes: &[u8], ranges: &[(u32, u32)]) -> Result<(Vec<u8>, Vec<(u32, u32)>), String> {
    let text = std::str::from_utf8(bytes).map_err(|_| "binary file".to_string())?;
    let lines = text.split_inclusive('\n').collect::<Vec<_>>();
    let total = lines.len() as u32;
    let mut selected = ranges
        .iter()
        .filter(|(start, _)| *start >= 1 && *start <= total)
        .map(|(start, end)| (*start, (*end).min(total)))
        .collect::<Vec<_>>();
    selected.sort();
    let mut merged: Vec<(u32, u32)> = Vec::new();
    for (start, end) in selected {
        match merged.last_mut() {
            Some(last) if start <= last.1 + 1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    if merged.is_empty() {
        return Err(format!(
            "the cited lines are beyond the file's {total} lines"
        ));
    }
    let mut out = String::new();
    let mut previous = None;
    for &(start, end) in &merged {
        if let Some(previous) = previous {
            out.push_str(&format!(
                "... lines {}-{} omitted ...\n",
                previous + 1,
                start - 1
            ));
        }
        let chunk = lines[(start - 1) as usize..end as usize].concat();
        out.push_str(&prefrontal_core::evidence::render::line_numbered_text(
            &chunk, start,
        ));
        if !out.ends_with('\n') {
            out.push('\n');
        }
        previous = Some(end);
    }
    Ok((out.into_bytes(), merged))
}

fn resolve_revision(root: &Path, revision: &Revision) -> Result<String, Gap> {
    let spec = match revision {
        Revision::Commit(sha) if is_commit_id(sha) => format!("{sha}^{{commit}}"),
        Revision::Commit(_) | Revision::Unpinned(_) => {
            return Err(format!(
                "{} is not a pinned commit ID; moving refs are refused",
                revision.describe()
            )
            .into());
        }
    };
    let output = git(
        root,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            &spec,
        ],
    )
    .map_err(|gap| match gap {
        Gap::Unresolved(_) => {
            format!("{} not found in {}", revision.describe(), root.display()).into()
        }
        unchecked => unchecked,
    })?;
    let commit = String::from_utf8_lossy(&output).trim().to_string();
    if commit.is_empty()
        || matches!(revision, Revision::Commit(sha) if !commit.starts_with(&sha.to_lowercase()))
    {
        return Err(format!("{} not found in {}", revision.describe(), root.display()).into());
    }
    Ok(commit)
}

fn list_tree(root: &Path, commit: &str) -> Result<Vec<TreeEntry>, Gap> {
    let output = git(root, &["ls-tree", "-r", "-z", "--full-tree", commit])?;
    let mut entries = Vec::new();
    for entry in output
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
    {
        let entry = std::str::from_utf8(entry)
            .map_err(|_| format!("{commit} in {} has a non-UTF-8 path", root.display()))?;
        let Some((metadata, path)) = entry.split_once('\t') else {
            continue;
        };
        let mut fields = metadata.split_whitespace();
        entries.push(TreeEntry {
            mode: fields.next().unwrap_or_default().into(),
            kind: fields.next().unwrap_or_default().into(),
            object: fields.next().unwrap_or_default().into(),
            path: path.into(),
        });
    }
    Ok(entries)
}

/// Object-store reads only: no hooks, no fsmonitor, no index writes, and no
/// inherited command-scoped configuration from the daemon's own environment.
fn git(root: &Path, args: &[&str]) -> Result<Vec<u8>, Gap> {
    let mut command = prefrontal_process::Command::git();
    command
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "--no-optional-locks",
        ])
        .arg("-C")
        .arg(root)
        .args(args)
        .env_remove("GIT_CONFIG_COUNT")
        .env_remove("GIT_CONFIG_KEY_0")
        .env_remove("GIT_CONFIG_VALUE_0");
    let output = prefrontal_base::command_deadline::run_command_with_wall_clock_deadline(
        command,
        None,
        GIT_DEADLINE,
        || {},
    )
    .map_err(|error| git_not_run(root, args, &error))?;
    if !output.status.success() {
        return Err(format!(
            "git {} in {} failed: {}",
            args.join(" "),
            root.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }
    Ok(output.stdout)
}

fn git_not_run(root: &Path, args: &[&str], error: &std::io::Error) -> Gap {
    let reason = format!("git {} in {}: {error}", args.join(" "), root.display());
    if error.kind() == std::io::ErrorKind::TimedOut {
        Gap::Unchecked(GIT, reason)
    } else {
        Gap::Unresolved(reason)
    }
}

fn match_paths<'a>(listing: &'a [TreeEntry], requested: &str) -> Vec<&'a TreeEntry> {
    let requested = requested.trim_start_matches("./");
    if requested.contains(['*', '?', '{']) {
        let patterns = expand_braces(requested);
        listing
            .iter()
            .filter(|entry| {
                patterns
                    .iter()
                    .any(|pattern| glob_matches(pattern.as_bytes(), entry.path.as_bytes()))
            })
            .collect()
    } else {
        let exact = requested.trim_end_matches('/');
        let prefix = format!("{exact}/");
        listing
            .iter()
            .filter(|entry| entry.path == exact || entry.path.starts_with(&prefix))
            .collect()
    }
}

/// `a/{b,c}.json` becomes `a/b.json` and `a/c.json`; bounded so a hostile
/// pattern cannot expand without limit.
fn expand_braces(pattern: &str) -> Vec<String> {
    let mut done = Vec::new();
    let mut pending = vec![pattern.to_string()];
    while let Some(pattern) = pending.pop() {
        let open = pattern.find('{');
        let close = open.and_then(|open| pattern[open..].find('}').map(|close| open + close));
        match (open, close) {
            (Some(open), Some(close)) if done.len() + pending.len() < 64 => {
                for choice in pattern[open + 1..close].split(',') {
                    pending.push(format!(
                        "{}{choice}{}",
                        &pattern[..open],
                        &pattern[close + 1..]
                    ));
                }
            }
            _ => done.push(pattern),
        }
    }
    done
}

/// `*` and `?` stay inside one path segment; `**` crosses segments, and `**/`
/// consumes zero or more whole segments.
fn glob_matches(pattern: &[u8], candidate: &[u8]) -> bool {
    match pattern.first() {
        None => candidate.is_empty(),
        Some(b'*') if pattern.get(1) == Some(&b'*') => {
            let rest = &pattern[2..];
            if let Some(rest) = rest.strip_prefix(b"/") {
                (0..=candidate.len())
                    .filter(|&split| split == 0 || candidate[split - 1] == b'/')
                    .any(|split| glob_matches(rest, &candidate[split..]))
            } else {
                (0..=candidate.len()).any(|split| glob_matches(rest, &candidate[split..]))
            }
        }
        Some(b'*') => (0..=candidate.len())
            .take_while(|split| *split == 0 || candidate[split - 1] != b'/')
            .any(|split| glob_matches(&pattern[1..], &candidate[split..])),
        Some(b'?') => {
            candidate.first().is_some_and(|byte| *byte != b'/')
                && glob_matches(&pattern[1..], &candidate[1..])
        }
        Some(byte) => {
            candidate.first() == Some(byte) && glob_matches(&pattern[1..], &candidate[1..])
        }
    }
}

/// Environment files, credentials and private keys never travel into a
/// worker's tree, whatever the spec or the evidence list names.
pub fn refused_secret(path: &str) -> Option<&'static str> {
    let path = path.replace('\\', "/").to_lowercase();
    let mut segments = path.split('/').filter(|segment| !segment.is_empty());
    let name = path.rsplit('/').next().unwrap_or_default();
    if segments.any(|segment| matches!(segment, ".ssh" | ".gnupg" | ".aws" | ".docker" | ".kube")) {
        return Some("refused: credential directory");
    }
    let env_file = name == ".env"
        || name == ".envrc"
        || (name.starts_with(".env.")
            && !matches!(name, ".env.example" | ".env.sample" | ".env.template"))
        || name.ends_with(".env");
    if env_file {
        return Some("refused: environment file (may hold secrets)");
    }
    // Data files named for what they hold. Source files such as
    // `broca_credentials.rs` are code about credentials, not credentials.
    let stem = name.split('.').next().unwrap_or_default();
    let data_file = name == stem
        || [
            ".json", ".yaml", ".yml", ".toml", ".ini", ".txt", ".xml", ".csv", ".conf", ".cfg",
        ]
        .iter()
        .any(|extension| name.ends_with(extension));
    let credential_name = matches!(
        name,
        ".netrc"
            | ".npmrc"
            | ".pypirc"
            | ".pgpass"
            | ".git-credentials"
            | "id_rsa"
            | "id_dsa"
            | "id_ecdsa"
            | "id_ed25519"
    ) || (data_file
        && matches!(
            stem,
            "credentials"
                | "credential"
                | "secrets"
                | "secret"
                | "private_key"
                | "private-key"
                | "service-account"
                | "service_account"
        ));
    let key_extension = [
        ".pem",
        ".key",
        ".p12",
        ".pfx",
        ".jks",
        ".keystore",
        ".secret",
    ]
    .iter()
    .any(|extension| name.ends_with(extension));
    (credential_name || key_extension).then_some("refused: credential or key file")
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn write(worktree: &Path, evidence: &SliceEvidence) -> Result<(), String> {
    // Unresolved references were refused at mint for campaigns minted under the
    // strict rule; for older campaigns they are carried in the manifest below.
    // Launch hydration skips copying evidence sources from the main checkout.
    // Put whole frozen internal docs where the brief names them too, without
    // replacing files tracked at the slice's base.
    let ignored_docs = prefrontal_base::worktree::git_ignored_paths(
        &worktree.to_string_lossy(),
        evidence
            .files
            .iter()
            .filter_map(FrozenFile::local_internal_doc),
    )?;
    let mut paths = Vec::new();
    let mut manifest = Vec::new();
    for file in &evidence.files {
        if !prefrontal_base::worktree::is_safe_relative_path(&file.path) {
            return Err(format!("unsafe frozen evidence path: {}", file.path));
        }
        let relative = file.context_path();
        write_readonly(worktree, &relative, &file.bytes, false)?;
        let mut entry = file.provenance.clone();
        entry["contextPath"] = json!(relative);
        if file
            .local_internal_doc()
            .is_some_and(|path| ignored_docs.contains(path))
        {
            write_readonly(worktree, &file.path, &file.bytes, false)?;
            entry["workspacePath"] = json!(file.path);
            paths.push(file.path.clone());
        }
        manifest.push(entry);
        paths.push(relative);
    }
    for file in &evidence.omitted {
        if !prefrontal_base::worktree::is_safe_relative_path(&file.path) {
            return Err(format!("unsafe frozen evidence path: {}", file.path));
        }
        let mut entry = file.provenance.clone();
        if let Some(fields) = entry.as_object_mut() {
            fields.remove("contextPath");
        }
        manifest.push(entry);
    }
    let relative = format!("{EVIDENCE_FOLDER}/manifest.json");
    // The manifest is rewritten when a later readiness pass resolves a
    // different set (a registry that was down now answers); the evidence files
    // themselves are content-addressed by revision and never change.
    write_readonly(
        worktree,
        &relative,
        &serde_json::to_vec_pretty(&json!({
            "version": 1,
            "byteCap": SLICE_EVIDENCE_BYTE_CAP,
            "files": manifest,
            "unresolved": evidence.unresolved,
        }))
        .map_err(|e| e.to_string())?,
        true,
    )?;
    paths.push(relative);
    prefrontal_base::worktree::record_hydrated_files(&worktree.to_string_lossy(), &paths)
}

fn write_readonly(
    worktree: &Path,
    relative: &str,
    bytes: &[u8],
    replaceable: bool,
) -> Result<(), String> {
    // Never follow a worker-created symlink through the repository fence.
    let mut path = worktree.to_path_buf();
    for component in Path::new(relative).components() {
        path.push(component);
        if path
            .symlink_metadata()
            .is_ok_and(|m| m.file_type().is_symlink())
        {
            return Err(format!("frozen evidence crosses symlink: {relative}"));
        }
    }
    if let Ok(metadata) = path.symlink_metadata() {
        if !metadata.is_file() {
            return Err(format!("frozen evidence is not a regular file: {relative}"));
        }
        if std::fs::read(&path).map_err(|e| e.to_string())? != bytes {
            if !replaceable {
                return Err(format!(
                    "frozen evidence changed in worker tree: {relative}"
                ));
            }
            let mut permissions = std::fs::metadata(&path)
                .map_err(|e| e.to_string())?
                .permissions();
            #[allow(clippy::permissions_set_readonly_false)]
            permissions.set_readonly(false);
            std::fs::set_permissions(&path, permissions).map_err(|e| e.to_string())?;
            prefrontal_base::tracked_io::write(
                prefrontal_core::write_ledger::Domain::EvidenceFreeze,
                "",
                &path,
                bytes,
            )
            .map_err(|e| e.to_string())?;
        }
    } else {
        std::fs::create_dir_all(path.parent().ok_or("evidence path has no parent")?)
            .map_err(|e| e.to_string())?;
        prefrontal_base::tracked_io::write(
            prefrontal_core::write_ledger::Domain::EvidenceFreeze,
            "",
            &path,
            bytes,
        )
        .map_err(|e| e.to_string())?;
    }
    let mut permissions = std::fs::metadata(&path)
        .map_err(|e| e.to_string())?
        .permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(path, permissions).map_err(|e| e.to_string())
}

/// Rulings quote superseded claims while correcting them, so their citations
/// are not evidence inputs. Select by stored section keys, not rendered prose.
pub fn is_ruling_section(section: &str) -> bool {
    let key = spec_section_key(section);
    key.starts_with("chair_ruling") || key.starts_with("owner_ruling")
}

pub fn spec_section_key(heading: &str) -> String {
    heading
        .trim()
        .to_ascii_lowercase()
        .chars()
        .map(|character| match character {
            'a'..='z' | '0'..='9' | '_' => character,
            _ => '_',
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::SPEC_REFIRE_RULINGS_SECTION;

    #[tokio::test]
    async fn sibling_slices_share_reviewed_evidence_at_dispatch_and_hydration() {
        use crate::spec::hydration_enrichment::SliceHydrationEnrichment;
        use prefrontal_base::projects_consumer::DisabledProjectsConsumer;
        use prefrontal_base::worktree_runtime::HydrationEnrichment;
        use prefrontal_core::manager::{task_record::RecordTaskInput, ManagerTaskStore};
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
        use rusqlite::{params, Connection};

        let scratch = prefrontal_test_support::ScratchDir::new("sibling-frozen-evidence");
        let db = scratch.path().join("store.db");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor("prefrontal", db.to_string_lossy())).unwrap(),
        );
        let conn = Connection::open(db).unwrap();
        let root = scratch.path().to_str().unwrap();
        conn.execute(
            "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json,
                                 resolved_scope_json, phase, created_at, updated_at,
                                 caller_origin_dir, caller_project_id, caller_project_id_provisional)
             VALUES ('ct_frozen_siblings', 'spec', 'primary', ?1, '{}', '{}', 'dispatch', 1, 1, ?1, 'fixture-project', 0)",
            [root],
        ).unwrap();
        let bytes = b"reviewed sibling evidence\n";
        let digest = sha256_hex(bytes);
        let doc = ".cortexkit/internal-docs/sibling-evidence-gap.md";
        let path = "pinned/reviewed-sibling.txt";
        let mut document = json!({
            "sections": {"design": format!("See `{doc}`.")},
            "frozenSliceEvidence": {
                "revision": 7,
                "files": [{"path": path, "bytes": bytes, "provenance": {
                    "kind": "pinnedReference", "path": "reviewed-sibling.txt", "sha256": digest,
                }}],
            },
        });
        let raw = document.to_string();
        conn.execute(
            "INSERT INTO campaign (campaign_id, phase, spec_rounds_used, spec_document_json, created_at, updated_at)
             VALUES ('ct_frozen_siblings', 'dispatch', 7, ?1, 1, 1)",
            [&raw],
        ).unwrap();
        let projects = SharedProjectsConsumer::new(Arc::new(DisabledProjectsConsumer));
        let initial = reviewed::work_counts();
        for i in [1, 2] {
            let slice = format!("sibling-{i}");
            let task = format!("bg_frozen_sibling_{i}");
            conn.execute(
                "INSERT INTO work_items (id, type, title, status, created_at, updated_at,
                                         campaign_id, campaign_revision, campaign_role)
                 VALUES (?1, 'task', ?1, 'open', 1, 1, 'ct_frozen_siblings', 7, ?2)",
                params![slice, format!("s{i}")],
            )
            .unwrap();
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: task.clone(),
                        task_state: Some("running".into()),
                        status_snapshot: "running".into(),
                        parent_directory: Some(root.into()),
                        ..Default::default()
                    },
                    1,
                )
                .unwrap();
            store.link_execution(&slice, &task).unwrap();

            let dispatch = gather(&store, &projects, &slice).await.unwrap().unwrap();
            assert!(dispatch.brief_gaps().contains(doc));
            assert!(dispatch.brief_internal_docs().contains(doc));
            let mut hydration = SliceHydrationEnrichment
                .begin(&store, &task)
                .unwrap()
                .unwrap();
            hydration.gather(&store, &projects).await.unwrap();
            let checkout = scratch.path().join(&slice);
            std::fs::create_dir(&checkout).unwrap();
            hydration.write(&checkout).unwrap();
            let manifest: Value = serde_json::from_slice(
                &std::fs::read(checkout.join(EVIDENCE_FOLDER).join("manifest.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(manifest["unresolved"], json!(dispatch.unresolved));
            assert_eq!(manifest["files"][0]["sha256"], digest);
            assert_eq!(
                std::fs::read(checkout.join(EVIDENCE_FOLDER).join(path)).unwrap(),
                bytes
            );
        }
        assert_eq!(reviewed::work_counts(), (initial.0 + 1, initial.1 + 1));

        let gap = scratch.path().join(doc);
        std::fs::create_dir_all(gap.parent().unwrap()).unwrap();
        std::fs::write(&gap, "Now present").unwrap();
        let dispatch = gather(&store, &projects, "sibling-1")
            .await
            .unwrap()
            .unwrap();
        assert!(
            dispatch.brief_gaps().is_empty(),
            "filesystem gaps must be checked afresh"
        );
        assert_eq!(reviewed::work_counts(), (initial.0 + 1, initial.1 + 1));

        let update = |revision, document: &str| {
            conn.execute(
            "UPDATE campaign SET spec_rounds_used=?1, spec_document_json=?2 WHERE campaign_id='ct_frozen_siblings'",
            params![revision, document],
        ).unwrap()
        };
        update(8, &raw);
        let result = gather(&store, &projects, "sibling-1").await;
        assert!(matches!(result, Err(error) if error.contains("revision does not match")));
        document["frozenSliceEvidence"]["files"][0]["bytes"] = json!([1, 2, 3]);
        update(7, &document.to_string());
        let result = gather(&store, &projects, "sibling-1").await;
        assert!(matches!(result, Err(error) if error.contains("frozen slice evidence is corrupt")));
        assert_eq!(reviewed::work_counts(), (initial.0 + 3, initial.1 + 2));

        let legacy = json!({"sections": {"design": "`missing-sibling@deadbeef:README.md`"}});
        update(7, &legacy.to_string());
        let evidence = gather(&store, &projects, "sibling-1")
            .await
            .unwrap()
            .unwrap();
        // Nobody answered whether that repository is registered, and the brief says so.
        let gaps = evidence.brief_gaps();
        assert!(
            gaps.contains("`README.md` at missing-sibling commit deadbeef"),
            "{gaps}"
        );
        assert!(
            gaps.contains("the project registry is unavailable"),
            "{gaps}"
        );
        assert!(evidence.files.is_empty());
    }

    #[test]
    fn double_star_slash_matches_only_whole_segments() {
        let matches = |pattern: &str, path: &str| glob_matches(pattern.as_bytes(), path.as_bytes());
        assert!(matches("src/**/mod.rs", "src/mod.rs"));
        assert!(matches("src/**/mod.rs", "src/a/b/mod.rs"));
        assert!(
            !matches("src/**/mod.rs", "src/foomod.rs"),
            "src/**/mod.rs matched src/foomod.rs"
        );
        assert!(
            !matches("crates/**/lib.rs", "crates/x/src/stdlib.rs"),
            "crates/**/lib.rs matched crates/x/src/stdlib.rs"
        );
    }

    #[tokio::test]
    async fn spec_refire_evidence_ignores_recorded_rulings_but_checks_folded_sections() {
        use crate::spec::runtime::spec_refire_rulings;
        use prefrontal_base::projects_consumer::DisabledProjectsConsumer;
        use prefrontal_core::campaign::spec::SpecMintPolicy;
        use prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture;
        use prefrontal_core_store::{SpecDecisionKind, SpecDecisionRecord};

        let scratch = prefrontal_test_support::ScratchDir::new("spec-refire-evidence");
        assert!(prefrontal_process::Command::new("git")
            .args(["init", "--quiet"])
            .current_dir(scratch.path())
            .status()
            .unwrap()
            .success());
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "prefrontal",
                scratch.path().join("spec.sqlite3").to_string_lossy(),
            ))
            .unwrap(),
        );
        let campaign_id = "ct_spec_refire_evidence";
        SpecCampaignFixture {
            campaign_id: campaign_id.into(),
            caller_kind: "primary".into(),
            caller_session: Some("parent".into()),
            caller_directory: scratch.path().to_string_lossy().into_owned(),
            prompt_json: json!({"prompt": "Refire the spec"}).to_string(),
            resolved_scope_json: "{}".into(),
            roster_json: "[]".into(),
            selection_mode: "roster".into(),
            effective_config_json: None,
            available_models_json: "[]".into(),
            exclude_route_keys_json: "[]".into(),
            subscription_keys_json: "[]".into(),
            caller_provider_id: "provider".into(),
            panel_context: None,
            caller_harness: None,
            caller_identity: None,
        }
        .seed(&store, 1)
        .unwrap();
        let citation = "`src/agent_data.rs` at commit deadbeef";
        let projection = spec_refire_rulings(
            None,
            &[SpecDecisionRecord {
                campaign_id: "ct_spec_refire_source".into(),
                round_index: 0,
                seq: 1,
                kind: SpecDecisionKind::SuppliedRuling,
                edition: "ruling-edition".into(),
                verdict: None,
                trigger: None,
                trajectory_json: "[]".into(),
                novelty_rate: None,
                chair_supply_ids_json: "[]".into(),
                section_citations_json: "[]".into(),
                payload_text: format!(
                    "Remove {citation}; the commit is from a different repository."
                ),
                actor: "campaign_owner".into(),
                created_at_ms: 1,
            }],
        )
        .unwrap()
        .body
        .unwrap();
        let mut document = SpecDocument {
            schema: 1,
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            sections: BTreeMap::from([
                ("intent".into(), "Read the staged source.".into()),
                (SPEC_REFIRE_RULINGS_SECTION.into(), projection),
            ]),
            validation_notes: Vec::new(),
            mint: SpecMintPolicy::Auto,
        };
        let consumer = SharedProjectsConsumer::new(Arc::new(DisabledProjectsConsumer));

        validate_fold(&store, &consumer, campaign_id, &document, None)
            .await
            .expect("an unresolved citation in a recorded ruling must not block the fold");

        document.sections.insert("intent".into(), citation.into());
        let error = validate_fold(&store, &consumer, campaign_id, &document, None)
            .await
            .expect_err("the same citation must block the fold from an ordinary section")
            .to_string();
        assert!(
            error.contains("src/agent_data.rs") && error.contains("commit deadbeef not found"),
            "{error}"
        );
    }

    #[test]
    fn internal_doc_citations_skip_ruling_sections_not_body_sections() {
        let missing = ".cortexkit/internal-docs/missing.md";
        for section in [
            "chair_rulings__refire_",
            "owner_rulings",
            "chair_rulings_v3",
            " Chair Rulings (refire) ",
        ] {
            let mut document = json!({"sections": {
                "design": "Implement src/feature.rs.",
                section: format!("Replace-span: old = `Read {missing}`; new = `Read the code`.")
            }});
            assert!(cited_internal_docs(&document).is_empty(), "{section}");
            document["sections"]["design"] = json!(format!("Read `{missing}`."));
            assert_eq!(
                cited_internal_docs(&document)
                    .into_iter()
                    .map(|candidate| candidate.path)
                    .collect::<Vec<_>>(),
                vec![missing],
                "{section}"
            );
        }
    }

    #[test]
    fn internal_doc_patterns_are_not_literal_citations_even_at_token_boundaries() {
        let patterns = [
            ".cortexkit/internal-docs/release-notes-<version>.md",
            ".cortexkit/internal-docs/release-notes-{version}.md",
            ".cortexkit/internal-docs/release-notes-*.md",
            ".cortexkit/internal-docs/release-notes-?.md",
            ".cortexkit/internal-docs/release-notes-[0-9].md",
            ".cortexkit/internal-docs/<filename>",
            ".cortexkit/internal-docs/{filename}",
            ".cortexkit/internal-docs/[ab]",
        ];
        for pattern in patterns {
            let document = json!({"sections": {"rulings": format!("Write `{pattern}`. Read [.cortexkit/internal-docs/missing.md] and `./.cortexkit/internal-docs/real.md:2-4`.")}});
            assert_eq!(
                cited_internal_docs(&document)
                    .into_iter()
                    .map(|candidate| candidate.path)
                    .collect::<Vec<_>>(),
                vec![
                    ".cortexkit/internal-docs/missing.md".to_string(),
                    ".cortexkit/internal-docs/real.md".to_string(),
                ],
                "{pattern}"
            );
        }
    }

    #[test]
    fn reviewed_internal_doc_candidates_check_the_checkout_again_on_cache_hits() {
        let scratch = prefrontal_test_support::ScratchDir::new("reviewed-spaced-doc");
        let root = scratch.path();
        let prefix = ".cortexkit/internal-docs/Reviewed";
        let path = format!("{prefix} brief.png");
        let raw =
            json!({"sections": {"design": format!("Read {path} for the layout.")}}).to_string();
        let cached = reviewed::load(&raw, 1).unwrap();
        assert_eq!(
            resolve_context_paths(&cached.cited_docs, root).paths,
            BTreeSet::from([prefix.to_string()])
        );

        let file = root.join(&path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"reviewed layout").unwrap();
        let again = reviewed::load(&raw, 1).unwrap();
        assert!(Arc::ptr_eq(&cached, &again));
        assert_eq!(
            resolve_context_paths(&again.cited_docs, root).paths,
            BTreeSet::from([path])
        );
    }

    fn spec_context_test_repo(scratch: &Path) -> PathBuf {
        let repo = scratch.join("repo");
        std::fs::create_dir(&repo).unwrap();
        git(&repo, &["init", "-q"]).unwrap();
        git(
            &repo,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-qm",
                "initial",
                "--allow-empty",
            ],
        )
        .unwrap();
        repo
    }

    fn spec_context_test_checkout(
        scratch: &Path,
        repo: &Path,
    ) -> prefrontal_base::worktree::TaskWorktree {
        use prefrontal_base::worktree::{create_task_worktree, WorktreesConfig};
        let config = WorktreesConfig {
            root: Some(scratch.join("workers").to_string_lossy().into_owned()),
            ..Default::default()
        };
        create_task_worktree(
            &config,
            "bg_spec_only_spaced_doc",
            "review spec",
            repo.to_str().unwrap(),
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn spec_only_backticked_internal_doc_reaches_checkout_without_a_prefix_gap() {
        use prefrontal_base::worktree::{
            hydrate_task_context, launch_hydration_notice, remove_task_worktree,
        };
        let scratch = prefrontal_test_support::ScratchDir::new("spec-only-spaced-doc");
        let repo = spec_context_test_repo(scratch.path());
        let path = ".cortexkit/internal-docs/designs/Fonso's notes.md";
        let shell = ".cortexkit/internal-docs/scratch/Fonso $notes.md";
        let file = repo.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, b"spec-only image").unwrap();
        std::fs::create_dir_all(repo.join(shell).parent().unwrap()).unwrap();
        std::fs::write(repo.join(shell), b"not selected").unwrap();

        let brief = "Use the reviewed design.";
        let section = format!("The layout is in `{path}`. Ignore `{shell}`.");
        let raw = json!({"sections": {"design": &section}}).to_string();
        let reviewed = reviewed::load(&raw, 1).unwrap();
        let paths = resolve_context_paths(&reviewed.cited_docs, &repo).paths;
        assert_eq!(paths, BTreeSet::from([path.to_string()]));
        let inspected = prefrontal_base::internal_docs::inspect_prompt_docs(
            &repo,
            &paths.into_iter().collect::<Vec<_>>(),
        );
        assert_eq!(inspected.len(), 1);
        assert_eq!(inspected[0].reason, None);

        let notice = dispatch_context_notice(&repo, brief, [section.as_str()], []);
        assert!(notice.contains(&format!("- `{path}`\n")), "{notice}");
        assert!(!notice.contains("don't exist"), "{notice}");
        assert!(!notice.contains("could not be copied"), "{notice}");
        assert!(!notice.contains(shell), "{notice}");
        let prompt = format!("{brief} Ignore `{shell}`.{notice}");
        let mut checkout = spec_context_test_checkout(scratch.path(), &repo);
        assert_eq!(
            launch_hydration_notice(repo.to_str().unwrap(), Some(&prompt), None, &[]).as_deref(),
            Some("Copied into the worker's checkout: 1 file (15 B).")
        );
        hydrate_task_context(&mut checkout, Some(&prompt), None).unwrap();
        assert_eq!(
            std::fs::read(Path::new(&checkout.path).join(path)).unwrap(),
            b"spec-only image"
        );
        assert!(!Path::new(&checkout.path).join(shell).exists());
        assert!(remove_task_worktree(&checkout, true).removed);
    }

    #[test]
    fn spec_only_ambiguous_spaced_citation_warns_without_copying_decoy_directory() {
        use prefrontal_base::worktree::{hydrate_task_context, remove_task_worktree};
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
        use rusqlite::{params, Connection};

        let scratch = prefrontal_test_support::ScratchDir::new("spec-only-ambiguous-doc");
        let repo = spec_context_test_repo(scratch.path());
        let prefix = ".cortexkit/internal-docs/Fonso";
        let decoy = format!("{prefix}/inside.md");
        let first = format!("{prefix} details.png");
        let second = format!("{first} and notes.md");
        let wanted = ".cortexkit/internal-docs/Settings.png";
        std::fs::create_dir_all(repo.join(prefix)).unwrap();
        for path in [&decoy, &first, &second] {
            std::fs::write(repo.join(path), b"not selected").unwrap();
        }
        std::fs::write(repo.join(wanted), b"settings bytes").unwrap();
        let section = format!("See {second}. Use `{wanted}` for the settings.");
        let document = json!({"sections": {"design": &section}}).to_string();

        let db = scratch.path().join("store.db");
        let store =
            open_migrated_for_tests(&dev_descriptor("prefrontal", db.to_string_lossy())).unwrap();
        let conn = Connection::open(db).unwrap();
        conn.execute(
            "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json,
                                 resolved_scope_json, phase, created_at, updated_at,
                                 caller_origin_dir, caller_project_id, caller_project_id_provisional)
             VALUES ('ct_spec_ambiguous_doc', 'spec', 'primary', ?1, '{}', '{}', 'dispatch', 1, 1, ?1, 'fixture-project', 0)",
            [repo.to_str().unwrap()],
        ).unwrap();
        conn.execute(
            "INSERT INTO campaign (campaign_id, phase, spec_rounds_used, spec_document_json, created_at, updated_at)
             VALUES ('ct_spec_ambiguous_doc', 'dispatch', 1, ?1, 1, 1)",
            // The spec context is the only source of the ambiguous citation.
            params![document],
        ).unwrap();
        let plan = campaign_plan(&store, "ct_spec_ambiguous_doc", Vec::new()).unwrap();
        let evidence = SliceEvidence {
            files: vec![],
            omitted: vec![],
            internal_docs: plan.internal_docs,
            unresolved: plan.unresolved,
        };
        assert_eq!(evidence.internal_docs, [wanted]);
        let gaps = evidence.brief_gaps();
        assert!(
            gaps.contains(&format!(
                "path={prefix} cited by the reviewed spec: {SPACED_PATH_OMISSION_REASON}"
            )),
            "{gaps}"
        );
        let brief = format!(
            "Use the reviewed design.{}{}",
            evidence.brief_internal_docs(),
            gaps
        );
        let notice = dispatch_context_notice(&repo, &brief, [section.as_str()], []);
        assert!(notice.contains("could not be copied"), "{notice}");
        assert!(!notice.contains("don't exist"), "{notice}");
        assert!(
            notice.contains(&format!(
                "- path={prefix} (size unavailable): {SPACED_PATH_OMISSION_REASON}"
            )),
            "{notice}"
        );
        let prompt = format!("{brief}{notice}");
        let mut checkout = spec_context_test_checkout(scratch.path(), &repo);
        hydrate_task_context(&mut checkout, Some(&prompt), None).unwrap();
        let checkout_path = Path::new(&checkout.path);
        assert_eq!(
            std::fs::read(checkout_path.join(wanted)).unwrap(),
            b"settings bytes"
        );
        for path in [prefix, &first, &second] {
            assert!(
                !checkout_path.join(path).exists(),
                "unexpected copy: {path}\n{prompt}"
            );
        }
        assert!(remove_task_worktree(&checkout, true).removed);
    }

    const SYNTHETIC_UNATTACHED_PARAGRAPHS: &[(&str, &str)] = &[
        (
            "pin_target_before_unrelated_paths",
            "The release helper is on copper-service master `a1b2c3d4`. Packaging work later updates \
             `.ci/build.yml`, `Manifest.toml` and `workers/child.rs`; those paths do not cite that revision.",
        ),
        (
            "as_of_revision",
            "Snapshot as of a1b2c3d4, `a.rs:1-2`, `b.rs:3-4`; the next review checks their current contents.",
        ),
        (
            "function_and_detached_range",
            "`some_fn` at :279-300 takes the lock, replays the log and runs `recover_state` before returning.",
        ),
        (
            "routes_without_a_commit_label",
            "The routes at a1b2c3d4:\n- `gateway/routes.ts:15-27`\n- `client/connect.rs:31-44`",
        ),
        (
            "search_without_an_attached_pin",
            "A search at a1b2c3d4 covered `x/y.rs:5-6` and found one helper used only by tests.",
        ),
        (
            "live_data_path",
            "The service notes are current as of a1b2c3d4. Live records remain in `svc/store.db`; \
             the database is not a frozen source citation.",
        ),
        (
            "pin_target_before_a_source_table",
            "The supervisor comparison uses copper-service master `a1b2c3d4`.\n\
             | Worker | Source |\n| --- | --- |\n| Batch worker | `runtime/worker.rs:47-52` |",
        ),
    ];

    #[test]
    fn synthetic_unattached_paragraphs_cite_nothing() {
        assert_eq!(SYNTHETIC_UNATTACHED_PARAGRAPHS.len(), 7);
        for (name, text) in SYNTHETIC_UNATTACHED_PARAGRAPHS {
            let references = extract_pinned_references(text);
            assert!(references.is_empty(), "{name}: {references:?}");
        }
    }

    #[test]
    fn whole_synthetic_document_extracts_no_pinned_references() {
        let document = SYNTHETIC_UNATTACHED_PARAGRAPHS
            .iter()
            .map(|(_, text)| *text)
            .collect::<Vec<_>>()
            .join("\n\n");
        let references = extract_pinned_references(&document);
        assert!(references.is_empty(), "{references:?}");
    }

    #[test]
    fn attached_revision_forms_pin_only_the_attached_paths() {
        for (text, root) in [
            ("`core@abc1234:src/main.rs:2-4,9`", Some("core")),
            ("`src/main.rs:2-4,9` at commit abc1234", None),
            ("`src/main.rs:2-4,9` at core commit abc1234", Some("core")),
            ("`src/main.rs:2-4,9` at core@abc1234", Some("core")),
            ("`src/main.rs:2-4,9`\nat commit abc1234", None),
            ("`src/main.rs:2-4,9`\nat core commit abc1234", Some("core")),
            (
                "`src/main.rs:2-4,9`\nat\ncore\ncommit\n`abc1234`",
                Some("core"),
            ),
            (
                "Pinned at core commit abc1234: `src/main.rs:2-4,9`",
                Some("core"),
            ),
            ("Pinned at core@abc1234: `src/main.rs:2-4,9`", Some("core")),
        ] {
            let references = extract_pinned_references(text);
            assert_eq!(references.len(), 1, "{text}");
            assert_eq!(references[0].root_hint.as_deref(), root, "{text}");
            assert_eq!(references[0].revision.describe(), "commit abc1234");
            assert_eq!(references[0].path, "src/main.rs");
            assert_eq!(references[0].ranges, vec![(2, 4), (9, 9)]);
        }
    }

    #[test]
    fn path_suffixes_follow_soft_wraps_but_not_block_boundaries() {
        for text in [
            "`src/main.rs`\nat core@abc1234",
            "`src/main.rs` at\ncommit abc1234",
            "- `src/main.rs`\n  at commit abc1234",
        ] {
            let references = extract_pinned_references(text);
            assert_eq!(references.len(), 1, "{text}");
            assert_eq!(references[0].path, "src/main.rs");
            assert_eq!(references[0].revision, Revision::Commit("abc1234".into()));
        }
        for text in [
            "`src/main.rs`\n\nat commit abc1234",
            "`src/main.rs`\n- at commit abc1234",
            "- `src/main.rs`\n- at commit abc1234",
            "`src/main.rs`\n# at commit abc1234",
            "`src/main.rs`\n```\nat commit abc1234\n```",
            "`src/main.rs`.\nat commit abc1234",
            "`src/main.rs`\nnot at commit abc1234",
        ] {
            assert!(extract_pinned_references(text).is_empty(), "{text}");
        }
    }

    #[test]
    fn colon_lead_ins_pin_only_their_line_and_direct_list_items() {
        let references = extract_pinned_references(
            "Pinned at core commit abc1234:\n\
             - `src/first.rs`\n\
             - `src/second.rs`\n\
             An ordinary paragraph mentions `src/unattached.rs`.\n\
             - `src/not_a_child.rs`\n\n\
             - Pinned at core commit def5678:\n  - `src/child.rs`\n    - `src/grandchild.rs`\n  - `src/sibling.rs`\n\
             - `src/outside.rs`\n\
             Pinned at commit fed9876: `src/inline.rs`.\n\
             `src/next_line.rs`\n\n\
             ```\nPinned at commit abc1234: `src/fenced.rs`\n```",
        );
        assert_eq!(
            references
                .iter()
                .map(|reference| reference.path.as_str())
                .collect::<Vec<_>>(),
            vec![
                "src/first.rs",
                "src/second.rs",
                "src/child.rs",
                "src/sibling.rs",
                "src/inline.rs"
            ]
        );
    }

    #[test]
    fn nearby_revisions_and_bare_words_never_pin_paths() {
        for text in [
            "None of these crates … is in `Cargo.toml` or `Cargo.lock` at this commit (`Cargo.toml:17-61`, `Cargo.lock:1-20`).",
            "`x.rs` at commit this",
            "`x.rs` at the",
            "`x.rs` at that",
            "`x.rs` at commit (",
            "`main.rs` at startup",
            "`lib.rs` at runtime",
            "`Cargo.toml` at `engram/wrapper-put/v1`",
            "`Cargo.toml` at `engram/v1/index-piece`",
            "`Cargo.toml` at line 17",
            "As of abc1234, `src/main.rs` is present.",
            "As of commit abc1234, `src/main.rs` is present.",
            "The routes at abc1234: `index.ts:295-691`.",
            "A search at abc1234 covered `example/owned.rs:20-24`.",
            "Master commit abc1234. `Cargo.toml` follows it in the paragraph.",
            "`src/main.rs`. At commit abc1234, `src/other.rs` is present.",
            "`src/main.rs` as of commit abc1234",
            "`open_ledger` at :279-300 takes the lease, replays the removals journal and runs…",
            "Pinned at commit abc1234: the and takes lease `open_ledger` `the` `and` `takes` `lease`",
            "core@0000123:src/main.rs",
            "Pinned at commit abc1234: src/main.rs",
        ] {
            assert!(extract_pinned_references(text).is_empty(), "{text}");
        }
    }

    #[test]
    fn direct_path_at_revision_keeps_commit_and_moving_ref_citations() {
        let pinned = extract_pinned_references("`x.rs` at abc1234");
        assert_eq!(pinned.len(), 1);
        assert_eq!(pinned[0].path, "x.rs");
        assert_eq!(pinned[0].revision, Revision::Commit("abc1234".into()));

        for word in [
            "main",
            "master",
            "trunk",
            "develop",
            "origin/main",
            "refs/heads/x",
            "HEAD",
            "HEAD~2",
            "HEAD^",
        ] {
            let moving = extract_pinned_references(&format!("`x.rs` at {word}"));
            assert_eq!(moving.len(), 1, "{word}");
            assert_eq!(moving[0].path, "x.rs", "{word}");
            assert_eq!(
                moving[0].revision,
                Revision::Unpinned(word.into()),
                "{word}"
            );
        }
    }

    #[test]
    fn explicit_attached_moving_refs_still_refuse_mint() {
        let roots = RootDirectory {
            own: PathBuf::from("campaign"),
            named: BTreeMap::new(),
            registry_gap: None,
        };
        for text in [
            "`campaign@main:src/missing.rs`",
            "`x.rs` at main",
            "`x.rs` at HEAD",
            "`src/missing.rs` at commit main",
            "Pinned at commit main: `src/missing.rs`",
        ] {
            let references = extract_pinned_references(text);
            assert_eq!(references.len(), 1, "{text}");
            let mut unresolved = Vec::new();
            let files = resolve_references(&references, &roots, &mut unresolved);
            assert!(files.is_empty(), "{text}");
            assert_eq!(unresolved.len(), 1, "{text}");
            let refusal = require_resolved(&SliceEvidence {
                files: Vec::new(),
                omitted: Vec::new(),
                unresolved,
                internal_docs: Vec::new(),
            })
            .unwrap_err();
            assert!(refusal.contains(&references[0].path), "{refusal}");
            assert!(
                refusal.contains(&references[0].revision.describe()),
                "{refusal}"
            );
            assert!(refusal.contains("moving refs are refused"), "{refusal}");
        }
    }

    #[test]
    fn prose_root_hint_preserves_an_unavailable_registry_gap() {
        let references = extract_pinned_references(
            "Evidence at as commit b2b2b2b2b2b2: `runner/events.rs:20-24`, `wire.rs:40-46`",
        );
        let roots = RootDirectory {
            own: PathBuf::from("campaign"),
            named: BTreeMap::new(),
            registry_gap: Some("the project registry did not answer".into()),
        };
        let mut unresolved = Vec::new();
        assert!(resolve_references(&references, &roots, &mut unresolved).is_empty());
        assert_eq!(unresolved.len(), 2);
        for entry in &unresolved {
            assert_eq!(entry["unchecked"], REGISTRY, "{entry}");
            assert_eq!(
                entry["reason"], "the project registry did not answer",
                "{entry}"
            );
        }
    }

    /// Only a Git call that ran out of time leaves a citation unchecked. Every other
    /// failure is an answer.
    #[test]
    fn a_git_call_over_its_time_limit_leaves_the_citation_unchecked() {
        use std::io::{Error, ErrorKind};
        let root = Path::new("campaign");
        let failure = |kind| {
            git_not_run(root, &["ls-tree"], &Error::new(kind, "stopped"))
                .entry(|reason| json!({"reference": "`x.rs`", "reason": reason}))
        };
        let evidence = |entry| SliceEvidence {
            files: Vec::new(),
            omitted: Vec::new(),
            unresolved: vec![entry],
            internal_docs: Vec::new(),
        };
        let Err(CitationFailure::Unchecked(unchecked)) =
            require_checked(&evidence(failure(ErrorKind::TimedOut)))
        else {
            panic!("a call without an answer is no verdict");
        };
        assert_eq!(
            unchecked.wait_text(0),
            "Waiting for Git since 1970-01-01T00:00:00Z: citations can't be checked (git ls-tree in campaign: stopped). The campaign resumes by itself."
        );
        let answered = evidence(failure(ErrorKind::NotFound));
        assert!(require_checked(&answered).is_ok());
        assert!(require_resolved(&answered).is_err());
    }

    #[test]
    fn compact_sibling_citations_keep_repository_revision_path_and_ranges() {
        let references = extract_pinned_references(
            "Evidence: `example-design@c3c3c3c:docs/designs/first.md` and \
             `example-design@c3c3c3c:docs/designs/second.md:2-4`.\n\n\
             `unknown@deadbeef:missing.md`",
        );
        assert_eq!(references.len(), 3, "{references:?}");
        assert_eq!(references[0].root_hint.as_deref(), Some("example-design"));
        assert_eq!(references[0].revision, Revision::Commit("c3c3c3c".into()));
        assert_eq!(references[0].path, "docs/designs/first.md");
        assert_eq!(references[1].ranges, vec![(2, 4)]);
        assert_eq!(references[2].root_hint.as_deref(), Some("unknown"));
        assert_eq!(references[2].path, "missing.md");
    }

    fn refs(
        text: &str,
    ) -> Vec<(
        Option<String>,
        Revision,
        String,
        Vec<(u32, u32)>,
        Option<String>,
    )> {
        extract_pinned_references(text)
            .into_iter()
            .map(|r| (r.root_hint, r.revision, r.path, r.ranges, r.context_dir))
            .collect()
    }

    #[test]
    fn revision_line_pins_the_list_that_follows_it() {
        let text = "The contract is pinned. It's the `step-transform-provider/v1` role at commons commit `a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1`:\n- `crates/role/CONTRACT.md` (the provider role);\n- `crates/runner/CONTRACT.md:10-20` §11.2\n\n1. Unrelated `crates/broca/src/plan.rs:373-375`.";
        let commit = Revision::Commit("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1".into());
        assert_eq!(
            refs(text),
            vec![
                (
                    Some("commons".into()),
                    commit.clone(),
                    "crates/role/CONTRACT.md".into(),
                    vec![],
                    None
                ),
                (
                    Some("commons".into()),
                    commit,
                    "crates/runner/CONTRACT.md".into(),
                    vec![(10, 20)],
                    Some("crates/role".into())
                ),
            ]
        );
    }

    #[test]
    fn commit_label_pins_hex_shas_and_following_list() {
        for sha in ["2795903122", "abcdefabcd"] {
            let text = format!("The contract is pinned at commons commit `{sha}`:\n- `contracts/CONTRACT.md`\n- `contracts/MISSING.md`");
            assert_eq!(
                refs(&text),
                vec![
                    (
                        Some("commons".into()),
                        Revision::Commit(sha.into()),
                        "contracts/CONTRACT.md".into(),
                        vec![],
                        None
                    ),
                    (
                        Some("commons".into()),
                        Revision::Commit(sha.into()),
                        "contracts/MISSING.md".into(),
                        vec![],
                        Some("contracts".into())
                    ),
                ]
            );
        }
    }

    #[test]
    fn prose_numbers_and_hex_words_are_not_commits() {
        for text in [
            "The run took 2795903122 ms; see `docs/plan.md`.",
            "The count is `2795903122`:\n- `docs/plan.md`",
            "The file was defaced; see `docs/plan.md`.",
            "The file is `defaced`: `docs/plan.md`.",
        ] {
            assert!(
                refs(text).is_empty(),
                "unexpected pinned references: {text}"
            );
        }
    }

    #[test]
    fn list_items_without_commit_or_at_do_not_pin_revisions() {
        let text = "- **Role contract** at commons `a1a1a1a1`: `crates/x/CONTRACT.md` §6 (`ApprovalAsk {prompt}`)\n- **Vectors** prefrontal tag `elicitation-records-v1-c9`, `test-vectors/elicitation-records-v1/README.md` and `c9/*.{json,jcs}`.\n- plain item `docs/unpinned.md`";
        assert!(refs(text).is_empty());
    }

    #[test]
    fn prose_without_a_pinned_revision_cites_nothing() {
        assert!(refs("Read `docs/plan.md` and `src/lib.rs:1-4`; the run took 1791392739575 ms.\n```\ncommit abc1234 `src/x.rs`\n```").is_empty());
        assert!(refs(
            "An unknown `answer` tag is a failed call; `role.describe` at commit abc1234."
        )
        .is_empty());
    }

    #[test]
    fn explicit_sibling_citations_preserve_root_and_ref_identity() {
        let root = if cfg!(windows) {
            r"C:\registered\Commons"
        } else {
            "/registered/Commons"
        };
        assert_eq!(
            refs(&format!(
                "- `{root}@1234567:dir/`, `{root}@1234567:docs/contract.md:2-4`"
            )),
            vec![
                (
                    Some(root.into()),
                    Revision::Commit("1234567".into()),
                    "dir/".into(),
                    vec![],
                    None
                ),
                (
                    Some(root.into()),
                    Revision::Commit("1234567".into()),
                    "docs/contract.md".into(),
                    vec![(2, 4)],
                    None
                ),
            ]
        );
        assert_eq!(
            refs("`Commons@main:dir/`"),
            vec![(
                Some("commons".into()),
                Revision::Unpinned("main".into()),
                "dir/".into(),
                vec![],
                None
            ),]
        );
        assert_eq!(
            refs("`commons@abcdefabcdef:../outside/`"),
            vec![(
                Some("commons".into()),
                Revision::Commit("abcdefabcdef".into()),
                "../outside/".into(),
                vec![],
                None
            ),]
        );
    }

    #[test]
    fn globs_and_braces_match_inside_segments() {
        let listing = [
            "v/c9/a.json",
            "v/c9/a.jcs",
            "v/c9/deep/b.json",
            "v/README.md",
        ]
        .iter()
        .map(|path| TreeEntry {
            mode: "100644".into(),
            kind: "blob".into(),
            object: String::new(),
            path: (*path).into(),
        })
        .collect::<Vec<_>>();
        let names = |pattern: &str| {
            match_paths(&listing, pattern)
                .iter()
                .map(|e| e.path.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(names("v/c9/*.{json,jcs}").len(), 2);
        assert_eq!(
            names("v/**/*.json"),
            vec!["v/c9/a.json", "v/c9/deep/b.json"]
        );
        assert_eq!(
            names("v/c9/"),
            vec!["v/c9/a.json", "v/c9/a.jcs", "v/c9/deep/b.json"]
        );
    }

    #[test]
    fn secrets_are_refused_and_ordinary_files_are_not() {
        for path in [
            ".env",
            "app/.env.production",
            "deploy/server.pem",
            "keys/id_ed25519",
            "x/.aws/config",
            "credentials.json",
            "tls/site.key",
        ] {
            assert!(refused_secret(path).is_some(), "{path}");
        }
        for path in [
            ".env.example",
            "src/keyboard.rs",
            "src/broca_credentials.rs",
            "docs/CONTRACT.md",
            "Cargo.toml",
        ] {
            assert!(refused_secret(path).is_none(), "{path}");
        }
    }
}
