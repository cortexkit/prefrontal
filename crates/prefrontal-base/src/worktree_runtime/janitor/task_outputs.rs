use super::{PREFRONTAL_MODULE_ID, TASK_OUTPUT_PRUNE_CHUNK, TASK_OUTPUT_RETENTION_MS};
use crate::task_output::LEFTOVERS_PATCH_SUFFIX;
use crate::worktree::hydration_fs::{ArtifactDirectory, Kind};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Instant;

const CONSULT_OUTPUT_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const FOLDERS_PER_SOURCE: usize = 64;

#[derive(Default)]
pub(super) struct FolderCursors {
    placement: Option<PathBuf>,
    task: String,
    consult: String,
}

impl FolderCursors {
    pub(super) fn next(
        &mut self,
        store: &AlfonsoCoreStore,
        projects: &BTreeSet<PathBuf>,
    ) -> BTreeSet<PathBuf> {
        use std::ops::Bound::{Excluded, Unbounded};
        let lower = self.placement.as_ref().map_or(Unbounded, Excluded);
        let mut folders: BTreeSet<_> = projects
            .range::<PathBuf, _>((lower, Unbounded))
            .take(FOLDERS_PER_SOURCE)
            .cloned()
            .collect();
        self.placement = folders
            .last()
            .filter(|_| folders.len() == FOLDERS_PER_SOURCE)
            .cloned();

        for folder in page(&mut self.task, "task parent", |after| {
            store.task_output_parent_directories(after, FOLDERS_PER_SOURCE)
        })
        .into_iter()
        .chain(page(&mut self.consult, "consult caller", |after| {
            store.consult_output_caller_directories(after, FOLDERS_PER_SOURCE)
        }))
        .map(prefrontal_core::stored_path::resolve_stored_path)
        .filter(|path| path.is_absolute())
        {
            folders.insert(folder);
        }
        folders
    }
}

fn page(
    cursor: &mut String,
    source: &str,
    list: impl FnOnce(&str) -> Result<Vec<String>, CoreStoreError>,
) -> Vec<String> {
    match list(cursor) {
        Ok(directories) => {
            if directories.len() == FOLDERS_PER_SOURCE {
                cursor.clone_from(directories.last().unwrap());
            } else {
                cursor.clear();
            }
            directories
        }
        Err(error) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not read {source} folders for output retention: {error}");
            Vec::new()
        }
    }
}

#[derive(Default)]
pub(super) struct Counts {
    leftovers_patches: usize,
    worker_transcripts: usize,
    consult_reports: usize,
    consult_diagnostics: usize,
    consult_evidence_manifests: usize,
    campaign_folders: usize,
}

impl Counts {
    pub(super) fn add(&mut self, counts: Self) {
        self.leftovers_patches += counts.leftovers_patches;
        self.worker_transcripts += counts.worker_transcripts;
        self.consult_reports += counts.consult_reports;
        self.consult_diagnostics += counts.consult_diagnostics;
        self.consult_evidence_manifests += counts.consult_evidence_manifests;
        self.campaign_folders += counts.campaign_folders;
    }

    pub(super) fn report(&self) {
        eprintln!(
        "[{PREFRONTAL_MODULE_ID}] INFO: task output pruning removed leftovers_patches={} worker_transcripts={} consult_reports={} consult_diagnostics={} consult_evidence_manifests={} campaign_folders={}",
        self.leftovers_patches,
        self.worker_transcripts,
        self.consult_reports,
        self.consult_diagnostics,
        self.consult_evidence_manifests,
        self.campaign_folders,
        );
    }
}

enum Artifact<'a> {
    LeftoversPatch,
    Transcript(&'a str),
    Report(&'a str),
    Diagnostics(&'a str),
    EvidenceManifest(&'a str),
    CampaignFolder(&'a str),
}

impl<'a> Artifact<'a> {
    fn from_name(name: &'a str) -> Option<Self> {
        if name.ends_with(LEFTOVERS_PATCH_SUFFIX) {
            return Some(Self::LeftoversPatch);
        }
        if let Some(id) = name.strip_suffix(".md").filter(|id| id.starts_with("bg_")) {
            return valid_id(id).then_some(Self::Transcript(id));
        }
        let name = name.strip_prefix("consult-")?;
        let (id, kind) = if let Some(id) = name.strip_suffix(".diagnostics.json") {
            (id, Self::Diagnostics(id))
        } else if let Some(id) = name.strip_suffix(".evidence-manifest.md") {
            (id, Self::EvidenceManifest(id))
        } else if let Some(id) = name.strip_suffix(".md") {
            (id, Self::Report(id))
        } else {
            (name, Self::CampaignFolder(name))
        };
        valid_id(id).then_some(kind)
    }

    fn cutoff(&self, now: i64) -> (i64, u32) {
        let age = match self {
            Self::LeftoversPatch | Self::Transcript(_) => TASK_OUTPUT_RETENTION_MS,
            _ => CONSULT_OUTPUT_RETENTION_MS,
        };
        let cutoff = now.saturating_sub(age);
        (
            cutoff.div_euclid(1_000),
            cutoff.rem_euclid(1_000) as u32 * 1_000_000,
        )
    }

    fn kind(&self) -> Kind {
        match self {
            Self::CampaignFolder(_) => Kind::Directory,
            _ => Kind::File,
        }
    }

    fn has_live_owner(&self, store: &AlfonsoCoreStore) -> Result<bool, CoreStoreError> {
        match self {
            Self::LeftoversPatch => Ok(false),
            Self::Transcript(id) => store.has_live_task_output_owner(id),
            Self::Report(id)
            | Self::Diagnostics(id)
            | Self::EvidenceManifest(id)
            | Self::CampaignFolder(id) => store.has_live_consult_output_owner(id),
        }
    }

    fn count(self, counts: &mut Counts) {
        *match self {
            Self::LeftoversPatch => &mut counts.leftovers_patches,
            Self::Transcript(_) => &mut counts.worker_transcripts,
            Self::Report(_) => &mut counts.consult_reports,
            Self::Diagnostics(_) => &mut counts.consult_diagnostics,
            Self::EvidenceManifest(_) => &mut counts.consult_evidence_manifests,
            Self::CampaignFolder(_) => &mut counts.campaign_folders,
        } += 1;
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub(super) fn prune_folder(
    store: &AlfonsoCoreStore,
    folder: &Path,
    directory: &ArtifactDirectory,
    now: i64,
    deadline: Instant,
    counts: &mut Counts,
) -> io::Result<()> {
    let mut budget = TASK_OUTPUT_PRUNE_CHUNK;
    for name in directory.names()? {
        if budget == 0 || Instant::now() >= deadline {
            break;
        }
        let Some(artifact) = name.to_str().and_then(Artifact::from_name) else {
            continue;
        };
        match prune_entry(store, directory, &name, &artifact, now, &mut budget) {
            Ok(true) => artifact.count(counts),
            Ok(false) => {}
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not prune task output {}: {error}",
                folder
                    .join(crate::task_output::OUTPUT_DIR)
                    .join(name)
                    .display()
            ),
        }
    }
    Ok(())
}

fn prune_entry(
    store: &AlfonsoCoreStore,
    directory: &ArtifactDirectory,
    name: &OsStr,
    artifact: &Artifact<'_>,
    now: i64,
    budget: &mut usize,
) -> io::Result<bool> {
    let kind = artifact.kind();
    let cutoff = Some(artifact.cutoff(now));
    if !directory.matches(name, kind, cutoff)?
        || artifact.has_live_owner(store).map_err(io::Error::other)?
    {
        return Ok(false);
    }
    *budget -= 1;
    directory.remove(name, kind, cutoff)
}
