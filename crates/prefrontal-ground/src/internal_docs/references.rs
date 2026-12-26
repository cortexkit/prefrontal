//! Files a capture did not store because the main checkout held the same bytes. That copy can be
//! gone by the time the delivery is closed: its owner may have removed it, or another settlement
//! had published it, failed and taken it back. So it is looked at again under the publication
//! claim, and a file the main checkout has lost is copied from the worker's checkout.

use super::{
    content_hash, inspect_child, left_out_covers, open_root, parent, parse_with_main_references,
    unchanged, validate_path, CapturedFile, CopiedDocs, DocRefusal, InternalDoc, PreparedDocs,
    SkippedDoc, LEFT_OUT_REASON, SETTLE_FILE_CAP,
};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Result};
use std::path::Path;

pub(super) const LOST_REASON: &str =
    "TODO(ALF): neither the main checkout nor the worktree has this file any more";

/// The references one delivery relies on, and where the worker's own files are.
#[derive(Default)]
pub(super) struct References {
    docs: Vec<InternalDoc>,
    worktree: Option<String>,
}

fn open(root: &File, doc: &InternalDoc) -> Result<Option<File>> {
    validate_path(&doc.path).map_err(std::io::Error::other)?;
    let (directory, name) = parent(root, &doc.path, false)?;
    let file = inspect_child(&directory, &name)?;
    let metadata = file.metadata()?;
    Ok((metadata.is_file() && metadata.len() == doc.size).then_some(file))
}

/// Whether the checkout has the referenced bytes. The execute bit doesn't count: a changed one is
/// its owner's own later edit, and the contents are not lost.
fn holds(root: &File, doc: &InternalDoc) -> bool {
    let Some(hash) = &doc.main_checkout_sha256 else {
        return false;
    };
    open(root, doc)
        .ok()
        .flatten()
        .is_some_and(|mut file| unchanged(&mut file, &format!("file:{hash}")))
}

/// Read a referenced file, but only if it still has the delivered bytes.
fn read(root: &File, doc: &InternalDoc) -> Option<CapturedFile> {
    if doc.size > SETTLE_FILE_CAP as u64 {
        return None;
    }
    let mut bytes = Vec::new();
    open(root, doc)
        .ok()??
        .take(doc.size + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    (doc.main_checkout_sha256.as_deref() == Some(content_hash(&bytes).as_str())).then_some(
        CapturedFile {
            bytes,
            executable: doc.executable,
            size_cap: SETTLE_FILE_CAP,
        },
    )
}

impl References {
    pub(super) fn new(snapshot: &str, worktree: Option<&str>) -> std::result::Result<Self, String> {
        let mut docs = parse_with_main_references(snapshot)?;
        docs.retain(|doc| doc.main_checkout_sha256.is_some());
        Ok(Self {
            docs,
            worktree: worktree.map(str::to_owned),
        })
    }

    /// The worker's checkout is opened anew each time: an open folder can't be deleted on Windows.
    fn worker(&self) -> Option<File> {
        open_root(Path::new(self.worktree.as_ref()?)).ok()
    }

    /// Split the files `main` has lost into those the worker's checkout still has and those that
    /// are gone from both. Call it under the publication claim for an answer that stays true.
    pub(super) fn lost_by(
        &self,
        main: &File,
    ) -> (BTreeMap<String, CapturedFile>, Vec<&InternalDoc>) {
        let mut found = BTreeMap::new();
        let mut gone = Vec::new();
        for doc in self.docs.iter().filter(|doc| !holds(main, doc)) {
            match self.worker().and_then(|worker| read(&worker, doc)) {
                Some(file) => {
                    found.insert(doc.path.clone(), file);
                }
                None => gone.push(doc),
            }
        }
        (found, gone)
    }
}

fn refuse(gone: &[&InternalDoc]) -> DocRefusal {
    DocRefusal {
        code: "internal_doc_reference_lost",
        paths: gone
            .iter()
            .map(|doc| format!("{} · {} bytes", doc.path, doc.size))
            .collect(),
        detail: None,
    }
}

impl PreparedDocs {
    /// Rely on the main checkout's copies that `snapshot` refers to, unless `left_out` names them.
    /// Refuses at once if a file is already gone from both checkouts, before the settlement has
    /// changed anything. `copy` checks again under the claim.
    pub fn rely_on_references(
        &mut self,
        snapshot: &str,
        worktree: Option<&str>,
        left_out: &[String],
    ) -> std::result::Result<(), DocRefusal> {
        let mut references = References::new(snapshot, worktree).map_err(|error| DocRefusal {
            code: "internal_doc_capture_refused",
            paths: vec![error],
            detail: None,
        })?;
        let (left_out, docs): (Vec<_>, Vec<_>) = references.docs.into_iter().partition(|doc| {
            left_out
                .iter()
                .any(|entry| left_out_covers(entry, &doc.path))
        });
        references.docs = docs;
        self.skipped.extend(
            left_out
                .into_iter()
                .filter(|doc| !holds(&self.root, doc))
                .map(|doc| SkippedDoc {
                    path: doc.path,
                    size: doc.size,
                    reason: LEFT_OUT_REASON.into(),
                }),
        );
        let worker = references.worker();
        let gone = references
            .docs
            .iter()
            .filter(|doc| {
                !holds(&self.root, doc)
                    && !worker.as_ref().is_some_and(|worker| {
                        doc.size <= SETTLE_FILE_CAP as u64 && holds(worker, doc)
                    })
            })
            .collect::<Vec<_>>();
        if !gone.is_empty() {
            return Err(refuse(&gone));
        }
        self.references = references;
        Ok(())
    }

    /// Publish the files stored at delivery, and the referenced ones the main checkout has lost.
    pub fn copy(&self) -> std::result::Result<CopiedDocs, DocRefusal> {
        let (lost, gone) = self.references.lost_by(&self.root);
        if !gone.is_empty() {
            return Err(refuse(&gone));
        }
        let mut copied = self.copy_selected_files(&self.files, Some(false), None)?;
        if !lost.is_empty() {
            match self.copy_files(&lost) {
                Ok(more) => copied.append(more),
                Err(refusal) => return Err(refusal.with_kept_versions(copied.roll_back())),
            }
            copied.recovered.extend(lost.into_keys());
        }
        Ok(copied)
    }
}

#[cfg(test)]
#[path = "references_tests.rs"]
mod tests;
