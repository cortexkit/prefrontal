use super::{
    cap_display_rows, content_hash, existing_nested_git_repository, inspect_child, is_script,
    launch_record, open_root, parent, parse_with_main_references, script_is_executable,
    validate_path, CapturedFile, CopiedDocs, InternalDoc, PreparedDocs, NESTED_GIT_PREFIX,
    SETTLE_FILE_CAP,
};
use crate::worktree::{primary_checkout, TaskWorktree};
use std::{collections::BTreeMap, fs::File, io::Read, path::Path};

type CarriedDocuments = (BTreeMap<String, String>, Option<String>);

pub fn carry_snapshot_documents(
    snapshot: String,
    destination_worktree: &str,
    work_item_id: &str,
) -> Result<CarriedDocuments, String> {
    carry_documents(snapshot, destination_worktree, work_item_id, None)
}

pub fn carry_retry_documents(
    snapshot: String,
    worktree: &TaskWorktree,
    work_item_id: &str,
) -> Result<CarriedDocuments, String> {
    carry_documents(
        snapshot,
        &worktree.path,
        work_item_id,
        Some(&worktree.repo_root),
    )
}

fn carry_documents(
    snapshot: String,
    destination: &str,
    work_item_id: &str,
    repo_root: Option<&str>,
) -> Result<CarriedDocuments, String> {
    let references = repo_root
        .map(|_| parse_with_main_references(&snapshot))
        .transpose()?
        .unwrap_or_default()
        .into_iter()
        .filter(|doc| doc.main_checkout_sha256.is_some())
        .collect::<Vec<_>>();
    // Keep differing destination files rather than overwriting them.
    let prepared =
        PreparedDocs::prepare_with_launch_hashes(destination, work_item_id, &[snapshot], None)
            .map_err(|refusal| refusal.launch_message())?;
    // Finding the main checkout calls Git, so do it before claiming the destination.
    let primary = repo_root.filter(|_| !references.is_empty()).map(|root| {
        primary_checkout(root)
            .and_then(|path| open_root(Path::new(&path)).map_err(|error| error.to_string()))
    });
    let _publishing = prepared
        .claim_destination()
        .map_err(|refusal| refusal.launch_message())?;
    let mut copied = prepared
        .copy()
        .map_err(|refusal| refusal.launch_message())?;
    let mut hashes = prepared
        .files
        .iter()
        .map(|(path, file)| {
            let executable = is_script(path).then_some(file.executable);
            let record = launch_record(&content_hash(&file.bytes), executable);
            (carried_path(&copied, path), record)
        })
        .collect::<BTreeMap<_, _>>();

    let mut skips = Vec::new();
    if let Some(primary) = primary {
        // Resolve and copy one reference at a time: references do not spend the capture budget,
        // so their combined bodies need not fit in memory.
        for doc in references {
            let hash = doc
                .main_checkout_sha256
                .as_deref()
                .expect("main checkout reference");
            let result = (|| {
                let primary = primary
                    .as_ref()
                    .map_err(|error| format!("main checkout unavailable: {error}"))?;
                let file = verified_main_document(primary, &doc, hash)?;
                prepared
                    .copy_files(&BTreeMap::from([(doc.path.clone(), file)]))
                    .map_err(|refusal| refusal.launch_message())
            })();
            match result {
                Ok(reference) => {
                    let executable = is_script(&doc.path).then_some(doc.executable);
                    hashes.insert(
                        carried_path(&reference, &doc.path),
                        launch_record(hash, executable),
                    );
                    copied.append(reference);
                }
                Err(reason) => skips.push(format!(
                    "{} · {} bytes · not carried: {reason}",
                    doc.path, doc.size
                )),
            }
        }
    }
    cap_display_rows(&mut skips);
    let notes = copied.settlement_notes((!skips.is_empty()).then(|| skips.join("\n")));
    let notes = super::notes_with_retained_saves(notes, copied.commit());
    Ok((hashes, notes))
}

fn carried_path(copied: &CopiedDocs, path: &str) -> String {
    copied
        .kept_both
        .iter()
        .find(|(source, _)| source == path)
        .map_or(path, |(_, destination)| destination)
        .to_owned()
}

fn verified_main_document(
    primary: &File,
    doc: &InternalDoc,
    hash: &str,
) -> Result<CapturedFile, String> {
    validate_path(&doc.path)?;
    if let Some(directory) =
        existing_nested_git_repository(primary, &doc.path).map_err(main_read_error)?
    {
        return Err(format!("{NESTED_GIT_PREFIX}: {directory}"));
    }
    let changed = "main checkout file changed since capture";
    let (parent, name) = parent(primary, &doc.path, false).map_err(main_read_error)?;
    let file = inspect_child(&parent, &name).map_err(main_read_error)?;
    let metadata = file.metadata().map_err(main_read_error)?;
    let executable = is_script(&doc.path) && script_is_executable(&metadata);
    if !metadata.is_file() || metadata.len() != doc.size || executable != doc.executable {
        return Err(changed.into());
    }
    if doc.size > SETTLE_FILE_CAP as u64 {
        return Err("main checkout file over 256 MiB".into());
    }
    let mut bytes = Vec::new();
    file.take(doc.size + 1)
        .read_to_end(&mut bytes)
        .map_err(main_read_error)?;
    if bytes.len() as u64 != doc.size || content_hash(&bytes) != hash {
        return Err(changed.into());
    }
    Ok(CapturedFile {
        bytes,
        executable,
        size_cap: SETTLE_FILE_CAP,
    })
}

fn main_read_error(error: std::io::Error) -> String {
    if error.kind() == std::io::ErrorKind::NotFound {
        "main checkout file no longer exists".into()
    } else {
        format!("main checkout file could not be read: {error}")
    }
}
