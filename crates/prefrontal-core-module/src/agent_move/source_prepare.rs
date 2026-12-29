use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, Weak},
};

use cortexkit_role_agent_data::{
    errors::{ErrorBody, InvalidStateDetail, RefusalCode},
    prepare::{PrepareReply, PreparedItem},
    step::Step,
};
use prefrontal_core_store::{
    agent_move::{
        MoveFileJournal, MoveHeader, MovePrepareCheckpoint, FORMAT_V5, PREPARE_SPOOL_PREFIX,
        PRIVATE_FILES,
    },
    AlfonsoCoreStore,
};

use super::{
    invalid_state, private_files, session_ref, stream, unavailable, value, REF_KIND, STREAM,
};

// Ship the reader before enabling the writer, including for self-archives.
pub(super) const WRITE_PRIVATE_FILES: bool = false;

pub(super) fn write_private_files(
    enabled: bool,
    request: &cortexkit_role_agent_data::request::CutRequest,
) -> bool {
    enabled && request.receiver_can_read(FORMAT_V5)
}

type CutLocks = Mutex<HashMap<(PathBuf, String), Weak<tokio::sync::Mutex<()>>>>;

pub(super) async fn lock(root: &Path, cut: &str) -> tokio::sync::OwnedMutexGuard<()> {
    static LOCKS: LazyLock<CutLocks> = LazyLock::new(Mutex::default);
    lock_cut(&LOCKS, root, cut).await
}

pub(super) async fn lock_prepare(root: &Path, cut: &str) -> tokio::sync::OwnedMutexGuard<()> {
    // Serialize duplicate uploads without making abort wait for a remote reply.
    // The store rechecks the cut before saving or finishing prepare.
    static LOCKS: LazyLock<CutLocks> = LazyLock::new(Mutex::default);
    lock_cut(&LOCKS, root, cut).await
}

async fn lock_cut(locks: &CutLocks, root: &Path, cut: &str) -> tokio::sync::OwnedMutexGuard<()> {
    let lock = {
        let mut locks = locks.lock().expect("move lock map poisoned");
        locks.retain(|_, lock| lock.strong_count() > 0);
        let entry = locks.entry((root.to_owned(), cut.to_owned())).or_default();
        entry.upgrade().unwrap_or_else(|| {
            let lock = Arc::new(tokio::sync::Mutex::new(()));
            *entry = Arc::downgrade(&lock);
            lock
        })
    };
    lock.lock_owned().await
}

pub(super) fn spool_path(root: &Path, name: &str) -> PathBuf {
    root.join(".agent-moves").join(name)
}

pub(super) fn checkpoint(
    store: Arc<AlfonsoCoreStore>,
    root: &Path,
    header: &MoveHeader,
    carry_files: bool,
) -> Result<MovePrepareCheckpoint, ErrorBody> {
    let dir = root.join(".agent-moves");
    // The collector cannot remove the unpublished spool before its reference commits.
    let _guard = prefrontal_base::artifacts_v2::blob_lifecycle_lock(root)
        .map_err(|err| unavailable(format!("{err:?}")))?;
    if let Some(staged) = store
        .load_move_prepare_checkpoint(&header.cut_id)
        .map_err(unavailable)?
    {
        return Ok(staged);
    }
    let Some(snapshot) = store.agent_move_snapshot(header).map_err(unavailable)? else {
        return Err(invalid_state(InvalidStateDetail::new(Step::Aborted)));
    };
    let data = private_files::root(&store).map_err(unavailable)?;
    let private = data.as_ref().is_some_and(|_| {
        store
            .runner_head_binding(&header.agent_id)
            .ok()
            .flatten()
            .is_some_and(|binding| {
                prefrontal_base::head_workspace::is_private_workspace(
                    &store,
                    &header.agent_id,
                    Path::new(&binding.project_root),
                )
            })
    });
    let mut exported = if private && carry_files {
        private_files::export::from_workspace(data.as_deref().expect("private workspace data"), &header.agent_id)
            .unwrap_or_else(|error| {
                tracing::warn!(%error, agent = %header.agent_id, "could not read private workspace for move");
                None
            })
    } else {
        None
    };
    prefrontal_base::private_state::create_private_dir(&dir).map_err(unavailable)?;
    let file = tempfile::Builder::new()
        .prefix(PREPARE_SPOOL_PREFIX)
        .tempfile_in(&dir)
        .map_err(unavailable)?;
    let templates = prefrontal_base::inbox::family_a::CoreTemplates::new(Arc::clone(&store));
    let empty = private_files::export::ExportFiles::default();
    let encode = |header: &MoveHeader, exported: &private_files::export::ExportFiles| {
        stream::encode(
            root,
            header,
            &snapshot,
            exported,
            &templates,
            file.reopen().map_err(unavailable)?,
        )
        .map_err(|err| {
            ErrorBody::new(
                RefusalCode::ParticipantFailed,
                format!("could not encode move stream: {err}"),
            )
        })
    };
    let mut wire = header.clone();
    if let Some(files) = exported.as_ref().filter(|files| !files.rows.is_empty()) {
        wire.format = FORMAT_V5.to_owned();
        wire.counts.insert(PRIVATE_FILES.into(), files.rows.len());
    }
    let (mut encoded, mut members) = encode(&wire, exported.as_ref().unwrap_or(&empty))?;
    // Files must not make an otherwise movable cut exceed the stream cap.
    if wire.format == FORMAT_V5 && matches!(encoded, stream::Encoded::OverCap(_)) {
        file.as_file().set_len(0).map_err(unavailable)?;
        wire = header.clone();
        exported = None;
        (encoded, members) = encode(&wire, &empty)?;
    }
    let journal = private.then(|| MoveFileJournal::Source {
        omissions: exported.map(|files| files.omissions),
        archived: None,
    });
    let staged = match encoded {
        stream::Encoded::OverCap(len) => MovePrepareCheckpoint {
            len,
            digest: None,
            spool_name: None,
            reply: value(PrepareReply::new(vec![], vec![])),
        },
        stream::Encoded::Stream { len, digest } => {
            let session = session_ref(&header.agent_id, &header.cut_id);
            let reply = PrepareReply::new(
                vec![PreparedItem::new(
                    REF_KIND,
                    &header.agent_id,
                    session,
                    STREAM,
                    len,
                    digest.clone(),
                    &wire.format,
                    true,
                )],
                vec![],
            );
            let path = super::files::stage(file).map_err(unavailable)?;
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .expect("generated spool name is ASCII");
            MovePrepareCheckpoint {
                len,
                digest: Some(digest),
                spool_name: Some(name.into()),
                reply: value(reply),
            }
        }
    };
    if !store
        .save_move_prepare_checkpoint_with_files(&wire, &staged, &members, journal.as_ref())
        .map_err(unavailable)?
    {
        return Err(invalid_state(InvalidStateDetail::new(Step::Aborted)));
    }
    Ok(staged)
}
