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
    agent_move::{MoveHeader, MovePrepareCheckpoint, PREPARE_SPOOL_PREFIX},
    AlfonsoCoreStore,
};

use super::{invalid_state, session_ref, stream, unavailable, value, REF_KIND, STREAM};

type PrepareLocks = HashMap<(PathBuf, String), Weak<tokio::sync::Mutex<()>>>;

pub(super) async fn lock(root: &Path, cut: &str) -> tokio::sync::OwnedMutexGuard<()> {
    static LOCKS: LazyLock<Mutex<PrepareLocks>> = LazyLock::new(Mutex::default);
    let lock = {
        let mut locks = LOCKS.lock().expect("prepare lock map poisoned");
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
    prefrontal_base::private_state::create_private_dir(&dir).map_err(unavailable)?;
    let file = tempfile::Builder::new()
        .prefix(PREPARE_SPOOL_PREFIX)
        .tempfile_in(&dir)
        .map_err(unavailable)?;
    let templates = prefrontal_base::inbox::family_a::CoreTemplates::new(Arc::clone(&store));
    let (encoded, members) = stream::encode(
        root,
        header,
        snapshot,
        &templates,
        file.reopen().map_err(unavailable)?,
    )
    .map_err(|err| {
        ErrorBody::new(
            RefusalCode::ParticipantFailed,
            format!("could not encode move stream: {err}"),
        )
    })?;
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
                    &header.format,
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
        .save_move_prepare_checkpoint(header, &staged, &members)
        .map_err(unavailable)?
    {
        return Err(invalid_state(InvalidStateDetail::new(Step::Aborted)));
    }
    Ok(staged)
}
