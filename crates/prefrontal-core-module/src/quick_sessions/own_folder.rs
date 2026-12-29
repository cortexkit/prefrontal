use std::{
    fs, io,
    path::{Path, PathBuf},
};

use prefrontal_base::{private_state, test_paths, worktree, worktree::quick_session_folders};

use super::{refusal, AlfonsoCoreStore, ErrorBody, StoredSession};

struct Workspace {
    parent: PathBuf,
    path: PathBuf,
    spelling: String,
}

impl Workspace {
    fn for_session(root: &Path, id: &str) -> io::Result<Self> {
        Self::at(root, id, false)
    }

    fn at(root: &Path, id: &str, fresh: bool) -> io::Result<Self> {
        if !quick_session_folders::valid_id(id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid quick session id",
            ));
        }
        let parent = root.join(quick_session_folders::DIR);
        let path = parent.join(id);
        // A linked parent could redirect every session. Reject links before
        // normalizing the path to the form the daemon puts in scope stamps.
        for component in [root, parent.as_path(), path.as_path()] {
            match fs::symlink_metadata(component) {
                Ok(_) if fresh && component == path.as_path() => {
                    return Err(io::Error::from(io::ErrorKind::AlreadyExists));
                }
                Ok(metadata) if real_directory(&metadata) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "quick session workspace is not a real directory",
                    ))
                }
            }
        }
        let spelling = cortexkit_paths::ProjectRootId::from_path_allowing_missing(&path)
            .map_err(io::Error::other)?
            .as_path()
            .to_str()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "quick session workspace is not UTF-8",
                )
            })?
            .to_owned();
        Ok(Self {
            parent,
            path,
            spelling,
        })
    }
}

pub(super) fn root(store: &AlfonsoCoreStore) -> io::Result<PathBuf> {
    if test_paths::scratch_path("worktrees").is_some() {
        return store
            .module_data_dir()
            .map_err(io::Error::other)?
            .map(|path| path.join("worktrees"))
            .ok_or_else(|| io::Error::other("test store has no scratch directory"));
    }
    // File tools treat the default worktree root as the person's code, so tools
    // and sandboxed commands can work here but not in the module's private state.
    Ok(worktree::default_worktree_root())
}

fn real_directory(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const REPARSE_POINT: u32 = 0x400;
        if metadata.file_attributes() & REPARSE_POINT != 0 {
            return false;
        }
    }
    metadata.is_dir() && !metadata.file_type().is_symlink()
}

pub(super) fn folder_error(id: &str, error: io::Error) -> ErrorBody {
    tracing::warn!(session_id = %id, %error, "quick session workspace operation failed");
    refusal("session_store_unavailable")
}

pub(super) fn spelling(store: &AlfonsoCoreStore, id: &str) -> Result<String, ErrorBody> {
    root(store)
        .and_then(|root| Workspace::for_session(&root, id))
        .map(|workspace| workspace.spelling)
        .map_err(|error| folder_error(id, error))
}

pub(super) fn create(store: &AlfonsoCoreStore, row: &StoredSession) -> Result<(), ErrorBody> {
    if !row.own_folder {
        return Ok(());
    }
    let root = root(store).map_err(|error| folder_error(&row.id, error))?;
    let workspace = Workspace::for_session(&root, &workspace_id(&row.id, row.scope_epoch))
        .map_err(|error| folder_error(&row.id, error))?;
    if workspace.spelling != row.folder {
        return Err(folder_error(
            &row.id,
            io::Error::other("quick session workspace does not match the stored folder"),
        ));
    }
    private_state::create_private_dir(&workspace.parent)
        .and_then(|()| private_state::create_private_dir(&workspace.path))
        .map_err(|error| folder_error(&row.id, error))
}

fn workspace_id(id: &str, epoch: u64) -> String {
    if epoch == 1 {
        id.to_owned()
    } else {
        format!("{id}-restored-{epoch}")
    }
}

/// A restore never erases or reuses a workspace. Reserve the epoch before
/// creating its folder so a restart can continue with the same unused path.
pub(crate) fn create_restored(
    store: &AlfonsoCoreStore,
    session: &prefrontal_core_store::restored::RestoredQuickFolder,
) -> io::Result<Option<String>> {
    let root = root(store)?;
    let mut occupied = 0;
    while let Some(epoch) = store
        .reserve_restored_quick_epoch(session, occupied)
        .map_err(io::Error::other)?
    {
        let workspace = match Workspace::at(&root, &workspace_id(&session.id, epoch), true) {
            Ok(workspace) => workspace,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                occupied = epoch;
                continue;
            }
            Err(error) => return Err(error),
        };
        private_state::create_private_dir(&workspace.parent)?;
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&workspace.path) {
            Ok(()) => {
                #[cfg(windows)]
                private_state::create_private_dir(&workspace.path)?;
                return Ok(Some(workspace.spelling));
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => occupied = epoch,
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

/// The folder that Prefrontal made for the session, and the root it lies under.
/// `None` for a session that works in another folder.
fn assigned(
    store: &AlfonsoCoreStore,
    row: &StoredSession,
) -> Result<Option<(PathBuf, Workspace)>, ErrorBody> {
    if !row.own_folder {
        return Ok(None);
    }
    let root = root(store).map_err(|error| folder_error(&row.id, error))?;
    let workspace = Workspace::for_session(&root, &workspace_id(&row.id, row.scope_epoch))
        .map_err(|error| folder_error(&row.id, error))?;
    if workspace.spelling != row.folder {
        tracing::warn!(session_id = %row.id, "leaving a quick session folder that does not match its workspace");
        return Ok(None);
    }
    Ok(Some((root, workspace)))
}

/// Remove the folder of a session whose runner never got the first message. The
/// session wrote nothing there, so any file in it is somebody else's.
pub(super) fn remove_empty(store: &AlfonsoCoreStore, row: &StoredSession) -> Result<(), ErrorBody> {
    let Some((_, workspace)) = assigned(store, row)? else {
        return Ok(());
    };
    match fs::remove_dir(&workspace.path) {
        Err(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty => {
            tracing::warn!(session_id = %row.id, "leaving the folder of a quick session that never started, because it has files");
            Ok(())
        }
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(folder_error(&row.id, error)),
        _ => Ok(()),
    }
}

pub(super) fn remove(store: &AlfonsoCoreStore, row: &StoredSession) -> Result<(), ErrorBody> {
    let Some((root, _)) = assigned(store, row)? else {
        return Ok(());
    };
    let shared = store
        .quick_session_folder_shared(&row.id, &row.folder)
        .map_err(super::store_error)?;
    if shared {
        tracing::info!(session_id = %row.id, "leaving a quick session's folder that another session or a project uses");
        return Ok(());
    }
    quick_session_folders::remove(&root, &workspace_id(&row.id, row.scope_epoch))
        .map_err(|error| folder_error(&row.id, error))
}
