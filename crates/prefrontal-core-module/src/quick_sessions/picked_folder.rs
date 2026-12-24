use std::{
    fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use prefrontal_base::project_root_guard::{inspect_project_root, RootInspectionError};
use subc_protocol::ErrorBody;

use super::refusal;

pub(super) fn daemon_path(path: PathBuf) -> Option<String> {
    let path = prefrontal_process::strip_windows_verbatim_prefix(&path).into_owned();
    let root = cortexkit_paths::ProjectRootId::from_path_allowing_missing(path).ok()?;
    root.as_path().to_str().map(str::to_owned)
}

fn io_refusal(error: io::Error) -> ErrorBody {
    match error.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => refusal("folder_not_found"),
        _ => refusal("folder_unavailable"),
    }
}

fn inspect(path: &Path) -> Result<String, ErrorBody> {
    let canonical = path.canonicalize().map_err(io_refusal)?;
    if !fs::metadata(&canonical).map_err(io_refusal)?.is_dir() {
        return Err(refusal("folder_not_found"));
    }
    inspect_project_root(&canonical).map_err(|error| match error {
        RootInspectionError::TooBroad => refusal("folder_too_broad"),
        RootInspectionError::Unavailable => refusal("folder_unavailable"),
    })?;
    // Stat alone can succeed before the operating system grants access to the
    // directory. Try opening it before starting a chat that needs to use it.
    drop(fs::read_dir(&canonical).map_err(io_refusal)?);
    daemon_path(canonical).ok_or_else(|| refusal("folder_unavailable"))
}

async fn inspect_with_limit(
    limit: Duration,
    probe: impl FnOnce() -> Result<String, ErrorBody> + Send + 'static,
) -> Result<String, ErrorBody> {
    let mut task = tokio::task::spawn_blocking(probe);
    match tokio::time::timeout(limit, &mut task).await {
        Ok(result) => result.map_err(|_| refusal("folder_unavailable"))?,
        Err(_) => {
            // Cancel a probe still in the blocking pool's queue. A filesystem
            // call already waiting on the OS cannot be interrupted here.
            task.abort();
            Err(refusal("folder_unavailable"))
        }
    }
}

pub(super) async fn resolve(folder: &str) -> Result<String, ErrorBody> {
    let path = PathBuf::from(folder);
    if !path.is_absolute() {
        return Err(refusal("folder_not_found"));
    }
    inspect_with_limit(Duration::from_secs(10), move || inspect(&path)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn quick_sessions_picked_folder_requires_an_existing_absolute_directory() {
        let scratch = prefrontal_test_support::ScratchDir::new("picked-folder-check");
        let file = scratch.path().join("file");
        fs::write(&file, b"not a directory").unwrap();
        for path in [
            PathBuf::from("relative"),
            scratch.path().join("missing"),
            file,
        ] {
            assert_eq!(
                resolve(path.to_str().unwrap()).await.unwrap_err().code,
                "folder_not_found",
                "{path:?}"
            );
        }
        let disk = scratch.path().ancestors().last().unwrap();
        assert_eq!(
            resolve(disk.to_str().unwrap()).await.unwrap_err().code,
            "folder_too_broad"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn quick_sessions_picked_folder_uses_the_canonical_target_and_checks_it_for_breadth() {
        let scratch = prefrontal_test_support::ScratchDir::new("picked-folder-alias");
        let alias = scratch.path().join("alias");
        let target = scratch.path().join("chosen");
        fs::create_dir(&target).unwrap();
        std::os::unix::fs::symlink(&target, &alias).unwrap();
        assert_eq!(
            Path::new(&resolve(alias.to_str().unwrap()).await.unwrap()),
            target.canonicalize().unwrap()
        );
        fs::remove_file(&alias).unwrap();
        std::os::unix::fs::symlink("/", &alias).unwrap();
        assert_eq!(
            resolve(alias.to_str().unwrap()).await.unwrap_err().code,
            "folder_too_broad"
        );
    }

    #[tokio::test]
    async fn quick_sessions_picked_folder_times_out_while_the_filesystem_is_blocked() {
        let (unblock, blocked) = tokio::sync::oneshot::channel::<()>();
        let probe = inspect_with_limit(Duration::from_millis(10), move || {
            let _ = blocked.blocking_recv();
            Ok("/folder".into())
        });
        let result = tokio::time::timeout(Duration::from_secs(1), probe).await;
        let _ = unblock.send(());
        let error = result
            .expect("the probe must return before access is granted")
            .unwrap_err();
        assert_eq!(error.code, "folder_unavailable");
    }
}
