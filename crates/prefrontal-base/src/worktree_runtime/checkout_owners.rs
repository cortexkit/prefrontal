use prefrontal_core_store::AlfonsoCoreStore;
use std::path::Path;
use std::sync::OnceLock;

type TaskPaths = Result<Vec<(String, String)>, String>;

/// A sweep's lazy candidate precheck. Scheduled removal uses a fresh instance
/// so an owner that arrived after the sweep's first read can still veto deletion.
#[derive(Default)]
pub struct CheckoutTaskOwners(OnceLock<TaskPaths>);

impl CheckoutTaskOwners {
    pub fn in_use(
        &self,
        store: &AlfonsoCoreStore,
        task_id: &str,
        path: &str,
        canonical: &Path,
    ) -> Result<bool, String> {
        let owners = self.0.get_or_init(|| {
            store
                .list_unfinalized_worktree_paths()
                .map_err(|error| error.to_string())
        });
        for (owner, other) in owners.as_ref().map_err(Clone::clone)? {
            if owner == task_id {
                continue;
            }
            if other == path {
                return Ok(true);
            }
            match std::fs::canonicalize(other) {
                Ok(path) if path == canonical => return Ok(true),
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        Ok(false)
    }
}
