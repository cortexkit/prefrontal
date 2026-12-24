//! File persistence helpers. Physical credits are bytes submitted to the OS,
//! not allocated blocks; CoW copies credit only their logical payload.
use prefrontal_core::write_ledger::{self as ledger, Domain};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;

#[derive(Default)]
struct Context {
    scope: String,
    counters: BTreeMap<Domain, ledger::Counter>,
}
thread_local! { static CONTEXT: RefCell<Context> = RefCell::new(Context::default()); }
pub struct Scope(Context, std::marker::PhantomData<std::rc::Rc<()>>);
impl Drop for Scope {
    fn drop(&mut self) {
        CONTEXT.with(|c| {
            *c.borrow_mut() = std::mem::take(&mut self.0);
        });
    }
}
/// Propagate identity through synchronous copy helpers without changing their
/// filesystem API. This guard is not Send and must never span an async await.
pub fn scope(id: &str) -> Scope {
    let previous = CONTEXT.with(|c| {
        std::mem::replace(
            &mut *c.borrow_mut(),
            Context {
                scope: id.into(),
                counters: BTreeMap::new(),
            },
        )
    });
    Scope(previous, std::marker::PhantomData)
}
pub fn credit(domain: Domain, scope: &str, logical: u64, physical: u64) {
    CONTEXT.with(|c| {
        let mut c = c.borrow_mut();
        if !scope.is_empty() && scope != c.scope {
            ledger::credit(domain, scope, logical, physical);
            return;
        }
        if let Some(counter) = c.counters.get(&domain) {
            counter.credit(logical, physical);
        } else {
            let counter = ledger::register(domain, c.scope.clone());
            counter.credit(logical, physical);
            c.counters.insert(domain, counter);
        }
    });
}

pub fn write(
    domain: Domain,
    scope: &str,
    path: impl AsRef<Path>,
    bytes: impl AsRef<[u8]>,
) -> io::Result<()> {
    let bytes = bytes.as_ref();
    std::fs::write(path, bytes)?;
    credit(domain, scope, bytes.len() as u64, bytes.len() as u64);
    Ok(())
}
pub fn copy(
    domain: Domain,
    scope: &str,
    from: impl AsRef<Path>,
    to: impl AsRef<Path>,
) -> io::Result<u64> {
    let bytes = std::fs::copy(from, to)?;
    credit(domain, scope, bytes, 0);
    Ok(bytes)
}
/// Low-level hydration helpers do not carry task identity. Classify their payload
/// by the destination tree, leaving the scope empty rather than inventing an ID.
pub fn hydration_domain(path: &Path) -> Domain {
    if path.components().any(|c| c.as_os_str() == "node_modules") {
        Domain::NodeModulesClone
    } else if path
        .components()
        .any(|c| matches!(c.as_os_str().to_str(), Some("target" | "dist" | "build")))
    {
        Domain::BuildOutputSeed
    } else {
        Domain::WorktreeHydration
    }
}
/// Logical bytes of the regular files under `path`. It visits every entry, so
/// callers keep the result (dependency install receipts do) instead of walking
/// the same tree again.
/// Symlinks are not followed: they neither copy their referents nor own those bytes.
pub fn tree_payload(path: &Path) -> u64 {
    #[cfg(test)]
    TREE_PAYLOAD_WALKS.with(|walks| walks.set(walks.get() + 1));
    tree_payload_walk(path)
}

fn tree_payload_walk(path: &Path) -> u64 {
    #[cfg(any(test, feature = "test-support"))]
    observe_hydration_walk(path);
    let Some(meta) = payload_metadata(path) else {
        return 0;
    };
    if meta.is_file() {
        return meta.len();
    }
    if !meta.is_dir() {
        return 0;
    }
    std::fs::read_dir(path)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .fold(0_u64, |n, e| n.saturating_add(tree_payload_walk(&e.path())))
}

/// No-follow metadata for payload accounting, excluding Windows junctions and
/// other reparse points as well as symlink referents.
pub(crate) fn payload_metadata(path: &Path) -> Option<std::fs::Metadata> {
    #[cfg(test)]
    TREE_PAYLOAD_ENTRIES.with(|entries| entries.set(entries.get() + 1));
    let meta = std::fs::symlink_metadata(path).ok()?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return None;
        }
    }
    Some(meta)
}

#[cfg(test)]
thread_local! {
    static TREE_PAYLOAD_WALKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TREE_PAYLOAD_ENTRIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub fn take_tree_payload_entries() -> usize {
    TREE_PAYLOAD_ENTRIES.with(|entries| entries.replace(0))
}

#[cfg(any(test, feature = "test-support"))]
type WalkObserver = std::sync::Arc<dyn Fn() + Send + Sync>;

#[cfg(any(test, feature = "test-support"))]
fn walk_observers() -> &'static std::sync::Mutex<BTreeMap<std::path::PathBuf, WalkObserver>> {
    static OBSERVERS: std::sync::OnceLock<
        std::sync::Mutex<BTreeMap<std::path::PathBuf, WalkObserver>>,
    > = std::sync::OnceLock::new();
    OBSERVERS.get_or_init(Default::default)
}

#[cfg(any(test, feature = "test-support"))]
pub struct HydrationWalkObserver(std::path::PathBuf);

#[cfg(any(test, feature = "test-support"))]
impl Drop for HydrationWalkObserver {
    fn drop(&mut self) {
        walk_observers().lock().unwrap().remove(&self.0);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn on_hydration_walk(path: &Path, observer: WalkObserver) -> HydrationWalkObserver {
    assert!(walk_observers()
        .lock()
        .unwrap()
        .insert(path.to_owned(), observer)
        .is_none());
    HydrationWalkObserver(path.to_owned())
}

#[cfg(any(test, feature = "test-support"))]
pub fn observe_hydration_walk(path: &Path) {
    let observer = walk_observers().lock().unwrap().get(path).cloned();
    if let Some(observer) = observer {
        observer();
    }
}

/// Trees `tree_payload` walked on this thread since the last call.
#[cfg(test)]
pub fn take_tree_payload_walks() -> usize {
    TREE_PAYLOAD_WALKS.with(|walks| walks.replace(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_entry_counter_counts_files_directories_and_unfollowed_links() {
        let scratch = prefrontal_core_store::ScratchDir::new("payload-walk-entries");
        let tree = scratch.path().join("tree");
        std::fs::create_dir_all(tree.join("nested")).unwrap();
        std::fs::write(tree.join("nested/file"), b"12345").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("nested", tree.join("link")).unwrap();
        #[cfg(windows)]
        crate::worktree::hydration_fs::windows::junction_for_test(
            &tree.join("nested"),
            &tree.join("link"),
        );
        take_tree_payload_entries();
        assert_eq!(tree_payload(&tree), 5);
        assert_eq!(take_tree_payload_entries(), 4);
    }

    #[test]
    fn file_seams_credit_real_bytes_and_restore_nested_scope() {
        let scratch = prefrontal_core_store::ScratchDir::new("write-ledger-files");
        let _outer = scope("ledger-file-project");
        write(
            Domain::EvidenceFreeze,
            "",
            scratch.path().join("source"),
            b"frozen evidence",
        )
        .unwrap();
        {
            let _inner = scope("ledger-file-task");
            copy(
                Domain::BuildOutputSeed,
                "",
                scratch.path().join("source"),
                scratch.path().join("seed"),
            )
            .unwrap();
        }
        write(
            Domain::WorktreeHydration,
            "",
            scratch.path().join("marker"),
            b"complete\n",
        )
        .unwrap();
        let rows = ledger::registry().pending();
        let evidence = rows
            .iter()
            .find(|r| r.domain == "evidence_freeze" && r.scope_id == "ledger-file-project")
            .unwrap();
        assert_eq!((evidence.logical_bytes, evidence.physical_bytes), (15, 15));
        let seed = rows
            .iter()
            .find(|r| r.domain == "build_output_seed" && r.scope_id == "ledger-file-task")
            .unwrap();
        assert_eq!((seed.logical_bytes, seed.physical_bytes), (15, 0));
        let marker = rows
            .iter()
            .find(|r| r.domain == "worktree_hydration" && r.scope_id == "ledger-file-project")
            .unwrap();
        assert_eq!((marker.logical_bytes, marker.physical_bytes), (9, 9));
        assert_eq!(
            hydration_domain(Path::new("/root/node_modules/pkg/a.js")),
            Domain::NodeModulesClone
        );
        assert_eq!(
            hydration_domain(Path::new("/root/target/debug/a")),
            Domain::BuildOutputSeed
        );
    }
}
