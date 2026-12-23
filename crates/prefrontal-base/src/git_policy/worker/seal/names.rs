use super::{load_path, seal_directory, seal_filename, Seal};
use std::{
    collections::HashSet,
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

type Names = HashSet<String>;
static CACHE: Mutex<NameCache> = Mutex::new(NameCache::EMPTY);

#[cfg(test)]
thread_local! {
    static TEST_CACHE: std::cell::RefCell<NameCache> = const { std::cell::RefCell::new(NameCache::EMPTY) };
}

fn with_cache<T>(run: impl FnOnce(&mut NameCache) -> T) -> T {
    #[cfg(test)]
    if super::TEST_SEAL_DIRECTORY.with_borrow(Option::is_some) {
        return TEST_CACHE.with_borrow_mut(run);
    }
    run(&mut CACHE.lock().unwrap_or_else(|error| error.into_inner()))
}

const WRITE_QUIET_PERIOD: Duration = Duration::from_secs(1);

struct NameCache {
    entry: Option<CachedNames>,
    writers: usize,
}

struct CachedNames {
    stamp: DirectoryStamp,
    names: Arc<Names>,
    last_write: Option<Instant>,
}

pub(super) fn invalidate() {
    with_cache(|cache| cache.entry = None);
}

pub(super) fn write(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let dir = path.parent().expect("seal path has a parent");
    let stem = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .expect("seal name is ASCII");
    with_cache(|cache| cache.begin_write(dir));
    // The temp file changes the stamp before the sync and rename finish. Keep
    // readers on direct probes until all in-process writers have finished.
    let result = crate::private_state::write_private_atomic(path, bytes);
    with_cache(|cache| cache.end_write(dir, result.is_ok().then_some(stem)));
    result
}

impl NameCache {
    const EMPTY: Self = Self {
        entry: None,
        writers: 0,
    };

    fn begin_write(&mut self, dir: &Path) {
        if self.writers == 0
            && self
                .entry
                .as_ref()
                .is_some_and(|entry| DirectoryStamp::read(dir).ok().as_ref() != Some(&entry.stamp))
        {
            // A change before our write is not ours to account for.
            self.entry = None;
        }
        self.writers += 1;
    }

    fn end_write(&mut self, dir: &Path, stem: Option<&str>) {
        self.writers -= 1;
        let Some(stem) = stem else {
            self.entry = None;
            return;
        };
        let Some(entry) = &mut self.entry else { return };
        if !entry.names.contains(stem) {
            Arc::make_mut(&mut entry.names).insert(stem.to_owned());
        }
        if self.writers == 0 {
            if let Ok(stamp) = DirectoryStamp::read(dir) {
                entry.stamp = stamp;
                entry.last_write = Some(Instant::now());
            } else {
                self.entry = None;
            }
        }
    }
}

#[derive(PartialEq, Eq)]
struct DirectoryStamp {
    modified: SystemTime,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl DirectoryStamp {
    fn read(path: &Path) -> io::Result<Self> {
        // Traversing `.` checks search permission, which listing alone need not require.
        #[cfg(unix)]
        let metadata = fs::metadata(path.join("."))?;
        #[cfg(windows)]
        let metadata = fs::symlink_metadata(path)?;
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
            if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return Err(io::Error::other("seal directory is a reparse point"));
            }
        }
        if !metadata.is_dir() {
            return Err(io::Error::other("expected a seal directory"));
        }
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Ok(Self {
            modified: metadata.modified()?,
            #[cfg(unix)]
            identity: (
                metadata.dev(),
                metadata.ino(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            ),
        })
    }
}

pub(in super::super) struct CandidateSeals(Option<Arc<Names>>);

impl CandidateSeals {
    pub(in super::super) fn read() -> Self {
        let directory = seal_directory();
        Self(
            with_cache(|cache| cache.names(&directory, Instant::now()))
                .ok()
                .flatten(),
        )
    }

    pub(in super::super) fn load(&self, checkout: &Path) -> Result<Option<Seal>, String> {
        if self.0.as_ref().is_some_and(|names| names.is_empty()) {
            return Ok(None);
        }
        let filename = seal_filename(checkout);
        let stem = filename
            .strip_suffix(".json")
            .expect("seal filename ends in .json");
        if self.0.as_ref().is_some_and(|names| !names.contains(stem)) {
            return Ok(None);
        }
        load_path(checkout, seal_directory().join(filename))
    }
}

impl NameCache {
    fn names(&mut self, dir: &Path, now: Instant) -> io::Result<Option<Arc<Names>>> {
        if self.writers != 0 {
            return Ok(None);
        }
        let stamp = match DirectoryStamp::read(dir) {
            Ok(stamp) => stamp,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.entry = None;
                return Ok(Some(Arc::default()));
            }
            Err(error) => return Err(error),
        };
        if let Some(entry) = &self.entry {
            if entry.stamp == stamp {
                match entry.last_write {
                    None => return Ok(Some(Arc::clone(&entry.names))),
                    Some(write) if now.duration_since(write) < WRITE_QUIET_PERIOD => {
                        // Another process could have changed names during our write. Cached
                        // misses aren't authoritative again until we list after the burst.
                        return Ok(None);
                    }
                    Some(_) => {}
                }
            }
        }

        let mut names = Names::new();
        #[cfg(test)]
        super::NAME_LISTINGS.set(super::NAME_LISTINGS.get() + 1);
        for entry in fs::read_dir(dir)? {
            let name = PathBuf::from(entry?.file_name());
            let (Some(stem), Some(ext)) = (name.file_stem(), name.extension()) else {
                continue;
            };
            if ext.eq_ignore_ascii_case("json") || ext.eq_ignore_ascii_case("known") {
                if let Some(stem) = stem.to_str() {
                    names.insert(stem.to_ascii_lowercase());
                }
            }
        }
        // If enumeration failed or raced a change, let this lookup use the direct probes.
        if DirectoryStamp::read(dir)? != stamp {
            return Err(io::Error::other(
                "seal directory changed during enumeration",
            ));
        }
        let names = Arc::new(names);
        self.entry = Some(CachedNames {
            stamp,
            names: Arc::clone(&names),
            last_write: None,
        });
        Ok(Some(names))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_external_change_keeps_cached_negatives_unconfirmed_until_quiet() {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let dir = scratch.path();
        let mut cache = NameCache::EMPTY;
        assert!(cache
            .names(dir, Instant::now())
            .unwrap()
            .unwrap()
            .is_empty());

        cache.begin_write(dir);
        fs::write(dir.join("ours.json"), b"{}").unwrap();
        fs::write(dir.join("external.known"), b"worker\n").unwrap();
        assert!(cache.names(dir, Instant::now()).unwrap().is_none());
        cache.end_write(dir, Some("ours"));

        let entry = cache.entry.as_ref().unwrap();
        assert!(entry.names.contains("ours"));
        assert!(!entry.names.contains("external"));
        let now = entry.last_write.unwrap();
        assert!(cache.names(dir, now).unwrap().is_none());

        let rebuilt = cache.names(dir, now + WRITE_QUIET_PERIOD).unwrap().unwrap();
        assert!(rebuilt.contains("external"));
        assert!(rebuilt.contains("ours"));
        assert!(Arc::ptr_eq(
            &rebuilt,
            &cache.names(dir, now + WRITE_QUIET_PERIOD).unwrap().unwrap()
        ));
    }
}
