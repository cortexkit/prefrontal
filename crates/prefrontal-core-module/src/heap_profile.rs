//! Opt-in allocation stacks and high-water snapshots. No profiler is linked in
//! a normal build; the feature's allocator starts sampling before `main`.

use std::fs::{DirBuilder, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

// Library unit tests wrap the same allocator with their per-thread accounting.
#[cfg(not(test))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// Keep jemalloc's prefixed symbols, so C libraries retain their own allocator.
// A compiled-in configuration records boot allocations without relying on
// environment variables supplied by the process supervisor.
#[export_name = "_rjem_malloc_conf"]
pub static MALLOC_CONF: &[u8] = b"prof:true,prof_active:true,lg_prof_sample:19\0";

pub const OP: &str = "debug.heap_profile";
const HIGH_WATER_STEP: usize = 64 * 1024 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, serde::Serialize)]
pub struct HeapProfile {
    pub path: PathBuf,
    pub allocated_bytes: usize,
}

pub fn allocated_bytes() -> Result<usize, String> {
    tikv_jemalloc_ctl::epoch::advance().map_err(|error| error.to_string())?;
    tikv_jemalloc_ctl::stats::allocated::read().map_err(|error| error.to_string())
}

/// Write a symbolized, gzipped pprof snapshot. Call only from a blocking thread:
/// symbolization and file I/O must not hold a core async executor thread.
pub fn dump(data_dir: &Path) -> Result<HeapProfile, String> {
    let ctl = jemalloc_pprof::PROF_CTL
        .as_ref()
        .ok_or_else(|| "jemalloc profiling is not enabled".to_owned())?;
    let mut ctl = ctl.blocking_lock();
    if !ctl.activated() {
        return Err("jemalloc profiling is not active".to_owned());
    }
    // Measure before conversion allocates buffers for the profile itself.
    let allocated_bytes = allocated_bytes()?;
    let bytes = ctl.dump_pprof().map_err(|error| error.to_string())?;
    let directory = data_dir.join("heap-profiles");
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&directory)
        .map_err(|error| error.to_string())?;
    let timestamp = chrono::Utc::now().format("%Y%m%dT%H%M%S%.9fZ");
    let path = directory.join(format!("{timestamp}.pb.gz"));
    // Never overwrite a previous snapshot, including after a clock adjustment.
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(|error| error.to_string())?;
    if let Err(error) = file.write_all(&bytes).and_then(|()| file.sync_all()) {
        let _ = std::fs::remove_file(&path);
        return Err(error.to_string());
    }
    Ok(HeapProfile {
        path,
        allocated_bytes,
    })
}

impl crate::manager_runtime::ManagerRuntime {
    /// The wire handler admits the operator before reaching this blocking work.
    pub async fn heap_profile_dump(&self) -> Result<HeapProfile, String> {
        let data_dir = self
            .data_dir()
            .ok_or_else(|| "core store has no data directory".to_owned())?
            .to_path_buf();
        tokio::task::spawn_blocking(move || dump(&data_dir))
            .await
            .map_err(|error| error.to_string())?
    }
}

#[derive(Default)]
struct HighWater {
    peak: usize,
    last_dump: usize,
}

impl HighWater {
    fn observe(&mut self, allocated: usize) -> bool {
        if allocated <= self.peak {
            return false;
        }
        self.peak = allocated;
        if allocated.saturating_sub(self.last_dump) < HIGH_WATER_STEP {
            return false;
        }
        self.last_dump = allocated;
        true
    }
}

/// Start before store initialization so boot growth is observed too. Sampling
/// has already been active since process launch. Polling avoids allocator hooks
/// doing I/O; peaks shorter than one poll can be missed. Only new live-allocation
/// peaks at least 64 MiB above the last automatic attempt trigger a snapshot.
pub fn start_high_water_monitor(data_dir: PathBuf) -> std::io::Result<()> {
    std::thread::Builder::new()
        .name("heap-profile".to_owned())
        .spawn(move || {
            let mut high_water = HighWater::default();
            loop {
                match allocated_bytes() {
                    Ok(allocated) if high_water.observe(allocated) => match dump(&data_dir) {
                        Ok(profile) => tracing::info!(
                            path = %profile.path.display(),
                            allocated_bytes = profile.allocated_bytes,
                            "heap high-water profile written"
                        ),
                        Err(error) => tracing::warn!(%error, "heap high-water profile failed"),
                    },
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(%error, "heap high-water monitor stopped");
                        break;
                    }
                }
                std::thread::sleep(POLL_INTERVAL);
            }
        })
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn heap_profile_high_water_requires_new_peaks_and_64_mib_growth() {
        let mut water = HighWater::default();
        let step = 67_108_864;
        assert!(!water.observe(step - 1));
        assert!(water.observe(step));
        assert!(!water.observe(step));
        assert!(!water.observe(step / 2));
        assert!(!water.observe(2 * step - 1));
        assert!(water.observe(2 * step));
        assert!(!water.observe(step));
        assert!(!water.observe(2 * step));
        assert!(water.observe(4 * step));
        assert!(!water.observe(4 * step + 1));
    }

    #[test]
    fn heap_profile_dump_is_active_sampled_gzip_and_private() {
        let ctl = jemalloc_pprof::PROF_CTL.as_ref().unwrap().blocking_lock();
        assert!(ctl.activated());
        assert_eq!(ctl.lg_sample(), 19);
        drop(ctl);
        let root = tempfile::Builder::new()
            .prefix("heap-profile-")
            .tempdir_in(prefrontal_test_support::scratch_root())
            .unwrap();
        let allocation = vec![42u8; 8 * 1024 * 1024];
        let profile = dump(root.path()).unwrap();
        assert!(profile.allocated_bytes >= allocation.len());
        assert_eq!(
            profile.path.parent().unwrap(),
            root.path().join("heap-profiles")
        );
        assert!(profile.path.to_string_lossy().ends_with("Z.pb.gz"));
        let bytes = std::fs::read(&profile.path).unwrap();
        assert_eq!(&bytes[..2], &[0x1f, 0x8b]);
        for (path, mode) in [
            (&profile.path, 0o600),
            (&profile.path.parent().unwrap().to_path_buf(), 0o700),
        ] {
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                mode
            );
        }
        let another = dump(root.path()).unwrap();
        assert_ne!(profile.path, another.path);
        std::hint::black_box(allocation);
    }
}
