use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use prefrontal_core_store::agent_registry::{AgentResidence, ResidenceHarness};
use rand_core::{OsRng, RngCore};

use crate::digest_hex::sha256_hex;
use crate::machine_binding::{MachineBindingRegistry, ResidenceBinding};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Runner-head addresses are written by core, not reported by a host plugin.
/// Their session and project root do not carry a separate project-id stamp.
pub fn is_runner_written_head_harness(harness: ResidenceHarness) -> bool {
    prefrontal_core_store::agent_registry::is_thalamus_runner_head_harness(harness.as_str())
        || harness == ResidenceHarness::Broca
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveRun {
    pub kind: String,
    pub since_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainResult {
    pub drained: bool,
    pub active_run: Option<ActiveRun>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Delivery<'a> {
    pub delivery_id: &'a str,
    pub body: &'a Map<String, Value>,
    pub urgency: &'a str,
}

/// The reason a residence probe gives when the host doesn't know the
/// residence's OpenCode session at all.
pub const OPENCODE_SESSION_MISSING: &str = "opencode_session_missing";
pub const RUNNER_SESSION_MISSING: &str = "runner_session_missing";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResidenceError {
    pub code: &'static str,
    pub reason: String,
    pub active_run: Option<ActiveRun>,
}

impl ResidenceError {
    pub fn health_unreachable(reason: impl Into<String>) -> Self {
        Self {
            code: "health_unreachable",
            reason: reason.into(),
            active_run: None,
        }
    }

    pub fn transient_transport(reason: impl Into<String>) -> Self {
        Self {
            code: "transient_transport_failure",
            reason: reason.into(),
            active_run: None,
        }
    }

    pub fn activation_gap(reason: impl Into<String>) -> Self {
        Self {
            code: "activation_gap",
            reason: reason.into(),
            active_run: None,
        }
    }

    pub fn probe_timeout(operation: &str) -> Self {
        Self {
            code: "residence_probe_timeout",
            reason: format!("residence probe '{operation}' exceeded its deadline"),
            active_run: None,
        }
    }

    /// Whether the host reported that the residence's session doesn't exist.
    pub fn is_session_missing(&self) -> bool {
        self.code == "health_unreachable"
            && matches!(
                self.reason.as_str(),
                OPENCODE_SESSION_MISSING | RUNNER_SESSION_MISSING
            )
    }

    pub fn source_active(active_run: ActiveRun) -> Self {
        Self {
            code: "source_active",
            reason: "the source residence has an active run".to_owned(),
            active_run: Some(active_run),
        }
    }
}

pub trait ResidenceDriver: Send + Sync {
    fn deliver(
        &self,
        residence: &AgentResidence,
        delivery: Delivery<'_>,
    ) -> Result<(), ResidenceError>;
    fn health(&self, residence: &AgentResidence) -> Result<(), ResidenceError>;
    fn materialize(&self, residence: &AgentResidence) -> Result<(), ResidenceError>;
    fn drain(&self, residence: &AgentResidence) -> Result<DrainResult, ResidenceError>;

    fn active_run(&self, residence: &AgentResidence) -> Result<Option<ActiveRun>, ResidenceError> {
        Ok(self.drain(residence)?.active_run)
    }

    /// A driver may expose bytes discovered after its cooperative drain. They are
    /// quarantined beside the durable flip row and are never fed to materialize.
    fn take_divergent_tail(
        &self,
        _residence: &AgentResidence,
    ) -> Result<Option<Vec<u8>>, ResidenceError> {
        Ok(None)
    }
}

pub trait ResidenceDriverRegistry: Send + Sync {
    fn driver(&self, harness: ResidenceHarness) -> Arc<dyn ResidenceDriver>;
}

/// Carriage for residences bound to a paired machine. Production deliberately
/// refuses every verb until a paired machine has live carriage behind this seam.
pub trait RemoteResidenceTransport: Send + Sync {
    fn deliver(
        &self,
        residence: &AgentResidence,
        delivery: Delivery<'_>,
    ) -> Result<(), ResidenceError>;
    fn health(&self, residence: &AgentResidence) -> Result<(), ResidenceError>;
    fn materialize(&self, residence: &AgentResidence) -> Result<(), ResidenceError>;
    fn drain(&self, residence: &AgentResidence) -> Result<DrainResult, ResidenceError>;
    fn active_run(&self, residence: &AgentResidence) -> Result<Option<ActiveRun>, ResidenceError>;

    fn take_divergent_tail(
        &self,
        _residence: &AgentResidence,
    ) -> Result<Option<Vec<u8>>, ResidenceError> {
        Ok(None)
    }
}

/// The production binding is intentionally honest: a paired machine alone does
/// not create a carriage channel that could safely receive residence mutations.
pub struct ProductionRemoteResidenceTransport;

impl RemoteResidenceTransport for ProductionRemoteResidenceTransport {
    fn deliver(
        &self,
        _residence: &AgentResidence,
        _delivery: Delivery<'_>,
    ) -> Result<(), ResidenceError> {
        Err(ResidenceError::activation_gap("remote_residence_transport"))
    }

    fn health(&self, _residence: &AgentResidence) -> Result<(), ResidenceError> {
        Err(ResidenceError::activation_gap("remote_residence_transport"))
    }

    fn materialize(&self, _residence: &AgentResidence) -> Result<(), ResidenceError> {
        Err(ResidenceError::activation_gap("remote_residence_transport"))
    }

    fn drain(&self, _residence: &AgentResidence) -> Result<DrainResult, ResidenceError> {
        Err(ResidenceError::activation_gap("remote_residence_transport"))
    }

    fn active_run(&self, _residence: &AgentResidence) -> Result<Option<ActiveRun>, ResidenceError> {
        Err(ResidenceError::activation_gap("remote_residence_transport"))
    }
}

/// A forwarding adapter lets enrollment drills exercise every remote verb without
/// pretending that a production carriage channel exists.
#[cfg(any(test, feature = "test-support"))]
pub struct FakeRemoteResidenceTransport {
    target: Arc<dyn ResidenceDriver>,
    fail_when_called: AtomicBool,
    pub deliver_calls: AtomicUsize,
    pub health_calls: AtomicUsize,
    pub materialize_calls: AtomicUsize,
    pub drain_calls: AtomicUsize,
    pub active_run_calls: AtomicUsize,
    pub divergent_tail_calls: AtomicUsize,
}

#[cfg(any(test, feature = "test-support"))]
impl FakeRemoteResidenceTransport {
    pub fn forwarding(target: Arc<dyn ResidenceDriver>) -> Self {
        Self {
            target,
            fail_when_called: AtomicBool::new(false),
            deliver_calls: AtomicUsize::new(0),
            health_calls: AtomicUsize::new(0),
            materialize_calls: AtomicUsize::new(0),
            drain_calls: AtomicUsize::new(0),
            active_run_calls: AtomicUsize::new(0),
            divergent_tail_calls: AtomicUsize::new(0),
        }
    }

    pub fn fail_when_called(&self) {
        self.fail_when_called.store(true, Ordering::SeqCst);
    }

    pub fn total_calls(&self) -> usize {
        self.deliver_calls.load(Ordering::SeqCst)
            + self.health_calls.load(Ordering::SeqCst)
            + self.materialize_calls.load(Ordering::SeqCst)
            + self.drain_calls.load(Ordering::SeqCst)
            + self.active_run_calls.load(Ordering::SeqCst)
            + self.divergent_tail_calls.load(Ordering::SeqCst)
    }

    fn record_call(&self, counter: &AtomicUsize) -> Result<(), ResidenceError> {
        counter.fetch_add(1, Ordering::SeqCst);
        if self.fail_when_called.load(Ordering::SeqCst) {
            return Err(ResidenceError::transient_transport(
                "fake_remote_transport_call_injected_failure",
            ));
        }
        Ok(())
    }
}

#[cfg(any(test, feature = "test-support"))]
impl RemoteResidenceTransport for FakeRemoteResidenceTransport {
    fn deliver(
        &self,
        residence: &AgentResidence,
        delivery: Delivery<'_>,
    ) -> Result<(), ResidenceError> {
        self.record_call(&self.deliver_calls)?;
        self.target.deliver(residence, delivery)
    }

    fn health(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
        self.record_call(&self.health_calls)?;
        self.target.health(residence)
    }

    fn materialize(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
        self.record_call(&self.materialize_calls)?;
        self.target.materialize(residence)
    }

    fn drain(&self, residence: &AgentResidence) -> Result<DrainResult, ResidenceError> {
        self.record_call(&self.drain_calls)?;
        self.target.drain(residence)
    }

    fn active_run(&self, residence: &AgentResidence) -> Result<Option<ActiveRun>, ResidenceError> {
        self.record_call(&self.active_run_calls)?;
        self.target.active_run(residence)
    }

    fn take_divergent_tail(
        &self,
        residence: &AgentResidence,
    ) -> Result<Option<Vec<u8>>, ResidenceError> {
        self.record_call(&self.divergent_tail_calls)?;
        self.target.take_divergent_tail(residence)
    }
}

pub struct MachineCoordinateResidenceDriver {
    bindings: MachineBindingRegistry,
    local_drivers: Arc<dyn ResidenceDriverRegistry>,
    remote: Arc<dyn RemoteResidenceTransport>,
}

enum ResidenceContact {
    Local(Arc<dyn ResidenceDriver>),
    Remote(Arc<dyn RemoteResidenceTransport>),
}

impl MachineCoordinateResidenceDriver {
    pub fn new(
        bindings: MachineBindingRegistry,
        local_drivers: Arc<dyn ResidenceDriverRegistry>,
        remote: Arc<dyn RemoteResidenceTransport>,
    ) -> Self {
        Self {
            bindings,
            local_drivers,
            remote,
        }
    }

    fn contact(&self, residence: &AgentResidence) -> Result<ResidenceContact, ResidenceError> {
        match self.bindings.validate_residence(residence)? {
            ResidenceBinding::Local(_) => Ok(ResidenceContact::Local(
                self.local_drivers.driver(residence.harness),
            )),
            ResidenceBinding::PairedRemote(_) => {
                Ok(ResidenceContact::Remote(Arc::clone(&self.remote)))
            }
        }
    }
}

impl ResidenceDriver for MachineCoordinateResidenceDriver {
    fn deliver(
        &self,
        residence: &AgentResidence,
        delivery: Delivery<'_>,
    ) -> Result<(), ResidenceError> {
        match self.contact(residence)? {
            ResidenceContact::Local(driver) => driver.deliver(residence, delivery),
            ResidenceContact::Remote(transport) => transport.deliver(residence, delivery),
        }
    }

    fn health(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
        match self.contact(residence)? {
            ResidenceContact::Local(driver) => driver.health(residence),
            ResidenceContact::Remote(transport) => transport.health(residence),
        }
    }

    fn materialize(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
        match self.contact(residence)? {
            ResidenceContact::Local(driver) => driver.materialize(residence),
            ResidenceContact::Remote(transport) => transport.materialize(residence),
        }
    }

    fn drain(&self, residence: &AgentResidence) -> Result<DrainResult, ResidenceError> {
        match self.contact(residence)? {
            ResidenceContact::Local(driver) => driver.drain(residence),
            ResidenceContact::Remote(transport) => transport.drain(residence),
        }
    }

    fn active_run(&self, residence: &AgentResidence) -> Result<Option<ActiveRun>, ResidenceError> {
        match self.contact(residence)? {
            ResidenceContact::Local(driver) => driver.active_run(residence),
            ResidenceContact::Remote(transport) => transport.active_run(residence),
        }
    }

    fn take_divergent_tail(
        &self,
        residence: &AgentResidence,
    ) -> Result<Option<Vec<u8>>, ResidenceError> {
        match self.contact(residence)? {
            ResidenceContact::Local(driver) => driver.take_divergent_tail(residence),
            ResidenceContact::Remote(transport) => transport.take_divergent_tail(residence),
        }
    }
}

#[derive(Clone)]
pub struct StaticResidenceDrivers {
    pi: Arc<dyn ResidenceDriver>,
}

impl StaticResidenceDrivers {
    pub fn new() -> Self {
        Self {
            pi: Arc::new(RunnerHostedResidenceDriver),
        }
    }
}

impl ResidenceDriverRegistry for StaticResidenceDrivers {
    fn driver(&self, harness: ResidenceHarness) -> Arc<dyn ResidenceDriver> {
        match harness {
            ResidenceHarness::OpenCode2
            | ResidenceHarness::ClaudeCode
            | ResidenceHarness::Antigravity
            | ResidenceHarness::Broca => Arc::new(RunnerHostedResidenceDriver),
            ResidenceHarness::Pi => Arc::clone(&self.pi),
            _ => Arc::new(RetiredResidenceDriver),
        }
    }
}

struct RetiredResidenceDriver;

impl RetiredResidenceDriver {
    fn refused() -> ResidenceError {
        ResidenceError {
            code: "residence_delivery_retired",
            reason: "direct residence delivery is retired; use agent.deliver and PEER-to-WAKE"
                .to_owned(),
            active_run: None,
        }
    }
}

impl ResidenceDriver for RetiredResidenceDriver {
    fn deliver(&self, _: &AgentResidence, _: Delivery<'_>) -> Result<(), ResidenceError> {
        Err(Self::refused())
    }
    fn health(&self, _: &AgentResidence) -> Result<(), ResidenceError> {
        Err(Self::refused())
    }
    fn materialize(&self, _: &AgentResidence) -> Result<(), ResidenceError> {
        Err(Self::refused())
    }
    fn drain(&self, _: &AgentResidence) -> Result<DrainResult, ResidenceError> {
        Err(Self::refused())
    }
}

// Runner sessions have no local plugin endpoint. Forced flips read activity
// through the runner-head binding instead of asking the local driver to drain.
pub struct RunnerHostedResidenceDriver;

impl ResidenceDriver for RunnerHostedResidenceDriver {
    fn deliver(&self, _: &AgentResidence, _: Delivery<'_>) -> Result<(), ResidenceError> {
        Err(ResidenceError::health_unreachable(
            "This head runs on a runner, so core delivers to it through its runner binding, not through a local plugin.",
        ))
    }
    // A flip onto a runner session can only check that the residence names a
    // session: nothing local can probe it, and the session becomes live when
    // runner_head.start host-starts and adopts it. The runner refuses that
    // start on its own if it can't host the session.
    fn health(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
        let names_session = serde_json::from_str::<serde_json::Value>(&residence.address_json)
            .ok()
            .and_then(|address| address["session"].as_str().map(str::to_owned))
            .is_some_and(|session| {
                prefrontal_core_store::runner_head::runner_session_name_ok(
                    residence.harness,
                    &session,
                )
            });
        if names_session {
            Ok(())
        } else {
            Err(ResidenceError::health_unreachable(
                "This runner residence names no session, so there is nothing for the runner to host.",
            ))
        }
    }
    // Nothing to create locally: the runner creates or loads the session at
    // host start.
    fn materialize(&self, residence: &AgentResidence) -> Result<(), ResidenceError> {
        self.health(residence)
    }
    fn drain(&self, _: &AgentResidence) -> Result<DrainResult, ResidenceError> {
        Err(ResidenceError::health_unreachable(
            "This head runs on a runner, so moving it off needs that runner; a local plugin can't hand it over.",
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantineRecord {
    pub locator: String,
    pub digest: String,
}

pub trait QuarantineSidecar: Send + Sync {
    fn publish(
        &self,
        agent_id: &str,
        flip_id: &str,
        epoch: i64,
        bytes: &[u8],
    ) -> Result<QuarantineRecord, ResidenceError>;

    fn replay(&self, _record: &QuarantineRecord) -> Result<Vec<u8>, ResidenceError> {
        Err(ResidenceError::health_unreachable(
            "quarantine_replay_refused",
        ))
    }
}

#[derive(Debug, Clone)]
pub struct FileQuarantineSidecar {
    root: PathBuf,
}

impl FileQuarantineSidecar {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn escaped_component(value: &str) -> String {
        sha256_hex(value.as_bytes())
    }

    #[cfg(not(windows))]
    fn sync_directory(path: &Path) -> std::io::Result<()> {
        OpenOptions::new().read(true).open(path)?.sync_all()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn refuse_replay(&self, record: &QuarantineRecord) -> Result<(), ResidenceError> {
        let path = Path::new(&record.locator);
        if !path.starts_with(&self.root) {
            return Err(ResidenceError::health_unreachable(
                "quarantine_locator_outside_sidecar",
            ));
        }
        let bytes = fs::read(path).map_err(|error| {
            ResidenceError::health_unreachable(format!("quarantine_read: {error}"))
        })?;
        if sha256_hex(&bytes) != record.digest {
            return Err(ResidenceError::health_unreachable(
                "quarantine_digest_mismatch",
            ));
        }
        // Verified sidecar bytes deliberately have no route into ResidenceDriver::deliver.
        Err(ResidenceError::health_unreachable(
            "quarantine_replay_refused",
        ))
    }

    /// Publishes `bytes` as the quarantine tail for one flip epoch. `before_publish` runs after
    /// the temporary file is durable and before it is published; production passes a
    /// no-op, and tests use it to land a competing publisher inside that window.
    fn publish_with_hook(
        &self,
        agent_id: &str,
        flip_id: &str,
        epoch: i64,
        bytes: &[u8],
        before_publish: &dyn Fn(&Path),
    ) -> Result<QuarantineRecord, ResidenceError> {
        let directory = self.root.join(Self::escaped_component(agent_id));
        fs::create_dir_all(&directory).map_err(|error| {
            ResidenceError::health_unreachable(format!("quarantine_create: {error}"))
        })?;
        let stem = format!("{}-epoch-{epoch}", Self::escaped_component(flip_id));
        let destination = directory.join(format!("{stem}.tail"));
        // A random 64-bit suffix makes each attempt's temporary name distinct, so a file left
        // behind by a crashed attempt is not expected to block create_new, even when the crashed
        // process's PID has since been reused.
        let temporary = directory.join(format!(
            ".{stem}.tmp-{}-{:016x}",
            std::process::id(),
            RngCore::next_u64(&mut OsRng)
        ));
        let digest = sha256_hex(bytes);

        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary).map_err(|error| {
            ResidenceError::health_unreachable(format!("quarantine_open: {error}"))
        })?;
        let written = file.write_all(bytes).and_then(|_| file.sync_all());
        drop(file);
        if let Err(error) = written {
            let _ = fs::remove_file(&temporary);
            return Err(ResidenceError::health_unreachable(format!(
                "quarantine_write: {error}"
            )));
        }

        before_publish(&destination);
        // Both publication paths atomically refuse to replace a competing publisher's tail.
        #[cfg(not(windows))]
        let published = fs::hard_link(&temporary, &destination);
        #[cfg(windows)]
        let published = crate::private_state::move_file_write_through(&temporary, &destination);
        // Remove the temporary name if publication left it behind.
        let _ = fs::remove_file(&temporary);
        match published {
            Ok(()) => {
                #[cfg(not(windows))]
                let synced = Self::sync_directory(&directory);
                #[cfg(windows)]
                let synced = OpenOptions::new()
                    .write(true)
                    .open(&destination)
                    .and_then(|file| file.sync_all());
                synced.map_err(|error| {
                    ResidenceError::health_unreachable(format!("quarantine_sync: {error}"))
                })?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                // Republishing identical bytes is idempotent; different bytes are a conflict.
                let existing = fs::read(&destination).map_err(|error| {
                    ResidenceError::health_unreachable(format!("quarantine_read: {error}"))
                })?;
                if sha256_hex(&existing) != digest {
                    return Err(ResidenceError::health_unreachable(
                        "quarantine_destination_conflict",
                    ));
                }
            }
            Err(error) => {
                return Err(ResidenceError::health_unreachable(format!(
                    "quarantine_publish: {error}"
                )));
            }
        }
        Ok(QuarantineRecord {
            locator: destination.to_string_lossy().into_owned(),
            digest,
        })
    }
}

impl QuarantineSidecar for FileQuarantineSidecar {
    fn publish(
        &self,
        agent_id: &str,
        flip_id: &str,
        epoch: i64,
        bytes: &[u8],
    ) -> Result<QuarantineRecord, ResidenceError> {
        self.publish_with_hook(agent_id, flip_id, epoch, bytes, &|_| {})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::agent_registry::ResidenceState;

    #[test]
    fn runner_written_head_harnesses_include_broca_without_expanding_thalamus() {
        for harness in [
            ResidenceHarness::OpenCode2,
            ResidenceHarness::ClaudeCode,
            ResidenceHarness::Antigravity,
            ResidenceHarness::Broca,
        ] {
            assert!(is_runner_written_head_harness(harness));
        }
        for harness in [ResidenceHarness::OpenCode, ResidenceHarness::Pi] {
            assert!(!is_runner_written_head_harness(harness));
        }
        assert!(!prefrontal_core_store::agent_registry::is_thalamus_runner_head_harness("broca"));
    }

    #[test]
    fn retired_residence_still_decodes_but_has_no_driver() {
        let harness = ResidenceHarness::parse("opencode").unwrap();
        assert_eq!(harness, ResidenceHarness::OpenCode);
        let residence = AgentResidence {
            machine_id: "machine".into(),
            harness,
            address_json: r#"{"version":1,"server":"srv","session":"ses"}"#.into(),
            epoch: 1,
            state: ResidenceState::Live,
        };
        let driver = StaticResidenceDrivers::new().driver(harness);
        let body = Map::new();
        assert!(driver
            .deliver(
                &residence,
                Delivery {
                    delivery_id: "d",
                    body: &body,
                    urgency: "normal"
                }
            )
            .is_err());
        assert!(driver.health(&residence).is_err());
        assert!(driver.materialize(&residence).is_err());
        assert!(driver.drain(&residence).is_err());
        assert!(driver.active_run(&residence).is_err());
    }

    fn sidecar() -> (tempfile::TempDir, FileQuarantineSidecar) {
        let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let sidecar = FileQuarantineSidecar::new(scratch.path().join("quarantine"));
        (scratch, sidecar)
    }

    #[test]
    fn residence_quarantine_publish_never_replaces_a_concurrently_published_tail() {
        let (_scratch, sidecar) = sidecar();
        // A competing publisher lands different bytes after this attempt wrote its temporary
        // file but before it published that file.
        let result = sidecar.publish_with_hook("agent", "flip", 3, b"ours", &|destination| {
            fs::write(destination, b"theirs").unwrap();
        });
        let error = result.expect_err("a different tail already at the destination conflicts");
        assert_eq!(error.reason, "quarantine_destination_conflict");
        let destination = sidecar
            .root
            .join(FileQuarantineSidecar::escaped_component("agent"))
            .join(format!(
                "{}-epoch-3.tail",
                FileQuarantineSidecar::escaped_component("flip")
            ));
        assert_eq!(fs::read(&destination).unwrap(), b"theirs");

        // Identical bytes from the competitor make the publish idempotent, not a conflict.
        let record = sidecar
            .publish_with_hook("agent", "flip", 4, b"same", &|destination| {
                fs::write(destination, b"same").unwrap();
            })
            .unwrap();
        assert_eq!(fs::read(&record.locator).unwrap(), b"same");
        assert_eq!(record.digest, sha256_hex(b"same"));
    }

    #[test]
    fn residence_quarantine_publish_ignores_a_stale_temporary_from_an_earlier_attempt() {
        let (_scratch, sidecar) = sidecar();
        let directory = sidecar
            .root
            .join(FileQuarantineSidecar::escaped_component("agent"));
        fs::create_dir_all(&directory).unwrap();
        let stem = format!(
            "{}-epoch-5",
            FileQuarantineSidecar::escaped_component("flip")
        );
        // An attempt that crashed between writing and publishing leaves its temporary behind;
        // a later process can reuse the same PID.
        let stale = directory.join(format!(".{stem}.tmp-{}", std::process::id()));
        fs::write(&stale, b"partial").unwrap();

        let record = sidecar.publish("agent", "flip", 5, b"tail").unwrap();
        assert_eq!(fs::read(&record.locator).unwrap(), b"tail");
        assert_eq!(
            sidecar.publish("agent", "flip", 5, b"tail").unwrap(),
            record
        );
        assert_eq!(fs::read(&stale).unwrap(), b"partial");
        // Quarantine records store this digest and later reads compare against it, so the
        // literal pins the historic lowercase-hex SHA-256 of `tail`.
        assert_eq!(
            record.digest,
            "0c62f876ef1dea830de9f32c2f4b46dd6d74d50d15896e09ef5a2fcd4ac7e1d7"
        );
        // Published tails live under hashed directory names, so those names keep the same
        // lowercase-hex SHA-256 bytes too, or earlier quarantine files would be lost.
        assert_eq!(
            FileQuarantineSidecar::escaped_component("agent"),
            "d4f0bc5a29de06b510f9aa428f1eedba926012b591fef7a518e776a7c9bd1824"
        );
        // Only the stale file and the published tail remain: this attempt's temporary is gone.
        let mut names: Vec<_> = fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                format!(".{stem}.tmp-{}", std::process::id()),
                format!("{stem}.tail")
            ]
        );
    }
}
