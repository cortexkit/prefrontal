//! Whether the catalog copy core holds may still supply estimates.
//!
//! Fusiform replaces its trust id each time it withdraws a catalog or accepts
//! one again. The trust file on this machine is the authority: it decides which
//! id is current. A reply from Fusiform can take trust away sooner than the
//! file does, but it can never grant trust the file has not confirmed.
//!
//! A Fusiform that predates trust ids sends none and writes no file. Until the
//! first sign of a newer one, core keeps its last good copy as it always did.
use super::*;
use fusiform_protocol::CatalogTrust;
pub(super) use fusiform_protocol::CatalogTrustState as TrustState;
use std::collections::VecDeque;
use std::io;
use tokio::time::Instant;

const WITHDRAWN_CODE: &str = "catalog_withdrawn";
/// How old a trust file read may be and still vouch for the held copy.
const FRESH: Duration = Duration::from_secs(1);
const ID_MAX_BYTES: usize = 128;
/// Replaced ids to remember, so that a late reply or a restored file can't
/// bring an old one back. Ids change only when a catalog is withdrawn or
/// accepted again, so this covers far more history than one process sees.
const REPLACED_IDS: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TrustRecord {
    pub state: TrustState,
    pub id: String,
    pub since_ms: i64,
}

impl TrustRecord {
    /// `None` for anything this reader does not fully understand, including a
    /// state or format added later: an unknown state must not pass as trusted.
    pub fn parse(value: &Value) -> Option<Self> {
        CatalogTrust::deserialize(value).ok().map(Self::from)
    }

    /// Whether data fetched under `held_id` belongs to this trust.
    pub fn covers(&self, held_id: Option<&str>) -> bool {
        self.state == TrustState::Verified
            && match held_id {
                Some(id) => id == self.id,
                // Only the upgrade that introduced trust ids starts verified at
                // 0, and the copy fetched just before it is the same catalog.
                None => self.since_ms == 0,
            }
    }
}

impl From<CatalogTrust> for TrustRecord {
    fn from(trust: CatalogTrust) -> Self {
        Self {
            state: trust.state,
            id: trust.id,
            since_ms: trust.since_ms,
        }
    }
}

pub(super) fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= ID_MAX_BYTES
}

/// Reads the trust file. A missing file is `NotFound`; every other error means
/// the file is there but could not be read or understood. Implementations must
/// not block the async runtime.
pub(super) trait TrustFile: Send + Sync {
    fn read(&self) -> BoxFuture<'_, io::Result<TrustRecord>>;
}

/// The trust file Fusiform writes in CortexKit's data directory.
pub(super) struct TrustPath(pub PathBuf);

impl TrustFile for TrustPath {
    fn read(&self) -> BoxFuture<'_, io::Result<TrustRecord>> {
        let path = self.0.clone();
        Box::pin(async move {
            // On Windows the library sleeps between retries while Fusiform
            // replaces the file.
            tokio::task::spawn_blocking(move || fusiform_protocol::read_catalog_trust(&path))
                .await
                .map_err(io::Error::other)?
                .map(TrustRecord::from)
        })
    }
}

/// Stands in where no trust file reader is supplied. Estimates then keep the
/// rules for an older Fusiform until a reply names trust, and stop from there,
/// because nothing can confirm that trust.
struct NoTrustFile;

impl TrustFile for NoTrustFile {
    fn read(&self) -> BoxFuture<'_, io::Result<TrustRecord>> {
        Box::pin(async { Err(io::ErrorKind::NotFound.into()) })
    }
}

/// What core may do with catalog data now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Standing {
    /// Data may be fetched, and a matching copy may be used.
    Usable,
    /// The trust file says there is no usable catalog. Only a change of the
    /// file can alter that, so asking Fusiform is pointless.
    NoCatalog,
    /// Trust could not be established, or its sources disagree.
    Unconfirmed,
}

#[derive(Default)]
struct Held {
    snapshot: Option<Arc<Snapshot>>,
    current: Option<TrustRecord>,
    /// Set once Fusiform has answered `catalog.status` without naming trust,
    /// which shows that it predates trust ids. A missing file alone doesn't.
    older_fusiform: bool,
    /// Set by the first sign of a Fusiform that publishes trust, and never
    /// cleared: from then on, absent or unreadable trust means no estimates.
    trust_expected: bool,
    /// Set once trust has changed or was ever other than verified. A copy
    /// without an id can't show which side of that change it came from.
    trust_changed: bool,
    /// A Fusiform reply named trust that differs from the file's. Estimates
    /// stop until the file changes or a later reply agrees with it.
    disputed: Option<TrustRecord>,
    replaced: VecDeque<String>,
    /// When the last trust file read started, whatever it found.
    read_at: Option<Instant>,
    /// When the last trust file read that agreed with `current` started.
    confirmed_at: Option<Instant>,
    /// Counts changes of trust. A read or reply that overlapped a change can't
    /// be ordered against it, so it is discarded unless both say the same.
    revision: u64,
}

fn fresh(at: Option<Instant>, now: Instant) -> bool {
    at.is_some_and(|at| now.saturating_duration_since(at) <= FRESH)
}

impl Held {
    fn changed(&mut self) {
        self.revision += 1;
        self.trust_expected = true;
    }

    /// Whether `snapshot` belongs to the current trust, ignoring how recently
    /// that trust was confirmed.
    fn matches(&self, snapshot: &Snapshot) -> bool {
        let id = snapshot.trust_id.as_deref();
        match &self.current {
            None => !self.trust_expected && id.is_none(),
            Some(trust) => trust.covers(id) && (id.is_some() || !self.trust_changed),
        }
    }

    fn standing(&self, now: Instant) -> Standing {
        if !self.trust_expected {
            return if self.older_fusiform {
                Standing::Usable
            } else {
                Standing::Unconfirmed
            };
        }
        match &self.current {
            Some(trust) if self.disputed.is_none() && fresh(self.confirmed_at, now) => {
                match trust.state {
                    TrustState::Verified => Standing::Usable,
                    _ => Standing::NoCatalog,
                }
            }
            _ => Standing::Unconfirmed,
        }
    }

    fn usable(&self, snapshot: &Snapshot, now: Instant) -> bool {
        self.standing(now) == Standing::Usable && self.matches(snapshot)
    }

    fn adopt(&mut self, record: TrustRecord) {
        let replaces = self.current.replace(record.clone());
        self.trust_changed |= replaces.is_some() || record.state != TrustState::Verified;
        if let Some(old) = replaces.filter(|old| !old.id.is_empty() && old.id != record.id) {
            if self.replaced.len() == REPLACED_IDS {
                self.replaced.pop_front();
            }
            self.replaced.push_back(old.id);
        }
        self.disputed = None;
        self.confirmed_at = None;
        self.changed();
        if !self
            .snapshot
            .as_deref()
            .is_some_and(|held| self.matches(held))
        {
            self.snapshot = None;
        }
    }

    /// Force the next trust check to read the file again.
    fn doubt(&mut self) {
        self.confirmed_at = None;
        self.read_at = None;
    }

    /// Apply a file read begun at `read_at`, when the revision was `started`.
    /// `false` when trust changed during the read and it must be repeated.
    fn file_read(&mut self, read: io::Result<TrustRecord>, started: u64, read_at: Instant) -> bool {
        let record = match read {
            Ok(record) => record,
            Err(error) => {
                if error.kind() != io::ErrorKind::NotFound && !self.trust_expected {
                    self.changed();
                }
                self.confirmed_at = None;
                self.read_at = Some(read_at);
                return true;
            }
        };
        if self.current.as_ref() != Some(&record) {
            if self.revision != started {
                self.doubt();
                return false;
            }
            let conflicts = self.current.as_ref().is_some_and(|current| {
                // One id never has two states; only losing trust is believed.
                current.id == record.id && record.state != TrustState::Withdrawn
            });
            if conflicts || self.replaced.contains(&record.id) {
                self.confirmed_at = None;
                self.read_at = Some(read_at);
                return true;
            }
            self.adopt(record);
        }
        self.confirmed_at = Some(read_at);
        self.read_at = Some(read_at);
        true
    }

    /// Apply trust named by a Fusiform reply to a request sent when the
    /// revision was `started`. `None` is a withdrawal without readable trust.
    fn reply_named(&mut self, record: Option<TrustRecord>, started: u64) {
        let withdrawn = record
            .as_ref()
            .is_none_or(|record| record.state == TrustState::Withdrawn);
        let Some(record) = record.or_else(|| {
            let already = self
                .current
                .as_ref()
                .is_some_and(|trust| trust.state == TrustState::Withdrawn);
            (!already).then(|| TrustRecord {
                state: TrustState::Withdrawn,
                id: String::new(),
                since_ms: 0,
            })
        }) else {
            return;
        };
        if self.current.as_ref() == Some(&record) {
            if self.disputed.take().is_some() {
                self.changed();
            }
            return;
        }
        if self.replaced.contains(&record.id) {
            return;
        }
        if withdrawn && self.revision == started {
            self.adopt(record);
        } else {
            self.disputed = Some(record);
            self.snapshot = None;
            self.changed();
        }
        self.doubt();
    }
}

/// The catalog copy every reader shares, with the trust that covers it. They
/// sit behind one lock so no reader can see a copy without its current trust.
pub(super) struct TrustedCatalog {
    held: std::sync::Mutex<Held>,
    file: Arc<dyn TrustFile>,
    /// Lets concurrent readers share one file read.
    reading: tokio::sync::Mutex<()>,
}

impl prefrontal_core::held_memory::HoldsMemory for TrustedCatalog {
    fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.inner_value("catalog.models", &self.held, |held| held.snapshot.clone());
    }
}

impl Default for TrustedCatalog {
    fn default() -> Self {
        Self::new(Arc::new(NoTrustFile))
    }
}

impl TrustedCatalog {
    pub fn tracked(file: Arc<dyn TrustFile>) -> Arc<Self> {
        let catalog = Arc::new(Self::new(file));
        prefrontal_core::held_memory::track(&catalog);
        catalog
    }

    pub fn new(file: Arc<dyn TrustFile>) -> Self {
        Self {
            held: std::sync::Mutex::default(),
            file,
            reading: tokio::sync::Mutex::default(),
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn revision(&self) -> u64 {
        self.held().revision
    }

    pub fn standing(&self) -> Standing {
        self.held().standing(Instant::now())
    }

    pub fn trust_id(&self) -> Option<String> {
        self.held().current.as_ref().map(|trust| trust.id.clone())
    }

    /// Read the trust file, unless a read within [`FRESH`] already did.
    pub async fn check(&self) {
        self.read_file(false).await;
    }

    /// Read the trust file even if it was just read.
    pub async fn recheck(&self) {
        self.read_file(true).await;
    }

    async fn read_file(&self, always: bool) {
        let _turn = self.reading.lock().await;
        if !always && fresh(self.held().read_at, Instant::now()) {
            return;
        }
        // The second read settles one that overlapped a change of trust. If
        // that overlaps another change, estimates wait for the next check.
        for _ in 0..2 {
            let started = self.revision();
            let read_at = Instant::now();
            let read = self.file.read().await;
            if self.held().file_read(read, started, read_at) {
                return;
            }
        }
    }

    /// The held copy, if it is trusted now. Never reads the file.
    pub fn snapshot(&self) -> Option<Arc<Snapshot>> {
        let held = self.held();
        held.snapshot
            .clone()
            .filter(|snapshot| held.usable(snapshot, Instant::now()))
    }

    /// [`Self::snapshot`] for callers that can't wait. When the last file read
    /// is too old, a new one runs in the background for the next caller.
    pub fn snapshot_without_waiting(self: &Arc<Self>) -> Option<Arc<Snapshot>> {
        let stale = {
            let held = self.held();
            held.snapshot.is_some() && !fresh(held.read_at, Instant::now())
        };
        if stale && self.reading.try_lock().is_ok() {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let catalog = self.clone();
                runtime.spawn(async move { catalog.check().await });
            }
        }
        self.snapshot()
    }

    /// Whether a copy taken earlier is still trusted after the caller waited
    /// for something else. A newer copy under the same trust doesn't matter.
    pub async fn still_trusted(&self, snapshot: &Snapshot) -> bool {
        self.check().await;
        self.held().usable(snapshot, Instant::now())
    }

    /// Whether the held copy has the current trust id. An upgrade copy without
    /// an id may be used, but should be fetched again to get one.
    pub fn needs_fetch(&self, version: i64) -> bool {
        let held = self.held();
        held.snapshot.as_ref().is_none_or(|snapshot| {
            snapshot.catalog_version != version
                || snapshot.trust_id.as_ref() != held.current.as_ref().map(|trust| &trust.id)
        })
    }

    /// Learn trust from a `catalog.status` reply, or from a refusal by any
    /// catalog call. `started` is the revision from
    /// before the request was sent. Returns `true` when the reply shows that
    /// the catalog is withdrawn now, which is a final answer and not a failed
    /// call. A late reply about an earlier withdrawal returns `false`.
    pub fn heard(&self, started: u64, reply: &Result<Value, RoutingCallError>) -> bool {
        let mut held = self.held();
        let withdrawn = match reply {
            Err(RoutingCallError::Module { code, detail, .. }) if code == WITHDRAWN_CODE => {
                let record = detail
                    .as_ref()
                    .and_then(|detail| TrustRecord::parse(&detail["trust"]))
                    .filter(|record| record.state == TrustState::Withdrawn);
                held.reply_named(record, started);
                true
            }
            Err(_) => return false,
            Ok(status) => {
                let Some(trust) = status.get("trust").filter(|trust| !trust.is_null()) else {
                    held.older_fusiform |= status["catalog_version"].is_i64();
                    return false;
                };
                let Some(record) = TrustRecord::parse(trust) else {
                    if !held.trust_expected {
                        held.changed();
                    }
                    return false;
                };
                let withdrawn = record.state == TrustState::Withdrawn;
                held.reply_named(Some(record), started);
                withdrawn
            }
        };
        withdrawn
            && held
                .current
                .as_ref()
                .is_some_and(|trust| trust.state == TrustState::Withdrawn)
    }

    /// Hold a fetched copy, if trust confirmed since the fetch covers it. An
    /// unchanged copy is kept unless `replace`, so readers can compare by
    /// identity.
    pub fn install(&self, fetched: Snapshot, replace: bool) -> bool {
        let mut held = self.held();
        if fetched.trust_id.is_some() && !held.trust_expected {
            held.changed();
        }
        if !held.usable(&fetched, Instant::now()) {
            return false;
        }
        if replace
            || held.snapshot.as_ref().is_none_or(|old| {
                old.resolved_at_ms != fetched.resolved_at_ms || old.trust_id != fetched.trust_id
            })
        {
            held.snapshot = Some(Arc::new(fetched));
        }
        true
    }
}
