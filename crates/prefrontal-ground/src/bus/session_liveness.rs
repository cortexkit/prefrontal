//! Ordered session liveness in KV, the authoritative source for Entorhinal.
use crate::projects_consumer::{SessionLivenessEntry, SessionLivenessState};
use async_trait::async_trait;
use cortexkit_bus_nats::NatsConnection;
use cortexkit_bus_trait::{Register, RegisterWatch, WatchEvent};
use prefrontal_core_store::{
    agent_identity_replica::Placement, agent_registry::ResidenceFlipRow,
    entorhinal_residence::LivenessResidence, AlfonsoCoreStore,
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};
use tokio::sync::{mpsc, Notify};
use tokio::time::Instant;

const RETRY: Duration = Duration::from_secs(60);
const IO_TIMEOUT: Duration = Duration::from_secs(10);
/// How much newer an activity time must be to be written on its own. A running
/// session reports every sign of life, and each write goes over the bus to every
/// computer that follows the bucket. Readers decide by the state; they use the
/// time only to show when a project was last active, where a minute is enough.
const ACTIVITY_PRECISION_MS: i64 = 60_000;
/// How many commands are applied before the worker looks at its retry, the
/// placements and newer observations again.
const COMMAND_BATCH: usize = 16;
pub const BUCKET_NAME: &str = "session-liveness";
/// Present only while every session key matches this process's view. Entorhinal
/// trusts the bucket only while this key's newest value is a put: after a restart
/// or a failed write, a key can still carry a state that is no longer true.
/// Session keys start with a harness name, and `key` refuses one that starts
/// with `_`, so the two can never collide.
pub const RECONCILED_KEY: &str = "_reconciled";

pub fn bucket_spec() -> Option<&'static cortexkit_bus_naming::ModuleBucket> {
    cortexkit_bus_naming::MODULE_BUCKETS
        .iter()
        .find(|b| b.owner == prefrontal_core::MODULE_ID && b.name == BUCKET_NAME)
}

#[async_trait]
pub trait Kv: Send + Sync {
    async fn keys(&self) -> Result<Vec<String>, String>;
    async fn put(&self, key: &str, value: Vec<u8>) -> Result<(), String>;
    async fn delete(&self, key: &str) -> Result<(), String>;
}

pub struct NatsKv {
    connection: NatsConnection,
    bucket: String,
    /// Looked up once per connection: every write would otherwise cost an
    /// extra JetStream bucket-info round trip.
    store: tokio::sync::OnceCell<async_nats::jetstream::kv::Store>,
}

impl NatsKv {
    pub fn new(connection: NatsConnection, bucket: String) -> Self {
        Self {
            connection,
            bucket,
            store: Default::default(),
        }
    }

    async fn store(&self) -> Result<&async_nats::jetstream::kv::Store, String> {
        self.store
            .get_or_try_init(|| async {
                async_nats::jetstream::new(self.connection.client())
                    .get_key_value(&self.bucket)
                    .await
                    .map_err(|e| e.to_string())
            })
            .await
    }
}

#[async_trait]
impl Kv for NatsKv {
    async fn keys(&self) -> Result<Vec<String>, String> {
        let register = self
            .connection
            .register(&self.bucket)
            .await
            .map_err(|e| e.to_string())?;
        let mut watch = register.watch("").await.map_err(|e| e.to_string())?;
        let WatchEvent::Snapshot { entries, .. } = watch.next().await.map_err(|e| e.to_string())?
        else {
            return Err("session-liveness bucket watch did not start with a snapshot".into());
        };
        Ok(entries
            .into_iter()
            .map(|entry| entry.key)
            .filter(|key| key == RECONCILED_KEY || is_session_key(key))
            .collect())
    }

    async fn put(&self, key: &str, value: Vec<u8>) -> Result<(), String> {
        self.store()
            .await?
            .put(key, value.into())
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    async fn delete(&self, key: &str) -> Result<(), String> {
        self.store()
            .await?
            .delete(key)
            .await
            .map_err(|e| e.to_string())
    }
}

enum Command {
    Connect {
        kv: Arc<dyn Kv>,
        sessions: Vec<SessionLivenessEntry>,
    },
    Observe(SessionLivenessEntry),
    Gone(String),
}

/// Waits for the first command, unless some still wait from before. Answers
/// false once the queue is closed and nothing waits.
async fn receive(
    receiver: &mut mpsc::UnboundedReceiver<Command>,
    waiting: &mut Vec<Command>,
) -> bool {
    if waiting.is_empty() && receiver.recv_many(waiting, usize::MAX).await == 0 {
        return false;
    }
    take_all(receiver, waiting);
    true
}

/// Takes everything that is in the queue and keeps only the newest observation
/// of each session, so that a slow bus can't make the queue grow without end.
///
/// The end of a session is a border for that session, and a new connection is one
/// for all: an observation before it never replaces, or is replaced by, one after
/// it. The newest observation takes the place of the first, so a session that
/// reports often still gets its turn.
///
/// What follows a new connection goes into that connection's list of sessions, so
/// that its full pass writes the newest state at once.
fn take_all(receiver: &mut mpsc::UnboundedReceiver<Command>, waiting: &mut Vec<Command>) {
    while let Ok(command) = receiver.try_recv() {
        waiting.push(command);
    }
    let mut kept: Vec<Command> = Vec::with_capacity(waiting.len());
    let mut places: HashMap<String, usize> = HashMap::new();
    for command in waiting.drain(..) {
        if let Some(Command::Connect { sessions, .. }) = kept.last_mut() {
            let replaced = match &command {
                Command::Observe(entry) => Some(&entry.session_id),
                Command::Gone(session) => Some(session),
                Command::Connect { .. } => None,
            };
            if let Some(session) = replaced {
                sessions.retain(|known| known.session_id != *session);
                if let Command::Observe(entry) = command {
                    sessions.push(entry);
                }
                continue;
            }
        }
        match &command {
            Command::Observe(entry) if entry.state != SessionLivenessState::Gone => {
                if let Some(&place) = places.get(&entry.session_id) {
                    kept[place] = command;
                    continue;
                }
                places.insert(entry.session_id.clone(), kept.len());
            }
            Command::Observe(entry) => {
                places.remove(&entry.session_id);
            }
            Command::Gone(session) => {
                places.remove(session);
            }
            Command::Connect { .. } => places.clear(),
        }
        kept.push(command);
    }
    *waiting = kept;
}

#[derive(Clone)]
pub struct Handle(mpsc::UnboundedSender<Command>);

impl Handle {
    pub fn spawn(store: Arc<AlfonsoCoreStore>, placement_changed: Arc<Notify>) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        tokio::spawn(Worker::new(store).run(receiver, placement_changed));
        Self(sender)
    }

    pub fn connect(&self, kv: Arc<dyn Kv>, sessions: Vec<SessionLivenessEntry>) {
        let _ = self.0.send(Command::Connect { kv, sessions });
    }

    pub fn observe(&self, entry: SessionLivenessEntry) {
        let _ = self.0.send(Command::Observe(entry));
    }

    pub fn gone(&self, session: String) {
        let _ = self.0.send(Command::Gone(session));
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Value<'a> {
    session_id: &'a str,
    harness: &'a str,
    project_id: Option<&'a str>,
    state: SessionLivenessState,
    last_activity_ms: i64,
}

/// A session's key is `{harness}.{session id as lowercase hex of its UTF-8
/// bytes}`. NATS keys allow only letters, digits and `-_/=.`, and session ids
/// may hold other characters (a Broca head adopted by name is
/// `alfonso:head:<agent>`), so the id is always hex-encoded rather than only
/// when it needs it. Readers take the session from the value, never from the
/// key.
fn key(entry: &SessionLivenessEntry) -> Option<String> {
    let harness = entry.harness.as_str();
    if !valid_harness(harness) || entry.session_id.is_empty() {
        return None;
    }
    let mut key = String::with_capacity(harness.len() + 1 + entry.session_id.len() * 2);
    key.push_str(harness);
    key.push('.');
    for byte in entry.session_id.bytes() {
        key.push_str(&format!("{byte:02x}"));
    }
    Some(key)
}

fn valid_harness(harness: &str) -> bool {
    !harness.is_empty()
        && !harness.starts_with('.')
        && !harness.starts_with('_')
        && !harness.ends_with('.')
        && harness
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'/' | b'=' | b'.'))
}

fn is_session_key(key: &str) -> bool {
    let Some((harness, id)) = key.rsplit_once('.') else {
        return false;
    };
    if !valid_harness(harness)
        || id.is_empty()
        || id.len() % 2 != 0
        || !id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return false;
    }
    let bytes: Vec<_> = (0..id.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&id[i..i + 2], 16).expect("validated lowercase hex pair"))
        .collect();
    std::str::from_utf8(&bytes).is_ok()
}

fn project_id(entry: &SessionLivenessEntry, placements: &[Placement]) -> Option<String> {
    if let Some(hint) = &entry.project_id_hint {
        return Some(hint.clone());
    }
    let mut longest = 0;
    let mut owner = None;
    let mut tied = false;
    for placement in placements {
        for root in &placement.roots {
            let matches = !root.is_empty()
                && (entry.canonical_root == *root
                    || entry
                        .canonical_root
                        .strip_prefix(root)
                        .is_some_and(|suffix| root.ends_with('/') || suffix.starts_with('/')));
            if !matches || root.len() < longest {
                continue;
            }
            if root.len() > longest {
                longest = root.len();
                owner = Some(placement.project_id.as_str());
                tied = false;
            } else if owner != Some(placement.project_id.as_str()) {
                tied = true;
            }
        }
    }
    if tied {
        None
    } else {
        owner.map(str::to_owned)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Marker<'a> {
    boot_id: &'a str,
    sessions: usize,
}

fn value(entry: &SessionLivenessEntry, project_id: Option<&str>) -> Result<Vec<u8>, String> {
    let bytes = serde_jcs::to_vec(&Value {
        session_id: &entry.session_id,
        harness: &entry.harness,
        project_id,
        state: entry.state,
        last_activity_ms: entry.last_activity_ms,
    })
    .map_err(|e| e.to_string())?;
    Ok(bytes)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Publication {
    Measured,
    ActiveDuringHandover,
    Withheld,
}

impl Publication {
    fn from_residence(residence: LivenessResidence) -> Self {
        match residence {
            LivenessResidence::Here => Self::Measured,
            LivenessResidence::Away => Self::Withheld,
            LivenessResidence::Handover => Self::ActiveDuringHandover,
        }
    }

    fn from_away(away: bool) -> Self {
        if away {
            Self::Withheld
        } else {
            Self::Measured
        }
    }
}

struct Worker {
    store: Arc<AlfonsoCoreStore>,
    kv: Option<Arc<dyn Kv>>,
    live: BTreeMap<String, SessionLivenessEntry>,
    projects: BTreeMap<String, Option<String>>,
    publications: BTreeMap<String, Publication>,
    retry_at: Option<Instant>,
    /// A full pass has written every key, but `_reconciled` isn't back yet: what
    /// arrived while the pass was writing has to be applied first.
    marker_owed: bool,
    /// Live sessions the bucket can't hold (no valid key, or a value over the
    /// cap). While any is here the bucket is incomplete, so `_reconciled`
    /// stays down: a reader trusting it would read such a session as gone.
    skipped: std::sync::Mutex<std::collections::BTreeSet<String>>,
    /// The activity time and the value this writer last put for each session key.
    /// A put is skipped while only the time moved, by less than
    /// [`ACTIVITY_PRECISION_MS`]. `live` still gets the newest time, so the next
    /// put carries it. Kept only in memory and cleared before a full reconcile,
    /// so a restart or a reconnect writes every key again.
    written: Arc<WrittenValues>,
}

#[derive(Default)]
struct WrittenValues(std::sync::Mutex<BTreeMap<String, (i64, Vec<u8>)>>);

impl prefrontal_core::held_memory::HoldsMemory for WrittenValues {
    fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("session.liveness_values", &self.0);
    }
}

impl Worker {
    fn keep_active(entry: &SessionLivenessEntry, flips: Option<&[ResidenceFlipRow]>) -> bool {
        // Keep the session active during a handover even if Entorhinal has
        // moved the claim to another computer. If the flip list can't be read,
        // keep the session active so it doesn't look safe to move again.
        flips.is_none_or(|flips| {
            flips
                .iter()
                .any(|flip| flip.has_session(&entry.harness, &entry.session_id))
        })
    }

    fn new(store: Arc<AlfonsoCoreStore>) -> Self {
        let written = Arc::new(WrittenValues::default());
        prefrontal_core::held_memory::track(&written);
        Self {
            store,
            kv: None,
            live: BTreeMap::new(),
            projects: BTreeMap::new(),
            publications: BTreeMap::new(),
            retry_at: None,
            marker_owed: false,
            skipped: std::sync::Mutex::default(),
            written,
        }
    }

    /// Records that `session` isn't in the bucket and takes the marker down.
    async fn skip(&self, session: &str) -> Result<(), String> {
        self.skipped.lock().unwrap().insert(session.to_owned());
        self.delete(RECONCILED_KEY).await
    }

    fn failed(&mut self, error: String) {
        // Every write fails while the connection is being replaced. Report the
        // first one; traffic must not postpone its retry either.
        if self.retry_at.is_none() {
            tracing::warn!(%error, "session liveness KV write failed; retrying a full reconcile in 60 s");
            self.retry_at = Some(Instant::now() + RETRY);
        }
    }

    fn placements(&self) -> Result<Vec<Placement>, String> {
        self.store
            .agent_placement_snapshot()
            .map(|snapshot| snapshot.map(|s| s.projects).unwrap_or_default())
            .map_err(|e| e.to_string())
    }

    async fn delete(&self, key: &str) -> Result<(), String> {
        let kv = self
            .kv
            .as_ref()
            .ok_or("the session liveness KV is not connected yet")?;
        self.written.0.lock().unwrap().remove(key);
        tokio::time::timeout(IO_TIMEOUT, kv.delete(key))
            .await
            .map_err(|e| e.to_string())?
    }

    async fn put(
        &self,
        entry: &SessionLivenessEntry,
        project: Option<&str>,
        publication: Publication,
    ) -> Result<(), String> {
        let Some(key) = key(entry) else {
            tracing::warn!(
                harness = %entry.harness,
                session = %entry.session_id,
                "session liveness KV skipped a session whose harness or id can't form a key"
            );
            return self.skip(&entry.session_id).await;
        };
        if publication == Publication::Withheld {
            self.skipped.lock().unwrap().remove(&entry.session_id);
            return self.delete(&key).await;
        }
        let kv = self
            .kv
            .as_ref()
            .ok_or("the session liveness KV is not connected yet")?;
        // Keep the measured state in `live` so it can be restored after handover.
        let mut published = entry.clone();
        if publication == Publication::ActiveDuringHandover {
            published.state = SessionLivenessState::Active;
        }
        let bytes = value(&published, project)?;
        let cap = bucket_spec()
            .ok_or("bus-naming declares no session-liveness bucket")?
            .max_value_bytes as usize;
        if bytes.len() > cap {
            tracing::warn!(
                value_bytes = bytes.len(),
                max_value_bytes = cap,
                session = %entry.session_id,
                "session liveness KV skipped a value over the bucket's per-value cap"
            );
            return self.skip(&entry.session_id).await;
        }
        let unchanged = {
            let mut written = self.written.0.lock().unwrap();
            let unchanged = match written.get(&key) {
                Some((at_ms, old))
                    if published.last_activity_ms < at_ms.saturating_add(ACTIVITY_PRECISION_MS) =>
                {
                    // With the written time filled in, the bytes differ only if
                    // something else changed.
                    published.last_activity_ms = *at_ms;
                    value(&published, project)? == *old
                }
                _ => false,
            };
            if !unchanged {
                // Until this put succeeds, the key's value is unknown.
                written.remove(&key);
            }
            unchanged
        };
        if !unchanged {
            tokio::time::timeout(IO_TIMEOUT, kv.put(&key, bytes.clone()))
                .await
                .map_err(|e| e.to_string())??;
            self.written
                .0
                .lock()
                .unwrap()
                .insert(key, (entry.last_activity_ms, bytes));
        }
        self.skipped.lock().unwrap().remove(&entry.session_id);
        Ok(())
    }

    #[cfg(test)]
    async fn observe(&mut self, entry: SessionLivenessEntry) -> Result<(), String> {
        let residence = (entry.state != SessionLivenessState::Gone)
            .then(|| self.observation_residences([&entry]).next())
            .flatten();
        self.observe_with_placements(&entry, &mut None, residence)
            .await
    }

    fn observation_residences<'a>(
        &self,
        observations: impl IntoIterator<Item = &'a SessionLivenessEntry>,
    ) -> std::vec::IntoIter<LivenessResidence> {
        let sessions: Vec<_> = observations
            .into_iter()
            .filter(|entry| entry.state != SessionLivenessState::Gone)
            .map(|entry| (entry.harness.as_str(), entry.session_id.as_str()))
            .collect();
        self.store
            .session_liveness_residences(&sessions)
            .unwrap_or_default()
            .into_iter()
    }

    async fn observe_with_placements(
        &mut self,
        entry: &SessionLivenessEntry,
        placements: &mut Option<Vec<Placement>>,
        residence: Option<LivenessResidence>,
    ) -> Result<(), String> {
        let old = self.live.remove(&entry.session_id);
        self.projects.remove(&entry.session_id);
        self.publications.remove(&entry.session_id);
        if entry.state != SessionLivenessState::Gone {
            self.live.insert(entry.session_id.clone(), entry.clone());
        }
        if let Some(old_key) = old.as_ref().and_then(key) {
            if Some(&old_key) != key(entry).as_ref() {
                self.delete(&old_key).await?;
            }
        }
        if entry.state == SessionLivenessState::Gone {
            self.skipped.lock().unwrap().remove(&entry.session_id);
            if let Some(key) = key(entry) {
                self.delete(&key).await?;
            }
            return Ok(());
        }
        let project = if let Some(hint) = &entry.project_id_hint {
            Some(hint.clone())
        } else {
            if placements.is_none() {
                *placements = Some(self.placements()?);
            }
            project_id(entry, placements.as_deref().unwrap())
        };
        let publication = if let Some(residence) = residence {
            Publication::from_residence(residence)
        } else {
            // If the batch read failed, apply the per-session error handling.
            // One broken away lookup must not suppress a handover or fail the
            // rest of the observations before they are processed.
            let flips = self.store.list_nonterminal_residence_flips().ok();
            if Self::keep_active(entry, flips.as_deref()) {
                Publication::ActiveDuringHandover
            } else {
                Publication::from_away(
                    self.store
                        .entorhinal_session_away(&entry.harness, &entry.session_id)
                        .map_err(|error| error.to_string())?,
                )
            }
        };
        self.put(entry, project.as_deref(), publication).await?;
        self.publications
            .insert(entry.session_id.clone(), publication);
        self.projects.insert(entry.session_id.clone(), project);
        Ok(())
    }

    async fn refresh_projects(&mut self, all: bool) -> Result<(), String> {
        if self.live.is_empty() {
            return Ok(());
        }
        let placements = if self
            .live
            .values()
            .any(|entry| entry.project_id_hint.is_none())
        {
            self.placements()?
        } else {
            Vec::new()
        };
        let flips = self.store.list_nonterminal_residence_flips().ok();
        let entries: Vec<_> = self
            .live
            .values()
            .map(|entry| (entry, Self::keep_active(entry, flips.as_deref())))
            .collect();
        let sessions: Vec<_> = entries
            .iter()
            .filter(|(_, keep_active)| !keep_active)
            .map(|(entry, _)| (entry.harness.as_str(), entry.session_id.as_str()))
            .collect();
        let mut away = self
            .store
            .entorhinal_sessions_away(&sessions)
            .map_err(|error| error.to_string())?
            .into_iter();
        let mut changed = Vec::new();
        for (entry, keep_active) in entries {
            let project = project_id(entry, &placements);
            let publication = if keep_active {
                Publication::ActiveDuringHandover
            } else {
                Publication::from_away(away.next().expect("one decision per requested session"))
            };
            if all
                || self.projects.get(&entry.session_id) != Some(&project)
                || self.publications.get(&entry.session_id) != Some(&publication)
            {
                changed.push((entry.clone(), project, publication));
            }
        }
        for (entry, project, publication) in changed {
            self.put(&entry, project.as_deref(), publication).await?;
            self.publications
                .insert(entry.session_id.clone(), publication);
            self.projects.insert(entry.session_id, project);
        }
        Ok(())
    }

    /// Rewrites the whole bucket from `live`. The marker comes down before the
    /// first change, and `run` puts it back once nothing waits any more, so a
    /// reader never sees it while a key may still hold a state from before.
    async fn reconcile(&mut self) -> Result<(), String> {
        // A full pass rewrites every key, whatever this writer last put.
        self.written.0.lock().unwrap().clear();
        self.delete(RECONCILED_KEY).await?;
        let kv = self
            .kv
            .as_ref()
            .ok_or("the session liveness KV is not connected yet")?;
        let keys = tokio::time::timeout(IO_TIMEOUT, kv.keys())
            .await
            .map_err(|e| e.to_string())??;
        let live_keys: std::collections::BTreeSet<_> = self.live.values().filter_map(key).collect();
        for key in keys {
            if !live_keys.contains(&key) {
                self.delete(&key).await?;
            }
        }
        self.refresh_projects(true).await?;
        self.marker_owed = true;
        Ok(())
    }

    async fn put_marker(&self) -> Result<(), String> {
        let skipped = self.skipped.lock().unwrap().len();
        if skipped > 0 {
            tracing::warn!(
                skipped,
                "session liveness KV left _reconciled down: the bucket can't hold every live session"
            );
            return Ok(());
        }
        let kv = self
            .kv
            .as_ref()
            .ok_or("the session liveness KV is not connected yet")?;
        let sessions = self
            .publications
            .values()
            .filter(|&&publication| publication != Publication::Withheld)
            .count();
        let bytes = serde_jcs::to_vec(&Marker {
            boot_id: crate::process_incarnation::process_incarnation(),
            sessions,
        })
        .map_err(|e| e.to_string())?;
        tokio::time::timeout(IO_TIMEOUT, kv.put(RECONCILED_KEY, bytes))
            .await
            .map_err(|e| e.to_string())?
    }

    async fn handle_failure(&mut self, error: String) {
        // A key may now be stale, so take the marker down until the
        // retry's full pass puts it back. If this delete fails too, that
        // pass starts by deleting it.
        self.marker_owed = false;
        let _ = self.delete(RECONCILED_KEY).await;
        self.failed(error);
    }

    async fn apply_commands(&mut self, commands: &mut [Command]) {
        // Share reads only among observations already received together. A
        // later receive, placement wake or reconnect reads the store afresh.
        let mut placements = None;
        let mut residences = None;
        let mut commands = commands;
        while let Some((command, tail)) = commands.split_first_mut() {
            commands = tail;
            let result = match command {
                Command::Connect { kv, sessions } => {
                    placements = None;
                    residences = None;
                    self.kv = Some(kv.clone());
                    self.live = std::mem::take(sessions)
                        .into_iter()
                        .filter(|s| s.state != SessionLivenessState::Gone)
                        .map(|s| (s.session_id.clone(), s))
                        .collect();
                    self.projects.clear();
                    self.publications.clear();
                    self.skipped.lock().unwrap().clear();
                    self.retry_at = None;
                    self.reconcile().await
                }
                Command::Observe(entry) => {
                    let residence = if entry.state == SessionLivenessState::Gone {
                        None
                    } else {
                        residences
                            .get_or_insert_with(|| {
                                self.observation_residences(std::iter::once(&*entry).chain(
                                    commands.iter().map_while(|command| match command {
                                        Command::Observe(entry) => Some(entry),
                                        _ => None,
                                    }),
                                ))
                            })
                            .next()
                    };
                    self.observe_with_placements(entry, &mut placements, residence)
                        .await
                }
                Command::Gone(session) => {
                    residences = None;
                    if let Some(mut entry) = self.live.get(session).cloned() {
                        entry.state = SessionLivenessState::Gone;
                        self.observe_with_placements(&entry, &mut placements, None)
                            .await
                    } else {
                        Ok(())
                    }
                }
            };
            if let Err(error) = result {
                placements = None;
                residences = None;
                self.handle_failure(error).await;
            }
        }
    }

    /// Moves what waits into `live` without writing it, up to the next new
    /// connection. The caller then runs a full pass, which writes all of `live`.
    fn take_into_live(&mut self, waiting: &mut Vec<Command>) {
        let end = waiting
            .iter()
            .position(|command| matches!(command, Command::Connect { .. }))
            .unwrap_or(waiting.len());
        for command in waiting.drain(..end) {
            let (session, entry) = match command {
                Command::Observe(entry) if entry.state != SessionLivenessState::Gone => {
                    (entry.session_id.clone(), Some(entry))
                }
                Command::Observe(entry) => (entry.session_id, None),
                Command::Gone(session) => (session, None),
                Command::Connect { .. } => unreachable!("the range ends before a connection"),
            };
            self.projects.remove(&session);
            self.publications.remove(&session);
            if let Some(entry) = entry {
                self.live.insert(session, entry);
            } else {
                self.live.remove(&session);
                self.skipped.lock().unwrap().remove(&session);
            }
        }
    }

    async fn run(mut self, mut receiver: mpsc::UnboundedReceiver<Command>, changed: Arc<Notify>) {
        let mut waiting = Vec::new();
        loop {
            if self.marker_owed {
                // A new connection may be among what arrived. It then runs a pass
                // of its own, and the marker is put back after that one.
                take_all(&mut receiver, &mut waiting);
                if waiting.is_empty() {
                    self.marker_owed = false;
                    if let Err(error) = self.put_marker().await {
                        self.handle_failure(error).await;
                    }
                }
            }
            let deadline = self.retry_at.unwrap_or_else(|| Instant::now() + RETRY);
            let result = tokio::select! {
                // A due retry comes first: traffic must not postpone it.
                biased;
                _ = tokio::time::sleep_until(deadline), if self.retry_at.is_some() => {
                    self.retry_at = None;
                    // The pass writes all of `live`, so what waits doesn't need a
                    // write of its own.
                    take_all(&mut receiver, &mut waiting);
                    self.take_into_live(&mut waiting);
                    self.reconcile().await
                },
                _ = changed.notified(), if self.kv.is_some() => self.refresh_projects(false).await,
                open = receive(&mut receiver, &mut waiting) => {
                    if !open { return; }
                    let count = waiting.len().min(COMMAND_BATCH);
                    let mut commands: Vec<_> = waiting.drain(..count).collect();
                    self.apply_commands(&mut commands).await;
                    Ok(())
                },
            };
            if let Err(error) = result {
                self.handle_failure(error).await;
            }
        }
    }
}

#[cfg(test)]
#[path = "session_liveness_residence_tests.rs"]
mod residence_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::{
        agent_identity_replica::PlacementSnapshot, dev_descriptor, open_migrated_for_tests,
    };
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    };
    use tokio::sync::oneshot;

    fn entry(session: &str, root: &str) -> SessionLivenessEntry {
        SessionLivenessEntry {
            session_id: session.into(),
            harness: "broca".into(),
            project_id_hint: None,
            canonical_root: root.into(),
            state: SessionLivenessState::Active,
            last_activity_ms: 17,
        }
    }

    fn placement(project: &str, roots: &[&str]) -> Placement {
        Placement {
            rootless: false,
            project_id: project.into(),
            workspace_id: Some("workspace".into()),
            roots: roots.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn store() -> (tempfile::TempDir, Arc<AlfonsoCoreStore>) {
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "session-kv",
                root.path().join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        (root, store)
    }

    fn set_placements(store: &AlfonsoCoreStore, projects: Vec<Placement>) {
        store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "1".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects,
            })
            .unwrap();
    }

    #[tokio::test]
    async fn idle_placement_refresh_skips_sql_and_status_bursts_share_one_snapshot() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        let mut worker = Worker::new(store.clone());
        worker.kv = Some(kv.clone());
        let reads = store.connection_access_call_count();
        for _ in 0..60 {
            worker.refresh_projects(false).await.unwrap();
        }
        assert_eq!(store.connection_access_call_count() - reads, 0);

        // Two status sweeps a minute, with eight observations in each queued burst.
        for expected in ["before", "after"] {
            set_placements(&store, vec![placement(expected, &["/repo"])]);
            let reads = store.connection_access_call_count();
            let mut burst: Vec<_> = (0..8)
                .map(|i| Command::Observe(entry(&format!("s{i}"), "/repo")))
                .collect();
            worker.apply_commands(&mut burst).await;
            // One placement read and one residence read for the whole burst.
            assert_eq!(store.connection_access_call_count() - reads, 2);
            let values = kv.values.lock().unwrap();
            for i in 0..8 {
                let value: serde_json::Value =
                    serde_json::from_slice(&values[&k(&format!("s{i}"))]).unwrap();
                assert_eq!(value["projectId"], expected);
            }
        }
    }

    #[tokio::test]
    async fn observation_bursts_share_residences_until_the_next_placement_wake() {
        use prefrontal_core_store::{
            agent_registry::NewResidenceFlip, entorhinal_residence::EntorhinalResidence,
        };

        let (_root, store) = store();
        for (agent, harness, session) in [
            ("agent_away", "broca", "away"),
            ("agent_flip", "opencode", "flip"),
        ] {
            store
                .register_inbox_test_head(agent, harness, session)
                .unwrap();
            store
                .record_entorhinal_residence(&EntorhinalResidence {
                    agent_id: agent.into(),
                    status: "held_elsewhere".into(),
                    holder: Some("other".into()),
                    holder_box: None,
                    holder_name: None,
                    epoch: 1,
                    observed_at_ms: 10,
                })
                .unwrap();
        }
        let source = store
            .get_agent_row("agent_flip")
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        let mut destination = source.clone();
        destination.address_json =
            serde_json::json!({"server":"fixture","session":"destination","version":1}).to_string();
        store
            .begin_residence_flip(&NewResidenceFlip {
                agent_id: "agent_flip".into(),
                flip_id: "move".into(),
                canonical_input_hash: "b".repeat(64),
                expected_residence_epoch: source.epoch,
                expected_machine_id: Some(source.machine_id),
                expected_harness: Some(source.harness),
                destination,
                mode: "graceful".into(),
                started_at_ms: 11,
            })
            .unwrap();

        let kv = Arc::new(MemoryKv::default());
        let changed = Arc::new(Notify::new());
        let (sender, receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(Worker::new(store.clone()).run(receiver, changed.clone()));
        sender
            .send(Command::Connect {
                kv: kv.clone(),
                sessions: vec![],
            })
            .unwrap();
        kv.wait_for(3).await;
        let observe = |head| sender.send(Command::Observe(head)).unwrap();

        // A single observation is published without waiting to fill a batch.
        let reads = store.connection_access_call_count();
        observe(entry("single", "/repo"));
        kv.wait_for(4).await;
        assert_eq!(store.connection_access_call_count() - reads, 2);

        let mut held = entry("held", "/repo");
        held.state = SessionLivenessState::Idle;
        let flip = SessionLivenessEntry {
            harness: "opencode".into(),
            session_id: "flip".into(),
            ..held.clone()
        };
        let away = entry("away", "/repo");
        for (end, expected) in [
            (
                7,
                &["put:broca.held", "put:opencode.flip", "delete:broca.away"][..],
            ),
            (8, &["delete:broca.away"][..]),
        ] {
            let reads = store.connection_access_call_count();
            let start = kv.ops().len();
            for head in [&held, &flip, &away] {
                observe(head.clone());
            }
            kv.wait_for(end).await;
            assert_eq!(store.connection_access_call_count() - reads, 2);
            assert_eq!(&kv.ops()[start..], expected);
        }
        {
            let values = kv.values.lock().unwrap();
            let state = |head| {
                serde_json::from_slice::<serde_json::Value>(&values[&key(head).unwrap()]).unwrap()
            };
            assert_eq!(state(&held)["state"], "idle");
            assert_eq!(state(&flip)["state"], "active");
            assert!(!values.contains_key(&key(&away).unwrap()));
        }

        // Finish the drained run in order, then let the pending wake see the
        // returned claim rather than republishing the run's away decision.
        kv.put_started.notified().await;
        let (release, gate) = oneshot::channel();
        *kv.gate.lock().unwrap() = Some(gate);
        held.last_activity_ms += ACTIVITY_PRECISION_MS;
        observe(held);
        observe(away.clone());
        tokio::time::timeout(Duration::from_secs(2), kv.put_started.notified())
            .await
            .unwrap();
        store
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: "agent_away".into(),
                status: "held_here".into(),
                holder: None,
                holder_box: None,
                holder_name: None,
                epoch: 2,
                observed_at_ms: 12,
            })
            .unwrap();
        changed.notify_one();
        release.send(()).unwrap();
        kv.wait_for(11).await;
        assert_eq!(
            kv.ops()[8..],
            ["put:broca.held", "delete:broca.away", "put:broca.away"]
        );
        assert!(kv.values.lock().unwrap().contains_key(&key(&away).unwrap()));
        drop(sender);
        task.await.unwrap();
    }

    #[test]
    fn project_hint_else_longest_byte_exact_root_with_component_boundary_and_cross_project_ties() {
        let roots = vec![
            placement("short", &["/repo"]),
            placement("deep", &["/repo/deep", "/repo/deep"]),
        ];
        for root in ["/repo/deep", "/repo/deep/child"] {
            assert_eq!(
                project_id(&entry("s", root), &roots).as_deref(),
                Some("deep")
            );
        }
        assert_eq!(
            project_id(&entry("s", "/repo/deepish"), &roots).as_deref(),
            Some("short")
        );
        for root in ["/repository", "/Repo", "/elsewhere"] {
            assert_eq!(project_id(&entry("s", root), &roots), None);
        }
        let mut tied = roots.clone();
        tied.push(placement("other", &["/repo/deep"]));
        assert_eq!(project_id(&entry("s", "/repo/deep/child"), &tied), None);
        tied.push(placement("deeper", &["/repo/deep/child"]));
        assert_eq!(
            project_id(&entry("s", "/repo/deep/child"), &tied).as_deref(),
            Some("deeper")
        );
        let mut hinted = entry("s", "/elsewhere");
        hinted.project_id_hint = Some("hint".into());
        assert_eq!(project_id(&hinted, &tied).as_deref(), Some("hint"));
        assert_eq!(
            project_id(&entry("s", "/child"), &[placement("root", &["/"])]).as_deref(),
            Some("root")
        );
        assert_eq!(
            project_id(
                &entry("s", "/repo/a"),
                &[placement("trailing", &["/repo/"])]
            )
            .as_deref(),
            Some("trailing")
        );
    }

    /// The bucket key for a Broca session named `session`.
    fn k(session: &str) -> String {
        key(&entry(session, "/repo")).unwrap()
    }

    fn unhex(hex: &str) -> String {
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        String::from_utf8(bytes).unwrap()
    }

    #[derive(Default)]
    struct MemoryKv {
        values: Mutex<BTreeMap<String, Vec<u8>>>,
        operations: Mutex<Vec<String>>,
        fail: AtomicBool,
        fail_next_put: Mutex<bool>,
        gate: Mutex<Option<oneshot::Receiver<()>>>,
        put_started: Notify,
        changed: Notify,
    }

    impl MemoryKv {
        fn record(&self, op: String) -> Result<(), String> {
            self.operations.lock().unwrap().push(op);
            self.changed.notify_one();
            if self.fail.load(Ordering::SeqCst) {
                Err("offline".into())
            } else {
                Ok(())
            }
        }

        /// Recorded operations with each session key's hex id decoded, so
        /// expectations read as session names. The value-bytes test further
        /// down pins the real hex keys.
        fn ops(&self) -> Vec<String> {
            self.operations
                .lock()
                .unwrap()
                .iter()
                .map(|op| match op.split_once(':') {
                    Some((verb, key)) => match key.split_once('.') {
                        Some((harness, hex)) => format!("{verb}:{harness}.{}", unhex(hex)),
                        None => op.clone(),
                    },
                    None => op.clone(),
                })
                .collect()
        }

        async fn wait_for(&self, count: usize) {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let changed = self.changed.notified();
                    if self.operations.lock().unwrap().len() >= count {
                        return;
                    }
                    changed.await;
                }
            })
            .await
            .unwrap();
        }
    }

    #[async_trait]
    impl Kv for MemoryKv {
        async fn keys(&self) -> Result<Vec<String>, String> {
            self.record("keys".into())?;
            Ok(self.values.lock().unwrap().keys().cloned().collect())
        }
        async fn put(&self, key: &str, value: Vec<u8>) -> Result<(), String> {
            let gate = self.gate.lock().unwrap().take();
            self.put_started.notify_one();
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            self.record(format!("put:{key}"))?;
            if std::mem::take(&mut *self.fail_next_put.lock().unwrap()) {
                return Err("offline".into());
            }
            self.values.lock().unwrap().insert(key.into(), value);
            Ok(())
        }
        async fn delete(&self, key: &str) -> Result<(), String> {
            self.record(format!("delete:{key}"))?;
            self.values.lock().unwrap().remove(key);
            Ok(())
        }
    }

    #[tokio::test]
    async fn residence_flip_liveness_is_busy_until_terminal() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, NewResidenceFlip, ResidenceHarness,
            ResidenceState,
        };

        fn state(kv: &MemoryKv, session: &SessionLivenessEntry) -> String {
            let values = kv.values.lock().unwrap();
            let value: serde_json::Value =
                serde_json::from_slice(&values[&key(session).unwrap()]).unwrap();
            value["state"].as_str().unwrap().to_string()
        }

        for terminal in ["completed", "failed", "quarantined"] {
            let (root, store) = store();
            let machine = store.ensure_local_machine_binding().unwrap();
            let agent = store
                .create_agent_row(&CreateAgentRow {
                    name: "flip test head".into(),
                    tag: "head".into(),
                    role: AgentRole::Head,
                    project_id: Some("project-liveness".into()),
                    workspace_id: None,
                    persona_ref: None,
                    residence: AgentResidence {
                        machine_id: machine.machine_id,
                        harness: ResidenceHarness::OpenCode,
                        address_json:
                            serde_json::json!({"server":"test","session":"flip-source","version":1})
                                .to_string(),
                        epoch: 0,
                        state: ResidenceState::Live,
                    },
                    created_at_ms: 1,
                })
                .unwrap();
            let agent_id = agent.agent_id;
            let source = store
                .get_agent_row(&agent_id)
                .unwrap()
                .unwrap()
                .residence
                .unwrap();
            let mut destination = source.clone();
            destination.address_json =
                serde_json::json!({"server":"test","session":"flip-destination","version":1})
                    .to_string();
            let kv = Arc::new(MemoryKv::default());
            let mut worker = Worker::new(store.clone());
            worker.kv = Some(kv.clone());
            let mut source_entry = entry("flip-source", "/repo");
            source_entry.harness = "opencode".into();
            source_entry.state = SessionLivenessState::Idle;
            let mut destination_entry = source_entry.clone();
            destination_entry.session_id = "flip-destination".into();
            worker.observe(source_entry.clone()).await.unwrap();
            assert_eq!(state(&kv, &source_entry), "idle");

            store
                .begin_residence_flip(&NewResidenceFlip {
                    agent_id: agent_id.clone(),
                    flip_id: "f1".into(),
                    canonical_input_hash: "b".repeat(64),
                    expected_residence_epoch: source.epoch,
                    expected_machine_id: Some(source.machine_id),
                    expected_harness: Some(source.harness),
                    destination,
                    mode: "graceful".into(),
                    started_at_ms: 10,
                })
                .unwrap();
            for phase in [
                "prepared",
                "source_drained",
                "source_revoked",
                "destination_minted",
                "destination_materialized",
            ] {
                worker.observe(source_entry.clone()).await.unwrap();
                worker.observe(destination_entry.clone()).await.unwrap();
                assert_eq!(state(&kv, &source_entry), "active");
                assert_eq!(state(&kv, &destination_entry), "active");
                assert_eq!(worker.live["flip-source"].state, SessionLivenessState::Idle);
                assert_eq!(
                    worker.live["flip-destination"].state,
                    SessionLivenessState::Idle
                );
                if terminal != "completed" {
                    break;
                }
                match phase {
                    "prepared" => {
                        store
                            .advance_residence_flip(&agent_id, "f1", phase, "source_drained", 11)
                            .unwrap();
                    }
                    "source_drained" => {
                        store
                            .advance_residence_flip(&agent_id, "f1", phase, "source_revoked", 12)
                            .unwrap();
                    }
                    "source_revoked" => {
                        store.mint_flip_destination(&agent_id, "f1", 13).unwrap();
                    }
                    "destination_minted" => {
                        store
                            .advance_residence_flip(
                                &agent_id,
                                "f1",
                                phase,
                                "destination_materialized",
                                14,
                            )
                            .unwrap();
                    }
                    _ => {}
                }
            }
            set_placements(&store, vec![placement("moved", &["/repo"])]);
            worker.refresh_projects(false).await.unwrap();
            assert_eq!(state(&kv, &source_entry), "active");
            worker.reconcile().await.unwrap();
            assert_eq!(state(&kv, &destination_entry), "active");
            if terminal == "completed" {
                store
                    .complete_residence_flip(&agent_id, "f1", "{}", 15)
                    .unwrap();
            } else {
                store
                    .terminalize_prepared_residence_flip(
                        &agent_id,
                        "f1",
                        terminal,
                        terminal,
                        None,
                        (terminal == "quarantined").then_some((
                            "quarantine",
                            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        )),
                        15,
                    )
                    .unwrap();
            }
            worker.reconcile().await.unwrap();
            assert_eq!(state(&kv, &source_entry), "idle");
            assert_eq!(state(&kv, &destination_entry), "idle");

            // An unreadable flip list cannot make an idle session safe to move.
            rusqlite::Connection::open(root.path().join("store.db"))
                .unwrap()
                .execute_batch("ALTER TABLE residence_flip RENAME TO unavailable_residence_flip")
                .unwrap();
            worker.observe(source_entry.clone()).await.unwrap();
            assert_eq!(state(&kv, &source_entry), "active");
            assert_eq!(worker.live["flip-source"].state, SessionLivenessState::Idle);
        }
    }

    #[tokio::test]
    async fn values_are_jcs_without_paths_keys_are_hex_and_oversized_values_are_skipped() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        let mut worker = Worker::new(store);
        worker.kv = Some(kv.clone());
        worker
            .observe(entry("sample", "/private/path"))
            .await
            .unwrap();
        assert_eq!(kv.values.lock().unwrap()["broca.73616d706c65"], br#"{"harness":"broca","lastActivityMs":17,"projectId":null,"sessionId":"sample","state":"active"}"#);
        // A Broca head adopted by name holds `:`, which a NATS key refuses;
        // hex keeps every session id, whatever its characters, in the bucket.
        for raw in [
            "alfonso:head:agent_9000000000000101",
            "wild*card",
            "space here",
            "nonasciié",
        ] {
            worker.observe(entry(raw, "/repo")).await.unwrap();
        }
        assert!(kv.values.lock().unwrap().contains_key(
            "broca.616c666f6e736f3a686561643a6167656e745f39303030303030303030303030313031"
        ));
        let mut oversized = entry("large", "/repo");
        oversized.project_id_hint =
            Some("x".repeat(bucket_spec().unwrap().max_value_bytes as usize));
        worker.observe(oversized).await.unwrap();
        worker.observe(entry("", "/repo")).await.unwrap();
        assert_eq!(kv.values.lock().unwrap().len(), 5);
        let mut bad_harness = entry("s", "/repo");
        bad_harness.harness = "two words".into();
        assert_eq!(key(&bad_harness), None);
    }

    #[tokio::test]
    async fn placement_changes_reput_only_changed_projects_including_null_and_hint_precedence() {
        let (_root, store) = store();
        set_placements(&store, vec![placement("first", &["/repo"])]);
        let kv = Arc::new(MemoryKv::default());
        let mut worker = Worker::new(store.clone());
        worker.kv = Some(kv.clone());
        worker
            .observe(entry("derived", "/repo/child"))
            .await
            .unwrap();
        let mut hinted = entry("hinted", "/repo/child");
        hinted.project_id_hint = Some("explicit".into());
        worker.observe(hinted).await.unwrap();
        for i in 0..12 {
            let mut unchanged = entry(&format!("extra-{i}"), "/repo/child");
            unchanged.project_id_hint = Some("explicit".into());
            worker.observe(unchanged).await.unwrap();
        }
        let before = kv.ops();
        let reads = store.connection_access_call_count();
        worker.refresh_projects(false).await.unwrap();
        // Three reads: project placements, ongoing handovers, and one residence batch.
        assert_eq!(store.connection_access_call_count() - reads, 3);
        assert_eq!(kv.ops(), before);
        set_placements(&store, vec![placement("second", &["/repo"])]);
        worker.refresh_projects(false).await.unwrap();
        assert_eq!(&kv.ops()[before.len()..], ["put:broca.derived"]);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&kv.values.lock().unwrap()[&k("derived")])
                .unwrap()["projectId"],
            "second"
        );
        set_placements(
            &store,
            vec![
                placement("second", &["/repo"]),
                placement("tie", &["/repo"]),
            ],
        );
        worker.refresh_projects(false).await.unwrap();
        assert!(serde_json::from_slice::<serde_json::Value>(
            &kv.values.lock().unwrap()[&k("derived")]
        )
        .unwrap()["projectId"]
            .is_null());
    }

    #[tokio::test]
    async fn a_slow_put_cannot_land_after_a_newer_gone_delete() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        let (sender, receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(Worker::new(store).run(receiver, Arc::new(Notify::new())));
        sender
            .send(Command::Connect {
                kv: kv.clone(),
                sessions: vec![],
            })
            .unwrap();
        kv.wait_for(3).await;
        let (release, gate) = oneshot::channel();
        *kv.gate.lock().unwrap() = Some(gate);
        sender.send(Command::Observe(entry("s", "/repo"))).unwrap();
        kv.put_started.notified().await;
        sender.send(Command::Gone("s".into())).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(
            kv.ops().as_slice(),
            ["delete:_reconciled", "keys", "put:_reconciled"]
        );
        release.send(()).unwrap();
        kv.wait_for(5).await;
        drop(sender);
        task.await.unwrap();
        assert_eq!(kv.ops()[3..], ["put:broca.s", "delete:broca.s"]);
        assert!(!kv.values.lock().unwrap().contains_key(&k("s")));
    }

    /// An observation this many minutes in, far enough apart that every newer
    /// one has to be written.
    fn at(session: &str, minute: i64) -> SessionLivenessEntry {
        SessionLivenessEntry {
            last_activity_ms: minute * ACTIVITY_PRECISION_MS,
            ..entry(session, "/repo")
        }
    }

    fn written(kv: &MemoryKv, session: &str) -> serde_json::Value {
        serde_json::from_slice(&kv.values.lock().unwrap()[&k(session)]).unwrap()
    }

    fn last_minute(kv: &MemoryKv, session: &str) -> i64 {
        written(kv, session)["lastActivityMs"].as_i64().unwrap() / ACTIVITY_PRECISION_MS
    }

    #[tokio::test]
    async fn what_waits_behind_a_slow_put_is_folded_up_to_a_new_connection() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        let (sender, receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(Worker::new(store).run(receiver, Arc::new(Notify::new())));
        let connect = |sessions| {
            let kv = kv.clone();
            sender.send(Command::Connect { kv, sessions }).unwrap();
        };
        let observe = |session, minute| {
            sender.send(Command::Observe(at(session, minute))).unwrap();
        };
        connect(vec![]);
        kv.wait_for(3).await;
        // Forget the start of the marker's put.
        kv.put_started.notified().await;
        let (release, gate) = oneshot::channel();
        *kv.gate.lock().unwrap() = Some(gate);
        observe("slow", 1);
        kv.put_started.notified().await;

        for round in 100..120 {
            for session in ["a", "b", "c"] {
                observe(session, round);
            }
        }
        sender.send(Command::Gone("b".into())).unwrap();
        for round in 200..220 {
            observe("c", round);
            observe("a", round);
        }
        connect(vec![at("a", 300), at("c", 300)]);
        for round in 400..420 {
            observe("a", round);
        }
        release.send(()).unwrap();
        drop(sender);
        task.await.unwrap();

        assert_eq!(
            kv.ops()[3..],
            [
                "put:broca.slow",
                "put:broca.a",
                "put:broca.b",
                "put:broca.c",
                "delete:broca.b",
                "delete:_reconciled",
                "keys",
                "delete:broca.slow",
                "put:broca.a",
                "put:broca.c",
                "put:_reconciled",
            ]
        );
        assert_eq!(last_minute(&kv, "a"), 419);
        assert_eq!(last_minute(&kv, "c"), 300);
    }

    #[tokio::test]
    async fn a_newer_activity_time_alone_is_written_once_a_minute() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        let mut worker = Worker::new(store);
        worker.kv = Some(kv.clone());
        let mut running = entry("s", "/repo");
        for step in 0..100 {
            running.last_activity_ms = 1_000 + step * 600;
            worker.observe(running.clone()).await.unwrap();
        }
        assert_eq!(session_puts(&kv), 1);
        assert_eq!(written(&kv, "s")["lastActivityMs"], 1_000);

        // Any other change is written at once, with the newest time.
        let mut idle = running.clone();
        idle.state = SessionLivenessState::Idle;
        idle.last_activity_ms += 1;
        worker.observe(idle.clone()).await.unwrap();
        assert_eq!(session_puts(&kv), 2);
        assert_eq!(written(&kv, "s")["state"], "idle");
        assert_eq!(written(&kv, "s")["lastActivityMs"], 60_401);

        // A minute counts from the time that was written last.
        for (later_ms, puts) in [(59_999, 2), (60_000, 3), (60_001, 3)] {
            let mut later = idle.clone();
            later.last_activity_ms += later_ms;
            worker.observe(later).await.unwrap();
            assert_eq!(session_puts(&kv), puts, "{later_ms}");
        }
        assert_eq!(written(&kv, "s")["lastActivityMs"], 120_401);

        // A project change on a placement wake carries the newest time, too.
        set_placements(&worker.store, vec![placement("project", &["/repo"])]);
        worker.refresh_projects(false).await.unwrap();
        assert_eq!(session_puts(&kv), 4);
        assert_eq!(written(&kv, "s")["projectId"], "project");
        assert_eq!(written(&kv, "s")["lastActivityMs"], 120_402);

        // So does a full pass, as after a reconnect.
        idle.last_activity_ms += 60_500;
        worker.observe(idle).await.unwrap();
        assert_eq!(session_puts(&kv), 4);
        worker.reconcile().await.unwrap();
        assert_eq!(session_puts(&kv), 5);
        assert_eq!(written(&kv, "s")["lastActivityMs"], 120_901);
    }

    #[tokio::test(start_paused = true)]
    async fn a_due_retry_writes_what_waits_before_it_puts_the_marker_back() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        let mut worker = Worker::new(store);
        worker.kv = Some(kv.clone());
        worker.observe(at("s", 1)).await.unwrap();
        worker.observe(at("ended", 1)).await.unwrap();
        worker.retry_at = Some(Instant::now());
        tokio::time::advance(Duration::from_secs(1)).await;
        let (sender, receiver) = mpsc::unbounded_channel();
        for minute in 2..5 {
            sender.send(Command::Observe(at("s", minute))).unwrap();
        }
        sender.send(Command::Gone("ended".into())).unwrap();
        drop(sender);
        worker.run(receiver, Arc::new(Notify::new())).await;
        assert_eq!(
            kv.ops()[2..],
            [
                "delete:_reconciled",
                "keys",
                "delete:broca.ended",
                "put:broca.s",
                "put:_reconciled"
            ]
        );
        assert_eq!(last_minute(&kv, "s"), 4);
        assert_eq!(marker(&kv).unwrap()["sessions"], 1);
    }

    /// Runs a worker whose full pass over the idle sessions `a` and `b`, for a new
    /// connection or a due retry, is held at its first put.
    async fn held_pass(
        kv: &Arc<MemoryKv>,
        store: Arc<AlfonsoCoreStore>,
        retry: bool,
    ) -> (
        mpsc::UnboundedSender<Command>,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let mut worker = Worker::new(store);
        let (sender, receiver) = mpsc::unbounded_channel();
        let sessions: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|session| SessionLivenessEntry {
                state: SessionLivenessState::Idle,
                ..entry(session, "/repo")
            })
            .collect();
        if retry {
            worker.kv = Some(kv.clone());
            for session in sessions {
                worker.observe(session).await.unwrap();
            }
            // Forget these two puts.
            kv.put_started.notified().await;
            kv.operations.lock().unwrap().clear();
            worker.retry_at = Some(Instant::now());
            tokio::time::advance(Duration::from_secs(1)).await;
        } else {
            sender
                .send(Command::Connect {
                    kv: kv.clone(),
                    sessions,
                })
                .unwrap();
        }
        let (release, gate) = oneshot::channel();
        *kv.gate.lock().unwrap() = Some(gate);
        let task = tokio::spawn(worker.run(receiver, Arc::new(Notify::new())));
        kv.put_started.notified().await;
        (sender, release, task)
    }

    #[tokio::test(start_paused = true)]
    async fn what_changes_during_a_full_pass_is_written_before_the_marker() {
        for retry in [false, true] {
            let (_root, store) = store();
            let kv = Arc::new(MemoryKv::default());
            let (sender, release, task) = held_pass(&kv, store, retry).await;
            sender.send(Command::Observe(entry("a", "/repo"))).unwrap();
            sender.send(Command::Gone("b".into())).unwrap();
            release.send(()).unwrap();
            drop(sender);
            task.await.unwrap();
            assert_eq!(
                kv.ops(),
                [
                    "delete:_reconciled",
                    "keys",
                    "put:broca.a",
                    "put:broca.b",
                    "put:broca.a",
                    "delete:broca.b",
                    "put:_reconciled"
                ],
                "retry: {retry}"
            );
            assert_eq!(written(&kv, "a")["state"], "active");
            assert_eq!(marker(&kv).unwrap()["sessions"], 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_pass_leaves_the_marker_to_a_newer_connection() {
        for retry in [false, true] {
            let (_root, store) = store();
            let kv = Arc::new(MemoryKv::default());
            let (sender, release, task) = held_pass(&kv, store, retry).await;
            let newer = Arc::new(MemoryKv::default());
            sender
                .send(Command::Connect {
                    kv: newer.clone(),
                    sessions: vec![entry("a", "/repo")],
                })
                .unwrap();
            release.send(()).unwrap();
            drop(sender);
            task.await.unwrap();
            assert_eq!(
                kv.ops(),
                ["delete:_reconciled", "keys", "put:broca.a", "put:broca.b"],
                "retry: {retry}"
            );
            assert_eq!(
                newer.ops(),
                [
                    "delete:_reconciled",
                    "keys",
                    "put:broca.a",
                    "put:_reconciled"
                ]
            );
        }
    }

    fn marker(kv: &MemoryKv) -> Option<serde_json::Value> {
        kv.values
            .lock()
            .unwrap()
            .get(RECONCILED_KEY)
            .map(|bytes| serde_json::from_slice(bytes).unwrap())
    }

    #[tokio::test(start_paused = true)]
    async fn startup_reconnect_and_sixty_second_failure_retry_reconcile_stale_keys() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        kv.values.lock().unwrap().insert(k("stale"), vec![]);
        let (sender, receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(Worker::new(store).run(receiver, Arc::new(Notify::new())));
        sender
            .send(Command::Connect {
                kv: kv.clone(),
                sessions: vec![entry("s", "/repo")],
            })
            .unwrap();
        kv.wait_for(5).await;
        assert_eq!(
            kv.ops().as_slice(),
            [
                "delete:_reconciled",
                "keys",
                "delete:broca.stale",
                "put:broca.s",
                "put:_reconciled"
            ]
        );
        assert_eq!(
            marker(&kv).unwrap(),
            serde_json::json!({
                "bootId": crate::process_incarnation::process_incarnation(),
                "sessions": 1
            })
        );
        kv.fail.store(true, Ordering::SeqCst);
        sender.send(Command::Gone("s".into())).unwrap();
        // The failed delete is followed by an attempt to take the marker down.
        kv.wait_for(7).await;
        assert_eq!(kv.ops()[5..], ["delete:broca.s", "delete:_reconciled"]);
        assert!(kv.values.lock().unwrap().contains_key(&k("s")));
        tokio::time::advance(Duration::from_secs(59)).await;
        assert_eq!(kv.operations.lock().unwrap().len(), 7);
        // A second failure must not postpone the original retry deadline.
        sender
            .send(Command::Observe(entry("another", "/repo")))
            .unwrap();
        kv.wait_for(9).await;
        kv.fail.store(false, Ordering::SeqCst);
        tokio::time::advance(Duration::from_secs(1)).await;
        kv.wait_for(14).await;
        // The retry's full pass takes the marker down first, because the delete
        // after the failure could not.
        assert_eq!(
            kv.ops()[9..],
            [
                "delete:_reconciled",
                "keys",
                "delete:broca.s",
                "put:broca.another",
                "put:_reconciled"
            ]
        );
        assert!(kv.values.lock().unwrap().contains_key(&k("another")));
        assert_eq!(marker(&kv).unwrap()["sessions"], 1);
        kv.values.lock().unwrap().insert(k("crash"), vec![]);
        sender
            .send(Command::Connect {
                kv: kv.clone(),
                sessions: vec![entry("another", "/repo")],
            })
            .unwrap();
        kv.wait_for(19).await;
        assert!(!kv.values.lock().unwrap().contains_key(&k("crash")));
        assert!(marker(&kv).is_some());
        drop(sender);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn a_successful_write_after_a_failure_leaves_the_marker_down_until_the_retry() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        let (sender, receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(Worker::new(store).run(receiver, Arc::new(Notify::new())));
        sender
            .send(Command::Connect {
                kv: kv.clone(),
                sessions: vec![],
            })
            .unwrap();
        kv.wait_for(3).await;
        assert!(marker(&kv).is_some());
        // The put fails but the marker delete after it succeeds.
        *kv.fail_next_put.lock().unwrap() = true;
        sender.send(Command::Observe(entry("s", "/repo"))).unwrap();
        kv.wait_for(5).await;
        assert!(marker(&kv).is_none());
        sender.send(Command::Observe(entry("t", "/repo"))).unwrap();
        kv.wait_for(6).await;
        assert!(
            marker(&kv).is_none(),
            "only a full pass may put the marker back"
        );
        drop(sender);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn a_session_the_bucket_cannot_hold_keeps_the_marker_down() {
        let (_root, store) = store();
        let kv = Arc::new(MemoryKv::default());
        let (sender, receiver) = mpsc::unbounded_channel();
        let task = tokio::spawn(Worker::new(store).run(receiver, Arc::new(Notify::new())));
        let mut odd = entry("odd", "/repo");
        odd.harness = "two words".into();
        sender
            .send(Command::Connect {
                kv: kv.clone(),
                sessions: vec![entry("s", "/repo"), odd],
            })
            .unwrap();
        kv.wait_for(4).await;
        tokio::task::yield_now().await;
        assert_eq!(
            kv.ops().as_slice(),
            [
                "delete:_reconciled",
                "keys",
                "delete:_reconciled",
                "put:broca.s"
            ]
        );
        assert!(
            marker(&kv).is_none(),
            "a reader would read the odd session as gone"
        );
        // Once every live session fits again, the next full pass restores it.
        sender
            .send(Command::Connect {
                kv: kv.clone(),
                sessions: vec![entry("s", "/repo")],
            })
            .unwrap();
        kv.wait_for(8).await;
        assert_eq!(marker(&kv).unwrap()["sessions"], 1);
        drop(sender);
        task.await.unwrap();
    }

    #[test]
    fn a_harness_name_starting_with_underscore_never_forms_a_key() {
        let mut odd = entry("reconciled", "/repo");
        odd.harness = "".into();
        assert_eq!(key(&odd), None);
        odd.harness = "_x".into();
        assert_eq!(key(&odd), None);
    }

    /// Session puts recorded by the memory KV, without the reconcile marker.
    fn session_puts(kv: &MemoryKv) -> usize {
        kv.operations
            .lock()
            .unwrap()
            .iter()
            .filter(|op| op.starts_with("put:") && op.as_str() != format!("put:{RECONCILED_KEY}"))
            .count()
    }

    #[tokio::test]
    async fn an_unchanged_value_is_put_once_until_a_reconcile() {
        let (_root, store) = store();
        set_placements(&store, vec![placement("project", &["/repo"])]);
        let kv = Arc::new(MemoryKv::default());
        let mut worker = Worker::new(store.clone());
        worker.kv = Some(kv.clone());
        let heads: Vec<_> = (0..3)
            .map(|i| entry(&format!("head-{i}"), "/repo"))
            .collect();
        for head in &heads {
            worker.observe(head.clone()).await.unwrap();
        }
        assert_eq!(session_puts(&kv), 3);

        // Even when dedup skips every put, the queued burst reads fresh
        // placements and residences so those changes still reach the bucket.
        let reads = store.connection_access_call_count();
        let mut burst: Vec<_> = heads.iter().cloned().map(Command::Observe).collect();
        worker.apply_commands(&mut burst).await;
        assert_eq!(session_puts(&kv), 3);
        assert_eq!(store.connection_access_call_count() - reads, 2);

        // A changed value is put.
        let mut idle = heads[0].clone();
        idle.state = SessionLivenessState::Idle;
        worker.observe(idle.clone()).await.unwrap();
        assert_eq!(session_puts(&kv), 4);

        // A deleted key is written again when its session comes back.
        let mut gone = idle.clone();
        gone.state = SessionLivenessState::Gone;
        worker.observe(gone).await.unwrap();
        worker.observe(idle.clone()).await.unwrap();
        assert_eq!(session_puts(&kv), 5);

        // A put that failed is tried again by the next identical report.
        let mut later = heads[1].clone();
        later.last_activity_ms += ACTIVITY_PRECISION_MS;
        *kv.fail_next_put.lock().unwrap() = true;
        assert!(worker.observe(later.clone()).await.is_err());
        worker.observe(later).await.unwrap();
        assert_eq!(session_puts(&kv), 7);

        // A full reconcile writes every live key again.
        worker.reconcile().await.unwrap();
        assert_eq!(session_puts(&kv), 7 + heads.len());

        // So does a restarted writer.
        let mut restarted = Worker::new(store.clone());
        restarted.kv = Some(kv.clone());
        restarted.observe(heads[2].clone()).await.unwrap();
        assert_eq!(session_puts(&kv), 8 + heads.len());
    }
}
