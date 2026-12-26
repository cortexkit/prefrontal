//! Memory-only Cingulate presence, shared by push routing and per-head status.

use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use cortexkit_presence::{Deliver, Device, Summary, Where};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{CallOptions, ConsumerOptions, SubscribeOptions};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::callosum_consumer::RingingPhones;
use crate::catalog_follower::CatalogConsumer;

const GET_INTERVAL: Duration = Duration::from_secs(30);
const CALL_TIMEOUT: Duration = Duration::from_millis(300);

type GetFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<(Summary, i64), String>> + Send + 'a>,
>;

trait PresenceGet: Send + Sync {
    fn get(&self) -> GetFuture<'_>;
}

#[derive(Default)]
pub struct Presence {
    latest: RwLock<Option<(Summary, i64)>>,
    suppressed: Mutex<crate::push_sender::BoundedSet<(String, String)>>,
    reader: RwLock<Option<Arc<dyn PresenceGet>>>,
    connection_epoch: std::sync::atomic::AtomicU64,
    phones: Mutex<Phones>,
    first_read: Mutex<FirstRead>,
}

/// Whether a question's default still waits for the person's first location after a start or a
/// lost connection. Until it is known, nobody can say whether a person is there to answer.
#[derive(Default)]
enum FirstRead {
    #[default]
    NotAwaited,
    /// Unknown so far. A due default waits until here.
    AwaitedUntil(tokio::time::Instant),
    /// The location was known since the last start or loss.
    Known,
}

/// How long a due default waits for the first location. Without Connected Devices, or while
/// Alfonso is closed, none comes.
const FIRST_READ_LIMIT: Duration = Duration::from_secs(60);

/// What Connected Devices said last about the phones.
#[derive(Default)]
struct Phones {
    none_rings: Option<bool>,
    asked_at_ms: i64,
}

/// How long an answer about the phones is good for a question's first stamp.
const PHONES_RECHECK_MS: i64 = 60_000;

impl Presence {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("push.presence_suppressed", &self.suppressed);
    }
}

impl std::fmt::Debug for Presence {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Presence").finish_non_exhaustive()
    }
}

impl Presence {
    pub fn summary(&self, now_ms: i64) -> Summary {
        self.latest
            .read()
            .expect("presence poisoned")
            .as_ref()
            .filter(|(_, until)| *until > now_ms)
            .map(|(summary, _)| summary.clone())
            .unwrap_or(Summary {
                location: Where::Unknown,
                watching: Vec::new(),
            })
    }

    pub fn update(&self, summary: Summary, fresh_until_ms: i64) {
        // Connected Devices keeps presence in memory only. After its own start it answers
        // "unknown" until Alfonso reports again, and that doesn't say that nobody is there.
        if summary.location != Where::Unknown {
            *self.first_read() = FirstRead::Known;
        }
        *self.latest.write().expect("presence poisoned") = Some((summary, fresh_until_ms));
    }

    fn first_read(&self) -> std::sync::MutexGuard<'_, FirstRead> {
        self.first_read.lock().expect("first presence poisoned")
    }

    /// Call once when core starts, before anything looks for due defaults.
    pub fn await_first_read(&self) {
        *self.first_read() =
            FirstRead::AwaitedUntil(tokio::time::Instant::now() + FIRST_READ_LIMIT);
    }

    /// Whether a due default has to wait because the person's location hasn't been known since
    /// the start or since the connection was lost.
    pub fn holds_defaults_until_first_read(&self) -> bool {
        matches!(*self.first_read(), FirstRead::AwaitedUntil(until)
            if tokio::time::Instant::now() < until)
    }

    pub fn disconnected(&self) {
        let mut reader = self.reader.write().expect("presence reader poisoned");
        self.connection_epoch
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *reader = None;
        *self.latest.write().expect("presence poisoned") = None;
        // Every failed attempt to connect again ends here, too. Only the loss of a known
        // location starts the time, or a question would wait for as long as they fail.
        let mut first_read = self.first_read();
        if matches!(*first_read, FirstRead::Known) {
            *first_read = FirstRead::AwaitedUntil(tokio::time::Instant::now() + FIRST_READ_LIMIT);
        }
    }

    /// Whether it's time to ask Connected Devices about the phones again.
    pub fn phones_recheck_due(&self, now_ms: i64) -> bool {
        let phones = self.phones.lock().expect("presence phones poisoned");
        now_ms.saturating_sub(phones.asked_at_ms) >= PHONES_RECHECK_MS
    }

    /// Take the newest answer, if there is one, and return what is known now. While nothing
    /// is known there may be a phone, and it must not miss its alert. A list that may leave a
    /// phone out can't take back that one rings. But if nothing better is known, the computer
    /// has to announce: a phone that turns up later gets the alert all the same.
    pub fn no_phone_rings(&self, answer: Option<RingingPhones>, now_ms: i64) -> bool {
        let mut phones = self.phones.lock().expect("presence phones poisoned");
        phones.asked_at_ms = now_ms;
        match answer {
            Some(RingingPhones::Some) => phones.none_rings = Some(false),
            Some(RingingPhones::None) => phones.none_rings = Some(true),
            Some(RingingPhones::NoneListed) => {
                phones.none_rings.get_or_insert(true);
            }
            None => {}
        }
        phones.none_rings.unwrap_or(false)
    }

    async fn current_for_push(&self, now: i64) -> Summary {
        let epoch = self
            .connection_epoch
            .load(std::sync::atomic::Ordering::SeqCst);
        let reader = self
            .reader
            .read()
            .expect("presence reader poisoned")
            .clone();
        if let Some(reader) = reader {
            if let Ok(Ok((summary, until))) = tokio::time::timeout(CALL_TIMEOUT, reader.get()).await
            {
                let _connected = self.reader.read().expect("presence reader poisoned");
                if until > now
                    && self
                        .connection_epoch
                        .load(std::sync::atomic::Ordering::SeqCst)
                        == epoch
                {
                    self.update(summary.clone(), until);
                    return summary;
                }
            }
        }
        // A failed get cannot suppress a push using an older watch frame.
        let _connected = self.reader.read().expect("presence reader poisoned");
        if self
            .connection_epoch
            .load(std::sync::atomic::Ordering::SeqCst)
            == epoch
        {
            *self.latest.write().expect("presence poisoned") = None;
        }
        Summary {
            location: Where::Unknown,
            watching: vec![],
        }
    }

    pub async fn push_decision(
        &self,
        item: &str,
        kind: &str,
        agent: &str,
        now: i64,
    ) -> (Deliver, bool) {
        let summary = self.current_for_push(now).await;
        let deliver = cortexkit_presence::route(&summary, kind, agent, now);
        self.log_suppression(item, kind, agent, deliver);
        (deliver, pushes(deliver))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_get_for_test(&self, summary: Summary, until: i64) {
        struct Fixed(Summary, i64);
        impl PresenceGet for Fixed {
            fn get(&self) -> GetFuture<'_> {
                Box::pin(async { Ok((self.0.clone(), self.1)) })
            }
        }
        self.update(summary.clone(), until);
        *self.reader.write().unwrap() = Some(Arc::new(Fixed(summary, until)));
    }

    /// The place known without asking anyone, for a new question's first stamp.
    pub fn route(&self, kind: &str, agent_id: &str, now_ms: i64) -> Deliver {
        match cortexkit_presence::route(&self.summary(now_ms), kind, agent_id, now_ms) {
            Deliver::Phone
                if self
                    .phones
                    .lock()
                    .expect("presence phones poisoned")
                    .none_rings
                    == Some(true) =>
            {
                Deliver::Desktop
            }
            deliver => deliver,
        }
    }

    #[cfg(test)]
    fn should_push(&self, item: &str, kind: &str, agent: &str, now_ms: i64) -> (Deliver, bool) {
        let deliver = self.route(kind, agent, now_ms);
        self.log_suppression(item, kind, agent, deliver);
        (deliver, pushes(deliver))
    }

    fn log_suppression(&self, item: &str, kind: &str, agent: &str, deliver: Deliver) {
        if deliver == Deliver::None
            && self
                .suppressed
                .lock()
                .expect("presence log poisoned")
                .insert((kind.to_owned(), item.to_owned()))
        {
            tracing::info!(
                item,
                agent_id = agent,
                kind,
                deliver = "none",
                "Presence suppressed a push"
            );
        }
    }

    pub fn segment(&self, agent: &str, now_ms: i64) -> Option<String> {
        let summary = self.summary(now_ms);
        let location = match summary.location {
            Where::Computer => "C",
            Where::Phone => "P",
            Where::Away => "A",
            Where::Unknown => return None,
        };
        let watched = summary.watching.iter().any(|entry| entry.agent_id == agent);
        Some(format!("U:{location}{}", if watched { "*" } else { "" }))
    }
}

/// Whether core sends the phone a push. An item routed to the desktop is not
/// pushed: the desktop app raises its own notification for it, and presence
/// routes to the desktop only while that app reports the user at the computer.
pub fn pushes(deliver: Deliver) -> bool {
    match deliver {
        Deliver::None | Deliver::Desktop => false,
        Deliver::Phone => true,
    }
}

pub fn delivery_name(deliver: Deliver) -> &'static str {
    match deliver {
        Deliver::Desktop => "desktop",
        Deliver::Phone => "phone",
        Deliver::None => "none",
    }
}

#[derive(Deserialize)]
struct GetReply {
    devices: Vec<Device>,
}

struct Reader {
    consumer: CatalogConsumer,
    target: RouteTarget,
    identity: BindIdentity,
}

impl PresenceGet for Reader {
    fn get(&self) -> GetFuture<'_> {
        Box::pin(async {
            let bytes = crate::route_open::call(
                &self.consumer,
                self.target.clone(),
                self.identity.clone(),
                request("presence.get"),
                CallOptions {
                    timeout: CALL_TIMEOUT,
                    ..CallOptions::default()
                },
            )
            .await
            .map_err(|error| error.to_string())?;
            #[derive(Deserialize)]
            struct Envelope {
                pub result: GetReply,
            }
            let reply = serde_json::from_slice::<Envelope>(&bytes)
                .map_err(|error| error.to_string())?
                .result;
            let now = crate::clock::now_ms();
            let summary = cortexkit_presence::summarize(&reply.devices, now);
            let until = reply
                .devices
                .iter()
                .map(|device| device.report.expires_at_ms)
                .max()
                .unwrap_or(now);
            Ok((summary, until))
        })
    }
}

fn provider(modules: &[Value]) -> Result<String, String> {
    let providers: Vec<_> = modules
        .iter()
        .filter(|module| {
            module
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|caps| caps.iter().any(|cap| cap == "presence/v1"))
        })
        .filter_map(|module| module["module_id"].as_str())
        .collect();
    match providers.as_slice() {
        [provider] => Ok((*provider).to_owned()),
        _ => Err("presence/v1 needs exactly one catalog provider".into()),
    }
}

fn request(method: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({"method": method, "params": {}}))
        .expect("presence request serializes")
}

/// A dropped watch is unknown immediately. Reconnect reads get again: presence/v1
/// has no application resume cursor and its watch opens with the current summary.
pub async fn follow(connection_file: &Path, holder: Arc<crate::status_line::StatusLineHolder>) {
    loop {
        if let Err(error) = connected(connection_file, &holder).await {
            tracing::debug!(%error, "Presence watch disconnected");
        }
        holder.presence.disconnected();
        holder.presence_changed();
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
}

async fn connected(
    connection_file: &Path,
    holder: &crate::status_line::StatusLineHolder,
) -> Result<(), String> {
    let consumer = CatalogConsumer::connect(connection_file, ConsumerOptions::default())
        .await
        .map_err(|error| error.to_string())?;
    let catalog = consumer
        .catalog_for("", "presence/v1")
        .await
        .map_err(|error| error.to_string())?;
    // The rest of this function waits on the watch for as long as the
    // connection lasts, so let go of every module's manifest here.
    let module = {
        let modules = serde_json::to_value(&catalog.modules).map_err(|error| error.to_string())?;
        provider(modules.as_array().ok_or("invalid presence catalog")?)?
    };
    drop(catalog);
    let target = RouteTarget::ManagementSurface { module_id: module };
    let identity = BindIdentity::new(prefrontal_core::MODULE_ID, "presence");
    // A held-open watch can consume the route's request capacity. A separate
    // consumer connection keeps get from waiting behind that watch.
    let watch_consumer = CatalogConsumer::connect(connection_file, ConsumerOptions::default())
        .await
        .map_err(|error| error.to_string())?;
    let mut subscription = crate::route_open::subscribe(
        &watch_consumer,
        target.clone(),
        identity.clone(),
        request("presence.watch"),
        SubscribeOptions {
            ..SubscribeOptions::default()
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    let reader: Arc<dyn PresenceGet> = Arc::new(Reader {
        consumer,
        target,
        identity,
    });
    watch_stream(subscription.events(), reader, holder).await
}

async fn watch_stream(
    events: &mut tokio::sync::mpsc::Receiver<Vec<u8>>,
    reader: Arc<dyn PresenceGet>,
    holder: &crate::status_line::StatusLineHolder,
) -> Result<(), String> {
    struct Connected<'a>(&'a crate::status_line::StatusLineHolder);
    impl Drop for Connected<'_> {
        fn drop(&mut self) {
            self.0.presence.disconnected();
            self.0.presence_changed();
        }
    }
    let _connected = Connected(holder);
    let opening = tokio::time::timeout(CALL_TIMEOUT, events.recv())
        .await
        .map_err(|_| "presence watch opening timed out")?
        .ok_or("presence watch ended")?;
    serde_json::from_slice::<Summary>(&opening).map_err(|error| error.to_string())?;
    *holder
        .presence
        .reader
        .write()
        .expect("presence reader poisoned") = Some(reader.clone());
    let mut refresh = tokio::time::interval(GET_INTERVAL);
    loop {
        tokio::select! {
            frame = events.recv() => {
                let bytes = frame.ok_or("presence watch ended")?;
                serde_json::from_slice::<Summary>(&bytes).map_err(|error| error.to_string())?;
            }
            _ = refresh.tick() => {}
        }
        // Watch frames are invalidations, not routing inputs: Cingulate omits
        // timestamp-only refreshes. Get also bounds silence on a stalled watch.
        let (summary, until) = tokio::time::timeout(CALL_TIMEOUT, reader.get())
            .await
            .map_err(|_| "presence.get timed out")??;
        holder.presence.update(summary, until);
        holder.presence_changed();
    }
}

#[cfg(test)]
mod tests;
