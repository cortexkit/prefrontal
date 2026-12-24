//! Core's observational model facts. Routing owns judgments, not this catalog.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[path = "fusiform_catalog_trust.rs"]
mod trust;
use trust::{Standing, TrustedCatalog};

const REFRESH: Duration = Duration::from_secs(45 * 60);

/// One model's row, as JSON text of the members core reads.
///
/// The catalog lists every model Fusiform knows, retired ones included, and
/// each row repeats where every fact came from. Held as decoded JSON, a whole
/// catalog takes well over a hundred megabytes; a reader needs one row at a
/// time, so a row is decoded when it is read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Row(Box<str>);
prefrontal_core::held_bytes!(Row { 0 });

/// The row members this module, [`consumer_models`] and [`rate`] read, beside
/// the `rate.` ones. A reader of another member must add it here, or it reads
/// as missing.
const ROW_MEMBERS: &[&str] = &[
    "existence",
    "model.status",
    "model.lineage",
    "limit.context",
    "limit.output",
    "capability.attachment",
    "capability.input_modalities",
    "capability.reasoning_options",
];
const RATE_MEMBERS: &[&str] = &["state", "currency", "exponent", "units"];

impl Row {
    fn new(mut row: Value) -> Self {
        if let Some(members) = row.as_object_mut() {
            members.retain(|name, value| {
                if !name.starts_with("rate.") {
                    return ROW_MEMBERS.contains(&name.as_str());
                }
                if let Some(rate) = value.as_object_mut() {
                    rate.retain(|name, _| RATE_MEMBERS.contains(&name.as_str()));
                }
                true
            });
        }
        Self(row.to_string().into())
    }

    pub fn read(&self) -> Value {
        serde_json::from_str(&self.0).unwrap_or_default()
    }
}

impl<'de> Deserialize<'de> for Row {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Value::deserialize(deserializer).map(Self::new)
    }
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct Snapshot {
    pub catalog_version: i64,
    pub resolved_at_ms: i64,
    pub models: BTreeMap<String, Row>,
    /// Fusiform's `time_windows`: the hours in which a provider bills some of
    /// its models at another rate, which the rows serve as
    /// `rate.<role>.window.<name>` beside the plain `rate.<role>`. Every
    /// `catalog.get` page repeats the list; [`get`] keeps one copy of each.
    #[serde(default)]
    pub time_windows: Vec<Value>,
    /// The trust id every page carried. `None` from a Fusiform that predates
    /// trust ids.
    #[serde(default)]
    pub trust_id: Option<String>,
}
prefrontal_core::held_bytes!(entries(models) Snapshot { models, time_windows, trust_id });

/// Which of a row's token rates apply at one instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RateWindow {
    /// No time window covers the model: the plain `rate.<role>` keys apply.
    Base,
    /// The named window covers the model: `rate.<role>.window.<name>` applies.
    Named(String),
    /// A window that may cover the model cannot be read, or two differently
    /// named windows cover it at once, so no served rate can be trusted.
    Unknown,
}

const DAY_MS: i64 = 86_400_000;

/// Whether `window` covers `provider`/`model` at `at_ms`: `Ok(Some(name))`
/// when it does, `Ok(None)` when it does not, and `Err(())` when a window that
/// may cover the model has a member this reader cannot interpret. Instants
/// are half-open: `established_at_ms` and `from_ms` are inside, `until_ms` is
/// not; spans cover `start_minute` up to, not including, `end_minute`.
fn window_in_force<'a>(
    window: &'a Value,
    provider: &str,
    model: &str,
    at_ms: i64,
) -> Result<Option<&'a str>, ()> {
    let present = |member: &str| window.get(member).filter(|value| !value.is_null());
    if window["provider"].as_str().ok_or(())? != provider {
        return Ok(None);
    }
    if let Some(models) = present("models") {
        let mut scoped = false;
        for id in models.as_array().ok_or(())? {
            scoped |= id.as_str().ok_or(())? == model;
        }
        if !scoped {
            return Ok(None);
        }
    }
    let name = window["window"]
        .as_str()
        .filter(|name| !name.is_empty())
        .ok_or(())?;
    if window["timezone"] != "UTC" {
        return Err(());
    }
    let established = window["established_at_ms"].as_i64().ok_or(())?;
    let until = present("until_ms")
        .map(|v| v.as_i64().ok_or(()))
        .transpose()?;
    if at_ms < established || until.is_some_and(|until| at_ms >= until) {
        return Ok(None);
    }
    // A missing exception list can only make this reader price a holiday at
    // the window's rate, never the reverse, so it reads as no exceptions.
    if let Some(exceptions) = present("exceptions") {
        for exception in exceptions.as_array().ok_or(())? {
            let from = exception["from_ms"].as_i64().ok_or(())?;
            let until = exception["until_ms"].as_i64().ok_or(())?;
            if from <= at_ms && at_ms < until {
                return Ok(None);
            }
        }
    }
    // 1970-01-01 was a Thursday; weekdays count Monday as 1 and Sunday as 7.
    let weekday = (at_ms.div_euclid(DAY_MS) + 3).rem_euclid(7) + 1;
    let minute = at_ms.rem_euclid(DAY_MS) / 60_000;
    let mut covered = false;
    for span in window["spans"].as_array().ok_or(())? {
        let start = span["start_minute"].as_i64().ok_or(())?;
        let end = span["end_minute"].as_i64().ok_or(())?;
        // A span that wraps past midnight or leaves the day is not part of the
        // contract; refusing it beats silently never matching it.
        if !(0 <= start && start < end && end <= 1440) {
            return Err(());
        }
        let mut on_day = false;
        for day in span["weekdays"].as_array().ok_or(())? {
            on_day |= day.as_i64().ok_or(())? == weekday;
        }
        covered |= on_day && start <= minute && minute < end;
    }
    Ok(covered.then_some(name))
}

impl Snapshot {
    /// Which token rates of the `provider/model` row `key` apply at `at_ms`.
    pub fn rate_window(&self, key: &str, at_ms: i64) -> RateWindow {
        let Some((provider, model)) = key.split_once('/') else {
            return RateWindow::Base;
        };
        let mut active: Option<&str> = None;
        for window in &self.time_windows {
            match window_in_force(window, provider, model, at_ms) {
                Err(()) => return RateWindow::Unknown,
                Ok(None) => {}
                Ok(Some(name)) => {
                    if active.is_some_and(|other| other != name) {
                        return RateWindow::Unknown;
                    }
                    active = Some(name);
                }
            }
        }
        active.map_or(RateWindow::Base, |name| RateWindow::Named(name.to_owned()))
    }

    /// The USD-per-million-token rate for `role` (`input`, `output`, ...) of
    /// the present row `key` at `at_ms`. Inside a time window this is the
    /// row's `rate.<role>.window.<name>`, and `None` when the row serves no
    /// such key: the plain `rate.<role>` is the rate outside the window, so
    /// pricing a windowed token with it would understate the cost.
    pub fn rate_at(&self, key: &str, role: &str, at_ms: i64) -> Option<f64> {
        let row = self.entry(key)?;
        match self.rate_window(key, at_ms) {
            RateWindow::Base => rate(&row, &format!("rate.{role}")),
            RateWindow::Named(name) => rate(&row, &format!("rate.{role}.window.{name}")),
            RateWindow::Unknown => None,
        }
    }

    pub fn entry(&self, key: &str) -> Option<Value> {
        self.models
            .get(key)
            .map(Row::read)
            .filter(|row| row["existence"] == "present")
    }

    pub fn fact(&self, key: &str) -> RouteModelFact {
        let entry = self.entry(key);
        let entry = entry.as_ref();
        let context = entry.and_then(|row| row["limit.context"].as_u64());
        let output = entry.and_then(|row| row["limit.output"].as_u64());
        let family = entry
            .and_then(|row| row["model.lineage"].as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        RouteModelFact {
            known: entry.is_some(),
            supports_vision: entry.and_then(vision),
            family_source: family.as_ref().map(|_| "curated".into()),
            family,
            context_window: context,
            max_output_tokens: output
                .filter(|output| *output > 0 && context.is_none_or(|context| *output < context)),
        }
    }

    /// Return the raw catalog output fact for evidence-package sizing. Runner
    /// sends leave output limits to routing and the runner.
    pub fn raw_output(&self, key: &str) -> Option<u64> {
        self.entry(key)?["limit.output"].as_u64()
    }

    pub fn variants(&self, key: &str) -> Vec<String> {
        let mut variants = Vec::new();
        let entry = self.entry(key);
        if let Some(options) = entry
            .as_ref()
            .and_then(|row| row["capability.reasoning_options"].as_array())
        {
            for option in options {
                if option["type"] == "effort" {
                    for effort in option["values"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                    {
                        if !variants.iter().any(|v| v == effort) {
                            variants.push(effort.to_owned());
                        }
                    }
                }
            }
        }
        variants
    }
}

pub(super) fn vision(row: &Value) -> Option<bool> {
    match row
        .get("capability.input_modalities")
        .filter(|value| !value.is_null())
    {
        None => row["capability.attachment"].as_bool(),
        Some(value) => value
            .as_array()
            .filter(|items| items.iter().all(Value::is_string))
            .map(|items| items.iter().any(|item| item == "image")),
    }
}

pub(super) fn rate(row: &Value, key: &str) -> Option<f64> {
    let value = &row[key];
    match value["state"].as_str()? {
        "stated_zero" | "not_billed" => Some(0.0),
        "priced" if value["currency"] == "USD" => {
            let denominator = 10_f64.powi(i32::try_from(value["exponent"].as_u64()?).ok()?);
            if !denominator.is_finite() {
                return None;
            }
            let amount = value["units"].as_i64()? as f64 / denominator;
            (amount.is_finite() && amount >= 0.0).then_some(amount)
        }
        _ => None,
    }
}

#[derive(Default)]
pub(super) struct CatalogCache {
    catalog: Arc<TrustedCatalog>,
    data: tokio::sync::Mutex<CatalogData>,
    events: std::sync::Mutex<EventRefresh>,
    wake: Arc<tokio::sync::Notify>,
}

impl CatalogCache {
    /// A cache that follows the trust file in CortexKit's data directory.
    pub(super) fn trusting(data_dir: &Path) -> Self {
        Self::over(Arc::new(trust::TrustPath(
            fusiform_protocol::catalog_trust_path(data_dir),
        )))
    }

    /// A cache that supplies its catalog copy only while the trust file read
    /// through `file` allows it.
    fn over(file: Arc<dyn trust::TrustFile>) -> Self {
        Self {
            catalog: TrustedCatalog::tracked(file),
            ..Self::default()
        }
    }
}

#[derive(Default)]
struct EventRefresh {
    first: Option<tokio::time::Instant>,
    latest: Option<tokio::time::Instant>,
    retry_at: Option<tokio::time::Instant>,
    running: bool,
}

#[derive(Default)]
struct CatalogData {
    timer_started: bool,
    checked: Option<tokio::time::Instant>,
    /// The trust id current at `checked`. A different one is a reason to ask
    /// Fusiform again at once, so a recovery does not wait out the interval.
    checked_trust: Option<String>,
    refreshed: Option<tokio::time::Instant>,
}

fn payload(bytes: &[u8]) -> Result<Value, RoutingCallError> {
    let mut value: Value =
        serde_json::from_slice(bytes).map_err(|e| RoutingCallError::Transport(e.to_string()))?;
    let value = value
        .as_object_mut()
        .and_then(|envelope| envelope.remove("result"))
        .unwrap_or(value);
    if let Some(error) = value
        .get("error")
        .or_else(|| value.get("code").map(|_| &value))
    {
        return Err(RoutingCallError::Module {
            code: error["code"].as_str().unwrap_or("unknown").into(),
            message: error["message"].as_str().unwrap_or("").into(),
            detail: error
                .get("detail")
                .filter(|detail| !detail.is_null())
                .cloned(),
        });
    }
    Ok(value)
}

/// Fetch the whole catalog. Every page must carry the same source, version,
/// resolve time and trust id; a page that differs, or that has an id where the
/// first had none, starts the fetch over from page one.
async fn get(link: &dyn RoutingLink) -> Result<Snapshot, RoutingCallError> {
    for restart in 0..=3 {
        let mut models = BTreeMap::new();
        let mut time_windows: Vec<Value> = Vec::new();
        let mut identity = None;
        let mut tokens = BTreeSet::new();
        let mut token: Option<String> = None;
        loop {
            let mut arguments = json!({"include_retired":true,"paged":true});
            if let Some(token) = &token {
                arguments["page_token"] = json!(token);
            }
            let reply = link
                .fusiform_call(
                    serde_json::to_vec(&json!({"name":"catalog.get","arguments":arguments}))
                        .unwrap(),
                )
                .await
                .and_then(|bytes| payload(&bytes));
            let mut page = match reply {
                Err(RoutingCallError::Module { ref code, .. })
                    if code == "catalog_changed" && token.is_some() && restart < 3 =>
                {
                    break
                }
                other => other?,
            };
            let page_identity = ["source", "catalog_version", "resolved_at_ms", "trust_id"]
                .map(|field| page.get_mut(field).map(Value::take).unwrap_or_default());
            if identity.as_ref().is_some_and(|old| old != &page_identity) {
                if restart < 3 {
                    break;
                }
                return Err(RoutingCallError::Transport(
                    "Fusiform page identity changed".into(),
                ));
            }
            let Some(Value::Object(rows)) = page.get_mut("models").map(Value::take) else {
                return Err(RoutingCallError::Transport(
                    "Fusiform models missing".into(),
                ));
            };
            for (key, row) in rows {
                if models.insert(key, Row::new(row)).is_some() {
                    return Err(RoutingCallError::Transport(
                        "Fusiform repeated model".into(),
                    ));
                }
            }
            // Kept unparsed: a member that is not a list becomes one entry
            // that `window_in_force` cannot read, so pricing reads as unknown
            // instead of the whole catalog read failing.
            let windows = match page.get_mut("time_windows").map(Value::take) {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Array(windows)) => windows,
                Some(other) => vec![other],
            };
            for window in windows {
                if !time_windows.contains(&window) {
                    time_windows.push(window);
                }
            }
            token = match page.get("next_page_token").filter(|v| !v.is_null()) {
                Some(value) => Some(
                    value
                        .as_str()
                        .ok_or_else(|| {
                            RoutingCallError::Transport("Fusiform invalid page token".into())
                        })?
                        .to_owned(),
                ),
                None => None,
            };
            if let Some(token) = &token {
                if !tokens.insert(token.clone()) {
                    return Err(RoutingCallError::Transport(
                        "Fusiform repeated page token".into(),
                    ));
                }
                identity = Some(page_identity);
            } else {
                let [_, catalog_version, resolved_at_ms, trust_id] = page_identity;
                let integer = |value| {
                    serde_json::from_value::<i64>(value)
                        .map_err(|e| RoutingCallError::Transport(e.to_string()))
                };
                let trust_id = match trust_id {
                    Value::Null => None,
                    Value::String(id) if trust::valid_id(&id) => Some(id),
                    _ => {
                        return Err(RoutingCallError::Transport(
                            "Fusiform invalid trust id".into(),
                        ))
                    }
                };
                return Ok(Snapshot {
                    catalog_version: integer(catalog_version)?,
                    resolved_at_ms: integer(resolved_at_ms)?,
                    models,
                    time_windows,
                    trust_id,
                });
            }
        }
    }
    unreachable!()
}

impl LazyRoutingCooldownRecorder {
    pub(super) fn schedule_catalog_refresh(&self) {
        let mut events = self.facts.events.lock().unwrap();
        let now = tokio::time::Instant::now();
        events.first.get_or_insert(now);
        events.latest = Some(now);
        if events.running {
            self.facts.wake.notify_one();
            return;
        }
        events.running = true;
        let weak = Arc::downgrade(&self.facts);
        let wake = self.facts.wake.clone();
        let mut reader = self.clone();
        reader.facts = Arc::new(CatalogCache::default());
        tokio::spawn(async move {
            loop {
                let Some(facts) = weak.upgrade() else { break };
                let deadline = {
                    let mut events = facts.events.lock().unwrap();
                    let event_deadline = events.first.zip(events.latest).map(|(first, latest)| {
                        (latest + Duration::from_secs(2)).min(first + Duration::from_secs(15))
                    });
                    let deadline = match (event_deadline, events.retry_at) {
                        (Some(event), Some(retry)) => Some(event.min(retry)),
                        (event, retry) => event.or(retry),
                    };
                    if deadline.is_none() {
                        events.running = false;
                    }
                    deadline
                };
                let Some(deadline) = deadline else { break };
                drop(facts);
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => {},
                    _ = wake.notified() => continue,
                }
                let Some(facts) = weak.upgrade() else { break };
                {
                    let mut events = facts.events.lock().unwrap();
                    // Recheck under the lock: an event may have extended the deadline.
                    let event_deadline = events.first.zip(events.latest).map(|(first, latest)| {
                        (latest + Duration::from_secs(2)).min(first + Duration::from_secs(15))
                    });
                    let deadline = match (event_deadline, events.retry_at) {
                        (Some(event), Some(retry)) => event.min(retry),
                        (event, retry) => event.or(retry).unwrap(),
                    };
                    if tokio::time::Instant::now() < deadline {
                        continue;
                    }
                    events.first = None;
                    events.latest = None;
                    events.retry_at = None;
                }
                reader.facts = facts;
                let result = reader.force_catalog_refresh().await;
                if result.is_err() {
                    reader.facts.events.lock().unwrap().retry_at =
                        Some(tokio::time::Instant::now() + Duration::from_secs(30));
                }
                reader.facts = Arc::new(CatalogCache::default());
            }
        });
    }

    pub(super) async fn force_catalog_refresh(&self) -> Result<(), String> {
        let mut cache = self.facts.data.lock().await;
        self.facts.catalog.check().await;
        // A confirmed "no catalog" is an answer. Retrying can't improve on it;
        // the trust file changes when there is something to fetch again.
        if self.facts.catalog.standing() == Standing::NoCatalog {
            return Ok(());
        }
        self.refresh_catalog(&mut cache, true).await?;
        cache.checked = Some(tokio::time::Instant::now());
        cache.checked_trust = self.facts.catalog.trust_id();
        Ok(())
    }

    /// Ask Fusiform for its status and, when needed or `forced`, its catalog.
    /// `Ok` means Fusiform gave a final answer, which may be that the catalog
    /// was withdrawn. On `Err` the held copy stays, usable only while trusted.
    async fn refresh_catalog(&self, cache: &mut CatalogData, forced: bool) -> Result<(), String> {
        let catalog = &self.facts.catalog;
        let now = tokio::time::Instant::now();
        let lease = self.lease().await?;
        let started = catalog.revision();
        let status = lease
            .fusiform_call(
                serde_json::to_vec(&json!({"name":"catalog.status","arguments":{"polls":1}}))
                    .unwrap(),
            )
            .await
            .and_then(|bytes| payload(&bytes));
        if catalog.heard(started, &status) {
            return Ok(());
        }
        let status = status.map_err(|e| format!("{e:?}"))?;
        let version = status["catalog_version"]
            .as_i64()
            .ok_or("fusiform's catalog.status reply has no catalog_version")?;
        catalog.check().await;
        match catalog.standing() {
            Standing::Usable => {}
            Standing::NoCatalog => return Ok(()),
            // Without confirmed trust a fetched catalog could not be used.
            Standing::Unconfirmed => return Err("Fusiform catalog trust is unconfirmed".into()),
        }
        let due = cache
            .refreshed
            .is_none_or(|at| now.duration_since(at) >= REFRESH);
        if !(forced || due || catalog.needs_fetch(version)) {
            return Ok(());
        }
        let started = catalog.revision();
        let fetched = get(&**lease).await;
        let fetched = match fetched {
            Ok(snapshot) => snapshot,
            Err(error) => {
                let reply = Err(error);
                if catalog.heard(started, &reply) {
                    return Ok(());
                }
                return reply.map(|_| ()).map_err(|e| format!("{e:?}"));
            }
        };
        // Trust may have changed while the pages were on their way.
        catalog.recheck().await;
        if !catalog.install(fetched, forced) {
            return Err("Fusiform catalog does not match its current trust".into());
        }
        cache.refreshed = Some(now);
        Ok(())
    }

    pub(super) fn catalog_snapshot(&self) -> BoxFuture<'_, Option<Arc<Snapshot>>> {
        Box::pin(async move {
            let mut cache = self.facts.data.lock().await;
            if !cache.timer_started {
                cache.timer_started = true;
                let weak = Arc::downgrade(&self.facts);
                let mut reader = self.clone();
                reader.facts = Arc::new(CatalogCache::default());
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(REFRESH).await;
                        let Some(facts) = weak.upgrade() else {
                            break;
                        };
                        reader.facts = facts;
                        reader.facts.data.lock().await.checked = None;
                        Box::pin(reader.catalog_snapshot()).await;
                        reader.facts = Arc::new(CatalogCache::default());
                    }
                });
            }
            let catalog = &self.facts.catalog;
            catalog.check().await;
            if catalog.standing() == Standing::NoCatalog {
                return None;
            }
            let now = tokio::time::Instant::now();
            let trust = catalog.trust_id();
            // One status read per minute, even when many vision and persona readers share
            // a recorder. The independent deadline forces resolves when polls stand still.
            if cache.checked_trust == trust
                && cache
                    .checked
                    .is_some_and(|checked| now.duration_since(checked) < Duration::from_secs(60))
            {
                return catalog.snapshot();
            }
            cache.checked = Some(now);
            cache.checked_trust = trust;
            // A failed refresh leaves the last good copy, if it is still trusted.
            let _ = self.refresh_catalog(&mut cache, false).await;
            catalog.check().await;
            let snapshot = catalog.snapshot();
            if snapshot.is_some() {
                cache.checked_trust = catalog.trust_id();
            }
            snapshot
        })
    }

    /// The held catalog for callers that can't wait for a file or a reply.
    pub(super) fn cached_catalog_snapshot(&self) -> Option<Arc<Snapshot>> {
        self.facts.catalog.snapshot_without_waiting()
    }

    /// Whether `snapshot`, taken before the caller waited for something else,
    /// may still supply estimates.
    pub(super) async fn catalog_still_trusted(&self, snapshot: &Snapshot) -> bool {
        self.facts.catalog.still_trusted(snapshot).await
    }
}

/// Compat with Fusiform's protocol 0.89.0 served golden
/// (`test-vectors/fusiform-served-0890-v1/cases.json`, fusiform commit
/// `c478bb11`). Every changed case runs through the real decoders: the
/// `catalog.get` pages through [`get`], and every other reply through the
/// shared [`payload`] envelope check. `catalog.status` has no struct
/// decoder; the tests below pin the only two operations the readers apply
/// to it (the envelope check and the `catalog_version` read), so a strict
/// reader would still have to accept both the new optional
/// `legacy_store_moved_to` field and the removed `normalization_findings`
/// field. `graded_by` / `marked_by` are opaque data here: nothing in this
/// crate reads them, so the `operator` to `user` rename only passes through.
#[cfg(test)]
mod served_0890_compat_tests {
    use super::*;

    const FIXTURE: &str = include_str!("../../../test-vectors/fusiform-served-0890-v1/cases.json");

    const CATALOG_GET_CASES: &[&str] = &[
        "catalog.get — chat and per-kind media grades",
        "catalog.get — marked and unmarked rows",
        "catalog.get — operator decision grade",
        "catalog.get — operator search grade",
        "catalog.get — operator transcription grade",
        "catalog.get — synthetic operator quality scores",
    ];

    const STATUS_CASES: &[&str] = &[
        "catalog.status",
        "catalog.status — previous models.dev database archived",
        "catalog.status — normalization findings",
    ];

    const ENVELOPE_CASES: &[&str] = &[
        "quality.decommission — commit",
        "quality.decommission — preview",
        "quality.grade — effort preview",
        "quality.grade — preview",
        "quality.grade — transcription commit",
        "quality.grades — decision prefix",
        "quality.grades — history",
        "quality.grades — local prefix",
        "quality.marks — history",
        "quality.withdraw — commit",
        "plan.prices — every curated row",
        "quality-grades-prefix-v1/local-two-entries.json",
    ];

    struct SingleReply {
        reply: Vec<u8>,
    }

    impl RoutingLink for SingleReply {
        fn fusiform_call(
            &self,
            _body: Vec<u8>,
        ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
            let reply = self.reply.clone();
            Box::pin(async move { Ok(reply) })
        }

        fn call(&self, _body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
            Box::pin(async {
                Err(RoutingCallError::Transport(
                    "compat test serves no routing calls".into(),
                ))
            })
        }

        fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
            Box::pin(async {
                Err(RoutingCallError::Transport(
                    "compat test serves no module catalog".into(),
                ))
            })
        }
    }

    fn cases() -> Value {
        serde_json::from_str(FIXTURE).unwrap()
    }

    fn wire_envelope(response: &Value) -> Vec<u8> {
        serde_json::to_vec(&json!({ "result": response })).unwrap()
    }

    fn attributions(value: &Value, out: &mut Vec<String>) {
        match value {
            Value::Object(map) => {
                for (key, member) in map {
                    if key == "graded_by" || key == "marked_by" {
                        if let Some(who) = member.as_str() {
                            out.push(who.to_owned());
                        }
                    } else {
                        attributions(member, out);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    attributions(item, out);
                }
            }
            _ => {}
        }
    }

    #[tokio::test]
    async fn served_0890_catalog_get_pages_decode_with_overrides() {
        let cases = cases();
        let mut rows = 0;
        for name in CATALOG_GET_CASES {
            let response = &cases[name]["response"];
            assert!(response.is_object(), "{name} has no response");
            // The new `overrides` disclosure is a top-level sibling of
            // `models`; the decoder keeps only the version, the instant and
            // the rows, so it must not disturb the snapshot.
            assert!(response["overrides"].is_array(), "{name} has no overrides");
            let link = SingleReply {
                reply: wire_envelope(response),
            };
            let snapshot = get(&link)
                .await
                .unwrap_or_else(|error| panic!("{name} rejected: {error:?}"));
            assert_eq!(
                snapshot.catalog_version,
                response["catalog_version"].as_i64().unwrap(),
                "{name} version"
            );
            assert_eq!(
                snapshot.resolved_at_ms,
                response["resolved_at_ms"].as_i64().unwrap(),
                "{name} instant"
            );
            let expected: Vec<&String> = response["models"].as_object().unwrap().keys().collect();
            let mut actual: Vec<&String> = snapshot.models.keys().collect();
            let mut sorted = expected.clone();
            sorted.sort();
            actual.sort();
            assert_eq!(actual, sorted, "{name} rows");
            for key in response["models"].as_object().unwrap().keys() {
                let row = &response["models"][key];
                let known = row["existence"] == "present";
                assert_eq!(snapshot.entry(key).is_some(), known, "{name} {key}");
                assert_eq!(snapshot.fact(key).known, known, "{name} {key}");
                for rate_key in [
                    "rate.input",
                    "rate.cache_read",
                    "rate.cache_write",
                    "rate.output",
                    "rate.reasoning",
                ] {
                    let _ = rate(&snapshot.models[key].read(), rate_key);
                }
                let _ = vision(&snapshot.models[key].read());
                let _ = snapshot.variants(key);
                let _ = snapshot.raw_output(key);
                rows += 1;
            }
        }
        assert!(rows >= 6, "expected the six changed pages, saw {rows} rows");
    }

    #[test]
    fn served_0890_catalog_status_accepts_new_optional_and_removed_fields() {
        let cases = cases();
        for name in STATUS_CASES {
            let response = &cases[name]["response"];
            assert!(response.is_object(), "{name} has no response");
            let status = payload(&wire_envelope(response))
                .unwrap_or_else(|error| panic!("{name} rejected: {error:?}"));
            // The readers' only version check: present on every status shape.
            assert_eq!(
                status["catalog_version"].as_i64(),
                response["catalog_version"].as_i64(),
                "{name} version"
            );
            assert!(status["catalog_version"].as_i64().is_some(), "{name}");
        }
        // The new optional field arrives without breaking the version read,
        // and the removed field is simply absent: no reader requires it.
        let archived = &cases["catalog.status — previous models.dev database archived"]["response"];
        assert_eq!(
            archived["legacy_store_moved_to"].as_str(),
            Some("store.models-dev-20231114T221320Z.db")
        );
        assert!(archived.get("normalization_findings").is_none());
        assert!(cases["catalog.status"]["response"]
            .get("normalization_findings")
            .is_none());
        // The removed shape still decodes: it carries normalization_findings,
        // which no reader requires either.
        assert!(cases["catalog.status — normalization findings"]["response"]
            ["normalization_findings"]
            .is_object());
    }

    #[test]
    fn served_0890_quality_and_prices_envelopes_decode() {
        let cases = cases();
        for name in ENVELOPE_CASES {
            let response = &cases[name]["response"];
            assert!(response.is_object(), "{name} has no response");
            // The shared envelope check must accept these replies: none
            // carries a top-level code or error that would read as a refusal.
            let decoded = payload(&wire_envelope(response));
            assert!(decoded.is_ok(), "{name} rejected: {decoded:?}");
        }
        // The upstream rename from operator-written to tool-written marks is
        // opaque data to prefrontal: every attribution in the changed
        // quality replies now reads `user`, and no reader branches on it.
        for name in ENVELOPE_CASES {
            if !name.starts_with("quality.") && !name.starts_with("quality-grades-prefix") {
                continue;
            }
            let mut who = Vec::new();
            attributions(&cases[name]["response"], &mut who);
            assert!(!who.is_empty(), "{name} carries no attribution");
            assert!(who.iter().all(|mark| mark == "user"), "{name}: {who:?}");
        }
    }
}

#[cfg(test)]
#[path = "fusiform_catalog_served_0910_tests.rs"]
mod served_0910_compat_tests;

#[cfg(test)]
#[path = "fusiform_catalog_served_1060_tests.rs"]
mod served_1060_compat_tests;

#[cfg(test)]
#[path = "fusiform_catalog_served_1070_tests.rs"]
mod served_1070_compat_tests;

#[cfg(test)]
#[path = "fusiform_catalog_first_release_pending_tests.rs"]
mod first_release_pending_tests;

#[cfg(test)]
#[path = "fusiform_catalog_paging_tests.rs"]
mod paging_tests;

#[cfg(test)]
#[path = "fusiform_catalog_trust_tests.rs"]
mod trust_tests;
