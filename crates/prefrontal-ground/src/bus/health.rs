use prefrontal_core_store::bus_outbox::{BusStoreHealth, BUS_QUARANTINE_HEALTH_WINDOW_MS};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Default)]
pub struct BusHealth {
    pub connected: bool,
    pub ever_connected: bool,
    pub store: BusStoreHealth,
    pub last_error: Option<String>,
    pub bus_client: BusConnectionHealth,
    pub room_hub: Option<RoomHubHealth>,
    pub event_feed: BusConnectionHealth,
    pub room_consumer: RoomConsumerHealth,
    pub wake_consumer: RoomConsumerHealth,
    pub consumer_lag: std::collections::HashMap<String, u64>,
    pub consent: Option<crate::consent_client::SharedConsentHealth>,
    /// Broca run events consumed from core's EVENT durable: source, lag, counters.
    pub broca_run_events: Option<Arc<crate::bus::broca_run_events::RunEventHub>>,
}

#[derive(Clone, Debug, Default)]
pub struct BusConnectionHealth {
    failed_since: Option<Instant>,
}

impl BusConnectionHealth {
    /// Retries keep the original failure time while the outage continues.
    pub fn failed(&mut self, now: Instant) {
        self.failed_since.get_or_insert(now);
    }

    /// A successful connection or deliberate close ends the failure streak.
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    pub fn unreachable_at(&self, now: Instant) -> bool {
        self.failed_since
            .is_some_and(|since| now.saturating_duration_since(since) >= Duration::from_secs(60))
    }
}

#[derive(Clone, Debug, serde::Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum RoomHubState {
    Connected,
    Unavailable { reason: String },
    NotSetUp,
    NotGranted,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct RoomHubHealth {
    #[serde(flatten)]
    state: RoomHubState,
    since_ms: i64,
    #[serde(skip)]
    since_monotonic: Instant,
}

impl RoomHubHealth {
    fn down_for(&self, now: Instant) -> Option<Duration> {
        matches!(self.state, RoomHubState::Unavailable { .. })
            .then(|| now.saturating_duration_since(self.since_monotonic))
    }
}

/// Room delivery runs only from core's ROOM durable; there is no fallback. So a
/// consumer that is not bound and consuming means room posts are not delivered.
#[derive(Clone, Debug, Default)]
pub struct RoomConsumerHealth {
    pub consuming: bool,
    /// When the consumer was last seen not consuming. `None` until the bus task
    /// starts (a boot-breaker core never starts it) and while it is consuming.
    pub down_since: Option<i64>,
    /// Why it is not consuming: no credential, bind refused, loop stopped, ...
    pub reason: String,
}

/// How long room delivery may be down before health turns degraded. The
/// fleet's outside health watcher alerts on the same five-minute bound.
pub const ROOM_CONSUMER_GRACE_MS: i64 = 5 * 60 * 1000;

pub type SharedHealth = Arc<Mutex<BusHealth>>;
impl BusHealth {
    pub fn set_room_hub_state(&mut self, state: RoomHubState, now: i64, monotonic_now: Instant) {
        if let Some(hub) = self
            .room_hub
            .as_mut()
            .filter(|hub| std::mem::discriminant(&hub.state) == std::mem::discriminant(&state))
        {
            hub.state = state;
        } else {
            self.room_hub = Some(RoomHubHealth {
                state,
                since_ms: now,
                since_monotonic: monotonic_now,
            });
        }
    }

    pub fn wake_consumer_down(&mut self, now: i64, reason: impl Into<String>) {
        if self.wake_consumer.consuming || self.wake_consumer.down_since.is_none() {
            self.wake_consumer.down_since = Some(now);
        }
        self.wake_consumer.consuming = false;
        self.wake_consumer.reason = reason.into();
    }
    pub fn wake_consumer_up(&mut self) {
        self.wake_consumer = RoomConsumerHealth {
            consuming: true,
            ..Default::default()
        };
    }
    pub fn wake_consumer_finding(&self, now: i64) -> Option<String> {
        let since = self.wake_consumer.down_since?;
        (!self.wake_consumer.consuming && now.saturating_sub(since) > ROOM_CONSUMER_GRACE_MS).then(
            || {
                format!(
                    "bus: wake consumer not consuming ({}); pending fires remain in the store",
                    plain_reason(&self.wake_consumer.reason)
                )
            },
        )
    }
    /// Record that the room consumer is not consuming. The outage keeps the
    /// time it started, so retries with new reasons do not reset the clock.
    pub fn room_consumer_down(&mut self, now: i64, reason: impl Into<String>) {
        if self.room_consumer.consuming || self.room_consumer.down_since.is_none() {
            self.room_consumer.down_since = Some(now);
        }
        self.room_consumer.consuming = false;
        self.room_consumer.reason = reason.into();
    }
    pub fn room_consumer_up(&mut self) {
        self.room_consumer = RoomConsumerHealth {
            consuming: true,
            down_since: None,
            reason: String::new(),
        };
    }
    /// The finding to report when the consumer has been down past the grace period.
    pub fn room_consumer_finding(&self, now: i64) -> Option<String> {
        let since = self.room_consumer.down_since?;
        let down_for = now.saturating_sub(since);
        (!self.room_consumer.consuming && down_for > ROOM_CONSUMER_GRACE_MS).then(|| {
            format!(
                "bus: room consumer not consuming for {}s ({}); room events are not being delivered",
                down_for / 1000,
                plain_reason(&self.room_consumer.reason)
            )
        })
    }
    pub fn detail(&self, now: i64) -> Value {
        let mut detail = json!({"state": if self.connected {"connected"} else if self.ever_connected {"disconnected"} else {"connecting"},
            "oldest_unpublished_age_ms":self.store.oldest_unpublished_at.map(|t|now.saturating_sub(t).max(0)),
            "unpublished":self.store.unpublished,"quarantined":self.store.quarantined,
            "quarantined_total":self.store.quarantined_total,"last_quarantined_at":self.store.last_quarantined_at,
            "quarantine_window_ms":BUS_QUARANTINE_HEALTH_WINDOW_MS,
            "invalid_live_agents":self.store.invalid_live_agents,"consumer_lag":self.consumer_lag,"last_error":self.last_error,
            "broca_run_events":self.broca_run_events.as_ref().map(|events| events.health())});
        if let Some(hub) = &self.room_hub {
            detail["room_hub"] = json!(hub);
        }
        detail
    }
}
/// A machine with no bus module answers the credential lookup with the daemon's
/// raw route error; say what it means instead.
fn plain_reason(reason: &str) -> &str {
    if reason.contains("unknown_module") && reason.contains("ckbus") {
        "no ckbus module is configured on this machine"
    } else {
        reason
    }
}

/// The health probe reads only memory; the bus task refreshes store counters off-thread.
pub fn augment(
    report: &mut subc_client_rs::HealthReport,
    health: &SharedHealth,
    now: i64,
) -> crate::cause_answer::HealthCauses {
    augment_at(report, health, now, Instant::now())
}

fn augment_at(
    report: &mut subc_client_rs::HealthReport,
    health: &SharedHealth,
    now: i64,
    monotonic_now: Instant,
) -> crate::cause_answer::HealthCauses {
    use prefrontal_core::causes::{health as cause, Cause};
    let mut causes = crate::cause_answer::HealthCauses::default();
    let snapshot = health.lock().expect("bus health poisoned").clone();
    let metrics = report.metrics.get_or_insert_with(|| json!({}));
    metrics["bus"] = snapshot.detail(now);
    if let Some(progress) = &snapshot.store.room_hub_reseed {
        metrics["bus"]["room_hub_reseed"] = json!(progress);
        report.detail = Some(match report.detail.take() {
            Some(detail) => format!("{detail}; {progress}"),
            None => progress.clone(),
        });
    }
    let consent = snapshot
        .consent
        .as_ref()
        .map(|health| health.load_full())
        .unwrap_or_default();
    metrics["consent"] = consent.metrics(now);
    let age_finding = snapshot
        .store
        .oldest_unpublished_at
        .filter(|t| now.saturating_sub(*t) > ROOM_CONSUMER_GRACE_MS)
        .map(|_| "bus: unpublished outbox older than five minutes".to_owned());
    let unreachable = [
        ("bus_client", &snapshot.bus_client),
        ("event_feed", &snapshot.event_feed),
    ]
    .into_iter()
    .filter(|(_, connection)| connection.unreachable_at(monotonic_now))
    .map(|(name, _)| format!("bus_unreachable ({name}): attempts to reach the message bus have failed for 60 s or more"));
    let delivery_findings: [(Option<String>, &str, fn() -> Cause); 4] = [
        // Say how long shared-room delivery has been unavailable and that posts may still be pending.
        (
            snapshot
                .room_hub
                .as_ref()
                .and_then(|hub| hub.down_for(monotonic_now))
                .filter(|age| *age > Duration::from_millis(ROOM_CONSUMER_GRACE_MS as u64))
                .map(|age| format!("room_hub: down for {}s", age.as_secs())),
            "Shared rooms can't reach the other computers, so room posts wait until the link is back.",
            cause::shared_rooms_unreachable,
        ),
        // Say that room updates are not reaching agents.
        (
            snapshot.room_consumer_finding(now),
            "Room messages aren't being delivered right now.",
            cause::room_messages_stuck,
        ),
        // Say that wake notifications are not reaching agents.
        (
            snapshot.wake_consumer_finding(now),
            "Agent wake-ups aren't being delivered right now.",
            cause::wakeups_stuck,
        ),
        // Say that outgoing events are waiting too long to be delivered.
        (
            age_finding,
            "Outgoing updates are queued and sending slowly.",
            cause::updates_waiting,
        ),
    ];
    for (finding, summary, explain) in unreachable
        // Say that the module cannot reach the message bus.
        .map(|finding| {
            (
                finding,
                "Can't reach the message bus, so other computers and the apps get no updates.",
                cause::bus_unreachable as fn() -> Cause,
            )
        })
        .chain(
            delivery_findings
                .into_iter()
                .filter_map(|(finding, summary, explain)| {
                    finding.map(|finding| (finding, summary, explain))
                }),
        )
        // Say that consent responses cannot be processed reliably.
        .chain(consent.findings(now).into_iter().map(|finding| {
            (
                finding,
                "Permission requests are being handled slowly.",
                cause::permission_answers_slow as fn() -> Cause,
            )
        }))
    {
        if report.status == subc_client_rs::HealthStatus::Ok {
            report.status = subc_client_rs::HealthStatus::Degraded;
            report.summary = Some(summary.into());
        }
        report.detail = Some(match report.detail.take() {
            Some(d) => format!("{d}; {finding}"),
            None => finding,
        });
        causes.push(explain());
    }
    if snapshot.store.quarantined > 0 || snapshot.store.invalid_live_agents > 0 {
        if report.status == subc_client_rs::HealthStatus::Ok {
            report.status = subc_client_rs::HealthStatus::Degraded;
            // Say that invalid coordination records are preventing some deliveries.
            report.summary = Some("Some coordination records are invalid and were skipped.".into());
        }
        let finding = format!(
            "bus: {} quarantined in the last hour (latest at {} unix ms), {} total; {} invalid live agent ids{}",
            snapshot.store.quarantined,
            snapshot.store.last_quarantined_at.map(|t| t.to_string()).unwrap_or_else(|| "unknown".into()),
            snapshot.store.quarantined_total,
            snapshot.store.invalid_live_agents,
            snapshot
                .last_error
                .as_ref()
                .map(|e| format!(", {e}"))
                .unwrap_or_default()
        );
        report.detail = Some(match report.detail.take() {
            Some(d) => format!("{d}; {finding}"),
            None => finding,
        });
        causes.push(cause::records_skipped());
    }
    causes
}
#[cfg(test)]
mod tests {
    use super::*;
    use subc_client_rs::{HealthReport, HealthStatus};

    #[test]
    fn bus_room_hub_health_reports_each_state_and_its_start_time() {
        use RoomHubState::*;

        let health: SharedHealth = Default::default();
        let start = Instant::now();
        let metrics = || report_at(&health, 1000).metrics.unwrap()["bus"].clone();
        assert!(metrics().get("room_hub").is_none());

        for (now, state, expected) in [
            (100, NotSetUp, json!({"state":"not_set_up", "since_ms":100})),
            (110, NotSetUp, json!({"state":"not_set_up", "since_ms":100})),
            (
                200,
                NotGranted,
                json!({"state":"not_granted", "since_ms":200}),
            ),
            (
                300,
                Unavailable {
                    reason: "hub unavailable".into(),
                },
                json!({"state":"unavailable", "since_ms":300, "reason":"hub unavailable"}),
            ),
            (
                400,
                Unavailable {
                    reason: "bad_consumer_identity".into(),
                },
                json!({"state":"unavailable", "since_ms":300, "reason":"bad_consumer_identity"}),
            ),
            (500, Connected, json!({"state":"connected", "since_ms":500})),
            (600, Connected, json!({"state":"connected", "since_ms":500})),
            (
                700,
                Unavailable {
                    reason: "socket disconnected".into(),
                },
                json!({"state":"unavailable", "since_ms":700, "reason":"socket disconnected"}),
            ),
        ] {
            health.lock().unwrap().set_room_hub_state(
                state,
                now,
                start + Duration::from_millis(now as u64),
            );
            assert_eq!(metrics()["room_hub"], expected);
        }
    }

    #[test]
    fn bus_room_hub_health_uses_the_room_grace_period() {
        let health: SharedHealth = Default::default();
        let start = Instant::now();
        let report_at = |elapsed| {
            let mut report = HealthReport::ok();
            augment_at(&mut report, &health, 0, start + elapsed);
            report
        };
        let grace = Duration::from_millis(ROOM_CONSUMER_GRACE_MS as u64);
        for (elapsed, reason) in [(0, "socket disconnected"), (60, "hub unavailable")] {
            health.lock().unwrap().set_room_hub_state(
                RoomHubState::Unavailable {
                    reason: reason.into(),
                },
                elapsed as i64 * 1000,
                start + Duration::from_secs(elapsed),
            );
        }
        assert_eq!(report_at(grace).status, HealthStatus::Ok);
        let down = report_at(grace + Duration::from_millis(1));
        assert_eq!(down.status, HealthStatus::Degraded);
        assert!(down.detail.unwrap().contains("room_hub"));
        health
            .lock()
            .unwrap()
            .set_room_hub_state(RoomHubState::Connected, 0, start + grace);
        assert_eq!(report_at(grace * 2).status, HealthStatus::Ok);
    }

    #[test]
    fn bus_unconfigured_hub_does_not_hide_local_delivery_outages() {
        let health: SharedHealth = Default::default();
        let start = Instant::now();
        let now = ROOM_CONSUMER_GRACE_MS + 1;
        let report_at = |elapsed| {
            let mut report = HealthReport::ok();
            augment_at(&mut report, &health, now, start + elapsed);
            report
        };
        {
            let mut bus = health.lock().unwrap();
            bus.set_room_hub_state(
                RoomHubState::Unavailable {
                    reason: "socket disconnected".into(),
                },
                0,
                start,
            );
            bus.set_room_hub_state(RoomHubState::NotSetUp, 1, start + Duration::from_millis(1));
        }
        let grace = Duration::from_millis(now as u64);
        let unconfigured = report_at(grace);
        assert_eq!(unconfigured.status, HealthStatus::Ok);
        assert!(unconfigured.detail.is_none());
        let metrics = unconfigured.metrics.unwrap();
        assert_eq!(
            metrics["bus"]["room_hub"],
            json!({"state":"not_set_up", "since_ms":1})
        );
        assert!(metrics["bus"].get("hub").is_none());

        {
            let mut bus = health.lock().unwrap();
            bus.bus_client.failed(start);
            bus.event_feed.failed(start);
        }
        assert_eq!(report_at(Duration::from_secs(59)).status, HealthStatus::Ok);
        let unreachable = report_at(Duration::from_secs(60));
        assert_eq!(unreachable.status, HealthStatus::Degraded);
        let detail = unreachable.detail.unwrap();
        assert!(detail.contains("bus_unreachable (bus_client)"));
        assert!(detail.contains("bus_unreachable (event_feed)"));

        {
            let mut bus = health.lock().unwrap();
            bus.bus_client.clear();
            bus.event_feed.clear();
            bus.room_consumer_down(0, "bind refused");
            bus.wake_consumer_down(0, "bind refused");
            bus.store.oldest_unpublished_at = Some(0);
        }
        let delivery = report_at(grace);
        assert_eq!(delivery.status, HealthStatus::Degraded);
        let detail = delivery.detail.unwrap();
        assert!(detail.contains("room consumer not consuming"));
        assert!(detail.contains("wake consumer not consuming"));
        assert!(detail.contains("unpublished outbox older than five minutes"));
        assert!(!detail.contains("room_hub: down"));
    }

    #[test]
    fn bus_reachability_reports_each_connection_after_sixty_seconds() {
        type Connection = fn(&mut BusHealth) -> &mut BusConnectionHealth;
        let connections: [(&str, Connection); 2] = [
            ("bus_client", |health| &mut health.bus_client),
            ("event_feed", |health| &mut health.event_feed),
        ];
        for (name, connection) in connections {
            let health: SharedHealth = Default::default();
            let start = Instant::now();
            let report = |seconds| {
                let mut report = HealthReport::ok();
                augment_at(
                    &mut report,
                    &health,
                    0,
                    start + Duration::from_secs(seconds),
                );
                report
            };
            connection(&mut health.lock().unwrap()).failed(start);
            connection(&mut health.lock().unwrap()).failed(start + Duration::from_secs(30));
            assert_eq!(report(59).status, HealthStatus::Ok, "{name}");
            let degraded = report(60);
            assert_eq!(degraded.status, HealthStatus::Degraded, "{name}");
            assert_eq!(
                degraded.detail.unwrap(),
                format!("bus_unreachable ({name}): attempts to reach the message bus have failed for 60 s or more")
            );

            // A successful connect resets the streak; the next loss starts a new one.
            connection(&mut health.lock().unwrap()).clear();
            assert_eq!(report(60).status, HealthStatus::Ok, "{name}");
            connection(&mut health.lock().unwrap()).failed(start + Duration::from_secs(61));
            assert_eq!(report(120).status, HealthStatus::Ok, "{name}");

            // A deliberate close also ends a streak, even if the socket stays idle.
            connection(&mut health.lock().unwrap()).clear();
            assert_eq!(report(600).status, HealthStatus::Ok, "{name}");
        }
    }

    #[test]
    fn bus_generation_failure_uses_the_reachability_grace_period() {
        let mut snapshot = BusHealth {
            last_error: Some("ckbus_generation_not_live".into()),
            ..Default::default()
        };
        let start = Instant::now();
        snapshot.bus_client.failed(start);
        let health = Arc::new(Mutex::new(snapshot));
        let mut report = HealthReport::ok();
        augment_at(&mut report, &health, 0, start + Duration::from_secs(59));
        assert_eq!(report.status, HealthStatus::Ok);
        assert!(report.detail.is_none());
    }

    #[test]
    fn bus_health_recovers_when_quarantines_age_out_but_retains_total() {
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "bus-health-aging",
                root.path().join("core.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let health: SharedHealth = Arc::new(Mutex::new(BusHealth::default()));
        let now = 10_000_000;
        store
            .bus_quarantine_wake(
                "old-wake",
                None,
                "digest_mismatch",
                None,
                None,
                now - BUS_QUARANTINE_HEALTH_WINDOW_MS,
            )
            .unwrap();
        store
            .bus_quarantine_wake("recent-wake", None, "digest_mismatch", None, None, now)
            .unwrap();
        health.lock().unwrap().store = store.bus_health_at(now).unwrap();
        let recent = report_at(&health, now);
        assert_eq!(recent.status, subc_client_rs::HealthStatus::Degraded);
        let detail = recent.detail.unwrap();
        assert!(
            detail.contains("1 quarantined in the last hour"),
            "{detail}"
        );
        assert!(detail.contains("latest at 10000000 unix ms"), "{detail}");
        assert!(detail.contains("2 total"), "{detail}");
        assert_eq!(recent.metrics.unwrap()["bus"]["quarantined_total"], 2);

        let aged_at = now + BUS_QUARANTINE_HEALTH_WINDOW_MS;
        health.lock().unwrap().store = store.bus_health_at(aged_at).unwrap();
        let aged = report_at(&health, aged_at);
        assert_eq!(aged.status, subc_client_rs::HealthStatus::Ok);
        assert!(aged.detail.is_none());
        let bus = &aged.metrics.unwrap()["bus"];
        assert_eq!(bus["quarantined"], 0);
        assert_eq!(bus["quarantined_total"], 2);
        assert_eq!(bus["last_quarantined_at"], now);
        assert_eq!(bus["quarantine_window_ms"], BUS_QUARANTINE_HEALTH_WINDOW_MS);
    }
    #[test]
    fn bus_wake_outage_degrades_after_five_minutes_without_resetting_on_retry() {
        let health: SharedHealth = Arc::new(Mutex::new(Default::default()));
        health
            .lock()
            .unwrap()
            .wake_consumer_down(1000, "bind refused");
        health
            .lock()
            .unwrap()
            .wake_consumer_down(2000, "ckbus unavailable");
        assert_eq!(
            report_at(&health, 301000).status,
            subc_client_rs::HealthStatus::Ok
        );
        assert_eq!(
            report_at(&health, 301001).status,
            subc_client_rs::HealthStatus::Degraded
        );
        health.lock().unwrap().wake_consumer_up();
        assert_eq!(
            report_at(&health, 301002).status,
            subc_client_rs::HealthStatus::Ok
        );
        health.lock().unwrap().store.oldest_unpublished_at = Some(1000);
        assert_eq!(
            report_at(&health, 301003).status,
            subc_client_rs::HealthStatus::Degraded
        );
    }
    #[test]
    fn bus_health_findings_preserve_failing_health() {
        let health = Arc::new(Mutex::new(BusHealth {
            store: BusStoreHealth {
                quarantined: 1,
                ..Default::default()
            },
            ..Default::default()
        }));
        let mut report = subc_client_rs::HealthReport {
            status: subc_client_rs::HealthStatus::Failing,
            detail: Some("boot breaker".into()),
            metrics: Some(json!({"existing":1})),
            summary: Some("Module cannot start".into()),
        };
        let causes = augment(&mut report, &health, 10).for_answer().unwrap();
        assert_eq!(causes.first().code, "records_skipped");
        assert_eq!(report.status, subc_client_rs::HealthStatus::Failing);
        assert!(report.detail.unwrap().starts_with("boot breaker; bus:"));
        assert_eq!(report.metrics.unwrap()["existing"], 1);
        assert_eq!(report.summary.as_deref(), Some("Module cannot start"));
    }
    fn report_at(health: &SharedHealth, now: i64) -> subc_client_rs::HealthReport {
        let mut report = HealthReport::ok();
        augment(&mut report, health, now);
        report
    }
    #[test]
    fn bus_health_degrades_when_the_room_consumer_is_down_past_five_minutes() {
        let health: SharedHealth = Arc::new(Mutex::new(BusHealth::default()));
        // A core whose bus task never started (boot breaker) reports nothing.
        assert_eq!(
            report_at(&health, 10_000_000).status,
            subc_client_rs::HealthStatus::Ok
        );

        let boot = 1_000_000;
        health
            .lock()
            .unwrap()
            .room_consumer_down(boot, "no credential: ckbus unreachable");
        // A later retry with a new reason keeps the outage's start time.
        health
            .lock()
            .unwrap()
            .room_consumer_down(boot + 60_000, "bind refused: denied m_prefrontal");
        let within = report_at(&health, boot + ROOM_CONSUMER_GRACE_MS);
        assert_eq!(within.status, subc_client_rs::HealthStatus::Ok);
        let past = report_at(&health, boot + ROOM_CONSUMER_GRACE_MS + 1);
        assert_eq!(past.status, subc_client_rs::HealthStatus::Degraded);
        assert!(past.summary.as_ref().is_some_and(|s| !s.is_empty()));
        let detail = past.detail.unwrap();
        assert!(
            detail.contains("room consumer not consuming for 300s"),
            "{detail}"
        );
        assert!(detail.contains("bind refused"), "{detail}");

        // A machine with no bus module gets a plain reason, not the route error.
        health.lock().unwrap().room_consumer_down(
            boot + 120_000,
            "no credential: ckbus.credential: route.open failed for target management_surface:ckbus: unknown_module (module_id 'ckbus' is not registered)",
        );
        let missing = report_at(&health, boot + ROOM_CONSUMER_GRACE_MS + 1)
            .detail
            .unwrap();
        assert!(
            missing.contains("(no ckbus module is configured on this machine)"),
            "{missing}"
        );

        // Bound again: back to OK at once.
        health.lock().unwrap().room_consumer_up();
        let bound = report_at(&health, boot + 2 * ROOM_CONSUMER_GRACE_MS);
        assert_eq!(bound.status, subc_client_rs::HealthStatus::Ok);
        assert!(bound.detail.is_none());

        // The loop stops later: the clock starts at the stop, not at boot.
        let stop = boot + 3 * ROOM_CONSUMER_GRACE_MS;
        health
            .lock()
            .unwrap()
            .room_consumer_down(stop, "loop stopped: pull failed");
        assert_eq!(
            report_at(&health, stop + ROOM_CONSUMER_GRACE_MS).status,
            subc_client_rs::HealthStatus::Ok
        );
        let stopped = report_at(&health, stop + ROOM_CONSUMER_GRACE_MS + 1);
        assert_eq!(stopped.status, subc_client_rs::HealthStatus::Degraded);
        assert!(stopped.detail.unwrap().contains("loop stopped"));
    }
    #[test]
    fn bus_health_connecting_and_outbox_age_are_additive() {
        let health = Arc::new(Mutex::new(BusHealth {
            store: BusStoreHealth {
                oldest_unpublished_at: Some(100),
                unpublished: 1,
                ..Default::default()
            },
            ..Default::default()
        }));
        let mut report = subc_client_rs::HealthReport {
            metrics: Some(json!({"existing":1})),
            ..HealthReport::ok()
        };
        augment(&mut report, &health, 400100);
        let m = report.metrics.unwrap();
        assert_eq!(m["existing"], 1);
        assert_eq!(m["bus"]["state"], "connecting");
        assert_eq!(m["bus"]["oldest_unpublished_age_ms"], 400000);
    }
}

#[cfg(test)]
mod wire_tests {
    #[test]
    fn bus_health_wire_decoder_ignores_unknown_keys() {
        let body = serde_json::json!({"op":"health.check","status":"ok","summary":"Module health is normal.","future":true,"metrics":{"existing":1,"bus":{"state":"connecting"},"future_gauge":1}});
        let response: subc_protocol::session::ModuleControlResponse =
            serde_json::from_value(body).unwrap();
        let subc_protocol::session::ModuleControlResponse::HealthCheck {
            metrics, summary, ..
        } = response
        else {
            panic!("wrong health response")
        };
        assert_eq!(metrics.unwrap()["bus"]["state"], "connecting");
        assert_eq!(summary.as_deref(), Some("Module health is normal."));
    }
}
