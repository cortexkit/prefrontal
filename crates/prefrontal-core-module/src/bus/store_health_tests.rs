use super::*;
use prefrontal_core_store::bus_outbox::BUS_QUARANTINE_HEALTH_WINDOW_MS;

const WALL_START: i64 = 10_000_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
    jobs: usize,
    reads: usize,
    sweeps: usize,
}

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    _root: tempfile::TempDir,
    maintenance: Arc<Mutex<Maintenance>>,
    health: health::SharedHealth,
    refresh: StoreHealthRefresh,
    counts: Arc<Mutex<Counts>>,
}

impl Fixture {
    fn new(connected: bool) -> Self {
        let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "idle-bus-health",
                root.path().join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        let health: health::SharedHealth = Default::default();
        {
            let mut snapshot = health.lock().unwrap();
            snapshot.connected = connected;
            snapshot.ever_connected = true;
        }
        Self {
            refresh: StoreHealthRefresh::new(&store),
            store,
            _root: root,
            maintenance: Default::default(),
            health,
            counts: Default::default(),
        }
    }

    async fn tick(&mut self, wall_ms: i64, fail_expiry: bool) {
        self.refresh
            .tick(
                &self.maintenance,
                &self.health,
                Instant::now(),
                wall_ms,
                |actions| {
                    self.counts.lock().unwrap().jobs += 1;
                    let counts = Arc::clone(&self.counts);
                    let store = Arc::clone(&self.store);
                    let maintenance = Arc::clone(&self.maintenance);
                    tokio::task::spawn_blocking(move || {
                        assert!(
                            maintenance.try_lock().is_ok(),
                            "dispatch must release maintenance"
                        );
                        actions.run(
                            || {
                                counts.lock().unwrap().reads += 1;
                                store.bus_health_at(wall_ms)
                            },
                            || {
                                counts.lock().unwrap().sweeps += 1;
                                if fail_expiry {
                                    return Err("store unavailable".into());
                                }
                                expire(&store, wall_ms)
                            },
                        )
                    })
                },
            )
            .await;
    }

    fn counts(&self) -> Counts {
        *self.counts.lock().unwrap()
    }
}

#[test]
fn peer_repair_runs_without_the_bus_and_no_more_than_once_per_minute() {
    let fixture = Fixture::new(false);
    let root = fixture._root.path();
    let c = rusqlite::Connection::open(root.join("store.db")).unwrap();
    let agent = "agent_00000001";
    fixture
        .store
        .register_inbox_test_head(agent, "opencode", "session")
        .unwrap();
    prefrontal_core_store::bus_peer::register_functions(&c).unwrap();
    let queue = |id| {
        c.execute(
            "INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,
                urgency,state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms)
             VALUES (?1,?2,?3,x'7b7d','normal','accepted_queued','queued',1,?4,?4+120000)",
            rusqlite::params![agent, id, "a".repeat(64), WALL_START],
        ).unwrap();
    };
    let now = Instant::now();
    let mut repairs = PeerRepairs::default();
    repairs.run(&fixture.store, now, WALL_START).unwrap();
    queue("repair-me");
    let pending = || {
        fixture
            .store
            .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
                agent.into(),
            ))
            .unwrap()
            .len()
    };
    repairs
        .run(
            &fixture.store,
            now + Duration::from_secs(30),
            WALL_START + 30_000,
        )
        .unwrap();
    assert_eq!(pending(), 0);
    repairs
        .run(
            &fixture.store,
            now + Duration::from_secs(60),
            WALL_START + 60_000,
        )
        .unwrap();
    assert_eq!(pending(), 1);
}

#[tokio::test(start_paused = true)]
async fn quiet_ticks_dispatch_only_due_actions_connected_or_disconnected() {
    for connected in [true, false] {
        for (offset, jobs) in [(0, 2), (7, 4)] {
            let mut fixture = Fixture::new(connected);
            if offset > 0 {
                fixture.maintenance.lock().unwrap().expiry.next =
                    Some(Instant::now() + Duration::from_secs(offset));
            }
            for second in 0..60 {
                fixture.tick(WALL_START + second * 1_000, false).await;
                tokio::time::advance(REFRESH_TICK).await;
            }
            assert_eq!(
                fixture.counts(),
                Counts {
                    jobs,
                    reads: 2,
                    sweeps: 2
                },
                "connected={connected}, offset={offset}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn watched_commit_and_quarantine_deadline_dispatch_on_the_next_tick() {
    let mut fixture = Fixture::new(false);
    fixture.tick(WALL_START, false).await;
    assert_eq!(
        fixture.counts(),
        Counts {
            jobs: 1,
            reads: 1,
            sweeps: 1
        }
    );
    fixture
        .store
        .bus_quarantine_peer(
            "pending-peer",
            "agent",
            None,
            "digest_mismatch",
            "",
            "",
            WALL_START,
        )
        .unwrap();
    tokio::time::advance(REFRESH_TICK).await;
    fixture.tick(WALL_START + 1_000, false).await;
    assert_eq!(
        fixture.counts(),
        Counts {
            jobs: 2,
            reads: 2,
            sweeps: 1
        }
    );
    assert_eq!(fixture.health.lock().unwrap().store.quarantined, 1);

    // Jump wall time while keeping monotonic time below the periodic deadline.
    let expiry = WALL_START + BUS_QUARANTINE_HEALTH_WINDOW_MS;
    tokio::time::advance(REFRESH_TICK).await;
    fixture.tick(expiry - 1, false).await;
    assert_eq!(
        fixture.counts(),
        Counts {
            jobs: 2,
            reads: 2,
            sweeps: 1
        }
    );
    tokio::time::advance(REFRESH_TICK).await;
    fixture.tick(expiry, false).await;
    assert_eq!(
        fixture.counts(),
        Counts {
            jobs: 3,
            reads: 3,
            sweeps: 1
        }
    );
    assert_eq!(fixture.health.lock().unwrap().store.quarantined, 0);
}

#[tokio::test(start_paused = true)]
async fn failed_expiry_sweep_dispatches_again_one_second_later() {
    let mut fixture = Fixture::new(false);
    fixture.tick(WALL_START, true).await;
    assert_eq!(
        fixture.counts(),
        Counts {
            jobs: 1,
            reads: 1,
            sweeps: 1
        }
    );
    assert_eq!(
        fixture.health.lock().unwrap().last_error.as_deref(),
        Some("store unavailable")
    );

    tokio::time::advance(REFRESH_TICK).await;
    fixture.tick(WALL_START + 1_000, false).await;
    assert_eq!(
        fixture.counts(),
        Counts {
            jobs: 2,
            reads: 1,
            sweeps: 2
        }
    );
    tokio::time::advance(REFRESH_TICK).await;
    fixture.tick(WALL_START + 2_000, false).await;
    assert_eq!(
        fixture.counts(),
        Counts {
            jobs: 2,
            reads: 1,
            sweeps: 2
        }
    );
}
