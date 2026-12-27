use super::*;
use prefrontal_test_support::ScratchDir;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use tokio::time::{self, Instant};

#[derive(Default)]
struct Route {
    reading: AtomicBool,
    binds: AtomicUsize,
    probes: AtomicUsize,
    requests: AtomicUsize,
    available: AtomicBool,
}

impl RewindRoute for Route {
    async fn declared(&self) -> Result<bool, String> {
        self.probes.fetch_add(1, SeqCst);
        Ok(true)
    }

    async fn rewind(&self, stream: ReaderStream, seq: u64) -> Result<RewindReply, RewindError> {
        assert_eq!((stream, seq), (ReaderStream::Event, 7));
        assert!(
            !self.reading.load(SeqCst),
            "a rewind must never run with a reader bound"
        );
        self.requests.fetch_add(1, SeqCst);
        if !self.available.load(SeqCst) {
            return std::future::pending().await;
        }
        Ok(RewindReply {
            outcome: "rewound".into(),
            previous_ack_floor: Some(10),
            from_seq: Some(8),
            lost: false,
        })
    }
}

impl Route {
    async fn read(&self) {
        struct Close<'a>(&'a AtomicBool);
        impl Drop for Close<'_> {
            fn drop(&mut self) {
                self.0.store(false, SeqCst);
            }
        }
        assert!(!self.reading.swap(true, SeqCst));
        self.binds.fetch_add(1, SeqCst);
        let _close = Close(&self.reading);
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn cutoff_opens_the_reader_then_a_late_rewind_closes_and_rebinds_it() {
    let dir = ScratchDir::new("reader-rewind-cutoff");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "rewind-cutoff",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
    store
        .note_bus_reader_positions(&[(ReaderStream::Event, 7)])
        .unwrap();
    let route = Route::default();
    {
        let ordinary = supervise(
            &store,
            &route,
            ReaderStream::Event,
            Instant::now() + START_LIMIT,
            || route.read(),
            || (),
        );
        tokio::pin!(ordinary);
        assert!(futures_util::poll!(&mut ordinary).is_pending());
        assert_eq!(
            route.binds.load(SeqCst),
            1,
            "an observed position alone must not hold the reader"
        );
        assert_eq!(route.probes.load(SeqCst), 0);
    }

    store.stage_bus_reader_rewinds().unwrap();
    let restored = supervise(
        &store,
        &route,
        ReaderStream::Event,
        Instant::now() + START_LIMIT,
        || route.read(),
        || (),
    );
    tokio::pin!(restored);
    macro_rules! run_for {
        ($duration:expr) => {
            tokio::select! {
                _ = time::sleep($duration) => {},
                _ = &mut restored => panic!("the reader supervisor exited"),
            }
        };
    }
    run_for!(START_LIMIT - Duration::from_secs(1));
    assert_eq!(
        route.binds.load(SeqCst),
        1,
        "the restored reader must not bind early"
    );
    assert!(route.requests.load(SeqCst) != 0);
    run_for!(Duration::from_secs(2));
    assert_eq!(
        route.binds.load(SeqCst),
        2,
        "the reader binds at the cutoff without an answer"
    );
    assert_eq!(
        store.pending_bus_reader_rewinds().unwrap(),
        [(ReaderStream::Event, 7)]
    );
    run_for!(Duration::from_secs(20));
    assert_eq!(
        route.binds.load(SeqCst),
        3,
        "a timed-out late attempt must rebind too"
    );
    assert_eq!(
        store.pending_bus_reader_rewinds().unwrap(),
        [(ReaderStream::Event, 7)]
    );
    route.available.store(true, SeqCst);
    run_for!(Duration::from_secs(20));
    assert_eq!(
        route.binds.load(SeqCst),
        4,
        "after a successful late rewind the reader binds again"
    );
    assert!(route.reading.load(SeqCst));
    assert!(store.pending_bus_reader_rewinds().unwrap().is_empty());
}
