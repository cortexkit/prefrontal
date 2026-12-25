use super::*;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::test_support::runner::event;
use serde_json::json;
use std::sync::atomic::AtomicUsize;

#[tokio::test]
async fn broca_send_ids_shared_worker_run_view() {
    use crate::broca_send_ids_samples as samples;
    use crate::test_support::runner::send_ids_consumer;
    let root = std::path::Path::new("/work/repo");
    for name in samples::READS {
        let mut decoded = Vec::new();
        for version in ["before", "after"] {
            let raw = samples::body(version, name);
            let views = RunViews::default();
            let run = "unkeyed-direct-run";
            views.control(
                "s",
                &event(1, run, "run_started", raw["incarnation"].as_str().unwrap()),
            );
            let worker = views.lease("s", run).unwrap();
            let watchdog = views.lease("s", run).unwrap();
            let consumer = send_ids_consumer(version, name);
            let ((transcript, gap), reused) = worker
                .transcript(|| consumer.read_with_diagnostics(root, "sample"))
                .await
                .unwrap();
            assert!(!reused);
            assert!(gap.is_none());
            let ((shared, _), reused) = watchdog
                .transcript(|| async {
                    panic!("cached transcript must not reread transport");
                    #[allow(unreachable_code)]
                    Ok::<_, crate::llm_runner_consumer::LlmRunnerConsumerError>((vec![], None))
                })
                .await
                .unwrap();
            assert!(reused);
            assert!(Arc::ptr_eq(&transcript, &shared));
            assert_eq!(transcript.len(), 15);
            let (page, reused) = worker
                .page(100, || consumer.read_page(root, "sample", None, 100))
                .await
                .unwrap();
            assert!(!reused);
            let page_loads = AtomicUsize::new(0);
            let (shared_page, reused) = watchdog
                .page(100, || {
                    page_loads.fetch_add(1, Ordering::Relaxed);
                    consumer.read_page(root, "sample", None, 100)
                })
                .await
                .unwrap();
            // Raw history carries no run identity; a send id cannot supply it.
            let has_lineage = name.contains("session.read");
            assert_eq!(reused, has_lineage, "{version}/{name}");
            assert_eq!(
                page_loads.load(Ordering::Relaxed),
                usize::from(!has_lineage)
            );
            assert_eq!(page, shared_page);
            decoded.push((
                (*transcript).clone(),
                samples::stable_identity(name, serde_json::to_value(page).unwrap()),
            ));
        }
        assert_eq!(decoded[0], decoded[1], "{name}");
    }
}

fn active(run: &str) -> LlmRunnerStatusSnapshot {
    LlmRunnerStatusSnapshot {
        run_id: Some(run.into()),
        state: Some(LlmRunnerLineageRunState::Active),
        ..Default::default()
    }
}

fn messages(text: String) -> Vec<CanonicalMessage> {
    serde_json::from_value(
        json!([{"role":"assistant", "parts":[{"kind":"text","text":text}],
        "createdAt":1,"isCompaction":false}]),
    )
    .unwrap()
}

#[tokio::test]
async fn shared_run_view_event_served_samples_keep_the_configured_probe_bound() {
    let views = RunViews::default();
    // Bus events can serve a worker even without a transcript subscription.
    let lease = views.lease("s", "r").unwrap();
    let calls = AtomicUsize::new(0);
    let load = || async {
        let call = calls.fetch_add(1, Ordering::Relaxed);
        Some(Arc::new(messages(format!("sample {call}"))))
    };
    let first = lease
        .sampled_transcript("task", 1, 0, 300_000, load)
        .await
        .unwrap();
    let reused = lease
        .sampled_transcript("task", 1, 299_999, 300_000, load)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&first, &reused));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let expired = lease
        .sampled_transcript("task", 1, 300_000, 300_000, load)
        .await
        .unwrap();
    assert!(
        !Arc::ptr_eq(&first, &expired),
        "the exact interval boundary probes again"
    );
    lease
        .sampled_transcript("task", 1, 360_000, 60_000, load)
        .await
        .unwrap();
    lease
        .sampled_transcript("task", 2, 360_001, 300_000, load)
        .await
        .unwrap();
    lease
        .sampled_transcript("other task", 2, 360_002, 300_000, load)
        .await
        .unwrap();
    lease
        .sampled_transcript("other task", 2, 360_001, 300_000, load)
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::Relaxed),
        6,
        "shorter intervals, lifecycle changes, replacement tasks and backward clocks cannot reuse"
    );
    let other_run = views.lease("s", "new run").unwrap();
    other_run
        .sampled_transcript("task", 2, 360_003, 300_000, load)
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 7);
}

#[tokio::test]
async fn shared_run_view_liveness_samples_never_serve_decisions_or_survive_invalidations() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let lease = views.lease("s", "r").unwrap();
    let calls = AtomicUsize::new(0);
    let load = || async {
        calls.fetch_add(1, Ordering::Relaxed);
        Some(Arc::new(messages("sample".into())))
    };
    lease
        .sampled_transcript("task", 1, 0, 300_000, load)
        .await
        .unwrap();
    let (_, reused) = lease
        .transcript(|| async { Ok::<_, ()>((messages("new content".into()), None)) })
        .await
        .unwrap();
    assert!(
        !reused,
        "ordinary transcript readers cannot borrow an older liveness sample"
    );
    fresh(lease.sampled_transcript("task", 1, 1, 300_000, load))
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::Relaxed),
        2,
        "fresh confirmation bypasses samples"
    );
    views.invalidate("s");
    lease
        .sampled_transcript("task", 1, 2, 300_000, load)
        .await
        .unwrap();
    views.control("s", &event(2, "r", "assistant_message", "inc"));
    lease
        .sampled_transcript("task", 1, 3, 300_000, load)
        .await
        .unwrap();
    views.disconnect(Some("s"));
    lease
        .sampled_transcript("task", 1, 4, 300_000, load)
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::Relaxed),
        5,
        "lifecycle, content and disconnect invalidate samples"
    );
    views.retire(Some("s"));
    lease
        .sampled_transcript("task", 1, 5, 300_000, load)
        .await
        .unwrap();
    lease
        .sampled_transcript("task", 1, 6, 300_000, load)
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::Relaxed),
        7,
        "retired runs cannot retain samples"
    );
    assert_eq!(views.bytes.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn shared_run_view_different_consumers_share_one_read_at_one_stamp() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let calls = AtomicUsize::new(0);
    let first = views.lease("s", "r").unwrap();
    let second = views.lease("s", "r").unwrap();
    let load = || async {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok::<_, ()>(active("r"))
    };
    let (_, reused) = crate::bus::broca_run_events::read_as("worker_event", first.status(load))
        .await
        .unwrap();
    assert!(!reused);
    let (_, reused) = crate::bus::broca_run_events::read_as("watchdog", second.status(load))
        .await
        .unwrap();
    assert!(reused);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let body = first
        .transcript(|| async { Ok::<_, ()>((messages("body".into()), None)) })
        .await
        .unwrap()
        .0
         .0;
    let shared = second
        .transcript(|| async {
            panic!("a second transcript transport read");
            #[allow(unreachable_code)]
            Ok::<_, ()>((vec![], None))
        })
        .await
        .unwrap()
        .0
         .0;
    assert!(
        Arc::ptr_eq(&body, &shared),
        "readers retain one immutable body"
    );
}

#[tokio::test]
async fn shared_run_view_concurrent_dirty_readers_single_flight() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let a = views.lease("s", "r").unwrap();
    let b = views.lease("s", "r").unwrap();
    let calls = AtomicUsize::new(0);
    let load = || async {
        calls.fetch_add(1, Ordering::Relaxed);
        tokio::task::yield_now().await;
        Ok::<_, ()>(active("r"))
    };
    let (one, two) = tokio::join!(a.status(load), b.status(load));
    assert!(!one.unwrap().1);
    assert!(two.unwrap().1);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn shared_run_view_event_during_read_never_promotes_old_evidence() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let lease = views.lease("s", "r").unwrap();
    let calls = AtomicUsize::new(0);
    let entered = tokio::sync::Notify::new();
    let release = tokio::sync::Notify::new();
    let read = lease.status(|| async {
        if calls.fetch_add(1, Ordering::Relaxed) == 0 {
            entered.notify_one();
            release.notified().await;
        }
        Ok::<_, ()>(active("r"))
    });
    let update = async {
        entered.notified().await;
        views.control("s", &event(2, "r", "assistant_message", "inc"));
        release.notify_one();
    };
    let (result, ()) = tokio::join!(read, update);
    result.unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(
        !lease
            .status(|| async {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok::<_, ()>(active("r"))
            })
            .await
            .unwrap()
            .1,
        "the next consumer must fill the newer stamp"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert!(
        lease
            .status(|| async {
                panic!("new stamp was not filled");
                #[allow(unreachable_code)]
                Ok::<_, ()>(active("r"))
            })
            .await
            .unwrap()
            .1
    );
}

#[tokio::test]
async fn shared_run_view_proof_reads_are_independent_and_refresh_other_consumers() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let lease = views.lease("s", "r").unwrap();
    let calls = AtomicUsize::new(0);
    let load = || async {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok::<_, ()>(active("r"))
    };
    lease.status(load).await.unwrap();
    let (one, two) = tokio::join!(fresh(lease.status(load)), fresh(lease.status(load)));
    assert!(!one.unwrap().1 && !two.unwrap().1);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert!(lease.status(load).await.unwrap().1);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn shared_run_view_late_proof_reply_cannot_replace_a_newer_read() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let lease = views.lease("s", "r").unwrap();
    let entered = tokio::sync::Notify::new();
    let release = tokio::sync::Notify::new();
    let older = fresh(lease.status(|| async {
        entered.notify_one();
        release.notified().await;
        let mut status = active("r");
        status.reason = Some("older".into());
        Ok::<_, ()>(status)
    }));
    let newer = async {
        entered.notified().await;
        fresh(lease.status(|| async {
            let mut status = active("r");
            status.reason = Some("newer".into());
            Ok::<_, ()>(status)
        }))
        .await
        .unwrap();
        release.notify_one();
    };
    let (result, ()) = tokio::join!(older, newer);
    assert_eq!(result.unwrap().0.reason.as_deref(), Some("older"));
    let (status, reused) = lease
        .status(|| async {
            panic!("the newer read should remain shared");
            #[allow(unreachable_code)]
            Ok::<_, ()>(active("r"))
        })
        .await
        .unwrap();
    assert!(reused);
    assert_eq!(status.reason.as_deref(), Some("newer"));
}

#[tokio::test]
async fn shared_run_view_partial_status_replay_and_transport_discontinuities() {
    let views = RunViews::default();
    let start = event(1, "r", "run_started", "inc");
    views.control("s", &start);
    let lease = views.lease("s", "r").unwrap();
    let calls = AtomicUsize::new(0);
    let load = || async {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok::<_, ()>(active("r"))
    };
    lease.status(load).await.unwrap();
    let count = lease.cell.state.lock().unwrap().stamp;
    views.control("s", &start);
    assert_eq!(lease.cell.state.lock().unwrap().stamp, count);
    assert!(lease.status(load).await.unwrap().1);
    views.control("s", &event(2, "r", "status", "inc"));
    assert!(
        !lease.status(load).await.unwrap().1,
        "partial status cannot preserve a prior held-call list"
    );
    views.control("s", &event(1, "r", "run_started", "new-inc"));
    assert!(
        !lease.status(load).await.unwrap().1,
        "a new incarnation cannot borrow old facts"
    );
    views.disconnect(Some("s"));
    lease.status(load).await.unwrap();
    assert!(
        !lease.status(load).await.unwrap().1,
        "detached streams never establish freshness"
    );
    views.control("s", &event(2, "r", "status", "new-inc"));
    lease.status(load).await.unwrap();
    views.invalidate("s");
    assert!(!lease.status(load).await.unwrap().1);
    assert_eq!(calls.load(Ordering::Relaxed), 7);
}

#[tokio::test]
async fn shared_run_view_errors_gaps_and_other_run_replies_are_not_reused() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let lease = views.lease("s", "r").unwrap();
    lease
        .status(|| async { Ok::<_, ()>(active("r")) })
        .await
        .unwrap();
    assert!(
        fresh(lease.status(|| async { Err::<LlmRunnerStatusSnapshot, _>(()) }))
            .await
            .is_err()
    );
    assert!(
        !lease
            .status(|| async { Ok::<_, ()>(active("other")) })
            .await
            .unwrap()
            .1
    );
    assert!(
        !lease
            .status(|| async { Ok::<_, ()>(active("r")) })
            .await
            .unwrap()
            .1
    );
    for _ in 0..2 {
        assert!(
            !lease
                .transcript(|| async { Ok::<_, ()>((vec![], Some("gap".into()))) })
                .await
                .unwrap()
                .1
        );
    }
    let other = views.lease("other-session", "r").unwrap();
    assert!(
        !other
            .status(|| async { Ok::<_, ()>(active("r")) })
            .await
            .unwrap()
            .1
    );
}

#[tokio::test]
async fn shared_run_view_terminal_last_lease_entry_cap_and_byte_cap() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let lease = views.lease("s", "r").unwrap();
    lease
        .transcript(|| async { Ok::<_, ()>((messages("body".into()), None)) })
        .await
        .unwrap();
    assert!(views.bytes.load(Ordering::Relaxed) > 0);
    views.control("s", &event(2, "r", "run_finished", "inc"));
    assert_eq!(
        views.registry.lock().unwrap().entries.len(),
        1,
        "in-flight consumer owns the retiring view"
    );
    drop(lease);
    assert!(views.registry.lock().unwrap().entries.is_empty());
    assert_eq!(views.bytes.load(Ordering::Relaxed), 0);
    let leases: Vec<_> = (0..MAX_VIEWS)
        .map(|i| views.lease("cap", &i.to_string()).unwrap())
        .collect();
    assert!(
        views.lease("cap", "overflow").is_none(),
        "never duplicate leased entries to make room"
    );
    drop(leases);
    assert!(views.lease("cap", "overflow").is_some());
    views.retire(Some("cap"));
    assert!(views.registry.lock().unwrap().entries.is_empty());
    for i in 0..32 {
        let run = format!("bytes-{i}");
        views.control(&run, &event(i + 1, &run, "status", "inc"));
        let lease = views.lease(&run, &run).unwrap();
        lease
            .transcript(|| async { Ok::<_, ()>((messages("x".repeat(300_000)), None)) })
            .await
            .unwrap();
    }
    assert!(views.bytes.load(Ordering::Relaxed) <= MAX_BYTES);
    assert!(views.bytes.load(Ordering::Relaxed) > MAX_BYTES - MAX_OBSERVATION_BYTES);
    let oversized = RunViews::default();
    oversized.control("big", &event(1, "oversized", "status", "inc"));
    let big = oversized.lease("big", "oversized").unwrap();
    for _ in 0..2 {
        assert!(
            !big.transcript(|| async {
                Ok::<_, ()>((messages("x".repeat(MAX_OBSERVATION_BYTES + 1)), None))
            })
            .await
            .unwrap()
            .1
        );
    }
}

#[tokio::test]
async fn shared_run_view_gives_an_outline_to_nobody_else() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let lease = views.lease("s", "r").unwrap();
    let outline = || async { Ok::<_, ()>((messages("outline".into()), None, false)) };
    assert!(!lease.transcript_or_outline(outline).await.unwrap().1);
    let ((read, _), reused) = lease
        .transcript(|| async { Ok::<_, ()>((messages("full".into()), None)) })
        .await
        .unwrap();
    assert!(!reused);
    assert_eq!(*read, messages("full".into()));
    let ((shared, _), reused) = lease.transcript_or_outline(outline).await.unwrap();
    assert!(reused && Arc::ptr_eq(&read, &shared));
}

#[tokio::test]
async fn shared_run_view_backstop_and_request_parameters_do_not_reuse_stale_pages() {
    let views = RunViews::default();
    views.control("s", &event(1, "r", "run_started", "inc"));
    let lease = views.lease("s", "r").unwrap();
    let calls = AtomicUsize::new(0);
    let load = || async {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok::<_, ()>(active("r"))
    };
    lease.status(load).await.unwrap();
    lease
        .cell
        .status
        .cached
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .at = Instant::now() - PROBE_AFTER;
    assert!(!lease.status(load).await.unwrap().1);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    let page = || async {
        Ok::<_, ()>(LlmRunnerReadPage {
            messages: vec![],
            next_from_ordinal: None,
            head: None,
            incarnation: Some("inc".into()),
            lineage_state: crate::llm_runner_consumer::LlmRunnerLineageState {
                last_run_id: Some("r".into()),
                ..Default::default()
            },
            history_version: Some(1),
        })
    };
    assert!(!lease.page(10, page).await.unwrap().1);
    assert!(lease.page(10, page).await.unwrap().1);
    assert!(
        !lease.page(20, page).await.unwrap().1,
        "a different limit is a different observation"
    );
}
