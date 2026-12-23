use super::tests::{ended, flush, open, Recorder};
use super::*;
use prefrontal_core_store::ScratchDir;
use serde_json::json;

#[tokio::test]
async fn poisoned_freeze_facts_are_quarantined_and_other_reports_delivered() {
    for poison in ["end", "usage", "outcome"] {
        let scratch = ScratchDir::new("route-report-poison-freeze");
        let store = open(&scratch);
        let recorder = Arc::new(Recorder::default());
        store
            .routing_report_register_decision("A", None, 0)
            .unwrap();
        let end = if poison == "end" {
            "{}".to_owned()
        } else {
            serde_json::to_string(&end_report("A", RouteOutcome::Completed, None)).unwrap()
        };
        store
            .routing_report_end("A", "bad", "task", &end, 1, 0, true)
            .unwrap();
        if poison == "usage" {
            store
                .routing_report_usage("A", "bad", "task", "{}", 1)
                .unwrap();
        }
        if poison == "outcome" {
            let run = store.routing_report_freezable(1, 1).unwrap().remove(0);
            store
                .routing_report_freeze(&run, "outcome", "{}", 1)
                .unwrap();
            store
                .routing_report_usage("A", "bad", "task", "{}", 2)
                .unwrap();
        }
        ended(&store, "B", "good", RouteOutcome::Completed, 2);
        flush(&store, &recorder, 600_002).await;
        assert!(
            recorder
                .sent
                .lock()
                .unwrap()
                .contains(&json!({"decision_id":"B","outcome":"completed"})),
            "{poison}"
        );
        assert!(
            store
                .routing_report_freezable(i64::MAX, 128)
                .unwrap()
                .is_empty(),
            "{poison}"
        );
        // A late usage observation must not reactivate the quarantined run.
        store
            .routing_report_usage("A", "bad", "task", "{}", 600_003)
            .unwrap();
        flush(&store, &recorder, 660_003).await;
        assert!(
            store
                .routing_report_freezable(i64::MAX, 128)
                .unwrap()
                .is_empty(),
            "{poison}"
        );
        assert_eq!(
            recorder
                .sent
                .lock()
                .unwrap()
                .iter()
                .filter(|v| v["decision_id"] == "B")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn poisoned_delivery_is_terminal_and_does_not_block_later_delivery() {
    let scratch = ScratchDir::new("route-report-poison-delivery");
    let store = open(&scratch);
    let recorder = Arc::new(Recorder::default());
    ended(&store, "A", "bad", RouteOutcome::Completed, 0);
    let run = store
        .routing_report_freezable(600_000, 1)
        .unwrap()
        .remove(0);
    store
        .routing_report_freeze(&run, "outcome", "not json", 600_000)
        .unwrap();
    ended(&store, "B", "good", RouteOutcome::Completed, 0);
    flush(&store, &recorder, 600_000).await;
    assert_eq!(
        recorder.sent.lock().unwrap().as_slice(),
        &[json!({"decision_id":"B","outcome":"completed"})]
    );
    assert!(store.routing_report_due(i64::MAX, 128).unwrap().is_empty());
    flush(&store, &recorder, 660_000).await;
    assert_eq!(recorder.sent.lock().unwrap().len(), 1);
}
