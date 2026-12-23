#[tokio::test]
async fn health_snapshot_exposes_liveness_tracked_count() {
    let rt = runtime();
    let emitter = rt.session_liveness_emitter();
    let tracked_count =
        || rt.domain_health().metrics.unwrap()["sessionLivenessTrackedSessions"].clone();
    assert_eq!(tracked_count(), json!(0));

    for session_id in ["s1", "s2"] {
        emitter
            .observe_transition(
                session_id,
                prefrontal_core::MODULE_ID,
                None,
                "/repo".to_string(),
                SessionLivenessState::Active,
                now_ms(),
            )
            .await;
    }
    // This is the emitter's population, not the separate candidacy map.
    assert!(rt.work.candidacy.lock().unwrap().is_empty());
    assert_eq!(tracked_count(), json!(2));
    emitter.observe_gone("s1").await;
    assert_eq!(tracked_count(), json!(1));
    emitter.observe_gone("s2").await;
    assert_eq!(tracked_count(), json!(0));
}
