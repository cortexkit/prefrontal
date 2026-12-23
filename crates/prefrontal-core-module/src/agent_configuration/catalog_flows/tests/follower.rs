use super::*;

#[tokio::test(start_paused = true)]
async fn settled_catalog_flow_does_not_read_the_store_on_a_quiet_second() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("catalog-flow-follower-quiet");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    let mut turn_on = Box::pin(runtime.configure_agent(turn_on(&agent, "on")));
    assert!(poll!(&mut turn_on).is_pending());
    basal.reply(ensured(1));
    sweep(&runtime, &agent, &client).await;
    assert_eq!(turn_on.await.unwrap().revision, 1);
    assert_eq!(
        runtime.store.catalog_flow_agents().unwrap(),
        [agent.as_str()]
    );

    let (_selection, selections) = watch::channel(0);
    let started = Instant::now();
    let mut follower = Box::pin(runtime.follow_catalog_flow_changes(selections, &client));
    assert!(poll!(&mut follower).is_pending());
    let before = runtime.store.connection_access_call_count();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(poll!(&mut follower).is_pending());
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(runtime.store.connection_access_call_count(), before);
    basal.expect_calls(&agent, &[("ensure", 1)]);
}

#[tokio::test(start_paused = true)]
async fn catalog_flow_follower_wakes_for_intent_projection_and_retry() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("catalog-flow-follower-wakes");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    let (selection, selections) = watch::channel(0);
    let mut follower = Box::pin(runtime.follow_catalog_flow_changes(selections, &client));
    assert!(poll!(&mut follower).is_pending());

    let mut turn_on = Box::pin(runtime.configure_agent(turn_on(&agent, "on")));
    assert!(poll!(&mut turn_on).is_pending());
    let applying = runtime.store.applying_catalog_read();
    let before = runtime.store.connection_access_call_count();
    assert!(poll!(&mut follower).is_pending());
    assert!(runtime.store.connection_access_call_count() > before);
    basal.expect_calls(&agent, &[]);

    runtime.store.publish_catalog_projection(|| {});
    drop(applying);
    let before = runtime.store.connection_access_call_count();
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(runtime.store.connection_access_call_count(), before);

    basal.reply(Reply::Lost);
    selection.send_replace(1);
    assert!(poll!(&mut follower).is_pending());
    basal.expect_calls(&agent, &[("ensure", 1)]);
    tokio::time::advance(CALL_TIMEOUT + Duration::from_millis(1)).await;
    assert!(poll!(&mut follower).is_pending());
    let before = runtime.store.connection_access_call_count();
    tokio::time::advance(RETRY_INITIAL / 2).await;
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(runtime.store.connection_access_call_count(), before);

    basal.reply(ensured(1));
    tokio::time::advance(RETRY_INITIAL / 2 + Duration::from_millis(1)).await;
    assert!(poll!(&mut follower).is_pending());
    basal.expect_calls(&agent, &[("ensure", 1), ("ensure", 1)]);
    assert_eq!(turn_on.await.unwrap().revision, 1);
}
