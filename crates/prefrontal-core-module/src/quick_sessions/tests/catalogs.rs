use super::*;

#[tokio::test(start_paused = true)]
async fn tool_providers_are_asked_side_by_side_and_keep_their_order() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let fixture = Fixture {
        asked_together: Some(tokio::sync::Barrier::new(2)),
        ..Default::default()
    };
    // One after the other, the first provider would wait for the second forever.
    tokio::time::timeout(
        Duration::from_secs(60),
        service(&state).open(open(SESSION_WEB), &fixture, Some(&catalog)),
    )
    .await
    .expect("both providers are asked at once")
    .unwrap();
    let sent = fixture.sent.lock().unwrap();
    let providers: Vec<_> = sent[0]["plan"]["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["provider"].as_str().unwrap())
        .collect();
    // The search provider answers first here.
    assert_eq!(providers, [EDITOR, SEARCH, CONTEXT]);
}
