#[tokio::test]
async fn slow_store_access_phone_watch_preserves_label_on_blocking_pool() {
    let label = prefrontal_core::write_ledger::store_labelled(
        "ask.watch_pending_for_user",
        super::blocking(prefrontal_core::write_ledger::current_store_label),
    )
    .await
    .flatten();
    assert_eq!(label.as_deref(), Some("ask.watch_pending_for_user"));
    let fallback = super::blocking(prefrontal_core::write_ledger::current_store_label)
        .await
        .flatten();
    assert_eq!(fallback.as_deref(), Some("phone_watch.evaluation"));
}
