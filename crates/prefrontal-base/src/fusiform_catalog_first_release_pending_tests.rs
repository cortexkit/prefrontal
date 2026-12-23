//! Fusiform first-release-pending status on a fresh install.
//!
//! Before Fusiform applies its first signed release, every catalog read
//! refuses with the existing retryable `unavailable` while `catalog.status`
//! keeps answering with `catalog_version: 0`. Prefrontal only applies the
//! shared envelope check and reads `catalog_version`, so this pin proves the
//! pending reply decodes through the real reader path.

use super::*;

const PIN: &str = include_str!(
    "../../../test-vectors/fusiform-first-release-pending-v1/catalog-status-first-release-pending.json"
);

#[test]
fn first_release_pending_status_decodes_version_zero_with_empty_counts() {
    let pin: Value = serde_json::from_str(PIN).unwrap();
    let response = &pin["response"];
    assert!(response.is_object(), "pin has no response");
    let reply = serde_json::to_vec(&json!({ "result": response })).unwrap();
    let status =
        payload(&reply).unwrap_or_else(|error| panic!("pending status rejected: {error:?}"));
    // The readers' only version read: the pending `0` is a present version,
    // not a missing one.
    assert_eq!(status["catalog_version"].as_i64(), Some(0));
    assert_eq!(response["catalog_version"].as_i64(), Some(0));
    // The pending reply carries zero versions and counts and no polls.
    assert_eq!(status["rates_version"].as_i64(), Some(0));
    assert_eq!(status["model_count"].as_i64(), Some(0));
    assert_eq!(status["models_priced"].as_i64(), Some(0));
    assert_eq!(status["era_count"].as_i64(), Some(0));
    assert_eq!(
        status["recent_polls"].as_array().map(Vec::len),
        Some(0),
        "pending status must carry no recent polls"
    );
}
