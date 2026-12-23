#![cfg(target_os = "macos")]

use serde_json::json;

#[test]
fn health_reads_the_cached_spawn_route_without_changing_status() {
    assert_eq!(super::spawn_route_value(None), json!("unknown"));
    assert_eq!(super::spawn_route_value(Some(false)), json!(false));
    // As at boot: the check runs once, then health reads the cache.
    assert!(prefrontal_process::native_route_verified());
    let mut report = subc_client_rs::HealthReport {
        metrics: Some(json!({ "existing": 1 })),
        ..prefrontal_core_module::health_report::healthy_report()
    };
    super::augment_spawn_route(&mut report);
    assert_eq!(report.status, subc_client_rs::HealthStatus::Ok);
    assert!(report.detail.is_none());
    let metrics = report.metrics.unwrap();
    assert_eq!(metrics["existing"], 1);
    assert_eq!(
        metrics["disclaimed_spawn"]["native_route_verified"],
        json!(true)
    );
}
