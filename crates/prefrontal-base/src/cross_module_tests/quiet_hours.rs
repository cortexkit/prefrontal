use crate::core_config::{applied, parse_config_value};
use serde_json::json;

#[test]
fn quiet_hours_hold_notices_from_their_new_place_under_notices() {
    use crate::worker_liveness::worker_liveness_service_watch::{
        merged_quiet_hours_for_directory, quiet_hours_contains_now,
    };
    let scratch = prefrontal_test_support::ScratchDir::new("quiet-hours-notices");
    let root = scratch.path().join("project");
    applied::fixtures::publish_process_project(
        &root,
        json!({"notices": {"quiet_hours": {"start": "12:00", "end": "12:01"}}}),
    );
    let quiet = merged_quiet_hours_for_directory(&root.to_string_lossy())
        .unwrap()
        .expect("quiet hours under notices are read");
    assert_eq!(
        (quiet.start.as_str(), quiet.end.as_str()),
        ("12:00", "12:01")
    );
    let midday = chrono::Local::now()
        .date_naive()
        .and_hms_opt(12, 0, 0)
        .unwrap()
        .and_local_timezone(chrono::Local)
        .unwrap()
        .timestamp_millis();
    assert!(quiet_hours_contains_now(midday, Some(&quiet)).unwrap());
    assert!(!quiet_hours_contains_now(midday + 60_000, Some(&quiet)).unwrap());
    // The old place is no longer a setting.
    assert!(parse_config_value(
        &json!({"autonomy": {"quiet_hours": {"start": "00:00", "end": "23:59"}}})
    )
    .is_err());
}
