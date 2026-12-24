//! Pure-function tests: which review tier a path lands in, and how worker
//! claims, numstat lines and test commands parse.

use super::*;

#[test]
fn verification_swift_test_directories_and_fixtures() {
    for path in [
        "AlfonsoTests/Details.swift",
        "ios/AlfonsoUITests/Screen.swift",
        "ios/AlfonsoTests/Fixtures/example.json",
    ] {
        assert_eq!(
            classify_path(path, None),
            ReviewTier::Verification,
            "{path}"
        );
    }
}

#[test]
fn verification_swift_tests_suffix() {
    assert_eq!(
        classify_path("ios/DetailsTests.swift", None),
        ReviewTier::Verification
    );
}

#[test]
fn verification_swift_test_suffix() {
    assert_eq!(
        classify_path("ios/DetailsTest.swift", None),
        ReviewTier::Verification
    );
}

#[test]
fn verification_singular_test_directory() {
    for path in [
        "test/smoke.js",
        "workers/models/test/preflight-deploy.node.mjs",
        r"app\test\config.js",
    ] {
        assert_eq!(
            classify_path(path, None),
            ReviewTier::Verification,
            "{path}"
        );
    }
    assert_eq!(
        classify_path("src/contest/results.js", None),
        ReviewTier::ChangedLogic
    );
}

#[test]
fn verification_jvm_test_source_set() {
    for path in [
        "src/test/java/Details.java",
        "app/src/test/kotlin/Details.kt",
    ] {
        assert_eq!(
            classify_path(path, None),
            ReviewTier::Verification,
            "{path}"
        );
    }
}

#[test]
fn verification_android_test_source_set() {
    for path in [
        "src/androidTest/java/Details.java",
        "app/src/androidTest/kotlin/Details.kt",
    ] {
        assert_eq!(
            classify_path(path, None),
            ReviewTier::Verification,
            "{path}"
        );
    }
}

#[test]
fn verification_kotlin_test_suffix() {
    assert_eq!(
        classify_path("app/DetailsTest.kt", None),
        ReviewTier::Verification
    );
}

#[test]
fn verification_java_test_suffix() {
    assert_eq!(
        classify_path("app/DetailsTest.java", None),
        ReviewTier::Verification
    );
}

#[test]
fn verification_typescript_spec_suffix() {
    assert_eq!(
        classify_path("src/details.spec.ts", None),
        ReviewTier::Verification
    );
}

#[test]
fn verification_dunder_tests_directory() {
    for path in [
        "__tests__/details.ts",
        "src/__tests__/fixtures/example.json",
    ] {
        assert_eq!(
            classify_path(path, None),
            ReviewTier::Verification,
            "{path}"
        );
    }
}

#[test]
fn product_names_that_only_contain_test_stay_changed_logic() {
    for path in ["src/Testimonial.swift", "Contests/Details.swift"] {
        assert_eq!(
            classify_path(path, None),
            ReviewTier::ChangedLogic,
            "{path}"
        );
    }
}

#[test]
fn review_claims_keep_result_tags_inside_json_strings() {
    let payload = serde_json::json!({
        "status": "completed",
        "verified": ["literal </alfonso_background_result> and <alfonso_background_result> in output"],
    });
    let text = format!("<alfonso_background_result>{payload}</alfonso_background_result>");
    assert_eq!(super::delivery_claims(Some(&text)), payload);
}

#[test]
fn review_numstat_rejects_bad_counts_instead_of_reporting_zero() {
    for bytes in [&b"bad\t1\tfile.rs\0"[..], &b"1\tbad\tfile.rs\0"[..]] {
        assert!(super::parse_numstat(bytes).is_err(), "accepted {bytes:?}");
    }
}

#[test]
fn stored_quoted_filter_is_not_a_piped_runner() {
    // The fixture quotes a test filter that contains a pipe character. A pipe
    // inside quotes does not pipe the runner's output.
    let claims: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/delivery-review/prairie-mutation-evidence.json"
    ))
    .unwrap();
    let rendered = render_worker_claims(&claims);
    assert!(
        !rendered.contains("EXIT CODE UNSOUND: piped runner"),
        "{rendered}"
    );
}
