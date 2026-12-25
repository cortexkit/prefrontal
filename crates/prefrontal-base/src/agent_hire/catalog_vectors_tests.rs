//! Reader checks for the pinned Entorhinal catalog vectors.
//!
//! Every pinned file is replayed through the real prefrontal decoder that
//! reads its shape. Prefrontal never issues `catalog.install_target_set`,
//! `catalog.review_prepare`, `catalog.review_get`, `catalog.review_apply`,
//! `catalog.review_status`, `catalog.review_compare`, `catalog.review_source`
//! or `catalog.installed`, so those envelopes have no full-envelope decoder
//! here: the titles and installed rows are pinned as data. Both proposal and
//! person hires use the Entorhinal install review v2 envelope.

use super::*;
use serde_json::Value;

const TITLES_V1: &[u8] = include_bytes!(
    "../../../../test-vectors/ento-catalog-titles-v1/catalog-install-review-v1--subject-titles.json"
);
const TITLES_V2: &[u8] = include_bytes!(
    "../../../../test-vectors/ento-catalog-titles-v1/catalog-review-v2--subject-titles.json"
);
const TITLES_INSTALLED: &[u8] = include_bytes!(
    "../../../../test-vectors/ento-catalog-titles-v1/catalog-installed-v1--titles.json"
);
const TITLES_SUMS: &str =
    include_str!("../../../../test-vectors/ento-catalog-titles-v1/SHA256SUMS");

const V142_README: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/README.md");
const V142_SUMS: &str = include_str!("../../../../test-vectors/ento-catalog-0-1-142/SHA256SUMS");
const V142_COMPARE: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/compare.json");
const V142_CTO_PAIR: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/cto-pair.json");
const V142_HIRE: &[u8] = include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/hire.json");
const V142_OLD_CLIENT: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/old-client.json");
const V142_OUTSIDE_PUBLISHER: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/outside-publisher.json");
const V142_PHONE: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/phone.json");
const V142_PLAIN_SKILL: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/plain-skill.json");
const V142_REFUSALS: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/refusals.json");
const V142_REMOVAL: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/removal.json");
const V142_STATES: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-0-1-142/states.json");
const V24_PERSON: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-review-v2.4/hire-person.json");
const V24_PERSON_WORKSPACE: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-review-v2.4/hire-person-workspace.json");

fn digest(bytes: &[u8]) -> String {
    crate::catalog_blob::digest(bytes)
}

fn check_sums(files: &[(&str, &[u8])], sums: &str) {
    let lines: Vec<_> = sums.lines().collect();
    assert_eq!(lines.len(), files.len(), "SHA256SUMS line count");
    for (name, bytes) in files {
        assert!(
            lines
                .iter()
                .any(|line| line == &format!("{}  {name}", digest(bytes))),
            "{name} is not pinned"
        );
    }
}

fn parse(bytes: &[u8]) -> Vec<Value> {
    serde_json::from_slice(bytes).unwrap()
}

fn result(case: &Value) -> Value {
    serde_json::from_str::<Value>(case["reply_bytes"].as_str().unwrap()).unwrap()["result"].clone()
}

#[tokio::test]
async fn hire_prepare_person_v2_review_decodes_and_binds_the_person_install() {
    let rows = parse(V24_PERSON);
    let prepared = rows
        .iter()
        .find(|row| row["case"] == "prepare-person")
        .unwrap();
    let relay = PersonPrepareRelay {
        reply: result(prepared),
        body: Default::default(),
    };
    let mut request: Value =
        serde_json::from_str(prepared["request_bytes"].as_str().unwrap()).unwrap();
    request["params"]
        .as_object_mut()
        .unwrap()
        .remove("agent_id");
    let prepared = prepare_app(
        &relay,
        &Package {
            package: "@cortexkit/hire-persona".into(),
            version: None,
        },
        &HirePlacement::Hiree("P".into()),
        "prepare-person",
    )
    .await
    .unwrap();
    assert_eq!(*relay.body.lock().unwrap(), request["params"]);
    let Prepared::Review(review) = prepared else {
        panic!("expected a review")
    };
    let mut create = json!({});
    review.bind_app_create(&mut create);
    let expected = rows
        .iter()
        .find(|row| row["case"] == "create-person")
        .unwrap();
    let expected: Value =
        serde_json::from_str(expected["request_bytes"].as_str().unwrap()).unwrap();
    assert_eq!(create["install"], expected["params"]["install"]);
}

/// A persona can require skills that come straight from GitHub. Their package
/// rows name a source and a checksum instead of a publisher.
#[tokio::test]
async fn hire_prepare_reads_a_review_that_installs_a_github_skill() {
    let rows = parse(V24_PERSON);
    let prepared = rows
        .iter()
        .find(|row| row["case"] == "prepare-person")
        .unwrap();
    let mut reply = result(prepared);
    reply["packages"].as_array_mut().unwrap().push(json!({
        "content_sha256": "ab".repeat(32),
        "kind": "skill",
        "name": "github:example/skills#review",
        "parents": ["@cortexkit/hire-persona"],
        "source": "github",
        "status": "present",
        "summary": "",
        "version": "12".repeat(20),
    }));
    let relay = PersonPrepareRelay {
        reply,
        body: Default::default(),
    };
    let prepared = prepare_app(
        &relay,
        &Package {
            package: "@cortexkit/hire-persona".into(),
            version: None,
        },
        &HirePlacement::Hiree("P".into()),
        "prepare-person",
    )
    .await
    .unwrap();
    assert!(matches!(prepared, Prepared::Review(_)));
}

/// Replies recorded by Entorhinal, for a hire an agent proposed and for one the
/// person started.
#[tokio::test]
async fn hire_prepare_reads_recorded_reviews_with_github_skills() {
    let rows = parse(include_bytes!(
        "../../../../test-vectors/ento-catalog-review-v2.19-hire-github-skills/hire-github-skills.json"
    ));
    let package = Package {
        package: "@example/persona-software-head".into(),
        version: None,
    };
    for case in ["fonso-hire-prepare", "person-hire-prepare"] {
        let row = rows.iter().find(|row| row["case"] == case).unwrap();
        let relay = PersonPrepareRelay {
            reply: result(row),
            body: Default::default(),
        };
        let prepared = if case.starts_with("fonso") {
            let placement = HirePlacement::Hiree("P".into());
            prepare(
                &relay,
                &package,
                &placement,
                "key",
                "agent_5f00000000000009",
            )
            .await
        } else {
            let placement = HirePlacement::WorkspaceHead("W".into());
            prepare_app(&relay, &package, &placement, "key").await
        };
        let Prepared::Review(review) = prepared.unwrap() else {
            panic!("{case}: expected a review")
        };
        assert_eq!(review.version(), "1.0.0", "{case}");
        assert_eq!(review.agent_id, result(row)["agent_id"], "{case}");
    }
}

/// The person's own workspace-head hire sends `workspace_id` without
/// `requested_by` on prepare, then creates a `workspace_head` with the
/// review's id and digest. The recorder supplies `agent_id` on prepare
/// (prefrontal learns it from the reply, so it cannot send it), and
/// prefrontal adds a top-level `agent_id` on create for its relay check
/// (the raw Entorhinal API does not require it), so the test compares
/// prepare without that member and compares only `install` on create,
/// mirroring the project person hire above.
#[tokio::test]
async fn hire_prepare_person_workspace_v2_review_decodes_and_binds_the_workspace_install() {
    let rows = parse(V24_PERSON_WORKSPACE);
    let prepared = rows
        .iter()
        .find(|row| row["case"] == "prepare-person-workspace")
        .unwrap();
    let relay = PersonPrepareRelay {
        reply: result(prepared),
        body: Default::default(),
    };
    let mut request: Value =
        serde_json::from_str(prepared["request_bytes"].as_str().unwrap()).unwrap();
    assert!(request["params"].get("requested_by").is_none());
    assert_eq!(request["params"]["workspace_id"], "W");
    assert!(request["params"].get("project_id").is_none());
    request["params"]
        .as_object_mut()
        .unwrap()
        .remove("agent_id");
    let prepared = prepare_app(
        &relay,
        &Package {
            package: "@cortexkit/hire-persona".into(),
            version: None,
        },
        &HirePlacement::WorkspaceHead("W".into()),
        "prepare-person-workspace",
    )
    .await
    .unwrap();
    let sent = relay.body.lock().unwrap().clone();
    assert!(sent.get("requested_by").is_none());
    assert_eq!(sent["workspace_id"], "W");
    assert_eq!(sent, request["params"]);
    let Prepared::Review(review) = prepared else {
        panic!("expected a review")
    };
    assert_eq!(review.version(), "1.0.0");
    let mut create = json!({});
    review.bind_app_create(&mut create);
    let expected = rows
        .iter()
        .find(|row| row["case"] == "create-person-workspace")
        .unwrap();
    let expected: Value =
        serde_json::from_str(expected["request_bytes"].as_str().unwrap()).unwrap();
    assert_eq!(expected["params"]["role"], "workspace_head");
    assert_eq!(expected["params"]["workspace_id"], "W");
    assert!(expected["params"].get("requested_by").is_none());
    assert!(expected["params"]["install"].get("requested_by").is_none());
    assert_eq!(create["install"], expected["params"]["install"]);
    assert_eq!(create["install"]["review_id"], review.review_id);
    assert_eq!(create["install"]["review_digest"], review.review_digest);
}

struct PersonPrepareRelay {
    reply: Value,
    body: std::sync::Mutex<Value>,
}

#[subc_client_rs::async_trait]
impl IdentityRelay for PersonPrepareRelay {
    async fn call(&self, method: &str, body: Value) -> Result<Value, RelayFailure> {
        assert_eq!(method, "catalog.hire_prepare");
        *self.body.lock().unwrap() = body;
        Ok(self.reply.clone())
    }
}

/// A computer without the persona's packages: the first answer takes as long as
/// downloading them.
struct SlowPrepareRelay {
    reply: Value,
    takes: Duration,
}

#[subc_client_rs::async_trait]
impl IdentityRelay for SlowPrepareRelay {
    async fn call(&self, _: &str, _: Value) -> Result<Value, RelayFailure> {
        Err(RelayFailure::OutcomeUnknown(
            "the short bound passed".into(),
        ))
    }

    async fn call_within(
        &self,
        method: &str,
        _: Value,
        timeout: Duration,
    ) -> Result<Value, RelayFailure> {
        assert_eq!(method, "catalog.hire_prepare");
        assert!(self.takes < timeout, "the call would have given up");
        tokio::time::sleep(self.takes).await;
        Ok(self.reply.clone())
    }
}

#[tokio::test(start_paused = true)]
async fn hire_prepare_waits_while_the_packages_are_downloaded() {
    let rows = parse(V24_PERSON_WORKSPACE);
    let reply = rows
        .iter()
        .find(|row| row["case"] == "prepare-person-workspace")
        .map(result)
        .unwrap();
    // The longest that Entorhinal works on it.
    let relay = SlowPrepareRelay {
        reply,
        takes: Duration::from_secs(60),
    };
    let prepared = prepare_app(
        &relay,
        &Package {
            package: "@cortexkit/hire-persona".into(),
            version: None,
        },
        &HirePlacement::WorkspaceHead("W".into()),
        "prepare-person-workspace",
    )
    .await;
    assert!(matches!(prepared, Ok(Prepared::Review(_))), "{prepared:?}");
}

#[test]
fn titles_vectors_match_pinned_sums() {
    check_sums(
        &[
            ("catalog-install-review-v1--subject-titles.json", TITLES_V1),
            ("catalog-review-v2--subject-titles.json", TITLES_V2),
            ("catalog-installed-v1--titles.json", TITLES_INSTALLED),
        ],
        TITLES_SUMS,
    );
}

#[test]
fn v142_vectors_match_pinned_sums() {
    check_sums(
        &[
            ("README.md", V142_README),
            ("compare.json", V142_COMPARE),
            ("cto-pair.json", V142_CTO_PAIR),
            ("hire.json", V142_HIRE),
            ("old-client.json", V142_OLD_CLIENT),
            ("outside-publisher.json", V142_OUTSIDE_PUBLISHER),
            ("phone.json", V142_PHONE),
            ("plain-skill.json", V142_PLAIN_SKILL),
            ("refusals.json", V142_REFUSALS),
            ("removal.json", V142_REMOVAL),
            ("states.json", V142_STATES),
        ],
        V142_SUMS,
    );
}

#[test]
fn install_review_v2_subject_titles_keep_the_scoped_name() {
    let expectations = [
        ("titled", "Alpha (@cortexkit/alpha-skill 1.0.0)"),
        ("untitled", "@example/hello-skill 1.0.0"),
        (
            "third-party-titled",
            "Engineering lead (@example/persona-cto 1.0.0)",
        ),
    ];
    let cases = parse(TITLES_V2);
    assert_eq!(cases.len(), expectations.len());
    for (case, (name, expected)) in cases.iter().zip(expectations) {
        assert_eq!(case["case"], name);
        let subject: review::Subject =
            serde_json::from_value(result(case)["subject"].clone()).unwrap();
        assert_eq!(subject.label(), expected, "{name}");
    }
}

#[tokio::test]
async fn hire_prepare_person_does_not_fall_back_to_the_v1_review() {
    let rows = parse(include_bytes!(
        "../../../../test-vectors/catalog-hire-v1/app-approval.json"
    ));
    let old = rows
        .iter()
        .find(|row| row["case"] == "prepare_app_no_picks")
        .unwrap();
    let relay = PersonPrepareRelay {
        reply: result(old),
        body: Default::default(),
    };
    let package = Package {
        package: "@cortexkit/hire-persona".into(),
        version: None,
    };
    let error = prepare_app(
        &relay,
        &package,
        &HirePlacement::Hiree("P".into()),
        "person-v1-reply",
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, PREPARE_PENDING);
    assert_eq!(relay.body.lock().unwrap()["review"], "v2");
}

#[test]
fn person_with_picks_recording_carries_explicit_selections() {
    let rows = parse(V24_PERSON);
    let prepared = rows
        .iter()
        .find(|row| row["case"] == "prepare-person-with-picks")
        .unwrap();
    let value = result(prepared);
    let review = serde_json::from_value::<V2Review>(value.clone())
        .unwrap()
        .into_review(ReviewSnapshot {
            packages: value["packages"].clone(),
            sections: value["sections"].clone(),
        });
    let accepted = rows
        .iter()
        .find(|row| row["case"] == "create-person-with-picks")
        .unwrap();
    let request: Value = serde_json::from_str(accepted["request_bytes"].as_str().unwrap()).unwrap();
    let mut install = request["params"]["install"].clone();
    let selections: CatalogHireSelections = serde_json::from_value(
        install
            .as_object_mut()
            .unwrap()
            .remove("selections")
            .unwrap(),
    )
    .unwrap();
    assert!(validate_catalog_hire_selections(review.picks.as_ref(), Some(&selections)).is_ok());
    let mut create = json!({});
    review.bind_app_create(&mut create);
    assert_eq!(create["install"], install);
}

#[test]
fn install_review_passes_over_unknown_members_and_names_an_updated_package() {
    fn add_unknown(value: &mut Value) {
        match value {
            Value::Object(members) => {
                members.values_mut().for_each(add_unknown);
                members.insert("from_a_later_version".into(), json!({"any": [1]}));
            }
            Value::Array(items) => items.iter_mut().for_each(add_unknown),
            _ => {}
        }
    }
    let rows = parse(V24_PERSON);
    let prepared = rows
        .iter()
        .find(|row| row["case"] == "prepare-person-with-picks")
        .unwrap();
    let mut value = result(prepared);
    let read = |value: &Value| {
        let snapshot = ReviewSnapshot {
            packages: Value::Null,
            sections: Value::Null,
        };
        serde_json::from_value::<V2Review>(value.clone())
            .unwrap()
            .into_review(snapshot)
            .sections
    };
    let known = read(&value);
    add_unknown(&mut value);
    assert_eq!(read(&value), known);

    let package = &mut value["packages"][0];
    package["from_version"] = json!("0.9.0");
    package.as_object_mut().unwrap().remove("title");
    let updated = format!(
        "Updates {} {} from 0.9.0",
        package["name"].as_str().unwrap(),
        package["version"].as_str().unwrap()
    );
    assert!(read(&value).ends_with(&updated), "{}", read(&value));

    // Whose hire it is can't be read with something unknown in it.
    value["requested_by"] = json!({"agent_id": "agent_a", "on_behalf_of": "agent_b"});
    assert!(serde_json::from_value::<V2Review>(value).is_err());
}

#[test]
fn person_and_proposer_requester_mismatches_are_generic_final_refusals() {
    let rows = parse(V24_PERSON);
    for name in ["omit-requester", "add-requester"] {
        let row = rows.iter().find(|row| row["case"] == name).unwrap();
        let error: ErrorBody = serde_json::from_str(row["reply_bytes"].as_str().unwrap()).unwrap();
        assert_eq!(error.code, "invalid_request", "{name}");
        assert!(!retryable_upstream(&error.code), "{name}");
        assert_eq!(
            refusal(&error.code, error.detail).unwrap().message,
            "The hire with this persona was refused, so no Fonso was hired.",
            "{name}"
        );
    }
}

#[tokio::test]
async fn hire_prepare_v2_reviews_decode_and_freeze_the_wire_digest() {
    let cases = parse(V142_HIRE);
    for name in ["hire-prepare", "hire-prepare-workspace"] {
        let case = cases.iter().find(|case| case["case"] == name).unwrap();
        let request: Value = serde_json::from_str(case["request_bytes"].as_str().unwrap()).unwrap();
        let value = result(case);
        let params = &request["params"];
        let package = Package {
            package: "@example/persona-cto".into(),
            version: None,
        };
        let placement = if name == "hire-prepare-workspace" {
            HirePlacement::WorkspaceHead("W".into())
        } else {
            HirePlacement::Hiree("P".into())
        };
        let proposer = "agent_5f00000000000009";
        let relay = PrepareRelay {
            params: params.clone(),
            reply: value.clone(),
        };
        let prepared = prepare_inner(
            &relay,
            &package,
            &placement,
            params["request_key"].as_str().unwrap(),
            Some(proposer),
            params["agent_id"].as_str(),
        )
        .await
        .unwrap();
        let Prepared::Review(review) = prepared else {
            panic!("expected a review")
        };
        assert_eq!(review.version(), "1.0.0", "{name}");
        assert!(
            review.sections.contains("Adds @example/persona-cto"),
            "{name}"
        );
        assert!(
            review.sections.contains("Keep the project board tidy."),
            "{name}"
        );
        assert_eq!(
            review.frozen(),
            json!({"agent_id": value["agent_id"], "review_digest": value["review_digest"],
                "snapshot": {"packages": value["packages"], "sections": value["sections"]}}),
            "{name}"
        );
    }
}

struct PrepareRelay {
    params: Value,
    reply: Value,
}

#[subc_client_rs::async_trait]
impl IdentityRelay for PrepareRelay {
    async fn call(&self, method: &str, body: Value) -> Result<Value, RelayFailure> {
        assert_eq!(method, "catalog.hire_prepare");
        assert_eq!(body, self.params);
        Ok(self.reply.clone())
    }
}

/// Every 0.1.142 refusal code classifies through the real hire refusal
/// mapping without panicking. The pinned table records which codes retry
/// with the same request key and which carry a dedicated message; anything
/// else takes the generic refusal. Adding a dedicated message or retry rule
/// for a new code changes this table on purpose.
#[test]
fn v142_refusal_codes_classify_through_the_hire_mapping() {
    let mut codes = std::collections::BTreeSet::new();
    for bytes in [
        V142_COMPARE,
        V142_CTO_PAIR,
        V142_HIRE,
        V142_OLD_CLIENT,
        V142_OUTSIDE_PUBLISHER,
        V142_PHONE,
        V142_PLAIN_SKILL,
        V142_REFUSALS,
        V142_REMOVAL,
        V142_STATES,
    ] {
        for case in parse(bytes) {
            if case["outcome"] == "error" {
                let reply: Value =
                    serde_json::from_str(case["reply_bytes"].as_str().unwrap()).unwrap();
                codes.insert(reply["code"].as_str().unwrap().to_owned());
            }
        }
    }
    let table: Vec<String> = codes
        .iter()
        .map(|code| {
            let retry = retryable_upstream(code);
            let known = refusal(code, None).is_some_and(|error| {
                error.message != "The hire with this persona was refused, so no Fonso was hired."
            });
            format!("{code}: retryable={retry} dedicated={known}")
        })
        .collect();
    assert_eq!(
        table.join("\n"),
        "\
consumer_contract_violation: retryable=false dedicated=false\n\
consumer_unavailable: retryable=true dedicated=false\n\
invalid_request: retryable=false dedicated=false\n\
not_in_review: retryable=false dedicated=false\n\
replace_mismatch: retryable=false dedicated=false\n\
 request_key_conflict: retryable=false dedicated=false\n\
 review_applying: retryable=true dedicated=false\n\
review_bound_to_proposal: retryable=false dedicated=false\n\
review_changed: retryable=false dedicated=true\n\
review_expired: retryable=false dedicated=true\n\
 review_incomplete: retryable=false dedicated=true\n\
 review_replaced: retryable=false dedicated=true\n\
review_required: retryable=false dedicated=false\n\
 review_too_large: retryable=false dedicated=true\n\
source_mismatch: retryable=false dedicated=false\n\
source_unknown: retryable=false dedicated=false",
    );
}

/// The 0.1.142 `agent.create` install confirmations carry the shape
/// `valid_hire_install_result` requires: an `installed` state, a non-empty
/// package and version, and a journal generation. The real check lives in
/// `agent_identity_relay.rs`; this pins the vector side of that contract.
#[test]
fn create_with_review_install_confirms_decode_shape() {
    for name in ["create-with-review", "create-workspace-head-with-review"] {
        let case = parse(V142_HIRE)
            .into_iter()
            .find(|case| case["case"] == name)
            .unwrap();
        let install = result(&case)["install"].clone();
        assert_eq!(install["state"], "installed", "{name}");
        assert!(
            install["package"]
                .as_str()
                .is_some_and(|name| !name.is_empty()),
            "{name}"
        );
        assert!(
            install["version"]
                .as_str()
                .is_some_and(|version| !version.is_empty()),
            "{name}"
        );
        assert!(install["generation"].as_u64().is_some(), "{name}");
    }
}

/// `catalog.installed` rows match no prefrontal struct: prefrontal never
/// issues `catalog.installed` and reads the install target through
/// `catalog.install_generation` instead. The rows are pinned as data, with
/// the per-row `title` and readiness (`here`, `waiting_for`)
/// coverage each file carries.
#[test]
fn installed_rows_are_pinned_as_data() {
    let rows = parse(TITLES_INSTALLED);
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(row["op"], "catalog.installed");
        let packages = row["reply"]["result"]["packages"].as_array().unwrap();
        assert_eq!(packages.len(), 3);
        assert_eq!(packages[0]["title"], "Tidy the board");
        assert!(packages[1].get("title").is_none());
        assert!(packages[2].get("title").is_none());
    }
    for (bytes, name, waiting) in [
        (
            V142_CTO_PAIR,
            "installed-on-desktop",
            vec!["basal", "prefrontal"],
        ),
        (V142_PHONE, "phone-installed", vec![]),
    ] {
        let case = parse(bytes)
            .into_iter()
            .find(|case| case["case"] == name)
            .unwrap();
        let packages = result(&case)["packages"].as_array().unwrap().clone();
        assert_eq!(packages.len(), 3, "{name}");
        assert_eq!(packages[0]["here"], "active", "{name}");
        for package in &packages[1..] {
            assert_eq!(package["here"], "waiting", "{name}");
            let waiting_for: Vec<&str> = package["waiting_for"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| value.as_str().unwrap())
                .collect();
            assert_eq!(waiting_for, waiting, "{name}");
            // No row in this set carries a package title or a memory profile.
            assert!(package.get("title").is_none(), "{name}");
            assert!(package.get("memory_profile").is_none(), "{name}");
        }
    }
}

const INCOMPLETE_README: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-review-incomplete-v1/README.md");
const INCOMPLETE_SUMS: &str =
    include_str!("../../../../test-vectors/ento-catalog-review-incomplete-v1/SHA256SUMS");
const INCOMPLETE: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-review-incomplete-v1/incomplete.json");
const INCOMPLETE_STATES: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-review-incomplete-v1/states.json");
const INCOMPLETE_HIRE: &[u8] =
    include_bytes!("../../../../test-vectors/ento-catalog-review-incomplete-v1/hire.json");

/// The copied recording is byte-identical to the Entorhinal folder: its own
/// `SHA256SUMS` (43 lines) has the digest recorded in the provenance note,
/// and every file these tests replay is pinned by it.
#[test]
fn incomplete_v1_vectors_match_pinned_sums() {
    assert_eq!(
        digest(INCOMPLETE_SUMS.as_bytes()),
        "e2526f16f9c6f4fa7e08f28c29967e1e7da03db5552af7615d89e25b6aaea5d6"
    );
    assert_eq!(INCOMPLETE_SUMS.lines().count(), 43);
    for (name, bytes) in [
        ("README.md", INCOMPLETE_README),
        ("incomplete.json", INCOMPLETE),
        ("states.json", INCOMPLETE_STATES),
        ("hire.json", INCOMPLETE_HIRE),
    ] {
        let line = format!("{}  {name}", digest(bytes));
        assert!(
            INCOMPLETE_SUMS.lines().any(|pinned| pinned == line),
            "{name} is not pinned"
        );
    }
}

/// Every review reply in the recording that is not complete carries the
/// `incomplete` list, and every complete one leaves the member out.
fn incomplete_reviews() -> Vec<(String, Value)> {
    let mut reviews = Vec::new();
    for bytes in [INCOMPLETE, INCOMPLETE_STATES] {
        for case in parse(bytes) {
            if case["outcome"] != "response" {
                continue;
            }
            let value = result(&case);
            if value.get("review_digest").is_none() {
                continue;
            }
            let name = case["case"].as_str().unwrap().to_owned();
            match value["complete"].as_bool() {
                Some(true) => assert!(value.get("incomplete").is_none(), "{name}"),
                Some(false) => reviews.push((name, value)),
                None => panic!("{name}: review without `complete`"),
            }
        }
    }
    reviews
}

struct IncompleteRelay {
    reply: Value,
}

#[subc_client_rs::async_trait]
impl IdentityRelay for IncompleteRelay {
    async fn call(&self, method: &str, _: Value) -> Result<Value, RelayFailure> {
        assert_eq!(method, "catalog.hire_prepare");
        Ok(self.reply.clone())
    }
}

/// `catalog.hire_prepare` answers with the same review v2 envelope plus the
/// hire's `agent_id`, so each recorded incomplete review is replayed as a
/// hire reply with an `agent_id` added. The hire decoder must accept the
/// `incomplete` member, keep the list, and still refuse the hire with
/// `review_incomplete`, passing the list on in `detail.incomplete`. A review
/// whose subject is not a persona is refused earlier as `kind_not_allowed`,
/// so for those the list is checked on the decoded review instead.
#[tokio::test]
async fn incomplete_v1_hire_reviews_refuse_review_incomplete_with_the_list() {
    let reviews = incomplete_reviews();
    let names: Vec<&str> = reviews.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "prepare-capability-missing",
            "prepare-consumer-unavailable",
            "prepare-catalog-unavailable",
            "prepare-without-flow-consumer",
        ]
    );
    let mut refused = 0;
    for (name, mut value) in reviews {
        let listed = value["incomplete"].clone();
        assert!(
            listed.as_array().is_some_and(|list| !list.is_empty()),
            "{name}"
        );
        value["agent_id"] = json!("agent_5f00000000000009");
        let decoded = serde_json::from_value::<V2Review>(value.clone())
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .into_review(ReviewSnapshot {
                packages: value["packages"].clone(),
                sections: value["sections"].clone(),
            });
        assert_eq!(json!(decoded.incomplete), listed, "{name}");
        if value["subject"]["kind"] != "persona" {
            continue;
        }
        let package = Package {
            package: value["subject"]["name"].as_str().unwrap().into(),
            version: None,
        };
        let error = prepare_app(
            &IncompleteRelay { reply: value },
            &package,
            &HirePlacement::Hiree("P".into()),
            &name,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "review_incomplete", "{name}");
        assert!(!retryable_upstream(&error.code), "{name}");
        assert_eq!(
            error.detail,
            Some(json!({ "incomplete": listed })),
            "{name}"
        );
        refused += 1;
    }
    assert_eq!(refused, 2);
}

/// Entorhinal's apply refusal carries the same list in `detail.incomplete`.
/// The hire refusal mapping keeps the code final (never retried, never a
/// success) and passes the detail through unchanged.
#[test]
fn incomplete_v1_apply_refusals_keep_the_detail() {
    let mut seen = Vec::new();
    for bytes in [INCOMPLETE, INCOMPLETE_STATES] {
        for case in parse(bytes) {
            if case["outcome"] != "error" {
                continue;
            }
            let error: ErrorBody =
                serde_json::from_str(case["reply_bytes"].as_str().unwrap()).unwrap();
            if error.code != "review_incomplete" {
                continue;
            }
            let name = case["case"].as_str().unwrap().to_owned();
            let detail = error.detail.clone().unwrap();
            assert!(
                detail["incomplete"]
                    .as_array()
                    .is_some_and(|list| !list.is_empty()),
                "{name}"
            );
            let mapped = refusal(&error.code, error.detail).unwrap();
            assert_eq!(mapped.code, "review_incomplete", "{name}");
            assert_eq!(mapped.detail, Some(detail), "{name}");
            seen.push(name);
        }
    }
    assert_eq!(seen, ["apply-capability-missing", "apply-incomplete"]);
}

/// Complete hire reviews are unchanged by the new member: the recorded
/// `catalog.hire_prepare` replies still decode and carry no list.
#[tokio::test]
async fn incomplete_v1_complete_hire_reviews_still_decode() {
    let cases = parse(INCOMPLETE_HIRE);
    for name in ["hire-prepare", "hire-prepare-workspace"] {
        let case = cases.iter().find(|case| case["case"] == name).unwrap();
        let request: Value = serde_json::from_str(case["request_bytes"].as_str().unwrap()).unwrap();
        let params = &request["params"];
        let value = result(case);
        assert!(value.get("incomplete").is_none(), "{name}");
        let placement = if name == "hire-prepare-workspace" {
            HirePlacement::WorkspaceHead("W".into())
        } else {
            HirePlacement::Hiree("P".into())
        };
        let prepared = prepare_inner(
            &PrepareRelay {
                params: params.clone(),
                reply: value,
            },
            &Package {
                package: "@example/persona-cto".into(),
                version: None,
            },
            &placement,
            params["request_key"].as_str().unwrap(),
            Some("agent_5f00000000000009"),
            params["agent_id"].as_str(),
        )
        .await
        .unwrap();
        let Prepared::Review(review) = prepared else {
            panic!("expected a review")
        };
        assert!(review.incomplete.is_empty(), "{name}");
    }
}

#[test]
fn a_hire_that_updates_a_shared_flow_says_so_with_the_flows_whole_access() {
    let recorded = include_bytes!(
        "../../../../test-vectors/ento-catalog-hire-lifted-v1.7/lifted-dependency.json"
    );
    check_sums(
        &[("lifted-dependency.json", recorded)],
        include_str!("../../../../test-vectors/ento-catalog-hire-lifted-v1.7/SHA256SUMS"),
    );
    let rows = parse(recorded);
    let prepared = rows
        .iter()
        .find(|row| row["case"] == "hire-prepare-lifted-dependency")
        .unwrap();
    let value = result(prepared);
    let review = serde_json::from_value::<V2Review>(value.clone()).unwrap();
    let review = review.into_review(ReviewSnapshot {
        packages: value["packages"].clone(),
        sections: value["sections"].clone(),
    });
    for line in [
        "Updates @cortexkit/flow-remind-at 1.0.1 from 1.0.0",
        "Web requests to new.example (POST)",
    ] {
        assert!(review.sections.contains(line), "{}", review.sections);
    }
}
