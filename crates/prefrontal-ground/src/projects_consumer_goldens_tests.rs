//! Consumer assertions over real producer replies.
use super::*;
use sha2::{Digest, Sha256};

const PROJECT_RESOLVE_V1_RESOLVE: &str =
    include_str!("../../../test-vectors/project-resolve-v1/resolve.json");
const PROJECT_RESOLVE_V1_RESOLVE_PROJECT_ID: &str =
    include_str!("../../../test-vectors/project-resolve-v1/resolve-project-id.json");
const PROJECT_RESOLVE_V1_ENUMERATE: &str =
    include_str!("../../../test-vectors/project-resolve-v1/enumerate.json");

const GOLDENS: &[(&str, &str, &str)] = &[
    (
        "enumerate.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/enumerate.json"),
        "c709d48922601843cfb93e656216ebb33dff94947037e2c6f909fb52f8160c4d",
    ),
    (
        "legacy-enumerate.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/legacy-enumerate.json"),
        "40a9fb2afe6ed3c9fb08a6102fe24638dc378efd1ec8b8fe8be7a18fbf5e74d8",
    ),
    (
        "legacy-resolve-root.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/legacy-resolve-root.json"),
        "2b170f757e49f4282a6573ee9ce9f3369e1fd33c241efc0a0451a13f03bf9d89",
    ),
    (
        "resolve-binding-active.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-binding-active.json"),
        "c7f961d69630255895a51ec1f3e6f1541900edf9250dce2cc31789668b866461",
    ),
    (
        "resolve-binding-retired.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-binding-retired.json"),
        "d77d8eb7ff98cb94e64eb65fb273fe071faf2569ee37ce0a103ff31768a32079",
    ),
    (
        "resolve-containment.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-containment.json"),
        "901f82e6c739306ff6443d157ed57b65b81c7e58e5793ee669ba11798d7d22ec",
    ),
    (
        "resolve-implicit.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-implicit.json"),
        "f2f03d77ce02eabef91bec999241c244ada810d4f7a791a8dfca21ee7063eda4",
    ),
    (
        "resolve-no-project.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-no-project.json"),
        "5e4c4862c29d81e821bf23c5fce8cbe7dc3b2db2d92b2713804d0da828ff6a49",
    ),
    (
        "resolve-project-id-alias.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-project-id-alias.json"),
        "64b13afdfd581d3e4b422e0585a11c350338f2c54184fe6eff156adfbe9b096d",
    ),
    (
        "resolve-replaced.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-replaced.json"),
        "40a165834f910c4e1fd0479e702d3a866e1015118fd4af33b5ac0f0ddd857461",
    ),
    (
        "resolve-root.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-root.json"),
        "654794f1a362f483a3c57d1ed31f7b4ba99745d308553eab984612ae8515969b",
    ),
    (
        "resolve-unverifiable.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-unverifiable.json"),
        "a4021a92856563241d931d6bc2b35c6bc8081e97bf7fff252694a3b2083dfb02",
    ),
    (
        "resolve-walk.json",
        include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/resolve-walk.json"),
        "6b85edf14be383c260a7d6eeec24e92c0511c3bf9aad5b10174a33e52f1e307c",
    ),
];

fn golden(name: &str) -> Value {
    serde_json::from_str(GOLDENS.iter().find(|g| g.0 == name).unwrap().1).unwrap()
}

fn scope(name: &str) -> ProjectScope {
    match decode_resolve_envelope(golden(name)).unwrap() {
        ResolveClassification::Project { scope, .. } => scope,
    }
}

#[test]
fn legacy_and_new_project_replies_share_golden_contract() {
    for (name, bytes, hash) in GOLDENS {
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes.as_bytes())),
            *hash,
            "{name}"
        );
        let value = serde_json::from_str(bytes).unwrap();
        if name.contains("enumerate") {
            let projects = decode_enumerate_envelope(value).unwrap();
            assert_eq!(projects.projects.len(), 3);
        } else {
            let admission = ProjectAdmission::from(decode_resolve_envelope(value));
            if matches!(*name, "resolve-no-project.json" | "resolve-implicit.json") {
                assert_eq!(admission, ProjectAdmission::NotAProject);
            } else {
                assert!(
                    matches!(admission, ProjectAdmission::Resolved { .. }),
                    "{name}: {admission:?}"
                );
            }
        }
    }
    assert!(scope("legacy-resolve-root.json").root_records.is_none());
    let root = scope("resolve-root.json");
    assert!(root.is_multi_root());
    let records = root.root_records.unwrap();
    assert!(!records[0].has_bound_approval());
    assert!(records[1].has_bound_approval());
    assert_eq!(
        scope("resolve-binding-active.json").binding_status,
        Some(BindingStatus::Active)
    );
    assert_eq!(
        scope("resolve-binding-retired.json").binding_status,
        Some(BindingStatus::Retired)
    );
    let containment = scope("resolve-containment.json");
    assert_eq!(
        containment.source_root.as_deref(),
        Some("/fixture/openai-auth")
    );
    assert_eq!(
        containment.matched_root.as_deref(),
        Some("/fixture/worktrees/task-1")
    );
    assert!(!containment
        .roots
        .contains(containment.source_root.as_ref().unwrap()));
    assert_eq!(containment.root_records.as_ref().unwrap().len(), 1);
    assert_ne!(containment.source_root, containment.matched_root);
}

#[test]
fn walk_via_is_not_implicit() {
    match decode_resolve_envelope(golden("resolve-walk.json")).unwrap() {
        ResolveClassification::Project { via, scope, .. } => {
            assert_eq!(via, ProjectResolveVia::Walk);
            assert_eq!(scope.matched_root.as_deref(), Some("/fixture/openai-auth"));
            assert_eq!(
                scope.canonical_root.as_deref(),
                Some("/fixture/openai-auth/src/lib")
            );
            assert_ne!(scope.canonical_root, scope.matched_root);
        }
    }
    let mut future = golden("resolve-walk.json");
    future["result"]["via"] = json!("future");
    assert!(matches!(
        decode_resolve_envelope(future),
        Ok(ResolveClassification::Project {
            via: ProjectResolveVia::Implicit,
            ..
        })
    ));
}

fn assert_resolve_vector_project(
    reply: Value,
    canonical_root: &str,
    project_id: &str,
    expected_via: ProjectResolveVia,
    expected_gone: bool,
) -> ProjectScope {
    match decode_resolve_envelope(reply).unwrap() {
        ResolveClassification::Project {
            project_id: decoded_id,
            via,
            gone,
            scope,
            ..
        } => {
            assert_eq!(decoded_id, project_id, "{canonical_root}");
            assert_eq!(via, expected_via, "{canonical_root}");
            assert_eq!(gone, Some(expected_gone), "{canonical_root}");
            assert_eq!(scope.canonical_root.as_deref(), Some(canonical_root));
            scope
        }
    }
}

#[test]
fn entorhinal_project_resolve_v1_vectors_match_core_decoder() {
    let cases: Vec<Value> = serde_json::from_str(PROJECT_RESOLVE_V1_RESOLVE).unwrap();
    let mut asserted_cases = std::collections::BTreeSet::new();

    for case in cases {
        assert_eq!(case["request"]["method"], "resolve");
        assert_eq!(
            case["principal"],
            json!({"kind":"reserved","moduleId":"phone"})
        );
        let reply = case["reply"].clone();
        match case["request"]["params"]["canonicalRoot"].as_str() {
            Some("/fixture/root-checkout") => {
                assert!(asserted_cases.insert("root"));
                assert_resolve_vector_project(
                    reply,
                    "/fixture/root-checkout",
                    "pj-resolve-root",
                    ProjectResolveVia::Registered,
                    false,
                );
            }
            Some("/fixture/root-checkout/subfolder") => {
                assert!(asserted_cases.insert("walk"));
                assert_resolve_vector_project(
                    reply,
                    "/fixture/root-checkout/subfolder",
                    "pj-resolve-root",
                    ProjectResolveVia::Walk,
                    false,
                );
            }
            Some("/fixture/external-worktree") => {
                assert!(asserted_cases.insert("worktree"));
                assert_eq!(reply["result"]["via"], "worktree");
                assert_eq!(reply["result"]["worktreeOf"], "/fixture/root-checkout");
                for field in ["bindingStatus", "matchedRoot", "rootRecords", "sourceRoot"] {
                    assert!(reply["result"].get(field).is_none(), "{field}");
                }
                let scope = assert_resolve_vector_project(
                    reply,
                    "/fixture/external-worktree",
                    "pj-resolve-root",
                    ProjectResolveVia::Implicit,
                    false,
                );
                assert!(scope.binding_status.is_none());
                assert!(scope.matched_root.is_none());
                assert!(scope.root_records.is_none());
                assert!(scope.source_root.is_none());
            }
            Some("/fixture/implicit-folder") => {
                assert!(asserted_cases.insert("implicit"));
                assert_resolve_vector_project(
                    reply,
                    "/fixture/implicit-folder",
                    "pj-implicit1-30f9d5fcd6aa4ef2",
                    ProjectResolveVia::Implicit,
                    false,
                );
            }
            Some("/fixture/gone-checkout") => {
                assert!(asserted_cases.insert("gone"));
                assert_resolve_vector_project(
                    reply,
                    "/fixture/gone-checkout",
                    "pj-gone-root",
                    ProjectResolveVia::Registered,
                    true,
                );
            }
            None => {
                assert!(asserted_cases.insert("malformed-request"));
                assert_eq!(case["request"]["params"], json!({}));
                assert_eq!(reply["code"], "invalid_params");
                assert_eq!(reply["message"], "missing field `canonicalRoot`");
                assert_eq!(reply["detail"], Value::Null);
                assert_eq!(
                    decode_resolve_envelope(reply),
                    Err(UnavailableCause::AuthorityError),
                    "the typed refusal remains unavailable, not a successful resolve"
                );
            }
            Some(path) => panic!("no assertion for resolve vector case {path}"),
        }
    }

    assert_eq!(
        asserted_cases,
        [
            "gone",
            "implicit",
            "malformed-request",
            "root",
            "walk",
            "worktree"
        ]
        .into_iter()
        .collect()
    );
}

#[test]
fn entorhinal_project_resolve_v1_enumerate_vector_matches_core_decoder() {
    let cases: Vec<Value> = serde_json::from_str(PROJECT_RESOLVE_V1_ENUMERATE).unwrap();
    assert!(
        !cases.is_empty(),
        "the published enumerate vector has cases"
    );

    for case in cases {
        assert_eq!(case["request"]["method"], "enumerate");
        assert_eq!(case["request"]["params"], json!({}));
        assert_eq!(
            case["principal"],
            json!({"kind":"reserved","moduleId":"phone"})
        );

        let decoded = decode_enumerate_envelope(case["reply"].clone()).unwrap();
        assert_eq!(decoded.generation, 2);
        assert_eq!(decoded.workspaces.len(), 1);
        assert_eq!(decoded.workspaces[0].workspace_id, "ws-dashboard");
        assert_eq!(decoded.workspaces[0].name, "ws-dashboard");
        assert_eq!(decoded.workspaces[0].root, None);
        assert_eq!(decoded.projects.len(), 2);
        for (project, (expected_id, expected_name)) in decoded.projects.iter().zip([
            ("pj-dashboard-editor", "Editor"),
            ("pj-dashboard-terminal", "Terminal"),
        ]) {
            assert_eq!(project.project_id, expected_id);
            assert_eq!(project.name, expected_name);
            assert_eq!(project.workspace_id.as_deref(), Some("ws-dashboard"));
            assert!(!project.implicit);
            assert_eq!(project.ref_kind, "local");
            assert!(project.roots.is_empty());
            assert!(matches!(
                project.root_records.as_ref(),
                Some(records) if records.is_empty()
            ));
        }
    }
}

#[test]
fn entorhinal_project_resolve_v1_published_vector_hashes_are_pinned() {
    for (name, bytes, expected_hash) in [
        (
            "enumerate.json",
            PROJECT_RESOLVE_V1_ENUMERATE,
            "89afedb88fa4ddec219f4932df22f26ca8395022c5c1dd399e3e50c9d50b94dd",
        ),
        (
            "resolve-project-id.json",
            PROJECT_RESOLVE_V1_RESOLVE_PROJECT_ID,
            "4af3d3d6dd6b279146da2e50dd48dd507674f2806f6ac35e8f04b380bc5e901e",
        ),
        (
            "resolve.json",
            PROJECT_RESOLVE_V1_RESOLVE,
            "a15d8e09bf4e5ee852097ee423c33e5feca8bff205797c01394d8667a9596bce",
        ),
    ] {
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes.as_bytes())),
            expected_hash,
            "{name}"
        );
    }
}

#[test]
fn enumerate_decodes_root_records_with_remotes() {
    for name in ["enumerate.json", "legacy-enumerate.json"] {
        let result = decode_enumerate_envelope(golden(name)).unwrap();
        let project = result
            .projects
            .iter()
            .find(|p| p.project_id == "pj-openai-auth")
            .unwrap();
        assert!(project.is_multi_root());
        assert!(!result
            .projects
            .iter()
            .find(|p| p.project_id == "pj-lone")
            .unwrap()
            .is_multi_root());
        if name == "enumerate.json" {
            let records = project.root_records.as_ref().unwrap();
            assert_eq!(records[0].identity, Some(RootIdentity::Replaced));
            assert_eq!(
                records[0].remotes[0],
                RootRemote {
                    name: "origin".into(),
                    owner: "cortexkit".into(),
                    repo: "common-auth".into()
                }
            );
            assert_eq!(records[1].approval.as_ref().unwrap().journal_seq, Some(7));
        } else {
            assert!(project.root_records.is_none());
        }
    }
}

#[test]
fn only_bound_complete_identity_can_carry_approval() {
    let approved = golden("resolve-root.json")["result"]["rootRecords"][1].clone();
    let record_from = |value| {
        serde_json::from_value::<cortexkit_project_identity::RootRecord>(value)
            .map_err(|_| UnavailableCause::Decode)
            .and_then(ProjectRootRecord::try_from)
    };
    assert!(record_from(approved.clone()).unwrap().has_bound_approval());
    for identity in ["replaced", "retired", "unverifiable", "unbound", "future"] {
        let mut value = approved.clone();
        value["identity"] = json!(identity);
        assert!(
            !record_from(value).unwrap().has_bound_approval(),
            "{identity} must never carry authority"
        );
    }
    for field in ["identity", "incarnation", "registrationEpoch", "approval"] {
        let mut value = approved.clone();
        value.as_object_mut().unwrap().remove(field);
        // Required facts are malformed if omitted; nullable facts may decode but
        // still cannot grant approval without a complete captured incarnation.
        assert!(
            !record_from(value).is_ok_and(|record| record.has_bound_approval()),
            "missing {field}"
        );
    }
    for (field, replacement) in [
        ("root", json!("")),
        ("incarnation", json!({"kind": "future", "value": "counter"})),
        ("incarnation", json!({"kind": "token", "value": ""})),
        ("registrationEpoch", json!("")),
        ("approval", json!({"state": "unapproved", "journalSeq": 7})),
        ("approval", json!({"state": "future", "journalSeq": 7})),
        ("approval", json!({"state": "approved", "journalSeq": null})),
    ] {
        let mut value = approved.clone();
        value[field] = replacement;
        assert!(
            !record_from(value).unwrap().has_bound_approval(),
            "invalid {field}"
        );
    }
    let mut malformed = golden("resolve-root.json");
    malformed["result"]["rootRecords"][1]["incarnation"] = json!(42);
    assert_eq!(
        decode_resolve_envelope(malformed),
        Err(UnavailableCause::Decode)
    );
    let mut negative_sequence = golden("resolve-root.json");
    negative_sequence["result"]["rootRecords"][1]["approval"]["journalSeq"] = json!(-1);
    assert_eq!(
        decode_resolve_envelope(negative_sequence),
        Err(UnavailableCause::Decode)
    );
    for name in ["resolve-replaced.json", "resolve-unverifiable.json"] {
        assert!(scope(name)
            .root_records
            .unwrap()
            .iter()
            .filter(|r| r.identity != Some(RootIdentity::Bound))
            .all(|r| !r.has_bound_approval()));
    }
}

#[test]
fn unavailable_is_never_an_authoritative_miss() {
    for value in [
        json!({"error": {"code": "storage_unavailable"}}),
        json!({"error": {"code": "target_unavailable"}, "result": null}),
        json!({}),
    ] {
        assert!(matches!(
            ProjectAdmission::from(decode_resolve_envelope(value)),
            ProjectAdmission::Unavailable { .. }
        ));
    }
    assert_eq!(
        ProjectAdmission::from(decode_resolve_envelope(golden("resolve-no-project.json"))),
        ProjectAdmission::NotAProject
    );
}
