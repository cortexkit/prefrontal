// The minimal presence sample follows cortexkit-project-identity 0.1.0's
// tests/decoding.rs::resolve_value; real-handler and forward-extension bytes
// below are copied from that crate's test-vectors at commons 89132dc0.
fn identity_presence_sample() -> Value {
    json!({"result": {
        "projectId":"project", "workspaceId":null, "workspaceRoot":null,
        "projectName":null, "via":"implicit", "gone":false, "generation":-1,
        "incarnation":"process", "canonicalRoot":"/query"
    }})
}

fn identity_unknown_samples() -> Value {
    serde_json::from_str(include_str!(
        "../../../test-vectors/project-identity-forward-compatibility/unknown-values.json"
    ))
    .unwrap()
}

fn identity_handler_cases(name: &str) -> Vec<Value> {
    serde_json::from_str(match name {
        "resolve" => include_str!("../../../test-vectors/project-resolve-v1/resolve.json"),
        "enumerate" => include_str!("../../../test-vectors/project-resolve-v1/enumerate.json"),
        _ => unreachable!(),
    })
    .unwrap()
}

#[tokio::test]
async fn identity_real_handler_replies_reach_every_core_read_path() {
    let origin = scratch_origin("identity-handler-replay");
    for case in identity_handler_cases("resolve") {
        let reply = case["reply"].clone();
        let (consumer, registry, _) = scripted_consumer(
            ScriptedResolve::Answers(reply.clone()),
            Ok(RegistryCatalogAnswer::Registered),
        );
        if reply.get("result").is_none() {
            assert!(matches!(
                consumer.resolve_admission("/query", None).await,
                ProjectAdmission::Unavailable {
                    cause: UnavailableCause::AuthorityError
                }
            ));
            continue;
        }
        let id = reply["result"]["projectId"].as_str().unwrap();
        let implicit = matches!(
            reply["result"]["via"].as_str(),
            Some("implicit" | "worktree")
        );
        let admission = consumer.resolve_admission("/query", None).await;
        if implicit {
            assert_eq!(admission, ProjectAdmission::NotAProject);
        } else {
            assert!(
                matches!(admission, ProjectAdmission::Resolved { project_id, .. } if project_id == id)
            );
        }
        assert_eq!(consumer.resolve("/query").await.unwrap().project_id, id);
        assert!(
            matches!(consumer.stamp_project_id(&origin, &ProjectDeadlineContext::new()).await.unwrap(),
            ProjectStampOutcome::Resolved { project_id, .. } if project_id == id)
        );
        let revalidation = consumer
            .revalidate_project_id(id, Some(&origin), &ProjectDeadlineContext::new())
            .await;
        if reply["result"]["gone"] == true {
            assert_eq!(revalidation, ProjectRevalidationOutcome::OriginGone);
        } else {
            assert!(
                matches!(revalidation, ProjectRevalidationOutcome::Confirmed { project_id, .. } if project_id == id)
            );
        }
        for body in registry.bodies.lock().unwrap().iter() {
            let request: Request<ResolveParams> = serde_json::from_value(body.clone()).unwrap();
            assert_eq!(request.method, "resolve");
            assert!(request.params.execution_binding.is_none());
            assert_eq!(body["params"].as_object().unwrap().len(), 1);
        }
    }
    for case in identity_handler_cases("enumerate") {
        let (consumer, registry, _) = scripted_consumer(
            ScriptedResolve::Answers(case["reply"].clone()),
            Ok(RegistryCatalogAnswer::Registered),
        );
        let census = consumer.enumerate().await.unwrap();
        assert_eq!(census.projects.len(), 2);
        assert_eq!(census.projects[0].project_id, "pj-dashboard-editor");
        assert_eq!(
            registry.bodies.lock().unwrap()[0],
            json!({"method":"enumerate", "params":{}})
        );
    }
}

#[tokio::test]
async fn identity_unknown_via_reaches_core_without_decode_failure() {
    let reply = identity_unknown_samples()["resolve"].clone();
    let (consumer, _, _) = scripted_consumer(
        ScriptedResolve::Answers(reply),
        Ok(RegistryCatalogAnswer::Registered),
    );
    assert_eq!(
        consumer.resolve_admission("/query", None).await,
        ProjectAdmission::NotAProject
    );
    let metadata = consumer
        .resolve("/query")
        .await
        .expect("unknown provenance remains readable");
    assert_eq!(metadata.project_id, "pj-resolve-root");
    assert_eq!(metadata.via.as_deref(), Some("implicit"));
    let origin = scratch_origin("identity-unknown-via");
    assert_eq!(
        consumer
            .stamp_project_id(&origin, &ProjectDeadlineContext::new())
            .await
            .unwrap(),
        ProjectStampOutcome::Resolved {
            project_id: "pj-resolve-root".into(),
            via: ProjectResolveVia::Implicit
        }
    );
    assert_eq!(
        consumer
            .revalidate_project_id(
                "pj-resolve-root",
                Some(&origin),
                &ProjectDeadlineContext::new()
            )
            .await,
        ProjectRevalidationOutcome::Confirmed {
            project_id: "pj-resolve-root".into(),
            via: ProjectResolveVia::Implicit
        }
    );
}

#[tokio::test]
async fn identity_unknown_vocabulary_keeps_safe_policy_and_all_local_roots() {
    let mut samples = identity_unknown_samples();
    // Isolate the remaining unknown vocabulary from provenance's implicit policy.
    samples["resolve"]["result"]["via"] = json!("root");
    let first = samples["resolve"]["result"]["rootRecords"][0].clone();
    let mut second = first.clone();
    second["root"] = json!("/fixture/second-checkout");
    samples["resolve"]["result"]["rootRecords"] = json!([first, second]);
    let (consumer, registry, _) = scripted_consumer(
        ScriptedResolve::Answers(samples["resolve"].clone()),
        Ok(RegistryCatalogAnswer::Registered),
    );
    let ProjectAdmission::Resolved { scope, .. } = consumer.resolve_admission("/query", None).await
    else {
        panic!("unknown root vocabulary must decode");
    };
    assert_eq!(scope.binding_status, Some(BindingStatus::Unknown));
    assert!(scope.is_multi_root());
    let records = scope.root_records.unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].root, "/fixture/root-checkout");
    assert_eq!(records[1].root, "/fixture/second-checkout");
    assert!(records.iter().all(
        |record| record.identity == Some(RootIdentity::Unknown) && !record.has_bound_approval()
    ));
    assert_eq!(
        records[0].incarnation.as_ref().unwrap().kind,
        "future-incarnation"
    );
    assert_eq!(
        records[0].approval.as_ref().unwrap().state,
        "future-approval"
    );
    samples["enumerate"]["result"]["projects"][0]["rootRecords"] =
        samples["resolve"]["result"]["rootRecords"].clone();
    for record in samples["enumerate"]["result"]["projects"][0]["rootRecords"]
        .as_array_mut()
        .unwrap()
    {
        record["rootKey"]["kind"] = json!("remote");
    }
    *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(samples["enumerate"].clone());
    let census = consumer.enumerate().await.unwrap();
    assert_eq!(census.projects[0].ref_kind, "future-reference");
    assert!(census.projects[0].is_multi_root());
    assert_eq!(census.projects[0].root_records.as_ref().unwrap(), &records);
    *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(samples["refusal"].clone());
    assert_eq!(
        consumer.resolve_admission("/query", None).await,
        ProjectAdmission::Unavailable {
            cause: UnavailableCause::AuthorityError
        }
    );
    assert_eq!(
        consumer.enumerate().await,
        Err(UnavailableCause::AuthorityError)
    );
}

#[tokio::test]
async fn identity_malformed_replies_are_unavailable_and_logged_once() {
    let base = identity_presence_sample();
    let mut malformed = vec![json!({"result":null})];
    for key in ["gone", "generation", "incarnation"] {
        let mut reply = base.clone();
        reply["result"].as_object_mut().unwrap().remove(key);
        malformed.push(reply);
    }
    let mut null_records = base.clone();
    null_records["result"]["rootRecords"] = Value::Null;
    malformed.push(null_records);
    let mut partial_record = base;
    partial_record["result"]["rootRecords"] = json!([{"root":"/query", "remotes":[]}]);
    malformed.push(partial_record);
    for reply in malformed {
        let (consumer, _, lines) = scripted_consumer(
            ScriptedResolve::Answers(reply),
            Ok(RegistryCatalogAnswer::Registered),
        );
        for _ in 0..2 {
            assert_eq!(
                consumer.resolve_admission("/query", None).await,
                ProjectAdmission::Unavailable {
                    cause: UnavailableCause::Decode
                }
            );
        }
        assert_eq!(consumer.resolve("/query").await, None);
        let logs = lines.lock().unwrap();
        let decode_lines: Vec<_> = logs
            .iter()
            .filter(|line| line.contains("unavailable: decode:"))
            .collect();
        assert_eq!(decode_lines.len(), 1);
        assert!(decode_lines[0].contains("did not match any variant"));
    }
    let mut reply = identity_handler_cases("enumerate")[0]["reply"].clone();
    reply["result"]
        .as_object_mut()
        .unwrap()
        .remove("incarnation");
    let (consumer, _, _) = scripted_consumer(
        ScriptedResolve::Answers(reply),
        Ok(RegistryCatalogAnswer::Registered),
    );
    assert_eq!(consumer.enumerate().await, Err(UnavailableCause::Decode));
}

#[test]
fn identity_presence_preserves_core_meaning() {
    let scope_of = |value| match decode_resolve_envelope(value).unwrap() {
        ResolveClassification::Project { scope, .. } => scope,
    };
    let base = identity_presence_sample();
    let missing = scope_of(base.clone());
    assert_eq!(missing.matched_root, None);
    assert_eq!(missing.source_root, None);
    assert_eq!(missing.root_records, None);
    assert_eq!(missing.binding_status, None);
    let mut present = base.clone();
    present["result"]["matchedRoot"] = Value::Null;
    present["result"]["sourceRoot"] = Value::Null;
    present["result"]["bindingStatus"] = Value::Null;
    present["result"]["rootRecords"] = json!([]);
    let nulls = scope_of(present.clone());
    assert_eq!(nulls.matched_root, None);
    assert_eq!(nulls.source_root, None);
    assert_eq!(nulls.binding_status, None);
    assert_eq!(nulls.root_records, Some(vec![]));
    assert_eq!(
        ProjectAdmission::from(decode_resolve_envelope(present.clone())),
        ProjectAdmission::NotAProject
    );
    present["result"]["matchedRoot"] = json!("/matched");
    present["result"]["sourceRoot"] = json!("/source");
    present["result"]["bindingStatus"] = json!("active");
    let values = scope_of(present);
    assert_eq!(values.matched_root.as_deref(), Some("/matched"));
    assert_eq!(values.source_root.as_deref(), Some("/source"));
    assert_eq!(values.binding_status, Some(BindingStatus::Active));
}

#[tokio::test]
async fn identity_unknown_keys_are_ignored_at_core_call_sites() {
    let samples: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/project-identity-forward-compatibility/unknown-keys.json"
    ))
    .unwrap();
    let (consumer, registry, _) = scripted_consumer(
        ScriptedResolve::Answers(samples["resolve"].clone()),
        Ok(RegistryCatalogAnswer::Registered),
    );
    assert_eq!(
        consumer.resolve("/query").await.unwrap().project_id,
        "pj-resolve-root"
    );
    *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(samples["enumerate"].clone());
    assert_eq!(consumer.enumerate().await.unwrap().projects.len(), 2);
}

#[tokio::test]
async fn identity_real_root_record_replies_preserve_admission_facts() {
    use sha2::{Digest, Sha256};
    let bytes = include_str!("../../../test-vectors/project-resolve-v1/resolve-root-records.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes.as_bytes())),
        "5eed8037c03eacca74ed64e7701c849af6e0a394f2743ba31bc7958eeaa5af89"
    );
    let cases: Vec<Value> = serde_json::from_str(bytes).unwrap();
    assert_eq!(cases.len(), 5);
    let expected = [
        (RootIdentity::Unbound, false, None, 2),
        (RootIdentity::Unbound, false, None, 0),
        (RootIdentity::Bound, true, Some(4), 2),
        (RootIdentity::Replaced, false, None, 2),
        (RootIdentity::Retired, false, None, 2),
    ];
    for (index, (case, (identity, approved, sequence, remotes))) in
        cases.into_iter().zip(expected).enumerate()
    {
        let query = case["request"]["params"]["canonicalRoot"].as_str().unwrap();
        let (consumer, registry, _) = scripted_consumer(
            ScriptedResolve::Answers(case["reply"].clone()),
            Ok(RegistryCatalogAnswer::Registered),
        );
        let ProjectAdmission::Resolved {
            project_id,
            via,
            gone,
            scope,
            ..
        } = consumer.resolve_admission(query, None).await
        else {
            panic!("real root-record case {index} must remain readable");
        };
        assert_eq!(
            project_id,
            if index == 1 {
                "pj-unreadable-root"
            } else {
                "pj-remotes-root"
            }
        );
        assert_eq!(gone, Some(false));
        assert_eq!(
            via,
            if index == 4 {
                ProjectResolveVia::Containment
            } else {
                ProjectResolveVia::Registered
            }
        );
        assert_eq!(scope.matched_root.as_deref(), Some(query));
        assert_eq!(
            scope.source_root.as_deref(),
            if index == 4 {
                Some("/fixture/remotes-checkout")
            } else {
                None
            }
        );
        assert_eq!(scope.binding_status, None);
        assert!(!scope.is_multi_root());
        let records = scope.root_records.unwrap();
        assert_eq!(records.len(), 1);
        let record = &records[0];
        assert_eq!(record.root, query);
        assert_eq!(record.identity, Some(identity));
        assert_eq!(record.has_bound_approval(), approved);
        assert_eq!(record.approval.as_ref().unwrap().journal_seq, sequence);
        assert_eq!(record.remotes.len(), remotes);
        if remotes != 0 {
            assert_eq!(record.remotes[0].name, "origin");
            assert_eq!(record.remotes[0].owner, "example-org");
            assert_eq!(record.remotes[1].name, "upstream");
            assert_eq!(record.remotes[1].owner, "example-upstream");
        }
        assert_eq!(registry.bodies.lock().unwrap()[0], case["request"]);
    }
}

#[tokio::test]
async fn identity_real_root_record_replies_keep_gated_launch_policy() {
    use crate::task_lifecycle::launch_admission::{admit, read_checkout_identity, tests::Fixture};
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../test-vectors/project-resolve-v1/resolve-root-records.json"
    ))
    .unwrap();
    for (index, case) in cases.iter().enumerate() {
        let fixture = Fixture::new();
        let query = if index == 4 {
            &fixture.second
        } else {
            &fixture.home
        };
        let mut reply = case["reply"].clone();
        // Wire replay above uses the exact captured bytes. Policy replay moves
        // paths and the checkout token to real Git fixtures so disk identity,
        // not the captured path spelling, decides admission.
        reply["result"]["canonicalRoot"] = json!(query);
        reply["result"]["matchedRoot"] = json!(query);
        reply["result"]["rootRecords"][0]["root"] = json!(query);
        let local_token = read_checkout_identity(query).unwrap().1;
        if index == 2 {
            reply["result"]["rootRecords"][0]["incarnation"]["value"] =
                json!(local_token.value.clone());
        }
        let mut replies = HashMap::new();
        if index == 4 {
            reply["result"]["sourceRoot"] = json!(fixture.home);
            let mut source = cases[0]["reply"].clone();
            source["result"]["canonicalRoot"] = json!(fixture.home);
            source["result"]["matchedRoot"] = json!(fixture.home);
            source["result"]["rootRecords"][0]["root"] = json!(fixture.home);
            replies.insert(fixture.home.clone(), source);
        }
        replies.insert(query.clone(), reply);
        let (consumer, _, _) = scripted_consumer(
            ScriptedResolve::AnswersByRoot(replies),
            Ok(RegistryCatalogAnswer::Registered),
        );
        let shared = SharedProjectsConsumer::new(Arc::new(consumer));
        let result = admit(&shared, query, None, true, false, None, true).await;
        if index == 2 {
            let admitted = result.expect("bound approved root admits").unwrap();
            assert!(admitted.gated);
            let binding = admitted.binding.unwrap();
            assert_eq!(binding.project_id, "pj-remotes-root");
            assert_eq!(binding.root, *query);
            assert_eq!(binding.incarnation, local_token);
            assert_eq!(
                binding.registration_epoch,
                "00000000000000000000000000000001"
            );
        } else {
            let error = result.expect_err("unapproved roots cannot satisfy the gate");
            assert!(error.contains("root_not_approved"), "case {index}: {error}");
            let identity = if index == 3 { "replaced" } else { "unbound" };
            assert!(error.contains(identity), "case {index}: {error}");
            // A retired containment child has no inherited binding. Its source
            // root is re-resolved and must satisfy approval independently.
            if index == 4 {
                assert!(error.contains(&fixture.home), "{error}");
            }
        }
    }
}
