    // Consults in a repository without a commit, included into spec.rs.

    /// Before its first commit a repository has nothing to pin evidence at. A consult
    /// there works as in a folder without Git, also when its files aren't committed.
    #[tokio::test]
    async fn a_consult_works_before_the_first_commit_as_it_does_without_git() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        rt.core_ctx.projects_consumer.store(Arc::new(crate::task_lifecycle::launch_admission::tests::SingleRootAuthority));
        for (name, git) in [("plain-consult", false), ("unborn-consult", true)] {
            let folder = f.dir.join(name);
            std::fs::create_dir_all(&folder).unwrap();
            std::fs::write(folder.join("plan.md"), "Two plans.\n").unwrap();
            if git {
                campaign_root_git(&folder, &["init", "-q"]);
            }
            let folder = folder.to_string_lossy().into_owned();
            let fire = |evidence: Value| {
                let params = serde_json::from_value(json!({
                    "prompt": "Which of these two plans is simpler to undo?", "evidence": evidence,
                    "callerKind": "primary", "callerSession": "parent", "callerProviderId": "provider",
                    "callerDirectory": folder, "availableModels": ["mock/classifier", "mock/member"], "subscriptionKeys": []
                })).unwrap();
                rt.campaign.start_athena_request(rt.owned_campaign_ports(), params, "athena.consult")
            };
            let receipt = fire(Value::Null).await.unwrap_or_else(|error| panic!("{name}: {}", error.message));
            let consult = rt.store.get_consult(receipt["consultId"].as_str().unwrap()).unwrap().unwrap();
            assert_eq!(consult.evidence_head_sha.unwrap_or_default(), "", "{name}");
            let dirty = prefrontal_campaign::consult::runtime::consult_uncovered_dirty_paths(&folder, &[], false);
            assert_eq!(dirty, Ok(Vec::new()), "{name}");
            rt.campaign.require_clean_evidence_fire(&folder, &[], false).unwrap();
            // Files the caller asks to attach still need a commit to be read from.
            assert!(fire(json!({"include": ["plan.md"]})).await.is_err(), "{name}");
        }
    }
