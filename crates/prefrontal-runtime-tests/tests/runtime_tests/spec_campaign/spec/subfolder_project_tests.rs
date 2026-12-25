    // A project whose folder is a subfolder of its repository, included into spec.rs.
    // Workers' checkouts are cut from the top, so plans and briefs name files from there.

    fn subfolder_project(top: &Path) -> PathBuf {
        crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(top);
        let project = top.join("services/api");
        std::fs::create_dir_all(project.join("src")).unwrap();
        std::fs::write(project.join("src/app.py"), "pass\n").unwrap();
        campaign_root_git(top, &["add", "."]);
        campaign_root_git(top, &["commit", "-qm", "project"]);
        project
    }

    #[tokio::test]
    async fn a_subfolder_project_starts_its_slices_with_the_reviewed_spec() {
        let rt = new_project_runtime();
        for (id, integration_ref) in [("ct_subfolder_default", None), ("ct_subfolder_named", Some("main"))] {
            let top = rt.core_ctx.project_root.join(id);
            let project = subfolder_project(&top);
            // Keep the fixture from making the subfolder a repository of its own.
            let marker = project.join(".git");
            std::fs::write(&marker, format!("gitdir: {}\n", top.join(".git").display())).unwrap();
            let slices = seed_spec_dispatch_campaign(&rt, id, &project, 2);
            std::fs::remove_file(&marker).unwrap();
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute("UPDATE campaign SET integration_ref=?2 WHERE campaign_id=?1", rusqlite::params![id, integration_ref]).unwrap();
            conn.execute("UPDATE work_items SET file_fence_json='[\"services/api/src/app.py\"]',acceptance_criteria='Change services/api/src/app.py.' WHERE id=?1", [&slices[0]]).unwrap();
            drop(conn);
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap();
            for slice in &slices {
                let asks = AskStore::list_pending_parent_asks_for_task(rt.store.as_ref(), slice).unwrap();
                assert!(asks.is_empty(), "{slice}: {}", asks[0].question);
            }
            assert_eq!(claimed_slice_ids(&rt, &slices), slices, "{id}");
            // A worker's checkout copies the reviewed spec from the top of the repository.
            let spec = prefrontal_campaign::spec::runtime::folded_spec_relative_path(id);
            assert!(top.join(&spec).is_file(), "{id}: {spec} at the top");
            assert!(!project.join(&spec).exists(), "{id}: {spec} in the project's folder");
            let payload: Value = serde_json::from_str(&rt.store.list_dispatch_attempts(&slices[0], 1).unwrap().remove(0).launch_payload_json).unwrap();
            assert!(prefrontal_process::paths_equal(Path::new(payload["directory"].as_str().unwrap()), &project), "launches keep the project's folder: {payload}");
            assert!(payload["targetRoot"].is_null(), "{payload}");
        }
    }

    /// Mint reads the plan's fences from the top of the repository too.
    #[tokio::test]
    async fn a_subfolder_project_mints_a_plan_that_fences_a_glob() {
        let rt = runtime();
        let id = "ct_subfolder_mint";
        let project = subfolder_project(&rt.core_ctx.project_root.join("subfolder-mint"));
        create_test_campaign(&rt, id, now_ms());
        let plan = json!({"schema":1,"declared_slice_count":1,"shared_serialized_paths":[],"slices":[{
            "id":"api","acceptance_criteria":["The api passes."],"dependencies":[],"file_fence":["services/api/src/*.py"]
        }]});
        let document = json!({"schema":1,"sections":{"design":"Change services/api/src/app.py."}});
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET consult_kind='spec',phase='mint',round=-1,phase_epoch=4,caller_directory=?2 WHERE consult_id=?1",
            rusqlite::params![id, project.to_string_lossy()]).unwrap();
        conn.execute("UPDATE campaign SET phase='mint',round_cursor=-1,phase_epoch=4,spec_rounds_used=1,slice_plan_json=?2,spec_document_json=?3 WHERE campaign_id=?1",
            rusqlite::params![id, plan.to_string(), document.to_string()]).unwrap();
        drop(conn);
        authorize_test_spec_mint(&rt, id, now_ms());
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(rt.campaign.spec_drive_mint_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap());
        assert!(!rt.store.list_campaign_items(id).unwrap().is_empty());
    }
