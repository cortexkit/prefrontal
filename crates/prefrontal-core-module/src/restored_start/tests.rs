use std::{future::Future, pin::Pin, sync::Mutex};

use prefrontal_base::projects_consumer::{
    self, EnumeratedProject, ExecutionBinding, ProjectAdmission, ProjectResolveVia, ProjectScope,
    ProjectsConsumer, ProjectsEnumerateResult, ProjectsResolveResult, UnavailableCause,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;

use super::*;

type Reply<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Default)]
struct Feed(Mutex<Vec<String>>);

impl ProjectsConsumer for Feed {
    fn resolve<'a>(&'a self, _: &'a str) -> Reply<'a, Option<ProjectsResolveResult>> {
        Box::pin(async { None })
    }

    fn enumerate(&self) -> Reply<'_, Result<ProjectsEnumerateResult, UnavailableCause>> {
        Box::pin(async {
            let roots = self.0.lock().unwrap().clone();
            Ok(ProjectsEnumerateResult {
                generation: if roots.is_empty() { 1 } else { 2 },
                workspaces: vec![],
                projects: vec![EnumeratedProject {
                    project_id: "p".into(),
                    name: "Project".into(),
                    workspace_id: None,
                    roots,
                    rootless: false,
                    root_records: None,
                    implicit: false,
                    ref_kind: "registered".into(),
                    device_fingerprint: None,
                    last_route_activity_ms: None,
                }],
            })
        })
    }

    fn resolve_admission<'a>(
        &'a self,
        root: &'a str,
        _: Option<&'a ExecutionBinding>,
    ) -> Reply<'a, ProjectAdmission> {
        Box::pin(async move {
            assert!(
                self.0.lock().unwrap().iter().any(|known| known == root),
                "the old path was sent to Agents and Projects: {root}"
            );
            ProjectAdmission::Resolved { project_id:"p".into(), via:ProjectResolveVia::Registered, gone:Some(false), workspace_root:None,
                scope:ProjectScope { matched_root:Some(root.into()), roots:vec![root.into()],
                    root_records:Some(vec![prefrontal_base::task_lifecycle::launch_admission::tests::fixture_root_record(root.into(),true)]),
                    ..Default::default() } }
        })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn restored_folders_wait_for_a_later_project_feed_but_not_for_the_marker() {
    let temp = prefrontal_test_support::ScratchDir::new("restored-folders");
    let data = temp.path().canonicalize().unwrap();
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "restored-folders",
            data.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let quick = Service::new(Arc::clone(&store));
    let old = data.join("home/old/project");
    let old = old.to_str().unwrap();
    for (id, session) in [
        ("own-head", "own-session"),
        ("project-head", "project-session"),
    ] {
        store
            .register_inbox_test_head(id, "broca", session)
            .unwrap();
        store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: id.into(),
                    runner_module: "broca".into(),
                    harness: "broca".into(),
                    native_session: session.into(),
                    project_root: old.into(),
                    model: json!({}),
                    plan: json!({}),
                    plan_identity: "plan".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                1,
            )
            .unwrap();
    }
    store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE agent_identity_replica_agent SET role='assistant',project_id=NULL WHERE agent_id='own-head'", [])?;
        conn.execute("UPDATE agent_identity_replica_agent SET project_id='p' WHERE agent_id='project-head'", [])?;
        conn.execute("UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.project_root',?1)", [old])?;
        conn.execute("INSERT INTO module_config VALUES
          ('restored',?1,2),('restore_head_folder:own-head','{\"project\":null,\"last_name\":null}',2),
          ('restore_head_folder:project-head','{\"project\":\"p\",\"last_name\":\"project\"}',2)",
          [json!({"run":"folder-test","old_name":"Old","old_machine_id":"old","copied_at_ms":1,
                  "restored_at_ms":2,"this_computer":false,"done":["machine","residence"]}).to_string()])?;
        Ok(())
    }).unwrap();
    store.reconcile_session_scopes(3, 60_000).unwrap();
    let scope = || {
        store
            .session_scope_for_agent("project-head")
            .unwrap()
            .unwrap()
    };
    let initial = scope();
    store.set_entorhinal_residence_current(true);
    let feed = Arc::new(Feed::default());
    let projects = SharedProjectsConsumer::new(feed.clone());
    projects_consumer::refresh_agent_placement(&store, &projects)
        .await
        .unwrap();
    assert!(refresh(&store, &projects, &quick).await.unwrap());
    let marker = store.restored_marker().unwrap().unwrap();
    assert!(marker.is_done(RestoreStep::Folders));
    assert!(!marker.is_done(RestoreStep::Chats));
    assert!(store
        .restored_head_waits_for_folder("project-head")
        .unwrap());
    assert!(data.join("agents/own-head/workspace").is_dir());
    assert!(!Path::new(old).exists());

    let first = data.join("aaa");
    let same_name = data.join("new/project");
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&same_name).unwrap();
    *feed.0.lock().unwrap() = vec![
        first.to_string_lossy().into(),
        same_name.to_string_lossy().into(),
    ];
    projects_consumer::refresh_agent_placement(&store, &projects)
        .await
        .unwrap();
    assert!(!refresh(&store, &projects, &quick).await.unwrap());
    let current = scope();
    assert_eq!(current.scope_ref, initial.scope_ref);
    // The runner's store may know a later epoch than the one that was restored here, so the
    // new one is the time in seconds, far above any epoch that was reached by counting.
    assert!(current.scope_epoch > initial.scope_epoch + 1_000_000_000);
    let root = same_name.to_str().unwrap();
    assert_eq!(
        store
            .runner_head_binding("project-head")
            .unwrap()
            .unwrap()
            .project_root,
        root
    );
    let residence = store
        .get_agent_row("project-head")
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&residence.address_json).unwrap()["project_root"],
        root
    );
    assert!(!Path::new(old).exists());
}
