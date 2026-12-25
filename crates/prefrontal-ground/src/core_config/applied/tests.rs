use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::json;

use super::fixtures::view;
use super::*;
use crate::projects_consumer::{
    EnumeratedProject, ProjectsConsumer, ProjectsEnumerateResult, ProjectsResolveResult,
    UnavailableCause,
};

type Reply<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A registry with one project, whose folder isn't there any more.
struct Registry {
    folder: Option<PathBuf>,
    lists_read: Arc<AtomicUsize>,
}

impl ProjectsConsumer for Registry {
    fn resolve<'a>(&'a self, _: &'a str) -> Reply<'a, Option<ProjectsResolveResult>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }

    fn enumerate<'a>(&'a self) -> Reply<'a, Result<ProjectsEnumerateResult, UnavailableCause>> {
        Box::pin(async {
            self.lists_read.fetch_add(1, Ordering::SeqCst);
            let folder = self.folder.as_ref().ok_or(UnavailableCause::Transport)?;
            Ok(ProjectsEnumerateResult {
                workspaces: Vec::new(),
                projects: vec![EnumeratedProject {
                    project_id: "p".into(),
                    name: "p".into(),
                    workspace_id: None,
                    roots: vec![folder.display().to_string()],
                    rootless: false,
                    root_records: None,
                    implicit: false,
                    ref_kind: "bound".into(),
                    device_fingerprint: None,
                    last_route_activity_ms: None,
                }],
                generation: 1,
            })
        })
    }
}

fn settings(folder: Option<PathBuf>) -> (AppliedSettings, Arc<AtomicUsize>) {
    let lists_read = Arc::default();
    let settings = AppliedSettings::new();
    settings.publish(view(Some(json!({"session_retention":{"masons":14}})), None));
    let registry = Registry {
        folder,
        lists_read: Arc::clone(&lists_read),
    };
    let _ = settings
        .registry
        .set(SharedProjectsConsumer::new(Arc::new(registry)));
    (settings, lists_read)
}

fn days(settings: Option<Value>) -> Option<u64> {
    settings.map(|settings| settings["session_retention"]["masons"].as_u64().unwrap())
}

#[tokio::test]
async fn a_folder_that_is_gone_goes_by_its_registered_project_or_the_user() {
    let scratch = prefrontal_test_support::ScratchDir::new("settings-missing-folder");
    let gone = |name: &str| scratch.path().join(name);
    let (settings, lists_read) = settings(Some(gone("project")));
    let mut registered = RegisteredRoots::default();
    for folder in ["renamed", "project-two"] {
        let known = settings.delivered(&gone(folder), &mut registered).await;
        assert_eq!(days(known), Some(14), "{folder} belongs to no project");
    }
    for folder in ["project", "project/inside"] {
        let known = settings.delivered(&gone(folder), &mut registered).await;
        assert_eq!(
            days(known),
            None,
            "{folder} waits for its project's settings"
        );
    }
    let project = json!({"session_retention":{"masons":90}});
    settings.publish(view(None, Some(("p", project))));
    for folder in ["project", "project/inside"] {
        let known = settings.delivered(&gone(folder), &mut registered).await;
        assert_eq!(days(known), Some(90), "{folder}");
    }
    assert_eq!(lists_read.load(Ordering::SeqCst), 1, "one list for all");
}

#[tokio::test]
async fn nothing_is_known_about_a_missing_folder_without_the_project_list() {
    let scratch = prefrontal_test_support::ScratchDir::new("settings-missing-no-list");
    let (settings, lists_read) = settings(None);
    let mut registered = RegisteredRoots::default();
    for folder in ["one", "two"] {
        let known = settings
            .delivered(&scratch.path().join(folder), &mut registered)
            .await;
        assert_eq!(days(known), None, "{folder}");
    }
    assert_eq!(lists_read.load(Ordering::SeqCst), 1);
}
