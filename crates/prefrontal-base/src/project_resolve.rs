//! Project admission for extensions before they have a transcript to register.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::projects_consumer::ProjectsConsumer;

pub const OP_RESOLVE: &str = "project.resolve";
pub fn handles(method: &str) -> bool {
    method == OP_RESOLVE
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProjectResolution {
    pub registered: bool,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
    /// Canonical root of the project's workspace as the authority reports it;
    /// `None` when there is no workspace, no root, or an older authority.
    /// Kept off the `project.resolve` wire: the Pi host checks that reply's
    /// exact key set, and hosts need no root (core serves the workspace prompt).
    #[serde(default, skip_serializing)]
    pub workspace_root: Option<String>,
    pub canonical_root: String,
}

pub async fn resolve(
    consumer: &dyn ProjectsConsumer,
    root: &str,
) -> Result<ProjectResolution, String> {
    let canonical = std::fs::canonicalize(root)
        .map_err(|error| format!("canonicalize project root: {error}"))?;
    let query = crate::projects_consumer::canonical_query_for_origin(Path::new(&canonical))
        .map_err(|error| format!("project query: {error:?}"))?;
    // The legacy Option result cannot distinguish an unavailable authority from
    // no result, so a missing result is reported as an unavailable authority.
    // A returned result is unregistered when the registry gave it implicit
    // provenance ([`ProjectsResolveResult::is_implicit`]).
    let result = consumer
        .resolve(&query)
        .await
        .ok_or_else(|| "project authority unavailable".to_string())?;
    // Every resolve answer is authoritative for this project's workspace root,
    // so the persona workspace-prompt index learns it here as well as from the
    // periodic enumeration.
    crate::persona::workspace_prompt::observe_project_workspace_root(
        &result.project_id,
        result.workspace_root.as_deref(),
    );
    crate::persona::workspace_prompt::observe_project_directory(&result.project_id, &canonical);
    Ok(ProjectResolution {
        registered: !result.is_implicit(),
        project_id: Some(result.project_id),
        workspace_id: result.workspace_id,
        workspace_root: result.workspace_root,
        canonical_root: canonical.to_string_lossy().into_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projects_consumer::ProjectsResolveResult;
    use std::{future::Future, pin::Pin};
    struct Authority(Option<ProjectsResolveResult>);
    impl ProjectsConsumer for Authority {
        fn resolve<'a>(
            &'a self,
            _: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async { self.0.clone() })
        }

        fn is_connected(&self) -> bool {
            self.0.is_some()
        }
    }
    #[tokio::test]
    async fn project_resolution_distinguishes_implicit_registered_and_unavailable() {
        let root = std::env::current_dir().unwrap();
        for (id, workspace, registered) in [
            ("pj-implicit1-test", None, false),
            ("pj-registered", Some("workspace-1".to_string()), true),
        ] {
            let reply = resolve(
                &Authority(Some(ProjectsResolveResult {
                    project_id: id.into(),
                    workspace_id: workspace.clone(),
                    via: None,
                    generation: None,
                    workspace_root: None,
                    implicit: None,
                })),
                root.to_str().unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(reply.registered, registered);
            assert_eq!(reply.project_id.as_deref(), Some(id));
            assert_eq!(reply.workspace_id, workspace);
            assert_eq!(
                reply.canonical_root,
                root.canonicalize().unwrap().to_string_lossy()
            );
        }
        assert!(resolve(&Authority(None), root.to_str().unwrap())
            .await
            .is_err());
        assert!(handles(OP_RESOLVE));
    }
}
