use std::{future::Future, path::PathBuf, pin::Pin};

use prefrontal_core_module::persona::workspace_prompt::workspace_prompt_path;
use prefrontal_core_module::projects_consumer::*;
use prefrontal_test_support::ScratchDir;

pub const DOCUMENT: &str = "---\naudience: [spec, head, athena, mason, oneshot, sidekick]\n---\n\n# Shared guidance\n\nKeep the workspace rules.\n";

pub struct Authority(pub ProjectsEnumerateResult);

impl ProjectsConsumer for Authority {
    fn enumerate<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<ProjectsEnumerateResult, UnavailableCause>> + Send + 'a>>
    {
        Box::pin(async { Ok(self.0.clone()) })
    }

    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

pub struct Fixture {
    pub dir: ScratchDir,
    pub enumeration: ProjectsEnumerateResult,
}

impl Fixture {
    pub fn new() -> Self {
        let dir = ScratchDir::new("workspace-document");
        let mut workspaces = Vec::new();
        for state in ["served", "no_root", "no_file", "refused"] {
            let root = dir.path().join(state);
            std::fs::create_dir_all(&root).unwrap();
            workspaces.push(EnumeratedWorkspace {
                workspace_id: format!("ws_{state}"),
                name: state.into(),
                root: (state != "no_root").then(|| root.to_string_lossy().into_owned()),
            });
            let path = workspace_prompt_path(&root);
            if state == "served" || state == "refused" {
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(
                    path,
                    if state == "served" {
                        DOCUMENT
                    } else {
                        "No front matter.\n"
                    },
                )
                .unwrap();
            }
        }
        Self {
            dir,
            enumeration: ProjectsEnumerateResult {
                workspaces,
                projects: Vec::new(),
                generation: 1,
            },
        }
    }

    pub fn root(&self, state: &str) -> PathBuf {
        self.dir.path().join(state)
    }
}
