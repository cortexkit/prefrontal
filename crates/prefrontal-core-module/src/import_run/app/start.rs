use std::cmp::Reverse;
use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};

use prefrontal_base::import_run::{AvatarInput, Sources};
use prefrontal_base::persona::catalog::loader::head_persona_package;
use prefrontal_core_module::projects_consumer::{EnumeratedProject, ProjectsEnumerateResult};
use prefrontal_core_store::agent_registry::validate_agent_tag;
use prefrontal_core_store::import_run::{FrozenPick, FrozenProject, ImportChat, NewImportRun};
use serde::{Deserialize, Serialize};

use super::{parse, store_reply, Ops, Refusal, Reply, Value};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Start {
    request_key: String,
    projects: Vec<Project>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Project {
    project_id: String,
    head: Option<Pick>,
    #[serde(default)]
    hires: Vec<Pick>,
    #[serde(default)]
    old_projects: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pick {
    chat: Chat,
    name: String,
    tag: String,
    model: Model,
    persona: Option<String>,
    avatar: Option<AvatarInput>,
    folder: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Chat {
    harness: Harness,
    session: String,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Harness {
    #[serde(rename = "opencode2")]
    OpenCode2,
    Pi,
    OhMyPi,
}

impl Chat {
    fn stored(&self) -> ImportChat {
        ImportChat {
            harness: match self.harness {
                Harness::OpenCode2 => "opencode2",
                Harness::Pi => "pi",
                Harness::OhMyPi => "oh-my-pi",
            }
            .into(),
            session: self.session.clone(),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Model {
    provider: String,
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    variant: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    service_tier: Option<cortexkit_role_llm_runner::service_tier::ServiceTier>,
}

fn canonical_folder(path: &str) -> Option<PathBuf> {
    let path = Path::new(path);
    if !path.is_absolute() {
        return None;
    }
    let canonical = path.canonicalize().ok()?;
    canonical.is_dir().then_some(canonical)
}

fn mint(sources: &dyn Sources, prefix: &str) -> String {
    let mut bytes = [0; 16];
    sources.fill_random(&mut bytes);
    format!("{prefix}{:032x}", u128::from_be_bytes(bytes))
}

struct ValidPick {
    pick: FrozenPick,
    canonical: PathBuf,
}

impl Pick {
    fn validate(self, sources: &dyn Sources) -> Reply<ValidPick> {
        if self.persona.as_deref().is_some_and(|id| {
            !matches!(id, "base" | "swe-head" | "alfonso" | "alfonso-say")
                && !(id.starts_with('@') && id.contains('/'))
        }) {
            return Err(Refusal::invalid());
        }
        let persona = head_persona_package(self.persona.as_deref()).to_owned();
        if self.chat.session.trim().is_empty()
            || self.model.provider.trim().is_empty()
            || self.model.model.trim().is_empty()
            || self
                .model
                .variant
                .as_ref()
                .is_some_and(|s| s.trim().is_empty())
        {
            return Err(Refusal::invalid());
        }
        let tag = validate_agent_tag(&self.tag).map_err(|_| Refusal::invalid())?;
        let canonical = canonical_folder(&self.folder).ok_or_else(Refusal::invalid)?;
        let avatar = self
            .avatar
            .map(|avatar| avatar.freeze(sources).map_err(|_| Refusal::invalid()))
            .transpose()?;
        Ok(ValidPick {
            pick: FrozenPick {
                row_id: mint(sources, "row-"),
                chat: self.chat.stored(),
                name: self.name,
                tag,
                model: serde_json::to_value(self.model).expect("import models serialize"),
                persona,
                avatar,
                folder: self.folder,
                project_root: String::new(),
            },
            canonical,
        })
    }
}

type ValidProject = (String, Option<ValidPick>, Vec<ValidPick>, Vec<String>);

fn validate(input: Start, sources: &dyn Sources) -> Reply<Vec<ValidProject>> {
    if input.projects.is_empty() {
        return Err(Refusal::invalid());
    }
    if input
        .projects
        .iter()
        .any(|p| p.head.is_none() && !p.hires.is_empty())
    {
        return Err(Refusal(
            "invalid_params",
            serde_json::json!({"field": "hires"}),
        ));
    }
    const MOST_CHATS: usize = 50;
    const MOST_HIRES_PER_PROJECT: usize = 20;
    let most = if input
        .projects
        .iter()
        .map(|p| usize::from(p.head.is_some()) + p.hires.len())
        .sum::<usize>()
        > MOST_CHATS
    {
        Some(MOST_CHATS)
    } else if input
        .projects
        .iter()
        .any(|p| p.hires.len() > MOST_HIRES_PER_PROJECT)
    {
        Some(MOST_HIRES_PER_PROJECT)
    } else {
        None
    };
    if let Some(most) = most {
        return Err(Refusal("too_many_chats", serde_json::json!({"most": most})));
    }
    let mut ids = HashSet::new();
    let mut chats = HashSet::new();
    let mut old_projects = HashSet::new();
    for project in &input.projects {
        if project.project_id.trim().is_empty() || !ids.insert(project.project_id.as_str()) {
            return Err(Refusal::invalid());
        }
        if project.old_projects.len() > 200
            || project.old_projects.iter().any(|id| {
                id.trim().is_empty() || id.len() > 512 || !old_projects.insert(id.as_str())
            })
        {
            return Err(Refusal(
                "invalid_params",
                serde_json::json!({"field": "oldProjects"}),
            ));
        }
        for pick in project.head.iter().chain(&project.hires) {
            let chat = pick.chat.stored();
            if !chats.insert((chat.harness, chat.session)) {
                return Err(Refusal::invalid());
            }
        }
    }
    input
        .projects
        .into_iter()
        .map(|project| {
            let head = project
                .head
                .map(|pick| pick.validate(sources))
                .transpose()?;
            let hires = project
                .hires
                .into_iter()
                .map(|pick| pick.validate(sources))
                .collect::<Reply<_>>()?;
            Ok((project.project_id, head, hires, project.old_projects))
        })
        .collect()
}

fn freeze_project(
    (project_id, head, hires, old_projects): ValidProject,
    census: &[EnumeratedProject],
    sources: &dyn Sources,
) -> Reply<FrozenProject> {
    let project = census.iter().find(|p| p.project_id == project_id);
    let (workspace_id, roots) = project
        .and_then(|p| Some((p.workspace_id.as_ref()?, &p.roots)))
        .filter(|(workspace, roots)| !workspace.is_empty() && !roots.is_empty())
        .ok_or_else(|| {
            Refusal(
                "project_not_found",
                serde_json::json!({"projectId": project_id}),
            )
        })?;
    let canonical_roots = roots
        .iter()
        .filter_map(|root| Some((canonical_folder(root)?, root)))
        .collect::<Vec<_>>();
    let place = |ValidPick {
                     mut pick,
                     canonical,
                 }: ValidPick| {
        let (_, spelling) = canonical_roots
            .iter()
            .filter(|(root, _)| canonical.starts_with(root))
            .min_by_key(|(root, _)| Reverse(root.components().count()))
            .ok_or_else(Refusal::invalid)?;
        pick.project_root = (*spelling).clone();
        Ok(pick)
    };
    Ok(FrozenProject {
        row_id: mint(sources, "row-"),
        project_id,
        workspace_id: workspace_id.clone(),
        roots: roots.clone(),
        old_projects,
        head: head.map(place).transpose()?,
        hires: hires.into_iter().map(place).collect::<Reply<_>>()?,
    })
}

impl Ops<'_> {
    pub(super) async fn start<E>(
        &self,
        mut params: Value,
        projects: impl Future<Output = Result<ProjectsEnumerateResult, E>>,
    ) -> Reply<Value> {
        // Treat object member order as immaterial while keeping array order and
        // all submitted values (before defaulting or resolution) in the digest.
        params.sort_all_objects();
        let key = params
            .get("requestKey")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(Refusal::invalid)?;
        let digest = blake3::hash(&serde_json::to_vec(&params).expect("JSON values serialize"))
            .to_hex()
            .to_string();
        // A replay must not canonicalize a folder again or depend on the registry being up.
        let first = store_reply(self.store.preflight_import_start(key, &digest, &[], &[]));
        match first {
            Ok(Some(id)) => return Ok(serde_json::json!({"importId": id})),
            Err(error) if error.0 == "request_key_conflict" => return Err(error),
            _ => {}
        }
        let input: Start = parse(params)?;
        let key = input.request_key.clone();
        let picks = validate(input, self.sources)?;
        let _ = first?;
        let head_projects = picks
            .iter()
            .filter(|(_, head, ..)| head.is_some())
            .map(|(id, ..)| id.as_str())
            .collect::<Vec<_>>();
        let chats = picks
            .iter()
            .flat_map(|(_, head, hires, _)| head.iter().chain(hires))
            .map(|pick| &pick.pick.chat)
            .collect::<Vec<_>>();
        if let Some(id) =
            store_reply(
                self.store
                    .preflight_import_start(&key, &digest, &head_projects, &chats),
            )?
        {
            return Ok(serde_json::json!({"importId": id}));
        }
        let census = projects
            .await
            .map_err(|_| Refusal::new("projects_unavailable"))?;
        let projects = picks
            .into_iter()
            .map(|p| freeze_project(p, &census.projects, self.sources))
            .collect::<Reply<_>>()?;
        let run = NewImportRun {
            import_id: mint(self.sources, "import-"),
            request_key: key,
            body_digest: digest,
            projects,
            started_at_ms: self.sources.now_ms(),
        };
        let id = store_reply(self.store.start_import_run(&run))?;
        if id == run.import_id {
            (self.kick)();
        }
        Ok(serde_json::json!({"importId": id}))
    }
}
