//! Provider-authored guides are visible only through the Fonso's own program plan.

use std::path::Path;

use prefrontal_base::{codemode_scope, knowhow::Skill};

use crate::{fetch_plan, manager_runtime::ManagerRuntime};

pub async fn skills(manager: &ManagerRuntime, agent: &str, id: Option<&str>) -> Vec<Skill> {
    let Some((scope, root, selection)) = plan(manager, agent) else {
        return Vec::new();
    };
    let assigned = manager.store.mail_tool_modules(agent).unwrap_or_default();
    let machine = manager.store.get_local_machine_binding().ok().flatten();
    let preflighter = fetch_plan::production::head_preflighter(
        manager.connection_file(),
        machine.as_ref().map_or("", |machine| &machine.machine_id),
        scope,
    );
    let skills = futures_util::future::join_all(
        selection
            .mail
            .iter()
            .filter(|(module, _)| assigned.contains(*module))
            .filter_map(|(module, tool)| {
                let guide_id = fetch_plan::mail::guide_id(module);
                id.is_none_or(|id| id == guide_id)
                    .then_some((guide_id, module, tool))
            })
            .map(|(id, module, tool)| {
                let (preflighter, root) = (&preflighter, &root);
                async move {
                    let guide =
                        fetch_plan::mail::guide_manifest(preflighter, root, module, tool).await?;
                    let body = guide.compose(|tag| tag == fetch_plan::mail::CAPABILITY);
                    (!body.is_empty()).then(|| {
                        (
                            module,
                            tool,
                            Skill {
                                id,
                                name: None,
                                title: guide.title.unwrap_or_else(|| tool.clone()),
                                oneliner: guide.summary.unwrap_or_default(),
                                keywords: vec![tool.clone(), fetch_plan::mail::CAPABILITY.into()],
                                body,
                                source: prefrontal_base::knowhow::tool_skills::SOURCE.into(),
                                root: Default::default(),
                            },
                        )
                    })
                }
            }),
    )
    .await;
    // A provider can answer after the Fonso's plan or residence changed.
    let Some((_, _, latest)) = plan(manager, agent) else {
        return Vec::new();
    };
    let assigned = manager.store.mail_tool_modules(agent).unwrap_or_default();
    skills
        .into_iter()
        .flatten()
        .filter_map(|(module, tool, skill)| {
            (assigned.contains(module) && latest.mail.get(module) == Some(tool)).then_some(skill)
        })
        .collect()
}

fn plan(
    manager: &ManagerRuntime,
    agent: &str,
) -> Option<(
    crate::flow_relay::HeadScope,
    std::path::PathBuf,
    fetch_plan::head_selection::HeadSelection,
)> {
    let scope = codemode_scope::head_preflight_scope(&manager.store, agent).ok()?;
    let binding = manager.store.runner_head_binding(agent).ok()??;
    let followed =
        codemode_scope::head_run_plan(&manager.store, agent, &scope.harness, &scope.session_id)
            .ok()??;
    let selection = fetch_plan::head_selection::HeadSelection::from_plan(&followed).ok()??;
    (!selection.mail.is_empty()).then(|| {
        (
            scope,
            Path::new(&binding.project_root).to_owned(),
            selection,
        )
    })
}
