use std::path::Path;

use crate::sidekick::lanes::AdmissionRefusal;

/// Render the failed admission check, consulting registry membership only for
/// a roster miss and matching a linked worktree through its primary checkout.
pub(super) fn root_refusal_text(
    root: &Path,
    caller_repository: &Path,
    projects: &[crate::projects_consumer::EnumeratedProject],
    reason: &AdmissionRefusal,
) -> String {
    let (checkout, primary) = match reason {
        AdmissionRefusal::InvalidDirectory => return format!(
            "{} isn't an absolute path to an existing directory.", root.display()
        ),
        AdmissionRefusal::NotCheckout => return format!(
            "{} isn't a git checkout. Every sidekick task, explore and map included, reads only a registered checkout in your workspace, so files outside one (such as a crate in the Cargo registry) can't be read here. Pass the root of the checkout that holds them, or read the file yourself.", root.display()
        ),
        AdmissionRefusal::TooWide => return format!(
            "{} is the filesystem root or the home directory, which a sidekick never reads as a whole.", root.display()
        ),
        AdmissionRefusal::Subdirectory { checkout } => return format!(
            "{} is a folder inside a checkout, not a checkout root; pass the checkout root {} instead.", root.display(), checkout.display()
        ),
        AdmissionRefusal::CheckoutLookupFailed(cause) => return format!(
            "Core couldn't inspect {} just now ({cause}). Nothing was read; try again in a moment.", root.display()
        ),
        AdmissionRefusal::NotInRoster { checkout, primary } => (checkout, primary),
    };
    let same = |left: &Path, right: &Path| {
        left == right
            || matches!((left.canonicalize(), right.canonicalize()), (Ok(l), Ok(r)) if l == r)
    };
    let holding = |path: &Path| {
        projects
            .iter()
            .find(|project| project.roots.iter().any(|r| same(Path::new(r), path)))
    };
    let caller_workspace = holding(caller_repository).and_then(|p| p.workspace_id.clone());
    let base = format!("{} is not a checkout this call may read", root.display());
    let Some(project) = holding(checkout).or_else(|| holding(primary)) else {
        return format!(
            "{base}: it isn't a registered project's checkout or a worktree of one. Register it with `ck projects register`; registration needs the user's approval."
        );
    };
    match (project.workspace_id.as_deref(), caller_workspace.as_deref()) {
        (None, Some(mine)) => format!(
            "{base}: its project {} belongs to no workspace. `ck workspaces assign {} {mine}` adds it to yours.",
            project.name, project.project_id
        ),
        (None, None) => format!("{base}: its project {} belongs to no workspace.", project.name),
        (Some(theirs), mine) if Some(theirs) != mine => format!(
            "{base}: its project {} is in workspace {theirs}, and a sidekick reads only checkouts in the caller's workspace.",
            project.name
        ),
        _ => format!("{base}: its project is registered, but core's list of this workspace's checkouts didn't include it just now. Try again in a moment."),
    }
}

#[cfg(test)]
mod root_refusal_text_tests {
    use super::root_refusal_text;
    use crate::projects_consumer::EnumeratedProject;
    use crate::sidekick::lanes::AdmissionRefusal;
    use std::path::Path;

    fn project(id: &str, name: &str, workspace: Option<&str>, root: &str) -> EnumeratedProject {
        EnumeratedProject {
            rootless: false,
            project_id: id.into(),
            name: name.into(),
            workspace_id: workspace.map(Into::into),
            roots: vec![root.into()],
            root_records: None,
            implicit: false,
            ref_kind: "local".into(),
            device_fingerprint: None,
            last_route_activity_ms: None,
        }
    }

    #[test]
    fn names_why_a_root_was_refused() {
        let projects = [
            project(
                "pj-caller",
                "alfonso-desktop",
                Some("cortexkit"),
                "/w/desktop",
            ),
            // Registered and approved, but in no workspace: the refusal must name
            // the missing workspace rather than treating the project as unknown.
            project("pj-0000000000000102", "gpui-kit", None, "/w/gpui-kit"),
            project("pj-other", "outsider", Some("elsewhere"), "/w/outsider"),
        ];
        let caller = Path::new("/w/desktop");
        let text = |root: &str| {
            let root = Path::new(root);
            root_refusal_text(
                root,
                caller,
                &projects,
                &AdmissionRefusal::NotInRoster {
                    checkout: root.into(),
                    primary: root.into(),
                },
            )
        };
        assert_eq!(
            text("/w/gpui-kit"),
            "/w/gpui-kit is not a checkout this call may read: its project gpui-kit belongs to no workspace. `ck workspaces assign pj-0000000000000102 cortexkit` adds it to yours."
        );
        assert!(text("/w/outsider")
            .ends_with("its project outsider is in workspace elsewhere, and a sidekick reads only checkouts in the caller's workspace."));
        assert!(text("/w/unknown")
            .ends_with("it isn't a registered project's checkout or a worktree of one. Register it with `ck projects register`; registration needs the user's approval."));
        // A root in the caller's own workspace was refused for another reason.
        assert_eq!(
            text("/w/desktop"),
            "/w/desktop is not a checkout this call may read: its project is registered, but core's list of this workspace's checkouts didn't include it just now. Try again in a moment."
        );
    }
}
