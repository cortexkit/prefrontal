use std::path::PathBuf;

use prefrontal_core_store::{
    agent_identity_replica::read_agent_project_information, attribution::unwrap_broca_session,
    resolve_live_agent_by_session_sql,
};
use rusqlite::{Connection, OptionalExtension};

use crate::{project_information::working_or_single_root, worktree::TaskWorktree};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Scope {
    Disk(PathBuf),
    Installed,
    Unresolved,
}

pub(super) fn for_session(store: &Connection, session: &str) -> rusqlite::Result<Scope> {
    let agents = store
        .prepare_cached(resolve_live_agent_by_session_sql(true))?
        .query_map([session], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let agent = match agents.as_slice() {
        [] => None,
        [agent] if !has_installed_catalog(store, agent)? => Some(agent),
        [_] => return Ok(Scope::Installed),
        _ => return Ok(Scope::Unresolved),
    };

    let task = store
        .prepare_cached(
            "SELECT t.worktree_json, t.parent_origin_dir, o.agent_id
             FROM manager_task t
             LEFT JOIN work_owner o ON o.kind = 'task' AND o.id = t.background_task_id
             WHERE t.session_id = ?1",
        )?
        .query_row([unwrap_broca_session(session)], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .optional()?;
    if let Some((worktree, origin, owner)) = task {
        if let Some(owner) = owner {
            if has_installed_catalog(store, &owner)? {
                return Ok(Scope::Installed);
            }
        }
        // Worker routes prefer the worktree. If it has since been removed, today's
        // project catalog is still in the main checkout recorded with that worktree.
        if let Some(worktree) = worktree {
            let root = serde_json::from_str::<TaskWorktree>(&worktree)
                .ok()
                .and_then(|entry| {
                    existing_root(entry.path).or_else(|| existing_root(entry.repo_root))
                });
            // The parent may be in a different repository from the worker.
            return Ok(root.map_or(Scope::Unresolved, Scope::Disk));
        }
        return Ok(origin
            .and_then(existing_root)
            .map_or(Scope::Unresolved, Scope::Disk));
    }

    let Some(agent) = agent else {
        // A recording includes the session label, not the caller's project. Do not guess a catalog.
        return Ok(Scope::Unresolved);
    };
    let Some((_, _, roots, working_root)) = read_agent_project_information(store, agent)? else {
        return Ok(Scope::Unresolved);
    };
    Ok(working_or_single_root(&roots, working_root.as_deref())
        .and_then(existing_root)
        .map_or(Scope::Unresolved, Scope::Disk))
}

fn has_installed_catalog(store: &Connection, agent: &str) -> rusqlite::Result<bool> {
    store
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM agent_configuration WHERE agent_id = ?1 AND persona_id LIKE '@%/%'
                 UNION ALL SELECT 1 FROM agent_configuration_item WHERE agent_id = ?1 AND kind = 'skill' AND item_id LIKE '@%/%')",
        )?
        .query_row([agent], |row| row.get(0))
}

fn existing_root(path: impl Into<PathBuf>) -> Option<PathBuf> {
    let path = path.into();
    (path.is_absolute() && path.is_dir()).then_some(path)
}

#[test]
fn resolves_disk_projects_and_excludes_ambiguous_and_installed_sessions() {
    use prefrontal_core_store::attribution::wrap_broca_session;
    use prefrontal_test_support::ScratchDir;
    use serde_json::json;

    let scratch = ScratchDir::new("knowhow-eval-projects");
    let root = scratch.path();
    let store = Connection::open_in_memory().unwrap();
    store.execute_batch(
        r#"CREATE TABLE agent_identity_replica_agent (agent_id TEXT PRIMARY KEY, project_id TEXT, terminal_reason TEXT);
         CREATE TABLE agent_residence (agent_id TEXT PRIMARY KEY, residence_harness TEXT, residence_address_json TEXT);
         CREATE INDEX agent_residence_session ON agent_residence(residence_harness, json_extract(residence_address_json, '$.session'));
         CREATE VIEW agent AS SELECT a.agent_id, a.project_id, a.terminal_reason, d.residence_harness, d.residence_address_json
           FROM agent_identity_replica_agent a LEFT JOIN agent_residence d ON d.agent_id = a.agent_id;
         CREATE TABLE manager_task (background_task_id TEXT, session_id TEXT, worktree_json TEXT, parent_origin_dir TEXT);
         CREATE TABLE work_owner (kind TEXT, id TEXT, agent_id TEXT);
         CREATE TABLE agent_configuration (agent_id TEXT, persona_id TEXT);
         CREATE TABLE agent_configuration_item (agent_id TEXT, kind TEXT, item_id TEXT);
         CREATE TABLE agent_placement (project_id TEXT PRIMARY KEY, name TEXT, roots_json TEXT);
         CREATE TABLE runner_head_binding (agent_id TEXT PRIMARY KEY, project_root TEXT);
         INSERT INTO agent_identity_replica_agent VALUES ('head', 'p', NULL), ('left', 'p', NULL), ('right', 'p', NULL);
         INSERT INTO agent_residence VALUES
            ('head', 'opencode2', '{"session":"ses_head"}'),
            ('left', 'opencode2', '{"session":"ses_ambiguous"}'),
            ('right', 'broca', '{"session":"ses_ambiguous"}');"#,
    ).unwrap();
    store
        .execute(
            "INSERT INTO agent_placement VALUES ('p', 'Project', ?1)",
            [json!([root]).to_string()],
        )
        .unwrap();
    assert_eq!(
        for_session(&store, "ses_head").unwrap(),
        Scope::Disk(root.to_owned())
    );
    assert_eq!(
        for_session(&store, "ses_ambiguous").unwrap(),
        Scope::Unresolved
    );
    assert_eq!(
        for_session(&store, "unknown-session").unwrap(),
        Scope::Unresolved
    );

    let set_roots = |roots: serde_json::Value| {
        store
            .execute(
                "UPDATE agent_placement SET roots_json=?1",
                [roots.to_string()],
            )
            .unwrap();
    };
    let removed = root.join("removed-checkout");
    for roots in [json!([removed]), json!([root, removed])] {
        set_roots(roots);
        assert_eq!(for_session(&store, "ses_head").unwrap(), Scope::Unresolved);
    }
    std::fs::create_dir(&removed).unwrap();
    store
        .execute(
            "INSERT INTO runner_head_binding VALUES ('head', ?1)",
            [removed.to_str().unwrap()],
        )
        .unwrap();
    assert_eq!(
        for_session(&store, "ses_head").unwrap(),
        Scope::Disk(removed)
    );

    let worktree = json!({
        "path": root.join("removed-worktree"), "repoRoot": root, "branch": "branch", "baseSha": "sha",
    });
    store
        .execute(
            "INSERT INTO manager_task VALUES ('task', 'worker', ?1, NULL)",
            [worktree.to_string()],
        )
        .unwrap();
    let worker = wrap_broca_session("worker");
    assert_eq!(
        for_session(&store, &worker).unwrap(),
        Scope::Disk(root.to_owned())
    );

    store
        .execute_batch(
            "INSERT INTO work_owner VALUES ('task', 'task', 'head');
         INSERT INTO agent_configuration VALUES ('head', '@example/persona');",
        )
        .unwrap();
    assert_eq!(for_session(&store, "ses_head").unwrap(), Scope::Installed);
    assert_eq!(for_session(&store, &worker).unwrap(), Scope::Installed);

    store
        .execute_batch(
            "DELETE FROM agent_configuration;
         INSERT INTO agent_configuration_item VALUES ('head', 'skill', '@example/skill');",
        )
        .unwrap();
    assert_eq!(for_session(&store, "ses_head").unwrap(), Scope::Installed);
    assert_eq!(for_session(&store, &worker).unwrap(), Scope::Installed);
}
