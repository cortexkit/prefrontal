//! Files in a Fonso's own workspace are not artifacts or store rows.
pub(super) mod export;
mod fs;
pub(super) mod incoming;

use std::io;
use std::path::{Component, Path, PathBuf};

use cortexkit_role_agent_data::refs::CutId;
use prefrontal_core_store::agent_move::{IncomingStep, MoveFileJournal};
use prefrontal_core_store::AlfonsoCoreStore;

fn component(name: &str) -> bool {
    let path = Path::new(name);
    matches!((path.components().next(), path.file_name()),
        (Some(Component::Normal(part)), Some(file)) if part == name && file == part)
}

pub(super) fn root(store: &AlfonsoCoreStore) -> io::Result<Option<PathBuf>> {
    store.module_data_dir().map_err(io::Error::other)
}

fn parent(data: &Path, agent: &str) -> io::Result<fs::Directory> {
    if !component(agent) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid private workspace agent",
        ));
    }
    fs::Directory::open(data)?
        .child("agents".as_ref())?
        .child(agent.as_ref())
}

fn arriving(cut: &str) -> io::Result<String> {
    if CutId::new(cut).is_err() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid arriving workspace cut",
        ));
    }
    Ok(format!(".arriving-{cut}"))
}

pub(super) fn cancel(store: &AlfonsoCoreStore, cut: &str, agent: &str) {
    if let Err(error) = discard(store, cut, agent) {
        tracing::warn!(%error, %cut, %agent, "arriving private file cleanup will retry");
    }
}

fn discard(store: &AlfonsoCoreStore, cut: &str, agent: &str) -> io::Result<()> {
    if !matches!(
        store.move_file_journal(cut).map_err(io::Error::other)?,
        Some(MoveFileJournal::Source { .. })
    ) {
        incoming::discard(store, cut, agent)?;
    }
    store
        .delete_move_file_journal(cut)
        .map_err(io::Error::other)
}

pub(super) fn reconcile_one(store: &AlfonsoCoreStore, cut: &str, agent: &str, now: i64) {
    if let Err(error) = reconcile(store, cut, agent, now) {
        tracing::warn!(%error, %cut, %agent, "private workspace move recovery will retry");
    }
}

fn reconcile(store: &AlfonsoCoreStore, cut: &str, agent: &str, now: i64) -> io::Result<()> {
    let journal = store.move_file_journal(cut).map_err(io::Error::other)?;
    let state = store.agent_move_cut(cut).map_err(io::Error::other)?;
    if state.as_ref().is_some_and(|state| state.agent_id != agent) {
        return incoming::discard(store, cut, agent);
    }
    let step = state
        .as_ref()
        .filter(|state| state.agent_id == agent)
        .map(|state| state.step.as_str());
    match (journal, step) {
        (Some(MoveFileJournal::Source { .. }), Some("released")) => {
            super::left_files::tell_moved(store, agent, cut, now, None);
        }
        (Some(MoveFileJournal::Incoming { omissions, .. }), Some("activated")) => {
            incoming::activate(store, cut, agent, now)?;
            incoming::discard(store, cut, agent)?;
            super::left_files::tell_arrived(store, agent, cut, now, omissions)
                .map_err(io::Error::other)?;
        }
        (Some(MoveFileJournal::Incoming { .. }), Some("imported")) => {
            if store
                .agent_move_incoming(cut)
                .map_err(io::Error::other)?
                .is_some_and(|stage| stage.step == IncomingStep::Adopting)
            {
                incoming::activate(store, cut, agent, now)?;
            }
        }
        (Some(MoveFileJournal::Incoming { .. }), _) | (_, None | Some("aborted")) => {
            discard(store, cut, agent)?
        }
        (None, Some("released" | "activated")) => incoming::discard(store, cut, agent)?,
        _ => (),
    }
    Ok(())
}

fn staged_names(store: &AlfonsoCoreStore) -> io::Result<Vec<(String, String)>> {
    let Some(data) = root(store)? else {
        return Ok(Vec::new());
    };
    let Some(agents) =
        fs::not_found(fs::Directory::open(&data).and_then(|dir| dir.child("agents".as_ref())))?
    else {
        return Ok(Vec::new());
    };
    let mut names = Vec::new();
    for entry in agents.entries()? {
        let entry = entry?;
        if entry.kind != fs::Kind::Directory {
            continue;
        }
        let Some(agent) = entry.name.to_str() else {
            continue;
        };
        let Ok(dir) = agents.child(&entry.name) else {
            continue;
        };
        for entry in dir.entries()? {
            let entry = entry?;
            if entry.kind != fs::Kind::Directory {
                continue;
            }
            if let Some(cut) = entry
                .name
                .to_str()
                .and_then(|name| name.strip_prefix(".arriving-"))
            {
                if CutId::new(cut).is_ok() {
                    names.push((cut.to_owned(), agent.to_owned()));
                }
            }
        }
    }
    Ok(names)
}

pub(super) async fn recover(store: &AlfonsoCoreStore, artifact_root: &Path, now: i64, scan: bool) {
    let mut work = match store.move_file_journals() {
        Ok(work) => work,
        Err(error) => {
            tracing::warn!(%error, "could not read private workspace moves");
            return;
        }
    };
    if scan {
        match staged_names(store) {
            Ok(names) => work.extend(names),
            Err(error) => {
                tracing::warn!(%error, "could not scan for unfinished private workspaces")
            }
        }
        work.sort_unstable();
        work.dedup();
    }
    for (cut, agent) in work {
        let _cut = super::source_prepare::lock(artifact_root, &cut).await;
        reconcile_one(store, &cut, &agent, now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn restart_cleans_an_orphan_but_not_the_users_other_folders() {
        let data = prefrontal_core_store::ScratchDir::new("move-private-restart");
        prefrontal_core_store::enable_test_ambient_root();
        let descriptor = prefrontal_core_store::dev_descriptor(
            "move-private-restart",
            data.join("store.db").to_string_lossy(),
        );
        let store = prefrontal_core_store::open_cut_migrated_for_tests(&descriptor).unwrap();
        let data = store.module_data_dir().unwrap().unwrap();
        let agent = data.join("agents/head");
        let orphan = agent.join(".arriving-11111111111111111111111111111111");
        let unrelated = agent.join(".arriving-my-files");
        for path in [
            &orphan,
            &unrelated,
            &agent.join("workspace"),
            &agent.join("workspace-2026-12-28"),
        ] {
            std::fs::create_dir_all(path).unwrap();
            std::fs::write(
                path.join("picture"),
                b"kept unless this is an interrupted cut",
            )
            .unwrap();
        }
        recover(&store, &data.join("files"), 50, true).await;
        assert!(!orphan.exists());
        assert!(unrelated.join("picture").exists());
        assert!(agent.join("workspace/picture").exists());
        assert!(agent.join("workspace-2026-12-28/picture").exists());
    }
}
