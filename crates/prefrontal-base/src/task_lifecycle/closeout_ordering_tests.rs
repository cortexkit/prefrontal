use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

#[derive(Debug)]
pub enum Event {
    ReplyBuilt(serde_json::Value),
    CleanupScheduled,
    BeforeRemoval {
        checkout_exists: bool,
        tip_preserved: bool,
    },
}

static WATCHERS: LazyLock<Mutex<HashMap<String, tokio::sync::mpsc::UnboundedSender<Event>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

type Edit = Box<dyn FnOnce(&std::path::Path) + Send>;
static EDITS: LazyLock<Mutex<HashMap<String, Edit>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Change a task's checkout once, after its work was kept and right before it is removed.
pub fn edit_before_removal(task: &str, edit: impl FnOnce(&std::path::Path) + Send + 'static) {
    EDITS.lock().unwrap().insert(task.into(), Box::new(edit));
}

pub struct Watch(String);

pub fn watch(task: &str) -> (Watch, tokio::sync::mpsc::UnboundedReceiver<Event>) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    assert!(WATCHERS.lock().unwrap().insert(task.into(), tx).is_none());
    (Watch(task.into()), rx)
}

impl Drop for Watch {
    fn drop(&mut self) {
        WATCHERS.lock().unwrap().remove(&self.0);
    }
}

fn send(task: &str, event: Event) {
    if let Some(tx) = WATCHERS.lock().unwrap().get(task) {
        let _ = tx.send(event);
    }
}

pub fn reply_built(task: &str, value: &serde_json::Value) {
    send(task, Event::ReplyBuilt(value.clone()));
}

pub fn scheduled(task: &str) {
    send(task, Event::CleanupScheduled);
}

pub fn before_removal(task: &str, wt: &crate::worktree::TaskWorktree) {
    let edit = EDITS.lock().unwrap().remove(task);
    if let Some(edit) = edit {
        edit(std::path::Path::new(&wt.path));
    }
    if !WATCHERS.lock().unwrap().contains_key(task) {
        return;
    }
    let ref_sha =
        |reference: &str| crate::worktree::repository_ref_sha(&wt.repo_root, reference).ok();
    let tip_preserved = ref_sha(&wt.branch).is_some_and(|tip| {
        let reference =
            if crate::worktree_reclaim::git_link_is_broken(std::path::Path::new(&wt.path)) {
                format!("refs/alfonso/reclaimed/{task}-{tip}")
            } else {
                crate::worktree::reclaimed_delivery_ref(task)
            };
        ref_sha(&reference).is_some_and(|preserved| preserved == tip)
    });
    send(
        task,
        Event::BeforeRemoval {
            checkout_exists: std::path::Path::new(&wt.path).is_dir(),
            tip_preserved,
        },
    );
}
