//! Running Mason reservations for the project worker pool.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

type Counts = Arc<Mutex<HashMap<String, u32>>>;

#[derive(Debug)]
pub struct ProjectSlot {
    project: String,
    counts: Counts,
}

impl Drop for ProjectSlot {
    fn drop(&mut self) {
        let mut counts = self
            .counts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(count) = counts.get_mut(&self.project) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.project);
            }
        }
    }
}

#[derive(Default)]
pub struct ProjectWorkerSlots {
    counts: Counts,
}

impl ProjectWorkerSlots {
    /// An absent limit still counts reservations so a live cap takes effect immediately.
    /// Recovery uses this mode too: already-running workers keep their reservations.
    pub fn reserve(&self, project: &str, limit: Option<u32>) -> Option<ProjectSlot> {
        let mut counts = self.counts.lock().expect("project slot counts poisoned");
        let running = counts.get(project).copied().unwrap_or_default();
        if limit.is_some_and(|limit| running >= limit) {
            return None;
        }
        counts.insert(project.to_string(), running + 1);
        Some(ProjectSlot {
            project: project.to_string(),
            counts: Arc::clone(&self.counts),
        })
    }

    pub fn project_running(&self, project: &str) -> u32 {
        self.counts
            .lock()
            .expect("project slot counts poisoned")
            .get(project)
            .copied()
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_worker_slots_count_existing_work_when_a_cap_is_set_live() {
        let slots = ProjectWorkerSlots::default();
        let existing = slots.reserve("first", None).unwrap();
        assert!(slots.reserve("first", Some(1)).is_none());
        assert!(slots.reserve("second", Some(1)).is_some());
        drop(existing);
        assert_eq!(slots.project_running("first"), 0);
        assert!(slots.reserve("first", Some(1)).is_some());
    }
}
