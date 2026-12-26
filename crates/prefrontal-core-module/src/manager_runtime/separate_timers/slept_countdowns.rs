//! Take the time in which nobody could answer off the countdowns of the person's questions.

use super::*;
use prefrontal_base::worker_liveness::{
    quiet_countdown::with_countdown_clock,
    worker_liveness_service_watch::{merged_quiet_hours_for_directory, QuietHoursConfig},
};
use prefrontal_core::ask::store::AskStoreError;

impl ManagerRuntime {
    /// Move the stored deadlines past the computer's sleeps and the times without core, once for
    /// each of them, so that the apps count down to the moment at which the default applies.
    /// `false` means that some deadline can still be too early, so no default may apply yet.
    pub(crate) async fn take_sleeps_off_user_countdowns(&self, now: i64) -> bool {
        let moved = self.move_user_countdowns_past_sleeps(now).await;
        if let Err(error) = &moved {
            eprintln!("[ask] the time without an answer could not be taken off: {error}");
        }
        moved.is_ok()
    }

    async fn move_user_countdowns_past_sleeps(&self, now: i64) -> Result<(), AskStoreError> {
        let sleeps = self.work.awake.sleeps(now);
        let sleeps = self.store.sleeps_to_take_off_countdowns(&sleeps)?;
        let Some(&(_, woke)) = sleeps.last() else {
            return Ok(());
        };
        let mut quiet_hours: HashMap<Option<String>, Option<QuietHoursConfig>> = HashMap::new();
        let mut moved = Vec::new();
        for countdown in self.store.running_user_countdowns()? {
            let project = AskStore::get(self.store.as_ref(), &countdown.request_id)?
                .and_then(|ask| self.work.ask_head_project_root(&ask));
            if !quiet_hours.contains_key(&project) {
                let quiet = self.quiet_hours_of_project(project.as_deref()).await;
                quiet_hours.insert(project.clone(), quiet);
            }
            let deadline = with_countdown_clock(quiet_hours[&project].as_ref(), |clock| {
                countdown.without(&sleeps, clock)
            });
            moved.extend(deadline.map(|deadline| (countdown, deadline)));
        }
        self.store.move_user_countdowns(&moved, woke, now)
    }

    /// The quiet hours of a project. Settings that can't be read hold nothing here; the timer
    /// doesn't let a default apply without them either.
    async fn quiet_hours_of_project(&self, project: Option<&str>) -> Option<QuietHoursConfig> {
        let project = project?;
        let settings = &self.core_ctx.core_config;
        settings.ensure_root(Path::new(project)).await.ok()?;
        merged_quiet_hours_for_directory(project).ok().flatten()
    }
}
