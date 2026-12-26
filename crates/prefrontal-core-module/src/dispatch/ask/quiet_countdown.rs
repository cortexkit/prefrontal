//! The deadline of a question whose default applies on silence, with the quiet hours left out.

use super::*;
use prefrontal_base::worker_liveness::{
    quiet_countdown::countdown_end,
    worker_liveness_service_watch::{quiet_hours_in, QuietHoursConfig},
};

/// The quiet hours of a project, or why its settings can't be read.
pub(super) fn quiet_hours_of(
    project_root: Option<&Path>,
) -> Result<Option<QuietHoursConfig>, String> {
    prefrontal_core_module::core_config::applied::process_effective(project_root)
        .map_err(|refusal| refusal.message())
        .and_then(|settings| quiet_hours_in(&settings))
}

/// Move the deadline that was just computed for `input` by the quiet hours inside its
/// countdown, so the stored deadline is the one the person really has. Settings that can't
/// be read leave the plain deadline: the timer doesn't go ahead without them either.
pub(super) fn hold_in_quiet_hours(input: &mut RecordAskInput, project_root: Option<&Path>) {
    let Some(from) = input.asked_at else { return };
    let Some(deadline) = input
        .silence_policy
        .as_mut()
        .and_then(|policy| policy.wait_until.as_mut())
    else {
        return;
    };
    let held = quiet_hours_of(project_root)
        .and_then(|quiet| countdown_end(from, *deadline - from, quiet.as_ref()));
    match held {
        Ok(end) => *deadline = end,
        Err(error) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: quiet hours unread for an ask from {}: {error}",
            input.asker_session_id
        ),
    }
}
