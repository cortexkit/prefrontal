use std::path::Path;

use cortexkit_restore::plan::{LostHere, Plan, PlanModule};
use prefrontal_core::MODULE_ID;
use prefrontal_core_store::restore_check;

use super::{HereNow, HereRow, Refusal};

pub(super) fn with_losses(
    here: HereNow,
    store: Option<&Path>,
    backup: Option<&Path>,
) -> Result<HereNow, Refusal> {
    let Some(store) = store else {
        return Ok(here);
    };
    let HereNow::Fonsos(fonsos) = here else {
        return Ok(here);
    };
    let Ok(sessions) = restore_check::quick_sessions_here(store) else {
        return Ok(HereNow::Unreadable);
    };
    if sessions.is_empty() {
        return Ok(HereNow::Fonsos(fonsos));
    }
    let saved = backup
        .map(restore_check::backup_quick_session_ids)
        .transpose()
        .map_err(|_| Refusal::FolderUnreadable)?
        .unwrap_or_default();
    let losses = sessions
        .into_iter()
        .filter(|(id, _)| !saved.contains(id))
        .collect();
    Ok(HereNow::from_fonsos_and_sessions(fonsos, losses))
}

pub(super) fn confirm_losses(checked: Option<&HereRow>, current: &HereNow) -> Result<(), Refusal> {
    let Some(current) = current.quick_session_losses() else {
        return Ok(());
    };
    let checked = LostHere::try_from(checked.ok_or(Refusal::PlanChanged)?.clone())
        .map_err(|_| Refusal::PlanChanged)?;
    // Use the plan's comparison under the lease as well. In particular, the
    // first 200 IDs alone cannot authorize losses beyond those shown.
    let mut plan = Plan::default();
    plan.modules.push(PlanModule {
        module: MODULE_ID.to_owned(),
        lost_here: vec![checked],
        ..PlanModule::default()
    });
    plan.may_delete(MODULE_ID, std::slice::from_ref(current))
        .map_err(|_| Refusal::PlanChanged)
}
