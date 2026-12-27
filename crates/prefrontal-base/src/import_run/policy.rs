use prefrontal_core::causes::{import, Cause};
use prefrontal_core_store::import_run::{
    ImportAdvance, ImportFailure, ImportRefusal, ImportRowSnapshot, ImportRowState, ImportRun,
    ImportRunState, ImportStep, WAITED_CHAT_TAKEN_OVER,
};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::json;

use super::{ImportRow, OwnerCall, Value};
use crate::agent_hire::catalog::PREPARE_PENDING;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Disposition {
    Final,
    KeepAttempt,
    BumpAttempt,
}

pub(super) fn disposition(call: Option<&str>, code: &str) -> Disposition {
    use Disposition::*;
    use OwnerCall::*;
    let is = |owner: OwnerCall| call == Some(owner.as_str());
    // The Record call only checks folder approval. The store's separate
    // record transaction is not an approval check.
    if code == "owner_unavailable" || is(Record) {
        return KeepAttempt;
    }
    // Both history owners validate the request before writing, so a corrected
    // request can reuse the same import ID or copy key.
    if is(CodeHistory) && code == "invalid_params" {
        return KeepAttempt;
    }
    // The memory module checks the request before it writes, remembers no refusal, and
    // clears a half-written copy on a repeat. So the same request can succeed later, for
    // example after an update. The codes named here say that this chat's memory is
    // somewhere else or was deleted, which a repeat can't change.
    if is(History)
        && !matches!(
            code,
            "already_imported" | "chat_retired" | "target_exists" | "checkpoint_mismatch"
        )
    {
        return KeepAttempt;
    }
    if is(Knowledge) || is(Check) || is(History) {
        return if code == "store_unavailable" {
            KeepAttempt
        } else {
            Final
        };
    }
    // `already_installed` is not listed as final below: the runner refuses
    // `install` because it still holds the earlier copy of this source chat.
    // That copy is released once its Fonso ends, and a retry then installs for
    // the Fonso this row already created (`failure` keeps the install's key for
    // a prepared chat, and the driver prepares again if the old snapshot was
    // discarded on stop).
    if matches!(
        code,
        "unresolved_workspace"
            | "invalid_supervisor"
            | "invalid_params"
            | "unsupported"
            | "prepare_mismatch"
            | "not_found"
            | "blob_missing"
            | "target_not_empty"
            | "view_invalid"
            | "not_allowed"
            | "request_key_conflict"
            | "not_installed"
            | "already_adopted"
            | "tag_checkpoint_mismatch"
            | "send_id_reuse"
            | "header_invalid"
            | "unknown_entry"
            | "unknown_block"
            | "too_large"
            | "session_conflict"
            | "runner_head_binding_changed"
            | super::identity::SUPERVISOR_GONE
            | WAITED_CHAT_TAKEN_OVER
            | "adopt_pending"
    ) || (is(FirstView) && code == "checkpoint_mismatch")
        || (is(ListSources) && code == "source_ambiguous")
    {
        return Final;
    }
    BumpAttempt
}

fn retry_disposition(stopped: &ImportFailure) -> Disposition {
    if stopped.retryable {
        if stopped.retry_keeps_attempt {
            Disposition::KeepAttempt
        } else {
            Disposition::BumpAttempt
        }
    } else {
        disposition(stopped.failed_call.as_deref(), &stopped.code)
    }
}

const RETRY_CODE_HISTORY_MESSAGE: &str = "The import stopped while copying this chat's undo history. The Fonso stays, and Try again continues from this step without creating another Fonso.";
const RETRY_HISTORY_MESSAGE: &str = "The import stopped while copying this chat's summaries. The Fonso stays, and Try again continues from this step without creating another Fonso. If it stops here once more, try again after the next update of CortexKit.";

const RETIRE_FIRST_MESSAGE: &str = "The import stopped after this chat's Fonso was created. The Fonso stays. To bring this chat over again, retire that Fonso, then start a new import.";
/// Version 0.1.0 stored this for a stopped chat, and couldn't import it a second time.
const NEVER_AGAIN: &str = "can't be imported again in this version";

const RETRY_PERSONA_INSTALL_MESSAGE: &str = "This Fonso's persona couldn't be installed, so nothing was created for this chat yet. Use Try again. If it stops here once more, check the internet connection.";
const UNCONFIRMED_PUBLISHER_MESSAGE: &str = "This Fonso's persona brings skills from a publisher that you haven't confirmed yet, so nothing was created for this chat. Install the persona on the Catalog page, where you can look at them and confirm, then use Try again.";
const PERSONA_CHOICES_MESSAGE: &str = "This Fonso's persona asks you to choose options, which an import can't show, so nothing was created for this chat. Install the persona on the Catalog page first, then use Try again.";
const REFUSED_PERSONA_INSTALL_MESSAGE: &str = "A part of CortexKit refused this Fonso's persona, so nothing was created for this chat yet. Use Try again. If it stops here once more, update CortexKit, or install the persona on the Catalog page, which says what is wrong with it.";
const UNREADABLE_CHAT_MESSAGE: &str = "This chat comes from a version of its program that CortexKit can't read yet. Nothing was created for it. After an update of CortexKit, Try again checks it again.";
const RETRY_PERSONA_NOT_READY_MESSAGE: &str = "This Fonso's persona isn't installed on this computer. Install it on the Packages page, then use Try again. The Fonso and the chat stay as they are.";
const OLD_FOLDER_MESSAGE: &str = "This chat can't start in its new folder yet, because the program it runs in still looks for the old one. The Fonso and the chat stay as they are. After an update of CortexKit, use Try again.";

/// Only an unanswered request can be the internet connection's fault.
fn persona_install_message(reason: Option<&str>) -> Explanation {
    match reason {
        None | Some(PREPARE_PENDING) => (
            RETRY_PERSONA_INSTALL_MESSAGE,
            import::import_persona_not_installed,
        ),
        Some("publisher_trust_required" | "publisher_not_trusted") => (
            UNCONFIRMED_PUBLISHER_MESSAGE,
            import::import_publisher_unconfirmed,
        ),
        Some("hire_catalog_pick_required" | "pick_invalid" | "review_too_large") => (
            PERSONA_CHOICES_MESSAGE,
            import::import_persona_needs_choices,
        ),
        Some(_) => (
            REFUSED_PERSONA_INSTALL_MESSAGE,
            import::import_persona_refused,
        ),
    }
}

type Explanation = (&'static str, fn() -> Cause);

fn retry_message(call: Option<&str>, code: &str, detail: &Value) -> Option<Explanation> {
    match call {
        _ if code == super::identity::PERSONA_INSTALL_FAILED => {
            Some(persona_install_message(detail["reason"].as_str()))
        }
        _ if code == "persona_not_ready" => Some((
            RETRY_PERSONA_NOT_READY_MESSAGE,
            import::import_persona_missing,
        )),
        // A chat that is being imported isn't on the move. The harness says this at the
        // first start when the project has another folder than the chat had.
        Some(call) if call == OwnerCall::HostStart.as_str() && code == "session_moving" => {
            Some((OLD_FOLDER_MESSAGE, import::import_old_folder))
        }
        Some(call) if call == OwnerCall::CodeHistory.as_str() => Some((
            RETRY_CODE_HISTORY_MESSAGE,
            import::import_undo_history_stopped,
        )),
        Some(call) if call == OwnerCall::History.as_str() && code != "store_unavailable" => {
            Some((RETRY_HISTORY_MESSAGE, import::import_summaries_stopped))
        }
        _ => None,
    }
}

/// The refusals of a preparation whose own message is a finished sentence for the person.
fn owner_cause(code: &str) -> Option<fn() -> Cause> {
    Some(match code {
        "conversion_failed" | "conversion_timed_out" => import::import_chat_unreadable,
        "not_enough_space" => import::import_not_enough_space,
        "harness_not_installed" => import::import_program_missing,
        _ => return None,
    })
}

fn owner_sentence<'a>(code: &str, detail: &'a Value) -> Option<&'a str> {
    owner_cause(code)?;
    detail["owner_message"].as_str()
}

/// Project the retry policy for an app reading a stopped row from any version.
pub fn failure_view(stopped: &ImportFailure) -> (&str, bool) {
    let retryable = retry_disposition(stopped) != Disposition::Final;
    let message = if retryable {
        retry_message(
            stopped.failed_call.as_deref(),
            &stopped.code,
            &stopped.detail,
        )
        .map(|(message, _)| message)
        .unwrap_or(&stopped.message)
    } else if stopped.message.contains(NEVER_AGAIN) {
        RETIRE_FIRST_MESSAGE
    } else {
        &stopped.message
    };
    (message, retryable)
}

/// Explain the stored stop without interpreting any stored sentence.
pub fn failure_cause(row: &ImportRowSnapshot, stopped: &ImportFailure) -> Cause {
    let before_create =
        row.agent_id.is_none() && matches!(row.step, ImportStep::Check | ImportStep::Prepare);
    let code = stopped.code.as_str();
    let retryable = retry_disposition(stopped) != Disposition::Final;
    if row.role.is_none() {
        import::import_project_memories_stopped()
    } else if before_create && stopped.detail["code"] == "unproven_version" {
        import::import_chat_too_new()
    } else if before_create {
        owner_cause(code).unwrap_or(import::import_stopped_early)()
    } else if code == "prepare_mismatch" {
        import::import_copy_changed()
    } else if code == super::identity::SUPERVISOR_GONE {
        import::import_main_fonso_gone()
    } else if let Some((_, cause)) = retryable
        .then(|| retry_message(stopped.failed_call.as_deref(), code, &stopped.detail))
        .flatten()
    {
        cause()
    } else if !retryable && row.agent_id.is_some() {
        import::import_stopped_for_good()
    } else {
        import::import_stopped()
    }
}

pub(super) fn failure(
    row: &ImportRow,
    call_name: Option<&str>,
    code: String,
    detail: Value,
    disposition: Disposition,
    knowledge_only: bool,
) -> ImportFailure {
    let before_create = row.is_initial_preflight();
    let disposition = if before_create {
        Disposition::BumpAttempt
    } else if row.step == ImportStep::Install
        && row.requires_preparation()
        && disposition != Disposition::Final
    {
        // A stopped install may already own the snapshot. Discard must not
        // lead to a new install key unless the original key answers prepare_gone.
        Disposition::KeepAttempt
    } else {
        disposition
    };
    let retryable = disposition != Disposition::Final;
    let message = if knowledge_only {
        "The project's memories and notes couldn't be brought over.".to_owned()
    } else if before_create && detail["code"] == "unproven_version" {
        UNREADABLE_CHAT_MESSAGE.to_owned()
    } else if let Some(message) = owner_sentence(&code, &detail).filter(|_| before_create) {
        message.to_owned()
    } else if before_create {
        "The import stopped before a Fonso was created. Nothing was created for this chat, and Try again checks it again.".to_owned()
    } else if code == "prepare_mismatch" {
        "The chat didn't match the copy checked for this import, so the import stopped. Trying again won't help."
            .to_owned()
    } else if code == super::identity::SUPERVISOR_GONE {
        "This chat was going to join as a hire under the project's Fonso, but that Fonso was retired before the hire was created. Nothing was created for this chat. Import it again to place it under the project's current Fonso.".to_owned()
    } else if let Some((message, _)) =
        retry_message(call_name, &code, &detail).filter(|_| retryable)
    {
        message.into()
    } else if disposition == Disposition::Final && row.agent_id.is_some() {
        RETIRE_FIRST_MESSAGE.to_owned()
    } else {
        format!("This chat's import stopped ({code}).")
    };
    ImportFailure {
        code,
        message,
        detail,
        retryable,
        failed_call: call_name.map(str::to_owned),
        retry_keeps_attempt: disposition == Disposition::KeepAttempt,
    }
}

fn refusal(code: &'static str) -> ImportRefusal {
    ImportRefusal {
        code,
        detail: Value::Null,
    }
}

fn bump_attempt(row: &mut ImportRow) -> Result<(), CoreStoreError> {
    row.attempt = row
        .attempt
        .checked_add(1)
        .ok_or_else(|| CoreStoreError::new("import attempt overflow".into()))?;
    Ok(())
}

pub(super) fn refresh_preparation(row: &mut ImportRow) -> Result<(), CoreStoreError> {
    bump_attempt(row)?;
    row.step = ImportStep::Prepare;
    row.converting = None;
    row.calls.remove(OwnerCall::Prepare.as_str());
    row.calls.remove(OwnerCall::Install.as_str());
    row.calls.remove("discard");
    Ok(())
}

/// A pre-create retry may have to recover an unanswered prepare and discard
/// its result. Check with an old Prepare mark is that cleanup checkpoint.
pub(super) fn retiring_preparation(row: &ImportRow) -> bool {
    row.step == ImportStep::Check
        && row.agent_id.is_none()
        && row.calls.contains_key(OwnerCall::Prepare.as_str())
}

pub(super) fn start_fresh_check(row: &mut ImportRow) -> Result<(), CoreStoreError> {
    bump_attempt(row)?;
    row.step = ImportStep::Check;
    row.converting = None;
    row.calls.remove(OwnerCall::Check.as_str());
    row.calls.remove(OwnerCall::Prepare.as_str());
    row.calls.remove("discard");
    Ok(())
}

/// How often a row repeats a step by itself before it stops.
const MAX_REPEATS: u64 = 3;
/// Hold those counts among the row's calls until the person tries again.
const RECOMPOSED: &str = "recomposed";
const REINSTALLED: &str = "reinstalled";

/// A plan can go stale before the chat has started, above all for a Fonso that
/// was created a moment ago. Returns the row back at composing the plan, or
/// `None` when it has done so often enough.
pub(super) fn recompose(row: &ImportRow, now_ms: i64) -> Result<Option<ImportRow>, CoreStoreError> {
    if row.step != ImportStep::Adopt {
        return Ok(None);
    }
    let Some(mut next) = repeat(row, RECOMPOSED, now_ms)? else {
        return Ok(None);
    };
    forget_plan(&mut next);
    Ok(Some(next))
}

/// An install can be refused only because another one has just changed the
/// installed packages. Returns the row ready to create its agent again under a
/// new key, or `None` when it has done so often enough. The prepared copy of
/// the chat stays, since the refused creation didn't use it.
pub(super) fn reinstall(row: &ImportRow, now_ms: i64) -> Result<Option<ImportRow>, CoreStoreError> {
    if row.step != ImportStep::Create || row.agent_id.is_some() {
        return Ok(None);
    }
    let Some(mut next) = repeat(row, REINSTALLED, now_ms)? else {
        return Ok(None);
    };
    next.calls.remove(super::identity::CREATE);
    Ok(Some(next))
}

fn repeat(
    row: &ImportRow,
    counter: &str,
    now_ms: i64,
) -> Result<Option<ImportRow>, CoreStoreError> {
    let count = row
        .calls
        .get(counter)
        .and_then(|mark| mark.reply.as_ref()?.as_u64())
        .unwrap_or(0);
    if count >= MAX_REPEATS {
        return Ok(None);
    }
    let mut next = row.clone();
    bump_attempt(&mut next)?;
    next.calls.insert(
        counter.into(),
        prefrontal_core_store::import_run::ImportCall {
            attempted_at_ms: now_ms,
            request_key: None,
            install_claimed: false,
            reply: Some((count + 1).into()),
        },
    );
    Ok(Some(next))
}

fn forget_plan(row: &mut ImportRow) {
    for call in [
        OwnerCall::Compose,
        OwnerCall::Record,
        OwnerCall::SyncBinding,
        OwnerCall::HostStart,
        OwnerCall::SessionAdopt,
    ] {
        row.calls.remove(call.as_str());
    }
}

/// Apply the app's validated retry input. The returned row is the pending
/// snapshot committed by the retry, even if a running driver has picked it up.
pub fn retry_row(
    store: &AlfonsoCoreStore,
    import_id: &str,
    row_id: &str,
    name: Option<&str>,
    tag: Option<&str>,
    now_ms: i64,
) -> Result<Result<ImportRow, ImportRefusal>, CoreStoreError> {
    loop {
        let Some(run) = store.import_run(import_id)? else {
            return Ok(Err(refusal("import_not_found")));
        };
        if run.state == ImportRunState::Stopped {
            if let Some(other) = store
                .list_import_runs()?
                .into_iter()
                .find(|r| r.state == ImportRunState::Running && r.import_id != import_id)
            {
                return Ok(Err(ImportRefusal {
                    code: "import_in_progress",
                    detail: json!({"importId": other.import_id}),
                }));
            }
        }
        let Some(row) = run.rows.iter().find(|row| row.row_id == row_id) else {
            return Ok(Err(refusal("row_not_found")));
        };
        let Some(stopped) = row
            .failure
            .as_ref()
            .filter(|_| row.state == ImportRowState::Failed)
        else {
            return Ok(Err(refusal("row_not_failed")));
        };
        let retry = retry_disposition(stopped);
        if retry == Disposition::Final {
            return Ok(Err(refusal("row_not_retryable")));
        }
        let create_stop = (row.step == ImportStep::Create).then_some(stopped.code.as_str());
        let name_allowed = matches!(create_stop, Some("name_conflict" | "invalid_name"));
        if name.is_some() && !name_allowed {
            return Ok(Err(refusal("name_not_allowed")));
        }
        if tag.is_some() && !(name_allowed || create_stop == Some("invalid_tag")) {
            return Ok(Err(refusal("tag_not_allowed")));
        }

        let mut next = row.clone();
        next.state = ImportRowState::Pending;
        next.failure = None;
        next.converting = None;
        next.calls.remove(RECOMPOSED);
        next.calls.remove(REINSTALLED);
        if let Some(name) = name {
            next.name_override = Some(name.into());
        }
        if let Some(tag) = tag {
            next.tag_override = Some(tag.into());
        }
        if row.is_initial_preflight() {
            let expired_receipt = row.step == ImportStep::Prepare
                && row
                    .calls
                    .get(OwnerCall::Prepare.as_str())
                    .is_some_and(|mark| mark.reply.is_some());
            let unanswered_prepare = row.step == ImportStep::Prepare
                && !expired_receipt
                && row.calls.contains_key(OwnerCall::Prepare.as_str())
                && matches!(
                    stopped.code.as_str(),
                    "owner_unavailable" | "store_unavailable"
                );
            if retiring_preparation(row) || unanswered_prepare || expired_receipt {
                if unanswered_prepare {
                    next.step = ImportStep::Check;
                }
                for name in [OwnerCall::Prepare.as_str(), "discard"] {
                    if let Some(mark) = next.calls.get_mut(name) {
                        mark.attempted_at_ms = now_ms;
                    }
                }
            } else {
                start_fresh_check(&mut next)?;
            }
        } else if row.step == ImportStep::Create
            && row.agent_id.is_none()
            && row.calls.contains_key(OwnerCall::Prepare.as_str())
            && retry != Disposition::KeepAttempt
        {
            // Creation was refused, so its body may change on retry. Release
            // the old snapshot before taking a fresh one under a new key.
            next.step = ImportStep::Check;
            if let Some(call) = &stopped.failed_call {
                next.calls.remove(call);
            }
        } else if retry == Disposition::KeepAttempt {
            if let Some(mark) = stopped
                .failed_call
                .as_ref()
                .and_then(|call| next.calls.get_mut(call))
            {
                mark.attempted_at_ms = now_ms;
            }
        } else {
            bump_attempt(&mut next)?;
            if let Some(call) = &stopped.failed_call {
                next.calls.remove(call);
            }
            if row.step == ImportStep::Install {
                next.calls.remove(OwnerCall::ListSources.as_str());
            }
            // A refused start or record left no chat behind, so the plan can be
            // composed again: what it lacked, such as an installed persona, may
            // be there now.
            let failed = |call: OwnerCall| stopped.failed_call.as_deref() == Some(call.as_str());
            if row.step == ImportStep::Adopt
                && (failed(OwnerCall::HostStart)
                    || failed(OwnerCall::Record)
                    || (failed(OwnerCall::SessionAdopt) && stopped.code == "plan_stale"))
            {
                forget_plan(&mut next);
            }
        }
        match store.retry_import_row(row, &next, now_ms)? {
            ImportAdvance::Applied => {
                next.revision += 1;
                return Ok(Ok(next));
            }
            ImportAdvance::Refused(error) => return Ok(Err(error)),
            ImportAdvance::Stale => continue,
        }
    }
}

pub(super) fn end_notice(run: &ImportRun) -> String {
    if run.rows.iter().all(|row| row.role.is_none()) {
        let all = run.rows.len();
        let failed = run
            .rows
            .iter()
            .filter(|row| row.state == ImportRowState::Failed)
            .count();
        return match (all, failed) {
            (1, 0) => "Import finished. The project's memories and notes came over.".into(),
            (_, 0) => format!("Import finished. The memories and notes of {all} projects came over."),
            (1, _) => "Import stopped. The project's memories and notes couldn't be brought over. Open the import to see why.".into(),
            _ => format!("Import stopped. The memories and notes of {failed} of {all} projects couldn't be brought over. Open the import to see why."),
        };
    }
    let chats = run.rows.iter().filter(|row| row.role.is_some()).count();
    let ready = run
        .rows
        .iter()
        .filter(|row| row.role.is_some() && row.state == ImportRowState::Done)
        .count();
    // A project whose chats wait for it is already told as those chats.
    let projects = run
        .rows
        .iter()
        .filter(|row| row.role.is_none() && row.state == ImportRowState::Failed)
        .filter(|project| {
            !run.rows
                .iter()
                .any(|row| row.waiting_on.as_deref() == Some(project.row_id.as_str()))
        })
        .count();
    let can_retry = run.rows.iter().any(|row| {
        row.failure
            .as_ref()
            .is_some_and(|stop| retry_disposition(stop) != Disposition::Final)
    });
    let mut text = match (ready, chats) {
        (0, 1) => "Import stopped. The chat couldn't be brought over.".to_owned(),
        (0, _) => format!("Import stopped. None of the {chats} chats came over."),
        (1, 1) => "Import finished. The chat is here.".to_owned(),
        _ if ready == chats => format!("Import finished. All {chats} chats are here."),
        _ => format!("Import finished. {ready} of {chats} chats are here."),
    };
    match projects {
        0 => {}
        1 => text.push_str(" The memories and notes of one project couldn't be brought over."),
        _ => {
            text.push_str(&format!(
                " The memories and notes of {projects} projects couldn't be brought over."
            ));
        }
    }
    if ready < chats || projects > 0 {
        text.push_str(if can_retry {
            " Open the import to see why, and to try again."
        } else {
            " Open the import to see why."
        });
    }
    if ready > 0 {
        text.push_str(" A long chat can take a few minutes to show all its messages.");
    }
    text
}
