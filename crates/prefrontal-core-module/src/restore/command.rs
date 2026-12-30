use std::{
    ffi::OsString,
    io,
    ops::AsyncFnMut,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::mpsc,
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use cortexkit_restore::{
    answer::{codes, Answer, AnswerResult, CountRow, Progress as ProgressWriter},
    call::{Call, CallKind},
    folder::{restore_json_sha256, Handoff},
    plan::Plan,
    run::{Phase, RestoreRunReply, Step},
    What,
};
use prefrontal_core::{causes, MODULE_ID};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use subc_client_rs::{ConsumerOptions, SubcConsumer};

use super::{
    files, sentence_for, Check, HereNow, Place, Placed, Progress, Refusal, Restored, Undone,
};

#[cfg(test)]
mod tests;

const RUN_TIMEOUT: Duration = Duration::from_secs(5);
const PLACED_WITHOUT_RECEIPTS: &str = "The data from the backup is in place. The data that was here before couldn't be read, so CortexKit doesn't know what it had already sent, and something could be sent a second time.";
const UNDONE_WITHOUT_RECEIPTS: &str = "What was here before is back. CortexKit doesn't know what was sent in the meantime, so something could be sent a second time.";
const NOTHING_TO_PLACE: &str =
    "The backup has nothing for this part of CortexKit, so nothing was changed.";

pub fn run(args: &[OsString]) -> ExitCode {
    let (call, since_ms) = match Call::parse_with_since(args) {
        Ok(parsed) => parsed,
        Err(error) => error.exit_process(),
    };
    let progress = Progress::default();
    let (done, sampling) = mpsc::channel::<()>();
    let answer = thread::scope(|scope| {
        scope.spawn(|| sample(sampling, &progress));
        let answer = execute_with_since(&call, since_ms, &progress, ask_service, usual_data_folder);
        drop(done);
        answer
    });
    match answer.write_to(&mut io::stdout().lock()) {
        Ok(code) => ExitCode::from(code as u8),
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn sample(done: mpsc::Receiver<()>, progress: &Progress) {
    let mut writer = ProgressWriter::new(io::stdout(), What::RECORDS);
    while let Err(mpsc::RecvTimeoutError::Timeout) = done.recv_timeout(Duration::from_secs(1)) {
        let counts = progress.counts();
        let total_work = counts
            .bytes
            .saturating_add(counts.sqlite_steps)
            .saturating_add(counts.rest_steps)
            .saturating_add(counts.files_synced);
        if let Err(error) = writer.worked(total_work, None) {
            eprintln!("{error}");
            break;
        }
    }
}

/// Ask the service which restore run the person has confirmed. The module is stopped now, so
/// its program asks over a connection of its own. Without an answer the command changes nothing.
/// Why there is none goes to the error stream: standard output carries only this command's answer.
async fn ask_service(run: &str) -> Option<Value> {
    let service = SubcConsumer::connect_default_local(ConsumerOptions::default())
        .await
        .inspect_err(|error| eprintln!("the CortexKit service can't be asked: {error}"))
        .ok()?;
    service
        .restore_run(run, RUN_TIMEOUT)
        .await
        .inspect_err(|error| eprintln!("the CortexKit service didn't confirm {run}: {error}"))
        .ok()
}

fn usual_data_folder() -> Option<PathBuf> {
    Some(cortexkit_paths::cortexkit_data_dir().ok()?.join(MODULE_ID))
}

fn run_unknown() -> Answer {
    refusal(Refusal::RunUnknown)
}

#[cfg(test)]
fn execute(
    call: &Call,
    progress: &Progress,
    ask: impl AsyncFnMut(&str) -> Option<Value>,
    usual_data: impl Fn() -> Option<PathBuf>,
) -> Answer {
    execute_with_since(call, None, progress, ask, usual_data)
}

fn execute_with_since(
    call: &Call,
    since_ms: Option<u64>,
    progress: &Progress,
    ask: impl AsyncFnMut(&str) -> Option<Value>,
    usual_data: impl Fn() -> Option<PathBuf>,
) -> Answer {
    let result = if let Some(run) = &call.run {
        from_service(call, run, since_ms, progress, ask, usual_data)
    } else {
        by_hand(call, since_ms, progress, usual_data)
    };
    result.unwrap_or_else(|answer| answer)
}

fn from_service(
    call: &Call,
    run: &str,
    since_ms: Option<u64>,
    progress: &Progress,
    mut ask: impl AsyncFnMut(&str) -> Option<Value>,
    usual_data: impl Fn() -> Option<PathBuf>,
) -> Result<Answer, Answer> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| run_unknown())?;
    let mut read_run = || {
        let body = runtime
            .block_on(async { tokio::time::timeout(RUN_TIMEOUT, ask(run)).await })
            .ok()
            .flatten()
            .ok_or(Refusal::RunUnknown)?;
        let null_storage = body.pointer("/step/storage").is_some_and(Value::is_null);
        let reply = RestoreRunReply::from_value(body).map_err(|_| Refusal::RunUnknown)?;
        Ok::<_, Refusal>((reply, null_storage))
    };
    let (reply, null_storage) = read_run().map_err(refusal)?;
    let (plan, step) = reply
        .verify_step_for(run, MODULE_ID)
        .map_err(|_| run_unknown())?;
    let phase = match call.kind {
        CallKind::Here => Phase::Here,
        CallKind::Check { .. } => Phase::Check,
        CallKind::TakeOver { .. } => Phase::Place,
        CallKind::Undo { .. } => Phase::Undo,
    };
    if step.phase != phase {
        return Err(run_unknown());
    }
    let data = step_data(step, null_storage, &usual_data)
        .ok_or_else(|| refusal(Refusal::NoDestination))?;
    match &call.kind {
        CallKind::Here => here(&data, since_ms),
        CallKind::Undo { folder } => undo(&data, same_folder(folder, step.undo.as_deref())?, false),
        CallKind::Check { folder } | CallKind::TakeOver { folder, .. } => {
            let folder = same_folder(folder, step.folder.as_deref())?;
            let digest = step
                .document_sha256
                .as_deref()
                .ok_or_else(|| refusal(Refusal::FolderUnreadable))?;
            let (handoff, _) = open_handoff(folder, Some(digest))?;
            if !same_source(&handoff, plan)
                || handoff.restore_run.as_deref().is_some_and(|id| id != run)
            {
                return Err(refusal(Refusal::FolderUnreadable));
            }
            let undo = step
                .undo
                .as_deref()
                .ok_or_else(|| refusal(Refusal::NoDestination))?;
            take_over(
                call,
                &handoff,
                &data,
                undo,
                run,
                None,
                Some(plan),
                progress,
                |destination| {
                    let (current, null_storage) = read_run()?;
                    let (current_plan, current_step) = current
                        .verify_step_for(run, MODULE_ID)
                        .map_err(|_| Refusal::RunUnknown)?;
                    let same_data = step_data(current_step, null_storage, &usual_data)
                        .and_then(|path| files::canonical_destination(&path).ok())
                        .is_some_and(|path| path == destination);
                    if current_step.phase != Phase::Place
                        || current_step.document_sha256.as_deref() != Some(digest)
                        || !same_source(&handoff, current_plan)
                        || !same_data
                        || same_folder(folder, current_step.folder.as_deref()).is_err()
                        || same_folder(undo, current_step.undo.as_deref()).is_err()
                    {
                        return Err(Refusal::RunUnknown);
                    }
                    Ok(())
                },
            )
        }
    }
}

/// Whether the copy comes from the computer that the plan names. This computer's own backup
/// names it, while its plan has `lost` only when the account lists the computer twice, so for
/// that one only the flags are compared.
fn same_source(handoff: &Handoff, plan: &Plan) -> bool {
    let copied_from = handoff
        .computer
        .as_ref()
        .and_then(|computer| computer.machine_id.as_deref());
    let planned = plan.lost.as_ref().map(|lost| lost.machine_id.as_str());
    handoff.this_computer == plan.this_computer && (plan.this_computer || copied_from == planned)
}

fn step_data(
    step: &Step,
    null_storage: bool,
    usual_data: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    match &step.storage {
        Some(storage) => {
            let path = Path::new(storage.pointer("/backend/path")?.as_str()?);
            if !path.is_absolute() || path.file_name().is_none() {
                return None;
            }
            Some(path.parent()?.to_owned())
        }
        None if null_storage => None,
        None => usual_data(),
    }
}

fn same_folder<'a>(argument: &Path, step: Option<&'a Path>) -> Result<&'a Path, Answer> {
    let unreadable = || refusal(Refusal::FolderUnreadable);
    let step = step.ok_or_else(unreadable)?;
    if argument.canonicalize().map_err(|_| unreadable())?
        != step.canonicalize().map_err(|_| unreadable())?
    {
        return Err(unreadable());
    }
    Ok(step)
}

fn by_hand(
    call: &Call,
    since_ms: Option<u64>,
    progress: &Progress,
    usual_data: impl FnOnce() -> Option<PathBuf>,
) -> Result<Answer, Answer> {
    let data = usual_data().ok_or_else(|| refusal(Refusal::NoDestination))?;
    let may_recover = matches!(call.kind, CallKind::Undo { .. }) || call.replace();
    let live_exists =
        files::directory_exists(&data).map_err(|_| refusal(Refusal::NoDestination))?;
    if !live_exists && !may_recover {
        return Err(refusal(Refusal::NoDestination));
    }
    match &call.kind {
        CallKind::Here => here(&data, since_ms),
        CallKind::Undo { folder } => undo(&data, folder, true),
        CallKind::Check { folder } | CallKind::TakeOver { folder, .. } => {
            let (handoff, digest) = open_handoff(folder, None)?;
            let undo = handoff
                .undo
                .as_deref()
                .map(Path::new)
                .ok_or_else(|| refusal(Refusal::NoDestination))?;
            let run = format!("hand-{}", &digest[..16]);
            if !live_exists && !super::place::exchange_started(undo).map_err(refusal)? {
                return Err(refusal(Refusal::NoDestination));
            }
            take_over(
                call,
                &handoff,
                &data,
                undo,
                &run,
                Some(&digest),
                None,
                progress,
                |_| Ok(()),
            )
        }
    }
}

fn open_handoff(folder: &Path, expected: Option<&str>) -> Result<(Handoff, String), Answer> {
    let handoff = Handoff::open(folder, MODULE_ID).map_err(|error| {
        tracing::warn!(%error, "restore could not open the handoff");
        if error.code() == codes::OTHER_MODULE
            && expected.is_none_or(|expected| {
                restore_json_sha256(folder).is_ok_and(|hash| hash == expected)
            })
        {
            Answer::refused(
                codes::OTHER_MODULE,
                "This folder belongs to another part of CortexKit, so nothing was changed.",
            )
        } else {
            refusal(Refusal::FolderUnreadable)
        }
    })?;
    let digest = handoff
        .document_sha256()
        .map_err(|_| refusal(Refusal::FolderUnreadable))?;
    if expected.is_some_and(|expected| expected != digest) {
        return Err(refusal(Refusal::FolderUnreadable));
    }
    Ok((handoff, digest))
}

fn here(data: &Path, since_ms: Option<u64>) -> Result<Answer, Answer> {
    let here = match since_ms {
        Some(since_ms) => super::here_since(data, since_ms).map_err(refusal)?,
        None => super::here(data),
    };
    let rows = here.rows();
    let sentence = if rows
        .iter()
        .any(|row| matches!(row.what.as_str(), What::FONSOS | What::QUICK_SESSIONS))
    {
        "A restore would delete what is named here."
    } else {
        "A restore would delete nothing here."
    };
    let mut answer = Answer::new(AnswerResult::Nothing, sentence);
    answer.here_now = rows;
    Ok(answer)
}

fn undo(data: &Path, folder: &Path, by_hand: bool) -> Result<Answer, Answer> {
    match super::place::undo_with_lease(data, folder, by_hand, |_| false).map_err(|reason| {
        if reason == Refusal::NoRoom {
            Answer::no_room(
                sentence_for(&reason),
                Some(0),
                fs2::available_space(folder).ok(),
            )
        } else {
            refusal(reason)
        }
    })? {
        Undone::Nothing => Ok(Answer::new(
            AnswerResult::Nothing,
            "There was nothing to put back.",
        )),
        Undone::Undone => Ok(Answer::new(
            AnswerResult::Undone,
            "What was here before is back.",
        )),
        Undone::UndoneWithoutReceipts => {
            Ok(Answer::new(AnswerResult::Undone, UNDONE_WITHOUT_RECEIPTS))
        }
    }
}

fn refusal(reason: Refusal) -> Answer {
    let mut answer = Answer::refused(reason.code(), sentence_for(&reason));
    let cause = match reason {
        Refusal::CutOff => causes::restore::restore_cut_off(),
        Refusal::FonsoNotMadeHere(fonsos) => {
            answer.extra.insert(
                "values".into(),
                serde_json::json!(super::fonso_refusal_values(&fonsos)),
            );
            causes::restore::fonso_not_made_here(super::fonso_names(&fonsos)).0
        }
        _ => return answer,
    };
    answer.with_causes(&causes::Causes::new(vec![cause]).expect("the restore cause is valid"))
}

fn take_over(
    call: &Call,
    handoff: &Handoff,
    data: &Path,
    undo: &Path,
    run: &str,
    document_sha256: Option<&str>,
    plan: Option<&Plan>,
    progress: &Progress,
    authorize_exchange: impl FnOnce(&Path) -> Result<(), Refusal>,
) -> Result<Answer, Answer> {
    handoff.verify().map_err(|error| {
        tracing::warn!(%error, "restore could not verify the handoff");
        refusal(Refusal::FolderUnreadable)
    })?;
    let undo = files::canonical_directory(undo).map_err(|_| refusal(Refusal::NoDestination))?;
    let data = files::canonical_destination(data).map_err(|_| refusal(Refusal::NoDestination))?;
    if !files::disjoint(&undo, &data) {
        return Err(refusal(Refusal::NoDestination));
    }
    let already_placed = !call.is_check()
        && super::place::already_placed(&data, &undo, run, document_sha256).map_err(refusal)?;
    let old_machine_id = backup_machine_id(handoff);
    let Check {
        here_now,
        comes_back,
        needs_bytes,
        nothing,
    } = super::check_with_budget(
        handoff.root(),
        &handoff.entries,
        &data,
        !already_placed,
        handoff.this_computer,
        old_machine_id,
    )
    .map_err(refusal)?;
    let rows = here_now.rows();
    if let Some(plan) = plan.filter(|_| !already_placed) {
        plan.may_delete(MODULE_ID, &rows)
            .map_err(|new| new.answer(sentence_for(&Refusal::PlanChanged)))?;
    } else if !already_placed && !call.is_check() && !call.replace() && !rows.is_empty() {
        let mut answer = Answer::refused(codes::WOULD_DELETE, "This would delete what is named here for good. To go on, repeat the command with --replace.");
        answer.here_now = rows;
        return Err(answer);
    }
    let free_bytes = || {
        data.parent()
            .and_then(|parent| fs2::available_space(parent).ok())
    };
    let no_room = |free_bytes| {
        Answer::no_room(
            sentence_for(&Refusal::NoRoom),
            Some(needs_bytes),
            free_bytes,
        )
    };
    if !already_placed {
        let free = free_bytes();
        if free.is_some_and(|free| free < needs_bytes) {
            return Err(no_room(free));
        }
    }

    let mut answer = if nothing {
        Answer::new(AnswerResult::Nothing, NOTHING_TO_PLACE)
    } else if call.is_check() {
        Answer::new(
            AnswerResult::WouldPlace,
            "The backup can be brought back to this computer.",
        )
    } else {
        let checked_fonsos = here_now.fonsos();
        let gone_fonsos = checked_fonsos
            .iter()
            .map(|f| f.id.clone())
            .collect::<Vec<_>>();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let result = if already_placed {
            Placed::Placed(None)
        } else {
            super::place::place_authorized(
                &Place {
                    handoff: handoff.root(),
                    entries: &handoff.entries,
                    data: &data,
                    undo: &undo,
                    run,
                    document_sha256,
                    old_name: handoff
                        .computer
                        .as_ref()
                        .and_then(|c| c.name.as_deref())
                        .unwrap_or_default(),
                    old_machine_id,
                    copied_at_ms: handoff
                        .made_at_ms
                        .and_then(|ms| i64::try_from(ms).ok())
                        .unwrap_or_default(),
                    this_computer: handoff.this_computer,
                    gone_fonsos: &gone_fonsos,
                    checked_fonsos: Some(checked_fonsos),
                    allow_unreadable_here: matches!(here_now, HereNow::Unreadable),
                    now,
                },
                &PutToRest,
                progress,
                here_now.quick_session_losses(),
                authorize_exchange,
            )
            .map_err(|reason| match reason {
                Refusal::NoRoom => no_room(free_bytes()),
                Refusal::PlanChanged => changed_since_check(plan, handoff, &data),
                _ => refusal(reason),
            })?
        };
        match result {
            Placed::Nothing => Answer::new(AnswerResult::Nothing, NOTHING_TO_PLACE),
            Placed::Placed(_) | Placed::PlacedWithoutReceipts(_) => {
                let answer = Answer::new(
                    AnswerResult::Placed,
                    if matches!(result, Placed::PlacedWithoutReceipts(_)) {
                        PLACED_WITHOUT_RECEIPTS
                    } else {
                        "The data from the backup is in place."
                    },
                );
                match comes_back.fonsos.filter(|&count| count > 0) {
                    Some(count) => answer
                        .with_todo(causes::restore::wake_fonsos(count))
                        .expect("the restore todo is valid"),
                    None => answer,
                }
            }
        }
    };
    answer.here_now = rows;
    answer.comes_back = [
        (What::FONSOS, comes_back.fonsos),
        (What::QUICK_SESSIONS, comes_back.quick_sessions),
    ]
    .into_iter()
    .filter_map(|(what, count)| Some(CountRow::new(what, count?)))
    .collect();
    answer.needs_bytes = Some(needs_bytes);
    answer.undo = Some(undo);
    Ok(answer)
}

fn changed_since_check(plan: Option<&Plan>, handoff: &Handoff, data: &Path) -> Answer {
    let mut answer = refusal(Refusal::PlanChanged);
    match super::check_with_budget(
        handoff.root(),
        &handoff.entries,
        data,
        true,
        handoff.this_computer,
        backup_machine_id(handoff),
    ) {
        Ok(check) => {
            let rows = check.here_now.rows();
            if let Some(new) = plan.and_then(|plan| plan.may_delete(MODULE_ID, &rows).err()) {
                return new.answer(sentence_for(&Refusal::PlanChanged));
            }
            answer.here_now = rows;
        }
        Err(reason @ Refusal::FonsoNotMadeHere(_)) => return refusal(reason),
        Err(_) => (),
    }
    answer
}

fn backup_machine_id(handoff: &Handoff) -> &str {
    handoff
        .computer
        .as_ref()
        .and_then(|c| c.machine_id.as_deref())
        .unwrap_or_default()
}

pub(super) struct PutToRest;

impl super::PutToRest for PutToRest {
    type Counts = ();

    fn put_to_rest(
        &self,
        store: &AlfonsoCoreStore,
        input: &Restored<'_>,
        progress: &mut dyn FnMut(u64),
    ) -> Result<(), Refusal> {
        store
            .put_to_rest(input, progress)
            .map(|_| ())
            .map_err(super::staged_error)
    }
}
