use std::{collections::HashSet, sync::Arc, time::Duration};

use futures_util::{stream::FuturesUnordered, StreamExt};
use prefrontal_core_store::import_run::{
    ImportAdvance, ImportCall, ImportCheckpointCache, ImportConverting, ImportHeadCreate,
    ImportMessageProgress, ImportRole, ImportRowState, ImportRun, ImportRunState, ImportStep,
    HEAD_SLOT_TAKEN,
};
use prefrontal_core_store::{
    hire_request::hire_create_relay_key, AlfonsoCoreStore, CoreStoreError,
};
use tokio::sync::Mutex;

use crate::agent_identity_relay::IdentityRelay;

use super::{
    identity, policy, random_hex, FrozenPick, FrozenProject, ImportBinding, ImportRow, OwnerCall,
    OwnerOutcome, OwnerRequest, Owners, Sources, Value,
};
use policy::Disposition;

const MAX_RUNNING: usize = 3;
const OWNER_BUDGET: Duration = Duration::from_secs(15 * 60);
/// How long a program may answer that it doesn't know its models yet. It gives the
/// same answer for a model that it never offers, so a longer wait helps nobody.
const STARTING_PROGRAM_BUDGET: Duration = Duration::from_secs(3 * 60);
/// Converting a chat for its import has a limit of 15 minutes of its own. This
/// one is longer, so that the owner's refusal arrives and says what happened.
const PREPARE_BUDGET: Duration = Duration::from_secs(20 * 60);
/// Other modules need a moment to take in the packages of the install before.
const REINSTALL_PAUSE: Duration = Duration::from_secs(5);
/// Conversion counts shown in the app change faster than they are worth writing
/// to the store; one write per five seconds per row keeps watches calm.
const CONVERTING_WRITE_INTERVAL_MS: i64 = 5_000;
const LATE_REPLAY_TIMEOUT: Duration = Duration::from_secs(90);
const STORE_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

pub struct Driver {
    store: Arc<AlfonsoCoreStore>,
    relay: Arc<dyn IdentityRelay>,
    owners: Arc<dyn Owners>,
    sources: Arc<dyn Sources>,
    drive_gate: Mutex<()>,
}

impl Driver {
    /// Keep a single driver instance per store, and share it between the
    /// startup, start and retry tasks. Concurrent kicks wait for the instance
    /// gate, then reload the run so a retry racing the end of a run isn't lost.
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        relay: Arc<dyn IdentityRelay>,
        owners: Arc<dyn Owners>,
        sources: Arc<dyn Sources>,
    ) -> Self {
        Self {
            store,
            relay,
            owners,
            sources,
            drive_gate: Mutex::new(()),
        }
    }

    /// Drive or resume a persisted running import until it reaches a terminal
    /// state. Does nothing if the run is missing or already terminal.
    pub async fn run(&self, import_id: &str) -> Result<(), CoreStoreError> {
        let _driver = self.drive_gate.lock().await;
        let mut running = FuturesUnordered::new();
        let mut in_flight = HashSet::new();
        let mut checkpoints = ImportCheckpointCache::default();
        loop {
            let Some(run) = checkpoints.refresh(&self.store, import_id)? else {
                return Ok(());
            };
            if run.state != ImportRunState::Running {
                return Ok(());
            }
            if self.update_waiting(run)? {
                continue;
            }
            let running_rows = run
                .rows
                .iter()
                .filter(|row| row.state == ImportRowState::Running);
            if running_rows.clone().count() < MAX_RUNNING {
                if let Some(row) = run
                    .rows
                    .iter()
                    .find(|row| row.state == ImportRowState::Pending)
                {
                    let mut next = row.clone();
                    next.state = ImportRowState::Running;
                    self.apply(row, &next, None)?;
                    continue;
                }
            }
            for row in running_rows.take(MAX_RUNNING) {
                if in_flight.insert(row.row_id.clone()) {
                    let inputs = RowInputs::new(run, row)?;
                    running.push(self.drive_row(row.clone(), inputs));
                }
            }
            if let Some(result) = running.next().await {
                in_flight.remove(&result?);
            } else if self
                .store
                .finish_import_run(run, policy::can_retry(run), self.now())?
            {
                return Ok(());
            } else if self.store.import_run(import_id)?.as_ref() == Some(run) {
                return Err(invariant("import has no runnable row or failed dependency"));
            }
        }
    }

    fn now(&self) -> i64 {
        self.sources.now_ms()
    }

    fn update_waiting(&self, run: &ImportRun) -> Result<bool, CoreStoreError> {
        let mut changed = false;
        for row in run
            .rows
            .iter()
            .filter(|row| row.state == ImportRowState::Waiting)
        {
            let (project, head) = project_and_head(run, row)?;
            let waiting_on = if project.state != ImportRowState::Done {
                Some(&project.row_id)
            } else if row.role == Some(ImportRole::Hire)
                && head.role == Some(ImportRole::Head)
                && (head.agent_id.is_none() || head.step == ImportStep::Create)
            {
                Some(&head.row_id)
            } else {
                None
            };
            if waiting_on != row.waiting_on.as_ref() {
                let mut next = row.clone();
                next.waiting_on = waiting_on.cloned();
                if waiting_on.is_none() {
                    next.state = ImportRowState::Pending;
                }
                self.apply(row, &next, None)?;
                changed = true;
            }
        }
        Ok(changed)
    }

    async fn drive_row(&self, row: ImportRow, inputs: RowInputs) -> Result<String, CoreStoreError> {
        // A failed reply write can leave a committed attempt mark. Reload it
        // before resending so the owner sees the same idempotency key.
        let mut result = self.advance_call(&row, &inputs).await;
        for delay in STORE_RETRY_DELAYS {
            let Err(error) = result else {
                return Ok(row.row_id);
            };
            tracing::warn!(import_id = row.import_id, row_id = row.row_id, %error, "retrying import checkpoint");
            tokio::time::sleep(delay).await;
            result = match self.running_checkpoint(&row) {
                Ok(Some(current)) => self.advance_call(&current, &inputs).await,
                Ok(None) => return Ok(row.row_id),
                Err(error) => Err(error),
            };
        }
        if let Err(error) = result {
            tracing::error!(import_id = row.import_id, row_id = row.row_id, %error, "import checkpoint retry budget exhausted");
            if let Some(current) = self.running_checkpoint(&row)? {
                let call = pending_call(&current, step_calls(&current, inputs.pick.as_ref()));
                self.stop(
                    &current,
                    policy::failure(
                        &current,
                        call.map(Call::as_str),
                        "store_unavailable".into(),
                        Value::Null,
                        Disposition::KeepAttempt,
                        inputs.project.head.is_none(),
                    ),
                )?;
            }
        }
        Ok(row.row_id)
    }

    fn running_checkpoint(&self, row: &ImportRow) -> Result<Option<ImportRow>, CoreStoreError> {
        Ok(self
            .store
            .import_row(&row.import_id, &row.row_id)?
            .filter(|current| current.state == ImportRowState::Running))
    }

    async fn advance_call(
        &self,
        row: &ImportRow,
        inputs: &RowInputs,
    ) -> Result<(), CoreStoreError> {
        if row.step == ImportStep::Scope {
            let pick = inputs.pick()?;
            let harness = identity::launch_harness(pick);
            let broca_name = (harness == "broca")
                .then(|| format!("ses_{}", random_hex(self.sources.as_ref(), 16)));
            let mut next = row.clone();
            next.binding = Some(ImportBinding {
                runner_module: if harness == "broca" {
                    "broca"
                } else {
                    "thalamus-harness"
                }
                .into(),
                harness: harness.into(),
                native_session: broca_name.clone(),
                project_root: pick.project_root.clone(),
                model: pick.model.clone(),
                plan: Value::Null,
                plan_identity: String::new(),
                route_projection: None,
                catalog_guard: None,
                host_started_at_ms: None,
                adopted_at_ms: None,
                broca_session_name: broca_name,
            });
            enter_next_step(&mut next);
            if self.apply(row, &next, None)?
                && pick
                    .avatar
                    .as_ref()
                    .is_some_and(|avatar| avatar.version.is_none())
            {
                tracing::info!(
                    import_id = row.import_id,
                    row_id = row.row_id,
                    "skipped picked import avatar: missing version"
                );
            }
        } else {
            let calls = step_calls(row, inputs.pick.as_ref());
            if let Some(call) = pending_call(row, calls) {
                if call == Call::Owner(OwnerCall::Install)
                    && row.requires_preparation()
                    && prepared_id(row).is_none()
                {
                    return self.refresh_preparation(row);
                }
                // A mark means the request may already have been sent. An
                // expired snapshot is replaced only before the first send.
                if !row.calls.contains_key(call.as_str()) && self.refresh_expired(row, call)? {
                    return Ok(());
                }
                self.execute(row.clone(), inputs, calls, call).await?;
            } else {
                let mut next = row.clone();
                enter_next_step(&mut next);
                self.apply(row, &next, None)?;
            }
        }
        Ok(())
    }

    fn refresh_expired(&self, row: &ImportRow, call: Call) -> Result<bool, CoreStoreError> {
        if matches!(call, Call::Create | Call::Owner(OwnerCall::Install))
            && prepared(row)
                .and_then(|receipt| receipt["expires_at_ms"].as_i64())
                .is_some_and(|expiry| self.now() >= expiry)
        {
            let mut next = row.clone();
            next.step = ImportStep::Prepare;
            next.converting = None;
            next.calls.remove(call.as_str());
            self.apply(row, &next, None)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn refresh_preparation(&self, row: &ImportRow) -> Result<(), CoreStoreError> {
        let mut next = row.clone();
        policy::refresh_preparation(&mut next)?;
        next.converting = None;
        self.apply(row, &next, Some(Call::Owner(OwnerCall::Install)))?;
        Ok(())
    }

    /// Store the latest conversion counts while `prepare` says `running`.
    /// The first snapshot of a preparation writes at once; later ones write only
    /// when the counts changed and five seconds passed since the last write.
    /// Returns `false` when the row moved on without this write.
    fn record_converting(
        &self,
        row: &mut ImportRow,
        raw_progress: Option<&Value>,
    ) -> Result<bool, CoreStoreError> {
        let progress = raw_progress.and_then(conversion_progress);
        let now_ms = self.now();
        let should_write = match &row.converting {
            None => true,
            Some(stored) => {
                stored.progress != progress
                    && now_ms.saturating_sub(stored.recorded_at_ms) >= CONVERTING_WRITE_INTERVAL_MS
            }
        };
        if !should_write {
            return Ok(true);
        }
        let call = Call::Owner(OwnerCall::Prepare);
        let mut next = row.clone();
        next.converting = Some(ImportConverting {
            recorded_at_ms: now_ms,
            progress,
        });
        if self.apply(row, &next, Some(call))? {
            next.revision += 1;
            *row = next;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn execute(
        &self,
        mut row: ImportRow,
        inputs: &RowInputs,
        calls: &[Call],
        call: Call,
    ) -> Result<(), CoreStoreError> {
        let name = call.as_str();
        let derived_key = format!(
            "import:{}:{}:{name}:{}",
            row.import_id, row.row_id, row.attempt
        );
        let is_marked = row.calls.contains_key(name);
        if !is_marked {
            let mut attempted = row.clone();
            attempted.calls.insert(
                name.into(),
                ImportCall {
                    attempted_at_ms: self.now(),
                    request_key: Some(derived_key.clone()),
                    install_claimed: false,
                    reply: None,
                },
            );
            if !self.apply(&row, &attempted, Some(call))? {
                return Ok(());
            }
            attempted.revision += 1;
            row = attempted;
        }

        let mark = &row.calls[name];
        // Owned key: polling `prepare` updates `row.converting` between sends.
        let key = mark
            .request_key
            .clone()
            .unwrap_or_else(|| derived_key.clone());
        let attempted_at = mark.attempted_at_ms;
        let budget = if call == Call::Owner(OwnerCall::Prepare) {
            PREPARE_BUDGET
        } else {
            OWNER_BUDGET
        };
        let remaining = || {
            budget.saturating_sub(Duration::from_millis(
                self.now().saturating_sub(attempted_at).max(0) as u64,
            ))
        };
        // A restart after the retry budget elapsed can still recover an
        // answered snapshot operation. Give its checkpoint one exact replay;
        // only Thalamus knows whether the install took ownership before expiry.
        let late_replay = is_marked
            && row.requires_preparation()
            && matches!(call, Call::Owner(OwnerCall::Prepare | OwnerCall::Install))
            && remaining().is_zero();
        let started_at = tokio::time::Instant::now();
        let deadline = started_at
            + if late_replay {
                LATE_REPLAY_TIMEOUT
            } else {
                remaining()
            };
        let mut sent_calls = 0u64;
        let mut last_retry_code = None;
        let mut backoff = Duration::from_secs(5);
        let mut is_resend = is_marked;
        let mut may_have_sent = is_marked;
        // The persisted mark bounds retries across restarts. The monotonic
        // deadline also bounds a call that never answers or a clock that jumps.
        loop {
            let mut waiting_for_head = false;
            if call == Call::Create && row.role == Some(ImportRole::Head) {
                match self.store.replan_import_head(
                    &row,
                    &hire_create_relay_key(&key),
                    self.now(),
                )? {
                    ImportHeadCreate::Proceed => (),
                    ImportHeadCreate::WaitForHead => waiting_for_head = true,
                    ImportHeadCreate::Reload => return Ok(()),
                }
            }
            if (!late_replay && remaining().is_zero()) || tokio::time::Instant::now() >= deadline {
                break;
            }
            // Head replanning or a store write can have spent time after the
            // initial check. Only this invocation knows it has not sent yet.
            if !may_have_sent && self.refresh_expired(&row, call)? {
                return Ok(());
            }
            let outcome = if waiting_for_head {
                OwnerOutcome::Retry {
                    code: "import_waiting_for_project_head".into(),
                    retry_after: None,
                    progress: None,
                }
            } else {
                may_have_sent = true;
                sent_calls += 1;
                match tokio::time::timeout_at(
                    deadline,
                    self.send(&row, inputs, call, &key, is_resend),
                )
                .await
                {
                    Ok(result) => result?,
                    Err(_) => break,
                }
            };
            let outcome = match outcome {
                OwnerOutcome::Retry { code, .. }
                    if call == Call::Owner(OwnerCall::HostStart)
                        && code == "transient"
                        && started_at.elapsed() >= STARTING_PROGRAM_BUDGET =>
                {
                    OwnerOutcome::Stop {
                        code,
                        detail: serde_json::json!({"gave_up_after": {
                            "calls": sent_calls,
                            "elapsed_ms": started_at.elapsed().as_millis(),
                        }}),
                    }
                }
                outcome => outcome,
            };
            match outcome {
                OwnerOutcome::Done { reply, binding } => {
                    return self.save_reply(&row, calls, call, reply, binding);
                }
                OwnerOutcome::Stop { code, detail } => {
                    if call == Call::Owner(OwnerCall::Prepare) && policy::retiring_preparation(&row)
                    {
                        // The old prepare attempt was answered without a snapshot.
                        return self.start_fresh_check(&row);
                    }
                    if call == Call::Owner(OwnerCall::Install)
                        && code == "prepare_gone"
                        && row.requires_preparation()
                        && !claimed_install(&row)
                    {
                        return self.refresh_preparation(&row);
                    }
                    if call == Call::Owner(OwnerCall::SessionAdopt)
                        && code == "already_adopted"
                        && is_resend
                    {
                        return self.save_reply(
                            &row,
                            calls,
                            call,
                            serde_json::json!({"code": code, "detail": detail}),
                            None,
                        );
                    }
                    if call == Call::Create && identity::install_may_pass(&code, &detail) {
                        if let Some(next) = policy::reinstall(&row, self.now())? {
                            tokio::time::sleep(REINSTALL_PAUSE).await;
                            return self.apply(&row, &next, None).map(drop);
                        }
                    }
                    let disposition = policy::disposition(Some(name), &code);
                    return self.stop(
                        &row,
                        policy::failure(
                            &row,
                            Some(name),
                            code,
                            detail,
                            disposition,
                            inputs.project.head.is_none(),
                        ),
                    );
                }
                OwnerOutcome::Retry {
                    code,
                    retry_after,
                    progress,
                } => {
                    if !waiting_for_head {
                        last_retry_code = Some(code.clone());
                    }
                    if late_replay {
                        break;
                    }
                    if call == Call::Owner(OwnerCall::Prepare)
                        && row.step == ImportStep::Prepare
                        && code == "running"
                        && !self.record_converting(&mut row, progress.as_ref())?
                    {
                        return Ok(());
                    }
                    if call == Call::Create
                        && row.role == Some(ImportRole::Head)
                        && code == HEAD_SLOT_TAKEN
                    {
                        // The relay recorded the refusal. Recheck the plan before
                        // sending again, including after a crash here.
                        continue;
                    }
                    tracing::debug!(import_id = row.import_id, row_id = row.row_id, call = name, %code, "retrying import owner call");
                    // A running owner sets the poll interval, rather than asking
                    // the driver to back off from a failed call.
                    let delay = match (code.as_str(), retry_after) {
                        ("running", Some(delay)) => delay,
                        _ => {
                            let delay = backoff.max(retry_after.unwrap_or_default());
                            backoff = (backoff * 2).min(Duration::from_secs(300));
                            delay
                        }
                    }
                    .min(remaining());
                    let until = tokio::time::Instant::now();
                    tokio::time::sleep_until(
                        until + delay.min(deadline.saturating_duration_since(until)),
                    )
                    .await;
                    is_resend = true;
                }
            }
        }
        self.stop(
            &row,
            policy::failure(
                &row,
                Some(name),
                "owner_unavailable".into(),
                serde_json::json!({"gave_up_after": {
                    "calls": sent_calls,
                    "elapsed_ms": started_at.elapsed().as_millis(),
                    "last_retry_code": last_retry_code,
                }}),
                Disposition::KeepAttempt,
                inputs.project.head.is_none(),
            ),
        )
    }

    async fn send(
        &self,
        row: &ImportRow,
        inputs: &RowInputs,
        call: Call,
        key: &str,
        is_resend: bool,
    ) -> Result<OwnerOutcome, CoreStoreError> {
        match call {
            Call::Create => {
                identity::create(
                    self.store.as_ref(),
                    self.relay.as_ref(),
                    row,
                    &inputs.project,
                    inputs.pick()?,
                    key,
                )
                .await
            }
            Call::Avatar => {
                identity::avatar(
                    self.store.as_ref(),
                    self.relay.as_ref(),
                    row,
                    inputs.pick()?,
                    key,
                )
                .await
            }
            Call::Discard => {
                let id =
                    prepared_id(row).ok_or_else(|| invariant("discard needs a preparation"))?;
                Ok(self.owners.discard(id).await)
            }
            Call::Owner(call) => Ok(self
                .owners
                .call(OwnerRequest {
                    call,
                    row,
                    project: &inputs.project,
                    pick: inputs.pick.as_ref(),
                    request_key: key,
                    is_resend,
                })
                .await),
        }
    }

    fn save_reply(
        &self,
        row: &ImportRow,
        calls: &[Call],
        call: Call,
        reply: Value,
        updated_binding: Option<ImportBinding>,
    ) -> Result<(), CoreStoreError> {
        let mut next = row.clone();
        next.converting = None;
        match call {
            Call::Discard if reply["discarded"] == true => {
                if row.step == ImportStep::Prepare {
                    // This is an expired receipt, not an app retry. Reuse the
                    // tag floor Magic Context read from the source.
                    policy::refresh_preparation(&mut next)?;
                    self.apply(row, &next, Some(call))?;
                    return Ok(());
                }
                return self.start_fresh_check(row);
            }
            Call::Discard => {
                // Cleanup has no install attempt to resume. Do not request
                // another snapshot if the owner says it is in use.
                return self.stop(
                    row,
                    policy::failure(
                        row,
                        Some(call.as_str()),
                        "prepare_mismatch".into(),
                        reply,
                        Disposition::Final,
                        false,
                    ),
                );
            }
            Call::Create => {
                next.agent_id = reply
                    .pointer("/agent/agent_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
            }
            Call::Owner(OwnerCall::Compose) => {
                next.binding = Some(
                    updated_binding
                        .ok_or_else(|| invariant("import compose returned no binding"))?,
                );
            }
            Call::Owner(OwnerCall::Install)
                if row.binding.as_ref().is_some_and(|b| b.harness != "broca") =>
            {
                let session = reply["session_id_new"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| invariant("Thalamus install returned no session_id_new"))?;
                binding_mut(&mut next)?.native_session = Some(session.into());
            }
            Call::Owner(OwnerCall::HostStart) => {
                binding_mut(&mut next)?.host_started_at_ms = Some(self.now());
            }
            Call::Owner(OwnerCall::SessionAdopt) => {
                binding_mut(&mut next)?.adopted_at_ms = Some(self.now());
            }
            _ => (),
        }
        next.calls
            .get_mut(call.as_str())
            .ok_or_else(|| invariant("import call was not attempted"))?
            .reply = Some(reply);
        if !policy::retiring_preparation(row) && pending_call(&next, calls).is_none() {
            enter_next_step(&mut next);
        }
        self.apply(row, &next, Some(call))?;
        Ok(())
    }

    fn start_fresh_check(&self, row: &ImportRow) -> Result<(), CoreStoreError> {
        let mut next = row.clone();
        policy::start_fresh_check(&mut next)?;
        next.converting = None;
        self.apply(row, &next, None)?;
        Ok(())
    }

    fn apply(
        &self,
        row: &ImportRow,
        next: &ImportRow,
        call: Option<Call>,
    ) -> Result<bool, CoreStoreError> {
        match self.store.advance_import_row(row, next, self.now())? {
            ImportAdvance::Applied => Ok(true),
            ImportAdvance::Refused(error) => {
                let stop = policy::failure(
                    row,
                    call.map(Call::as_str),
                    error.code.into(),
                    error.detail,
                    policy::disposition(None, error.code),
                    false,
                );
                self.stop(row, stop)?;
                Ok(false)
            }
            ImportAdvance::Stale => Ok(false),
        }
    }

    fn stop(
        &self,
        row: &ImportRow,
        failure: prefrontal_core_store::import_run::ImportFailure,
    ) -> Result<(), CoreStoreError> {
        if failure.code == "plan_stale" {
            if let Some(next) = policy::recompose(row, self.now())? {
                return self.apply(row, &next, None).map(drop);
            }
        }
        let mut next = row.clone();
        next.converting = None;
        // A claimed install may have written the host session already. Keep
        // that fact through app Retry so we neither release nor replace it.
        if row.step == ImportStep::Install
            && row.requires_preparation()
            && failure.code == "unavailable"
        {
            if let Some(mark) = next.calls.get_mut(OwnerCall::Install.as_str()) {
                mark.install_claimed = true;
            }
        }
        next.state = ImportRowState::Failed;
        next.failure = Some(failure);
        match self.store.advance_import_row(row, &next, self.now())? {
            ImportAdvance::Applied => {
                if let Some(id) = prepared_id(row).filter(|_| !claimed_install(&next)) {
                    let owners = Arc::clone(&self.owners);
                    let id = id.to_owned();
                    // Report the stop even when Thalamus is unreachable. If the
                    // process exits before cleanup, the unused snapshot expires.
                    tokio::spawn(async move { discard(owners.as_ref(), &id).await });
                }
                Ok(())
            }
            ImportAdvance::Stale => Ok(()),
            ImportAdvance::Refused(error) => Err(invariant(error.code)),
        }
    }
}

fn prepared_id(row: &ImportRow) -> Option<&str> {
    prepared(row)?["prepare_id"]
        .as_str()
        .filter(|id| !id.is_empty())
}

fn claimed_install(row: &ImportRow) -> bool {
    row.calls
        .get(OwnerCall::Install.as_str())
        .is_some_and(|mark| mark.install_claimed)
}

/// Read `{done, total}` from another module leniently: negative, fractional or
/// non-number counts, or `done > total`, mean no progress rather than a failure.
fn conversion_progress(progress: &Value) -> Option<ImportMessageProgress> {
    let done_messages = progress.get("done")?.as_u64()?;
    let all_messages = progress.get("total")?.as_u64()?;
    (done_messages <= all_messages).then_some(ImportMessageProgress {
        done_messages,
        all_messages,
    })
}

fn prepared(row: &ImportRow) -> Option<&Value> {
    row.calls
        .get(OwnerCall::Prepare.as_str())?
        .reply
        .as_ref()?
        .get("prepared")
}

async fn discard(owners: &dyn Owners, prepare_id: &str) {
    for backoff in [
        Duration::ZERO,
        Duration::from_secs(1),
        Duration::from_secs(2),
    ] {
        tokio::time::sleep(backoff).await;
        match tokio::time::timeout(Duration::from_secs(90), owners.discard(prepare_id)).await {
            Ok(OwnerOutcome::Done { .. }) => return,
            Ok(OwnerOutcome::Stop { code, .. }) => {
                tracing::warn!(%code, "import preparation discard refused");
                return;
            }
            Ok(OwnerOutcome::Retry { .. }) | Err(_) => (),
        }
    }
    tracing::warn!("import preparation discard retry budget exhausted");
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Call {
    Create,
    Avatar,
    Discard,
    Owner(OwnerCall),
}

impl Call {
    fn as_str(self) -> &'static str {
        match self {
            Self::Create => identity::CREATE,
            Self::Avatar => identity::AVATAR,
            Self::Discard => "discard",
            Self::Owner(call) => call.as_str(),
        }
    }
}

fn step_calls(row: &ImportRow, pick: Option<&FrozenPick>) -> &'static [Call] {
    use Call::*;
    use OwnerCall::*;
    let broca = pick.is_some_and(|pick| pick.chat.harness == "oh-my-pi");
    match row.step {
        ImportStep::Knowledge => &[Owner(Knowledge)],
        ImportStep::Create
            if pick
                .and_then(|pick| pick.avatar.as_ref()?.version)
                .is_some() =>
        {
            &[Create, Avatar]
        }
        ImportStep::Create => &[Create],
        ImportStep::Scope => &[],
        ImportStep::Check if policy::retiring_preparation(row) && prepared_id(row).is_some() => {
            &[Discard]
        }
        ImportStep::Check if policy::retiring_preparation(row) => &[Owner(Prepare)],
        ImportStep::Check => &[Owner(Check)],
        ImportStep::Prepare if prepared_id(row).is_some() => &[Discard],
        ImportStep::Prepare => &[Owner(Prepare)],
        ImportStep::Install if broca => &[Owner(ListSources), Owner(Install)],
        ImportStep::Install => &[Owner(Install)],
        ImportStep::CodeHistory => &[Owner(CodeHistory)],
        ImportStep::History => &[Owner(History)],
        ImportStep::FirstView => &[Owner(FirstView)],
        ImportStep::Adopt if broca => &[
            Owner(Compose),
            Owner(Record),
            Owner(SyncBinding),
            Owner(AwaitFirstSend),
            Owner(RegisterSession),
        ],
        ImportStep::Adopt => &[
            Owner(Compose),
            Owner(Record),
            Owner(SyncBinding),
            Owner(HostStart),
            Owner(SessionAdopt),
            Owner(RegisterSession),
        ],
    }
}

fn pending_call(row: &ImportRow, calls: &[Call]) -> Option<Call> {
    calls.iter().copied().find(|call| {
        !row.calls
            .get(call.as_str())
            .is_some_and(|mark| mark.reply.is_some())
    })
}

fn binding_mut(row: &mut ImportRow) -> Result<&mut ImportBinding, CoreStoreError> {
    row.binding
        .as_mut()
        .ok_or_else(|| invariant("import call needs a binding"))
}

fn enter_next_step(row: &mut ImportRow) {
    row.converting = None;
    row.step = match row.step {
        ImportStep::Knowledge | ImportStep::Adopt => {
            row.state = ImportRowState::Done;
            return;
        }
        ImportStep::Create => ImportStep::Scope,
        ImportStep::Scope
            if row
                .calls
                .get(OwnerCall::Check.as_str())
                .is_some_and(|mark| mark.reply.is_some()) =>
        {
            ImportStep::Install
        }
        ImportStep::Scope => ImportStep::Check,
        ImportStep::Check if row.is_initial_preflight() => ImportStep::Prepare,
        ImportStep::Check => ImportStep::Install,
        ImportStep::Prepare if row.binding.is_some() => ImportStep::Install,
        ImportStep::Prepare => ImportStep::Create,
        ImportStep::Install => ImportStep::CodeHistory,
        ImportStep::CodeHistory => ImportStep::History,
        ImportStep::History => ImportStep::FirstView,
        ImportStep::FirstView => ImportStep::Adopt,
    };
}

fn invariant(message: &str) -> CoreStoreError {
    CoreStoreError::new(message.into())
}

struct RowInputs {
    project: FrozenProject,
    pick: Option<FrozenPick>,
}

impl RowInputs {
    fn new(run: &ImportRun, row: &ImportRow) -> Result<Self, CoreStoreError> {
        let project = frozen_project(run, row)?;
        let pick = if row.role.is_some() {
            Some(
                project
                    .head
                    .iter()
                    .chain(&project.hires)
                    .find(|pick| pick.row_id == row.row_id)
                    .ok_or_else(|| invariant("import row has no frozen pick"))?
                    .clone(),
            )
        } else {
            None
        };
        Ok(Self {
            project: project.clone(),
            pick,
        })
    }

    fn pick(&self) -> Result<&FrozenPick, CoreStoreError> {
        self.pick
            .as_ref()
            .ok_or_else(|| invariant("chat call requires a pick"))
    }
}

fn frozen_project<'a>(
    run: &'a ImportRun,
    row: &ImportRow,
) -> Result<&'a FrozenProject, CoreStoreError> {
    run.projects
        .iter()
        .find(|project| project.project_id == row.project_id)
        .ok_or_else(|| invariant("import row has no frozen project"))
}

fn project_and_head<'a>(
    run: &'a ImportRun,
    row: &ImportRow,
) -> Result<(&'a ImportRow, &'a ImportRow), CoreStoreError> {
    let project = frozen_project(run, row)?;
    let head = project
        .head
        .as_ref()
        .ok_or_else(|| invariant("waiting chat has no frozen head pick"))?;
    let find_row = |id| {
        run.rows
            .iter()
            .find(|row| row.row_id == id)
            .ok_or_else(|| invariant("import dependency row not found"))
    };
    Ok((
        find_row(project.row_id.as_str())?,
        find_row(head.row_id.as_str())?,
    ))
}
