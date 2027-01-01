//! Keeps the store's clock, and puts right what a store that went back can't know.
//!
//! The repairs run beside everything else, and the clock stands still until the store's own
//! repairs are done. A stop before that finds the same difference at the next start, so
//! each one changes nothing the second time.

use crate::{
    bus::{reader_recovery, BusClient},
    manager_runtime::ManagerRuntime,
};
use prefrontal_base::store_clock::{StoreClock, WentBack, INTERVAL};
use prefrontal_core_store::{AlfonsoCoreStore, MissingAskPush};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

/// Other modules start beside this one and may take a while to answer. After this time the
/// repairs go on without them: what they would have said is then as good as lost.
const ANSWER_WAIT: Duration = Duration::from_secs(10 * 60);
const ANSWER_RETRY: Duration = Duration::from_secs(10);
const REPAIR_RETRY: Duration = Duration::from_secs(60);

/// The clock with what had to happen before the timers and the connections start.
pub struct Started {
    clock: StoreClock,
    pending: LocalRepairs,
    /// The questions that got their time again and have to ring again.
    ring: Vec<MissingAskPush>,
    /// The Fonsos without a chat that the older copy already knew. They didn't join later.
    known_without_chat: HashSet<String>,
}

#[derive(Default)]
struct LocalRepairs {
    newest_chats: bool,
    rewinds: bool,
    runner_holds: bool,
    countdowns: bool,
    known_without_chat: bool,
}

impl LocalRepairs {
    fn pending(&self) -> bool {
        self.newest_chats
            || self.rewinds
            || self.runner_holds
            || self.countdowns
            || self.known_without_chat
    }
}

fn try_local_repair<T, E: std::fmt::Display>(
    pending: &mut bool,
    repair: impl FnOnce() -> Result<T, E>,
) -> Option<T> {
    if !*pending {
        return None;
    }
    match repair() {
        Ok(result) => {
            *pending = false;
            Some(result)
        }
        Err(error) => {
            tracing::warn!(%error, "the repairs for an older store aren't done; they are tried again");
            None
        }
    }
}

impl Started {
    fn repair_locally(&mut self, store: &AlfonsoCoreStore, from: i64, now: i64) {
        let pending = &mut self.pending;
        try_local_repair(&mut pending.newest_chats, || {
            store.stage_follow_newest_rollback(from, now)
        });
        if try_local_repair(&mut pending.rewinds, || store.stage_bus_reader_rewinds()).is_some() {
            store.set_rollback_bus_rewinds_pending(false);
        }
        try_local_repair(&mut pending.runner_holds, || {
            store.mark_live_runner_head_holds_unknown()
        });
        if let Some(ring) = try_local_repair(&mut pending.countdowns, || {
            store.restart_user_veto_countdowns(now)
        }) {
            self.ring = ring;
            store.set_rollback_veto_reset_pending(false);
        }
        if let Some(heads) = try_local_repair(&mut pending.known_without_chat, || {
            store.fonsos_here_without_chat()
        }) {
            self.known_without_chat = heads.into_iter().map(|(id, _)| id).collect();
        }
    }
}

/// Compare the store with its clock. After going back, stop every default from applying before
/// a timer can take it. `outside` is the clock's file in the state folder, `computer` the ID that the daemon gave this computer.
pub fn start(
    store: &AlfonsoCoreStore,
    folder: &Path,
    outside: Option<PathBuf>,
    computer: Option<&str>,
    now: i64,
) -> Result<Started, String> {
    let clock = StoreClock::read(store, folder, outside, computer, now)?;
    let mut started = Started {
        clock,
        pending: LocalRepairs::default(),
        ring: Vec::new(),
        known_without_chat: HashSet::new(),
    };
    if let Some(WentBack { from, to }) = started.clock.went_back() {
        eprintln!("[prefrontal] WARN: the store is an older copy: what happened between {from} and {to} (Unix ms) is missing in it");
        store.set_rollback_veto_reset_pending(true);
        store.set_rollback_bus_rewinds_pending(true);
        started.pending = LocalRepairs {
            newest_chats: true,
            rewinds: true,
            runner_holds: true,
            countdowns: true,
            known_without_chat: true,
        };
        started.repair_locally(store, from, now);
    }
    Ok(started)
}

pub fn spawn(
    manager: Arc<ManagerRuntime>,
    store: Arc<AlfonsoCoreStore>,
    started: Started,
    reader_connection: watch::Receiver<Option<BusClient>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run(
        manager,
        store,
        started,
        reader_connection,
        crate::clock::now_ms,
    ))
}

async fn run(
    manager: Arc<ManagerRuntime>,
    store: Arc<AlfonsoCoreStore>,
    started: Started,
    reader_connection: watch::Receiver<Option<BusClient>>,
    clock: impl Fn() -> i64,
) {
    tokio::join!(
        run_clock(&manager, &store, started, reader_connection, &clock),
        check_thawed_heads(&store, &clock),
    );
}

async fn check_thawed_heads(store: &AlfonsoCoreStore, clock: &impl Fn() -> i64) {
    let mut tick = tokio::time::interval(REPAIR_RETRY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        if let Err(error) = store.stage_thawed_follow_newest_checks(clock()) {
            tracing::warn!(%error, "the repairs for an older store aren't done; they are tried again");
        }
    }
}

async fn run_clock(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    mut started: Started,
    reader_connection: watch::Receiver<Option<BusClient>>,
    clock: &impl Fn() -> i64,
) {
    if let Some(back) = started.clock.went_back() {
        loop {
            for ask in std::mem::take(&mut started.ring) {
                ring_again(manager, store, &ask, clock()).await;
            }
            if !started.pending.pending() {
                break;
            }
            tokio::time::sleep(REPAIR_RETRY).await;
            started.repair_locally(store, back.from, clock());
        }
        while let Err(error) = repair_store(manager, store, &started, back, clock).await {
            tracing::warn!(%error, "the repairs for an older store aren't done; they are tried again");
            tokio::time::sleep(REPAIR_RETRY).await;
        }
        // Checkpoint the completed store repairs without awaiting a broker observation.
        if let Err(error) = started.clock.note(store, clock()) {
            crate::log_throttle::throttled!(warn, "store.clock", error.clone(); %error, "the store's time couldn't be written");
        }
    }
    let mut tick = tokio::time::interval(INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let bus = reader_connection.borrow().clone();
        if let Err(error) = note(&started.clock, store, bus.as_ref(), clock).await {
            crate::log_throttle::throttled!(warn, "store.clock", error.clone(); %error, "the store's time couldn't be written");
        }
    }
}

async fn note(
    store_clock: &StoreClock,
    store: &AlfonsoCoreStore,
    bus: Option<&BusClient>,
    clock: &impl Fn() -> i64,
) -> Result<(), String> {
    let noted = async {
        if let Some(bus) = bus {
            // Before a rewind, the broker can confirm deliveries that the restored store never handled.
            let waiting = store
                .pending_bus_reader_rewinds()
                .map_err(|error| error.to_string())?;
            let mut positions = reader_recovery::confirmed_positions(bus).await;
            positions.retain(|(kind, _)| !waiting.iter().any(|(stream, _)| kind == stream));
            store
                .note_bus_reader_positions(&positions)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }
    .await;
    store_clock.note(store, clock())?;
    noted
}

async fn ring_again(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    asked: &MissingAskPush,
    now: i64,
) {
    use crate::push_sender::{ask_delivery_eligible, ask_delivery_key, PlannedAskPush, PushKind};
    use prefrontal_core_store::presence_delivery::AskPresenceTarget;
    // It may have been answered or withdrawn while the other questions rang.
    let open = matches!(
        prefrontal_core::ask::store::AskStore::get(store, &asked.ask.request_id),
        Ok(Some(ask)) if ask.answered_at.is_none() && ask.canceled_at.is_none()
    );
    if !open || !ask_delivery_eligible(&asked.ask) {
        return;
    }
    let form = store
        .get_ask_form(&asked.ask.request_id)
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "a question that rings again shows no form on the phone");
            None
        });
    let push = PlannedAskPush {
        ask: asked.ask.clone(),
        kind: PushKind::Delivery,
        event_at_ms: asked.event_at_ms,
        delivery_key: Some(ask_delivery_key(
            &asked.ask.request_id,
            asked.revision,
            asked.round,
        )),
        form,
        thread_update_text: None,
        presence_target: Some(AskPresenceTarget::Revision(asked.revision)),
    };
    manager.push_ask_transition(&push, now).await;
}

async fn repair_store(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    started: &Started,
    WentBack { from, to }: WentBack,
    clock: &impl Fn() -> i64,
) -> Result<(), String> {
    let until = Instant::now() + ANSWER_WAIT;
    let results = async {
        read_late_results(manager, store, until).await?;
        store
            .report_results_missing_since(from, to, clock())
            .map_err(|error| error.to_string())
    };
    let notice = async {
        while !store.entorhinal_residence_is_current() && Instant::now() < until {
            tokio::time::sleep(ANSWER_RETRY).await;
        }
        let joined = store
            .fonsos_here_without_chat()
            .map_err(|error| error.to_string())?
            .into_iter()
            .filter(|(id, _)| !started.known_without_chat.contains(id))
            .map(|(_, name)| name)
            .collect::<Vec<_>>();
        store
            .send_set_back_notice(from, to, &joined, clock())
            .map_err(|error| error.to_string())
    };
    let (results, notice) = tokio::join!(results, notice);
    results.and(notice)
}

/// Read every provider that owes a result once. One that isn't there yet is asked again.
async fn read_late_results(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    until: Instant,
) -> Result<(), String> {
    let mut waiting = store
        .late_result_providers()
        .map_err(|error| error.to_string())?;
    loop {
        let mut failed = Vec::new();
        for provider in waiting {
            if let Err(error) = manager
                .core_ctx
                .head_tools
                .drain_late_results(&provider)
                .await
            {
                tracing::warn!(%provider, %error, "the late results couldn't be read yet");
                failed.push(provider);
            }
        }
        if failed.is_empty() || Instant::now() >= until {
            return Ok(());
        }
        waiting = failed;
        tokio::time::sleep(ANSWER_RETRY).await;
    }
}

#[cfg(test)]
mod tests;
