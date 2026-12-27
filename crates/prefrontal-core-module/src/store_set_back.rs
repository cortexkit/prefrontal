//! Keeps the store's clock, and puts right what a store that went back can't know.
//!
//! The repairs run beside everything else, and the clock stands still until all of them are
//! done. A stop before that finds the same difference at the next start and repeats them, so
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
    /// The questions that got their time again and have to ring again.
    ring: Vec<MissingAskPush>,
    /// The Fonsos without a chat that the older copy already knew. They didn't join later.
    known_without_chat: HashSet<String>,
}

/// Compare the store with its clock. After going back, stop every default from applying before
/// a timer can take it. `computer` is the ID that the daemon gave this computer.
pub fn start(
    store: &AlfonsoCoreStore,
    folder: &Path,
    computer: Option<&str>,
    now: i64,
) -> Result<Started, String> {
    let clock = StoreClock::read(store, folder, computer, now)?;
    let mut started = Started {
        clock,
        ring: Vec::new(),
        known_without_chat: HashSet::new(),
    };
    if let Some(WentBack { from, to }) = started.clock.went_back() {
        eprintln!("[prefrontal] WARN: the store is an older copy: what happened between {from} and {to} (Unix ms) is missing in it");
        store
            .mark_live_runner_head_holds_unknown()
            .map_err(|error| error.to_string())?;
        started.ring = store
            .restart_user_veto_countdowns(now)
            .map_err(|error| error.to_string())?;
        started.known_without_chat = store
            .fonsos_here_without_chat()
            .map_err(|error| error.to_string())?
            .into_iter()
            .map(|(id, _)| id)
            .collect();
    }
    Ok(started)
}

pub fn spawn(
    manager: Arc<ManagerRuntime>,
    store: Arc<AlfonsoCoreStore>,
    started: Started,
    connection_file: PathBuf,
    reader_connection: watch::Receiver<Option<BusClient>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run(
        manager,
        store,
        started,
        reader_recovery::DaemonRewind(connection_file),
        reader_connection,
        crate::clock::now_ms,
    ))
}

async fn run(
    manager: Arc<ManagerRuntime>,
    store: Arc<AlfonsoCoreStore>,
    started: Started,
    rewind: impl reader_recovery::RewindRoute,
    reader_connection: watch::Receiver<Option<BusClient>>,
    clock: impl Fn() -> i64,
) {
    if let Some(back) = started.clock.went_back() {
        for ask in &started.ring {
            ring_again(&manager, &store, ask, clock()).await;
        }
        repair(&manager, &store, &started, back, &rewind, &clock).await;
    }
    let mut tick = tokio::time::interval(INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let bus = reader_connection.borrow().clone();
        if let Err(error) = note(&started.clock, &store, bus.as_ref(), &clock).await {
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
    if let Some(bus) = bus {
        let positions = reader_recovery::confirmed_positions(bus).await;
        store
            .note_bus_reader_positions(&positions)
            .map_err(|error| error.to_string())?;
    }
    store_clock.note(store, clock())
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

async fn repair(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    started: &Started,
    back: WentBack,
    rewind: &impl reader_recovery::RewindRoute,
    clock: &impl Fn() -> i64,
) {
    let store_repairs = async {
        while let Err(error) = repair_store(manager, store, started, back, clock).await {
            tracing::warn!(%error, "the repairs for an older store aren't done; they are tried again");
            tokio::time::sleep(REPAIR_RETRY).await;
        }
    };
    tokio::join!(store_repairs, rewind_readers(store, rewind));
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

async fn rewind_readers(store: &AlfonsoCoreStore, route: &impl reader_recovery::RewindRoute) {
    let mut waiting = loop {
        match store.bus_reader_positions() {
            Ok(positions) => break positions,
            Err(error) => {
                crate::log_throttle::throttled!(warn, "bus.rewind.positions", error.to_string(); %error, "the saved bus reader positions couldn't be read yet");
                tokio::time::sleep(REPAIR_RETRY).await;
            }
        }
    };
    if waiting.is_empty() {
        return;
    }
    let mut declared = false;
    loop {
        let answer = async {
            while !declared {
                match route.declared().await {
                    Ok(false) => return,
                    Ok(true) => declared = true,
                    Err(error) => {
                        crate::log_throttle::throttled!(warn, "bus.rewind.declaration", error; %error, "the bus rewind declaration couldn't be read yet");
                        tokio::time::sleep(ANSWER_RETRY).await;
                    }
                }
            }
            while !waiting.is_empty() {
                let mut index = 0;
                while let Some(&(stream, after_seq)) = waiting.get(index) {
                    match route.rewind(stream, after_seq).await {
                        Ok(reply) => {
                            eprintln!(
                                "[prefrontal] bus reader rewind: stream={} outcome={} after_seq={} previous_ack_floor={:?} from_seq={:?} lost={}",
                                stream.as_str(), reply.outcome, after_seq, reply.previous_ack_floor, reply.from_seq, reply.lost,
                            );
                            waiting.remove(index);
                        }
                        Err(error) => {
                            crate::log_throttle::throttled!(warn, "bus.rewind.request", format!("{}: {error}", stream.as_str()); stream = stream.as_str(), after_seq, %error, "the bus reader rewind hasn't answered yet");
                            index += 1;
                        }
                    }
                }
                if !waiting.is_empty() {
                    tokio::time::sleep(ANSWER_RETRY).await;
                }
            }
        };
        if tokio::time::timeout(ANSWER_WAIT, answer).await.is_ok() {
            return;
        }
        // Leave the store clock unchanged so a restart detects the setback and retries.
        tokio::time::sleep(REPAIR_RETRY).await;
    }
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
