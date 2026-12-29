use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

#[path = "module_requests.rs"]
pub mod module_requests;

/// A research request running in this process that its caller could detach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightSidekick {
    pub caller_session: String,
    pub caller_harness: Option<String>,
    pub detached: bool,
    /// The relay key of the head tool call that started the request, so a stop
    /// of that head's turn can find it. `None` for calls with no such key.
    pub call_key: Option<String>,
    /// The calling head's turn stopped before the call's reply counted. A
    /// stopped request is never detached and its answer is never delivered.
    pub stopped: bool,
    /// What boot needs to rerun a detached request: the tasks JSON and the
    /// checkout it reads. Saved durably when the request moves to the
    /// background; `None` for rows recorded before restart-resume existed.
    pub request_json: Option<String>,
    pub caller_directory: Option<String>,
}
prefrontal_core::held_bytes!(InflightSidekick {
    caller_session,
    caller_harness,
    call_key,
    request_json,
    caller_directory
});

/// Research requests currently running in this process, by request id. The
/// lock makes detaching and finishing mutually exclusive: whichever happens
/// first decides whether the answer goes back on the caller's stream or out as
/// a notice, so it is delivered exactly one way.
#[derive(Debug, Default)]
pub struct SidekickInflight {
    pub entries: Mutex<HashMap<String, InflightSidekick>>,
    pub module_requests: Arc<module_requests::ModuleRequests>,
    shutting_down: AtomicBool,
    cancellations: Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>,
    /// Tells the call still waiting on a request that something else, such as
    /// a repeat of that call, moved the request to the background.
    detachments: Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>,
    suspensions: Mutex<HashMap<String, Arc<std::sync::atomic::AtomicBool>>>,
    module_queue: Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    worker_calls: Mutex<HashMap<String, watch::Sender<()>>>,
}

pub struct WorkerCallPublication(Arc<SidekickInflight>, String);

impl Drop for WorkerCallPublication {
    fn drop(&mut self) {
        self.0.worker_calls.lock().unwrap().remove(&self.1);
    }
}

impl SidekickInflight {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("sidekick.in_flight", &self.entries);
        self.module_requests.held_memory(report);
    }
}

/// What a detach request found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DetachOutcome {
    /// The request now runs in the background; its answer will arrive as a notice.
    Detached,
    /// It was already detached by an earlier call.
    AlreadyDetached,
    /// Nothing is running under that id: it finished (and its answer is on the
    /// caller's stream) or it never started here.
    NotRunning,
    /// The request belongs to another session.
    NotCaller,
    /// The calling head's turn stopped; the request is ending and gets no
    /// background record.
    Stopped,
    /// Recording the detach failed, so the request stays attached.
    Failed(String),
}

impl SidekickInflight {
    /// Cover the gaps on either side of the detachable request: the receipt is
    /// written before it starts and a foreground reply after it has ended.
    pub fn track_worker_call(self: &Arc<Self>, request: &str) -> WorkerCallPublication {
        self.worker_calls
            .lock()
            .unwrap()
            .insert(request.into(), watch::channel(()).0);
        WorkerCallPublication(self.clone(), request.into())
    }

    pub fn worker_call_publication(&self, request: &str) -> Option<watch::Receiver<()>> {
        self.worker_calls
            .lock()
            .unwrap()
            .get(request)
            .map(watch::Sender::subscribe)
    }

    /// Foreground module calls queue by session, without entering the agent
    /// inflight ledger where shutdown can detach a call into a notice.
    pub fn module_session_gate(&self, session: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut gates = self
            .module_queue
            .lock()
            .expect("sidekick module queue poisoned");
        gates.retain(|_, gate| gate.strong_count() > 0);
        if let Some(gate) = gates.get(session).and_then(std::sync::Weak::upgrade) {
            return gate;
        }
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        gates.insert(session.to_owned(), Arc::downgrade(&gate));
        gate
    }
    pub fn suspension(&self, request_id: &str) -> Arc<std::sync::atomic::AtomicBool> {
        self.suspensions
            .lock()
            .expect("sidekick suspensions poisoned")
            .entry(request_id.to_owned())
            .or_default()
            .clone()
    }

    pub fn is_suspended(&self, request_id: &str) -> bool {
        self.suspensions
            .lock()
            .expect("sidekick suspensions poisoned")
            .get(request_id)
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::SeqCst))
    }

    pub fn suspend(&self, request_id: &str) {
        let cancellations = self
            .cancellations
            .lock()
            .expect("sidekick cancellation registry poisoned");
        if let Some(cancel) = cancellations.get(request_id) {
            // An explicit cancellation already in flight still owns cleanup.
            if !*cancel.borrow() {
                self.suspension(request_id)
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = cancel.send(true);
            }
        }
    }

    pub fn begin(
        &self,
        request_id: &str,
        caller_session: &str,
        caller_harness: Option<&str>,
        call_key: Option<&str>,
    ) -> Result<tokio::sync::watch::Receiver<bool>, String> {
        self.begin_with_payload(request_id, caller_session, caller_harness, call_key, None)
    }

    pub fn begin_with_payload(
        &self,
        request_id: &str,
        caller_session: &str,
        caller_harness: Option<&str>,
        call_key: Option<&str>,
        recovery: Option<(String, String)>,
    ) -> Result<tokio::sync::watch::Receiver<bool>, String> {
        let mut entries = self.entries.lock().expect("sidekick inflight poisoned");
        if entries.contains_key(request_id) {
            return Err(format!("sidekick request {request_id} is already running"));
        }
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        let (request_json, caller_directory) = recovery.unzip();
        entries.insert(
            request_id.to_string(),
            InflightSidekick {
                caller_session: caller_session.to_string(),
                caller_harness: caller_harness.map(str::to_string),
                detached: false,
                call_key: call_key.map(str::to_string),
                stopped: false,
                request_json,
                caller_directory,
            },
        );
        self.detachments
            .lock()
            .expect("sidekick detachments poisoned")
            .insert(request_id.to_string(), tokio::sync::watch::channel(false).0);
        self.cancellations
            .lock()
            .expect("sidekick cancellation registry poisoned")
            .insert(request_id.to_string(), cancel);
        if let Some(publication) = self.worker_calls.lock().unwrap().get(request_id) {
            publication.send_replace(());
        }
        Ok(cancelled)
    }

    /// Turns true once the running request moves to the background, and stays
    /// readable after the request has ended.
    pub fn detachment(&self, request_id: &str) -> tokio::sync::watch::Receiver<bool> {
        self.detachments
            .lock()
            .expect("sidekick detachments poisoned")
            .get(request_id)
            .map(tokio::sync::watch::Sender::subscribe)
            .unwrap_or_else(|| tokio::sync::watch::channel(false).1)
    }

    /// Track a boot-resumed request as already detached: its durable row
    /// already exists, so no new record is written. Used only by the boot
    /// recovery pass, which owns the same request id the shutdown left.
    pub fn begin_resumed_detached(
        &self,
        entry: InflightSidekick,
        request_id: &str,
    ) -> Result<tokio::sync::watch::Receiver<bool>, String> {
        let mut entries = self.entries.lock().expect("sidekick inflight poisoned");
        if entries.contains_key(request_id) {
            return Err(format!("sidekick request {request_id} is already running"));
        }
        self.suspensions
            .lock()
            .expect("sidekick suspensions poisoned")
            .remove(request_id);
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        let mut entry = entry;
        entry.detached = true;
        entries.insert(request_id.to_string(), entry);
        self.cancellations
            .lock()
            .expect("sidekick cancellation registry poisoned")
            .insert(request_id.to_string(), cancel);
        Ok(cancelled)
    }

    /// Remove a request that stopped running, returning what it was.
    pub fn settle(&self, request_id: &str) -> Option<InflightSidekick> {
        let mut entries = self.entries.lock().expect("sidekick inflight poisoned");
        let entry = entries.remove(request_id);
        self.cancellations
            .lock()
            .expect("sidekick cancellation registry poisoned")
            .remove(request_id);
        self.suspensions
            .lock()
            .expect("sidekick suspensions poisoned")
            .remove(request_id);
        self.detachments
            .lock()
            .expect("sidekick detachments poisoned")
            .remove(request_id);
        entry
    }

    pub fn cancel(&self, request_id: &str) -> bool {
        // Only a running request owns a suspension entry: cancelling an id
        // that never started here must not insert one, or the entry stays
        // for the life of the process (only `settle` removes entries).
        let cancellations = self
            .cancellations
            .lock()
            .expect("sidekick cancellation registry poisoned");
        let Some(cancel) = cancellations.get(request_id) else {
            return false;
        };
        let signalled = cancel.send(true).is_ok();
        self.suspension(request_id)
            .store(false, std::sync::atomic::Ordering::SeqCst);
        signalled
    }

    /// A retry should only count a new signal, and should not create an inflight
    /// record for an already-ended request.
    pub fn cancel_once(&self, request_id: &str) -> bool {
        let cancellations = self
            .cancellations
            .lock()
            .expect("sidekick cancellation registry poisoned");
        let Some(cancel) = cancellations.get(request_id) else {
            return false;
        };
        if self.suspension(request_id).swap(false, Ordering::SeqCst) {
            return cancel.send(true).is_ok();
        }
        cancel.send_if_modified(|signal| {
            if *signal {
                return false;
            }
            *signal = true;
            true
        })
    }

    /// Stop the request a head tool call started, found by that call's relay
    /// key: mark it stopped, delete its background record if one was written,
    /// and fire its cancellation watch, which ends every session it runs.
    /// This runs under the entries lock that [`Self::detach`] persists under,
    /// so a stop and a detach of the same request cannot interleave: either
    /// the record exists and is deleted here, or the detach sees `stopped` and
    /// writes none. Returns whether a request was found.
    pub fn stop_call(
        &self,
        call_key: &str,
        delete_record: impl FnOnce(&str) -> Result<bool, String>,
    ) -> bool {
        let mut entries = self.entries.lock().expect("sidekick inflight poisoned");
        let Some((request_id, entry)) = entries
            .iter_mut()
            .find(|(_, entry)| entry.call_key.as_deref() == Some(call_key))
        else {
            return false;
        };
        entry.stopped = true;
        self.suspension(request_id)
            .store(false, std::sync::atomic::Ordering::SeqCst);
        if entry.detached {
            if let Err(error) = delete_record(request_id) {
                eprintln!("[sidekick] could not delete stopped request {request_id}: {error}");
            }
        }
        if let Some(cancel) = self
            .cancellations
            .lock()
            .expect("sidekick cancellation registry poisoned")
            .get(request_id)
        {
            let _ = cancel.send(true);
        }
        true
    }

    /// Mark a running request detached once `persist` has recorded it durably.
    /// A request whose head turn stopped is refused before anything is written.
    pub fn detach(
        &self,
        request_id: &str,
        caller_session: &str,
        persist: impl FnOnce(&InflightSidekick) -> Result<(), String>,
    ) -> DetachOutcome {
        let mut entries = self.entries.lock().expect("sidekick inflight poisoned");
        if self.shutting_down.load(Ordering::Relaxed) {
            return DetachOutcome::Stopped;
        }
        let Some(entry) = entries.get_mut(request_id) else {
            return DetachOutcome::NotRunning;
        };
        if entry.caller_session != caller_session {
            return DetachOutcome::NotCaller;
        }
        if entry.stopped {
            return DetachOutcome::Stopped;
        }
        if entry.detached {
            return DetachOutcome::AlreadyDetached;
        }
        if let Err(error) = persist(entry) {
            return DetachOutcome::Failed(error);
        }
        entry.detached = true;
        if let Some(signal) = self
            .detachments
            .lock()
            .expect("sidekick detachments poisoned")
            .get(request_id)
        {
            signal.send_replace(true);
        }
        DetachOutcome::Detached
    }

    /// The running requests that still answer their caller directly, each with the
    /// caller's session.
    pub fn attached(&self) -> Vec<(String, String)> {
        self.entries
            .lock()
            .expect("sidekick inflight poisoned")
            .iter()
            .filter(|(_, entry)| !entry.detached && !entry.stopped)
            .map(|(id, entry)| (id.clone(), entry.caller_session.clone()))
            .collect()
    }

    /// Prevent new detaches while handing sidekick items to boot, then suspend existing handlers.
    pub fn shut_down<T, E>(&self, hand_to_boot: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        let entries = self.entries.lock().expect("sidekick inflight poisoned");
        self.shutting_down.store(true, Ordering::Relaxed);
        let result = hand_to_boot()?;
        for id in entries.keys() {
            self.suspend(id);
        }
        Ok(result)
    }

    pub fn contains(&self, request_id: &str) -> bool {
        self.entries
            .lock()
            .expect("sidekick inflight poisoned")
            .contains_key(request_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancel_of_an_id_that_is_not_running_leaves_no_suspension_entry() {
        let inflight = SidekickInflight::default();
        assert!(!inflight.cancel("never-started"));
        assert!(!inflight
            .suspensions
            .lock()
            .expect("sidekick suspensions poisoned")
            .contains_key("never-started"));
    }

    #[test]
    fn cancel_of_a_running_request_still_suspends_it() {
        let inflight = SidekickInflight::default();
        let _running = inflight
            .begin("running-request", "session", None, None)
            .expect("begin running request");
        assert!(inflight.cancel("running-request"));
        assert!(inflight
            .suspensions
            .lock()
            .expect("sidekick suspensions poisoned")
            .contains_key("running-request"));
        inflight.settle("running-request");
    }
}
