use prefrontal_core::held_memory::HeldBytes;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use tokio::{sync::watch, time::Instant};

const RETENTION: Duration = Duration::from_secs(10 * 60);
const ENDED_CAPACITY: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Queued,
    Running,
    Answered,
    Failed,
    Stopped,
}

impl State {
    fn unfinished(self) -> bool {
        matches!(self, Self::Queued | Self::Running)
    }
}

#[derive(Debug, Clone, Serialize)]
struct TaskSnapshot {
    task: usize,
    kind: &'static str,
    state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    steps: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_progress_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cached_input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_write_tokens: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RequestSnapshot {
    request_id: String,
    caller_session: String,
    title: String,
    started_at_ms: i64,
    tasks: Vec<TaskSnapshot>,
}

#[derive(Debug)]
struct Reader {
    snapshot: TaskSnapshot,
    stopped: watch::Sender<bool>,
    session_steps: HashMap<String, usize>,
}

#[derive(Debug)]
pub struct ModuleRequest {
    request_id: String,
    module_id: String,
    caller_session: String,
    title: String,
    started_at_ms: i64,
    readers: Mutex<Vec<Reader>>,
    all_stopped: watch::Sender<bool>,
}

impl ModuleRequest {
    fn snapshot(&self, readers: &[Reader]) -> RequestSnapshot {
        RequestSnapshot {
            request_id: self.request_id.clone(),
            caller_session: self.caller_session.clone(),
            title: self.title.clone(),
            started_at_ms: self.started_at_ms,
            tasks: readers
                .iter()
                .map(|reader| reader.snapshot.clone())
                .collect(),
        }
    }

    fn stop(&self, tasks: Option<&[usize]>) -> Result<RequestSnapshot, StopError> {
        let mut readers = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        validate(tasks, readers.len())?;
        for reader in &mut *readers {
            if reader.snapshot.state.unfinished()
                && tasks.is_none_or(|tasks| tasks.contains(&reader.snapshot.task))
            {
                reader.snapshot.state = State::Stopped;
                reader.stopped.send_replace(true);
            }
        }
        if readers
            .iter()
            .all(|reader| reader.snapshot.state == State::Stopped)
        {
            self.all_stopped.send_replace(true);
        }
        Ok(self.snapshot(&readers))
    }

    pub async fn until_stopped(&self, position: usize) {
        let mut stopped = self.readers.lock().unwrap_or_else(|e| e.into_inner())[position - 1]
            .stopped
            .subscribe();
        let _ = stopped.wait_for(|stopped| *stopped).await;
    }

    pub async fn until_all_stopped(&self) {
        let _ = self
            .all_stopped
            .subscribe()
            .wait_for(|stopped| *stopped)
            .await;
    }

    pub fn has_stopped_task(&self) -> bool {
        self.readers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|reader| reader.snapshot.state == State::Stopped)
    }

    pub fn is_stopped(&self, position: usize) -> bool {
        self.readers.lock().unwrap_or_else(|e| e.into_inner())[position - 1]
            .snapshot
            .state
            == State::Stopped
    }

    /// The reader's terminal result and a stop use the same lock. The winner
    /// can publish the result after releasing the lock.
    pub fn complete(&self, position: usize, answered: bool) -> bool {
        let mut readers = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        let snapshot = &mut readers[position - 1].snapshot;
        if !snapshot.state.unfinished() {
            return false;
        }
        snapshot.state = if answered {
            State::Answered
        } else {
            State::Failed
        };
        true
    }

    pub fn receipt_failed(&self, position: usize) {
        let mut readers = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        let snapshot = &mut readers[position - 1].snapshot;
        if snapshot.state == State::Answered {
            snapshot.state = State::Failed;
        }
    }

    pub fn model(&self, position: usize, model: String, running: bool) {
        let mut readers = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        let snapshot = &mut readers[position - 1].snapshot;
        if snapshot.state.unfinished() {
            snapshot.model = Some(model);
            if running {
                snapshot.state = State::Running;
            }
        }
    }

    pub fn progress(
        &self,
        position: usize,
        session: &str,
        steps: Option<usize>,
        at_ms: Option<i64>,
    ) {
        let mut readers = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        let reader = &mut readers[position - 1];
        if !reader.snapshot.state.unfinished() {
            return;
        }
        if let Some(steps) = steps {
            let previous = reader.session_steps.entry(session.into()).or_default();
            *previous = (*previous).max(steps);
            let total = reader.session_steps.values().sum();
            reader.snapshot.steps = (total > 0).then_some(total);
        }
        if reader.snapshot.steps.is_some() {
            reader.snapshot.last_progress_at_ms = reader.snapshot.last_progress_at_ms.max(at_ms);
        }
    }

    /// The three counts never overlap: `input` is what the prompt cache
    /// neither served nor stored.
    pub fn tokens(&self, position: usize, [input, cached, cache_write]: [Option<u64>; 3]) {
        let mut readers = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        let snapshot = &mut readers[position - 1].snapshot;
        if snapshot.state.unfinished() {
            snapshot.input_tokens = input;
            snapshot.cached_input_tokens = cached;
            snapshot.cache_write_tokens = cache_write;
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum StopError {
    NotFound,
    InvalidRequest,
}

fn validate(tasks: Option<&[usize]>, count: usize) -> Result<(), StopError> {
    if let Some(tasks) = tasks {
        let mut seen = BTreeSet::new();
        if tasks.is_empty()
            || tasks
                .iter()
                .any(|&task| task == 0 || task > count || !seen.insert(task))
        {
            return Err(StopError::InvalidRequest);
        }
    }
    Ok(())
}

#[derive(Debug)]
struct Ended {
    ended: Instant,
    module_id: String,
    snapshot: RequestSnapshot,
}

#[derive(Debug, Default)]
struct Requests {
    // Insertion order breaks ties between requests started in the same millisecond.
    open: Vec<Arc<ModuleRequest>>,
    ended: VecDeque<Ended>,
}

impl Requests {
    fn expire(&mut self, now: Instant) {
        while self
            .ended
            .front()
            .is_some_and(|entry| now.duration_since(entry.ended) >= RETENTION)
        {
            self.ended.pop_front();
        }
    }
}

#[derive(Debug)]
pub struct ModuleRequests {
    requests: Mutex<Requests>,
    ended_capacity: usize,
}

impl ModuleRequests {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured(
            "sidekick.ended_requests",
            &self.requests,
            |requests, meter| {
                let ended = requests.ended.iter().map(|ended| {
                    std::mem::size_of::<Ended>()
                        + ended.module_id.held_bytes(meter)
                        + prefrontal_core::held_memory::serialized_bytes(&ended.snapshot)
                });
                let ended: usize = ended.sum();
                (requests.ended.len() + requests.open.len(), ended)
            },
        );
    }
}

impl Default for ModuleRequests {
    fn default() -> Self {
        Self {
            requests: Mutex::default(),
            ended_capacity: ENDED_CAPACITY,
        }
    }
}

impl ModuleRequests {
    pub fn begin(
        self: &Arc<Self>,
        request_id: String,
        module_id: String,
        caller_session: String,
        title: String,
        started_at_ms: i64,
        kinds: impl Iterator<Item = &'static str>,
    ) -> OpenRequest {
        let readers = kinds
            .enumerate()
            .map(|(index, kind)| Reader {
                snapshot: TaskSnapshot {
                    task: index + 1,
                    kind,
                    state: State::Queued,
                    steps: None,
                    last_progress_at_ms: None,
                    model: None,
                    input_tokens: None,
                    cached_input_tokens: None,
                    cache_write_tokens: None,
                },
                stopped: watch::channel(false).0,
                session_steps: HashMap::new(),
            })
            .collect();
        let request = Arc::new(ModuleRequest {
            request_id,
            module_id,
            caller_session,
            title,
            started_at_ms,
            readers: Mutex::new(readers),
            all_stopped: watch::channel(false).0,
        });
        let mut requests = self.requests.lock().unwrap_or_else(|e| e.into_inner());
        requests.expire(Instant::now());
        requests.open.push(request.clone());
        OpenRequest {
            registry: self.clone(),
            request,
        }
    }

    pub fn list(&self, module: &str, session: Option<&str>) -> Vec<RequestSnapshot> {
        let open: Vec<_> = {
            let mut requests = self.requests.lock().unwrap_or_else(|e| e.into_inner());
            requests.expire(Instant::now());
            requests
                .open
                .iter()
                .filter(|request| {
                    request.module_id == module
                        && session.is_none_or(|session| request.caller_session == session)
                })
                .cloned()
                .collect()
        };
        let mut visible: Vec<_> = open
            .into_iter()
            .map(|request| {
                request.snapshot(&request.readers.lock().unwrap_or_else(|e| e.into_inner()))
            })
            .collect();
        visible.sort_by_key(|request| request.started_at_ms);
        visible
    }

    pub fn stop(
        &self,
        module: &str,
        request_id: &str,
        tasks: Option<&[usize]>,
    ) -> Result<RequestSnapshot, StopError> {
        let open = {
            let mut requests = self.requests.lock().unwrap_or_else(|e| e.into_inner());
            requests.expire(Instant::now());
            if let Some(request) = requests
                .open
                .iter()
                .find(|request| request.module_id == module && request.request_id == request_id)
            {
                request.clone()
            } else {
                let entry = requests
                    .ended
                    .iter()
                    .find(|entry| {
                        entry.module_id == module && entry.snapshot.request_id == request_id
                    })
                    .ok_or(StopError::NotFound)?;
                validate(tasks, entry.snapshot.tasks.len())?;
                return Ok(entry.snapshot.clone());
            }
        };
        open.stop(tasks)
    }
}

pub struct OpenRequest {
    registry: Arc<ModuleRequests>,
    pub request: Arc<ModuleRequest>,
}

impl Drop for OpenRequest {
    fn drop(&mut self) {
        let request = &self.request;
        let snapshot = {
            let mut readers = request.readers.lock().unwrap_or_else(|e| e.into_inner());
            // On a dropped caller or an engine failure, no unfinished reader can
            // publish an answer. Previously decided results stay as they were.
            for reader in &mut *readers {
                if reader.snapshot.state.unfinished() {
                    reader.snapshot.state = State::Failed;
                }
            }
            request.snapshot(&readers)
        };
        let mut requests = self
            .registry
            .requests
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        requests.expire(now);
        requests.open.retain(|entry| !Arc::ptr_eq(entry, request));
        requests.ended.push_back(Ended {
            ended: now,
            module_id: request.module_id.clone(),
            snapshot,
        });
        if requests.ended.len() > self.registry.ended_capacity {
            requests.ended.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn begin(registry: &Arc<ModuleRequests>, id: &str) -> OpenRequest {
        registry.begin(
            id.into(),
            "module".into(),
            "session".into(),
            "title".into(),
            1,
            ["explore", "map"].into_iter(),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn capacity_evicts_the_oldest_ended_entry_and_leaves_open_entries() {
        let registry = Arc::new(ModuleRequests {
            ended_capacity: 2,
            ..Default::default()
        });
        let open = begin(&registry, "open");
        for id in ["ended-one", "ended-two", "ended-three"] {
            drop(begin(&registry, id));
        }
        assert!(matches!(
            registry.stop("module", "ended-one", None),
            Err(StopError::NotFound)
        ));
        for id in ["ended-two", "ended-three"] {
            assert_eq!(
                registry.stop("module", id, None).unwrap().tasks[0].state,
                State::Failed
            );
        }
        assert_eq!(registry.list("module", None)[0].request_id, "open");
        assert!(Arc::ptr_eq(
            &open.request,
            &registry.requests.lock().unwrap().open[0]
        ));
        tokio::time::advance(RETENTION).await;
        assert!(matches!(
            registry.stop("module", "ended-two", None),
            Err(StopError::NotFound)
        ));
        assert_eq!(
            registry.stop("module", "open", None).unwrap().tasks[0].state,
            State::Stopped
        );
    }

    #[test]
    fn stop_and_publication_have_one_winner() {
        let registry = Arc::new(ModuleRequests::default());
        let open = begin(&registry, "request");
        assert!(open.request.complete(1, true));
        let stopped = registry.stop("module", "request", None).unwrap();
        assert_eq!(stopped.tasks[0].state, State::Answered);
        assert_eq!(stopped.tasks[1].state, State::Stopped);
        assert!(!open.request.complete(2, true));
    }

    #[test]
    fn task_facts_keep_the_steps_and_tokens_already_observed_at_stop() {
        let registry = Arc::new(ModuleRequests::default());
        let open = begin(&registry, "request");
        let reader = &open.request;
        reader.model(1, "provider/model".into(), true);
        reader.progress(1, "reader-one", Some(2), Some(10));
        reader.progress(1, "reader-one", Some(2), Some(10));
        reader.progress(1, "reader-two", Some(1), Some(20));
        reader.tokens(1, [None, Some(0), None]);
        let stopped = registry.stop("module", "request", Some(&[1])).unwrap();
        reader.progress(1, "reader-two", Some(2), Some(30));
        reader.tokens(1, [Some(12), Some(4), Some(7)]);
        let repeat = registry.stop("module", "request", Some(&[1])).unwrap();
        assert_eq!(
            serde_json::to_value(stopped).unwrap(),
            serde_json::to_value(&repeat).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&repeat.tasks[0]).unwrap(),
            serde_json::json!({
                "task":1, "kind":"explore", "state":"stopped", "steps":3,
                "last_progress_at_ms":20, "model":"provider/model", "cached_input_tokens":0,
            })
        );
    }
}
