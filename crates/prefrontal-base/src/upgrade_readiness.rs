//! Scoped traffic waits on the scope owner's connection state. A turn orders
//! admission on one route; it does not hold a request slot or serialize replies.

use std::collections::HashMap;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::Poll;
use std::time::Duration;

use subc_client_rs::{CallError, CallOptions, ScopeSelector};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};
use tokio::sync::{watch, Mutex as AsyncMutex, OwnedMutexGuard};
use tokio::time::Instant;

use super::{RunScopeOwner, SyncedView};

#[derive(Default)]
struct OwnerRegistration {
    registered: Option<Arc<dyn RunScopeOwner>>,
    // Scoped retries still need the terminal decision while shutdown owns it.
    failed: Option<Weak<dyn RunScopeOwner>>,
}

fn current_owner_slot() -> &'static Mutex<OwnerRegistration> {
    static OWNER: OnceLock<Mutex<OwnerRegistration>> = OnceLock::new();
    OWNER.get_or_init(Mutex::default)
}

pub(super) fn registered_view() -> &'static Mutex<Option<watch::Receiver<SyncedView>>> {
    static VIEW: OnceLock<Mutex<Option<watch::Receiver<SyncedView>>>> = OnceLock::new();
    VIEW.get_or_init(|| Mutex::new(None))
}

pub fn current_scope_owner() -> Option<Arc<dyn RunScopeOwner>> {
    current_owner_slot()
        .lock()
        .expect("current scope owner poisoned")
        .registered
        .clone()
}

pub(crate) fn current_readiness_owner() -> Option<Arc<dyn RunScopeOwner>> {
    let owner = current_owner_slot()
        .lock()
        .expect("current scope owner poisoned");
    owner
        .registered
        .clone()
        .or_else(|| owner.failed.as_ref().and_then(Weak::upgrade))
}

pub fn set_current_scope_owner(owner: Arc<dyn RunScopeOwner>) {
    let mut current = current_owner_slot()
        .lock()
        .expect("current scope owner poisoned");
    *registered_view()
        .lock()
        .expect("scope view registration poisoned") = Some(owner.synced_view());
    current.registered = Some(owner);
    current.failed = None;
}

/// Closing an old connection must not erase the owner of its replacement.
pub fn clear_current_scope_owner(owner: &Arc<dyn RunScopeOwner>) -> bool {
    clear_scope_owner_registration(owner.as_ref())
}

pub(super) fn clear_scope_owner_registration(owner: &dyn RunScopeOwner) -> bool {
    clear_registration(owner, false)
}

pub(super) fn clear_failed_scope_owner_registration(owner: &dyn RunScopeOwner) {
    clear_registration(owner, true);
}

fn clear_registration(owner: &dyn RunScopeOwner, failed: bool) -> bool {
    let mut current = current_owner_slot()
        .lock()
        .expect("current scope owner poisoned");
    if current
        .registered
        .as_ref()
        .is_some_and(|registered| std::ptr::addr_eq(registered.as_ref(), owner))
    {
        let registered = current.registered.take().expect("registration matched");
        current.failed = failed.then(|| Arc::downgrade(&registered));
        *registered_view()
            .lock()
            .expect("scope view registration poisoned") = None;
        true
    } else {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Readiness {
    Waiting,
    Ready(u64),
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Publication {
    Pending,
    Unavailable,
    Current,
    Ended,
}

/// A view of the state used by scope sync and scope opens, not a second
/// readiness decision. The first poll that captures the wire shares its lock.
pub trait RunScopeReadiness: Send + Sync {
    fn changed(&self) -> watch::Receiver<()>;
    fn readiness(&self) -> Readiness;
    fn resend_generation(&self) -> Option<ResendGeneration> {
        None
    }
    fn publication(&self, selector: &ScopeSelector) -> Publication;
    fn wait_for_repair<'a>(
        &'a self,
        _selector: &'a ScopeSelector,
        _deadline: Instant,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(std::future::pending())
    }
    fn start_if_ready(&self, generation: u64, start: &mut dyn FnMut()) -> bool;
    fn start_if_resend_ready(&self, generation: u64, start: &mut dyn FnMut()) -> bool {
        self.resend_generation() == Some(ResendGeneration::Ready(generation))
            && self.start_if_ready(generation, start)
    }
}

pub const UPGRADE_RESEND_BACKOFF: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResendGeneration {
    Ready(u64),
    // After the daemon's upgrade notice the old connection still works, but resends
    // wait for the replacement connection.
    Retiring { current: u64, target: u64 },
    Starting(u64),
    Failed,
}

impl ResendGeneration {
    fn target(self) -> Option<u64> {
        match self {
            Self::Retiring { target, .. } | Self::Starting(target) => Some(target),
            Self::Ready(_) | Self::Failed => None,
        }
    }
}

pub(crate) fn is_upgrade_refusal(body: &ErrorBody) -> bool {
    body.code == subc_protocol::error_codes::MODULE_RELOADING
        && body
            .detail
            .as_ref()
            .and_then(|detail| detail["reason"].as_str())
            == Some("daemon_upgrade")
}

pub(crate) fn is_upgrade_call_refusal(error: &CallError) -> bool {
    match error {
        CallError::Module(body) => is_upgrade_refusal(body),
        CallError::RouteDead(body) => is_upgrade_refusal(body),
        _ => crate::route_open::refusal_body(&error).is_some_and(is_upgrade_refusal),
    }
}

pub(crate) fn upgrade_gap_open(owner: Option<&dyn RunScopeReadiness>) -> bool {
    matches!(
        owner.and_then(RunScopeReadiness::resend_generation),
        Some(ResendGeneration::Retiring { .. } | ResendGeneration::Starting(_))
    )
}

/// Wait only after the transport proves this attempt was not delivered. The
/// caller owns the original request, its cancellation and its deadline.
pub(crate) async fn wait_to_resend(
    owner: Option<&dyn RunScopeReadiness>,
    attempt: Option<ResendGeneration>,
    scope: Option<&ScopeSelector>,
    deadline: Instant,
) -> Result<bool, HoldError> {
    let (Some(owner), Some(attempt)) = (owner, attempt) else {
        return Ok(false);
    };
    let mut changed = owner.changed();
    let backoff = Instant::now() + UPGRADE_RESEND_BACKOFF;
    let mut same_ready = matches!(attempt, ResendGeneration::Ready(_));
    let mut target = attempt.target();
    loop {
        let Some(state) = owner.resend_generation() else {
            return Ok(false);
        };
        if state == ResendGeneration::Failed {
            return Err(HoldError::ProcessExit);
        }
        if Instant::now() >= deadline {
            return Err(HoldError::Deadline);
        }
        target = target.max(state.target());
        if let ResendGeneration::Ready(generation) = state {
            if scope.is_some_and(|scope| owner.publication(scope) == Publication::Ended) {
                return Err(HoldError::ScopeEnded);
            }
            if target.is_none_or(|target| generation >= target)
                && (!same_ready || state != attempt || Instant::now() >= backoff)
            {
                return Ok(true);
            }
        } else {
            same_ready = false;
        }
        let until = if same_ready {
            deadline.min(backoff)
        } else {
            deadline
        };
        if let Ok(result) = tokio::time::timeout_at(until, changed.changed()).await {
            result.map_err(|_| HoldError::ProcessExit)?;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldError {
    ProcessExit,
    ScopeEnded,
    Deadline,
}

impl std::fmt::Display for HoldError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ProcessExit => "the daemon connection closed before the request was sent",
            Self::ScopeEnded => "the scope ended before the request was sent",
            Self::Deadline => "the request deadline passed before the request was sent",
        })
    }
}

impl std::error::Error for HoldError {}

impl From<HoldError> for CallError {
    fn from(error: HoldError) -> Self {
        CallError::NotSent(Box::new(error))
    }
}

pub(crate) fn outgoing_key(
    target: &RouteTarget,
    identity: &BindIdentity,
    scope: &ScopeSelector,
) -> String {
    format!("outgoing:{target:?}:{identity:?}:{scope:?}")
}

fn queue(key: String) -> Arc<AsyncMutex<()>> {
    type Queues = Mutex<HashMap<String, Weak<AsyncMutex<()>>>>;
    static QUEUES: OnceLock<Queues> = OnceLock::new();
    let mut queues = QUEUES
        .get_or_init(Mutex::default)
        .lock()
        .expect("scoped admission queues poisoned");
    queues.retain(|_, queue| queue.strong_count() != 0);
    if let Some(queue) = queues.get(&key).and_then(Weak::upgrade) {
        return queue;
    }
    let queue = Arc::new(AsyncMutex::new(()));
    queues.insert(key, Arc::downgrade(&queue));
    queue
}

pub struct Turn<'a> {
    owner: Option<&'a dyn RunScopeReadiness>,
    permit: Option<OwnedMutexGuard<()>>,
    deadline: Option<Instant>,
    last_attempt: Option<ResendGeneration>,
    resending: bool,
}

impl<'a> Turn<'a> {
    pub async fn acquire(
        owner: Option<&'a dyn RunScopeReadiness>,
        key: String,
        deadline: Option<Instant>,
    ) -> Result<Self, HoldError> {
        let permit = match owner {
            Some(_) => Some(bounded(deadline, queue(key).lock_owned()).await?),
            None => None,
        };
        Ok(Self {
            owner,
            permit,
            deadline,
            last_attempt: None,
            resending: false,
        })
    }

    pub async fn ready(&self, selector: Option<&ScopeSelector>) -> Result<u64, HoldError> {
        let Some(owner) = self.owner else {
            return if self.expired() {
                Err(HoldError::Deadline)
            } else {
                Ok(0)
            };
        };
        let mut changed = owner.changed();
        loop {
            let state = owner.readiness();
            if state == Readiness::Failed {
                return Err(HoldError::ProcessExit);
            }
            if self.expired() {
                return Err(HoldError::Deadline);
            }
            let wait_for_repair = match state {
                Readiness::Ready(generation)
                    if !(self.resending && upgrade_gap_open(Some(owner))) =>
                {
                    match selector
                        .filter(|_| generation != 0)
                        .map(|scope| owner.publication(scope))
                    {
                        None | Some(Publication::Current) => return Ok(generation),
                        Some(Publication::Ended) => return Err(HoldError::ScopeEnded),
                        Some(Publication::Pending) => selector.zip(self.deadline),
                        Some(Publication::Unavailable) => None,
                    }
                }
                _ => None,
            };
            let next_change = bounded(self.deadline, changed.changed());
            if let Some((selector, deadline)) = wait_for_repair {
                tokio::select! {
                    biased;
                    result = next_change => { result?.map_err(|_| HoldError::ProcessExit)?; }
                    () = owner.wait_for_repair(selector, deadline) => {}
                }
            } else {
                next_change.await?.map_err(|_| HoldError::ProcessExit)?;
            }
        }
    }

    fn expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    pub(crate) fn options(&self, mut options: CallOptions) -> CallOptions {
        if let Some(deadline) = self.deadline {
            options.timeout = options
                .timeout
                .min(deadline.saturating_duration_since(Instant::now()));
        }
        options
    }

    pub(crate) fn last_attempt(&self) -> Option<ResendGeneration> {
        self.last_attempt
    }

    pub(crate) fn set_resending(&mut self, resending: bool) {
        self.resending = resending;
    }

    pub(crate) fn unscoped_resend(owner: &'a dyn RunScopeReadiness, deadline: Instant) -> Self {
        Self {
            owner: Some(owner),
            permit: None,
            deadline: Some(deadline),
            last_attempt: None,
            resending: true,
        }
    }

    /// For a request, None means its future was never polled, so neither the
    /// send nor any record of possible delivery has started. Only an unopened
    /// or retired binding can go back through admission and rebind.
    pub async fn start<F: Future + Send>(
        &mut self,
        generation: u64,
        release: bool,
        future: F,
    ) -> Option<F::Output> {
        let mut future = std::pin::pin!(future);
        let mut started = false;
        let owner = self.owner;
        let start = poll_fn(|cx| {
            if started && release {
                return future.as_mut().poll(cx).map(Some);
            }
            if self.expired() {
                return Poll::Ready(None);
            }
            let mut result = Poll::Pending;
            let mut first_poll = || {
                result = future.as_mut().poll(cx);
            };
            if let Some(owner) = self.owner {
                let attempt = (!started).then(|| owner.resend_generation()).flatten();
                let admitted = if self.resending {
                    owner.start_if_resend_ready(generation, &mut first_poll)
                } else {
                    owner.start_if_ready(generation, &mut first_poll)
                };
                if !admitted {
                    return Poll::Ready(None);
                }
                if !started {
                    self.last_attempt = attempt;
                }
            } else {
                first_poll();
            }
            started = true;
            if release {
                self.permit.take();
            }
            result.map(Some)
        });
        if release || owner.is_none() {
            return start.await;
        }
        // The SDK can retry route.open. Stop polling it when the connection is
        // replaced so it cannot retry before the replacement is ready.
        let owner = owner.expect("checked above");
        let retired = async {
            let mut changed = owner.changed();
            while owner.readiness() == Readiness::Ready(generation) {
                if changed.changed().await.is_err() {
                    break;
                }
            }
        };
        tokio::select! {
            biased;
            () = retired => None,
            result = start => result,
        }
    }
}

pub(crate) fn deadline(timeout: Duration) -> Instant {
    Instant::now() + timeout
}

pub(crate) fn is_current(generation: u64) -> bool {
    current_readiness_owner()
        .as_deref()
        .and_then(RunScopeOwner::upgrade_readiness)
        .map_or(generation == 0, |owner| {
            owner.readiness() == Readiness::Ready(generation)
        })
}

/// Poll admission before detaching a reply waiter. The transport captures its
/// wire during that poll; spawning first would leave a gap after the connection check.
pub(crate) async fn start_background<F>(
    future: F,
) -> Result<F::Output, tokio::task::JoinHandle<F::Output>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let mut future = Box::pin(future);
    let first = poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await;
    match first {
        Poll::Ready(result) => Ok(result),
        Poll::Pending => Err(tokio::spawn(future)),
    }
}

async fn bounded<T>(
    deadline: Option<Instant>,
    future: impl Future<Output = T>,
) -> Result<T, HoldError> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, future)
            .await
            .map_err(|_| HoldError::Deadline),
        None => Ok(future.await),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::scope_owner::{AcceptedApply, PublicationCoordinator, RunScopeChange};
    use subc_client_rs::{async_trait, ScopeCallError};
    use subc_protocol::Principal;

    pub(crate) struct Owner {
        state: Mutex<(Readiness, Publication)>,
        resend: Mutex<Option<ResendGeneration>>,
        changed: watch::Sender<()>,
    }

    impl Owner {
        pub(crate) fn new(state: Readiness) -> Self {
            Self {
                state: Mutex::new((state, Publication::Current)),
                resend: Mutex::new(None),
                changed: watch::channel(()).0,
            }
        }

        pub(crate) fn set(&self, readiness: Readiness, publication: Publication) {
            *self.state.lock().unwrap() = (readiness, publication);
            self.changed.send_replace(());
        }

        pub(crate) fn set_resend(&self, generation: ResendGeneration) {
            *self.resend.lock().unwrap() = Some(generation);
            self.set(
                match generation {
                    ResendGeneration::Ready(current)
                    | ResendGeneration::Retiring { current, .. } => Readiness::Ready(current),
                    ResendGeneration::Starting(_) => Readiness::Waiting,
                    ResendGeneration::Failed => Readiness::Failed,
                },
                Publication::Current,
            );
        }
    }

    impl RunScopeReadiness for Owner {
        fn changed(&self) -> watch::Receiver<()> {
            self.changed.subscribe()
        }
        fn readiness(&self) -> Readiness {
            self.state.lock().unwrap().0
        }
        fn resend_generation(&self) -> Option<ResendGeneration> {
            *self.resend.lock().unwrap()
        }
        fn publication(&self, _: &ScopeSelector) -> Publication {
            self.state.lock().unwrap().1
        }
        fn start_if_ready(&self, generation: u64, start: &mut dyn FnMut()) -> bool {
            let state = self.state.lock().unwrap();
            if state.0 != Readiness::Ready(generation) {
                return false;
            }
            start();
            true
        }
    }

    #[async_trait]
    impl RunScopeOwner for Owner {
        fn upgrade_readiness(&self) -> Option<&dyn RunScopeReadiness> {
            Some(self)
        }
        fn synced_view(&self) -> watch::Receiver<SyncedView> {
            watch::channel(SyncedView::default()).1
        }
        fn scope_apply_supported(&self) -> bool {
            true
        }
        fn coordinator(&self) -> Arc<PublicationCoordinator> {
            Arc::new(PublicationCoordinator::default())
        }
        fn next_generation(&self, _: i64) -> u64 {
            unreachable!()
        }
        async fn apply_run_scope(
            &self,
            _: u64,
            _: RunScopeChange,
        ) -> Result<AcceptedApply, ScopeCallError> {
            unreachable!()
        }
    }

    pub(crate) struct Registered(Arc<dyn RunScopeOwner>);

    pub(crate) fn upgrade_refusal() -> ErrorBody {
        let mut refusal = ErrorBody::new(
            subc_protocol::error_codes::MODULE_RELOADING,
            "upgrade fence",
        );
        refusal.detail = Some(serde_json::json!({"reason":"daemon_upgrade"}));
        refusal
    }

    #[tokio::test(start_paused = true)]
    async fn resend_targets_the_announced_generation_even_during_backoff() {
        let owner = Owner::new(Readiness::Ready(0));
        let generation = ResendGeneration::Ready(0);
        owner.set_resend(generation);
        let expires = deadline(Duration::from_secs(5));
        let mut retry = Box::pin(wait_to_resend(
            Some(&owner),
            Some(generation),
            None,
            expires,
        ));
        assert!(futures_util::poll!(&mut retry).is_pending());
        owner.set_resend(ResendGeneration::Retiring {
            current: 0,
            target: 1,
        });
        tokio::time::advance(UPGRADE_RESEND_BACKOFF).await;
        assert!(futures_util::poll!(&mut retry).is_pending());
        owner.set_resend(ResendGeneration::Ready(0));
        assert!(
            futures_util::poll!(&mut retry).is_pending(),
            "cannot resume on the announced generation's predecessor"
        );
        owner.set_resend(ResendGeneration::Starting(1));
        assert!(futures_util::poll!(&mut retry).is_pending());

        let mut target = Box::pin(wait_to_resend(
            Some(&owner),
            Some(ResendGeneration::Starting(1)),
            None,
            expires,
        ));
        assert!(futures_util::poll!(&mut target).is_pending());
        let ready = Instant::now();
        owner.set_resend(ResendGeneration::Ready(1));
        assert_eq!(retry.await, Ok(true));
        assert_eq!(target.await, Ok(true));
        assert_eq!(
            Instant::now(),
            ready,
            "no extra backoff on target readiness"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn resend_cannot_survive_scope_end_deadline_or_reconnect_failure() {
        let owner = Owner::new(Readiness::Ready(0));
        let generation = ResendGeneration::Ready(0);
        let scope = selector();
        owner.set_resend(generation);
        assert_eq!(
            wait_to_resend(Some(&owner), None, Some(&scope), Instant::now()).await,
            Ok(false)
        );
        assert_eq!(
            wait_to_resend(
                Some(&owner),
                Some(generation),
                Some(&scope),
                deadline(Duration::from_millis(499))
            )
            .await,
            Err(HoldError::Deadline)
        );
        owner.set(Readiness::Ready(0), Publication::Ended);
        assert_eq!(
            wait_to_resend(
                Some(&owner),
                Some(generation),
                Some(&scope),
                deadline(Duration::from_secs(1))
            )
            .await,
            Err(HoldError::ScopeEnded)
        );
        owner.set_resend(ResendGeneration::Failed);
        assert_eq!(
            wait_to_resend(
                Some(&owner),
                Some(generation),
                Some(&scope),
                deadline(Duration::from_secs(1))
            )
            .await,
            Err(HoldError::ProcessExit)
        );
    }

    impl Registered {
        pub(crate) fn install(owner: Arc<Owner>) -> Self {
            let owner: Arc<dyn RunScopeOwner> = owner;
            set_current_scope_owner(owner.clone());
            Self(owner)
        }
    }

    impl Drop for Registered {
        fn drop(&mut self) {
            clear_current_scope_owner(&self.0);
        }
    }

    pub(crate) fn selector() -> ScopeSelector {
        ScopeSelector::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            "held-scope",
            Some(1),
        )
    }

    #[test]
    fn failed_upgrade_clears_the_owner_after_the_old_loop_exits() {
        use crate::scope_owner::{AcceptedSync, ScopeOwner, ScopeSyncPort};
        use subc_protocol::scope::ScopeRecord;

        struct NoWire;
        #[async_trait]
        impl ScopeSyncPort for NoWire {
            async fn scope_sync(
                &self,
                _: u64,
                _: Vec<ScopeRecord>,
            ) -> Result<AcceptedSync, ScopeCallError> {
                panic!("registration does not send a sync")
            }
        }
        let scratch = prefrontal_core_store::ScratchDir::new("hold-owner");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                prefrontal_core::MODULE_ID,
                scratch.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let owner = Arc::new(ScopeOwner::new(
            Arc::new(store),
            NoWire,
            prefrontal_core::MODULE_ID,
        ));
        let retiring_loop = owner.register_sync_loop();
        owner.retain_scope_owner_for_upgrade();
        drop(retiring_loop);
        let held = current_scope_owner().expect("old loop exit must leave the owner registered");
        owner.begin_scope_reconnect(1);
        assert_eq!(
            held.upgrade_readiness().unwrap().readiness(),
            Readiness::Waiting
        );
        owner.fail_scope_reconnect();
        assert_eq!(
            held.upgrade_readiness().unwrap().readiness(),
            Readiness::Failed
        );
        assert!(
            current_scope_owner().is_none(),
            "failure must not leave an owner registered"
        );
        assert_eq!(
            current_readiness_owner()
                .unwrap()
                .upgrade_readiness()
                .unwrap()
                .readiness(),
            Readiness::Failed
        );
        drop(held);
        drop(owner);
        assert!(
            current_readiness_owner().is_none(),
            "the terminal lookup must not retain the owner"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn scoped_turns_keep_arrival_order_and_skip_withdrawn_work() {
        let owner = Owner::new(Readiness::Waiting);
        let scope = selector();
        let sent = Mutex::new(Vec::new());
        let send = |n| {
            let (owner, scope, sent) = (&owner, &scope, &sent);
            async move {
                let mut turn = Turn::acquire(
                    Some(owner),
                    "ordered".into(),
                    Some(deadline(Duration::from_secs(5))),
                )
                .await
                .unwrap();
                let generation = turn.ready(Some(scope)).await.unwrap();
                assert_eq!(generation, 1);
                turn.start(generation, true, async { sent.lock().unwrap().push(n) })
                    .await
                    .unwrap();
            }
        };
        let mut first = Box::pin(send(1));
        let mut withdrawn = Box::pin(send(2));
        let mut last = Box::pin(send(3));
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut withdrawn).is_pending());
        assert!(futures_util::poll!(&mut last).is_pending());
        drop(withdrawn);
        owner.set(Readiness::Ready(1), Publication::Pending);
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(sent.lock().unwrap().is_empty());
        owner.set(Readiness::Ready(1), Publication::Current);
        assert!(futures_util::poll!(&mut last).is_pending());
        first.await;
        last.await;
        assert_eq!(*sent.lock().unwrap(), [1, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_retired_open_is_dropped_and_expired_or_ended_work_is_not_sent() {
        let owner = Owner::new(Readiness::Ready(0));
        let scope = selector();
        let mut turn = Turn::acquire(
            Some(&owner),
            "retired".into(),
            Some(deadline(Duration::from_secs(1))),
        )
        .await
        .unwrap();
        {
            let mut open = Box::pin(turn.start(0, false, std::future::pending::<()>()));
            assert!(futures_util::poll!(&mut open).is_pending());
            owner.set(Readiness::Waiting, Publication::Current);
            assert_eq!(open.await, None);
        }
        owner.set(Readiness::Ready(1), Publication::Ended);
        assert_eq!(turn.ready(Some(&scope)).await, Err(HoldError::ScopeEnded));
        owner.set(Readiness::Waiting, Publication::Current);
        assert_eq!(turn.ready(Some(&scope)).await, Err(HoldError::Deadline));
        owner.set(Readiness::Failed, Publication::Current);
        let error = turn.ready(Some(&scope)).await.unwrap_err();
        assert_eq!(error, HoldError::ProcessExit);
        assert!(matches!(CallError::from(error), CallError::NotSent(_)));
    }
}
