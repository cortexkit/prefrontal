//! Scope-sync pokes and waiter barriers.
//!
//! Senders poke the sync loop when the scope set may have changed, and
//! waiters block until the daemon holds a scope at an epoch. Poke counts
//! are kept by Rust call site for the scope-sync health metric.

use super::*;

/// Leave a burst of change notifications in the same permit until the next pass.
pub(super) const POKE_PASS_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Default)]
pub(super) struct ScopePokes {
    pub(super) changes: Notify,
    by_source: Mutex<BTreeMap<(&'static str, u32), u64>>,
}

impl ScopePokes {
    pub(super) fn poke(&self, source: &'static Location<'static>) {
        // Count requests even when Notify coalesces them into one permit.
        *self
            .by_source
            .lock()
            .expect("scope poke counts poisoned")
            .entry((source.file(), source.line()))
            .or_default() += 1;
        self.changes.notify_one();
    }

    pub(super) fn counts(&self) -> BTreeMap<String, u64> {
        self.by_source
            .lock()
            .expect("scope poke counts poisoned")
            .iter()
            .map(|(&(file, line), &count)| (format!("{file}:{line}"), count))
            .collect()
    }
}

pub(super) fn scope_pokes() -> &'static ScopePokes {
    static POKES: OnceLock<ScopePokes> = OnceLock::new();
    POKES.get_or_init(ScopePokes::default)
}

/// Process-lifetime poke counts by Rust call site, before pass coalescing.
pub fn scope_sync_pokes_by_source() -> BTreeMap<String, u64> {
    scope_pokes().counts()
}

/// Tell the sync loop the scope set may have changed (a launch, a settle,
/// cancel, reject or discard, a head registration). The store already holds
/// the change; this requests a pass before the next periodic tick.
#[track_caller]
pub fn scope_set_changed() {
    scope_pokes().poke(Location::caller());
}

/// How long a sender waits for its session's scope to be synced before it
/// refuses to send. The scope is written with the task row and synced right
/// after; a sync takes one daemon round trip.
pub const SCOPE_SYNC_WAIT: Duration = Duration::from_secs(5);

/// Refusal code when a session's scope is not synced in time: core never
/// sends a scoped session's message unscoped instead.
pub const SEND_SCOPE_NOT_SYNCED: &str = "send_scope_not_synced";

/// Why a scope could not be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScopeWaitError {
    /// No sync loop runs in this process.
    NoOwner,
    /// Core runs unscoped on this connection.
    Unscoped(UnscopedReason),
    /// The daemon refused the record.
    Refused { code: String },
    /// The record was not applied within the bound.
    Timeout,
}

impl std::fmt::Display for ScopeWaitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoOwner => write!(f, "no scope sync runs in this process"),
            Self::Unscoped(UnscopedReason::NotSupported) => {
                write!(f, "the daemon does not support scopes")
            }
            Self::Unscoped(UnscopedReason::NotAuthority) => {
                write!(f, "core does not hold sync authority for its scopes")
            }
            Self::Refused { code } => write!(f, "the daemon refused the scope record: {code}"),
            Self::Timeout => write!(
                f,
                "the scope was not synced within {}s",
                SCOPE_SYNC_WAIT.as_secs()
            ),
        }
    }
}

/// Wait on `view` until `scope_ref` at `scope_epoch` is applied, or refuse.
pub async fn wait_until_synced(
    mut view: watch::Receiver<SyncedView>,
    scope_ref: &str,
    scope_epoch: u64,
    bound: Duration,
) -> Result<(), ScopeWaitError> {
    let decide = |view: &SyncedView| -> Option<Result<(), ScopeWaitError>> {
        if view.scopes.get(scope_ref) == Some(&scope_epoch) {
            return Some(Ok(()));
        }
        if let Some((epoch, code)) = view.refused.get(scope_ref) {
            if *epoch == scope_epoch {
                return Some(Err(ScopeWaitError::Refused { code: code.clone() }));
            }
        }
        view.unscoped
            .map(|reason| Err(ScopeWaitError::Unscoped(reason)))
    };
    let waited = tokio::time::timeout(bound, async {
        loop {
            if let Some(decided) = decide(&view.borrow_and_update()) {
                return decided;
            }
            if view.changed().await.is_err() {
                // The owner is gone: nothing will change any more.
                return decide(&view.borrow()).unwrap_or(Err(ScopeWaitError::Timeout));
            }
        }
    })
    .await;
    waited.unwrap_or(Err(ScopeWaitError::Timeout))
}

/// Wait until this process's sync loop has the daemon apply `scope_ref` at
/// `scope_epoch`, poking the loop first so the wait is one round trip.
#[track_caller]
pub fn wait_scope_synced(
    scope_ref: &str,
    scope_epoch: u64,
    bound: Duration,
) -> impl Future<Output = Result<(), ScopeWaitError>> + Send + '_ {
    let source = Location::caller();
    async move {
        let view = scope_view()?;
        scope_pokes().poke(source);
        wait_until_synced(view, scope_ref, scope_epoch, bound).await
    }
}

/// The task's live worker scope, after the daemon has applied its current epoch.
/// Catalog preflights and worker sends must wait on the same admission barrier.
#[track_caller]
pub fn synced_task_scope<'a>(
    store: &'a AlfonsoCoreStore,
    task_id: &'a str,
) -> impl Future<Output = Result<SessionScopeRow, String>> + Send + 'a {
    let source = Location::caller();
    async move {
        let row = store
            .session_scope_for_task(task_id)
            .map_err(|error| format!("read the worker's scope: {error}"))?
            .filter(|row| row.removed_at.is_none())
            .ok_or_else(|| format!("task {task_id} holds no live worker scope"))?;
        wait_scope_held_at(&row.scope_ref, row.scope_epoch, SCOPE_SYNC_WAIT, source)
            .await
            .map_err(|error| error.to_string())?;
        Ok(row)
    }
}

/// Wait until a sync pass that started after this call has finished and was
/// accepted, so a change made just before the call (for example a carrier
/// added to a live scope at the same epoch) has reached the daemon.
#[track_caller]
pub fn wait_next_sync_pass(bound: Duration) -> impl Future<Output = Result<(), ScopeWaitError>> {
    let source = Location::caller();
    async move {
        let waited = tokio::time::timeout(
            bound,
            wait_next_pass(scope_view()?, || scope_pokes().poke(source)),
        )
        .await;
        waited.unwrap_or(Err(ScopeWaitError::Timeout))
    }
}

/// [`wait_next_sync_pass`] without its bound, starting passes with `poke`.
pub(super) async fn wait_next_pass(
    view: watch::Receiver<SyncedView>,
    poke: impl Fn(),
) -> Result<(), ScopeWaitError> {
    wait_for_pass(view, poke, |_| true).await
}

/// Confirm that a full-set sync after a durable retirement omitted the scope.
#[track_caller]
pub fn wait_scope_removed(
    scope_ref: &str,
    bound: Duration,
) -> impl Future<Output = Result<(), ScopeWaitError>> + Send + '_ {
    let source = Location::caller();
    async move {
        tokio::time::timeout(
            bound,
            wait_for_pass(
                scope_view()?,
                || scope_pokes().poke(source),
                |view| {
                    !view.scopes.contains_key(scope_ref) && !view.refused.contains_key(scope_ref)
                },
            ),
        )
        .await
        .unwrap_or(Err(ScopeWaitError::Timeout))
    }
}

async fn wait_for_pass(
    mut view: watch::Receiver<SyncedView>,
    poke: impl Fn(),
    matches: impl Fn(&SyncedView) -> bool,
) -> Result<(), ScopeWaitError> {
    // A pass already running may have read the set before the change, so wait
    // for two completions past the current count: the running one, then ours.
    let start = view.borrow_and_update().passes;
    poke();
    loop {
        {
            let current = view.borrow_and_update();
            if let Some(reason) = current.unscoped {
                return Err(ScopeWaitError::Unscoped(reason));
            }
            if current.passes.wrapping_sub(start) >= 2
                && current.last_sync_outcome == LastSyncOutcome::Accepted
                && matches(&current)
            {
                return Ok(());
            }
        }
        if view.changed().await.is_err() {
            return Err(ScopeWaitError::Timeout);
        }
        // Start our pass once the one running at the call has finished. If
        // ours was not accepted, start exactly one more, so a one-off deferral
        // is still rescued within the bound. After that, passes come at the
        // loop's own interval: starting them back to back would only repeat
        // the same refusal.
        if view.borrow().passes.wrapping_sub(start) < 3 {
            poke();
        }
    }
}

/// Wait for the daemon to hold this scope at this epoch. Only request a sync
/// when the scope is not already held, so repeated scoped calls do not turn
/// into repeated store reconciles.
#[track_caller]
pub fn wait_scope_held(
    scope_ref: &str,
    scope_epoch: u64,
    bound: Duration,
) -> impl Future<Output = Result<(), ScopeWaitError>> + Send + '_ {
    // Capture the caller before entering the future, where track_caller has no effect.
    wait_scope_held_at(scope_ref, scope_epoch, bound, Location::caller())
}

pub(super) async fn wait_scope_held_at(
    scope_ref: &str,
    scope_epoch: u64,
    bound: Duration,
    source: &'static Location<'static>,
) -> Result<(), ScopeWaitError> {
    wait_until_held(scope_view()?, scope_ref, scope_epoch, bound, || {
        scope_pokes().poke(source)
    })
    .await
}

pub(super) fn scope_view() -> Result<watch::Receiver<SyncedView>, ScopeWaitError> {
    registered_view()
        .lock()
        .expect("scope view registration poisoned")
        .clone()
        .ok_or(ScopeWaitError::NoOwner)
}

pub(super) async fn wait_until_held(
    view: watch::Receiver<SyncedView>,
    scope_ref: &str,
    scope_epoch: u64,
    bound: Duration,
    poke: impl FnOnce(),
) -> Result<(), ScopeWaitError> {
    if view.borrow().scopes.get(scope_ref) == Some(&scope_epoch) {
        return Ok(());
    }
    poke();
    wait_until_synced(view, scope_ref, scope_epoch, bound).await
}

/// Run the sync loop for one daemon connection until `closed` resolves or
/// core goes unscoped: the full set first, then every change.
pub fn spawn_sync_loop<P: ScopeSyncPort + 'static>(
    owner: Arc<ScopeOwner<P>>,
    closed: impl Future<Output = ()> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let registration = owner.register_sync_loop();
    tokio::spawn(async move {
        let _registration = registration;
        run_sync_loop(&owner, &scope_pokes().changes, closed).await;
    })
}

pub(super) async fn run_sync_loop<P: ScopeSyncPort>(
    owner: &ScopeOwner<P>,
    changes: &Notify,
    closed: impl Future<Output = ()>,
) {
    tokio::pin!(closed);
    loop {
        let next_poke = tokio::time::Instant::now() + POKE_PASS_INTERVAL;
        let outcome = tokio::select! {
            _ = &mut closed => return,
            outcome = owner.sync_once(now_ms()) => outcome,
        };
        if let SyncOutcome::Unscoped(_) = outcome {
            closed.await;
            return;
        }
        tokio::select! {
            _ = &mut closed => return,
            _ = async {
                // Consume the permit only when a pass can start, so pokes that arrive
                // during the floor don't queue another pass behind it.
                tokio::time::sleep_until(next_poke).await;
                changes.notified().await;
            } => {}
            _ = tokio::time::sleep(SYNC_INTERVAL) => {}
        }
    }
}
