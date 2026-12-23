use super::{Counted, NativeChild};
use std::{
    io,
    ops::{Deref, DerefMut},
    sync::{mpsc, Mutex},
    thread,
    time::{Duration, Instant},
};

const POLL: Duration = Duration::from_millis(100);
type Waiter = Box<dyn FnMut() -> bool + Send>;
static QUEUE: Mutex<Option<mpsc::Sender<Waiter>>> = Mutex::new(None);

fn sender() -> io::Result<mpsc::Sender<Waiter>> {
    let mut slot = QUEUE.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(tx) = slot.as_ref() {
        return Ok(tx.clone());
    }
    let (tx, rx) = mpsc::channel();
    thread::Builder::new()
        .name("process-tree-reaper".into())
        .spawn(move || poll_roots(rx))?;
    *slot = Some(tx.clone());
    Ok(tx)
}

fn poll_roots(rx: mpsc::Receiver<Waiter>) {
    let mut roots = Vec::new();
    loop {
        if roots.is_empty() {
            let Ok(root) = rx.recv() else { return };
            roots.push(root);
        }
        let next_poll = Instant::now() + POLL;
        // A busy queue must not postpone waiting on roots already in the set.
        while let Some(left) = next_poll.checked_duration_since(Instant::now()) {
            match rx.recv_timeout(left) {
                Ok(root) => roots.push(root),
                Err(_) => break,
            }
        }
        roots.retain_mut(|try_reap| !try_reap());
    }
}

fn finished(child: &mut impl NativeChild) -> bool {
    match child.try_wait() {
        Ok(status) => status.is_some(),
        Err(error) => error.raw_os_error() == Some(libc::ECHILD),
    }
}

fn hand_off(mut child: impl NativeChild, stopped: bool, kill_on_drop: bool) {
    if finished(&mut child) {
        return;
    }
    if kill_on_drop {
        // Preserve Tokio's explicit opt-in even though we are keeping its
        // child handle alive to reap it. Never signal the process group here.
        let _ = child.kill();
    }
    child.close_pipes();
    let counted = stopped.then(Counted::new);
    let mut waiter: Waiter = Box::new(move || {
        let _keep_counted = &counted;
        finished(&mut child)
    });
    if let Ok(tx) = sender() {
        match tx.send(waiter) {
            Ok(()) => return,
            Err(error) => waiter = error.0,
        }
    }
    // If no waiter thread is available, waiting here is better than losing the
    // only handle that can reap the root.
    while !waiter() {
        thread::sleep(POLL);
    }
}

/// Owns the root until a wait completes, including when a call returns early.
/// The function pointer lets the public tree type keep its native child type
/// without exposing the private `NativeChild` trait as a bound.
#[derive(Debug)]
pub(super) struct Root<C> {
    child: Option<C>,
    kill_on_drop: bool,
    hand_off: fn(C, bool, bool),
}

impl<C: NativeChild> Root<C> {
    pub(super) fn new(child: C, kill_on_drop: bool) -> Self {
        Self {
            child: Some(child),
            kill_on_drop,
            hand_off,
        }
    }

    pub(super) fn reap_later(mut self) {
        hand_off(self.child.take().unwrap(), true, self.kill_on_drop);
    }
}

impl<C> Deref for Root<C> {
    type Target = C;

    fn deref(&self) -> &C {
        self.child.as_ref().unwrap()
    }
}

impl<C> DerefMut for Root<C> {
    fn deref_mut(&mut self) -> &mut C {
        self.child.as_mut().unwrap()
    }
}

impl<C> Drop for Root<C> {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            (self.hand_off)(child, false, self.kill_on_drop);
        }
    }
}
