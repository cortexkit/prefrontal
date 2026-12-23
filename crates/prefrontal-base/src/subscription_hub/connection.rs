//! The primary module wire's lifecycle, for clients using separate sockets.

use std::collections::HashMap;
use std::future::{pending, Future};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use futures_util::future::{BoxFuture, Shared};
use futures_util::FutureExt;
use tokio::sync::watch;

pub type Closed = Shared<BoxFuture<'static, ()>>;

#[derive(Clone)]
pub struct Connection {
    generation: u64,
    closed: Closed,
}

type Publisher = watch::Sender<Option<Connection>>;

fn registrations() -> &'static Mutex<HashMap<PathBuf, Weak<Publisher>>> {
    static REGISTRATIONS: OnceLock<Mutex<HashMap<PathBuf, Weak<Publisher>>>> = OnceLock::new();
    REGISTRATIONS.get_or_init(Mutex::default)
}

/// The path is a process-local lookup key, not connection identity or authority.
pub struct Registration {
    path: PathBuf,
    ready: Arc<Publisher>,
}

impl Registration {
    pub fn new(path: PathBuf) -> Self {
        let ready = Arc::new(watch::channel(None).0);
        registrations()
            .lock()
            .unwrap()
            .insert(path.clone(), Arc::downgrade(&ready));
        Self { path, ready }
    }

    pub fn ready(&self, generation: u64, closed: Closed) {
        self.ready
            .send_replace(Some(Connection { generation, closed }));
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut paths = registrations().lock().unwrap();
        if paths
            .get(&self.path)
            .is_some_and(|registered| registered.ptr_eq(&Arc::downgrade(&self.ready)))
        {
            paths.remove(&self.path);
        }
    }
}

#[derive(Clone)]
pub struct Primary(Option<watch::Receiver<Option<Connection>>>);

impl Primary {
    pub fn for_path(path: &Path) -> Self {
        Self(
            registrations()
                .lock()
                .unwrap()
                .get(path)
                .and_then(Weak::upgrade)
                .map(|ready| ready.subscribe()),
        )
    }

    /// Wait for a ready wire that has not already closed. `None` means the
    /// primary is gone; an unregistered client has no close gate at all.
    pub async fn ready(&mut self) -> Option<Closed> {
        let Some(ready) = &mut self.0 else {
            return Some(pending().boxed().shared());
        };
        loop {
            if ready.has_changed().is_err() {
                return None;
            }
            let connection = ready.wait_for(Option::is_some).await.ok()?.clone()?;
            if connection.closed.clone().now_or_never().is_none() {
                return Some(connection.closed);
            }
            ready
                .wait_for(|next| {
                    next.as_ref()
                        .is_some_and(|next| next.generation != connection.generation)
                })
                .await
                .ok()?;
        }
    }
}

pub fn closed(future: impl Future<Output = ()> + Send + 'static) -> Closed {
    future.boxed().shared()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn primary_connections_reopen_only_for_their_own_path_and_after_ready() {
        let first = Registration::new("first-test-connection".into());
        let second = Registration::new("second-test-connection".into());
        let mut a = Primary::for_path(&first.path);
        let mut b = Primary::for_path(&second.path);
        let (end, ended) = oneshot::channel();
        first.ready(
            0,
            closed(async {
                let _ = ended.await;
            }),
        );
        let old = a.ready().await.unwrap();
        assert!(b.ready().now_or_never().is_none());
        end.send(()).unwrap();
        old.await;
        assert!(a.ready().now_or_never().is_none());
        second.ready(0, closed(pending()));
        assert!(b.ready().now_or_never().unwrap().is_some());
        assert!(a.ready().now_or_never().is_none());
        first.ready(1, closed(pending()));
        assert!(a.ready().now_or_never().unwrap().is_some());
        drop(first);
        assert!(a.ready().await.is_none());
    }
}
