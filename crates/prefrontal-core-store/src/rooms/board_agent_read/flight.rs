use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use super::CachedBoardState;

type Key = (String, String);
type Slot = Arc<Mutex<Render>>;

#[derive(Default)]
pub(super) struct Renders(Mutex<HashMap<Key, Slot>>);

#[derive(Default)]
enum Render {
    #[default]
    Pending,
    Ready(Arc<CachedBoardState>),
    Failed,
}

pub(super) struct Flight<'a> {
    renders: &'a Renders,
    key: Key,
    slot: Option<Slot>,
}

impl Renders {
    pub(super) fn join(&self, agent: &str, marker: &str) -> Flight<'_> {
        let key = (agent.into(), marker.into());
        let slot = self
            .0
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone();
        Flight {
            renders: self,
            key,
            slot: Some(slot),
        }
    }
}

impl Flight<'_> {
    // A waiter holds its read snapshot, so the render must finish using only
    // the renderer's existing connection. Fresh cache publication comes later.
    pub(super) fn resolve(
        &self,
        build: impl FnOnce() -> rusqlite::Result<Arc<CachedBoardState>>,
    ) -> rusqlite::Result<Arc<CachedBoardState>> {
        let mut slot = self.slot.as_ref().unwrap().lock().unwrap();
        match &*slot {
            Render::Ready(entry) => return Ok(entry.clone()),
            Render::Failed => {
                // Do not pass another snapshot's error to this reader or
                // serialize the independent retries behind the failed render.
                drop(slot);
                return build();
            }
            Render::Pending => {}
        }
        let reply = build();
        *slot = match &reply {
            Ok(entry) => Render::Ready(entry.clone()),
            Err(_) => {
                self.renders.0.lock().unwrap().remove(&self.key);
                Render::Failed
            }
        };
        reply
    }
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        let mut renders = self.renders.0.lock().unwrap();
        let slot = self.slot.take().unwrap();
        if Arc::strong_count(&slot) == 2
            && renders
                .get(&self.key)
                .is_some_and(|current| Arc::ptr_eq(current, &slot))
        {
            renders.remove(&self.key);
        }
        drop(slot);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    fn state(marker: &str) -> Arc<CachedBoardState> {
        Arc::new(CachedBoardState {
            marker: marker.into(),
            version: marker.into(),
            reply: Box::default(),
            bytes: 0,
            last_used: AtomicU64::new(0),
        })
    }

    #[test]
    fn failed_render_releases_waiters_and_does_not_remove_replacement() {
        let renders = Renders::default();
        let own_failure = renders.join("agent", "old");
        std::thread::scope(|threads| {
            let (building, started) = mpsc::channel();
            let (release, released) = mpsc::channel();
            let builder = threads.spawn(move || {
                own_failure.resolve(|| {
                    building.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(5)).unwrap();
                    Err(rusqlite::Error::InvalidQuery)
                })
            });
            started.recv_timeout(Duration::from_secs(5)).unwrap();
            let waiters = ["first", "second"].map(|label| {
                let waiter = renders.join("agent", "old");
                threads.spawn(move || {
                    let reply = waiter.resolve(|| Ok(state(label))).unwrap();
                    assert_eq!(reply.version, label);
                    waiter
                })
            });
            let newer = renders.join("agent", "new");
            assert_eq!(newer.resolve(|| Ok(state("new"))).unwrap().version, "new");
            release.send(()).unwrap();
            assert!(matches!(
                builder.join().unwrap(),
                Err(rusqlite::Error::InvalidQuery)
            ));
            let replacement = renders.join("agent", "old");
            assert_eq!(
                replacement
                    .resolve(|| Ok(state("replacement")))
                    .unwrap()
                    .version,
                "replacement"
            );
            for waiter in waiters {
                drop(waiter.join().unwrap());
            }
            assert_eq!(renders.0.lock().unwrap().len(), 2);
        });
        assert!(renders.0.lock().unwrap().is_empty());
    }
}
