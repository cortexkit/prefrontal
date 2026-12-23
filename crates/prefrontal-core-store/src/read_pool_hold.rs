use crate::AlfonsoCoreStore;
use std::{
    sync::{mpsc, Arc},
    thread::JoinHandle,
    time::Duration,
};

/// Holds test connections until dropped. Readiness is acknowledged from inside
/// each connection closure, so tests do not depend on scheduling sleeps.
pub struct ReadPoolHold {
    release: Vec<mpsc::Sender<()>>,
    threads: Vec<JoinHandle<()>>,
}

impl Drop for ReadPoolHold {
    fn drop(&mut self) {
        self.release.clear();
        for thread in self.threads.drain(..) {
            thread.join().expect("pooled reader thread");
        }
    }
}

impl AlfonsoCoreStore {
    /// Occupy the default four-reader pool on a file-backed test store.
    pub fn exhaust_read_pool_for_test(self: &Arc<Self>) -> ReadPoolHold {
        self.exhaust_labelled_read_pool_for_test(["test.read_pool_holder"; 4])
    }

    pub fn exhaust_labelled_read_pool_for_test(
        self: &Arc<Self>,
        labels: [&'static str; 4],
    ) -> ReadPoolHold {
        let mut hold = ReadPoolHold {
            release: Vec::new(),
            threads: Vec::new(),
        };
        let (ready, acquired) = mpsc::channel();
        for label in labels {
            let store = Arc::clone(self);
            let ready = ready.clone();
            let (release, wait) = mpsc::channel();
            hold.release.push(release);
            hold.threads.push(std::thread::spawn(move || {
                prefrontal_core::write_ledger::with_store_label(label, || {
                    store
                        .with_read(|_| {
                            ready.send(()).expect("reader readiness receiver");
                            let _ = wait.recv();
                            Ok(())
                        })
                        .expect("hold a pooled reader")
                });
            }));
        }
        for _ in 0..4 {
            acquired
                .recv_timeout(Duration::from_secs(30))
                .expect("all four readers acquired");
        }
        hold
    }

    /// Hold the real writer until the returned guard is dropped.
    pub fn hold_writer_for_test(self: &Arc<Self>, label: &'static str) -> impl Drop {
        let (release, wait) = mpsc::channel();
        let (ready, acquired) = mpsc::channel();
        let store = Arc::clone(self);
        let thread = std::thread::spawn(move || {
            prefrontal_core::write_ledger::with_store_label(label, || {
                store
                    .with_conn(|_| {
                        ready.send(()).expect("writer readiness receiver");
                        let _ = wait.recv();
                        Ok(())
                    })
                    .expect("hold the writer");
            });
        });
        acquired
            .recv_timeout(Duration::from_secs(30))
            .expect("writer acquired");
        ReadPoolHold {
            release: vec![release],
            threads: vec![thread],
        }
    }
}
