use super::{ProjectAdmission, SharedProjectsConsumer, UnavailableCause};
use crate::bus::entorhinal_changes::Refresh;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::time::Instant;

const CHECK_TIMEOUT: Duration = Duration::from_secs(2);
const BACKOFF: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct DeliveryBackoff {
    registry: Option<Arc<Refresh>>,
    renewal: (u64, u64),
    epoch: u64,
    outage_until: Option<Instant>,
    folders: HashMap<String, Instant>,
}

impl DeliveryBackoff {
    pub(super) fn follow(&mut self, registry: Arc<Refresh>) {
        self.registry = Some(registry);
        self.clear();
    }

    pub(super) fn clear(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
        self.outage_until = None;
        self.folders.clear();
    }

    fn epoch(&mut self, connection: u64) -> u64 {
        let revision = self
            .registry
            .as_ref()
            .map_or(0, |registry| registry.revision());
        let renewal = (revision, connection);
        if self.renewal != renewal {
            self.renewal = renewal;
            self.clear();
        }
        self.epoch
    }

    fn waiting(&self, folder: &str, now: Instant) -> bool {
        self.outage_until.is_some_and(|until| now < until)
            || self.folders.get(folder).is_some_and(|until| now < *until)
    }

    fn defer(&mut self, folder: &str, outage: bool) {
        let now = Instant::now();
        self.folders.retain(|_, until| now < *until);
        if outage {
            if self.outage_until.is_none_or(|until| now >= until) {
                self.outage_until = Some(now + BACKOFF);
            }
        } else {
            self.folders
                .entry(folder.to_owned())
                .or_insert(now + BACKOFF);
        }
    }
}

impl SharedProjectsConsumer {
    // Only established-head delivery fails open. Launch admission must still
    // resolve its authority independently, even during an outage.
    pub(crate) async fn check_head_delivery(
        &self,
        folder: &str,
        decide: impl FnOnce(ProjectAdmission) -> Option<bool>,
    ) -> bool {
        let epoch = {
            let mut state = self.stamps.lock();
            let epoch = state.delivery.epoch(self.load().connection_generation());
            if state.delivery.waiting(folder, Instant::now()) {
                return false;
            }
            epoch
        };

        let answer =
            tokio::time::timeout(CHECK_TIMEOUT, self.resolve_admission(folder, None)).await;
        let outage = match answer {
            Err(_) => true,
            Ok(ProjectAdmission::Unavailable { cause }) => !matches!(
                cause,
                UnavailableCause::Decode | UnavailableCause::AuthorityError
            ),
            Ok(answer) => {
                if let Some(lost) = decide(answer) {
                    return lost;
                }
                false
            }
        };

        let mut state = self.stamps.lock();
        if state.delivery.epoch(self.load().connection_generation()) == epoch {
            state.delivery.defer(folder, outage);
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::entorhinal_changes::{watch_fixture, Changes};
    use crate::launch_admission::folder_approval_lost;
    use crate::projects_consumer::{
        BoxFuture, ExecutionBinding, ProjectsConsumer, ProjectsResolveResult,
    };
    use std::{
        future::pending,
        sync::{
            atomic::{AtomicU64, Ordering},
            Mutex,
        },
    };

    #[derive(Default)]
    struct Registry {
        reply: Mutex<Option<ProjectAdmission>>,
        calls: Mutex<Vec<String>>,
        connection: AtomicU64,
    }

    impl Registry {
        fn answer(&self, reply: ProjectAdmission) {
            *self.reply.lock().unwrap() = Some(reply);
        }

        fn deny(&self) {
            self.answer(ProjectAdmission::NotAProject { gone: Some(false) });
        }
    }

    impl ProjectsConsumer for Registry {
        fn resolve_admission<'a>(
            &'a self,
            root: &'a str,
            _: Option<&'a ExecutionBinding>,
        ) -> BoxFuture<'a, ProjectAdmission> {
            self.calls.lock().unwrap().push(root.to_owned());
            match self.reply.lock().unwrap().clone() {
                Some(reply) => Box::pin(async move { reply }),
                None => Box::pin(pending()),
            }
        }

        fn resolve<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Option<ProjectsResolveResult>> {
            panic!("head delivery must check folder approval, not just project identity")
        }

        fn is_connected(&self) -> bool {
            true
        }

        fn connection_generation(&self) -> u64 {
            self.connection.load(Ordering::Relaxed)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn head_delivery_defers_only_the_unreadable_folder_for_a_minute() {
        let registry = Arc::new(Registry::default());
        let shared = SharedProjectsConsumer::new(registry.clone());
        let check = |folder| folder_approval_lost(&shared, folder, "project");
        registry.answer(ProjectAdmission::Unavailable {
            cause: UnavailableCause::Decode,
        });
        assert!(!check("/first").await);

        registry.deny();
        assert!(check("/second").await);
        assert!(check("/second").await);
        watch_fixture::advance(59).await;
        assert!(!check("/first").await);
        watch_fixture::advance(1).await;
        assert!(check("/first").await);
        assert_eq!(
            *registry.calls.lock().unwrap(),
            ["/first", "/second", "/second", "/first"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn head_delivery_shares_silence_until_projects_changes_or_reconnects() {
        let registry = Arc::new(Registry::default());
        let shared = SharedProjectsConsumer::new(registry.clone());
        let changes = Arc::new(Changes::default());
        shared.stamps.lock().delivery.follow(changes.registry());
        let (updates, watch) = watch_fixture::watch(changes.clone()).await;
        let check = |folder| folder_approval_lost(&shared, folder, "project");

        let started = Instant::now();
        assert!(!check("/first").await);
        assert_eq!(started.elapsed(), CHECK_TIMEOUT);
        assert!(!check("/second").await);
        assert_eq!(started.elapsed(), CHECK_TIMEOUT);
        assert_eq!(*registry.calls.lock().unwrap(), ["/first"]);

        registry.deny();
        assert!(matches!(
            shared.resolve_admission("/launch", None).await,
            ProjectAdmission::NotAProject { .. }
        ));
        let revision = changes.registry().revision();
        updates.send(watch_fixture::put("registry", 3)).unwrap();
        tokio::task::yield_now().await;
        assert_ne!(changes.registry().revision(), revision);
        assert!(check("/second").await);
        assert_eq!(started.elapsed(), CHECK_TIMEOUT);

        registry.answer(ProjectAdmission::Unavailable {
            cause: UnavailableCause::Transport,
        });
        assert!(!check("/first").await);
        registry.deny();
        assert!(!check("/second").await);
        registry.connection.fetch_add(1, Ordering::Relaxed);
        assert!(check("/second").await);
        assert_eq!(
            *registry.calls.lock().unwrap(),
            ["/first", "/launch", "/second", "/first", "/second"]
        );

        drop(updates);
        watch.await.unwrap().unwrap();
    }
}
