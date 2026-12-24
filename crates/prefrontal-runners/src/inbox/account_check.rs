//! Read Routing's pool-wide block decision for an inbox head's selected model.

use std::path::PathBuf;

use async_trait::async_trait;

use crate::{catalog_follower::CatalogSlot, routing_pool};

pub use crate::routing_pool::PoolCheck;

#[async_trait]
pub trait AccountPoolReader: Send + Sync {
    /// Read the selected pair without reserving an account. `NoProof` does not
    /// guarantee admission; any send still goes through the runner's checks.
    async fn check(&self, provider: &str, model: &str) -> PoolCheck;
}

pub struct RoutingPoolReader {
    connection_file: PathBuf,
    catalog_consumer: CatalogSlot,
}

impl RoutingPoolReader {
    pub fn new(connection_file: PathBuf, catalog_consumer: CatalogSlot) -> Self {
        Self {
            connection_file,
            catalog_consumer,
        }
    }
}

#[async_trait]
impl AccountPoolReader for RoutingPoolReader {
    async fn check(&self, provider: &str, model: &str) -> PoolCheck {
        routing_pool::check(
            &self.connection_file,
            &self.catalog_consumer,
            provider,
            model,
        )
        .await
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use super::{AccountPoolReader, PoolCheck};
    use async_trait::async_trait;
    use tokio::sync::{mpsc, oneshot};

    pub struct FakePoolReader {
        reads: mpsc::UnboundedSender<PoolRead>,
    }

    pub struct PoolRead {
        pub provider: String,
        pub model: String,
        /// Keep the sender open without sending to leave this read pending.
        pub reply: oneshot::Sender<PoolCheck>,
    }

    impl FakePoolReader {
        pub fn new() -> (Self, mpsc::UnboundedReceiver<PoolRead>) {
            let (reads, observed) = mpsc::unbounded_channel();
            (Self { reads }, observed)
        }
    }

    #[async_trait]
    impl AccountPoolReader for FakePoolReader {
        async fn check(&self, provider: &str, model: &str) -> PoolCheck {
            let (reply, result) = oneshot::channel();
            if self
                .reads
                .send(PoolRead {
                    provider: provider.to_owned(),
                    model: model.to_owned(),
                    reply,
                })
                .is_err()
            {
                return PoolCheck::Unavailable;
            }
            result.await.unwrap_or(PoolCheck::Unavailable)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use futures_util::poll;

    use super::{test_support::FakePoolReader, AccountPoolReader, PoolCheck};

    #[tokio::test]
    async fn fake_returns_each_answer_after_the_test_releases_it() {
        fn answers() -> [PoolCheck; 4] {
            [
                PoolCheck::Blocked {
                    retry_after_secs: NonZeroU64::new(900),
                },
                PoolCheck::Blocked {
                    retry_after_secs: None,
                },
                PoolCheck::NoProof,
                PoolCheck::Unavailable,
            ]
        }

        let (reader, mut reads) = FakePoolReader::new();
        let port: &dyn AccountPoolReader = &reader;
        for (answer, expected) in answers().into_iter().zip(answers()) {
            let mut check = port.check("test-platform", "model-a");
            assert!(poll!(check.as_mut()).is_pending());
            let read = reads.try_recv().unwrap();
            assert_eq!(read.provider, "test-platform");
            assert_eq!(read.model, "model-a");
            assert!(poll!(check.as_mut()).is_pending());
            read.reply.send(answer).unwrap();
            assert_eq!(check.await, expected);
        }
    }

    #[tokio::test]
    async fn unanswered_check_can_be_cancelled_without_blocking_another_read() {
        let (reader, mut reads) = FakePoolReader::new();
        let mut stalled = reader.check("selected", "model-a");
        assert!(poll!(stalled.as_mut()).is_pending());
        let unanswered = reads.try_recv().unwrap();

        let mut other = reader.check("selected", "model-b");
        assert!(poll!(other.as_mut()).is_pending());
        let answered = reads.try_recv().unwrap();
        assert_eq!(answered.model, "model-b");
        drop(answered.reply);
        assert_eq!(other.await, PoolCheck::Unavailable);

        assert!(poll!(stalled.as_mut()).is_pending());
        drop(stalled);
        assert!(unanswered.reply.is_closed());
    }
}
