//! A tool's foreground wait uses the same reply budget as its ordering hold.

use std::{future::Future, time::Duration};

tokio::task_local! {
    static HELD_FOR: Duration;
}

pub async fn with_hold<T>(held_for: Duration, call: impl Future<Output = T>) -> T {
    if held_for.is_zero() {
        call.await
    } else {
        HELD_FOR.scope(held_for, call).await
    }
}

pub fn remaining(wait: Duration) -> Duration {
    wait.saturating_sub(HELD_FOR.try_with(|held_for| *held_for).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_the_held_call_spends_its_foreground_wait_budget() {
        let held = Duration::from_secs(32);
        let wait = Duration::from_secs(100);
        with_hold(held, async {
            assert_eq!(remaining(wait), Duration::from_secs(68));
            assert_eq!(remaining(Duration::from_secs(10)), Duration::ZERO);
        })
        .await;
        assert_eq!(remaining(wait), wait);
    }
}
