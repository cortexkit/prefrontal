use cortexkit_bus_naming::{live_hint_subscriptions, AccountNames};
use cortexkit_bus_nats::NatsConnection;
use futures_util::StreamExt;
use tokio::time::Instant;

use super::{now_ms, ReconnectBackoff, CORE_MODULE_ID};

pub(super) fn subject(account: &AccountNames, module: &str, event: &str) -> Option<String> {
    let exact = account.live_subject(module, event, 1).ok()?;
    live_hint_subscriptions(account, CORE_MODULE_ID)
        .ok()?
        .into_iter()
        .find(|declared| *declared == exact)
}

pub(super) async fn watch(
    connection: NatsConnection,
    subject: String,
    refusal: &'static str,
    mut handle: impl FnMut(&async_nats::Message),
) {
    let mut backoff = ReconnectBackoff::new();
    let mut reported = false;
    loop {
        // The bus wrapper checks the broker's asynchronous permission response.
        let served_ms = match connection.subscribe(&subject).await {
            Ok(mut subscription) => {
                let started = Instant::now();
                while let Some(message) = subscription.next().await {
                    handle(&message);
                }
                Some(started.elapsed().as_millis() as i64)
            }
            Err(error) => {
                if !reported {
                    tracing::info!(%error, "{refusal}");
                    reported = true;
                }
                None
            }
        };
        let jitter = now_ms().unsigned_abs() % 101;
        tokio::time::sleep(backoff.after_attempt_with(served_ms, jitter, || {})).await;
    }
}

pub(super) fn single_header<'a>(headers: &'a async_nats::HeaderMap, key: &str) -> Option<&'a str> {
    let mut values = headers.get_all(key);
    let value = values.next()?.as_str();
    (values.next().is_none() && !value.is_empty() && !value.contains(char::is_whitespace))
        .then_some(value)
}
