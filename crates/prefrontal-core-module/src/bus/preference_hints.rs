//! A live hint only asks existing model selectors to consult Routing again.
//! It carries neither a model choice nor evidence that an account is available.

use super::access_hints;
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::watch;

const MODULE: &str = "striatum";
const EVENT: &str = "preferences_changed";
const COALESCE: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Recent(VecDeque<[u8; 32]>);

impl Recent {
    fn accept(&mut self, expected: &str, subject: &str, body: &[u8]) -> bool {
        if subject != expected {
            return false;
        }
        // The entire wire format is one compact field. Do not accept extra
        // fields, duplicate keys, escaped digits or a positional tuple.
        let Some(value) = body
            .strip_prefix(br#"{"revision":""#)
            .and_then(|b| b.strip_suffix(br#""}"#))
        else {
            return false;
        };
        let Ok(revision) = <[u8; 32]>::try_from(value) else {
            return false;
        };
        if !revision
            .iter()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            || self.0.contains(&revision)
        {
            return false;
        }
        // Revisions are random, not ordered. Live subscriptions have no replay;
        // remember recent duplicates across resubscriptions without a durable cursor.
        if self.0.len() == 256 {
            self.0.pop_front();
        }
        self.0.push_back(revision);
        true
    }
}

pub(super) async fn watch(
    connection: NatsConnection,
    account: AccountNames,
    recheck: impl FnMut(i64),
) {
    let Some(subject) = access_hints::subject(&account, MODULE, EVENT) else {
        return;
    };
    let mut recent = Recent::default();
    let (wake, ready) = watch::channel(0);
    let listen = access_hints::watch(
        connection,
        subject.clone(),
        "routing preference hints unavailable; scheduled selection retries remain active",
        |message| {
            if recent.accept(&subject, message.subject.as_str(), &message.payload) {
                // Include the last edit in a burst, but not a new wait that
                // started after that edit while the burst was being coalesced.
                wake.send_replace(super::now_ms());
            }
        },
    );
    tokio::select! {
        () = listen => (),
        () = dispatch(ready, recheck) => (),
    }
}

async fn dispatch(mut ready: watch::Receiver<i64>, mut recheck: impl FnMut(i64)) {
    while ready.changed().await.is_ok() {
        // Use a fixed window so a stream of edits cannot postpone a retry forever.
        tokio::time::sleep(COALESCE).await;
        let received_at = *ready.borrow_and_update();
        recheck(received_at);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SUBJECT: &str = "ck.box_test.live.striatum.preferences_changed.v1";
    const FIRST: &[u8] = br#"{"revision":"0123456789abcdef0123456789abcdef"}"#;

    #[test]
    fn preference_hint_is_exact_and_live_only() {
        let account = AccountNames::derive("box_test").unwrap();
        assert_eq!(
            access_hints::subject(&account, MODULE, EVENT).as_deref(),
            Some(SUBJECT)
        );
        assert!(!super::super::event_cursor::core_event_filter(&account)
            .unwrap()
            .accepts("ck.box_test.event.striatum.preferences_changed.v1"));
    }

    #[test]
    fn preference_hint_rejects_misdelivery_and_duplicate_or_invalid_revisions() {
        let mut recent = Recent::default();
        for wrong in [
            "ck.other.live.striatum.preferences_changed.v1",
            "ck.box_test.live.striatum.preferences_changed.v2",
        ] {
            assert!(!recent.accept(SUBJECT, wrong, FIRST));
        }
        for invalid in [
            br#"{}"#.as_slice(),
            br#"["0123456789abcdef0123456789abcdef"]"#,
            br#"{"revision":""}"#,
            br#"{"revision":"0123456789abcdef0123456789abcde"}"#,
            br#"{"revision":"0123456789abcdef0123456789abcdef0"}"#,
            br#"{"revision":"0123456789abcdef0123456789abcdeF"}"#,
            br#"{"revision":"0123456789abcdef0123456789abcdeg"}"#,
            br#"{"revision":"0123456789abcdef0123456789abcdef","model":"other"}"#,
            br#"{"revision":"0123456789abcdef0123456789abcdef","revision":"0123456789abcdef0123456789abcdef"}"#,
        ] {
            assert!(!recent.accept(SUBJECT, SUBJECT, invalid));
        }
        assert!(recent.accept(SUBJECT, SUBJECT, FIRST));
        assert!(!recent.accept(SUBJECT, SUBJECT, FIRST));
        assert!(recent.accept(
            SUBJECT,
            SUBJECT,
            br#"{"revision":"00000000000000000000000000000001"}"#
        ));
        assert!(!recent.accept(SUBJECT, SUBJECT, FIRST));
    }

    #[tokio::test(start_paused = true)]
    async fn preference_hint_coalesces_bursts_without_an_idle_tick() {
        let (wake, ready) = watch::channel(0);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(dispatch(ready, move |at| tx.send(at).unwrap()));
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(rx.try_recv().is_err());
        wake.send_replace(10);
        tokio::task::yield_now().await;
        wake.send_replace(15);
        assert!(rx.try_recv().is_err());
        assert_eq!(rx.recv().await, Some(15));
        wake.send_replace(25);
        drop(wake);
        task.await.unwrap();
        assert_eq!(rx.recv().await, Some(25));
        assert_eq!(rx.recv().await, None);
    }
}
