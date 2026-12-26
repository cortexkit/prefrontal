//! Takes the alert of a question off the phones after the question left with its Fonso.

use std::collections::HashSet;

use prefrontal_core::ask::store::AskStore;
use prefrontal_core_store::{is_retryable_push_status, PushRetryPolicy};

use crate::manager_runtime::ManagerRuntime;
use crate::push_sender::DeviceFilter;

impl ManagerRuntime {
    /// An alert reached a phone while its question was leaving. The next pass over the
    /// due pushes withdraws it.
    pub(crate) fn withdraw_departed_ask_later(&self, id: &str, now: i64) {
        if let Err(error) = self.store.withdraw_departed_ask_alert(id, now) {
            eprintln!("[push] recording the withdrawal of {id} failed: {error}");
        }
    }

    /// Send the withdrawals that are due for these phones. Returns whether any was sent.
    pub(super) async fn withdraw_departed_ask(
        &self,
        id: &str,
        now: i64,
        phones: &HashSet<String>,
    ) -> bool {
        let finish = |retry: &[String]| {
            if let Err(error) = self.store.finish_departed_ask_withdrawals(id, retry, now) {
                eprintln!("[push] recording the withdrawal of {id} failed: {error}");
            }
        };
        match AskStore::get(self.store.as_ref(), id) {
            // The question came back open, so its alert belongs here again.
            Ok(Some(ask))
                if ask.answered_at.is_none()
                    && ask.canceled_at.is_none()
                    && ask.auto_proceeded_at.is_none() =>
            {
                finish(&[]);
                return false;
            }
            Ok(_) => {}
            Err(error) => {
                eprintln!("[push] redispatch ask read failed for {id}: {error}");
                return false;
            }
        }
        let prepared = self
            .push_sender
            .prepare_ask_withdrawal(
                id,
                now,
                DeviceFilter {
                    accepted: None,
                    only: Some(phones),
                },
            )
            .await;
        if prepared.roster_unavailable() {
            return false;
        }
        let planned = prepared.devices().count();
        let left_out = prepared.left_out().to_vec();
        // An alert that is still being sent holds this gate until its receipt is written.
        let _guard = self.push_gates.questions.lock().await;
        let results = self
            .push_sender
            .deliver(prepared, now, &HashSet::new())
            .await;
        if results.len() < planned {
            // The send was cut short, so every phone keeps its withdrawal.
            return false;
        }
        let retry: Vec<String> = results
            .iter()
            .filter(|result| {
                result.retry_policy == PushRetryPolicy::LookupFailed
                    || is_retryable_push_status(&result.apns_status)
            })
            .filter_map(|result| result.fingerprint.clone())
            .chain(left_out)
            .collect();
        finish(&retry);
        !results.is_empty()
    }
}
