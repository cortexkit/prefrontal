use std::collections::{BTreeSet, HashSet};

use prefrontal_core_store::{
    is_retryable_push_status, push_retry_backoff_ms, user_notice::SayRetraction, CoreStoreError,
};

use super::push;
use crate::{manager_runtime::ManagerRuntime, push_sender::DeviceFilter};

const DUE_BATCH: u32 = 32;
/// How long after its condition cleared a retraction is still worth sending.
/// A phone that could not take it by then is dropped from the retry queue.
const EXPIRY_MS: i64 = 24 * 60 * 60_000;

impl ManagerRuntime {
    pub(super) fn queue_say_retraction(
        &self,
        agent: &str,
        key: &str,
        client_id: &str,
        text: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let due = now.saturating_add(push::KEY_QUIET.as_millis() as i64);
        self.store
            .resolve_say_notice(agent, key, client_id, text, now, due)?;
        let runtime = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(push::KEY_QUIET).await;
            runtime.dispatch_say_retractions(due).await;
        });
        Ok(())
    }

    pub async fn dispatch_say_retractions(&self, now: i64) -> usize {
        let jobs = match self.store.due_say_retractions(now, DUE_BATCH) {
            Ok(jobs) => jobs,
            Err(error) => {
                tracing::warn!(%error, "cannot read pending say retractions");
                return 0;
            }
        };
        let mut sent = 0;
        for job in &jobs {
            match self.dispatch_say_retraction(job, now).await {
                Ok(accepted) => sent += usize::from(accepted),
                Err(error) => tracing::warn!(%error, "cannot settle pending say retraction"),
            }
        }
        sent
    }

    async fn dispatch_say_retraction(
        &self,
        job: &SayRetraction,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        // Preparing stores the push's next event time (a database write) and
        // seals for every phone, so a job that was superseded or settled since
        // it was read stops here.
        if !self.store.say_retraction_is_current(job)? {
            return Ok(false);
        }
        let expires_at = job.event_at_ms.saturating_add(EXPIRY_MS);
        if now >= expires_at {
            if self.store.finish_say_retraction(job)? {
                tracing::warn!(
                    agent_id = %job.agent_id,
                    key = %job.key,
                    attempts = job.attempts,
                    "dropped a say retraction that some phone still had not taken 24 hours after the agent cleared the condition"
                );
            }
            return Ok(false);
        }
        let collapse_id = push::keyed_collapse_id(&job.agent_id, &job.key);
        let only = job
            .only_devices
            .as_ref()
            .map(|devices| devices.iter().cloned().collect());
        let prepared = self
            .push_sender
            .prepare_agent_message(
                &collapse_id,
                push::retraction(&job.agent_id, &collapse_id, job.event_at_ms),
                now,
                DeviceFilter {
                    accepted: None,
                    only: only.as_ref(),
                },
            )
            .await;

        // The roster and vault reads can block, so the retraction is sealed before
        // it takes the gate. A condition that is reported again removes the job.
        // If that happens while the retraction is submitted, the new alert waits
        // for the gate and reaches the phone after it.
        let _guard = self.push_gates.notices.lock().await;
        if !self.store.say_retraction_is_current(job)? {
            return Ok(false);
        }
        // Each retry waits longer, on the schedule alert retries use, and at
        // least as long as the phone's own reply asked. A retry never lands
        // past the expiry, so the job is dropped on time.
        let retry = |devices: Option<&BTreeSet<String>>, least_ms: i64| {
            let delay = push_retry_backoff_ms(job.attempts.saturating_add(1)).max(least_ms);
            self.store
                .retry_say_retraction(job, now.saturating_add(delay).min(expires_at), devices)
        };
        if prepared.roster_unavailable() {
            retry(job.only_devices.as_ref(), 0)?;
            return Ok(false);
        }
        let mut devices: BTreeSet<String> = prepared.left_out().iter().cloned().collect();
        let mut least_ms = 0;
        let mut accepted = false;
        for result in self
            .push_sender
            .deliver(prepared, now, &HashSet::new())
            .await
        {
            let status = result.apns_status.as_str();
            accepted |= status == "200";
            if let Some(wait) = temporary_failure(status) {
                devices.insert(result.device);
                least_ms = least_ms.max(wait);
            }
        }
        if devices.is_empty() {
            self.store.finish_say_retraction(job)?;
        } else {
            retry(Some(&devices), least_ms)?;
        }
        Ok(accepted)
    }
}

/// A hosted route's cooldown when its reply names none, as notice receipts
/// persist it.
const HOSTED_COOLDOWN_MS: i64 = 60_000;

/// For a phone worth retrying, the least wait its reply asks for: the hosted
/// route's cooldown for `retryable:`, nothing for a seal failure. `None` when
/// the phone needs no retry: it took the retraction, refused it for good, or
/// must register again (the same rule as alert receipts).
fn temporary_failure(status: &str) -> Option<i64> {
    if !is_retryable_push_status(status) {
        return None;
    }
    Some(status.strip_prefix("retryable:").map_or(0, |reply| {
        serde_json::from_str::<serde_json::Value>(reply)
            .ok()
            .and_then(|value| value["retry_after_ms"].as_i64())
            .unwrap_or(HOSTED_COOLDOWN_MS)
            .max(HOSTED_COOLDOWN_MS)
    }))
}
