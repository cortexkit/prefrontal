//! Durable redispatch of phone pushes.
//!
//! A receipt that says a phone may be tried again (the vault could not seal
//! for it, or the hosted route answered retryable) carries the time its next
//! attempt is due, computed when the receipt is written: 30 s after the first
//! failure, doubling to a 15-minute cap. Each cadence tick reads the due
//! receipts from one index and resends to exactly those phones through the
//! normal send path, under the same delivery gate and per-phone receipt check,
//! so a retry and an ordinary send can never both reach a phone. A retry stops
//! when its ask or permission card leaves pending, when a newer delivery
//! replaced it, or when the phone accepts it. Presence can postpone the next
//! attempt without recording a failure or spending the retry budget.

mod departed;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskRecipientKind;

use crate::manager_runtime::ManagerRuntime;
use crate::push_sender::{left_out_key, PushKind};
use crate::schedule_driver_contract::SingleFlightRelease;

/// Due receipts handled in one pass; the rest wait for the next tick.
const DUE_BATCH: usize = 64;

/// A card that the computer announced isn't looked at again once it is older
/// than this. Approvals also stops trying to tell that a card
/// closed after a day, so an older card counts as open only when it says so.
const CARD_WINDOW_MS: i64 = 24 * 60 * 60_000;

/// How long the first alert of a card stays owed. Within the first day every card
/// rings. After that only Approvals knows whether a card still waits. Without
/// `consent-open-cards/v1` it tells Prefrontal only about the cards that
/// Prefrontal filed itself: `package`, `consent` and its own `flow_install`
/// cards. Those ring for up to a week, so a day offline doesn't end their alert.
/// With `consent-open-cards/v1` it answers for any card, so cards other modules
/// filed, including tool permissions (`acc_` ids), ring too while it says they
/// are still open.
const OWED_CARD_WINDOW_MS: i64 = 7 * CARD_WINDOW_MS;

/// How long recovery waits before rechecking an ask or a card kept off the phone.
const OFF_PHONE_RECHECK_MS: i64 = 5 * 60_000;

pub(crate) enum AskPushOutcome {
    Reached(HashSet<String>),
    PresenceHeld,
    Settled,
}

enum Redispatch {
    /// The record settled or its delivery was superseded: stop retrying it.
    Settled,
    /// Sent; these receipt keys were reached or reported on.
    Reached(HashSet<String>),
    /// The send could not be attempted now; try again next tick.
    Deferred,
    /// Presence kept the ask off the phone; recheck it in five minutes.
    PresenceHeld,
}

enum OldCardCheck {
    /// Approvals doesn't declare `consent-open-cards/v1`: ask about each card.
    PerCard,
    /// `consent.open_cards` answered (`Some`: `id:round` keys to ring) or failed
    /// (`None`: ring no old card in this pass and remember nothing).
    Batch(Option<HashSet<String>>),
}

fn card_round_key(notice: &crate::session_notice::Notice) -> String {
    format!("{}:{}", notice.elicitation_id, notice.round)
}

/// A card that isn't open never opens again in the same round, but it stays in
/// the search for a week.
fn closed_cards() -> &'static std::sync::Mutex<crate::push_sender::BoundedSet<String>> {
    static CLOSED: std::sync::OnceLock<std::sync::Mutex<crate::push_sender::BoundedSet<String>>> =
        std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("push.closed_cards", &CLOSED)
}

impl ManagerRuntime {
    /// Start one redispatch pass on its own task unless one is still running,
    /// so a slow vault or hosted route never delays the cadence tick.
    pub(crate) fn spawn_push_redispatch(self: &Arc<Self>, now: i64) {
        if self.push_redispatch_in_flight.swap(true, Ordering::SeqCst) {
            return;
        }
        let release = SingleFlightRelease::new(Arc::clone(&self.push_redispatch_in_flight));
        let runtime = Arc::clone(self);
        tokio::spawn(async move {
            let _release = release;
            runtime.refresh_whether_a_phone_rings(now).await;
            runtime.redispatch_due_pushes(now).await;
        });
    }

    /// Resend every delivery whose retry is due at `now`. Returns how many
    /// deliveries were resent.
    pub async fn redispatch_due_pushes(&self, now: i64) -> usize {
        let recovered = self.dispatch_say_retractions(now).await
            + self.recover_missing_ask_pushes(now).await
            + self.push_cards_that_await_the_phones(now).await
            + self.recover_user_notice_pushes(now).await;
        let due = match self.store.due_push_redispatches(now, DUE_BATCH) {
            Ok(due) => due,
            Err(error) => {
                eprintln!("[push] redispatch read failed: {error}");
                return recovered;
            }
        };
        let mut groups: BTreeMap<
            (String, String, bool),
            (HashSet<String>, BTreeMap<String, String>),
        > = BTreeMap::new();
        for row in due {
            let group = groups
                .entry((row.record_id, row.delivery_key, row.lookup_retry))
                .or_default();
            group.0.insert(row.device_fingerprint.clone());
            group.1.insert(row.device, row.device_fingerprint);
        }
        let mut resent = recovered;
        for ((record_id, delivery_key, lookup_retry), (fingerprints, devices)) in groups {
            if delivery_key == prefrontal_core_store::departed_ask_key(&record_id) {
                let sent = self.withdraw_departed_ask(&record_id, now, &fingerprints);
                resent += usize::from(sent.await);
                continue;
            }
            let outcome = if delivery_key.starts_with("notice-summary:")
                || delivery_key.starts_with("notice-")
            {
                match self
                    .push_user_notice_key_with_lookup_retry(
                        &delivery_key,
                        now,
                        Some(&fingerprints),
                        lookup_retry,
                    )
                    .await
                {
                    Some(reached) if reached.is_empty() => Redispatch::Settled,
                    Some(reached) => Redispatch::Reached(reached),
                    None => Redispatch::Deferred,
                }
            } else if let Some(round) =
                crate::session_notice::elicitation_push_key_round(&record_id, &delivery_key)
            {
                self.redispatch_elicitation(&record_id, round, &fingerprints)
                    .await
            } else {
                self.redispatch_ask(&record_id, &delivery_key, now, &fingerprints, lookup_retry)
                    .await
            };
            let bookkeeping = match outcome {
                Redispatch::Settled if lookup_retry => devices.keys().try_for_each(|device| {
                    self.store
                        .clear_push_redispatch(&record_id, &delivery_key, Some(device))
                }),
                Redispatch::Settled => {
                    self.store
                        .clear_push_redispatch(&record_id, &delivery_key, None)
                }
                Redispatch::Reached(reached)
                    if reached.contains(crate::push_sender::ROSTER_READ_DEVICE) =>
                {
                    // No phone was tried, so no due phone can be cleared:
                    // each keeps its retry for the next pass.
                    Ok(())
                }
                Redispatch::Reached(reached) => {
                    resent += 1;
                    // A phone that left the roster, or that another send
                    // reached first, got no new receipt: stop retrying it. A
                    // phone that an incomplete list left out may still be
                    // paired, so it keeps its retry.
                    devices
                        .iter()
                        .filter(|(device, _)| !reached.contains(*device))
                        .try_for_each(|(device, phone)| {
                            if reached.contains(&left_out_key(phone)) {
                                return self.store.pause_push_redispatch(
                                    &record_id,
                                    &delivery_key,
                                    device,
                                    now,
                                );
                            }
                            self.store.clear_push_redispatch(
                                &record_id,
                                &delivery_key,
                                Some(device),
                            )
                        })
                }
                Redispatch::Deferred => Ok(()),
                Redispatch::PresenceHeld => devices.keys().try_for_each(|device| {
                    self.store.defer_push_redispatch(
                        &record_id,
                        &delivery_key,
                        device,
                        now,
                        now.saturating_add(OFF_PHONE_RECHECK_MS),
                    )
                }),
            };
            if let Err(error) = bookkeeping {
                eprintln!("[push] redispatch bookkeeping failed for {record_id}: {error}");
            }
        }
        resent
    }

    async fn recover_missing_ask_pushes(&self, now: i64) -> usize {
        let missing = match self.store.missing_ask_pushes(now) {
            Ok(missing) => missing,
            Err(error) => {
                eprintln!("[push] missing first-send read failed: {error}");
                return 0;
            }
        };
        let mut recovered = 0;
        // A round kept off the phone has no delivery receipt for that round,
        // so it is found again on every pass. Recheck presence only after the
        // last off-phone decision is five minutes old.
        let ids: Vec<String> = missing
            .iter()
            .map(|candidate| candidate.ask.request_id.clone())
            .collect();
        let recently_off_phone: HashSet<String> = match self.store.presence_deliveries("ask", &ids)
        {
            Ok(rows) => rows
                .into_iter()
                .filter(|row| {
                    row.deliver != "phone"
                        && now.saturating_sub(row.decided_at_ms) < OFF_PHONE_RECHECK_MS
                })
                .map(|row| row.id)
                .collect(),
            Err(error) => {
                eprintln!("[push] missing first-send read failed: {error}");
                return 0;
            }
        };
        for candidate in missing {
            if recently_off_phone.contains(&candidate.ask.request_id) {
                continue;
            }
            if !crate::push_sender::ask_delivery_eligible(&candidate.ask)
                || candidate.ask.silence_policy.as_ref().is_some_and(|policy| {
                    policy.mode == prefrontal_core::ask::types::SilencePolicyMode::VetoWindow
                        && policy.wait_until.is_some_and(|deadline| deadline <= now)
                })
            {
                continue;
            }
            let key = crate::push_sender::ask_delivery_key(
                &candidate.ask.request_id,
                candidate.revision,
                candidate.round,
            );
            // An empty roster or read outage can leave a delivery without a
            // receipt across several passes. Report it only once per process.
            static LOGGED: std::sync::OnceLock<
                std::sync::Mutex<crate::push_sender::BoundedSet<String>>,
            > = std::sync::OnceLock::new();
            if prefrontal_core::held_memory::once("push.recovery_log", &LOGGED)
                .lock()
                .expect("push recovery log poisoned")
                .insert(key.clone())
            {
                eprintln!("[push] recovering lost first delivery {key}");
            }
            if self
                .push_ask_to_devices(
                    &candidate.ask,
                    PushKind::Delivery,
                    candidate.event_at_ms,
                    now,
                    Some(&key),
                    None,
                    None,
                    Some(
                        &prefrontal_core_store::presence_delivery::AskPresenceTarget::Revision(
                            candidate.revision,
                        ),
                    ),
                    None,
                )
                .await
                .is_some_and(
                    |outcome| matches!(outcome, AskPushOutcome::Reached(keys) if !keys.is_empty()),
                )
            {
                recovered += 1;
            }
        }
        recovered
    }

    /// A card that the computer announced rings on the phones once the person has
    /// left the computer without answering it. A card that was meant for the
    /// phones, but whose first push tried none of them (their list couldn't be
    /// read, or Prefrontal stopped before the push), is pushed again. A card for
    /// which no place was decided gets its decision and its push now.
    async fn push_cards_that_await_the_phones(&self, now: i64) -> usize {
        let cards = match self.store.open_cards_owed_a_push(
            now.saturating_sub(CARD_WINDOW_MS),
            now.saturating_sub(OFF_PHONE_RECHECK_MS),
            now.saturating_sub(OWED_CARD_WINDOW_MS),
            now.saturating_sub(prefrontal_core_store::push_retry_backoff_ms(1)),
        ) {
            Ok(cards) => cards,
            Err(error) => {
                eprintln!("[push] cards that await the phones can't be read: {error}");
                return 0;
            }
        };
        let mut eligible = Vec::with_capacity(cards.len());
        for (body, opened_at) in cards {
            let Some(notice) = serde_json::from_str(&body)
                .ok()
                .and_then(|body| crate::session_notice::Notice::parse(body).ok())
            else {
                continue;
            };
            if notice.fields["expires_at_ms"]
                .as_i64()
                .is_some_and(|expires_at| expires_at <= now)
            {
                continue;
            }
            eligible.push((notice, opened_at));
        }
        let old_notices: Vec<_> = eligible
            .iter()
            .filter(|(_, opened_at)| now.saturating_sub(*opened_at) > CARD_WINDOW_MS)
            .map(|(notice, _)| notice)
            .collect();
        let old_check = if old_notices.is_empty() {
            OldCardCheck::PerCard
        } else {
            self.check_old_cards(now, &old_notices).await
        };
        let mut sent = 0;
        let mut approvals_answers = true;
        for (notice, opened_at) in &eligible {
            if now.saturating_sub(*opened_at) > CARD_WINDOW_MS {
                match &old_check {
                    OldCardCheck::Batch(Some(open)) => {
                        if !open.contains(&card_round_key(notice)) {
                            continue;
                        }
                    }
                    OldCardCheck::Batch(None) => continue,
                    OldCardCheck::PerCard => {
                        if !approvals_answers {
                            continue;
                        }
                        match self.approvals_still_has_open(notice).await {
                            Some(true) => {}
                            Some(false) => continue,
                            None => {
                                // After one failed Approvals lookup, skip further
                                // old cards this pass; the next pass asks again.
                                approvals_answers = false;
                                continue;
                            }
                        }
                    }
                }
            }
            let reached = self.push_tool_permission_notice_to(notice, None).await;
            sent += usize::from(reached.is_some_and(|phones| !phones.is_empty()));
        }
        sent
    }

    /// Asks old cards together when Approvals declares `consent-open-cards/v1`,
    /// and one by one otherwise.
    async fn check_old_cards(
        &self,
        now: i64,
        old_notices: &[&crate::session_notice::Notice],
    ) -> OldCardCheck {
        let Some(client) = self.consent_client() else {
            return OldCardCheck::PerCard;
        };
        let declared = client
            .provider_capabilities(crate::clock::now_ms())
            .await
            .ok()
            .is_some_and(|capabilities| {
                capabilities
                    .iter()
                    .any(|cap| cap == crate::consent_client::CAP_CONSENT_OPEN_CARDS_V1)
            });
        if !declared {
            return OldCardCheck::PerCard;
        }
        OldCardCheck::Batch(self.approvals_open_cards(now, &client, old_notices).await)
    }

    /// Asks `consent.open_cards` once per 64 different ids, on a route without a
    /// session. Returns the `id:round` keys of the notices to ring, or `None` if
    /// any call failed: a failed pass changes nothing and remembers nothing.
    async fn approvals_open_cards(
        &self,
        now: i64,
        client: &crate::consent_client::ConsentClient,
        old_notices: &[&crate::session_notice::Notice],
    ) -> Option<HashSet<String>> {
        let closed = closed_cards();
        let mut ids = BTreeSet::new();
        {
            let closed = closed.lock().expect("closed cards poisoned");
            for notice in old_notices {
                if !closed.contains(&card_round_key(notice)) {
                    ids.insert(notice.elicitation_id.clone());
                }
            }
        }
        let ids: Vec<String> = ids.into_iter().collect();
        let mut open_by_id: BTreeMap<String, Vec<(u64, Option<i64>)>> = BTreeMap::new();
        for chunk in ids.chunks(64) {
            let reply = client
                .call(
                    "consent.open_cards",
                    serde_json::json!({"ids": chunk}),
                    None,
                    crate::clock::now_ms(),
                )
                .await
                .ok()?;
            let open = reply.get("open")?.as_array()?;
            for card in open {
                let id = card["id"].as_str()?;
                open_by_id.entry(id.to_owned()).or_default().push((
                    card["round"].as_u64().unwrap_or(0),
                    card["expires_at_ms"].as_i64(),
                ));
            }
        }
        let mut closed = closed.lock().expect("closed cards poisoned");
        let mut ring = HashSet::new();
        for notice in old_notices {
            let key = card_round_key(notice);
            if closed.contains(&key) {
                continue;
            }
            let Some(cards) = open_by_id.get(&notice.elicitation_id) else {
                closed.insert(key);
                continue;
            };
            let mut newer = false;
            let mut open_here = false;
            for &(round, expires_at_ms) in cards {
                if round > u64::from(notice.round) {
                    newer = true;
                } else if round == u64::from(notice.round)
                    && !expires_at_ms.is_some_and(|expires_at| expires_at <= now)
                {
                    open_here = true;
                }
            }
            if newer {
                closed.insert(key);
            } else if open_here {
                ring.insert(key);
            }
        }
        Some(ring)
    }

    /// Whether Approvals says that the card still waits, or `None` when it can't
    /// be asked. It answers only about the cards that Prefrontal filed; any other
    /// one counts as closed here, as `OWED_CARD_WINDOW_MS` explains. The module that
    /// runs a tool files its permission question, never Prefrontal, so the states of
    /// those questions (`pending:user`) don't come up.
    async fn approvals_still_has_open(
        &self,
        notice: &crate::session_notice::Notice,
    ) -> Option<bool> {
        let closed = closed_cards();
        let id = &notice.elicitation_id;
        let key = card_round_key(notice);
        if closed.lock().expect("closed cards poisoned").contains(&key) {
            return Some(false);
        }
        let open = match self
            .consent_client()?
            .call(
                "consent.get",
                serde_json::json!({"elicitation_id": id}),
                None,
                crate::clock::now_ms(),
            )
            .await
        {
            Ok(card) => card["state"] == "pending",
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "elicitation_not_found" | "elicitation_not_owner"
                ) =>
            {
                false
            }
            Err(_) => return None,
        };
        if !open {
            closed.lock().expect("closed cards poisoned").insert(key);
        }
        Some(open)
    }

    async fn redispatch_ask(
        &self,
        record_id: &str,
        delivery_key: &str,
        now: i64,
        fingerprints: &HashSet<String>,
        lookup_retry: bool,
    ) -> Redispatch {
        let ask = match AskStore::get(self.store.as_ref(), record_id) {
            Ok(Some(ask)) => ask,
            Ok(None) => return Redispatch::Settled,
            Err(error) => {
                eprintln!("[push] redispatch ask read failed for {record_id}: {error}");
                return Redispatch::Deferred;
            }
        };
        let pending = ask.recipient_kind == AskRecipientKind::User
            && ask.answered_at.is_none()
            && ask.canceled_at.is_none()
            && ask.auto_proceeded_at.is_none();
        if !pending {
            return Redispatch::Settled;
        }
        if lookup_retry
            && (!crate::push_sender::ask_delivery_eligible(&ask)
                || ask.silence_policy.as_ref().is_some_and(|policy| {
                    policy.mode == prefrontal_core::ask::types::SilencePolicyMode::VetoWindow
                        && policy.wait_until.is_some_and(|deadline| deadline <= now)
                }))
        {
            return Redispatch::Settled;
        }
        let projection = match self.store.ask_wire_projection(&ask) {
            Ok(projection) => projection,
            Err(error) => {
                eprintln!("[push] redispatch ask read failed for {record_id}: {error}");
                return Redispatch::Deferred;
            }
        };
        // The same key the delivery planner builds; a different key means a
        // newer revision or round superseded this retry.
        let current_key = crate::push_sender::ask_delivery_key(
            &ask.request_id,
            projection["revision"].as_i64().unwrap_or(1),
            projection["round"].as_i64().unwrap_or(1),
        );
        if current_key != delivery_key {
            return Redispatch::Settled;
        }
        let Ok(Some((ask, form))) = self.ask_delivery_snapshot(&ask) else {
            return Redispatch::Deferred;
        };
        let event_at_ms = projection["updatedAtMs"]
            .as_i64()
            .unwrap_or(ask.asked_at)
            .max(ask.asked_at);
        match self
            .push_ask_to_devices(
                &ask,
                PushKind::Delivery,
                event_at_ms,
                now,
                Some(delivery_key),
                form.as_ref(),
                None,
                Some(
                    &prefrontal_core_store::presence_delivery::AskPresenceTarget::Revision(
                        projection["revision"].as_i64().unwrap_or(1),
                    ),
                ),
                Some(fingerprints),
            )
            .await
        {
            Some(AskPushOutcome::PresenceHeld) => Redispatch::PresenceHeld,
            Some(AskPushOutcome::Settled) => Redispatch::Settled,
            Some(AskPushOutcome::Reached(reached)) => Redispatch::Reached(reached),
            None => Redispatch::Deferred,
        }
    }

    async fn redispatch_elicitation(
        &self,
        record_id: &str,
        round: u32,
        fingerprints: &HashSet<String>,
    ) -> Redispatch {
        match self.store.tool_permission_round_is_over(record_id, round) {
            Ok(false) => {}
            Ok(true) => return Redispatch::Settled,
            Err(_) => return Redispatch::Deferred,
        }
        let opened = ["escalated", "user_ask"].iter().map(|purpose| {
            self.store
                .tool_permission_notice_in_round(record_id, purpose, round)
        });
        let body = match opened.collect::<Result<Vec<_>, _>>() {
            Ok(rows) => match rows.into_iter().flatten().next() {
                Some(body) => body,
                None => return Redispatch::Settled,
            },
            Err(_) => return Redispatch::Deferred,
        };
        let Some(notice) = serde_json::from_str(&body)
            .ok()
            .and_then(|body| crate::session_notice::Notice::parse(body).ok())
        else {
            eprintln!("[push] opening notice for {record_id} no longer parses; not retried");
            return Redispatch::Settled;
        };
        match self
            .push_tool_permission_notice_to(&notice, Some(fingerprints))
            .await
        {
            Some(reached) => Redispatch::Reached(reached),
            None => Redispatch::Deferred,
        }
    }
}

#[cfg(test)]
#[path = "push_redispatch_tests.rs"]
mod tests;
