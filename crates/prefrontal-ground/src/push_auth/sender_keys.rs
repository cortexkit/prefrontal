//! This computer's sender keys: which ones exist, the first one, and the pass
//! that makes the next key and retires the older one.
//!
//! The vault's list says which keys exist. It's read anew each time and never
//! kept, so a restored backup, a new key and a retired one count at once.

use cortexkit_claustrum_client::{PushSenderKey, VaultRefusal};
use tokio::time::Instant;

use super::*;
use crate::callosum_consumer::PushTargetsLookup;

/// The only key an older vault has, and the only one an earlier Prefrontal
/// knows.
pub const FIRST_SENDER_KEY: &str = "kem:mac-push:1";

const DAY_MS: i64 = 24 * 60 * 60_000;
/// A key older than this gets a successor.
const NEW_KEY_AFTER_MS: i64 = 365 * DAY_MS;
/// The older key stays at least this long beside the newer one. An earlier
/// Prefrontal knows only [`FIRST_SENDER_KEY`], and going back to one loses no
/// alert while that key exists.
const RETIRE_AFTER_MS: i64 = 30 * DAY_MS;
/// The next try after a pass that couldn't read the keys at all.
const PASS_RETRY_MS: i64 = 15 * 60_000;
/// How long no further first key is asked for after an answer got lost. The
/// vault may still be making that key, and a second request would then make
/// another one. It's far longer than the vault may take for one.
const LOST_ANSWER_WAIT: Duration = Duration::from_secs(60);

/// Held by whoever makes a key.
#[derive(Default)]
pub(super) struct KeyMaker {
    unanswered_at: Option<Instant>,
}

/// When the pass ran in this process. Nothing of it is stored: a restart runs
/// one more pass, and the vault's list decides what there is to do.
#[derive(Default)]
pub(super) struct PassClock {
    first_seen: Option<i64>,
    last: Option<i64>,
    /// A pass ran while both announcements were there.
    with_both: bool,
    retry_at: Option<i64>,
    first_key_checked: bool,
    seals_worked_out: bool,
}

impl PassClock {
    /// Once after the start when both announcements are there, then daily.
    fn due(&self, announced: Announced, now: i64) -> bool {
        let since = self.last.or(self.first_seen).unwrap_or(now);
        announced.vault_secrets == Some(true)
            && (announced.both() && !self.with_both || now.saturating_sub(since) >= DAY_MS)
    }
}

/// The keys that one phone or one alert is served from, newest first, and what
/// was announced when they were read.
pub(super) struct Served {
    pub keys: Vec<ServedSenderKey>,
    pub announced: Announced,
}

impl PushAuth {
    /// Read which keys exist. Fails as a whole when the vault can't be asked or
    /// hasn't been seen running yet: with a partial or an empty list a phone
    /// would drop the missing keys.
    pub(super) async fn read_served(&self) -> Result<Served, String> {
        let announced = self.announced().await;
        let keys = match announced.vault_secrets {
            None => return Err("the vault wasn't seen running yet".into()),
            Some(false) => vec![self.first_key_of_an_older_vault().await?],
            Some(true) => self
                .listed_keys()
                .await?
                .into_iter()
                .enumerate()
                .map(|(index, key)| served_key(index, key))
                .collect::<Result<_, _>>()?,
        };
        Ok(Served { keys, announced })
    }

    async fn first_key_of_an_older_vault(&self) -> Result<ServedSenderKey, String> {
        let cached = self
            .cache
            .lock()
            .expect("sender key cache poisoned")
            .get(FIRST_SENDER_KEY)
            .cloned();
        let key = match cached {
            Some(key) => key,
            None => {
                let vault = self.vault();
                let key = tokio::time::timeout(self.budget, vault.public_key(FIRST_SENDER_KEY))
                    .await
                    .map_err(|_| format!("{FIRST_SENDER_KEY}: vault read timed out"))?
                    .map_err(|error| format!("{FIRST_SENDER_KEY}: {error}"))?;
                let key = sender_public_key(key)
                    .map_err(|error| format!("{FIRST_SENDER_KEY}: {error}"))?;
                self.cache
                    .lock()
                    .expect("sender key cache poisoned")
                    .insert(FIRST_SENDER_KEY.into(), key.clone());
                key
            }
        };
        Ok(ServedSenderKey {
            record_id: FIRST_SENDER_KEY.into(),
            key,
            current: true,
            has_secret: false,
        })
    }

    /// The vault's list, newest key first. A computer without any key gets its
    /// first one here, so the list is never empty.
    async fn listed_keys(&self) -> Result<Vec<PushSenderKey>, String> {
        let keys = self.read_list().await?;
        if !keys.is_empty() {
            return Ok(keys);
        }
        let mut maker = self.key_maker.lock().await;
        // Whoever held the turn before may have made it.
        let keys = self.read_list().await?;
        if !keys.is_empty() {
            return Ok(keys);
        }
        if maker
            .unanswered_at
            .is_some_and(|at| at.elapsed() < LOST_ANSWER_WAIT)
        {
            return Err("the vault may still be making the first key".into());
        }
        let keys = self.make_key(&mut maker).await?;
        if keys.is_empty() {
            return Err("the vault made no first key".into());
        }
        Ok(keys)
    }

    async fn read_list(&self) -> Result<Vec<PushSenderKey>, String> {
        let vault = self.vault();
        tokio::time::timeout(self.budget, vault.sender_keys())
            .await
            .map_err(|_| "the vault's key list timed out".to_owned())?
            .map_err(|error| error.to_string())
    }

    /// Ask for the next key once and read the list afterwards, whatever the
    /// answer was. The list, not the answer, says whether there is a new key,
    /// so a lost answer never leads to a second request here.
    async fn make_key(&self, maker: &mut KeyMaker) -> Result<Vec<PushSenderKey>, String> {
        let vault = self.vault();
        // Set before the call, so that it also holds when this future is
        // dropped while the vault works.
        maker.unanswered_at = Some(Instant::now());
        match tokio::time::timeout(self.budget, vault.next_sender_key()).await {
            Ok(Ok(next)) => {
                maker.unanswered_at = None;
                eprintln!(
                    "[push] sender_key next record={} created={}",
                    next.credential_id, next.created
                );
            }
            Ok(Err(error)) => eprintln!("[push] sender_key next unanswered: {error}"),
            Err(_) => eprintln!("[push] sender_key next unanswered: timed out"),
        }
        self.read_list().await
    }

    /// Everything about sender keys that happens without a phone or an alert:
    /// the first key, the daily pass, and what health says after the start.
    /// Cheap to call often; it asks the vault only when something is due.
    pub async fn tend_sender_keys(&self, phones: &dyn PushTargetsLookup, now: i64) {
        let announced = self.announced().await;
        let Some(vault_secrets) = announced.vault_secrets else {
            return;
        };
        let (due, first_key, seals) = {
            let mut clock = self.pass_clock();
            clock.first_seen.get_or_insert(now);
            if clock.retry_at.is_some_and(|at| at > now) {
                return;
            }
            (
                clock.due(announced, now),
                vault_secrets && !clock.first_key_checked,
                announced.submit_v3.is_some() && !clock.seals_worked_out,
            )
        };
        if !(due || first_key || seals) {
            return;
        }
        let result = async {
            if due {
                self.key_pass(phones, announced, now).await?;
                let mut clock = self.pass_clock();
                clock.last = Some(now);
                clock.with_both |= announced.both();
            } else if first_key {
                self.listed_keys().await?;
            }
            if vault_secrets {
                self.pass_clock().first_key_checked = true;
            }
            self.refresh_seals().await
        }
        .await;
        let mut clock = self.pass_clock();
        clock.retry_at = match result {
            Ok(worked_out) => {
                clock.seals_worked_out |= worked_out;
                None
            }
            Err(error) => {
                eprintln!("[push] sender_key pass failed: {error}");
                Some(now.saturating_add(PASS_RETRY_MS))
            }
        };
    }

    fn pass_clock(&self) -> std::sync::MutexGuard<'_, PassClock> {
        self.pass_clock.lock().expect("sender key pass poisoned")
    }

    /// At most one of the two: make the next key, or retire the older one.
    /// Fails only when the keys can't be read; what the vault refuses waits for
    /// the next pass.
    async fn key_pass(
        &self,
        phones: &dyn PushTargetsLookup,
        announced: Announced,
        now: i64,
    ) -> Result<(), String> {
        let keys = self.listed_keys().await?;
        let (newest, older) = keys.split_first().expect("the list is never empty");
        let age = now.saturating_sub(newest.created_at_ms);
        if announced.both() && (!newest.has_secret || age > NEW_KEY_AFTER_MS) {
            let mut maker = self.key_maker.lock().await;
            // The vault holds at most two keys and makes no third.
            for key in older {
                if !self.retire(key).await {
                    return Ok(());
                }
            }
            self.make_key(&mut maker).await?;
        } else if age >= RETIRE_AFTER_MS && !older.is_empty() {
            if self.every_phone_holds(phones, &newest.key_id).await {
                for key in older {
                    self.retire(key).await;
                }
            }
        }
        Ok(())
    }

    /// Whether every paired phone acknowledged the key. A list that may leave a
    /// phone out proves nothing about that phone.
    async fn every_phone_holds(&self, phones: &dyn PushTargetsLookup, key_id: &str) -> bool {
        let Some(paired) = phones.read_all_paired().await else {
            return false;
        };
        paired.iter().all(|phone| {
            self.store
                .push_phone_ack(phone)
                .is_ok_and(|noted| noted.key_ids.iter().any(|held| held == key_id))
        })
    }

    pub(super) async fn retire(&self, key: &PushSenderKey) -> bool {
        let vault = self.vault();
        let record = key.credential_id.as_str();
        let failure = match tokio::time::timeout(self.budget, vault.retire_sender_key(record)).await
        {
            Ok(Ok(_)) => {
                eprintln!("[push] sender_key retired record={record}");
                return true;
            }
            Ok(Err(error)) if error.refusal() == Some(VaultRefusal::PushKeyInUse) => {
                "push_key_in_use".to_owned()
            }
            Ok(Err(error)) => error.to_string(),
            Err(_) => "timed out".to_owned(),
        };
        eprintln!("[push] sender_key not retired record={record}: {failure}");
        false
    }
}

fn served_key(index: usize, key: PushSenderKey) -> Result<ServedSenderKey, String> {
    let public_key = lower_hex_bytes(&key.public_key_hex)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| format!("{}: no 32-byte public key", key.credential_id))?;
    Ok(ServedSenderKey {
        record_id: key.credential_id,
        key: SenderPublicKey {
            key_id: key.key_id,
            public_key,
        },
        current: index == 0,
        has_secret: key.has_secret,
    })
}
