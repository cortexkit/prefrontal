//! Which seal a phone's alerts get, and what health says about it.

use std::collections::BTreeMap;

use prefrontal_core_store::PushPhoneAck;

use super::sender_keys::Served;
use super::*;

/// The key an alert is sealed with, and the id of the phone's secret when it's
/// sealed in version 3.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealChoice<'a> {
    pub key: &'a ServedSenderKey,
    pub secret_id: Option<&'a str>,
}

/// Choose the seal for one phone from the keys that exist now, newest first.
/// `None`: the phone acknowledged none of them, so it could open nothing.
pub fn choose_seal<'a>(
    keys: &'a [ServedSenderKey],
    noted: &'a PushPhoneAck,
    announced: Announced,
) -> Option<SealChoice<'a>> {
    let held = |key: &&ServedSenderKey| noted.key_ids.contains(&key.key.key_id);
    let with_secret = keys
        .iter()
        .filter(held)
        .filter(|key| announced.both() && key.has_secret)
        .find_map(|key| {
            Some(SealChoice {
                key,
                secret_id: Some(noted.secret_ids.get(&key.key.key_id)?),
            })
        });
    with_secret.or_else(|| {
        keys.iter().find(held).map(|key| SealChoice {
            key,
            secret_id: None,
        })
    })
}

/// The seal one phone gets, as health names it. `missing` is the first part
/// that keeps it from version 3.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PhoneSeal {
    pub(super) seal: &'static str,
    pub(super) missing: Option<&'static str>,
}

impl prefrontal_core::held_memory::HeldBytes for PhoneSeal {
    fn held_bytes(&self, _: &mut prefrontal_core::held_memory::Meter) -> usize {
        0
    }
}

pub(super) fn phone_seal(served: &Served, noted: &PushPhoneAck) -> PhoneSeal {
    let choice = choose_seal(&served.keys, noted, served.announced);
    let seal = match choice {
        Some(SealChoice {
            secret_id: Some(_), ..
        }) => {
            return PhoneSeal {
                seal: "v3",
                missing: None,
            }
        }
        Some(_) => "v2",
        None => "none",
    };
    let missing = if served.announced.submit_v3 != Some(true) {
        "devices_module"
    } else if served.announced.vault_secrets != Some(true) {
        "vault"
    } else if choice.is_none() {
        "no_common_key"
    } else if !served
        .keys
        .iter()
        .any(|key| key.has_secret && noted.key_ids.contains(&key.key.key_id))
    {
        "key_without_secret"
    } else {
        "phone_without_secret"
    };
    PhoneSeal {
        seal,
        missing: Some(missing),
    }
}

/// What health reads. Keyed by the whole fingerprint, which never leaves here.
#[derive(Default)]
pub(super) struct SealStates {
    pub phones: Mutex<BTreeMap<String, PhoneSeal>>,
    /// Phones whose last version 3 alert was refused because the receiver
    /// doesn't know that version.
    refused: Mutex<HashSet<String>>,
}

impl PushAuth {
    /// The seal of each noted phone, for `health.check`. Reads memory only.
    pub fn push_seals(&self) -> Value {
        let refused = self.seals.refused.lock().expect("push seals poisoned");
        self.seals
            .phones
            .lock()
            .expect("push seals poisoned")
            .iter()
            .map(|(phone, state)| {
                let mut entry = json!({"phone": short_phone(phone), "seal": state.seal});
                if let Some(missing) = state.missing {
                    entry["missing"] = json!(missing);
                } else if refused.contains(phone) {
                    entry["refused"] = json!("unknown_version");
                }
                entry
            })
            .collect()
    }

    /// Work out every phone's seal from keys that were just read.
    pub(super) fn work_out_seals(&self, served: &Served) {
        let noted = match self.store.noted_push_phones() {
            Ok(noted) => noted,
            Err(error) => {
                eprintln!("[push] seals not worked out: {error}");
                return;
            }
        };
        let phones: BTreeMap<_, _> = noted
            .into_iter()
            .map(|(phone, noted)| {
                let seal = phone_seal(served, &noted);
                (phone, seal)
            })
            .collect();
        self.seals
            .refused
            .lock()
            .expect("push seals poisoned")
            .retain(|phone| phones.contains_key(phone));
        *self.seals.phones.lock().expect("push seals poisoned") = phones;
    }

    /// Read the keys and work out every phone's seal. Without a noted phone the
    /// vault isn't asked. Answers false while Connected Devices wasn't seen
    /// running yet, because the seals depend on it.
    pub(super) async fn refresh_seals(&self) -> Result<bool, String> {
        let nobody = self
            .store
            .noted_push_phones()
            .map_err(|error| error.to_string())?
            .is_empty();
        if nobody {
            self.seals
                .phones
                .lock()
                .expect("push seals poisoned")
                .clear();
            return Ok(true);
        }
        let served = self.read_served().await?;
        self.work_out_seals(&served);
        Ok(served.announced.submit_v3.is_some())
    }

    pub(super) fn note_version_3_answer(&self, phone: &str, refused: bool) {
        let mut phones = self.seals.refused.lock().expect("push seals poisoned");
        if !refused {
            phones.remove(phone);
        } else if phones.insert(phone.to_owned()) {
            tracing::warn!(
                phone = short_phone(phone),
                "phone alerts wait: version 3 of the envelope isn't known where they are sent"
            );
        }
    }
}
