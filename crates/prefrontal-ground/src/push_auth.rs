//! Auth-mode sealing for phone pushes, and the two operations a paired phone
//! uses to learn and acknowledge this computer's push sender keys.
//!
//! A push sealed in HPKE Base mode can be forged by anyone who knows the
//! phone's public push key. In Auth mode the computer's sender key, held in the
//! vault (Claustrum) and never by core, authenticates every push, and the phone
//! accepts only sender keys it acknowledged. Core holds exact `read` and `seal`
//! grants on each key and asks the vault to seal with `credential.seal`.
//!
//! The vault says which sender keys exist, newest first ([`sender_keys`]); an
//! older vault has only one. Each phone, identified by its attested
//! `fed-phone:<fingerprint>` route, states the whole set of key ids it holds.
//! Every push is sealed with the newest key the phone acknowledged. When that is
//! impossible nothing is sent. A phone with no acknowledged key must register
//! again before it can receive pushes.
//!
//! An Auth-mode push that somebody recorded opens once its public-key exchange
//! can be broken. AuthPSK mode (version 3 of the envelope) also needs a secret
//! that the phone fetched from the vault over its own connection. A phone says
//! which secrets it holds by their ids, and [`seals`] chooses version 3 where
//! every part knows it. The one thing that leads back from there to version 2 is
//! the vault's own answer that it doesn't know the secret. Neither the push
//! service nor Connected Devices can cause that: whoever controls the service
//! could otherwise ask for the weaker seal.
//!
//! In the same acknowledgement a phone names its own public sealing key. The
//! push service has that key too, but whoever controlled the service could
//! answer with another one and read the pushes. So a phone that named its key
//! over its own connection is sealed to that key only, and the service's answer
//! counts just for phones whose app doesn't name one yet.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialPublicKey, CredentialResolver, CredentialResolverError,
    CredentialSeal, NextPushSenderKey, PublicKeyAlgorithm, PushSenderKey, SealPhone, SealRequest,
    SenderKeyRetirement, VaultRefusal,
};
use prefrontal_core_store::{AlfonsoCoreStore, PushPhoneAck};
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use crate::push_sender::{
    decode_hex, PushFuture, PushSealAuthority, SealOutcome, SEALED_PAYLOAD_V2_MAX_BYTES,
    SEALED_PAYLOAD_V2_MIN_BYTES,
};

pub mod announced;
pub mod seals;
pub mod sender_keys;

use announced::{Announced, PushAnnouncements};
use sender_keys::Served;

// Keep the warning deduplicated even if the push authority is recreated.
static UNACKNOWLEDGED_PHONES_LOGGED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

/// Which sealing keys were already logged, as (log line, phone fingerprint).
static SEAL_KEYS_LOGGED: OnceLock<Mutex<HashSet<(&'static str, String)>>> = OnceLock::new();

/// Log once per phone and process where its sealing key comes from. The line
/// carries the start of the fingerprint and never a key.
fn log_seal_key_once(line: &'static str, fingerprint: &str) {
    if SEAL_KEYS_LOGGED
        .get_or_init(Mutex::default)
        .lock()
        .expect("seal key log set poisoned")
        .insert((line, fingerprint.to_owned()))
    {
        eprintln!("[push] {line} phone={}", short_phone(fingerprint));
    }
}

/// The start of a phone's fingerprint. Logs and health name a phone by it and
/// never by the whole fingerprint.
pub(crate) fn short_phone(fingerprint: &str) -> &str {
    fingerprint.get(..8).unwrap_or(fingerprint)
}

/// Every sender key core may seal with, and what an acknowledgement may state
/// beside `keyIds`: `{keys: [{keyId, publicKey, state}], ack_members}`.
pub const OP_SENDER_KEYS: &str = "push.sender_keys";
/// A phone states the sender key ids it holds, its own sealing key and the ids
/// of the secrets it holds: `{keyIds: [...], sealKey?, secretIds?}` ->
/// `{sealWith}`.
pub const OP_SENDER_KEY_ACK: &str = "push.sender_key_ack";

pub const OPERATIONS: [(&str, ManagementOperationKind); 2] = [
    (OP_SENDER_KEYS, ManagementOperationKind::Query),
    (OP_SENDER_KEY_ACK, ManagementOperationKind::Mutate),
];

/// The caller is not an attested paired phone (the simulator included).
pub const CALLER_NOT_PHONE: &str = "caller_not_phone";
/// The vault could not be read, so core cannot say which keys it serves. Never
/// answered with an empty list: the phone would drop every stored key.
pub const SENDER_KEYS_UNAVAILABLE: &str = "sender_keys_unavailable";
/// An acknowledgement named a key id core does not serve now.
pub const UNKNOWN_SENDER_KEY: &str = "unknown_sender_key";
pub const INVALID_PARAMS: &str = "invalid_params";
pub const STORE_ERROR: &str = "store_error";

/// How long one vault read or seal may take before the push is recorded as
/// `seal_unavailable` and left to the durable redispatch.
pub const VAULT_BUDGET: Duration = Duration::from_secs(2);

/// The optional members of an acknowledgement. An app sends only the listed
/// ones, because an older core refuses a member it doesn't know. The ids of
/// secrets mean nothing to a vault that has none.
fn ack_members(announced: Announced) -> &'static [&'static str] {
    if announced.vault_secrets == Some(true) {
        &["sealKey", "secretIds"]
    } else {
        &["sealKey"]
    }
}

pub fn handles(method: &str) -> bool {
    OPERATIONS.iter().any(|(name, _)| *name == method)
}

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .into_iter()
        .map(|(name, kind)| ManagementOperation {
            name: name.into(),
            kind,
            description: None,
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq)]
pub struct PushOpError {
    pub code: &'static str,
    pub message: String,
    pub detail: Option<Value>,
}

impl PushOpError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: None,
        }
    }
}

/// The vault calls core makes for sender keys, under core's own launch-nonce
/// consumer identity.
pub trait SenderKeyVault: Send + Sync {
    /// The typed `credential.public_key` result for a KEM record.
    fn public_key<'a>(
        &'a self,
        record_id: &'a str,
    ) -> PushFuture<'a, Result<CredentialPublicKey, String>>;
    /// The `credential.seal` result.
    fn seal<'a>(
        &'a self,
        request: SealRequest<'a>,
    ) -> PushFuture<'a, Result<CredentialSeal, CredentialResolverError>>;

    // Only a vault that announces `announced::VAULT_SECRETS` is asked these.

    /// The sender keys that exist, newest first.
    fn sender_keys(&self) -> PushFuture<'_, Result<Vec<PushSenderKey>, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }
    /// Make the next sender key. Never repeated after a lost answer.
    fn next_sender_key(
        &self,
    ) -> PushFuture<'_, Result<NextPushSenderKey, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }
    fn retire_sender_key<'a>(
        &'a self,
        _record_id: &'a str,
    ) -> PushFuture<'a, Result<SenderKeyRetirement, CredentialResolverError>> {
        Box::pin(async { Err(CredentialResolverError::unavailable()) })
    }
}

/// The production vault: core's claustrum consumer.
pub struct ResolverSenderKeyVault(pub Arc<dyn CredentialResolver>);

impl SenderKeyVault for ResolverSenderKeyVault {
    fn public_key<'a>(
        &'a self,
        record_id: &'a str,
    ) -> PushFuture<'a, Result<CredentialPublicKey, String>> {
        Box::pin(async move {
            self.0
                .public_key(record_id)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn seal<'a>(
        &'a self,
        request: SealRequest<'a>,
    ) -> PushFuture<'a, Result<CredentialSeal, CredentialResolverError>> {
        self.0.seal(request)
    }

    fn sender_keys(&self) -> PushFuture<'_, Result<Vec<PushSenderKey>, CredentialResolverError>> {
        self.0.push_sender_keys()
    }

    fn next_sender_key(
        &self,
    ) -> PushFuture<'_, Result<NextPushSenderKey, CredentialResolverError>> {
        self.0.push_sender_key_next()
    }

    fn retire_sender_key<'a>(
        &'a self,
        record_id: &'a str,
    ) -> PushFuture<'a, Result<SenderKeyRetirement, CredentialResolverError>> {
        self.0.push_sender_key_retire(record_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SenderPublicKey {
    /// Lowercase hex of the first 8 bytes of SHA-256 over the public key.
    pub key_id: String,
    pub public_key: [u8; 32],
}
prefrontal_core::held_bytes!(SenderPublicKey { key_id });

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn lower_hex_bytes(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2)
        || !text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).ok())
        .collect()
}

fn sender_public_key(key: CredentialPublicKey) -> Result<SenderPublicKey, String> {
    if key.algorithm != PublicKeyAlgorithm::X25519 {
        return Err("public-key reply is not an x25519 key".into());
    }
    let public_key: [u8; 32] = lower_hex_bytes(&key.public_key_hex)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or("public-key reply has no 32-byte lowercase public_key_hex")?;
    Ok(SenderPublicKey {
        key_id: key.key_id,
        public_key,
    })
}

/// The associated data of an envelope that names its sender key: the version
/// byte and the key id. Version 2 and 3 differ only in the byte.
pub fn envelope_aad(version: u8, key_id: &[u8; cortexkit_push_seal::KEY_ID_LEN]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(1 + key_id.len());
    aad.push(version);
    aad.extend_from_slice(key_id);
    aad
}

/// The associated data of a v2 envelope.
pub fn auth_aad(key_id: &[u8; cortexkit_push_seal::KEY_ID_LEN]) -> Vec<u8> {
    envelope_aad(cortexkit_push_seal::VERSION_AUTH, key_id)
}

/// One sender key core serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedSenderKey {
    pub record_id: String,
    pub key: SenderPublicKey,
    /// The newest key is current; the others are retiring.
    pub current: bool,
    /// Whether the vault can seal with a phone's secret under this key. A key
    /// made without that ability never gets it.
    pub has_secret: bool,
}

impl ServedSenderKey {
    fn wire(&self) -> Value {
        json!({
            "keyId": self.key.key_id,
            "publicKey": hex(&self.key.public_key),
            "state": if self.current { "current" } else { "retiring" },
        })
    }
}

/// Sealing with this computer's sender keys, the keys themselves, and the
/// per-phone acknowledgements in the store.
pub struct PushAuth {
    pub store: Arc<AlfonsoCoreStore>,
    vault: RwLock<Arc<dyn SenderKeyVault>>,
    announcements: RwLock<Arc<dyn PushAnnouncements>>,
    /// The one public key of an older vault, by record id. That record's key
    /// never changes, so the entry stays until the vault seals under another
    /// key id. What a newer vault lists is never kept.
    cache: Mutex<HashMap<String, SenderPublicKey>>,
    budget: Duration,
    /// Held for a whole acknowledgement. One waits for the vault before it is
    /// stored, and without a turn an older one could overwrite the sealing key
    /// that a newer one named meanwhile.
    ack_turn: tokio::sync::Mutex<()>,
    key_maker: tokio::sync::Mutex<sender_keys::KeyMaker>,
    pass_clock: Mutex<sender_keys::PassClock>,
    seals: seals::SealStates,
}

impl PushAuth {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("push.sender_keys", &self.cache);
        report.collection("push.phone_seals", &self.seals.phones);
    }
}

impl PushAuth {
    /// Seals in version 2 only, until [`Self::with_announcements`] says where to
    /// read what the vault and Connected Devices announce.
    pub fn new(store: Arc<AlfonsoCoreStore>, vault: Arc<dyn SenderKeyVault>) -> Self {
        Self {
            store,
            vault: RwLock::new(vault),
            announcements: RwLock::new(Arc::new(Announced::NEITHER)),
            cache: Mutex::new(HashMap::new()),
            budget: VAULT_BUDGET,
            ack_turn: tokio::sync::Mutex::new(()),
            key_maker: Default::default(),
            pass_clock: Default::default(),
            seals: Default::default(),
        }
    }

    pub fn with_announcements(self, announcements: Arc<dyn PushAnnouncements>) -> Self {
        *self
            .announcements
            .write()
            .expect("push announcements poisoned") = announcements;
        self
    }

    /// Replace the vault by an older one, so that no daemon's catalog is asked.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn replace_vault_for_test(&self, vault: Arc<dyn SenderKeyVault>) {
        *self.vault.write().expect("push vault poisoned") = vault;
        self.replace_announcements_for_test(Announced::NEITHER);
        self.cache
            .lock()
            .expect("sender key cache poisoned")
            .clear();
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn replace_announcements_for_test(&self, announced: Announced) {
        *self
            .announcements
            .write()
            .expect("push announcements poisoned") = Arc::new(announced);
    }

    fn vault(&self) -> Arc<dyn SenderKeyVault> {
        Arc::clone(&self.vault.read().expect("push vault poisoned"))
    }

    async fn announced(&self) -> Announced {
        let announcements = Arc::clone(
            &self
                .announcements
                .read()
                .expect("push announcements poisoned"),
        );
        announcements.read().await
    }

    /// Every key core serves, newest first. Fails as a whole when one can't be
    /// read: a partial list would make a phone drop the missing key.
    pub async fn served_keys(&self) -> Result<Vec<ServedSenderKey>, String> {
        Ok(self.read_served().await?.keys)
    }

    async fn served_or_error(&self) -> Result<Served, PushOpError> {
        self.read_served().await.map_err(|error| {
            eprintln!("[push] sender keys unavailable: {error}");
            PushOpError::new(
                SENDER_KEYS_UNAVAILABLE,
                "the vault holding this computer's push sender keys cannot be read now; keep the stored keys and read again later",
            )
        })
    }

    /// Serve one op for a caller. `phone` is the attested fingerprint of a
    /// paired phone route, `None` for every other caller.
    pub async fn serve_phone_op(
        &self,
        method: &str,
        params: &Value,
        phone: Option<&str>,
        now: i64,
    ) -> Result<Value, PushOpError> {
        let Some(phone) = phone else {
            return Err(PushOpError::new(
                CALLER_NOT_PHONE,
                "only a paired phone route may read or acknowledge push sender keys",
            ));
        };
        match method {
            OP_SENDER_KEYS => {
                expect_fields(params, &[])?;
                let served = self.served_or_error().await?;
                Ok(json!({
                    "keys": served.keys.iter().map(ServedSenderKey::wire).collect::<Vec<_>>(),
                    "ack_members": ack_members(served.announced),
                }))
            }
            OP_SENDER_KEY_ACK => self.acknowledge(phone, params, now).await,
            _ => Err(PushOpError::new(
                INVALID_PARAMS,
                format!("{method} is not a push sender key operation"),
            )),
        }
    }

    /// Replace everything noted for the phone. Nothing changes unless every id
    /// is served now and the other members are absent or valid. The write is
    /// committed before the reply names the key core will seal with.
    async fn acknowledge(
        &self,
        phone: &str,
        params: &Value,
        now: i64,
    ) -> Result<Value, PushOpError> {
        let _turn = self.ack_turn.lock().await;
        expect_fields(params, &["keyIds", "sealKey", "secretIds"])?;
        let ids = params
            .get("keyIds")
            .and_then(Value::as_array)
            .ok_or_else(|| PushOpError::new(INVALID_PARAMS, "keyIds must be a list of key ids"))?;
        if ids.is_empty() {
            return Err(PushOpError::new(
                INVALID_PARAMS,
                "keyIds must name at least one sender key the phone holds",
            ));
        }
        let mut key_ids = Vec::with_capacity(ids.len());
        for id in ids {
            let id = id
                .as_str()
                .filter(|id| id.len() == 16 && lower_hex_bytes(id).is_some())
                .ok_or_else(|| {
                    PushOpError::new(
                        INVALID_PARAMS,
                        "each keyIds entry must be 16 lowercase hex characters",
                    )
                })?;
            if !key_ids.iter().any(|known: &String| known == id) {
                key_ids.push(id.to_owned());
            }
        }
        let seal_key = params.get("sealKey").map(phone_seal_key).transpose()?;
        let secret_ids = params
            .get("secretIds")
            .map(|ids| phone_secret_ids(ids, &key_ids))
            .transpose()?;
        let served = self.served_or_error().await?;
        if secret_ids.is_some() && !ack_members(served.announced).contains(&"secretIds") {
            return Err(unknown_field("secretIds"));
        }
        let unknown: Vec<&String> = key_ids
            .iter()
            .filter(|id| !served.keys.iter().any(|key| &key.key.key_id == *id))
            .collect();
        if !unknown.is_empty() {
            let served_ids: Vec<&str> = served
                .keys
                .iter()
                .map(|key| key.key.key_id.as_str())
                .collect();
            return Err(PushOpError {
                code: UNKNOWN_SENDER_KEY,
                message: format!(
                    "this computer does not serve sender key {}; it serves {}",
                    unknown
                        .iter()
                        .map(|id| id.as_str())
                        .collect::<Vec<_>>()
                        .join(", "),
                    served_ids.join(", ")
                ),
                detail: Some(json!({
                    "unknownKeyIds": unknown,
                    "servedKeyIds": served_ids,
                })),
            });
        }
        let noted = PushPhoneAck {
            key_ids,
            seal_key: seal_key.map(str::to_owned),
            secret_ids: secret_ids.unwrap_or_default(),
        };
        self.store
            .replace_push_sender_key_acks(phone, &noted.key_ids, seal_key, &noted.secret_ids, now)
            .map_err(|error| PushOpError::new(STORE_ERROR, error.to_string()))?;
        self.work_out_seals(&served);
        let seal_with = seals::choose_seal(&served.keys, &noted, served.announced)
            .expect("every acknowledged id is served");
        Ok(json!({ "sealWith": seal_with.key.key.key_id }))
    }

    async fn seal_auth(
        &self,
        fingerprint: &str,
        noted: &PushPhoneAck,
        recipient: [u8; 32],
        plaintext: &[u8],
    ) -> SealOutcome {
        let served = match self.read_served().await {
            Ok(served) => served,
            Err(_) => {
                eprintln!("[push] seal failed category=sender_keys_unavailable");
                return SealOutcome::Unavailable("sender_keys_unavailable".into());
            }
        };
        if served.announced.submit_v3.is_none() {
            // It isn't known yet which version Connected Devices takes, and
            // guessing the older one would be a way back to version 2.
            return SealOutcome::Unavailable("connected_devices_unknown".into());
        }
        let outcome = self
            .seal_with_served(&served, fingerprint, noted, recipient, plaintext)
            .await;
        self.work_out_seals(&served);
        outcome
    }

    async fn seal_with_served(
        &self,
        served: &Served,
        fingerprint: &str,
        noted: &PushPhoneAck,
        recipient: [u8; 32],
        plaintext: &[u8],
    ) -> SealOutcome {
        // The newest key comes first, then the older one a phone that has not
        // moved yet still holds.
        let Some(choice) = seals::choose_seal(&served.keys, noted, served.announced) else {
            return SealOutcome::Unavailable("no_acknowledged_sender_key".into());
        };
        if let Some(secret_id) = choice.secret_id {
            let Some(phone) = seal_phone(fingerprint, secret_id) else {
                return SealOutcome::Invalid("phone fingerprint is not 16 bytes of hex".into());
            };
            match self
                .seal_once(choice.key, Some(phone), recipient, plaintext)
                .await
            {
                Ok(outcome) => return outcome,
                Err(SecretUnknown) => {
                    self.forget_secret(fingerprint, &choice.key.key.key_id, secret_id)
                }
            }
        }
        // Version 2 uses the newest acknowledged key, also after a refusal of an
        // older key's secret.
        let key = served
            .keys
            .iter()
            .find(|key| noted.key_ids.contains(&key.key.key_id))
            .unwrap_or(choice.key);
        self.seal_once(key, None, recipient, plaintext)
            .await
            .unwrap_or_else(|SecretUnknown| SealOutcome::Unavailable("vault_unavailable".into()))
    }

    /// The vault doesn't know the secret the phone named, for instance after an
    /// older backup was restored.
    fn forget_secret(&self, fingerprint: &str, key_id: &str, secret_id: &str) {
        log_seal_key_once("push_secret_unknown sealed_with=v2", fingerprint);
        if let Err(error) = self
            .store
            .forget_push_secret_id(fingerprint, key_id, secret_id)
        {
            eprintln!("[push] unknown secret still noted: {error}");
        }
    }

    /// One seal in version 3 with the phone's secret, or in version 2 without.
    async fn seal_once(
        &self,
        key: &ServedSenderKey,
        phone: Option<([u8; 16], [u8; 8])>,
        recipient_public_key: [u8; 32],
        plaintext: &[u8],
    ) -> Result<SealOutcome, SecretUnknown> {
        let (version, info) = match phone {
            Some(_) => (
                cortexkit_push_seal::VERSION_AUTH_PSK,
                cortexkit_push_seal::AUTH_PSK_INFO,
            ),
            None => (
                cortexkit_push_seal::VERSION_AUTH,
                cortexkit_push_seal::AUTH_INFO,
            ),
        };
        let key_id = cortexkit_push_seal::sender_key_id(&key.key.public_key);
        let log_failure = |category: &str| {
            eprintln!(
                "[push] seal failed sender_key_id={} category={category}",
                hex(&key_id)
            );
        };
        let aad = envelope_aad(version, &key_id);
        let request = SealRequest {
            credential_id: &key.record_id,
            recipient_public_key: &recipient_public_key,
            info,
            aad: &aad,
            plaintext,
            phone: phone.as_ref().map(|(fingerprint, secret_id)| SealPhone {
                fingerprint,
                psk_id: *secret_id,
            }),
        };
        let vault = self.vault();
        let unavailable = |category: &str| {
            log_failure(category);
            Ok(SealOutcome::Unavailable(category.into()))
        };
        let sealed = match tokio::time::timeout(self.budget, vault.seal(request)).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(error))
                if phone.is_some() && error.refusal() == Some(VaultRefusal::PushSecretUnknown) =>
            {
                return Err(SecretUnknown);
            }
            // Malformed vault data is retryable: the payload is not at fault,
            // and a later redispatch may receive a repaired vault reply.
            Ok(Err(error)) if error.class == CredentialErrorClass::InvalidResponse => {
                return unavailable("vault_reply_invalid");
            }
            Ok(Err(_)) => return unavailable("vault_unavailable"),
            Err(_) => return unavailable("vault_timeout"),
        };
        if sealed.key_id != key.key.key_id {
            // The record no longer holds the key core read; forget the cached
            // key so the next attempt reads it again, and send nothing now.
            self.cache
                .lock()
                .expect("sender key cache poisoned")
                .remove(&key.record_id);
            return unavailable("sender_key_mismatch");
        }
        let mut envelope = aad;
        envelope.extend_from_slice(&sealed.enc);
        envelope.extend_from_slice(&sealed.ciphertext);
        if !(SEALED_PAYLOAD_V2_MIN_BYTES..=SEALED_PAYLOAD_V2_MAX_BYTES).contains(&envelope.len()) {
            return Ok(SealOutcome::Invalid(format!(
                "v{version} envelope is {} bytes, outside {SEALED_PAYLOAD_V2_MIN_BYTES}..={SEALED_PAYLOAD_V2_MAX_BYTES}",
                envelope.len()
            )));
        }
        Ok(SealOutcome::Sealed(envelope))
    }
}

/// The vault's own refusal of the secret id it was given, and the only thing
/// that lets an alert go out in version 2 instead of version 3.
struct SecretUnknown;

/// A phone and the id of its secret as raw bytes.
fn seal_phone(fingerprint: &str, secret_id: &str) -> Option<([u8; 16], [u8; 8])> {
    Some((
        lower_hex_bytes(fingerprint)?.try_into().ok()?,
        lower_hex_bytes(secret_id)?.try_into().ok()?,
    ))
}

/// The ids of the secrets a phone holds, by sender key id. One bad entry refuses
/// all of them. The refusals name no id.
fn phone_secret_ids(
    value: &Value,
    key_ids: &[String],
) -> Result<BTreeMap<String, String>, PushOpError> {
    let refuse = |message: &str| PushOpError::new(INVALID_PARAMS, message);
    value
        .as_object()
        .ok_or_else(|| {
            refuse("secretIds must be an object that maps sender key ids to secret ids")
        })?
        .iter()
        .map(|(key_id, secret_id)| {
            if !key_ids.contains(key_id) {
                return Err(refuse(
                    "secretIds may only name sender keys that are also in keyIds",
                ));
            }
            let secret_id = secret_id
                .as_str()
                .filter(|id| id.len() == 16 && lower_hex_bytes(id).is_some())
                .ok_or_else(|| {
                    refuse("each secretIds value must be 16 lowercase hex characters")
                })?;
            Ok((key_id.clone(), secret_id.to_owned()))
        })
        .collect()
}

/// The public sealing key a phone names, exactly as it is stored.
fn phone_seal_key(value: &Value) -> Result<&str, PushOpError> {
    let key = value
        .as_str()
        .filter(|key| key.len() == 64 && lower_hex_bytes(key).is_some())
        .ok_or_else(|| {
            PushOpError::new(
                INVALID_PARAMS,
                "sealKey must be the phone's public sealing key: 64 lowercase hex characters",
            )
        })?;
    if key.bytes().all(|digit| digit == b'0') {
        return Err(PushOpError::new(
            INVALID_PARAMS,
            "sealKey must not be all zeros",
        ));
    }
    Ok(key)
}

/// A public sealing key as bytes. The service may write it in uppercase.
fn seal_key_bytes(text: &str) -> Result<[u8; 32], String> {
    decode_hex(text)?
        .try_into()
        .map_err(|_| "sealing public key is not 32 bytes".into())
}

fn unknown_field(name: &str) -> PushOpError {
    PushOpError::new(INVALID_PARAMS, format!("unknown field {name}"))
}

fn expect_fields(params: &Value, allowed: &[&str]) -> Result<(), PushOpError> {
    match params {
        Value::Null => Ok(()),
        Value::Object(map) => match map.keys().find(|key| !allowed.contains(&key.as_str())) {
            Some(key) => Err(unknown_field(key)),
            None => Ok(()),
        },
        _ => Err(PushOpError::new(INVALID_PARAMS, "params must be an object")),
    }
}

impl PushSealAuthority for PushAuth {
    fn seal_for<'a>(
        &'a self,
        fingerprint: &'a str,
        service_key: &'a str,
        plaintext: &'a [u8],
    ) -> PushFuture<'a, SealOutcome> {
        Box::pin(async move {
            if plaintext.len() > cortexkit_push_seal::MAX_PLAINTEXT_BYTES {
                return SealOutcome::Invalid(format!(
                    "plaintext is {} bytes, over the {} byte budget",
                    plaintext.len(),
                    cortexkit_push_seal::MAX_PLAINTEXT_BYTES
                ));
            }
            let noted = match self.store.push_phone_ack(fingerprint) {
                Ok(noted) => noted,
                Err(error) => {
                    eprintln!(
                        "[push] acknowledgement read failed for {}: {error}",
                        short_phone(fingerprint)
                    );
                    return SealOutcome::Unavailable("acknowledgement_unreadable".into());
                }
            };
            let recipient = match &noted.seal_key {
                Some(seal_key) => seal_key_bytes(seal_key),
                None => seal_key_bytes(service_key),
            };
            let recipient = match recipient {
                Ok(recipient) => recipient,
                Err(error) => return SealOutcome::Invalid(error),
            };
            if noted.key_ids.is_empty() {
                if prefrontal_core::held_memory::once(
                    "push.unacknowledged_log",
                    &UNACKNOWLEDGED_PHONES_LOGGED,
                )
                .lock()
                .expect("unacknowledged phone log set poisoned")
                .insert(fingerprint.to_owned())
                {
                    eprintln!(
                        "[push] sender_key_unacknowledged for {}; waiting for phone registration",
                        short_phone(fingerprint)
                    );
                }
                return SealOutcome::Unavailable("sender_key_unacknowledged".into());
            }
            if noted.seal_key.is_some()
                && !service_key.is_empty()
                && seal_key_bytes(service_key) != Ok(recipient)
            {
                log_seal_key_once("seal_key source=phone service_key=differs", fingerprint);
            }
            let outcome = self
                .seal_auth(fingerprint, &noted, recipient, plaintext)
                .await;
            if noted.seal_key.is_none() && matches!(outcome, SealOutcome::Sealed(_)) {
                log_seal_key_once("seal_key source=service", fingerprint);
            }
            outcome
        })
    }

    fn phone_named_key(&self, fingerprint: &str) -> bool {
        // A failed read counts as named: `seal_for` reads again and reports the
        // failure as one to retry, while "no" would end the push as an invalid
        // reply of the service.
        self.store
            .push_phone_ack(fingerprint)
            .map_or(true, |noted| noted.seal_key.is_some())
    }

    fn devices_module_seen(&self) -> PushFuture<'_, bool> {
        Box::pin(async move { self.announced().await.submit_v3.is_some() })
    }

    fn version_3_answered(&self, fingerprint: &str, refused: bool) {
        self.note_version_3_answer(fingerprint, refused);
    }

    fn stamp_event(&self, record_id: &str, proposed: i64) -> Result<i64, String> {
        self.store
            .next_push_event_stamp(record_id, proposed)
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests;
