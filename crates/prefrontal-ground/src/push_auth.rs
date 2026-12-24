//! Auth-mode sealing for phone pushes, and the two operations a paired phone
//! uses to learn and acknowledge this computer's push sender keys.
//!
//! A push sealed in HPKE Base mode can be forged by anyone who knows the
//! phone's public push key. In Auth mode the computer's sender key, held in the
//! vault (Claustrum) and never by core, authenticates every push, and the phone
//! accepts only sender keys it acknowledged. Core holds exact `read` and `seal`
//! grants on each key: it reads the public half with `credential.public_key`
//! and asks the vault to seal with `credential.seal`.
//!
//! Sender keys are vault records named in `phone_push.sender_keys`, current key
//! first; the others are retiring keys kept while phones move to the current
//! one. Each phone, identified by its attested `fed-phone:<fingerprint>`
//! route, states the whole set of key ids it holds. Every push is sealed in Auth
//! mode, with the first configured key the phone acknowledged. When that is
//! impossible nothing is sent. A phone with no acknowledged key must register
//! again before it can receive pushes.
//!
//! In the same acknowledgement a phone names its own public sealing key. The
//! push service has that key too, but whoever controlled the service could
//! answer with another one and read the pushes. So a phone that named its key
//! over its own connection is sealed to that key only, and the service's answer
//! counts just for phones whose app doesn't name one yet.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialPublicKey, CredentialResolver, CredentialResolverError,
    CredentialSeal, PublicKeyAlgorithm, SealRequest,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use crate::push_sender::{
    decode_hex, PushFuture, PushSealAuthority, SealOutcome, SEALED_PAYLOAD_V2_MAX_BYTES,
    SEALED_PAYLOAD_V2_MIN_BYTES,
};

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
        let phone = fingerprint.get(..8).unwrap_or(fingerprint);
        eprintln!("[push] {line} phone={phone}");
    }
}

/// Every sender key core may seal with, and what an acknowledgement may state
/// beside `keyIds`: `{keys: [{keyId, publicKey, state}], ack_members}`.
pub const OP_SENDER_KEYS: &str = "push.sender_keys";
/// A phone states the sender key ids it holds and its own sealing key:
/// `{keyIds: [...], sealKey?}` -> `{sealWith}`.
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
/// ones, because an older core refuses a member it doesn't know.
const ACK_MEMBERS: [&str; 1] = ["sealKey"];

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

/// The sender key ids used when the config names none: the default the
/// `phone_push.sender_keys` schema declares, read from the generated JSON
/// Schema so core and the config schema state it once.
pub fn default_sender_key_ids() -> Vec<String> {
    crate::core_config::schema::core_config_schema()
        .pointer("/properties/phone_push/properties/sender_keys/default")
        .and_then(Value::as_array)
        .map(|ids| {
            ids.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .expect("the core config schema declares a default phone_push.sender_keys")
}

/// The ordered sender key ids from a config layer, or the default when the
/// layer has no `phone_push.sender_keys`. Refuses an empty list, a repeated id
/// and an id that does not name a KEM record.
pub fn sender_key_ids_from_config(layer: Option<&Value>) -> Result<Vec<String>, String> {
    let Some(list) = layer.and_then(|layer| layer.pointer("/phone_push/sender_keys")) else {
        return Ok(default_sender_key_ids());
    };
    let list = list
        .as_array()
        .ok_or("phone_push.sender_keys must be a list of vault key ids")?;
    if list.is_empty() {
        return Err("phone_push.sender_keys must name at least one vault key".into());
    }
    let mut seen = HashSet::new();
    let mut ids = Vec::with_capacity(list.len());
    for id in list {
        let id = id
            .as_str()
            .filter(|id| id.starts_with("kem:") && id.len() > 4)
            .ok_or("phone_push.sender_keys entries must be vault key ids such as kem:mac-push:1")?;
        if !seen.insert(id) {
            return Err(format!(
                "phone_push.sender_keys must not name the same vault key twice ({id})"
            ));
        }
        ids.push(id.to_owned());
    }
    Ok(ids)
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

/// The associated data of a v2 envelope: the version byte and the key id.
pub fn auth_aad(key_id: &[u8; cortexkit_push_seal::KEY_ID_LEN]) -> Vec<u8> {
    let mut aad = Vec::with_capacity(1 + key_id.len());
    aad.push(cortexkit_push_seal::VERSION_AUTH);
    aad.extend_from_slice(key_id);
    aad
}

/// A v2 envelope: `0x02 || key_id || enc || ciphertext`.
pub fn auth_envelope(
    key_id: &[u8; cortexkit_push_seal::KEY_ID_LEN],
    enc: &[u8],
    ciphertext: &[u8],
) -> Vec<u8> {
    let mut envelope = auth_aad(key_id);
    envelope.extend_from_slice(enc);
    envelope.extend_from_slice(ciphertext);
    envelope
}

/// One sender key core serves, in config order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedSenderKey {
    pub record_id: String,
    pub key: SenderPublicKey,
    /// The first configured key is current; the others are retiring.
    pub current: bool,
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

/// Sender key configuration, the cache of their public keys, and the
/// per-phone acknowledgements in the store.
pub struct PushAuth {
    pub store: Arc<AlfonsoCoreStore>,
    vault: RwLock<Arc<dyn SenderKeyVault>>,
    record_ids: Mutex<Vec<String>>,
    /// Public keys read from the vault, by record id. A record's key never
    /// changes (rotation mints a new record), so entries stay until the
    /// configured list changes or the vault seals under another key id.
    cache: Mutex<HashMap<String, SenderPublicKey>>,
    budget: Duration,
    /// Held for a whole acknowledgement. One waits for the vault before it is
    /// stored, and without a turn an older one could overwrite the sealing key
    /// that a newer one named meanwhile.
    ack_turn: tokio::sync::Mutex<()>,
}

impl PushAuth {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("push.sender_keys", &self.cache);
    }
}

impl PushAuth {
    pub fn new(store: Arc<AlfonsoCoreStore>, vault: Arc<dyn SenderKeyVault>) -> Self {
        Self {
            store,
            vault: RwLock::new(vault),
            record_ids: Mutex::new(default_sender_key_ids()),
            cache: Mutex::new(HashMap::new()),
            budget: VAULT_BUDGET,
            ack_turn: tokio::sync::Mutex::new(()),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn replace_vault_for_test(&self, vault: Arc<dyn SenderKeyVault>) {
        *self.vault.write().expect("push vault poisoned") = vault;
        self.cache
            .lock()
            .expect("sender key cache poisoned")
            .clear();
    }

    fn vault(&self) -> Arc<dyn SenderKeyVault> {
        Arc::clone(&self.vault.read().expect("push vault poisoned"))
    }

    /// Apply a configured list. A changed list drops every cached public key,
    /// so the next read asks the vault again.
    pub fn set_sender_key_ids(&self, ids: Vec<String>) -> bool {
        let mut current = self.record_ids.lock().expect("sender key ids poisoned");
        if *current == ids {
            return false;
        }
        *current = ids;
        self.cache
            .lock()
            .expect("sender key cache poisoned")
            .clear();
        true
    }

    pub fn sender_key_ids(&self) -> Vec<String> {
        self.record_ids
            .lock()
            .expect("sender key ids poisoned")
            .clone()
    }

    /// Every configured key with its public half, in config order. Fails as a
    /// whole when any key cannot be read: a partial list would make a phone
    /// drop the missing key.
    pub async fn served_keys(&self) -> Result<Vec<ServedSenderKey>, String> {
        let ids = self.sender_key_ids();
        let mut served = Vec::with_capacity(ids.len());
        for (index, record_id) in ids.iter().enumerate() {
            let cached = self
                .cache
                .lock()
                .expect("sender key cache poisoned")
                .get(record_id)
                .cloned();
            let key = match cached {
                Some(key) => key,
                None => {
                    let vault = self.vault();
                    let key = tokio::time::timeout(self.budget, vault.public_key(record_id))
                        .await
                        .map_err(|_| format!("{record_id}: vault read timed out"))?
                        .map_err(|error| format!("{record_id}: {error}"))?;
                    let key =
                        sender_public_key(key).map_err(|error| format!("{record_id}: {error}"))?;
                    // Cache only while the configured list still names it.
                    if self.sender_key_ids().contains(record_id) {
                        self.cache
                            .lock()
                            .expect("sender key cache poisoned")
                            .insert(record_id.clone(), key.clone());
                    }
                    key
                }
            };
            served.push(ServedSenderKey {
                record_id: record_id.clone(),
                key,
                current: index == 0,
            });
        }
        Ok(served)
    }

    async fn served_or_error(&self) -> Result<Vec<ServedSenderKey>, PushOpError> {
        self.served_keys().await.map_err(|error| {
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
                    "keys": served.iter().map(ServedSenderKey::wire).collect::<Vec<_>>(),
                    "ack_members": ACK_MEMBERS,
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
    /// is served now and `sealKey` is absent or valid. The write is committed
    /// before the reply names the key core will seal with.
    async fn acknowledge(
        &self,
        phone: &str,
        params: &Value,
        now: i64,
    ) -> Result<Value, PushOpError> {
        let _turn = self.ack_turn.lock().await;
        expect_fields(params, &["keyIds", "sealKey"])?;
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
        let served = self.served_or_error().await?;
        let unknown: Vec<&String> = key_ids
            .iter()
            .filter(|id| !served.iter().any(|key| &key.key.key_id == *id))
            .collect();
        if !unknown.is_empty() {
            let served_ids: Vec<&str> = served.iter().map(|key| key.key.key_id.as_str()).collect();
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
        self.store
            .replace_push_sender_key_acks(phone, &key_ids, seal_key, now)
            .map_err(|error| PushOpError::new(STORE_ERROR, error.to_string()))?;
        let seal_with = served
            .iter()
            .find(|key| key_ids.contains(&key.key.key_id))
            .map(|key| key.key.key_id.clone())
            .expect("every acknowledged id is served");
        Ok(json!({ "sealWith": seal_with }))
    }

    async fn seal_auth(
        &self,
        acknowledged: &[String],
        recipient_public_key: [u8; 32],
        plaintext: &[u8],
    ) -> SealOutcome {
        let served = match self.served_keys().await {
            Ok(served) => served,
            Err(_) => {
                eprintln!("[push] seal failed category=sender_keys_unavailable");
                return SealOutcome::Unavailable("sender_keys_unavailable".into());
            }
        };
        // Config order is preference order: the current key first, then the
        // retiring keys a phone that has not moved yet still holds.
        let Some(choice) = served
            .iter()
            .find(|key| acknowledged.contains(&key.key.key_id))
        else {
            return SealOutcome::Unavailable("no_acknowledged_sender_key".into());
        };
        let key_id = cortexkit_push_seal::sender_key_id(&choice.key.public_key);
        let log_failure = |category: &str| {
            eprintln!(
                "[push] seal failed sender_key_id={} category={category}",
                hex(&key_id)
            );
        };
        let aad = auth_aad(&key_id);
        let request = SealRequest {
            credential_id: &choice.record_id,
            recipient_public_key: &recipient_public_key,
            info: cortexkit_push_seal::AUTH_INFO,
            aad: &aad,
            plaintext,
        };
        let vault = self.vault();
        let sealed = match tokio::time::timeout(self.budget, vault.seal(request)).await {
            Ok(Ok(reply)) => reply,
            // Malformed vault data is retryable: the payload is not at fault,
            // and a later redispatch may receive a repaired vault reply.
            Ok(Err(error)) if error.class == CredentialErrorClass::InvalidResponse => {
                log_failure("vault_reply_invalid");
                return SealOutcome::Unavailable("vault_reply_invalid".into());
            }
            Ok(Err(_)) => {
                log_failure("vault_unavailable");
                return SealOutcome::Unavailable("vault_unavailable".into());
            }
            Err(_) => {
                log_failure("vault_timeout");
                return SealOutcome::Unavailable("vault_timeout".into());
            }
        };
        if sealed.key_id != choice.key.key_id {
            // The record no longer holds the key core read; forget the cached
            // key so the next attempt reads it again, and send nothing now.
            log_failure("sender_key_mismatch");
            self.cache
                .lock()
                .expect("sender key cache poisoned")
                .remove(&choice.record_id);
            return SealOutcome::Unavailable("sender_key_mismatch".into());
        }
        let envelope = auth_envelope(&key_id, &sealed.enc, &sealed.ciphertext);
        if !(SEALED_PAYLOAD_V2_MIN_BYTES..=SEALED_PAYLOAD_V2_MAX_BYTES).contains(&envelope.len()) {
            return SealOutcome::Invalid(format!(
                "v2 envelope is {} bytes, outside {SEALED_PAYLOAD_V2_MIN_BYTES}..={SEALED_PAYLOAD_V2_MAX_BYTES}",
                envelope.len()
            ));
        }
        SealOutcome::Sealed(envelope)
    }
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

fn expect_fields(params: &Value, allowed: &[&str]) -> Result<(), PushOpError> {
    match params {
        Value::Null => Ok(()),
        Value::Object(map) => match map.keys().find(|key| !allowed.contains(&key.as_str())) {
            Some(key) => Err(PushOpError::new(
                INVALID_PARAMS,
                format!("unknown field {key}"),
            )),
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
                    eprintln!("[push] acknowledgement read failed for {fingerprint}: {error}");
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
                        "[push] sender_key_unacknowledged for {fingerprint}; waiting for phone registration"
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
            let outcome = self.seal_auth(&noted.key_ids, recipient, plaintext).await;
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

    fn stamp_event(&self, record_id: &str, proposed: i64) -> Result<i64, String> {
        self.store
            .next_push_event_stamp(record_id, proposed)
            .map_err(|error| error.to_string())
    }
}
