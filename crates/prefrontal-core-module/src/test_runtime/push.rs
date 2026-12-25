//! Phones, keys and vaults for sealed push messages.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialErrorClass, CredentialGetTarget, CredentialPublicKey,
    CredentialResolverError, CredentialResolverFuture, CredentialSeal, PublicKeyAlgorithm,
    PushSenderKey, SealRequest,
};
use prefrontal_base::callosum_consumer::{
    PushDeviceReadResult, PushDeviceRoute, PushRouteEnvironment, PushTarget, PushTargetsLookup,
    PushTargetsLookupFuture,
};
use prefrontal_base::push_auth::{auth_aad, hex, PushAuth, ResolverSenderKeyVault, SenderKeyVault};
use prefrontal_base::push_sender::{PushFuture, PushSubmission, PushTransport};
use prefrontal_base::test_support::push_auth::{bytes, MAC_SENDER_PK, MAC_SENDER_SK};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use serde_json::{json, Value};

// Lab keys from the cross-language corpus (commons
// test-vectors/push-sealed-payload.json, vendored at
// test-vectors/push-auth-v1/push-sealed-payload.json). Never real keys.
pub const MAC_SENDER_KEY_ID: &str = "d19bf3f082782c87";

pub const SECOND_SENDER_SK: &str =
    "3333333333333333333333333333333333333333333333333333333333333333";

pub const SECOND_SENDER_PK: &str =
    "7b0d47d93427f8311160781c7c733fd89f88970aef490d8aa0ee19a4cb8a1b14";

pub const PHONE_SK: &str = "2222222222222222222222222222222222222222222222222222222222222222";

pub const PHONE_PK: &str = "0faa684ed28867b97f4a6a2dee5df8ce974e76b7018e3f22a1c4cf2678570f20";

pub const FIRST_KEY: &str = "kem:mac-push:1";

pub const SECOND_KEY: &str = "kem:mac-push:2";

/// A stand-in for the vault holding the lab sender keys: `kem:mac-push:1` is
/// `mac_sender`, `kem:mac-push:2` is the corpus's second key. It seals in
/// HPKE Auth mode as `credential.seal` does, and refuses a request whose info
/// or associated data is not the v2 envelope's.
pub struct LabVault {
    pub down: AtomicBool,
    pub seals: AtomicUsize,
    pub reads: AtomicUsize,
    pub public_key_algorithm: Mutex<PublicKeyAlgorithm>,
    pub seal_error: Mutex<Option<CredentialResolverError>>,
    /// The records a vault that lists its keys names, newest first.
    pub listed: Mutex<Vec<&'static str>>,
    /// Whether the list says that the newest key has a secret for each phone.
    pub newest_has_secret: AtomicBool,
    /// When set, seal replies name this key id instead of the sealing key's.
    pub reply_key_id: Mutex<Option<String>>,
}

impl LabVault {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            down: AtomicBool::new(false),
            seals: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
            public_key_algorithm: Mutex::new(PublicKeyAlgorithm::X25519),
            seal_error: Mutex::new(None),
            listed: Mutex::new(vec![SECOND_KEY, FIRST_KEY]),
            newest_has_secret: AtomicBool::new(false),
            reply_key_id: Mutex::new(None),
        })
    }

    pub fn key(record_id: &str) -> Option<(Vec<u8>, Vec<u8>)> {
        match record_id {
            FIRST_KEY => Some((bytes(MAC_SENDER_SK), bytes(MAC_SENDER_PK))),
            SECOND_KEY => Some((bytes(SECOND_SENDER_SK), bytes(SECOND_SENDER_PK))),
            _ => None,
        }
    }
}

impl SenderKeyVault for LabVault {
    fn public_key<'a>(
        &'a self,
        record_id: &'a str,
    ) -> PushFuture<'a, Result<CredentialPublicKey, String>> {
        Box::pin(async move {
            if self.down.load(Ordering::SeqCst) {
                return Err("credential_transport: vault unreachable".into());
            }
            self.reads.fetch_add(1, Ordering::SeqCst);
            let (_, public) = Self::key(record_id).ok_or("credential_permanent: not_found")?;
            Ok(CredentialPublicKey {
                algorithm: *self.public_key_algorithm.lock().unwrap(),
                key_id: hex(&cortexkit_push_seal::sender_key_id(&public)),
                public_key_hex: hex(&public),
            })
        })
    }

    fn seal<'a>(
        &'a self,
        request: SealRequest<'a>,
    ) -> PushFuture<'a, Result<CredentialSeal, CredentialResolverError>> {
        Box::pin(async move {
            let permanent =
                |message| CredentialResolverError::new(CredentialErrorClass::Permanent, message);
            if self.down.load(Ordering::SeqCst) {
                return Err(CredentialResolverError::transport("vault unreachable"));
            }
            self.seals.fetch_add(1, Ordering::SeqCst);
            if let Some(error) = self.seal_error.lock().unwrap().take() {
                return Err(error);
            }
            let (secret, public) =
                Self::key(request.credential_id).ok_or_else(|| permanent("not_found"))?;
            let key_id = cortexkit_push_seal::sender_key_id(&public);
            if request.info != cortexkit_push_seal::AUTH_INFO || request.aad != auth_aad(&key_id) {
                return Err(permanent("info or aad is not the v2 envelope's"));
            }
            let envelope = cortexkit_push_seal::seal_auth(
                &secret,
                &public,
                request.recipient_public_key,
                request.plaintext,
            )
            .map_err(|error| {
                CredentialResolverError::new(CredentialErrorClass::Permanent, format!("{error:?}"))
            })?;
            let reply_key_id = self
                .reply_key_id
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| hex(&key_id));
            Ok(CredentialSeal {
                enc: envelope[9..41].to_vec(),
                ciphertext: envelope[41..].to_vec(),
                key_id: reply_key_id,
            })
        })
    }
    fn sender_keys(&self) -> PushFuture<'_, Result<Vec<PushSenderKey>, CredentialResolverError>> {
        Box::pin(async move {
            if self.down.load(Ordering::SeqCst) {
                return Err(CredentialResolverError::transport("vault unreachable"));
            }
            self.reads.fetch_add(1, Ordering::SeqCst);
            let listed = self.listed.lock().unwrap().clone();
            Ok(listed
                .into_iter()
                .enumerate()
                .map(|(index, record)| {
                    let (_, public) = Self::key(record).unwrap();
                    PushSenderKey {
                        credential_id: record.into(),
                        key_id: hex(&cortexkit_push_seal::sender_key_id(&public)),
                        public_key_hex: hex(&public),
                        has_secret: index == 0 && self.newest_has_secret.load(Ordering::SeqCst),
                        created_at_ms: 0,
                    }
                })
                .collect())
        })
    }
}

/// Vault wire fixtures exercise `ClaustrumCredentialResolver` and its reply decoder.
pub struct ClientVaultTarget {
    pub vault: Arc<LabVault>,
    pub calls: AtomicUsize,
    pub retryable_failure: AtomicBool,
    pub seal_reply: Mutex<Option<Value>>,
    pub public_key_reply: Mutex<Option<Value>>,
}

impl ClientVaultTarget {
    pub fn new(vault: Arc<LabVault>) -> Arc<Self> {
        Arc::new(Self {
            vault,
            calls: AtomicUsize::new(0),
            retryable_failure: AtomicBool::new(false),
            seal_reply: Mutex::new(None),
            public_key_reply: Mutex::new(None),
        })
    }

    pub fn sender_vault(self: &Arc<Self>) -> Arc<ResolverSenderKeyVault> {
        Arc::new(ResolverSenderKeyVault(Arc::new(
            ClaustrumCredentialResolver::with_target(self.clone(), 2),
        )))
    }
}

impl CredentialGetTarget for ClientVaultTarget {
    fn credential_get<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async { panic!("push sender must not read secret material") })
    }

    fn credential_public_key<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            if let Some(reply) = self.public_key_reply.lock().unwrap().clone() {
                return Ok(reply);
            }
            let key = self.vault.public_key(credential_id).await.unwrap();
            Ok(json!({"result": {
                "public_key_hex": key.public_key_hex,
                "key_id": key.key_id,
                "algorithm": key.algorithm.as_str(),
            }}))
        })
    }

    fn credential_seal<'a>(
        &'a self,
        request: SealRequest<'a>,
    ) -> CredentialResolverFuture<'a, Result<Value, CredentialResolverError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.retryable_failure.load(Ordering::SeqCst) {
                return Err(CredentialResolverError::transport("vault unreachable"));
            }
            if let Some(reply) = self.seal_reply.lock().unwrap().clone() {
                return Ok(reply);
            }
            let sealed = self.vault.seal(request).await?;
            let encode = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
            Ok(json!({"result": {
                "enc_b64": encode(&sealed.enc),
                "ciphertext_b64": encode(&sealed.ciphertext),
                "key_id": sealed.key_id,
            }}))
        })
    }
}

pub fn test_store(name: &str) -> (ScratchDir, Arc<AlfonsoCoreStore>) {
    let dir = ScratchDir::new(name);
    let path = dir.join("store.sqlite");
    let store =
        Arc::new(open_migrated_for_tests(&dev_descriptor(name, path.to_string_lossy())).unwrap());
    (dir, store)
}

pub fn configure_lab_sender(auth: &PushAuth, phones: &[&str]) {
    auth.replace_vault_for_test(LabVault::new());
    for phone in phones {
        auth.store
            .replace_push_sender_key_acks(
                phone,
                &[MAC_SENDER_KEY_ID.into()],
                None,
                &Default::default(),
                1,
            )
            .unwrap();
    }
}

/// A paired phone with the lab recipient key, under `fingerprint` and `name`.
pub fn lab_phone(fingerprint: &str, name: &str, routes: usize) -> PushTarget {
    PushTarget {
        fingerprint: fingerprint.into(),
        name: name.into(),
        target_x25519_pubkey_hex: format!("{:0>64}", hex(fingerprint.as_bytes())),
        push: PushDeviceReadResult::Ready {
            push_seal_pubkey: PHONE_PK.into(),
            routes: [
                PushRouteEnvironment::Sandbox,
                PushRouteEnvironment::Production,
            ]
            .into_iter()
            .take(routes)
            .map(|environment| PushDeviceRoute {
                environment,
                platform_token: format!("{fingerprint}-token"),
            })
            .collect(),
        },
    }
}

pub struct Roster(pub Mutex<Vec<PushTarget>>);

impl PushTargetsLookup for Roster {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        let targets = self.0.lock().unwrap().clone();
        // Yield once so concurrent sends interleave the way real reads do.
        Box::pin(async move {
            tokio::task::yield_now().await;
            Ok(targets)
        })
    }
}

#[derive(Default)]
pub struct Capture(pub Mutex<Vec<PushSubmission>>);

impl PushTransport for Capture {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        self.0.lock().unwrap().push(submission);
        Box::pin(async { json!({"ok": true}) })
    }
}

pub fn open_v2(submission: &PushSubmission, sender_pk: &str) -> Value {
    let plaintext = cortexkit_push_seal::open_auth(
        &bytes(PHONE_SK),
        &bytes(sender_pk),
        &submission.sealed_payload,
    )
    .expect("the envelope opens with the phone key and the expected sender key");
    serde_json::from_slice(&plaintext).unwrap()
}
