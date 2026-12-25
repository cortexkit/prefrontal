use crate::callosum_consumer::{
    PushDeviceReadResult, PushDeviceRoute, PushRouteEnvironment, PushTarget, PushTargetsLookup,
    PushTargetsLookupFuture,
};
use crate::push_auth::announced::Announced;
use crate::push_auth::auth_aad;
use crate::push_auth::hex;
use crate::push_auth::PushAuth;
use crate::push_auth::PushOpError;
use crate::push_auth::ResolverSenderKeyVault;
use crate::push_auth::SenderKeyVault;
use crate::push_auth::CALLER_NOT_PHONE;
use crate::push_auth::INVALID_PARAMS;
use crate::push_auth::OP_SENDER_KEYS;
use crate::push_auth::OP_SENDER_KEY_ACK;
use crate::push_auth::SENDER_KEYS_UNAVAILABLE;
use crate::push_auth::UNKNOWN_SENDER_KEY;
use crate::push_sender::PushFuture;
use crate::push_sender::PushSealAuthority;
use crate::push_sender::SealOutcome;
use crate::push_sender::{PushKind, PushSender, PushSubmission, PushTransport};
use base64::Engine as _;
use cortexkit_claustrum_client::CredentialErrorClass;
use cortexkit_claustrum_client::CredentialPublicKey;
use cortexkit_claustrum_client::CredentialResolver;
use cortexkit_claustrum_client::CredentialResolverError;
use cortexkit_claustrum_client::CredentialSeal;
use cortexkit_claustrum_client::PublicKeyAlgorithm;
use cortexkit_claustrum_client::PushSenderKey;
use cortexkit_claustrum_client::SealRequest;
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialGetTarget, CredentialResolverFuture,
};
use prefrontal_core::ask::types::{
    AskAnswerKind, AskPurpose, AskRecipientKind, AskRequest, AskUrgency,
};
use prefrontal_core_store::AlfonsoCoreStore;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex;

// Lab keys from the cross-language corpus (commons
// test-vectors/push-sealed-payload.json, vendored at
// test-vectors/push-auth-v1/push-sealed-payload.json). Never real keys.
pub(crate) const MAC_SENDER_KEY_ID: &str = "d19bf3f082782c87";
pub(crate) const SECOND_SENDER_SK: &str =
    "3333333333333333333333333333333333333333333333333333333333333333";
pub(crate) const SECOND_SENDER_PK: &str =
    "7b0d47d93427f8311160781c7c733fd89f88970aef490d8aa0ee19a4cb8a1b14";
pub(crate) const SECOND_SENDER_KEY_ID: &str = "19bd195f8fa9ecb9";
pub(crate) const PHONE_SK: &str =
    "2222222222222222222222222222222222222222222222222222222222222222";
pub(crate) const PHONE_PK: &str =
    "0faa684ed28867b97f4a6a2dee5df8ce974e76b7018e3f22a1c4cf2678570f20";
pub(crate) const FIRST_KEY: &str = "kem:mac-push:1";
pub(crate) const SECOND_KEY: &str = "kem:mac-push:2";

/// A stand-in for the vault holding the lab sender keys: `kem:mac-push:1` is
/// `mac_sender`, `kem:mac-push:2` is the corpus's second key. It seals in
/// HPKE Auth mode as `credential.seal` does, and refuses a request whose info
/// or associated data is not the v2 envelope's.
pub(crate) struct LabVault {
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
    pub(crate) fn new() -> Arc<Self> {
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

    fn key(record_id: &str) -> Option<(Vec<u8>, Vec<u8>)> {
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

/// From now on the vault lists its keys, newest first. They have no secrets, so
/// every seal stays in version 2.
fn list_keys(auth: &PushAuth, vault: &LabVault, records: &[&'static str]) {
    *vault.listed.lock().unwrap() = records.to_vec();
    auth.replace_announcements_for_test(Announced {
        vault_secrets: Some(true),
        submit_v3: Some(false),
    });
}

/// Vault wire fixtures exercise `ClaustrumCredentialResolver` and its reply decoder.
pub(crate) struct ClientVaultTarget {
    pub vault: Arc<LabVault>,
    pub calls: AtomicUsize,
    pub retryable_failure: AtomicBool,
    pub seal_reply: Mutex<Option<Value>>,
    pub public_key_reply: Mutex<Option<Value>>,
}

impl ClientVaultTarget {
    pub(crate) fn new(vault: Arc<LabVault>) -> Arc<Self> {
        Arc::new(Self {
            vault,
            calls: AtomicUsize::new(0),
            retryable_failure: AtomicBool::new(false),
            seal_reply: Mutex::new(None),
            public_key_reply: Mutex::new(None),
        })
    }

    pub(crate) fn sender_vault(self: &Arc<Self>) -> Arc<ResolverSenderKeyVault> {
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

pub(crate) fn test_store(name: &str) -> (ScratchDir, Arc<AlfonsoCoreStore>) {
    let dir = ScratchDir::new(name);
    let path = dir.join("store.sqlite");
    let store =
        Arc::new(open_migrated_for_tests(&dev_descriptor(name, path.to_string_lossy())).unwrap());
    (dir, store)
}

pub(crate) fn configure_lab_sender(auth: &PushAuth, phones: &[&str]) {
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

fn auth(
    name: &str,
) -> (
    ScratchDir,
    Arc<AlfonsoCoreStore>,
    Arc<LabVault>,
    Arc<PushAuth>,
) {
    let (dir, store) = test_store(name);
    let vault = LabVault::new();
    let auth = Arc::new(PushAuth::new(Arc::clone(&store), vault.clone()));
    (dir, store, vault, auth)
}

/// A paired phone with the lab recipient key, under `fingerprint` and `name`.
pub(crate) fn lab_phone(fingerprint: &str, name: &str, routes: usize) -> PushTarget {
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

pub(crate) struct Roster(pub Mutex<Vec<PushTarget>>);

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
pub(crate) struct Capture(pub Mutex<Vec<PushSubmission>>);

impl PushTransport for Capture {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        self.0.lock().unwrap().push(submission);
        Box::pin(async { json!({"ok": true}) })
    }
}

fn sender(
    auth: &Arc<PushAuth>,
    phones: Vec<PushTarget>,
) -> (
    PushSender<crate::push_sender::SharedPushTransport>,
    Arc<Capture>,
) {
    let capture = Arc::new(Capture::default());
    (
        PushSender::with_authority(
            crate::push_sender::SharedPushTransport::new(capture.clone()),
            Arc::new(Roster(Mutex::new(phones))),
            auth.clone(),
        ),
        capture,
    )
}

fn ask(id: &str) -> AskRequest {
    AskRequest {
        request_id: id.into(),
        purpose: AskPurpose::General,
        recipient_kind: AskRecipientKind::User,
        asker_session_id: "ses_head".into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: "private question".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: AskAnswerKind::Confirm,
        urgency: AskUrgency::High,
        blocking: false,
        asked_at: 1000,
        answered_at: None,
        consumed_at: None,
        canceled_at: None,
        auto_proceeded_at: None,
        answer: None,
        answered_by: None,
        renudge_attempts: None,
        last_renudged_at: None,
    }
}

fn ack_ids(ids: &[&str]) -> Value {
    json!({ "keyIds": ids })
}

async fn acknowledge(auth: &PushAuth, phone: &str, ids: &[&str]) -> Result<Value, PushOpError> {
    auth.serve_phone_op(OP_SENDER_KEY_ACK, &ack_ids(ids), Some(phone), 10)
        .await
}

pub(crate) fn open_v2(submission: &PushSubmission, sender_pk: &str) -> Value {
    let plaintext = cortexkit_push_seal::open_auth(
        &bytes(PHONE_SK),
        &bytes(sender_pk),
        &submission.sealed_payload,
    )
    .expect("the envelope opens with the phone key and the expected sender key");
    serde_json::from_slice(&plaintext).unwrap()
}

#[tokio::test]
async fn sender_keys_refuse_non_x25519_vault_public_keys() {
    let (_dir, _store, vault, auth) = auth("push-auth-wrong-public-key-algorithm");
    *vault.public_key_algorithm.lock().unwrap() = PublicKeyAlgorithm::Ed25519;

    let error = auth.served_keys().await.unwrap_err();
    assert!(error.contains("not an x25519 key"), "{error}");
    assert_eq!(vault.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn published_client_refuses_public_key_with_mismatched_key_id() {
    let target = ClientVaultTarget::new(LabVault::new());
    let resolver = ClaustrumCredentialResolver::with_target(target.clone(), 2);
    for (algorithm, expected) in [
        ("ed25519", PublicKeyAlgorithm::Ed25519),
        ("x25519", PublicKeyAlgorithm::X25519),
    ] {
        *target.public_key_reply.lock().unwrap() = Some(json!({
            "public_key_hex": MAC_SENDER_PK, "key_id": MAC_SENDER_KEY_ID, "algorithm": algorithm,
        }));
        assert_eq!(
            resolver.public_key(FIRST_KEY).await.unwrap().algorithm,
            expected
        );
        *target.public_key_reply.lock().unwrap() = Some(json!({
            "public_key_hex": MAC_SENDER_PK, "key_id": SECOND_SENDER_KEY_ID, "algorithm": algorithm,
        }));
        let error = resolver.public_key(FIRST_KEY).await.unwrap_err();
        assert_eq!(error.class, CredentialErrorClass::InvalidResponse);
        assert!(error
            .to_string()
            .contains("key_id does not identify public_key_hex"));
    }
}

#[test]
fn published_client_preserves_relay_error_classification() {
    // A route.open Error has a top-level code. The daemon uses unknown_module for an
    // unregistered target and expected_back=false when waiting cannot help.
    for (code, expected_back, expected) in [
        ("unknown_module", None, CredentialErrorClass::Unclassified),
        ("unknown_channel", None, CredentialErrorClass::Unclassified),
        (
            "stale_route_epoch",
            None,
            CredentialErrorClass::Unclassified,
        ),
        ("module_reloading", None, CredentialErrorClass::Transport),
        ("module_warming", None, CredentialErrorClass::Transport),
        ("target_unavailable", None, CredentialErrorClass::Transport),
        (
            "target_unavailable",
            Some(true),
            CredentialErrorClass::Transport,
        ),
        (
            "target_unavailable",
            Some(false),
            CredentialErrorClass::Unclassified,
        ),
        ("module_timeout", None, CredentialErrorClass::Transport),
    ] {
        let mut body = json!({"code": code});
        if let Some(expected_back) = expected_back {
            body["detail"] = json!({"expected_back": expected_back});
        }
        let error =
            cortexkit_claustrum_client::decode_wire_error(&serde_json::to_vec(&body).unwrap());
        assert_eq!(error.class, expected, "{body}");
        assert_eq!(error.code(), code);
        assert_eq!(
            error.retryable(),
            expected == CredentialErrorClass::Transport,
            "{body}"
        );
    }
    // A credential refusal only gets its credential class from Response result.error.
    for (class, expected) in [
        ("auth_required", CredentialErrorClass::AuthRequired),
        ("permanent", CredentialErrorClass::Permanent),
    ] {
        let reply = json!({"result":{"error":{"class":class,"code":"unknown_module"}}});
        for error in [
            cortexkit_claustrum_client::decode_public_key_reply(reply.clone()).unwrap_err(),
            cortexkit_claustrum_client::decode_seal_reply(reply).unwrap_err(),
        ] {
            assert_eq!(error.class, expected);
            assert!(!error.retryable());
        }
    }
}

#[path = "push_auth/route_retry_tests.rs"]
mod route_retry_tests;
#[path = "push_auth/seal_key_tests.rs"]
mod seal_key_tests;
#[path = "push_auth/secret_id_tests.rs"]
mod secret_id_tests;

#[test]
fn published_client_retries_unknown_channel_on_an_established_route() {
    route_retry_tests::assert_established_route_retry(
        "unknown_channel",
        "published_client_retries_unknown_channel_on_an_established_route",
    );
}

#[test]
fn published_client_retries_stale_route_epoch_on_an_established_route() {
    route_retry_tests::assert_established_route_retry(
        "stale_route_epoch",
        "published_client_retries_stale_route_epoch_on_an_established_route",
    );
}

#[tokio::test]
async fn sender_keys_lists_current_then_retiring_newest_first() {
    let (_dir, _store, vault, auth) = auth("push-auth-keys");
    list_keys(&auth, &vault, &[SECOND_KEY, FIRST_KEY]);
    let reply = auth
        .serve_phone_op(OP_SENDER_KEYS, &json!({}), Some("fp-a"), 10)
        .await
        .unwrap();
    assert_eq!(
        reply,
        json!({"keys": [
            {"keyId": SECOND_SENDER_KEY_ID, "publicKey": SECOND_SENDER_PK, "state": "current"},
            {"keyId": MAC_SENDER_KEY_ID, "publicKey": MAC_SENDER_PK, "state": "retiring"},
        ], "ack_members": ["sealKey", "secretIds"]})
    );
    // The list is never kept: a second read asks the vault again.
    auth.serve_phone_op(OP_SENDER_KEYS, &Value::Null, Some("fp-a"), 10)
        .await
        .unwrap();
    assert_eq!(vault.reads.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn sender_keys_refuses_by_name_during_a_vault_outage_never_an_empty_list() {
    let (_dir, _store, vault, auth) = auth("push-auth-outage");
    vault.down.store(true, Ordering::SeqCst);
    let error = auth
        .serve_phone_op(OP_SENDER_KEYS, &json!({}), Some("fp-a"), 10)
        .await
        .unwrap_err();
    assert_eq!(error.code, SENDER_KEYS_UNAVAILABLE);
    // An older vault's one key is kept and serves during an outage. A list is
    // never kept, so the vault has to answer.
    vault.down.store(false, Ordering::SeqCst);
    auth.serve_phone_op(OP_SENDER_KEYS, &json!({}), Some("fp-a"), 10)
        .await
        .unwrap();
    vault.down.store(true, Ordering::SeqCst);
    assert!(auth
        .serve_phone_op(OP_SENDER_KEYS, &json!({}), Some("fp-a"), 10)
        .await
        .is_ok());
    list_keys(&auth, &vault, &[SECOND_KEY, FIRST_KEY]);
    assert_eq!(
        auth.serve_phone_op(OP_SENDER_KEYS, &json!({}), Some("fp-a"), 10)
            .await
            .unwrap_err()
            .code,
        SENDER_KEYS_UNAVAILABLE
    );
}

#[tokio::test]
async fn only_an_attested_phone_may_call_and_identity_is_never_a_request_field() {
    let (_dir, store, _vault, auth) = auth("push-auth-caller");
    for method in [OP_SENDER_KEYS, OP_SENDER_KEY_ACK] {
        let error = auth
            .serve_phone_op(method, &ack_ids(&[MAC_SENDER_KEY_ID]), None, 10)
            .await
            .unwrap_err();
        assert_eq!(error.code, CALLER_NOT_PHONE);
    }
    let forged = json!({"keyIds":[MAC_SENDER_KEY_ID], "fingerprint":"fp-b"});
    let error = auth
        .serve_phone_op(OP_SENDER_KEY_ACK, &forged, Some("fp-a"), 10)
        .await
        .unwrap_err();
    assert_eq!(error.code, INVALID_PARAMS);
    assert!(store.push_phone_ack("fp-a").unwrap().key_ids.is_empty());
    assert!(store.push_phone_ack("fp-b").unwrap().key_ids.is_empty());
}

#[tokio::test]
async fn ack_replaces_the_phone_set_and_names_the_key_it_seals_with() {
    let (_dir, store, vault, auth) = auth("push-auth-ack");
    list_keys(&auth, &vault, &[SECOND_KEY, FIRST_KEY]);
    assert_eq!(
        acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
            .await
            .unwrap(),
        json!({"sealWith": MAC_SENDER_KEY_ID})
    );
    assert_eq!(
        acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID, SECOND_SENDER_KEY_ID])
            .await
            .unwrap(),
        json!({"sealWith": SECOND_SENDER_KEY_ID}),
        "the current key wins once the phone holds it"
    );
    assert_eq!(
        store.push_phone_ack("fp-a").unwrap().key_ids,
        vec![
            SECOND_SENDER_KEY_ID.to_string(),
            MAC_SENDER_KEY_ID.to_string()
        ]
    );
    acknowledge(&auth, "fp-a", &[SECOND_SENDER_KEY_ID])
        .await
        .unwrap();
    assert_eq!(
        store.push_phone_ack("fp-a").unwrap().key_ids,
        vec![SECOND_SENDER_KEY_ID.to_string()],
        "an acknowledgement replaces the set"
    );
}

#[tokio::test]
async fn ack_naming_an_unserved_key_changes_nothing() {
    let (_dir, store, _vault, auth) = auth("push-auth-unknown");
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    let error = acknowledge(&auth, "fp-a", &[SECOND_SENDER_KEY_ID, MAC_SENDER_KEY_ID])
        .await
        .unwrap_err();
    assert_eq!(error.code, UNKNOWN_SENDER_KEY);
    assert_eq!(
        error.detail,
        Some(json!({"unknownKeyIds":[SECOND_SENDER_KEY_ID], "servedKeyIds":[MAC_SENDER_KEY_ID]}))
    );
    assert!(error.message.contains(SECOND_SENDER_KEY_ID));
    assert_eq!(
        store.push_phone_ack("fp-a").unwrap().key_ids,
        vec![MAC_SENDER_KEY_ID.to_string()]
    );
}

#[tokio::test]
async fn ack_from_one_phone_never_changes_another() {
    let (_dir, store, vault, auth) = auth("push-auth-isolation");
    list_keys(&auth, &vault, &[SECOND_KEY, FIRST_KEY]);
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    acknowledge(&auth, "fp-b", &[SECOND_SENDER_KEY_ID])
        .await
        .unwrap();
    acknowledge(&auth, "fp-a", &[SECOND_SENDER_KEY_ID, MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    assert_eq!(
        store.push_phone_ack("fp-b").unwrap().key_ids,
        vec![SECOND_SENDER_KEY_ID.to_string()]
    );
}

#[tokio::test]
async fn acknowledged_phone_is_sealed_v2_through_the_vault_once_per_phone() {
    let (_dir, _store, vault, auth) = auth("push-auth-v2");
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    // Two routes reach one phone key: one vault seal serves both.
    let (sender, capture) = sender(&auth, vec![lab_phone("fp-a", "iPhone", 2)]);
    let results = sender
        .send_ask(&ask("ask_v2"), PushKind::Delivery, 1000, 1000)
        .await;
    assert!(
        results.iter().all(|result| result.apns_status == "200"),
        "{results:?}"
    );
    assert_eq!(vault.seals.load(Ordering::SeqCst), 1);
    let submissions = capture.0.lock().unwrap();
    assert_eq!(submissions.len(), 2);
    for submission in submissions.iter() {
        let envelope = &submission.sealed_payload;
        assert_eq!(envelope[0], 2);
        assert_eq!(hex(&envelope[1..9]), MAC_SENDER_KEY_ID);
        assert_eq!(
            open_v2(submission, MAC_SENDER_PK),
            json!({"askId":"ask_v2","kind":"delivery","eventAtMs":1000,"question":"private question"})
        );
        assert!(submission.request().is_ok());
    }
}

#[test]
fn unacknowledged_phone_gets_no_push_and_logs_once_per_fingerprint_per_process() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "runtime_tests::others::push_auth::unacknowledged_phone_logging_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    let lines: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains("sender_key_unacknowledged"))
        .collect();
    assert_eq!(
        lines,
        vec![
            "[push] sender_key_unacknowledged for fp-a; waiting for phone registration",
            "[push] sender_key_unacknowledged for fp-b; waiting for phone registration",
        ]
    );
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn unacknowledged_phone_logging_fixture() {
    let (_dir, store, vault, auth) = auth("push-auth-unacknowledged");
    vault.down.store(true, Ordering::SeqCst);
    for _ in 0..3 {
        // Recreating the authority must not repeat the sender_key_unacknowledged warning.
        let auth = Arc::new(PushAuth::new(store.clone(), vault.clone()));
        let (sender, capture) = sender(
            &auth,
            vec![lab_phone("fp-a", "iPhone", 2), lab_phone("fp-b", "iPad", 1)],
        );
        let results = sender
            .send_ask(&ask("ask_unacknowledged"), PushKind::Delivery, 1000, 1000)
            .await;
        assert_eq!(results.len(), 3);
        assert!(
            results
                .iter()
                .all(|result| result.apns_status == "seal_unavailable:sender_key_unacknowledged"),
            "{results:?}"
        );
        assert!(capture.0.lock().unwrap().is_empty());
    }
    assert_eq!(vault.reads.load(Ordering::SeqCst), 0);
    assert_eq!(vault.seals.load(Ordering::SeqCst), 0);

    // Registration can acknowledge the key; the next push then uses Auth.
    vault.down.store(false, Ordering::SeqCst);
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    let (sender, capture) = sender(&auth, vec![lab_phone("fp-a", "iPhone", 1)]);
    let results = sender
        .send_ask(&ask("ask_acknowledged"), PushKind::Delivery, 1001, 1001)
        .await;
    assert_eq!(results[0].apns_status, "200");
    let submissions = capture.0.lock().unwrap();
    assert_eq!(submissions.len(), 1);
    assert_eq!(submissions[0].sealed_payload[0], 2);
    assert_eq!(
        open_v2(&submissions[0], MAC_SENDER_PK)["askId"],
        "ask_acknowledged"
    );
}

#[tokio::test]
async fn vault_outage_records_seal_unavailable_and_sends_nothing_in_base() {
    let (_dir, _store, vault, auth) = auth("push-auth-unavailable");
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    vault.down.store(true, Ordering::SeqCst);
    let (sender, capture) = sender(
        &auth,
        vec![lab_phone("fp-a", "iPhone", 1), lab_phone("fp-b", "iPad", 1)],
    );
    let results = sender
        .send_ask(&ask("ask_outage"), PushKind::Delivery, 1000, 1000)
        .await;
    let status = |device: &str| {
        results
            .iter()
            .find(|result| result.device == device)
            .unwrap()
            .apns_status
            .clone()
    };
    assert_eq!(status("fp-a"), "seal_unavailable:vault_unavailable");
    assert!(prefrontal_core_store::is_retryable_push_status(&status(
        "fp-a"
    )));
    assert_eq!(status("fp-b"), "seal_unavailable:sender_key_unacknowledged");
    assert!(capture.0.lock().unwrap().is_empty());
}

#[test]
fn push_seal_failure_logs_only_the_public_key_and_category() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "runtime_tests::others::push_auth::push_seal_failure_logging_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stderr}");
    assert!(stderr.contains(&format!(
        "sender_key_id={MAC_SENDER_KEY_ID} category=vault_reply_invalid"
    )));
    assert!(!stderr.contains(FIRST_KEY), "{stderr}");
    assert!(
        !stderr.contains("fixture-probe-vault-seal-7s5Yb"),
        "{stderr}"
    );
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn push_seal_failure_logging_fixture() {
    let (_dir, _store, vault, auth) = auth("push-auth-vault-log");
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    *vault.seal_error.lock().unwrap() = Some(CredentialResolverError::new(
        CredentialErrorClass::InvalidResponse,
        "fixture-probe-vault-seal-7s5Yb",
    ));
    let (sender, capture) = sender(&auth, vec![lab_phone("fp-a", "iPhone", 1)]);
    let results = sender
        .send_ask(&ask("ask_vault_log"), PushKind::Delivery, 1000, 1000)
        .await;
    assert_eq!(
        results[0].apns_status,
        "seal_unavailable:vault_reply_invalid"
    );
    assert!(capture.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_retired_key_never_turns_an_acknowledged_phone_back_to_base() {
    let (_dir, _store, vault, auth) = auth("push-auth-config");
    list_keys(&auth, &vault, &[SECOND_KEY, FIRST_KEY]);
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID, SECOND_SENDER_KEY_ID])
        .await
        .unwrap();
    acknowledge(&auth, "fp-b", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    let send = |auth: &Arc<PushAuth>| {
        let auth = auth.clone();
        async move {
            let (sender, capture) = sender(
                &auth,
                vec![lab_phone("fp-a", "iPhone", 1), lab_phone("fp-b", "iPad", 1)],
            );
            let results = sender
                .send_ask(&ask("ask_config"), PushKind::Delivery, 1000, 1000)
                .await;
            let submissions = capture.0.lock().unwrap().clone();
            (results, submissions)
        }
    };
    // Both keys served: each phone gets the best key it holds.
    let (_, submissions) = send(&auth).await;
    assert_eq!(
        hex(&submissions[0].sealed_payload[1..9]),
        SECOND_SENDER_KEY_ID
    );
    assert_eq!(hex(&submissions[1].sealed_payload[1..9]), MAC_SENDER_KEY_ID);
    // The first key is retired: phone A moves to the key it still holds, and
    // phone B, which holds no served key, gets nothing rather than Base.
    list_keys(&auth, &vault, &[SECOND_KEY]);
    let (results, submissions) = send(&auth).await;
    assert_eq!(submissions.len(), 1);
    assert_eq!(submissions[0].sealed_payload[0], 2);
    open_v2(&submissions[0], SECOND_SENDER_PK);
    let phone_b = results
        .iter()
        .find(|result| result.device == "fp-b")
        .unwrap();
    assert_eq!(
        phone_b.apns_status,
        "seal_unavailable:no_acknowledged_sender_key"
    );
}

#[tokio::test]
async fn a_seal_under_another_key_id_is_refused() {
    let (_dir, _store, vault, auth) = auth("push-auth-key-id");
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    *vault.reply_key_id.lock().unwrap() = Some(SECOND_SENDER_KEY_ID.into());
    let (sender, capture) = sender(&auth, vec![lab_phone("fp-a", "iPhone", 1)]);
    let results = sender
        .send_ask(&ask("ask_key_id"), PushKind::Delivery, 1000, 1000)
        .await;
    assert_eq!(
        results[0].apns_status,
        "seal_unavailable:sender_key_mismatch"
    );
    assert!(capture.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn event_stamps_strictly_increase_through_a_same_millisecond_burst() {
    let (_dir, _store, _vault, auth) = auth("push-auth-burst");
    acknowledge(&auth, "fp-a", &[MAC_SENDER_KEY_ID])
        .await
        .unwrap();
    let (sender, capture) = sender(&auth, vec![lab_phone("fp-a", "iPhone", 1)]);
    let ask = ask("ask_burst");
    for kind in [
        PushKind::Delivery,
        PushKind::ThreadUpdate,
        PushKind::ThreadUpdate,
        PushKind::Retraction,
        PushKind::AskResolved,
    ] {
        sender.send_ask(&ask, kind, 5000, 5000).await;
    }
    // A different record keeps its own sequence.
    sender
        .send_ask(&self::ask("ask_other"), PushKind::Delivery, 5000, 5000)
        .await;
    let stamps: Vec<i64> = capture
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|submission| {
            open_v2(submission, MAC_SENDER_PK)["eventAtMs"]
                .as_i64()
                .unwrap()
        })
        .collect();
    assert_eq!(stamps, vec![5000, 5001, 5002, 5003, 5004, 5000]);
}

// --- Phone app samples --------------------------------------------------------

const VECTOR_DIR: &str = "../../test-vectors/push-auth-v1";
/// SHA-256 of the vendored corpus, commons test-vectors/push-sealed-payload.json
/// at 9dc12b2b.
const CORPUS_SHA256: &str = "b05e1b6018ad87a9e79650ecb048b773a9405659810a3dab1a52ac2ace548f9f";

fn vector_path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(VECTOR_DIR)
        .join(name)
}

fn regenerating() -> bool {
    std::env::var_os("UPDATE_PUSH_AUTH_VECTORS").is_some()
}

fn sha256_manifest() -> String {
    use sha2::{Digest, Sha256};

    let mut files = std::fs::read_dir(vector_path(""))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| matches!(extension, "json" | "jcs" | "sha256"))
        })
        .collect::<Vec<_>>();
    files.sort();
    files
        .into_iter()
        .map(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            let digest = Sha256::digest(std::fs::read(&path).unwrap());
            format!("{digest:x}  {name}\n")
        })
        .collect()
}

fn update_sha256_manifest() {
    std::fs::write(vector_path("SHA256SUMS"), sha256_manifest()).unwrap();
}

/// Write or compare one sample as the plaintext samples are kept: readable
/// `.json`, canonical `.jcs` bytes, and the SHA-256 of those bytes.
fn sample(name: &str, value: &Value) {
    use sha2::{Digest, Sha256};
    let canonical = value.to_string();
    let digest = format!("{:x}", Sha256::digest(canonical.as_bytes()));
    if regenerating() {
        std::fs::write(
            vector_path(&format!("{name}.json")),
            serde_json::to_string_pretty(value).unwrap() + "\n",
        )
        .unwrap();
        std::fs::write(vector_path(&format!("{name}.jcs")), &canonical).unwrap();
        std::fs::write(vector_path(&format!("{name}.sha256")), &digest).unwrap();
        update_sha256_manifest();
        return;
    }
    let read = |suffix: &str| std::fs::read(vector_path(&format!("{name}{suffix}"))).unwrap();
    assert_eq!(
        read(".jcs"),
        canonical.as_bytes(),
        "push-auth-v1/{name} changed"
    );
    assert_eq!(
        read(".sha256"),
        digest.as_bytes(),
        "push-auth-v1/{name} digest"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&read(".json")).unwrap(),
        *value
    );
}

fn error_wire(error: PushOpError) -> Value {
    let mut wire = json!({"code": error.code, "message": error.message});
    if let Some(detail) = error.detail {
        wire["detail"] = detail;
    }
    wire
}

/// The op replies of push-auth-v1, produced by the real ops. That set was
/// published before `ack_members` existed and stays as it is, so the newer
/// member is taken out here; push-sender-keys-v2 has the whole reply.
#[tokio::test]
async fn sender_key_op_samples_are_the_ops_output() {
    let (_dir, _store, vault, auth) = auth("push-auth-samples");
    let call = |method: &'static str, params: Value| {
        let auth = auth.clone();
        async move {
            let reply = auth
                .serve_phone_op(method, &params, Some("fp-phone"), 10)
                .await;
            let mut sample = json!({"method": method, "params": params});
            match reply {
                Ok(mut result) => {
                    if method == OP_SENDER_KEYS {
                        assert!(result
                            .as_object_mut()
                            .unwrap()
                            .remove("ack_members")
                            .is_some());
                    }
                    sample["result"] = result;
                }
                Err(error) => sample["error"] = error_wire(error),
            }
            sample
        }
    };
    sample(
        "sender-keys-current",
        &call(OP_SENDER_KEYS, json!({})).await,
    );
    list_keys(&auth, &vault, &[SECOND_KEY, FIRST_KEY]);
    sample(
        "sender-keys-retiring",
        &call(OP_SENDER_KEYS, json!({})).await,
    );
    sample(
        "sender-key-ack",
        &call(
            OP_SENDER_KEY_ACK,
            ack_ids(&[MAC_SENDER_KEY_ID, SECOND_SENDER_KEY_ID]),
        )
        .await,
    );
    list_keys(&auth, &vault, &[FIRST_KEY]);
    sample(
        "sender-key-ack-unknown",
        &call(OP_SENDER_KEY_ACK, ack_ids(&[SECOND_SENDER_KEY_ID])).await,
    );
    vault.down.store(true, Ordering::SeqCst);
    sample(
        "sender-keys-vault-outage",
        &call(OP_SENDER_KEYS, json!({})).await,
    );
}

/// v2 envelopes sealing the real plaintext samples from `mac_sender` to
/// `phone_recipient` through core's Auth sealing path. HPKE seals with a fresh
/// ephemeral key, so regeneration changes the bytes; every envelope must open
/// with `open_auth` to the sample's exact canonical bytes.
#[tokio::test]
async fn v2_envelope_samples_open_to_the_plaintext_samples() {
    use sha2::{Digest, Sha256};
    let corpus = std::fs::read(vector_path("push-sealed-payload.json")).unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&corpus)), CORPUS_SHA256);
    let corpus: Value = serde_json::from_slice(&corpus).unwrap();
    assert_eq!(corpus["keys"]["mac_sender"]["pk_hex"], MAC_SENDER_PK);
    assert_eq!(corpus["keys"]["mac_sender"]["sk_hex"], MAC_SENDER_SK);
    assert_eq!(
        corpus["keys"]["mac_sender"]["key_id_hex"],
        MAC_SENDER_KEY_ID
    );
    assert_eq!(corpus["keys"]["phone_recipient"]["pk_hex"], PHONE_PK);
    assert_eq!(corpus["keys"]["phone_recipient"]["sk_hex"], PHONE_SK);

    let plaintext_sample = |name: &str| {
        std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/push-plaintext-v1")
                .join(format!("{name}.jcs")),
        )
        .unwrap()
    };
    let names = [
        "ask-delivery",
        "ask-delivery-question",
        "ask-delivery-question-cut",
        "ask-thread-update",
        "elicitation-delivery",
        "ask-retraction",
        "card-sandbox-escape-worker-delivery",
        "card-sandbox-escape-head-delivery",
    ];
    let path = vector_path("sealed-envelopes.json");
    if regenerating() {
        let (_dir, _store, _vault, auth) = auth("push-auth-envelopes");
        acknowledge(&auth, "fp-phone", &[MAC_SENDER_KEY_ID])
            .await
            .unwrap();
        let mut cases = Vec::new();
        for name in names {
            let plaintext = plaintext_sample(name);
            let SealOutcome::Sealed(envelope) =
                auth.seal_for("fp-phone", PHONE_PK, &plaintext).await
            else {
                panic!("{name} did not seal");
            };
            cases.push(json!({
                "name": format!("v2-{name}"),
                "plaintext_sample": format!("push-plaintext-v1/{name}.jcs"),
                "plaintext_sha256": format!("{:x}", Sha256::digest(&plaintext)),
                "sender": "mac_sender",
                "recipient": "phone_recipient",
                "envelope_hex": hex(&envelope),
                "expect": "opens",
            }));
        }
        let file = json!({
            "keys": {
                "mac_sender": corpus["keys"]["mac_sender"],
                "phone_recipient": corpus["keys"]["phone_recipient"],
            },
            "envelope": "0x02 || key_id(8) || enc(32) || ciphertext",
            "auth_info_utf8": "cortexkit-push-seal/v2/auth",
            "aad": "0x02 || key_id",
            "cases": cases,
        });
        std::fs::write(&path, serde_json::to_string_pretty(&file).unwrap() + "\n").unwrap();
        update_sha256_manifest();
    }
    let file: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let cases = file["cases"].as_array().unwrap();
    assert_eq!(cases.len(), names.len());
    assert_eq!(
        std::fs::read_to_string(vector_path("SHA256SUMS")).unwrap(),
        sha256_manifest()
    );
    for (case, name) in cases.iter().zip(names) {
        let plaintext = plaintext_sample(name);
        assert_eq!(
            case["plaintext_sha256"],
            format!("{:x}", Sha256::digest(&plaintext))
        );
        let envelope = bytes(case["envelope_hex"].as_str().unwrap());
        assert_eq!(envelope[0], 2, "{name}");
        assert_eq!(hex(&envelope[1..9]), MAC_SENDER_KEY_ID, "{name}");
        assert!(envelope.len() <= crate::push_sender::SEALED_PAYLOAD_V2_MAX_BYTES);
        assert_eq!(
            cortexkit_push_seal::open_auth(&bytes(PHONE_SK), &bytes(MAC_SENDER_PK), &envelope)
                .unwrap(),
            plaintext,
            "{name}"
        );
        // A different pinned sender key must not open it.
        assert!(cortexkit_push_seal::open_auth(
            &bytes(PHONE_SK),
            &bytes(SECOND_SENDER_PK),
            &envelope
        )
        .is_err());
    }
}

#[tokio::test]
async fn room_mention_intents_survive_roster_outage_and_push_refusal() {
    use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity, RoomKind, RoomPostInput};

    #[derive(Default)]
    struct FlakyRoster(AtomicUsize);
    impl PushTargetsLookup for FlakyRoster {
        fn read(&self) -> PushTargetsLookupFuture<'_> {
            let first = self.0.fetch_add(1, Ordering::SeqCst) == 0;
            Box::pin(async move {
                if first {
                    Err("temporary roster failure".into())
                } else {
                    Ok(vec![lab_phone("lab-phone", "Lab iPhone", 1)])
                }
            })
        }
    }

    #[derive(Default)]
    struct FlakyTransport(Mutex<Vec<String>>);
    impl PushTransport for FlakyTransport {
        fn submit<'a>(&'a self, push: PushSubmission) -> PushFuture<'a, Value> {
            let mut ids = self.0.lock().unwrap();
            ids.push(
                push.request().unwrap()["params"]["collapse_id"]
                    .as_str()
                    .unwrap()
                    .into(),
            );
            let first = ids.len() == 1;
            Box::pin(async move {
                if first {
                    json!({"ok": false, "error": "upstream_unavailable", "retryable": true})
                } else {
                    json!({"ok": true})
                }
            })
        }
    }

    let dir = ScratchDir::new("room-mention-retry");
    let path = dir.join("store.sqlite");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "room-mention-retry",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let mut manager = crate::manager_runtime::ManagerRuntime::new_for_tests(
        store.clone(),
        dir.join("subc.json"),
        path,
        dir.join("project"),
    );
    let roster = Arc::new(FlakyRoster::default());
    let transport = Arc::new(FlakyTransport::default());
    manager.configure_push_sender_transport_for_test(roster.clone(), transport.clone());
    configure_lab_sender(manager.push_auth(), &["lab-phone"]);
    let now = 1_800_000_000_000;
    let clock = prefrontal_core_store::InjectedClock::set(now);
    let room = "rm_mention_retry";
    let author = RoomIdentity::new("opencode", "mention-author");
    let input = CreateRoomInput {
        room_id: Some(room.into()),
        mode: RoomKind::Channel,
        ..CreateRoomInput::meeting(room, vec![])
    };
    store.create_room_with_events(&author, &input).unwrap();
    let post = |text: &str, at| {
        clock.set_now(at);
        store
            .admit_room_post(
                room,
                &author,
                &RoomPostInput {
                    text: text.into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: None,
                    now: Some(at),
                },
                false,
                None,
                &[],
            )
            .unwrap()
    };
    post("@operator first mention", now - 3_000);
    post("@operator second mention", now);
    let queue = || store.hub_room_push_intents(32).unwrap();
    let queued = queue();
    assert_eq!(queued.len(), 2);
    let (a, b) = (queued[0].1, queued[1].1);
    let dispatch = |at| crate::bus::dispatch_hub_pushes(&store, &manager, at);

    assert!(dispatch(now).await.unwrap());
    assert_eq!(*transport.0.lock().unwrap(), [format!("{room}:{b}")]);
    assert_eq!(
        queue().len(),
        2,
        "outage and refusal must both leave intents queued"
    );
    assert!(
        !dispatch(now + 1).await.unwrap(),
        "early pass must respect backoff"
    );
    assert_eq!(roster.0.load(Ordering::SeqCst), 2);
    assert!(dispatch(now + 61_000).await.unwrap());
    assert_eq!(
        *transport.0.lock().unwrap(),
        [
            format!("{room}:{b}"),
            format!("{room}:{a}"),
            format!("{room}:{b}")
        ]
    );
    for seq in [a, b] {
        let key = format!("room_mention:{room}:{seq}");
        assert!(store
            .ask_accepted_push_devices_for_key(&key, &key)
            .unwrap()
            .contains("lab-phone"));
    }
    assert!(queue().is_empty());

    let stale_at = now + 64_000;
    post("@operator this mention will age out", stale_at);
    assert_eq!(queue().len(), 1);
    dispatch(stale_at + 3_600_000).await.unwrap();
    assert!(queue().is_empty());
    assert_eq!(
        transport.0.lock().unwrap().len(),
        3,
        "expired intent must not push"
    );
}

/// A room post that names the person is pushed once per phone, sealed with the
/// v2 Auth envelope, and carries its own collapse id so one mention's banner
/// never replaces another's.
///
/// The same post is pushed again, the way a restart's recovery would: the
/// receipt already names this post, so no second push leaves the machine.
#[tokio::test(flavor = "multi_thread")]
async fn a_room_mention_pushes_once_and_keeps_its_own_collapse_id() {
    let dir = ScratchDir::new("room-mention-push");
    let path = dir.join("store.sqlite");
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor("room-mention-push", path.to_string_lossy()))
            .unwrap(),
    );
    let mut manager = crate::manager_runtime::ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        dir.join("subc.json"),
        path.clone(),
        dir.join("project"),
    );
    let capture = Arc::new(Capture::default());
    manager.configure_push_sender_transport_for_test(
        Arc::new(Roster(Mutex::new(vec![lab_phone(
            "lab-phone",
            "Lab iPhone",
            1,
        )]))),
        capture.clone(),
    );
    configure_lab_sender(manager.push_auth(), &["lab-phone"]);
    let mention = crate::push_sender::PlannedRoomMentionPush {
        room_id: "rm_mention_push".into(),
        room_title: "Release planning".into(),
        post_seq: 4,
        post_text: "Deploy window moved @operator, please confirm".into(),
        author_agent_id: Some("agent_host".into()),
        author_name: "Host".into(),
        event_at_ms: 1_800_000_000_200,
        reason: None,
    };
    manager.push_room_mention(&mention, 1_800_000_000_300).await;
    {
        let pushed = capture.0.lock().unwrap();
        assert_eq!(pushed.len(), 1, "one push per named post");
        assert_eq!(pushed[0].kind, PushKind::RoomMention);
        assert_eq!(pushed[0].collapse_id, "rm_mention_push:4");
        assert_eq!(pushed[0].sealed_payload[0], 2);
        assert!(pushed[0].request().is_ok());
        let plaintext = open_v2(&pushed[0], MAC_SENDER_PK);
        assert_eq!(plaintext["kind"], "room_mention");
        assert_eq!(plaintext["roomId"], "rm_mention_push");
        assert_eq!(plaintext["postSeq"], 4);
        assert_eq!(plaintext["roomTitle"], "Release planning");
        assert_eq!(plaintext["agentName"], "Host");
        assert_eq!(plaintext["agentId"], "agent_host");
        assert!(plaintext["excerpt"].as_str().unwrap().contains("@operator"));
    }
    manager.push_room_mention(&mention, 1_800_000_000_400).await;
    assert_eq!(capture.0.lock().unwrap().len(), 1);
    let floor = crate::push_sender::PlannedRoomMentionPush {
        post_seq: 5,
        post_text: "You have the floor".into(),
        reason: Some("floor"),
        ..mention.clone()
    };
    manager.push_room_mention(&floor, 1_800_000_000_400).await;
    {
        let pushed = capture.0.lock().unwrap();
        assert_eq!(pushed.len(), 2);
        assert_eq!(pushed[1].sealed_payload[0], 2);
        assert!(pushed[1].request().is_ok());
        let plaintext = open_v2(&pushed[1], MAC_SENDER_PK);
        assert_eq!(plaintext["reason"], "floor");
        assert_eq!(plaintext["excerpt"], "You have the floor");
        assert_eq!(plaintext["postSeq"], 5);
    }
    drop(manager);
    drop(store);
    let store = Arc::new(
        open_migrated_for_tests(&dev_descriptor("room-mention-push", path.to_string_lossy()))
            .unwrap(),
    );
    let mut restarted = crate::manager_runtime::ManagerRuntime::new_for_tests(
        store,
        dir.join("subc.json"),
        path,
        dir.join("project"),
    );
    restarted.configure_push_sender_transport_for_test(
        Arc::new(Roster(Mutex::new(vec![lab_phone(
            "lab-phone",
            "Lab iPhone",
            1,
        )]))),
        capture.clone(),
    );
    configure_lab_sender(restarted.push_auth(), &["lab-phone"]);
    restarted
        .push_room_mention(&mention, 1_800_000_000_500)
        .await;
    restarted.push_room_mention(&floor, 1_800_000_000_500).await;
    assert_eq!(
        capture.0.lock().unwrap().len(),
        2,
        "the receipt survives closing and reopening the store"
    );
}

/// The excerpt is cleaned and cut exactly like an ask's question text, so a
/// long post still leaves a one-line banner.
#[test]
fn a_room_mention_excerpt_is_cut_like_an_ask_question() {
    let long = "x".repeat(400);
    let mut mention = crate::push_sender::PlannedRoomMentionPush {
        room_id: "rm".into(),
        room_title: "t".into(),
        post_seq: 1,
        post_text: long,
        event_at_ms: 1_000,
        author_agent_id: Some("agent_host".into()),
        author_name: "Host".into(),
        reason: None,
    };
    let plaintext = crate::push_sender::room_mention_push_plaintext(&mention);
    let excerpt = plaintext["excerpt"].as_str().unwrap();
    assert_eq!(excerpt.chars().count(), 150);
    assert!(excerpt.ends_with('…'), "{excerpt}");
    // Control characters and line separators never reach the banner.
    mention.post_text = "a\r\nb\u{2028}c".into();
    let multiline = crate::push_sender::room_mention_push_plaintext(&mention);
    assert_eq!(multiline["excerpt"], "a  b c");
}

pub(crate) use crate::test_support::push_auth::{bytes, MAC_SENDER_PK, MAC_SENDER_SK};

#[tokio::test(flavor = "multi_thread")]
async fn hub_room_mention_pushes_only_from_the_origin_after_restart() {
    use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity, RoomKind, RoomPostInput};
    use prefrontal_core_store::room_hub::{
        hub_room_event_id, hub_room_subject, HubIntake, HubRoomCommand, HubRoomDelivery,
        HubRoomOpen, HubRoomPayload, HubRoomRecord,
    };

    const A: &str = "0123456789abcdef0123456789abcdef";
    const B: &str = "abcdef0123456789abcdef0123456789";
    const ROOM: &str = "rm_hub_push_recovery";
    const NOW: i64 = 1_800_000_000_200;
    let dir = ScratchDir::new("hub-room-mention-recovery");
    let path = dir.join("a.sqlite");
    let open = |path: &std::path::Path, machine| {
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                &format!("hub-room-mention-recovery-{machine}"),
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        store.adopt_daemon_machine_id(machine, NOW).unwrap();
        assert_eq!(
            store.hub_room_box_id(NOW).unwrap().as_deref(),
            Some(machine)
        );
        store
    };
    let a = open(&path, A);
    let b = open(&dir.join("b.sqlite"), B);
    let author = RoomIdentity::new("opencode", "hub-author");
    let apply = |seq: u64, box_id, payload| {
        let record = HubRoomRecord {
            event_id: hub_room_event_id(ROOM, box_id, "l", &seq.to_string()),
            room_id: ROOM.into(),
            origin_box: box_id.into(),
            created_at: NOW + seq as i64,
            payload,
            reseed: None,
        };
        let clear = record.clear(1, seq - 1);
        let delivery = HubRoomDelivery {
            stream_seq: seq,
            subject: hub_room_subject(ROOM).unwrap(),
            wire: vec![],
        };
        let opened = HubRoomOpen::Opened(clear, Box::new(record));
        for store in [&a, &b] {
            assert_eq!(
                store.hub_room_intake(&delivery, &opened, NOW + 2).unwrap(),
                HubIntake::Applied
            );
        }
    };
    apply(
        1,
        A,
        HubRoomPayload::State {
            command: Box::new(HubRoomCommand::Create {
                chair: author.clone(),
                input: CreateRoomInput {
                    mode: RoomKind::Channel,
                    ..CreateRoomInput::meeting("Shared push", vec![])
                },
                operator: None,
            }),
        },
    );
    apply(
        2,
        B,
        HubRoomPayload::Post {
            author,
            author_agent_id: None,
            input: RoomPostInput {
                text: "@operator A live echo from B".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: None,
            },
            operator: None,
            urgent: false,
            deliver: None,
            lane: None,
            verified: vec![],
            via_flow: None,
        },
    );
    assert!(b.hub_room_push_intents(32).unwrap().is_empty());
    drop(a);
    let a = open(&path, A);
    let mut manager = crate::manager_runtime::ManagerRuntime::new_for_tests(
        a.clone(),
        dir.join("subc.json"),
        path,
        dir.join("project"),
    );
    let capture = Arc::new(Capture::default());
    manager.configure_push_sender_transport_for_test(
        Arc::new(Roster(Mutex::new(vec![lab_phone(
            "lab-phone",
            "Lab iPhone",
            1,
        )]))),
        capture.clone(),
    );
    configure_lab_sender(manager.push_auth(), &["lab-phone"]);
    for now in [NOW + 100, NOW + 200] {
        crate::bus::dispatch_hub_pushes(&a, &manager, now)
            .await
            .unwrap();
    }
    let pushed = capture.0.lock().unwrap();
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].collapse_id, format!("{ROOM}:2"));
    assert_eq!(open_v2(&pushed[0], MAC_SENDER_PK)["postSeq"], 2);
    assert!(a.hub_room_push_intents(32).unwrap().is_empty());
}

/// A shared-room post that names the person, replicated from another computer,
/// is queued in the transaction that applies it and pushed once. The hub
/// delivering the same record again queues nothing and sends nothing more.
#[tokio::test(flavor = "multi_thread")]
async fn hub_room_mention_pushes_once_and_a_redelivery_does_not_push_again() {
    use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity, RoomKind, RoomPostInput};
    use prefrontal_core_store::room_hub::{
        hub_room_event_id, hub_room_subject, HubIntake, HubRoomCommand, HubRoomDelivery,
        HubRoomOpen, HubRoomPayload, HubRoomRecord,
    };

    const A: &str = "0123456789abcdef0123456789abcdef";
    const B: &str = "abcdef0123456789abcdef0123456789";
    const ROOM: &str = "rm_hub_push_redelivery";
    const NOW: i64 = 1_800_000_000_200;
    let dir = ScratchDir::new("hub-room-mention-redelivery");
    let path = dir.join("a.sqlite");
    let a = Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "hub-room-mention-redelivery",
            path.to_string_lossy(),
        ))
        .unwrap(),
    );
    a.adopt_daemon_machine_id(A, NOW).unwrap();
    assert_eq!(a.hub_room_box_id(NOW).unwrap().as_deref(), Some(A));
    let author = RoomIdentity::new("opencode", "hub-author");
    let deliver = |seq: u64, box_id: &str, payload| {
        let record = HubRoomRecord {
            event_id: hub_room_event_id(ROOM, box_id, "l", &seq.to_string()),
            room_id: ROOM.into(),
            origin_box: box_id.into(),
            created_at: NOW + seq as i64,
            payload,
            reseed: None,
        };
        let clear = record.clear(1, seq - 1);
        let delivery = HubRoomDelivery {
            stream_seq: seq,
            subject: hub_room_subject(ROOM).unwrap(),
            wire: vec![],
        };
        a.hub_room_intake(
            &delivery,
            &HubRoomOpen::Opened(clear, Box::new(record)),
            NOW + 2,
        )
        .unwrap()
    };
    let create = HubRoomPayload::State {
        command: Box::new(HubRoomCommand::Create {
            chair: author.clone(),
            input: CreateRoomInput {
                mode: RoomKind::Channel,
                ..CreateRoomInput::meeting("Shared push", vec![])
            },
            operator: None,
        }),
    };
    assert_eq!(deliver(1, A, create), HubIntake::Applied);
    let post = || HubRoomPayload::Post {
        author: author.clone(),
        author_agent_id: None,
        input: RoomPostInput {
            text: "@operator the fleet notice from B".into(),
            reply_to_seq: None,
            lease_generation: None,
            send_id: None,
            now: None,
        },
        operator: None,
        urgent: false,
        deliver: None,
        lane: None,
        verified: vec![],
        via_flow: None,
    };
    assert_eq!(deliver(2, B, post()), HubIntake::Applied);
    assert_eq!(
        a.hub_room_push_intents(32)
            .unwrap()
            .iter()
            .map(|(room, seq, _)| (room.as_str(), *seq))
            .collect::<Vec<_>>(),
        [(ROOM, 2)]
    );
    let mut manager = crate::manager_runtime::ManagerRuntime::new_for_tests(
        a.clone(),
        dir.join("subc.json"),
        path,
        dir.join("project"),
    );
    let capture = Arc::new(Capture::default());
    manager.configure_push_sender_transport_for_test(
        Arc::new(Roster(Mutex::new(vec![lab_phone(
            "lab-phone",
            "Lab iPhone",
            1,
        )]))),
        capture.clone(),
    );
    configure_lab_sender(manager.push_auth(), &["lab-phone"]);
    crate::bus::dispatch_hub_pushes(&a, &manager, NOW + 100)
        .await
        .unwrap();
    assert_eq!(capture.0.lock().unwrap().len(), 1);
    assert_eq!(
        capture.0.lock().unwrap()[0].collapse_id,
        format!("{ROOM}:2")
    );

    assert_ne!(deliver(2, B, post()), HubIntake::Applied);
    assert!(a.hub_room_push_intents(32).unwrap().is_empty());
    crate::bus::dispatch_hub_pushes(&a, &manager, NOW + 200)
        .await
        .unwrap();
    assert_eq!(
        capture.0.lock().unwrap().len(),
        1,
        "a re-delivery must not push again"
    );
}
