//! Sender keys and version 3 against a vault that answers as the recorded
//! replies in `test-vectors/push-secret-v1` do. Keys, roots and fingerprints are
//! the ones of that set and belong to nobody.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use base64::Engine as _;
use cortexkit_claustrum_client::{
    ClaustrumCredentialResolver, CredentialGetTarget, CredentialResolverFuture,
};
use cortexkit_push_seal::PresharedSecret;

use super::seals::choose_seal;
use super::*;
use crate::callosum_consumer::{
    PushDeviceReadResult, PushDeviceRoute, PushRouteEnvironment, PushTarget, PushTargetsLookup,
    PushTargetsLookupFuture,
};
use crate::push_sender::{
    ConfirmationPreparationError, ConfirmationSubmitOutcome, PushKind, PushSender, PushSubmission,
    PushTransport, ROSTER_READ_DEVICE,
};

mod key_tests;
mod seal_tests;

const PHONE: &str = "11111111111111111111111111111111";
const OTHER_PHONE: &str = "00112233445566778899aabbccddeeff";
const PHONE_SK: &str = "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a";
const PHONE_PK: &str = "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";
const DAY: i64 = 24 * 60 * 60_000;
/// When the key of `sender_keys_old_one_without_root` was made.
const RECORDED_AT: i64 = 1_786_536_000_000;

const BOTH: Announced = Announced {
    vault_secrets: Some(true),
    submit_v3: Some(true),
};

fn bytes<const N: usize>(text: &str) -> [u8; N] {
    lower_hex_bytes(text).unwrap().try_into().unwrap()
}

/// The reply of one recorded case, as the vault sent it.
fn recorded(case: &str) -> Value {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/push-secret-v1/cases.json"
    ))
    .unwrap();
    cases["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["case"] == case)
        .unwrap_or_else(|| panic!("no recorded case {case}"))["reply"]
        .clone()
}

/// One key pair with its root, by the first byte of its private half.
#[derive(Clone)]
struct LabKey {
    record: String,
    private: [u8; 32],
    public: [u8; 32],
    root: Option<[u8; 32]>,
    created_at_ms: i64,
}

impl LabKey {
    fn new(record: &str, private: u8, root: Option<u8>, created_at_ms: i64) -> Self {
        let public = match private {
            0x11 => "7b4e909bbe7ffe44c465a220037d608ee35897d31ef972f07f74892cb0f73f13",
            0x22 => "0faa684ed28867b97f4a6a2dee5df8ce974e76b7018e3f22a1c4cf2678570f20",
            0x31 => "04f5f29162c31a8defa18e6e742224ee806fc1718a278be859ba5620402b8f3a",
            0x32 => "59d9225473451efffe6b36dbcaefdbf7b1895de62084509a7f5b58bf01d06418",
            _ => unreachable!(),
        };
        Self {
            record: record.into(),
            private: [private; 32],
            public: bytes(public),
            root: root.map(|byte| [byte; 32]),
            created_at_ms,
        }
    }

    fn id(&self) -> String {
        hex(&cortexkit_push_seal::sender_key_id(&self.public))
    }

    fn secret(&self, phone: &str) -> PresharedSecret {
        PresharedSecret::derive(&self.root.unwrap(), &bytes(phone))
    }

    fn secret_id(&self, phone: &str) -> String {
        hex(&self.secret(phone).id())
    }

    fn public_members(&self) -> Value {
        json!({
            "credential_id": self.record,
            "key_id": self.id(),
            "public_key": hex(&self.public),
        })
    }
}

/// The key that `next_makes_a_key` recorded.
fn second_key() -> LabKey {
    LabKey::new("kem:mac-push:2", 0x22, Some(0xb2), RECORDED_AT)
}

fn first_key() -> LabKey {
    LabKey::new("kem:mac-push:1", 0x11, None, 1_755_000_000_000)
}

/// What happens to a request for the next key.
#[derive(Clone, Copy, PartialEq)]
enum Next {
    Answered,
    /// The key is made and the answer doesn't arrive.
    AnswerLost,
    /// Nothing arrives and the key appears later.
    Slow,
}

struct LabVault {
    /// Newest first.
    keys: Mutex<Vec<LabKey>>,
    /// The keys made by the next requests.
    to_make: Mutex<Vec<LabKey>>,
    next: Mutex<Next>,
    list_down: AtomicBool,
    /// Runs when a seal arrives, before it's answered.
    on_seal: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    calls: Mutex<Vec<Value>>,
}

impl LabVault {
    fn new(keys: Vec<LabKey>) -> Arc<Self> {
        Arc::new(Self {
            keys: Mutex::new(keys),
            to_make: Mutex::new(vec![
                LabKey::new("kem:mac-push:3", 0x31, Some(0xc1), RECORDED_AT),
                second_key(),
            ]),
            next: Mutex::new(Next::Answered),
            list_down: AtomicBool::new(false),
            on_seal: Mutex::new(None),
            calls: Mutex::default(),
        })
    }

    fn make(&self) -> LabKey {
        let made = self.to_make.lock().unwrap().pop().unwrap();
        self.keys.lock().unwrap().insert(0, made.clone());
        made
    }

    fn records(&self) -> Vec<String> {
        let keys = self.keys.lock().unwrap();
        keys.iter().map(|key| key.record.clone()).collect()
    }

    fn take_calls(&self) -> Vec<Value> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    fn call_names(&self) -> Vec<String> {
        self.take_calls()
            .iter()
            .map(|call| {
                let record = call["credential_id"].as_str().unwrap_or_default();
                format!("{} {record}", call["op"].as_str().unwrap())
                    .trim_end()
                    .to_owned()
            })
            .collect()
    }

    fn count(&self, op: &str) -> usize {
        let calls = self.calls.lock().unwrap();
        calls.iter().filter(|call| call["op"] == op).count()
    }

    fn list_reply(&self) -> Value {
        let keys = self.keys.lock().unwrap();
        let rows: Vec<Value> = keys
            .iter()
            .map(|key| {
                let mut row = key.public_members();
                row["has_secret"] = json!(key.root.is_some());
                row["created_at_ms"] = json!(key.created_at_ms);
                row
            })
            .collect();
        json!({"result": {"keys": rows}})
    }

    fn next_reply(&self) -> Value {
        let there = {
            let keys = self.keys.lock().unwrap();
            (keys.len() > 1).then(|| keys[0].clone())
        };
        let created = there.is_none();
        let key = there.unwrap_or_else(|| self.make());
        let mut reply = key.public_members();
        reply["created"] = json!(created);
        json!({"result": reply})
    }

    fn retire_reply(&self, record: &str) -> Value {
        let mut keys = self.keys.lock().unwrap();
        if keys.first().is_some_and(|newest| newest.record == record) {
            return recorded("retire_newest_in_use");
        }
        let before = keys.len();
        keys.retain(|key| key.record != record);
        recorded(if keys.len() < before {
            "retire_older"
        } else {
            "retire_unknown_absent"
        })
    }
}

type Reply<'a> = CredentialResolverFuture<'a, Result<Value, CredentialResolverError>>;

impl CredentialGetTarget for LabVault {
    fn credential_get<'a>(&'a self, _: &'a str, _: Option<u64>, _: bool) -> Reply<'a> {
        Box::pin(async { panic!("sealing never reads secret material") })
    }

    fn credential_public_key<'a>(&'a self, record: &'a str) -> Reply<'a> {
        self.calls
            .lock()
            .unwrap()
            .push(json!({"op": "public_key", "credential_id": record}));
        let keys = self.keys.lock().unwrap();
        let key = keys.iter().find(|key| key.record == record).unwrap();
        let reply = json!({"result": {
            "public_key_hex": hex(&key.public), "key_id": key.id(), "algorithm": "x25519",
        }});
        Box::pin(async { Ok(reply) })
    }

    fn credential_seal<'a>(&'a self, request: SealRequest<'a>) -> Reply<'a> {
        let mut call = json!({
            "op": "seal",
            "credential_id": request.credential_id,
            "recipient": hex(request.recipient_public_key),
            "info": std::str::from_utf8(request.info).unwrap(),
            "aad": hex(request.aad),
            "plaintext": std::str::from_utf8(request.plaintext).unwrap(),
        });
        if let Some(phone) = request.phone {
            call["phone"] = json!({
                "fingerprint": hex(phone.fingerprint), "psk_id": hex(&phone.psk_id),
            });
        }
        self.calls.lock().unwrap().push(call);
        if let Some(run) = self.on_seal.lock().unwrap().take() {
            run();
        }
        let keys = self.keys.lock().unwrap();
        let key = keys
            .iter()
            .find(|key| key.record == request.credential_id)
            .unwrap();
        let id = cortexkit_push_seal::sender_key_id(&key.public);
        let sealed = match request.phone {
            Some(phone) => {
                assert_eq!(request.info, cortexkit_push_seal::AUTH_PSK_INFO);
                assert_eq!(request.aad, envelope_aad(3, &id));
                let secret = key
                    .root
                    .map(|root| PresharedSecret::derive(&root, phone.fingerprint))
                    .filter(|secret| secret.id() == phone.psk_id);
                let Some(secret) = secret else {
                    return Box::pin(async { Ok(recorded("seal_unknown_secret")) });
                };
                cortexkit_push_seal::seal_auth_psk(
                    &key.private,
                    &key.public,
                    request.recipient_public_key,
                    &secret,
                    request.plaintext,
                )
            }
            None => {
                assert_eq!(request.info, cortexkit_push_seal::AUTH_INFO);
                assert_eq!(request.aad, envelope_aad(2, &id));
                cortexkit_push_seal::seal_auth(
                    &key.private,
                    &key.public,
                    request.recipient_public_key,
                    request.plaintext,
                )
            }
        }
        .unwrap();
        let encode = |part: &[u8]| base64::engine::general_purpose::STANDARD.encode(part);
        let reply = json!({"result": {
            "enc_b64": encode(&sealed[9..41]),
            "ciphertext_b64": encode(&sealed[41..]),
            "key_id": key.id(),
        }});
        Box::pin(async { Ok(reply) })
    }

    fn push_sender_keys(&self) -> Reply<'_> {
        self.calls.lock().unwrap().push(json!({"op": "list"}));
        let reply = if self.list_down.load(SeqCst) {
            Err(CredentialResolverError::transport("vault unreachable"))
        } else {
            Ok(self.list_reply())
        };
        Box::pin(async { reply })
    }

    fn push_sender_key_next(&self) -> Reply<'_> {
        self.calls.lock().unwrap().push(json!({"op": "next"}));
        let reply = match *self.next.lock().unwrap() {
            Next::Answered => Ok(self.next_reply()),
            Next::AnswerLost => {
                self.next_reply();
                Err(CredentialResolverError::transport("connection closed"))
            }
            Next::Slow => return Box::pin(std::future::pending()),
        };
        Box::pin(async { reply })
    }

    fn push_sender_key_retire<'a>(&'a self, record: &'a str) -> Reply<'a> {
        self.calls
            .lock()
            .unwrap()
            .push(json!({"op": "retire", "credential_id": record}));
        let reply = self.retire_reply(record);
        Box::pin(async { Ok(reply) })
    }
}

struct Rig {
    _dir: prefrontal_core_store::ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    vault: Arc<LabVault>,
    auth: Arc<PushAuth>,
}

fn rig(name: &str, announced: Announced, keys: Vec<LabKey>) -> Rig {
    let dir = prefrontal_core_store::ScratchDir::new(name);
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            name,
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let vault = LabVault::new(keys);
    let resolver = ClaustrumCredentialResolver::with_target(vault.clone(), 1);
    let auth = PushAuth::new(
        store.clone(),
        Arc::new(ResolverSenderKeyVault(Arc::new(resolver))),
    )
    .with_announcements(Arc::new(announced));
    Rig {
        _dir: dir,
        store,
        vault,
        auth: Arc::new(auth),
    }
}

impl Rig {
    async fn keys(&self) -> Result<Value, PushOpError> {
        self.auth
            .serve_phone_op(OP_SENDER_KEYS, &json!({}), Some(PHONE), 1)
            .await
    }

    async fn acknowledge(&self, phone: &str, params: Value) -> Result<Value, PushOpError> {
        self.auth
            .serve_phone_op(OP_SENDER_KEY_ACK, &params, Some(phone), 1)
            .await
    }

    /// The phone acknowledges these keys, each with its secret if it has one.
    async fn hold(&self, phone: &str, keys: &[&LabKey]) {
        let mut params = json!({
            "keyIds": keys.iter().map(|key| key.id()).collect::<Vec<_>>(),
            "sealKey": PHONE_PK,
        });
        let secrets: serde_json::Map<_, _> = keys
            .iter()
            .filter(|key| key.root.is_some())
            .map(|key| (key.id(), json!(key.secret_id(phone))))
            .collect();
        if !secrets.is_empty() {
            params["secretIds"] = json!(secrets);
        }
        self.acknowledge(phone, params).await.unwrap();
        self.vault.take_calls();
    }

    fn noted_secrets(&self, phone: &str) -> BTreeMap<String, String> {
        self.store.push_phone_ack(phone).unwrap().secret_ids
    }
}

/// The lab vault stands in for the real one, so its replies must be the ones
/// that the real one recorded in the same situation.
#[test]
fn the_lab_vault_answers_as_the_recorded_one() {
    let vault = LabVault::new(vec![]);
    assert_eq!(vault.list_reply(), recorded("sender_keys_none"));

    let mut older = first_key();
    older.public = bytes("7d34a4815fa6b982535e60af3bd9b49556816080f1641ff81d2b7c8ae8268a44");
    let vault = LabVault::new(vec![older]);
    assert_eq!(vault.next_reply(), recorded("next_makes_a_key"));
    assert_eq!(
        vault.next_reply(),
        recorded("next_again_returns_the_same_key")
    );
    assert_eq!(
        vault.list_reply(),
        recorded("sender_keys_old_one_without_root")
    );
    vault.retire_reply("kem:mac-push:1");
    assert_eq!(vault.records(), ["kem:mac-push:2"]);

    let vault = LabVault::new(vec![LabKey::new(
        "kem:mac-push:2",
        0x32,
        Some(0xc2),
        RECORDED_AT,
    )]);
    assert_eq!(vault.list_reply(), recorded("sender_keys_after_retirement"));
}
