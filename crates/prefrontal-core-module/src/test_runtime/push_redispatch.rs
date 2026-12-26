//! A runtime that sends its pushes to a transport which records or refuses them.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use prefrontal_base::push_auth::OP_SENDER_KEY_ACK;
use prefrontal_base::push_sender::{PushFuture, PushKind, PushSubmission, PushTransport};
use prefrontal_base::test_support::push_auth::MAC_SENDER_PK;
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use serde_json::{json, Value};

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::push::{
    lab_phone, open_v2, test_store, Capture, LabVault, Roster, MAC_SENDER_KEY_ID,
};

/// Refuses submissions to the targets in `refused` with a terminal error, and
/// accepts the rest.
#[derive(Default)]
pub struct Transport {
    pub capture: Capture,
    pub refused: Mutex<HashSet<String>>,
    pub retryable: Mutex<HashSet<String>>,
    pub retryable_reply: Mutex<Option<Value>>,
    pub refuse_notice_kind: std::sync::atomic::AtomicBool,
}

impl PushTransport for Transport {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        let refused = self
            .refused
            .lock()
            .unwrap()
            .contains(&submission.target_x25519_pubkey_hex);
        let retryable = self
            .retryable
            .lock()
            .unwrap()
            .contains(&submission.target_x25519_pubkey_hex);
        let refused_kind = matches!(submission.kind, PushKind::Notice | PushKind::NoticeSummary)
            && self.refuse_notice_kind.load(Ordering::SeqCst);
        let retryable_reply = self.retryable_reply.lock().unwrap().clone();
        self.capture.0.lock().unwrap().push(submission);
        Box::pin(async move {
            tokio::task::yield_now().await;
            if refused_kind {
                json!({"code":"fed_bad_request","message":"params.kind is unknown"})
            } else if retryable {
                retryable_reply
                    .unwrap_or_else(|| json!({"ok":false,"retryable":true,"error":"unavailable"}))
            } else if refused {
                json!({"ok": false, "retryable": false, "error": "fed_bad_request"})
            } else {
                json!({"ok": true})
            }
        })
    }
}

impl Transport {
    pub fn take(&self) -> Vec<PushSubmission> {
        std::mem::take(&mut *self.capture.0.lock().unwrap())
    }
}

pub struct Rig {
    pub _dir: ScratchDir,
    pub manager: ManagerRuntime,
    pub vault: Arc<LabVault>,
    pub transport: Arc<Transport>,
    pub roster: Arc<Roster>,
}

pub fn target_of(fingerprint: &str) -> String {
    lab_phone(fingerprint, "", 1).target_x25519_pubkey_hex
}

fn runtime(
    dir: &ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    vault: &Arc<LabVault>,
    roster: &Arc<Roster>,
    transport: &Arc<Transport>,
) -> ManagerRuntime {
    let path = dir.join("store.sqlite");
    let mut manager =
        ManagerRuntime::new_for_tests(store, dir.join("subc.json"), path, dir.join("project"));
    manager.push_auth().replace_vault_for_test(vault.clone());
    manager.configure_push_sender_transport_for_test(roster.clone(), transport.clone());
    manager
}

impl Rig {
    /// Stop the runtime, and start one on what its store holds.
    pub fn restart(self, name: &str) -> Self {
        drop(self.manager);
        let path = self._dir.join("store.sqlite");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(name, path.to_string_lossy())).unwrap(),
        );
        Self {
            manager: runtime(
                &self._dir,
                store,
                &self.vault,
                &self.roster,
                &self.transport,
            ),
            _dir: self._dir,
            vault: self.vault,
            transport: self.transport,
            roster: self.roster,
        }
    }
}

pub async fn rig(name: &str, phones: &[(&str, &str)]) -> Rig {
    let (dir, store) = test_store(name);
    let vault = LabVault::new();
    let transport = Arc::new(Transport::default());
    // Both phones share one Callosum peer name; only fingerprints tell them apart.
    let roster = Arc::new(Roster(Mutex::new(
        phones
            .iter()
            .map(|(fingerprint, name)| lab_phone(fingerprint, name, 1))
            .collect(),
    )));
    let manager = runtime(&dir, store, &vault, &roster, &transport);
    Rig {
        _dir: dir,
        manager,
        vault,
        transport,
        roster,
    }
}

pub async fn acknowledge(rig: &Rig, phone: &str) {
    rig.manager
        .push_auth()
        .serve_phone_op(
            OP_SENDER_KEY_ACK,
            &json!({"keyIds": [MAC_SENDER_KEY_ID]}),
            Some(phone),
            1,
        )
        .await
        .unwrap();
}

pub fn plaintext(submission: &PushSubmission) -> Value {
    open_v2(submission, MAC_SENDER_PK)
}
