//! Only the computer that sent an alert can take it off a phone, so the one that a
//! Fonso leaves withdraws the alerts of the questions that went along.

use std::sync::atomic::Ordering::SeqCst;

use super::carried_content::export;
use super::release::{release_request, BOX_B};
use super::*;
use crate::manager_runtime::ManagerRuntime;
use crate::push_sender::PushKind;
use crate::test_runtime::push::{lab_phone, LabVault, Roster, MAC_SENDER_KEY_ID};
use crate::test_runtime::push_redispatch::{plaintext, Transport};
use prefrontal_core::ask::store::AskStore;
use prefrontal_core_store::AskPushDelivery;

const PHONE: &str = "phone-a";

async fn module_with_phone(rig: &Rig) -> (ManagerRuntime, Arc<LabVault>, Arc<Transport>) {
    let vault = LabVault::new();
    let transport = Arc::new(Transport::default());
    let roster = Arc::new(Roster(Mutex::new(vec![lab_phone(PHONE, "iPhone", 1)])));
    let mut manager = ManagerRuntime::new_for_tests(
        rig.store.clone(),
        rig.dir.join("no-connection"),
        rig.dir.join("store.db"),
        rig.dir.to_path_buf(),
    );
    manager.push_auth().replace_vault_for_test(vault.clone());
    manager.configure_push_sender_transport_for_test(roster, transport.clone());
    manager
        .push_auth()
        .serve_phone_op(
            prefrontal_base::push_auth::OP_SENDER_KEY_ACK,
            &json!({"keyIds": [MAC_SENDER_KEY_ID]}),
            Some(PHONE),
            1,
        )
        .await
        .unwrap();
    (manager, vault, transport)
}

fn alert_shown(rig: &Rig, ask: &str, kind: &str) {
    rig.store
        .record_ask_push_delivery_with_key(
            &AskPushDelivery {
                ask_id: ask.into(),
                device: PHONE.into(),
                sent_at: 2,
                kind: kind.into(),
                apns_status: "200".into(),
                device_fingerprint: Some(PHONE.into()),
                device_name: Some("iPhone".into()),
            },
            Some(&format!("{ask}:{kind}")),
        )
        .unwrap();
}

async fn leave(rig: &Rig) {
    let (_, door) = export(rig, CUT).await;
    rig.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
}

#[tokio::test]
async fn the_computer_a_fonso_leaves_withdraws_the_alerts_of_its_open_questions() {
    for kind in ["delivery", "thread_update"] {
        let rig = Rig::new();
        alert_shown(&rig, "head-ask", kind);
        alert_shown(&rig, "other-ask", kind);
        leave(&rig).await;

        // The first attempt can't be sealed. What is owed outlives it and the module.
        let (manager, vault, transport) = module_with_phone(&rig).await;
        vault.down.store(true, SeqCst);
        manager.redispatch_due_pushes(30).await;
        assert!(transport.take().is_empty());
        drop(manager);
        let (manager, _, transport) = module_with_phone(&rig).await;
        assert_eq!(manager.redispatch_due_pushes(30_029).await, 0);
        assert_eq!(manager.redispatch_due_pushes(30_030).await, 1);

        let sent = transport.take();
        assert_eq!(sent.len(), 1, "{kind}");
        assert_eq!(sent[0].kind, PushKind::AskResolved);
        assert_eq!(plaintext(&sent[0])["askId"], "head-ask");

        assert!(rig.store.ask_push_receipts("head-ask").unwrap().is_empty());
        assert_eq!(rig.store.ask_push_receipts("other-ask").unwrap().len(), 1);
        manager.redispatch_due_pushes(10_000_000).await;
        assert!(transport
            .take()
            .iter()
            .all(|submission| plaintext(submission)["askId"] != "head-ask"));
    }
}

#[tokio::test]
async fn an_alert_prepared_before_the_question_left_is_not_sent_after_it() {
    let rig = Rig::new();
    let ask = rig.store.get("head-ask").unwrap().unwrap();
    leave(&rig).await;
    let (manager, _, transport) = module_with_phone(&rig).await;
    manager.push_ask(&ask, PushKind::Delivery, 40, 40).await;
    assert!(transport.take().is_empty());
}
