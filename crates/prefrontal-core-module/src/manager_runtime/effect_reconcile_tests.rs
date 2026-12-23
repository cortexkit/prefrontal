use super::{now_ms, tests::runtime, RECONCILE_PASS_LIMIT};
use prefrontal_core::effects::{
    store::EffectStore, EffectStatus, IntentOutcome, RecordIntentInput, PI_PLUGIN_TRANSPORT,
};

#[tokio::test]
async fn reconcile_tick_retires_intents_for_the_removed_pi_plugin() {
    let runtime = runtime();
    let now = now_ms();
    let cases = [
        ("pending", "pi-plugin:ses_old", None, false),
        ("unknown", "old-provider", Some(PI_PLUGIN_TRANSPORT), true),
    ];
    for (id, owner, transport, outcome_unknown) in cases {
        runtime
            .store
            .record_intent(
                &RecordIntentInput {
                    effect_id: id.into(),
                    task_id: None,
                    effect_type: "prompt_session".into(),
                    target_session: Some("ses_old".into()),
                    owner_provider: owner.into(),
                    intent_epoch: 1,
                    transport: transport.map(str::to_owned),
                    payload_json: "{}".into(),
                    reconcile_deadline: None,
                },
                now,
            )
            .unwrap();
        if outcome_unknown {
            runtime
                .store
                .settle_intent(id, 1, &IntentOutcome::OutcomeUnknown, now)
                .unwrap();
        }
        runtime.store.reschedule_reconcile(id, now).unwrap();
    }
    let due = || {
        runtime
            .store
            .list_intents_due_for_reconcile(now, RECONCILE_PASS_LIMIT)
            .unwrap()
    };
    assert_eq!(due().len(), cases.len());

    assert_eq!(runtime.run_reconcile_tick().await, cases.len());

    for (id, ..) in cases {
        let intent = runtime.store.get_intent(id).unwrap().unwrap();
        assert_eq!(intent.status, EffectStatus::Superseded, "{id}");
        assert!(intent.settled_at.is_some(), "{id}");
    }
    assert!(due().is_empty());
    assert_eq!(runtime.run_reconcile_tick().await, 0);
}
