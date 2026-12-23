//! Contract bindings for the spec-campaign lifecycle.
//!
//! These tests verify that the existing campaign, consult, and dispatch names
//! and identifiers remain unchanged without implementing additional lifecycle
//! behavior.

use prefrontal_core::ask::types::{AskPurpose, RecordCampaignApprovalAskInput};
use prefrontal_core::campaign::types::{CampaignFence, CampaignPhase};
use prefrontal_core::consult::{ConsultPhase, LifecyclePhase};
use prefrontal_core::work_graph::types::{
    dispatch_intent_id, dispatch_intent_id_for_rearm, dispatch_task_id, DispatchIntentState,
    MAX_DISPATCH_ATTEMPTS,
};

#[test]
fn composed_mint_phases_and_campaign_fence_are_stable() {
    let phases = [
        CampaignPhase::Synthesize,
        CampaignPhase::MintPending,
        CampaignPhase::Mint,
        CampaignPhase::Dispatch,
        CampaignPhase::Close,
        CampaignPhase::Done,
        CampaignPhase::Failed,
        CampaignPhase::Superseded,
    ];
    assert_eq!(
        phases.iter().map(|phase| phase.token()).collect::<Vec<_>>(),
        vec![
            "synthesize",
            "mint_pending",
            "mint",
            "dispatch",
            "close",
            "done",
            "failed",
            "superseded",
        ]
    );

    // The campaign enum and consult enum share the same lifecycle vocabulary.
    for phase in phases {
        let lifecycle: LifecyclePhase = phase.into();
        assert_eq!(lifecycle.token(), phase.token());
        assert_eq!(
            ConsultPhase::parse(phase.token()).unwrap().token(),
            phase.token()
        );
    }

    // Building the fence binds its field names and types at compile time.
    let _fence = CampaignFence {
        phase: CampaignPhase::Mint,
        round: -1,
        phase_epoch: 12,
        lease_generation: 4,
    };
}

#[test]
fn approval_asks_have_the_durable_domain_purpose_and_answer_shape() {
    // Building the input binds the ask's field names and types at compile time.
    let _input = RecordCampaignApprovalAskInput {
        request_id: "approve-ct_example-r4".to_string(),
        campaign_id: "ct_example".to_string(),
        question: "Approve this campaign plan?".to_string(),
        context: "The rendered plan is ready for owner review.".to_string(),
        refs: vec!["campaign:ct_example".to_string()],
        asked_at: 1_000,
    };
    assert_eq!(AskPurpose::CampaignApproval.as_str(), "campaign_approval");
}

#[test]
fn dispatch_retry_identity_and_accounting_are_complete() {
    let first = dispatch_intent_id("wi:ct_example:4:s1", 4, 1);
    let second = dispatch_intent_id("wi:ct_example:4:s1", 4, 2);
    assert_ne!(first, second);
    assert!(first.contains("r4-a1"));
    assert!(second.contains("r4-a2"));
    assert_eq!(dispatch_task_id(&first), dispatch_task_id(&first));
    assert_ne!(dispatch_task_id(&first), dispatch_task_id(&second));
    let rearmed = dispatch_intent_id_for_rearm("wi:ct_example:4:s1", 4, 1, Some(1_234));
    assert_ne!(first, rearmed);
    assert!(rearmed.contains("r4-rearm1234-a1"));
    assert_eq!(MAX_DISPATCH_ATTEMPTS, 3);
    assert_eq!(DispatchIntentState::Failed.as_str(), "failed");
}
