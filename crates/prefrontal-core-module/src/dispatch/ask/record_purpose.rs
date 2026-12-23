use prefrontal_core::manager::ManagerTaskStore;

use super::{
    invalid, store_err, AskPurpose, AskRecipientKind, OpError, RecordAskWireInput, SharedStore,
};

pub(super) fn require_record_purpose(
    wire: &RecordAskWireInput,
    store: &SharedStore,
) -> Result<(), OpError> {
    if wire.purpose == AskPurpose::ProviderConsent
        && store
            .load_module_config("elicitation.frozen")
            .map_err(|e| store_err(e.to_string()))?
            .is_some_and(|raw| raw == "true")
    {
        return Err(OpError {
            detail: None,
            code: "elicitation_frozen".into(),
            message: "legacy provider consent asks are frozen".into(),
            retry_after_ms: None,
        });
    }
    match wire.purpose {
        AskPurpose::General => {}
        AskPurpose::ProviderConsent
            if wire.input.recipient_kind == AskRecipientKind::User
                && wire.input.task_id.is_none()
                && wire.input.parent_session_id.is_none() => {}
        AskPurpose::ProviderConsent => {
            return Err(invalid(
                "provider consent purpose requires a user ask without task lineage",
            ));
        }
        AskPurpose::CampaignApproval => {
            return Err(invalid(
                "campaign approvals use the dedicated approval record operation",
            ));
        }
        AskPurpose::ToolPermission => {
            return Err(invalid(
                "tool permission waits are recorded only by Cingulate session.notice",
            ));
        }
        AskPurpose::HireDecision => {
            return Err(invalid(
                "hire decisions are filed only by the hire tool, with their frozen action",
            ));
        }
        AskPurpose::FlowInstallPolicy => {
            return Err(invalid(
                "flow install policy notices are core-internal and are never recorded as asks",
            ));
        }
    }
    Ok(())
}
