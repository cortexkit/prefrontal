use async_trait::async_trait;
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::inbox::{CoreNotice, CoreNoticeOutcome, InboxTarget};
use prefrontal_core_store::runner_head::switch_harness::app::AppSwitchStall;
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};

use super::*;

#[async_trait]
impl Notices for ManagerRuntime {
    async fn person_stuck(&self, switch_id: &str, episode: i64, text: &str) -> CallResult<()> {
        self.store
            .send_app_runner_head_switch_stuck_notice(
                switch_id,
                episode,
                text,
                crate::clock::now_ms,
            )
            .map_err(|error| CallFailure::transport("notice_store", format!("{error:?}"), true))
    }

    async fn person_waiting(&self, switch_id: &str, text: &str) -> CallResult<()> {
        self.store
            .send_app_runner_head_switch_waiting_notice(switch_id, text, crate::clock::now_ms)
            .map_err(|error| CallFailure::transport("notice_store", format!("{error:?}"), true))
    }

    async fn alfonso_done(&self, agent_id: &str, key: &str, text: &str) -> CallResult<()> {
        self.alfonso_move_notice(agent_id, "harness_move_done", key, text)
    }

    async fn person_stalled(
        &self,
        switch_id: &str,
        stall: AppSwitchStall,
        text: &str,
    ) -> CallResult<()> {
        self.store
            .send_app_runner_head_switch_stalled_notice(
                switch_id,
                stall,
                text,
                crate::clock::now_ms,
            )
            .map_err(|error| CallFailure::transport("notice_store", format!("{error:?}"), true))
    }

    async fn alfonso_stalled(
        &self,
        agent_id: &str,
        stall: AppSwitchStall,
        key: &str,
        text: &str,
    ) -> CallResult<()> {
        let family = match stall {
            AppSwitchStall::WrapUp => "harness_move_wrap_up_stalled",
            AppSwitchStall::Check => "harness_move_check_stalled",
            AppSwitchStall::Seal => "harness_move_seal_stalled",
            AppSwitchStall::TurnPaused => "harness_move_turn_paused",
            AppSwitchStall::TurnTooLong => "harness_move_turn_too_long",
        };
        self.alfonso_move_notice(agent_id, family, key, text)
    }
}

impl ManagerRuntime {
    fn alfonso_move_notice(
        &self,
        agent_id: &str,
        family: &'static str,
        key: &str,
        text: &str,
    ) -> CallResult<()> {
        let target = InboxTarget::Head(agent_id.into());
        let notice = CoreNotice {
            family,
            idempotency_key: key.into(),
            text: text.into(),
            read_more: "agent.switch_status".into(),
            source: json!({"agent_id": agent_id}),
            template: None,
            slots: Default::default(),
            replace_key: None,
            attention: Attention::Wake,
        };
        match self
            .store
            .inbox_insert_core_notice(&target, &notice, crate::clock::now_ms())
            .map_err(|error| CallFailure::transport("notice_store", error.to_string(), true))?
        {
            CoreNoticeOutcome::Inserted { .. } => {
                self.inbox.kick_runner_head_inbox(agent_id);
                Ok(())
            }
            _ => Err(CallFailure::transport(
                "notice_pending",
                "completion notice not inserted",
                true,
            )),
        }
    }
}

pub(crate) fn notify_stalled_operator_switches(
    store: &AlfonsoCoreStore,
    now: i64,
) -> Result<(), CoreStoreError> {
    for row in store.stalled_operator_harness_switches(now)? {
        if row.notice_due_at_ms <= now {
            if let Err(error) =
                store.send_operator_harness_switch_stall_notice(
                &row.switch_id,
                "An agent's harness switch has been open for over an hour. The agent takes no messages until the switch is finished or stopped.",
                now,
            )
            {
                tracing::warn!(switch_id = row.switch_id, %error, "harness switch stall notice failed");
            }
        }
    }
    Ok(())
}
