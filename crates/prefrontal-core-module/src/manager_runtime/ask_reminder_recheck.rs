//! The last look at a reminder about open questions before it goes out again.

use super::*;

impl ManagerRuntime {
    /// Re-check a due ask reminder's asks before it is redriven. Returns false when the
    /// reminder must not go out on this pass: every ask it names is resolved (it was retired),
    /// or the asks could not be read (it is retried after a backoff). A reminder that still
    /// names a pending ask is narrowed to those asks in `intent` and in the store.
    pub fn recheck_due_ask_reminder(
        &self,
        intent: &mut EffectIntent,
        now: i64,
        backoff: &ReconcileBackoff,
    ) -> bool {
        if !intent.payload_json.contains("ask_reminder") {
            return true;
        }
        if !matches!(self.store.active_computer_replacement(), Ok(None)) {
            return false;
        }
        let Ok(payload) = serde_json::from_str::<Value>(&intent.payload_json) else {
            return true;
        };
        match crate::ask_reminder::recheck_ask_reminder(
            self.store.as_ref(),
            &intent.effect_id,
            &payload,
            now,
        ) {
            Ok(crate::ask_reminder::AskReminderRecheck::NotAReminder) => true,
            Ok(crate::ask_reminder::AskReminderRecheck::OwnerPaused) => false,
            Ok(crate::ask_reminder::AskReminderRecheck::Pending(checked)) => {
                if let Err(error) = self.repair_consult_reminder_owner(intent, &checked, now) {
                    eprintln!(
                        "[ask] reminder {} route could not be repaired: {error}",
                        intent.effect_id
                    );
                    let _ = self.store.bump_reconcile(
                        &intent.effect_id,
                        now + backoff.delay_ms(intent.reconcile_attempts),
                    );
                    return false;
                }
                if checked != payload {
                    intent.payload_json = checked.to_string();
                }
                true
            }
            Ok(crate::ask_reminder::AskReminderRecheck::Retired) => false,
            Err(error) => {
                eprintln!(
                    "[ask] reminder {} asks could not be re-checked: {error}; retrying later",
                    intent.effect_id
                );
                let _ = self.store.bump_reconcile(
                    &intent.effect_id,
                    now + backoff.delay_ms(intent.reconcile_attempts),
                );
                false
            }
        }
    }

    /// Older slice-local reminders were sometimes assigned to a sibling's
    /// worker substrate. The ask's consult retains the actual caller route;
    /// repair only when that caller is the reminder's exact target session.
    fn repair_consult_reminder_owner(
        &self,
        intent: &mut EffectIntent,
        payload: &Value,
        now: i64,
    ) -> Result<(), String> {
        if is_substrate_owner(&intent.owner_provider).is_none() {
            return Ok(());
        }
        let Some(markers) = payload["ask_reminder"]["asks"].as_array() else {
            return Ok(());
        };
        for marker in markers {
            let Some(id) = marker["ask_id"].as_str() else {
                continue;
            };
            let Some(ask) =
                AskStore::get(self.store.as_ref(), id).map_err(|error| error.to_string())?
            else {
                continue;
            };
            if !is_consult_owned_clarification_ask(&ask) {
                continue;
            }
            let Some(consult) = self
                .store
                .get_consult(&ask.asker_session_id)
                .map_err(|error| error.to_string())?
            else {
                continue;
            };
            if consult.caller_session != intent.target_session
                || consult.caller_provider_id.is_empty()
            {
                continue;
            }
            if consult.caller_provider_id == intent.owner_provider {
                return Ok(());
            }
            if !self
                .store
                .rehome_intent_owner(
                    &intent.effect_id,
                    &intent.owner_provider,
                    &consult.caller_provider_id,
                    now,
                )
                .map_err(|error| error.to_string())?
            {
                return Err("reminder owner changed during repair".into());
            }
            intent.owner_provider = consult.caller_provider_id;
            intent.intent_epoch = 0;
            return Ok(());
        }
        Ok(())
    }
}
