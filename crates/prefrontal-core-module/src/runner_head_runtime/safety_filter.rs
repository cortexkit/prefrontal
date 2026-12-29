//! Lets a head go on after a provider's safety filter blocked its reply.
//!
//! Such a turn ends with an error, and nothing would wake the head. Core sends it one note. If
//! the turn that the note started is blocked too, it stops there: the person sees the provider's
//! reason, as for every failed turn.

use super::RunnerHeadSubscription;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core::manager::{provider_policy::is_policy_code, safety_filter::NOTE};
use prefrontal_core_store::{
    inbox::{
        safety_filter::{key, FAMILY},
        InboxContext, InboxTarget,
    },
    runner_head::{RunnerHeadObservation, RunnerHeadSafetyNote},
};
use serde_json::{json, Value};

impl RunnerHeadSubscription {
    /// The head started a turn. Either the note started it, or the note has nothing left to do.
    pub(super) fn retire_safety_note(
        &self,
        reading: &mut RunnerHeadObservation,
        started_run: &str,
    ) -> Result<(), String> {
        let Some(note) = reading
            .safety_note
            .as_mut()
            .filter(|note| note.blocked_run != started_run)
        else {
            return Ok(());
        };
        if let Some(started) = &note.started_run {
            if started != started_run {
                reading.safety_note = None;
            }
            return Ok(());
        }
        let unread = self
            .store
            .inbox_withdraw_safety_note(
                &self.binding.agent_id,
                &self.binding.native_session,
                &note.blocked_run,
                crate::clock::now_ms(),
            )
            .map_err(|error| error.to_string())?;
        if unread {
            reading.safety_note = None;
        } else {
            note.started_run = Some(started_run.to_owned());
        }
        Ok(())
    }

    /// Send the head its note for the blocked turn `run`, once. The stream and a head read can
    /// both report the same turn end, and either can report it again.
    pub(super) fn safety_filter_ended(
        &self,
        reading: &mut RunnerHeadObservation,
        run: &str,
        state: &str,
        error: Option<&Value>,
        now: i64,
    ) -> Result<(), String> {
        let blocked = state == "error"
            && error
                .and_then(|error| error["provider_code"].as_str())
                .is_some_and(is_policy_code);
        if !blocked
            || reading
                .latest_started_run
                .as_deref()
                .is_some_and(|started| started != run)
            || self.is_window_canary()?
        {
            return Ok(());
        }
        match &reading.safety_note {
            Some(note) if note.started_run.as_deref() == Some(run) => return Ok(()),
            Some(note) if note.blocked_run == run => {}
            _ => {
                reading.safety_note = Some(RunnerHeadSafetyNote {
                    blocked_run: run.to_owned(),
                    started_run: None,
                });
            }
        }
        // Reserve before posting, as for the prompt after a restart: the same turn end then posts
        // the identical notice after a crash, and a head that moved or was retired gets none.
        self.save_observation(reading.clone(), true)?;
        let context = InboxContext::core(FAMILY, Attention::Wake).with_source(
            json!({
                "run_id": run, "active_at_ms": now,
                "harness": self.binding.harness, "native_session": self.binding.native_session,
            }),
            false,
        );
        let key = key(&self.binding.native_session, run);
        // The time in the source differs when the end is reported again, and the inbox refuses
        // another notice under a key it knows.
        if self
            .store
            .inbox_core_notice_recorded(FAMILY, &key)
            .map_err(|error| error.to_string())?
        {
            return Ok(());
        }
        self.store
            .inbox_insert(
                &context,
                &InboxTarget::Head(self.binding.agent_id.clone()),
                &Notice::new(key, Content::text(NOTE), Attention::Wake),
                &[],
                now,
            )
            .map_err(|error| error.to_string())?
            .map_err(|error| format!("safety-filter note refused by the inbox: {error:?}"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::account_wait::tests::fixture;
    use super::*;
    use cortexkit_role_agent_inbox::read::ItemState;
    use prefrontal_core_store::AlfonsoCoreStore;

    fn note_for(
        store: &AlfonsoCoreStore,
        head: &RunnerHeadSubscription,
        run: &str,
    ) -> Option<prefrontal_core_store::inbox::InboxItem> {
        store
            .inbox_core_item_by_key(FAMILY, &key(&head.binding.native_session, run))
            .unwrap()
    }

    fn start(head: &RunnerHeadSubscription, reading: &mut RunnerHeadObservation, run: &str) {
        head.retire_safety_note(reading, run).unwrap();
        reading.latest_started_run = Some(run.into());
    }

    fn blocked(head: &RunnerHeadSubscription, reading: &mut RunnerHeadObservation, run: &str) {
        let error = json!({"class":"permanent", "provider_code":"content_filter"});
        head.safety_filter_ended(reading, run, "error", Some(&error), 100)
            .unwrap();
    }

    fn delivered(scratch: &prefrontal_core_store::ScratchDir) {
        rusqlite::Connection::open(scratch.path().join("core.sqlite"))
            .unwrap()
            .execute(
                "UPDATE inbox_item SET state='landed',terminal_at_ms=1 WHERE state='pending'",
                [],
            )
            .unwrap();
    }

    #[tokio::test]
    async fn a_blocked_reply_brings_one_note_and_none_for_the_turn_it_starts() {
        let (scratch, store, _runtime, head, _epoch) = fixture();
        let mut reading = store
            .runner_head_observation(&head.binding.agent_id)
            .unwrap();
        start(&head, &mut reading, "first");
        for _ in 0..2 {
            blocked(&head, &mut reading, "first");
        }
        let note = note_for(&store, &head, "first").unwrap();
        assert_eq!(note.notice.content, Content::text(NOTE));
        // A restart in between reads the saved observation.
        reading = store
            .runner_head_observation(&head.binding.agent_id)
            .unwrap();
        delivered(&scratch);
        start(&head, &mut reading, "from-note");
        blocked(&head, &mut reading, "from-note");
        assert!(note_for(&store, &head, "from-note").is_none());
        // Another turn in between starts anew.
        start(&head, &mut reading, "finished");
        start(&head, &mut reading, "later");
        blocked(&head, &mut reading, "later");
        assert!(note_for(&store, &head, "later").is_some());
    }

    #[tokio::test]
    async fn another_turn_withdraws_the_note_and_may_bring_its_own() {
        let (_scratch, store, _runtime, head, _epoch) = fixture();
        let mut reading = store
            .runner_head_observation(&head.binding.agent_id)
            .unwrap();
        start(&head, &mut reading, "first");
        blocked(&head, &mut reading, "first");
        // A person writes before the note went out.
        start(&head, &mut reading, "theirs");
        assert_eq!(
            note_for(&store, &head, "first").unwrap().state,
            ItemState::Retired
        );
        assert_eq!(reading.safety_note, None);
        blocked(&head, &mut reading, "theirs");
        assert!(note_for(&store, &head, "theirs").is_some());
    }

    #[tokio::test]
    async fn other_ends_and_late_reports_bring_no_note() {
        let (_scratch, store, _runtime, head, _epoch) = fixture();
        let mut reading = store
            .runner_head_observation(&head.binding.agent_id)
            .unwrap();
        start(&head, &mut reading, "run");
        for (state, error) in [
            ("completed", None),
            ("cancelled", Some(json!({"provider_code":"content_filter"}))),
            (
                "error",
                Some(
                    json!({"class":"permanent", "provider_code":"provider_error",
                "message":"blocked by the safety filter"}),
                ),
            ),
        ] {
            head.safety_filter_ended(&mut reading, "run", state, error.as_ref(), 100)
                .unwrap();
        }
        blocked(&head, &mut reading, "an-older-run");
        assert_eq!(reading.safety_note, None);
        assert!(note_for(&store, &head, "run").is_none());
        assert!(note_for(&store, &head, "an-older-run").is_none());
    }
}
