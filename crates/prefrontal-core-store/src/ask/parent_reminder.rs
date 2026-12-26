use prefrontal_core::ask::{store::AskStoreError, AskRequest};
use rusqlite::params;

use super::{collect_asks, err};
use crate::AlfonsoCoreStore;

// Leaves out the tasks `is_task_paused` calls paused: their questions keep until the resume.
const PARENT_REMINDER_PAGE_SQL: &str = "
    SELECT * FROM ask_requests INDEXED BY ask_requests_parent_pending_idx
    WHERE recipient_kind = 'parent_session' AND answered_at IS NULL AND canceled_at IS NULL
      AND auto_proceeded_at IS NULL
      AND (?2 IS NULL OR (asked_at, request_id) > (?2, ?3))
      AND NOT EXISTS(SELECT 1 FROM manager_task_pause p
                     JOIN manager_task t ON t.background_task_id = p.background_task_id
                     WHERE p.background_task_id = ask_requests.task_id
                       AND p.resumed_at IS NULL AND t.finalized_at IS NULL)
    ORDER BY asked_at, request_id LIMIT ?1";

impl AlfonsoCoreStore {
    /// The next `limit` open questions to a parent session, oldest first and without those of
    /// paused workers. Each call goes on after the last question of the call before and starts
    /// again at the end, so questions that can't move never hide the later ones.
    pub fn next_parent_reminder_page(
        &self,
        limit: usize,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        let mut cursor = self
            .ask_reminder_cursor
            .lock()
            .map_err(|_| AskStoreError("ask reminder cursor poisoned".into()))?;
        let mut asks = self.parent_reminder_page(cursor.as_ref(), limit)?;
        if asks.is_empty() && cursor.is_some() {
            asks = self.parent_reminder_page(None, limit)?;
        }
        *cursor = asks
            .last()
            .filter(|_| asks.len() >= limit)
            .map(|ask| (ask.asked_at, ask.request_id.clone()));
        Ok(asks)
    }

    fn parent_reminder_page(
        &self,
        after: Option<&(i64, String)>,
        limit: usize,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|conn| {
            collect_asks(
                conn,
                PARENT_REMINDER_PAGE_SQL,
                params![
                    limit as i64,
                    after.map(|(at, _)| at),
                    after.map(|(_, id)| id)
                ],
            )
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use crate::ask::tests::{fresh_store, refs_input};
    use crate::AlfonsoCoreStore;
    use prefrontal_core::ask::{store::AskStore, AskRecipientKind};
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

    fn ask(store: &AlfonsoCoreStore, id: &str, asked_at: i64, task: Option<&str>) {
        let mut input = refs_input(id);
        input.recipient_kind = AskRecipientKind::ParentSession;
        input.parent_session_id = Some("head".into());
        input.task_id = task.map(str::to_owned);
        input.asked_at = Some(asked_at);
        store.record(&input).unwrap();
    }

    fn page(store: &AlfonsoCoreStore, limit: usize) -> Vec<String> {
        store
            .next_parent_reminder_page(limit)
            .unwrap()
            .into_iter()
            .map(|ask| ask.request_id)
            .collect()
    }

    #[test]
    fn parent_reminder_pages_go_on_after_the_last_question_and_wrap() {
        let store = fresh_store("parent-reminder-pages");
        // Two questions of the same moment are told apart by their ids.
        for (id, at) in [("c", 1), ("a", 2), ("b", 2), ("d", 3)] {
            ask(&store, id, at, None);
        }
        assert_eq!(page(&store, 2), ["c", "a"]);
        // The place in the order survives the question it was taken from.
        store
            .mark_pending_canceled_by_request_id("a", 9)
            .unwrap()
            .unwrap();
        assert_eq!(page(&store, 2), ["b", "d"]);
        assert_eq!(page(&store, 2), ["c", "b"], "starts again at the end");
        assert_eq!(page(&store, 2), ["d"]);
        assert_eq!(page(&store, 2), ["c", "b"]);
    }

    #[test]
    fn a_reminder_page_leaves_out_the_questions_of_paused_workers() {
        let store = fresh_store("parent-reminder-paused");
        for n in 0..4 {
            let task = format!("bg_paused_{n}");
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: task.clone(),
                        parent_session_id: Some("head".into()),
                        task_state: Some("running".into()),
                        status_snapshot: "running".into(),
                        ..Default::default()
                    },
                    1,
                )
                .unwrap();
            ask(&store, &format!("paused-{n}"), 1, Some(&task));
            assert!(store
                .record_task_pause(&task, "head", "hold", None, 2)
                .unwrap());
        }
        ask(&store, "open", 5, None);
        #[cfg(feature = "test-support")]
        let before = AlfonsoCoreStore::ask_body_reads_for_test();
        assert_eq!(page(&store, 2), ["open"]);
        #[cfg(feature = "test-support")]
        assert_eq!(AlfonsoCoreStore::ask_body_reads_for_test() - before, 1);
    }
}
