use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension};

impl AlfonsoCoreStore {
    /// Read only recorded asks to a task's parent session and still-running research requests.
    pub fn task_work_wait(
        &self,
        task: &str,
    ) -> Result<(Option<String>, Option<i64>), CoreStoreError> {
        self.with_read(|conn| {
            let reason = conn
                .query_row(
                    "SELECT CASE
                 WHEN EXISTS(SELECT 1 FROM ask_requests a
                   WHERE a.task_id=t.background_task_id AND a.recipient_kind='parent_session'
                   AND a.parent_session_id=t.parent_session_id AND a.answered_at IS NULL
                   AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL) THEN 'answer'
                  WHEN EXISTS(SELECT 1 FROM awaited_work w WHERE w.module_id='prefrontal' AND w.owner_kind='worker'
                    AND w.owner_id=t.background_task_id AND w.state='open') THEN 'research'
                 END FROM manager_task t WHERE t.background_task_id=?1",
                    params![task],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            let resumed_at = conn
                .query_row(
                    "SELECT resumed_at FROM manager_task_pause WHERE background_task_id=?1",
                    params![task],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            Ok((reason, resumed_at))
        })
    }
}
