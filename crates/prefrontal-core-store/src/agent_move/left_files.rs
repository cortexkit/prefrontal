use crate::user_notice::system::SystemNoticePrefix;
use crate::user_notice::{own::OwnNotice, UserNoticeSender};
use crate::{AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    /// Tell the person about files that a Fonso left on this computer. `id` is the move or
    /// the retired Fonso. A repeat for the same one says nothing new.
    pub fn send_left_files_notice(
        &self,
        notice: &dyn OwnNotice,
        id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let key = SystemNoticePrefix::LeftFiles.key(id);
        self.send_user_notice(
            &UserNoticeSender {
                kind: "system",
                id: "system",
                subject_agent_id: None,
            },
            Some(&key),
            || {
                let mut content = notice.content();
                content.key = Some(key.clone());
                Ok(content)
            },
            || now,
        )?
        .map(|_| ())
        .map_err(|refusal| CoreStoreError::new(refusal.to_string()))
    }
}
