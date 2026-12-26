use std::path::Path;

use crate::user_notice::system::SystemNoticePrefix;
use crate::user_notice::{UserNoticeContent, UserNoticeSender};
use crate::{AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    /// Tell the person that a Fonso went to another computer without the files in `folder`.
    /// A repeat for the same move says nothing new.
    pub fn send_left_files_notice(
        &self,
        name: &str,
        folder: &Path,
        cut: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let key = SystemNoticePrefix::LeftFiles.key(cut);
        self.send_user_notice(
            &UserNoticeSender {
                kind: "system",
                id: "system",
                subject_agent_id: None,
            },
            Some(&key),
            || {
                Ok(UserNoticeContent {
                    title: format!("{name}'s files stayed on this computer"),
                    body: Some(format!(
                        "{name} moved, but the files that it made for itself didn't. They are still here, in {}. Copy the ones that it needs to the other computer: ask {name} there which folder it works in.",
                        folder.display()
                    )),
                    severity: "attention".into(),
                    key: Some(key.clone()),
                    attachments: None,
                })
            },
            || now,
        )?
        .map(|_| ())
        .map_err(|refusal| CoreStoreError::new(refusal.to_string()))
    }
}
