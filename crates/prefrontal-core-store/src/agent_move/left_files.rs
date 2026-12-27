use std::path::Path;

use crate::user_notice::system::SystemNoticePrefix;
use crate::user_notice::{
    own::{FonsoFilesStayed, OwnNotice, Thing},
    UserNoticeSender,
};
use crate::{AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    /// Tell the person that a Fonso went to another computer without the files in `folder`.
    /// A repeat for the same move says nothing new.
    pub fn send_left_files_notice(
        &self,
        fonso: Thing,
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
                let mut content = FonsoFilesStayed {
                    fonso,
                    folder: folder.display().to_string(),
                }
                .content();
                content.key = Some(key.clone());
                Ok(content)
            },
            || now,
        )?
        .map(|_| ())
        .map_err(|refusal| CoreStoreError::new(refusal.to_string()))
    }
}
