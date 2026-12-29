use super::*;

/// A project lost the folder in which chats work, and no other one replaced it.
pub struct ProjectFolderGone {
    pub folder: String,
}

impl OwnNotice for ProjectFolderGone {
    fn content(&self) -> UserNoticeContent {
        let folder = clean(&self.folder, 400);
        content(
            "attention",
            Line::new("Some chats have lost their project’s folder.", p::project_folder_gone()),
            Some(Line::new(
                format!("The folder {folder} was taken out of its project, and no other folder took its place. The Fonsos and quick sessions that worked there wait. To let them go on, add this folder to the project again."),
                p::project_folder_gone_more(&folder),
            )),
        )
    }
}

/// A coding worker's checkout whose Git link still names the project's old folder.
pub struct WorkerFolderNotJoined {
    pub folder: String,
}

impl OwnNotice for WorkerFolderNotJoined {
    fn content(&self) -> UserNoticeContent {
        let folder = clean(&self.folder, 400);
        content(
            "attention",
            Line::new(
                "A coding worker’s folder isn’t connected to its moved project.",
                p::worker_folder_not_joined(),
            ),
            Some(Line::new(
                format!("All its files are still in {folder}. This is tried again every minute. To repair it yourself, open the project’s new folder in a terminal and run: git worktree repair \"{folder}\""),
                p::worker_folder_not_joined_more(&folder),
            )),
        )
    }
}
