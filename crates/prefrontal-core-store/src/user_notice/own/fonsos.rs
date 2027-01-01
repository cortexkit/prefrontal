use super::*;

/// CortexKit went back to an older state, and the Fonso's newest chat is another one
/// than the store names.
pub struct FonsoNewestChat {
    pub fonso: Thing,
    pub state: &'static str,
}

impl OwnNotice for FonsoNewestChat {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let (title, body) = match self.state {
            "goes_on" => (
                format!("{name} goes on in its newest chat."),
                format!("After CortexKit went back to an older state, it knew only an older chat of {name}. It has found the newest one, and {name} works there now."),
            ),
            "not_yet" => (
                format!("{name} can’t go on in its newest chat yet."),
                format!("After CortexKit went back to an older state, {name} has to change over to its newest chat, and the program that runs that chat doesn’t accept the change yet. Its messages wait, and CortexKit keeps trying."),
            ),
            "not_found" => (
                format!("{name}’s newest chat can’t be found."),
                format!("After CortexKit went back to an older state, it knows only an older chat of {name}, which has ended. Its messages wait, and CortexKit looks again every hour. If {name} worked on another of your computers, start that computer."),
            ),
            "not_known" => (
                format!("{name} can’t go on yet."),
                format!("CortexKit went back to an older state, so it first has to find out which chat of {name} is the newest. The program that knows it doesn’t answer yet. The messages for {name} wait, and CortexKit keeps asking."),
            ),
            _ => (
                format!("{name} stays in its current chat."),
                format!("You chose the newer chat, but it isn’t there any more. {name} goes on in its current chat."),
            ),
        };
        content(
            if self.state == "goes_on" {
                "info"
            } else {
                "attention"
            },
            Line::new(title, p::fonso_newest_chat(&self.fonso, self.state)),
            Some(Line::new(
                body,
                p::fonso_newest_chat_more(&self.fonso, self.state),
            )),
        )
    }
}

pub struct FonsoChatMissing {
    pub fonso: Thing,
}

impl OwnNotice for FonsoChatMissing {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        content(
            "attention",
            Line::new(format!("{name}’s chat isn’t in the backup."), p::fonso_chat_missing(&self.fonso)),
            Some(Line::new(
                "Its board, tasks and messages are here, but it can’t answer without its chat. Bring back another backup that has the chat, or hire a new Fonso for its work.",
                p::fonso_chat_missing_more(),
            )),
        )
    }
}

pub struct FonsoWaitsForAnswer {
    pub fonso: Thing,
    pub waited: u64,
    pub question: String,
}

impl OwnNotice for FonsoWaitsForAnswer {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let ms = whole_minutes(self.waited);
        let waited = forms::span(ms);
        content(
            "attention",
            Line::new(
                format!("{name} has waited {waited} for your answer."),
                p::fonso_waits_for_answer(&self.fonso, ms),
            ),
            Some(Line::new(&self.question, Text::AsWritten)),
        )
    }
}

/// The persona of a Fonso isn't installed here any more, for example because its computer
/// joined others that don't have it.
pub struct FonsoPersonaMissing {
    pub fonso: Thing,
}

impl OwnNotice for FonsoPersonaMissing {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        content(
            "attention",
            Line::new(
                format!("{name}’s persona isn’t installed on this computer any more."),
                p::fonso_persona_missing(&self.fonso),
            ),
            Some(Line::new(
                format!("{name} goes on with the instructions and tools that it has. To change something about it, install the persona again from the Catalog, or choose another one on {name}’s page."),
                p::fonso_persona_missing_more(&self.fonso),
            )),
        )
    }
}

/// A retired Fonso's files in its private folder on this computer.
pub struct FonsoFilesKept {
    pub fonso: Thing,
    pub folder: String,
}

impl OwnNotice for FonsoFilesKept {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let folder = clean(&self.folder, 400);
        content(
            "info",
            Line::new(
                format!("{name}’s own files are still on this computer."),
                p::fonso_files_kept(&self.fonso),
            ),
            Some(Line::new(
                format!("{name} is retired, but its files aren’t deleted. They are in {folder}. Copy what you want to keep. Then you can delete the folder."),
                p::fonso_files_kept_more(&self.fonso, &folder),
            )),
        )
    }
}

pub struct FonsoFilesStayed {
    pub fonso: Thing,
    pub folder: String,
}

impl OwnNotice for FonsoFilesStayed {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let folder = clean(&self.folder, 400);
        content("attention", Line::new(format!("{name}’s own files stayed on this computer."), p::fonso_files_stayed(&self.fonso)),
            Some(Line::new(format!("They are in {folder}. Copy the ones that it needs to its new computer, and ask {name} there which folder it works in."), p::fonso_files_stayed_more(&self.fonso, &folder))))
    }
}

pub struct FonsoFilesNotCarried {
    pub fonso: Thing,
    pub folder: Option<String>,
    pub archive: bool,
    pub omissions: Option<crate::agent_move::FileOmissions>,
}

impl OwnNotice for FonsoFilesNotCarried {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let folder = self.folder.as_deref().map(|folder| clean(folder, 400));
        let title = match (&folder, self.archive, &self.omissions) {
            (_, true, None) => Line::new(
                format!("{name}’s own files aren’t in the archive."),
                p::fonso_files_not_archived(&self.fonso, "all"),
            ),
            (_, true, Some(_)) => Line::new(
                format!("Some of {name}’s own files aren’t in the archive."),
                p::fonso_files_not_archived(&self.fonso, "some"),
            ),
            (Some(_), false, _) => Line::new(
                format!("Some of {name}’s own files stayed on this computer."),
                p::fonso_files_stayed_some(&self.fonso),
            ),
            (None, false, _) => Line::new(
                format!("Some of {name}’s own files couldn’t be written on this computer."),
                p::fonso_files_not_written(&self.fonso),
            ),
        };
        let left_out = self.omissions.as_ref().map(|omissions| {
            let mut files = omissions
                .names
                .iter()
                .map(|name| clean(name, 120))
                .collect::<Vec<_>>()
                .join(", ");
            if omissions.count > omissions.names.len() {
                files.push_str(", …");
            }
            let count = omissions.count as u64;
            let text = if count == 1 {
                format!("Left out: {files}")
            } else {
                format!("{count} files were left out: {files}")
            };
            (count, files, text)
        });
        let more = match (left_out, folder) {
            (Some((count, files, text)), Some(folder)) => Line::new(
                format!("All the files are still in {folder}. {text}"),
                p::fonso_files_left_more(count, &files, &folder),
            ),
            (Some((count, files, text)), None) => Line::new(
                format!("All the files are still on the computer that {name} came from. {text}"),
                p::fonso_files_not_written_more(count, &files, &self.fonso),
            ),
            (None, folder) => {
                let folder = folder.unwrap_or_default();
                Line::new(
                    format!("The files are still in {folder}. Archiving doesn’t delete them."),
                    p::fonso_files_not_archived_more(&folder),
                )
            }
        };
        content("attention", title, Some(more))
    }
}

pub struct MoveUnconfirmed {
    pub fonso: Thing,
    pub to: Option<Thing>,
}

impl OwnNotice for MoveUnconfirmed {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let to = self.to.as_ref().map_or("another computer", Thing::name);
        content("attention", Line::new(format!("{name}’s move to {to} hasn’t finished."), p::move_unconfirmed(&self.fonso, self.to.as_ref())),
            Some(Line::new("It runs there, but that computer hasn’t confirmed yet that it has all the data. The copy here stays as it is.", p::move_unconfirmed_more())))
    }
}

pub struct FonsoWaitsForModule {
    pub fonso: Thing,
    pub module: Thing,
}

impl OwnNotice for FonsoWaitsForModule {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let module = self.module.name();
        content(
            "attention",
            Line::new(
                format!("{name} waits for {module}, which you haven’t allowed in its chats."),
                p::fonso_waits_for_module(&self.fonso, &self.module),
            ),
            Some(Line::new(
                format!("Allow it there, or give {name} another persona."),
                p::fonso_waits_for_module_more(&self.fonso),
            )),
        )
    }
}

pub struct FonsoTurnsFail<'a> {
    pub fonso: Thing,
    pub count: u64,
    pub since: u64,
    pub now: i64,
    pub reason: TurnFailure<'a>,
}

#[derive(Clone, Copy)]
pub enum TurnFailure<'a> {
    Program {
        code: &'a str,
        message: &'a str,
    },
    ContextCeiling {
        window: Option<TokenWindow>,
        diagnostic: &'a str,
    },
    Interrupted {
        code: &'a str,
        diagnostic: &'a str,
    },
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct TokenWindow {
    pub requested: u64,
    pub window: u64,
}

impl OwnNotice for FonsoTurnsFail<'_> {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let count = self.count;
        let since = moment(self.since, self.now);
        let body = Line::new(
            format!("This began at {since}. Its messages wait until a turn works again."),
            p::fonso_turns_fail_more(self.since),
        );
        let body = match self.reason {
            TurnFailure::Program { message, .. } => body.with_outside(Some(message)),
            TurnFailure::Interrupted { .. } => body,
            TurnFailure::ContextCeiling { window: Some(TokenWindow { requested, window }), .. } => Line::sentences(vec![body,
                Line::new(format!("The last request was about {} tokens, more than the {} that the model takes.", forms::count(requested), forms::count(window)), p::turn_too_long(requested, window))]),
            TurnFailure::ContextCeiling { window: None, .. } => Line::sentences(vec![body,
                Line::new("The last request was longer than the model takes.", p::turn_too_long_unknown())]),
        };
        content(
            "attention",
            Line::new(
                format!(
                    "{name} can’t answer: its last {} turns ended with an error.",
                    forms::count(count)
                ),
                p::fonso_turns_fail(&self.fonso, count),
            ),
            Some(body),
        )
    }
}

pub struct FonsoChatNotStarted<'a> {
    pub fonso: Thing,
    pub outside: Option<&'a str>,
}

impl OwnNotice for FonsoChatNotStarted<'_> {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        content("attention", Line::new(format!("{name}’s chat didn’t start."), p::fonso_chat_not_started(&self.fonso)),
            Some(Line::new("Its waiting messages are kept. The next try is within an hour, or at once when you change its model or its project folder.", p::fonso_chat_not_started_more()).with_outside(self.outside)))
    }
}

pub struct FonsoChatRefusesMessages<'a> {
    pub fonso: Thing,
    pub waiting: u64,
    pub outside: Option<&'a str>,
}

impl OwnNotice for FonsoChatRefusesMessages<'_> {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let waiting = counted_waiting(self.waiting);
        let again = if self.waiting == 1 {
            "It’s"
        } else {
            "They’re"
        };
        content("attention", Line::new(format!("{name}’s chat refuses its messages."), p::fonso_chat_refuses_messages(&self.fonso)),
            Some(Line::new(format!("{waiting}. {again} tried again when the program that runs the chat restarts, or when you change {name}’s setup."), p::fonso_chat_refuses_messages_more(&self.fonso, self.waiting)).with_outside(self.outside)))
    }
}

pub struct FonsoFolderNotApproved {
    pub fonso: Thing,
    pub waiting: u64,
}

impl OwnNotice for FonsoFolderNotApproved {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let waiting = counted_waiting(self.waiting);
        content("attention", Line::new(format!("{name} waits until you approve its folder."), p::fonso_folder_not_approved(&self.fonso)),
            Some(Line::new(format!("{waiting}. As soon as you approve the folder in its project, everything goes out."), p::fonso_folder_not_approved_more(self.waiting))))
    }
}

pub struct FonsoGetsNoMessages<'a> {
    pub fonso: Thing,
    pub waiting: u64,
    pub outside: Option<&'a str>,
}

impl OwnNotice for FonsoGetsNoMessages<'_> {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let waiting = counted_waiting(self.waiting);
        content("attention", Line::new(format!("{name} isn’t receiving messages."), p::fonso_gets_no_messages(&self.fonso)),
            Some(Line::new(format!("The program that runs its chat keeps refusing them. {waiting} and tried again."), p::fonso_gets_no_messages_more(self.waiting)).with_outside(self.outside)))
    }
}

pub struct FonsoMessagesOnHold<'a> {
    pub fonso: Thing,
    pub waiting: u64,
    pub outside: Option<&'a str>,
}

impl OwnNotice for FonsoMessagesOnHold<'_> {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let waiting = counted_waiting(self.waiting);
        content("attention", Line::new(format!("{name}’s messages are on hold."), p::fonso_messages_on_hold(&self.fonso)),
            Some(Line::new(format!("The program that runs its chat refused them, and trying again doesn’t help. {waiting}. Everything goes out once the chat is set up anew, for example when {name} changes to another program."), p::fonso_messages_on_hold_more(&self.fonso, self.waiting)).with_outside(self.outside)))
    }
}

pub struct FonsoNeedsSignIn {
    pub fonso: Thing,
    pub provider: Thing,
}

impl OwnNotice for FonsoNeedsSignIn {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let provider = self.provider.name();
        content("attention", Line::new(format!("{name} needs a sign-in."), p::fonso_needs_sign_in(&self.fonso)),
            Some(Line::new(format!("It works with {provider}, and nobody is signed in there on this computer. Sign in, or give it another model. Its messages wait until then."), p::fonso_needs_sign_in_more(&self.provider))))
    }
}

pub struct FonsoNeedsSpendingCheck(pub Thing);

impl OwnNotice for FonsoNeedsSpendingCheck {
    fn content(&self) -> UserNoticeContent {
        let name = self.0.name();
        content("attention", Line::new(format!("{name} waits for a new check of the cost."), p::fonso_needs_spending_check(&self.0)),
            Some(Line::new(format!("The approval from before doesn’t fit this work any more, so nothing was sent. Write to {name} to go on. The cost is checked again then."), p::fonso_needs_spending_check_more(&self.0))))
    }
}

pub struct FonsoChatTakesNoChanges(pub Thing);

impl OwnNotice for FonsoChatTakesNoChanges {
    fn content(&self) -> UserNoticeContent {
        let name = self.0.name();
        content("attention", Line::new(format!("New instructions and tools don’t reach {name} any more."), p::fonso_chat_takes_no_changes(&self.0)),
            Some(Line::new(format!("CortexKit changed something that is fixed when a chat begins. {name} still works as before. To bring it up to date, move it to another program: that begins a new chat and keeps its history."), p::fonso_chat_takes_no_changes_more(&self.0))))
    }
}

pub struct FonsoWithoutAccount(pub Thing);

impl OwnNotice for FonsoWithoutAccount {
    fn content(&self) -> UserNoticeContent {
        let name = self.0.name();
        content("attention", Line::new(format!("{name} can’t run, because no account for its model is free."), p::fonso_without_account(&self.0)),
            Some(Line::new("Its messages are kept and go out as soon as an account is free, or when you give it another model.", p::fonso_without_account_more())))
    }
}

pub struct FonsoRunsAgain(pub Thing);

impl OwnNotice for FonsoRunsAgain {
    fn content(&self) -> UserNoticeContent {
        let name = self.0.name();
        content(
            "info",
            Line::new(
                format!("{name} runs again, and its waiting messages are going out."),
                p::fonso_runs_again(&self.0),
            ),
            None,
        )
    }
}
