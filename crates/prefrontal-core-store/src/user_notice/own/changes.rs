use super::*;

pub struct ChangeStuck {
    pub fonso: Thing,
    pub to: Thing,
}

impl OwnNotice for ChangeStuck {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let to = self.to.name();
        content(
            "attention",
            Line::new(
                format!("{name}’s change to {to} stopped halfway."),
                p::change_stuck(&self.fonso, &self.to),
            ),
            Some(Line::new(
                format!("Its messages wait until the change is finished. Open {name}’s page to see why it stopped, and try again there."),
                p::change_stuck_more(&self.fonso),
            )),
        )
    }
}

pub struct ChangeWaits {
    pub fonso: Thing,
    pub to: Thing,
}

impl OwnNotice for ChangeWaits {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let to = self.to.name();
        content(
            "attention",
            Line::new(
                format!("{to} isn’t ready for {name} yet."),
                p::change_waits(&self.fonso, &self.to),
            ),
            Some(Line::new(
                format!("The chat is saved, and the change goes on by itself as soon as {to} answers. You don’t have to do anything."),
                p::change_waits_more(&self.to),
            )),
        )
    }
}

pub struct ChangeGivenUp {
    pub fonso: Thing,
    pub from: Thing,
    pub to: Thing,
    pub reason: ChangeStop,
}

pub enum ChangeStop {
    Stalled(ChangeStep),
    TurnPaused(ChangePause),
    TurnTooLong,
    PartFailed { module: Thing, how: PartFailure },
    NotPossible(ChangeWhy),
}

#[derive(Clone, Copy)]
pub enum ChangeStep {
    Summary,
    Check,
    Saving,
}

#[derive(Clone, Copy)]
pub enum ChangePause {
    Limit,
    Spending,
    SignIn,
    Other,
}

#[derive(Clone, Copy)]
pub enum PartFailure {
    Refused,
    Silent,
    NotUnderstood,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeWhy {
    UnknownChat,
    MemoryMoving,
    MemoryMoved,
    Busy,
    NeedsAnAnswer,
    MemoryBehind,
    SummariesOff,
    OtherChangeOpen,
    NoCut,
    NoHistory,
    MemoryNotReady,
    MemoryRefused,
    OlderMessagesDiffer,
    OlderMessagesNotSaved,
    OlderMessagesNotRead,
    NotEnoughSpace,
    MemoryLeftBehind,
    SpendingLimit,
    Other,
}

impl ChangeWhy {
    fn explanation(self, from: &str, to: &str) -> (&'static str, String) {
        let (code, english) = match self {
            Self::UnknownChat => ("unknown_chat", "Context and Memory Manager doesn’t know the Fonso’s chat, so its memory can’t come along."),
            Self::MemoryMoving => ("memory_moving", "The Fonso’s memory is already being moved."),
            Self::MemoryMoved => ("memory_moved", "The Fonso’s memory was already moved somewhere else."),
            Self::Busy => ("busy", "The Fonso’s chat was busy with another job. Try again later."),
            Self::NeedsAnAnswer => ("needs_an_answer", "The Fonso has to answer once in its chat before its memory can come along. Send it a message, then try again."),
            Self::MemoryBehind => ("memory_behind", "The Fonso’s newest messages aren’t in its memory yet. Try again in a few minutes."),
            Self::SummariesOff => ("summaries_off", "Summaries are off for the Fonso’s chat, so its memory can’t come along."),
            Self::OtherChangeOpen => ("other_change_open", "Another change of the Fonso’s chat is already open."),
            Self::NoCut => ("no_cut", "The Fonso’s history can’t be split safely right now. Try again after its next answer."),
            Self::NoHistory => ("no_history", "The Fonso’s chat has no history yet, so there’s nothing to take along."),
            Self::MemoryNotReady => ("memory_not_ready", "The Fonso’s memory wasn’t ready within 15 minutes. Try again later."),
            Self::MemoryRefused => ("memory_refused", "Context and Memory Manager found something in the Fonso’s memory that can’t come along yet."),
            Self::OlderMessagesDiffer => ("older_messages_differ", "The list of the Fonso’s older messages doesn’t match the one from its last change. Trying again won’t help before an update."),
            Self::OlderMessagesNotSaved => return ("older_messages_not_saved", format!("{from} can’t save the Fonso’s older messages for {to} yet.")),
            Self::OlderMessagesNotRead => return ("older_messages_not_read", format!("{to} can’t read the Fonso’s older messages yet. Update CortexKit, then try again.")),
            Self::NotEnoughSpace => ("not_enough_space", "This computer doesn’t have enough free disk space. Free some, then try again."),
            Self::MemoryLeftBehind => return ("memory_left_behind", format!("{to} didn’t get the Fonso’s memory. Try again. If it stops there again, {from} needs an update.")),
            Self::SpendingLimit => ("spending_limit", "The Fonso’s chat needed a summary first, but a spending limit is reached. Raise the limit, or try again when it starts anew."),
            Self::Other => ("other", "Nothing moved. The Fonso’s page says more."),
        };
        (code, english.into())
    }
}

impl OwnNotice for ChangeGivenUp {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let from = self.from.name();
        let to = self.to.name();
        let body = match &self.reason {
            ChangeStop::Stalled(step) => {
                let (code, sentence) = match step {
                    ChangeStep::Summary => ("summary", "The summary of its history made no progress for an hour"),
                    ChangeStep::Check => ("check", "The check of its memory didn’t finish within an hour"),
                    ChangeStep::Saving => ("saving", "Saving its older messages made no progress for an hour"),
                };
                Line::new(
                    format!("{sentence}, so the change to {to} was given up. Try again later."),
                    p::change_stalled(code, &self.to),
                )
            }
            ChangeStop::TurnPaused(why) => {
                let (code, state, action) = match why {
                    ChangePause::Limit => ("limit", "waits until the limit of its model’s account resets", "Stop that answer"),
                    ChangePause::Spending => ("spending", "waits for your decision about a spending limit", "Decide or stop the answer"),
                    ChangePause::SignIn => ("sign_in", "waits until you sign in to its model’s account again", "Sign in or stop the answer"),
                    ChangePause::Other => ("other", "is paused", "Stop that answer"),
                };
                Line::new(
                    format!("Its answer {state}, and a change can only begin after an answer. {action}, then try again."),
                    p::change_turn_paused(code),
                )
            }
            ChangeStop::TurnTooLong => Line::new(
                format!("It was still answering after 15 minutes, so the change to {to} was given up. Try again when it has answered."),
                p::change_turn_too_long(&self.to),
            ),
            ChangeStop::PartFailed { module, how } => {
                let name = module.name();
                let (code, english) = match how {
                    PartFailure::Refused => ("refused", format!("{name} refused a step of the change to {to}, so nothing moved.")),
                    PartFailure::Silent => ("silent", format!("{name} gave no answer for ten minutes, so the change to {to} was given up and nothing moved.")),
                    PartFailure::NotUnderstood => ("not_understood", format!("{name} gave an answer that this version of CortexKit can’t read, so the change to {to} was given up and nothing moved.")),
                };
                Line::new(english, p::change_part_failed(module, code, &self.to))
            }
            ChangeStop::NotPossible(why) => {
                let (code, english) = why.explanation(from, to);
                Line::new(
                    format!("The change from {from} to {to} was given up. {english}"),
                    p::change_not_possible(code, &self.from, &self.to),
                )
            }
        };
        content(
            "attention",
            Line::new(
                format!("{name} stays on {from}."),
                p::change_given_up(&self.fonso, &self.from),
            ),
            Some(body),
        )
    }
}
