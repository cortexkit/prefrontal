//! What a person reads in the chat's command list. Reasons and outcomes travel as codes; the
//! apps have the words for them.

pub(super) const STOP_TITLE: &str = "Stop everything";
pub(super) const STOP_SUMMARY: &str =
    "Ends the reply and stops what this chat started: workers, sidekicks, reviews, campaigns and running commands.";
pub(super) const STOP_EFFECT: &str =
    "Ends the reply and stops everything this chat started. What is already done stays done.";
pub(super) const REPLIES: &str = "Replies being written";
/// Followed by the state "Paused" or "Unavailable".
pub(super) const REPLY: &str = "The reply";
pub(super) const WORKERS: &str = "Workers";
pub(super) const SIDEKICKS: &str = "Sidekicks";
pub(super) const REVIEWS: &str = "Reviews";
pub(super) const CAMPAIGNS: &str = "Campaigns";
pub(super) const STOPPED: &str = "Stopped";
pub(super) const PAUSED: &str = "Paused, can go on later";
pub(super) const COULD_NOT_STOP: &str = "May still be running";
pub(super) const PROVIDERS_UNKNOWN: &str = "Modules that didn't answer";
pub(super) const ITEMS_NOT_SHOWN: &str = "More, not listed";

pub(super) const DND_TITLE: &str = "Do not disturb";
pub(super) const DND_SUMMARY: &str =
    "Only you get through to this Fonso. What others send waits, also from its own workers.";
pub(super) const UNTIL: &str = "How long";
pub(super) const ONE_HOUR: &str = "One hour";
pub(super) const MORNING: &str = "Until 8:00 in the morning";
pub(super) const UNTIL_OFF: &str = "Until you turn it off";
pub(super) const OFF: &str = "Turn it off";
/// Followed by a length, such as "about 25 minutes".
pub(super) const DND_REMAINING: &str = "On now, ends in";
pub(super) const DND_HOUR: &str =
    "For one hour, only you get through to this Fonso. What others send arrives afterwards.";
pub(super) const DND_MORNING: &str =
    "Until 8:00 in the morning, only you get through to this Fonso. What others send arrives then.";
pub(super) const DND_UNTIL_OFF: &str =
    "Only you get through to this Fonso until you turn it off. What others send arrives then.";
pub(super) const DND_OFF: &str = "What waited for this Fonso arrives now.";

pub(super) const CALLER_NOT_ADMITTED: &str = "Only Chat Views may call these commands.";
pub(super) const UNKNOWN_COMMAND: &str = "There is no command with this id.";
pub(super) const UNKNOWN_SUBJECT: &str = "This isn't the current chat of a Fonso on this computer.";
pub(super) const UNAVAILABLE: &str =
    "Agent Coordination can't do this right now. Try again in a moment.";
