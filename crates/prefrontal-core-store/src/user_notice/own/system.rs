use super::*;

pub(crate) fn admission_wait(reason: &str, fonsos: &Names) -> UserNoticeContent {
    content(
        "attention",
        Line::new(
            format!(
                "{} can’t take messages on this computer right now.",
                forms::names(fonsos)
            ),
            p::fonso_admission_wait_notice(fonsos),
        ),
        Some(Line::new(
            prefrontal_core::causes::restore::admission_wait_text(reason).replace('\'', "’"),
            p::fonso_admission_wait_notice_more(reason),
        )),
    )
}

#[derive(Clone, Copy)]
pub enum ModuleGoneHow {
    Stopped,
    Removed,
}

impl ModuleGoneHow {
    fn parts(self) -> (&'static str, &'static str) {
        match self {
            Self::Stopped => ("stopped", "was turned off on"),
            Self::Removed => ("removed", "was removed from"),
        }
    }
}

pub struct ChatModuleGone {
    pub module: Thing,
    pub how: ModuleGoneHow,
}

impl OwnNotice for ChatModuleGone {
    fn content(&self) -> UserNoticeContent {
        let (choice, how) = self.how.parts();
        let name = self.module.name();
        content("attention", Line::new(format!("{name} {how} this computer."), p::chat_module_gone(&self.module, choice)),
            Some(Line::new("Your chats go on without it. What it would have checked or changed now goes to the model as it is.", p::chat_module_gone_more())))
    }
}

pub struct ChatModuleGoneNeeded {
    pub module: Thing,
    pub how: ModuleGoneHow,
    pub fonsos: Option<Names>,
}

impl OwnNotice for ChatModuleGoneNeeded {
    fn content(&self) -> UserNoticeContent {
        let (choice, how) = self.how.parts();
        let name = self.module.name();
        let need = match &self.fonsos {
            None => {
                "A Fonso needs it, and can’t use the tools that it checks until it’s back.".into()
            }
            Some(fonsos) if fonsos.total == 1 => format!(
                "{} needs it, and can’t use the tools that it checks until it’s back.",
                forms::names(fonsos)
            ),
            Some(fonsos) => format!(
                "These Fonsos need it, and can’t use the tools that it checks until it’s back: {}.",
                forms::names(fonsos)
            ),
        };
        content(
            "attention",
            Line::new(
                format!("{name} {how} this computer."),
                p::chat_module_gone_needed(&self.module, choice),
            ),
            Some(Line::new(
                format!("{need} Your other chats go on without it."),
                p::chat_module_gone_needed_more(self.fonsos.as_ref()),
            )),
        )
    }
}

pub struct FonsosReportedElsewhere;

impl OwnNotice for FonsosReportedElsewhere {
    fn content(&self) -> UserNoticeContent {
        content("attention", Line::new("Several Fonsos of this computer were reported on another one at once.", p::fonsos_reported_elsewhere()),
            Some(Line::new("That’s no normal move, so none of their chats was ended. Look at each one’s page to see where it runs. If one really moved, restart Agent Coordination after its move has finished.", p::fonsos_reported_elsewhere_more())))
    }
}

pub struct RecordsSetBack {
    pub from: u64,
    pub to: u64,
    pub now: i64,
    pub without_chat: Option<Names>,
}

impl OwnNotice for RecordsSetBack {
    fn content(&self) -> UserNoticeContent {
        let from = moment(self.from, self.now);
        let to = moment(self.to, self.now);
        let mut lines = vec![Line::new(format!("What happened between {from} and {to} is missing: messages may be lost or arrive twice, finished work may look open, and questions that you answered are open again."), p::records_set_back_more(self.from, self.to))];
        if let Some(fonsos) = &self.without_chat {
            let names = forms::names(fonsos);
            lines.push(Line::new(format!("{names} can’t answer, because they joined after that time. Retire them and hire them again."), p::fonsos_without_chat(fonsos)));
        }
        content(
            "attention",
            Line::new(
                "CortexKit’s records are from an earlier time.",
                p::records_set_back(),
            ),
            Some(Line::paragraphs(lines)),
        )
    }
}

pub struct ProgramTakesNoMessages {
    pub module: Thing,
    pub fonsos: Names,
    pub stuck: u64,
}

impl OwnNotice for ProgramTakesNoMessages {
    fn content(&self) -> UserNoticeContent {
        let name = self.module.name();
        let fonsos = forms::names(&self.fonsos);
        let ms = whole_minutes(self.stuck);
        let stuck = forms::span(ms);
        content(
            "urgent",
            Line::new(
                format!("Messages aren’t reaching {name}."),
                p::program_takes_no_messages(&self.module),
            ),
            Some(Line::new(
                format!("{fonsos} got none for {stuck}. They wait and arrive once it works again."),
                p::program_takes_no_messages_more(&self.fonsos, ms),
            )),
        )
    }
}

#[derive(Clone, Copy)]
pub enum WorkKind {
    Worker,
    Research,
    Review,
    Other,
}

pub struct WorkStuck {
    pub fonso: Thing,
    pub kind: WorkKind,
    pub stuck: u64,
}

impl OwnNotice for WorkStuck {
    fn content(&self) -> UserNoticeContent {
        let (kind, what) = match self.kind {
            WorkKind::Worker => ("worker", "A worker of"),
            WorkKind::Research => ("research", "A research task of"),
            WorkKind::Review => ("review", "A review by several models for"),
            WorkKind::Other => ("other", "Some work of"),
        };
        let name = self.fonso.name();
        let ms = whole_minutes(self.stuck);
        let stuck = forms::span(ms);
        content("attention", Line::new(format!("{what} {name} is stuck."), p::work_stuck(&self.fonso, kind)),
            Some(Line::new(format!("It made no progress for {stuck}, and {name} didn’t fix it after two alerts. Ask {name} about it."), p::work_stuck_more(&self.fonso, ms))))
    }
}

pub struct WorkWaitsForRoom {
    pub model: Thing,
    pub wait: RoomWait,
}

pub struct WorkWaitsForAnyRoom(pub RoomWait);

pub struct WorkWaitsForPaidChoice {
    pub plans: Option<Names>,
}

impl OwnNotice for WorkWaitsForPaidChoice {
    fn content(&self) -> UserNoticeContent {
        let body = self.plans.as_ref().map_or_else(
            || "The only model that could do it runs on a key, where you pay for each use. Decide on the page “Sign-ins & keys” whether Fonsos may use it. Without your yes, the work goes on waiting.".to_owned(),
            |plans| format!("The only model that could do it runs on {}, where you pay for each use. Decide on the page “Sign-ins & keys” whether Fonsos may use it. Without your yes, the work goes on waiting.", forms::names(plans)),
        );
        content(
            "attention",
            Line::new(
                "Work waits for your decision about a pay-per-use key.",
                p::work_waits_for_paid_choice(),
            ),
            Some(Line::new(
                body,
                p::work_waits_for_paid_choice_more(self.plans.as_ref()),
            )),
        )
    }
}

pub struct RoomWait {
    pub count: u64,
    pub since: u64,
    pub next: u64,
    pub now: i64,
}

impl RoomWait {
    fn english(&self) -> (String, String, String) {
        let since = moment(self.since, self.now);
        let next = moment(self.next, self.now);
        let tasks = if self.count == 1 {
            "One task has".into()
        } else {
            format!("{} tasks have", forms::count(self.count))
        };
        (tasks, since, next)
    }
}

impl OwnNotice for WorkWaitsForRoom {
    fn content(&self) -> UserNoticeContent {
        let model = self.model.name();
        let (tasks, since, next) = self.wait.english();
        content("attention", Line::new(format!("Work waits for room on {model}."), p::work_waits_for_room(&self.model)),
            Some(Line::new(format!("{tasks} waited since {since}. The next try is at {next}, and the work goes on by itself."), p::work_waits_for_room_more(self.wait.count, self.wait.since, self.wait.next))))
    }
}

impl OwnNotice for WorkWaitsForAnyRoom {
    fn content(&self) -> UserNoticeContent {
        let (tasks, since, next) = self.0.english();
        content("attention", Line::new("Work waits for room on a model.", p::work_waits_for_any_room()),
            Some(Line::new(format!("{tasks} waited since {since}, because every model that this work may use is used up or busy. The next try is at {next}, and the work goes on by itself."), p::work_waits_for_any_room_more(self.0.count, self.0.since, self.0.next))))
    }
}

#[derive(Clone, Copy)]
pub enum LimitPeriod {
    Day,
    Month,
    Other,
}

impl LimitPeriod {
    fn parts(self) -> (&'static str, &'static str) {
        match self {
            Self::Day => ("day", "a day"),
            Self::Month => ("month", "a month"),
            Self::Other => ("other", "each period"),
        }
    }
}

pub enum LimitCovers {
    Everything,
    Fonso(Option<String>),
    Project(Option<String>),
    SignIn(Option<String>),
    Other,
}

impl LimitCovers {
    fn parts(&self) -> (&'static str, Option<String>, String) {
        let clean_name = |name: &Option<String>| {
            name.as_deref()
                .map(|name| clean(name, 400))
                .filter(|n| !n.is_empty())
        };
        match self {
            Self::Everything => ("everything", None, "It counts all paid work.".into()),
            Self::Fonso(name) => {
                let name = clean_name(name);
                let text = name.as_ref().map_or_else(
                    || "It counts what one of your Fonsos spends.".into(),
                    |n| format!("It counts what the Fonso {n} spends."),
                );
                ("fonso", name, text)
            }
            Self::Project(name) => {
                let name = clean_name(name);
                let text = name.as_ref().map_or_else(
                    || "It counts what one of your projects spends.".into(),
                    |n| format!("It counts what the project {n} spends."),
                );
                ("project", name, text)
            }
            Self::SignIn(name) => {
                let name = clean_name(name);
                let text = name.as_ref().map_or_else(
                    || "It counts what is spent through one of your sign-ins.".into(),
                    |n| format!("It counts what is spent through the sign-in {n}."),
                );
                ("sign_in", name, text)
            }
            Self::Other => ("other", None, "It counts a part of your paid work.".into()),
        }
    }
}

pub struct SpendLimitFacts {
    pub limit: Money,
    pub used: Money,
    pub resets: u64,
    pub now: i64,
    pub period: LimitPeriod,
    pub covers: LimitCovers,
}

pub struct SpendLimitUsedUp(pub SpendLimitFacts);
pub struct SpendLimitTooLittleLeft(pub SpendLimitFacts);

impl OwnNotice for SpendLimitUsedUp {
    fn content(&self) -> UserNoticeContent {
        let f = &self.0;
        let (period, how_often) = f.period.parts();
        let (covers, name, scope) = f.covers.parts();
        let (limit, used, resets) = (
            forms::money(f.limit),
            forms::money(f.used),
            moment(f.resets, f.now),
        );
        content("attention", Line::new(format!("Your spending limit of {limit} {how_often} is used up."), p::spend_limit_used_up(f.limit, period)),
            Some(Line::new(format!("{scope} {used} is used or held for running work. Paid work is refused until you raise the limit or it resets ({resets})."), p::spend_limit_used_up_more(f.used, f.resets, covers, name.as_deref()))))
    }
}

impl OwnNotice for SpendLimitTooLittleLeft {
    fn content(&self) -> UserNoticeContent {
        let f = &self.0;
        let (period, how_often) = f.period.parts();
        let (covers, name, scope) = f.covers.parts();
        let left = Money {
            nanos: f.limit.nanos.saturating_sub(f.used.nanos),
            currency: f.limit.currency,
        };
        let (limit, used, resets) = (
            forms::money(f.limit),
            forms::money(f.used),
            moment(f.resets, f.now),
        );
        content("attention", Line::new(format!("Your spending limit of {limit} {how_often} may not be enough for the next step."), p::spend_limit_too_little_left(f.limit, period)),
            Some(Line::new(format!("{scope} {} is left, and {used} is used or held for running work. It goes on by itself when other work has finished, when you raise the limit, or when the limit resets ({resets}).", forms::money(left)), p::spend_limit_too_little_left_more(left, f.used, f.resets, covers, name.as_deref()))))
    }
}
