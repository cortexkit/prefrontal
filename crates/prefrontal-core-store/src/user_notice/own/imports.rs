use super::*;

fn again(again: bool) -> &'static str {
    if again {
        "yes"
    } else {
        "no"
    }
}

fn long_chats() -> Line {
    Line::new(
        "A long chat can take a few minutes to show all its messages.",
        p::import_long_chats(),
    )
}

fn projects_failed(projects: u64) -> Vec<Line> {
    let english = match projects {
        0 => return Vec::new(),
        1 => "The memories and notes of one project couldn’t be brought over.".into(),
        _ => format!(
            "The memories and notes of {} projects couldn’t be brought over.",
            forms::count(projects)
        ),
    };
    vec![Line::new(english, p::import_projects_failed(projects))]
}

fn see_why(retry: bool) -> Line {
    let english = if retry {
        "See in the import why, and try again there."
    } else {
        "See in the import why."
    };
    Line::new(english, p::import_see_why(again(retry)))
}

pub struct ImportFinished {
    pub chats: u64,
}

impl OwnNotice for ImportFinished {
    fn content(&self) -> UserNoticeContent {
        let chats = self.chats;
        let title = match chats {
            0 => "The memories and notes of your projects are here.".into(),
            1 => "The chat is here.".into(),
            _ => format!("All {} chats are here.", forms::count(chats)),
        };
        let more = if chats == 0 {
            Line::new(
                "Every Fonso of these projects can use these memories and notes.",
                p::import_finished_more(),
            )
        } else {
            long_chats()
        };
        content(
            "attention",
            Line::new(title, p::import_finished(chats)),
            Some(more),
        )
    }
}

pub struct ImportBroughtNothing {
    pub chats: u64,
    pub projects_failed: u64,
    pub retry: bool,
}

impl OwnNotice for ImportBroughtNothing {
    fn content(&self) -> UserNoticeContent {
        let chats = self.chats;
        let title = match chats {
            0 => "The memories and notes of your projects couldn’t be brought over.".into(),
            1 => "The chat couldn’t be brought over.".into(),
            _ => format!("None of the {} chats came over.", forms::count(chats)),
        };
        let more = if self.retry {
            "See in the import what stopped it, and try again."
        } else {
            "See in the import what stopped it."
        };
        let mut body = projects_failed(self.projects_failed);
        body.push(Line::new(
            more,
            p::import_brought_nothing_more(again(self.retry)),
        ));
        content(
            "attention",
            Line::new(title, p::import_brought_nothing(chats)),
            Some(Line::sentences(body)),
        )
    }
}

pub struct ImportFinishedInPart {
    pub ready: u64,
    pub chats: u64,
    pub projects_failed: u64,
    pub retry: bool,
}

impl OwnNotice for ImportFinishedInPart {
    fn content(&self) -> UserNoticeContent {
        let (ready, chats) = (self.ready, self.chats);
        let more = if self.retry {
            "See in the import what stopped the others, and try them again."
        } else {
            "See in the import what stopped the others."
        };
        let mut body = projects_failed(self.projects_failed);
        body.extend([
            Line::new(more, p::import_finished_in_part_more(again(self.retry))),
            long_chats(),
        ]);
        content(
            "attention",
            Line::new(
                format!(
                    "{} of {} chats came over.",
                    forms::count(ready),
                    forms::count(chats)
                ),
                p::import_finished_in_part(ready, chats),
            ),
            Some(Line::sentences(body)),
        )
    }
}

pub struct ImportProjectsMissing {
    pub chats: u64,
    pub projects_failed: u64,
    pub retry: bool,
}

impl OwnNotice for ImportProjectsMissing {
    fn content(&self) -> UserNoticeContent {
        let chats = self.chats;
        let title = if chats == 1 {
            "The chat is here, but not everything came along.".into()
        } else {
            format!(
                "All {} chats are here, but not everything came along.",
                forms::count(chats)
            )
        };
        let mut body = projects_failed(self.projects_failed);
        body.extend([see_why(self.retry), long_chats()]);
        content(
            "attention",
            Line::new(title, p::import_projects_missing(chats)),
            Some(Line::sentences(body)),
        )
    }
}

pub struct ImportProjectsInPart {
    pub ready: u64,
    pub projects: u64,
    pub retry: bool,
}

impl OwnNotice for ImportProjectsInPart {
    fn content(&self) -> UserNoticeContent {
        let (ready, projects) = (self.ready, self.projects);
        content(
            "attention",
            Line::new(
                format!(
                    "The memories and notes of {} of {} projects came over.",
                    forms::count(ready),
                    forms::count(projects)
                ),
                p::import_projects_in_part(ready, projects),
            ),
            Some(see_why(self.retry)),
        )
    }
}
