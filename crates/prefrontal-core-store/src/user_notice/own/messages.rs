use super::*;

pub struct MessageNotDelivered<'a> {
    pub fonso: Thing,
    pub to: Option<Thing>,
    pub reason: MessageFailure<'a>,
}

pub enum MessageFailure<'a> {
    Offline { waited: u64, preview: &'a str },
    File,
    TooLong,
}

impl OwnNotice for MessageNotDelivered<'_> {
    fn content(&self) -> UserNoticeContent {
        let to = self.to.as_ref();
        let name = self.fonso.name();
        let place = to.map_or("another computer", Thing::name);
        let body = match self.reason {
            MessageFailure::Offline { waited, preview } => {
                let retry_at = to.map_or("that computer", Thing::name);
                let span = forms::span(waited);
                Line::new(
                    format!("{name} lives on {place}, and that computer hasn’t been reachable for {span}. Send your message again once {retry_at} is on."),
                    p::message_not_delivered_offline(&self.fonso, to, waited),
                )
                .with_outside(Some(preview))
            }
            MessageFailure::File => Line::new(
                format!("{name} lives on {place}, and a message with a file can’t be passed on there yet. Send it in {name}’s chat in Alfonso instead."),
                p::message_not_delivered_file(&self.fonso, to),
            ),
            MessageFailure::TooLong => Line::new(
                format!("{name} lives on {place}, and your message is too long to be passed on there. Split it, or send it in {name}’s chat in Alfonso instead."),
                p::message_not_delivered_long(&self.fonso, to),
            ),
        };
        content(
            "attention",
            Line::new(
                format!("Your message didn’t reach {name}."),
                p::message_not_delivered(&self.fonso),
            ),
            Some(body),
        )
    }
}

pub struct MessageDeliveredLate {
    pub fonso: Thing,
    pub to: Option<Thing>,
}

impl OwnNotice for MessageDeliveredLate {
    fn content(&self) -> UserNoticeContent {
        let name = self.fonso.name();
        let to = self.to.as_ref().map_or("The other computer", Thing::name);
        content(
            "attention",
            Line::new(
                format!("Your message to {name} did arrive after all."),
                p::message_delivered_late(&self.fonso),
            ),
            Some(Line::new(
                format!("{to} accepted it in time, and this computer only heard of it now. Don’t send it again."),
                p::message_delivered_late_more(self.to.as_ref()),
            )),
        )
    }
}
