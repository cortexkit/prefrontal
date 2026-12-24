use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use cortexkit_bus_trait::{BusResult, StreamCursor, StreamDelivery};

/// The declared filters for one reader, independent of the delivery inbox.
#[derive(Clone)]
pub struct SubjectFilter {
    reader: String,
    filters: Vec<String>,
    last_drop_logged: Arc<Mutex<Option<Instant>>>,
}

impl SubjectFilter {
    pub fn new(reader: impl Into<String>, filters: Vec<String>) -> Self {
        Self {
            reader: reader.into(),
            filters,
            last_drop_logged: Arc::default(),
        }
    }

    pub fn for_consumer(spec: &cortexkit_bus_naming::ConsumerSpec) -> Self {
        Self::new(
            format!("{}/{}", spec.stream, spec.durable),
            spec.filter_subjects.clone(),
        )
    }

    pub(crate) fn contains_exact(&self, subject: &str) -> bool {
        self.filters.iter().any(|filter| filter == subject)
    }

    pub fn check_cursor<C: StreamCursor>(self, cursor: C) -> CheckedCursor<C> {
        CheckedCursor {
            subjects: self,
            cursor,
        }
    }

    /// Call before dispatch. The caller must ACK a rejected pull delivery.
    pub fn accepts(&self, subject: &str) -> bool {
        if self.filters.iter().any(|filter| matches(filter, subject)) {
            return true;
        }
        let now = Instant::now();
        let log = {
            let mut last = self.last_drop_logged.lock().unwrap();
            let log = last
                .is_none_or(|last| now.saturating_duration_since(last) >= Duration::from_secs(60));
            if log {
                *last = Some(now);
            }
            log
        };
        if log {
            tracing::warn!(
                reader = %self.reader,
                %subject,
                "bus message outside this reader's subscribed subjects was acked and dropped unread; at most one such line per reader per minute"
            );
        }
        false
    }
}

/// Guards dispatch for cursors that expose only decoded delivery metadata.
pub struct CheckedCursor<C> {
    subjects: SubjectFilter,
    cursor: C,
}

#[async_trait]
impl<C: StreamCursor> StreamCursor for CheckedCursor<C> {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        let Some(delivery) = self.cursor.next().await? else {
            return Ok(None);
        };
        if !self.subjects.accepts(&delivery.message.subject) {
            self.cursor.ack().await?;
            return Ok(None);
        }
        Ok(Some(delivery))
    }

    async fn ack(&mut self) -> BusResult<()> {
        self.cursor.ack().await
    }

    async fn nak(&mut self, delay: Duration) -> BusResult<()> {
        self.cursor.nak(delay).await
    }

    async fn term(&mut self, reason: Option<&str>) -> BusResult<()> {
        self.cursor.term(reason).await
    }

    async fn in_progress(&mut self) -> BusResult<()> {
        self.cursor.in_progress().await
    }
}

fn matches(filter: &str, subject: &str) -> bool {
    if subject.split('.').any(|token| {
        token.is_empty()
            || token.contains(['*', '>'])
            || token.bytes().any(|b| b.is_ascii_whitespace())
    }) {
        return false;
    }
    let mut subject = subject.split('.');
    let mut filter = filter.split('.').peekable();
    while let Some(token) = filter.next() {
        let Some(actual) = subject.next() else {
            return false;
        };
        match token {
            ">" => return filter.peek().is_none(),
            "*" => (),
            _ if token == actual => (),
            _ => return false,
        }
    }
    subject.next().is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bus_subject_filter_matches_full_tokens_and_nonempty_tail() {
        let filter = SubjectFilter::new(
            "reader",
            vec!["ck.box.room.*.post".into(), "ck.box.event.broca.>".into()],
        );
        for subject in [
            "ck.box.room.r.post",
            "ck.box.event.broca.started",
            "ck.box.event.broca.step.started.v1",
        ] {
            assert!(filter.accepts(subject), "{subject}");
        }
        for subject in [
            "ck.other.room.r.post",
            "ck.box.room.post",
            "ck.box.room.r.extra.post",
            "ck.box.room.r.post.extra",
            "ck.box.room..post",
            "ck.box.room.*.post",
            "ck.box.event.broca",
            "ck.box.event.broca.",
            "ck.box.event.broca.valid..invalid",
            "ck.box.event.broca .started",
        ] {
            assert!(!filter.accepts(subject), "{subject}");
        }
        assert!(!matches("ck.>.post", "ck.box.post"));
    }
}
