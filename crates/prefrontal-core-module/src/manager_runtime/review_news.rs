use std::{future, sync::Arc, time::Duration};

use prefrontal_core::ask::{store::AskStore, types::AskRequest};
use prefrontal_core_store::{
    presence_delivery::AskPresenceTarget, CoreStoreError, PendingReviewNews,
};

use super::{now_ms, ManagerRuntime};

struct PhoneReviewNotice {
    ask: AskRequest,
    seq: i64,
    at: i64,
    text: String,
}

impl ManagerRuntime {
    #[cfg(feature = "test-support")]
    pub async fn drive_ask_review_news_for_test(&self, now: i64) -> Result<(), CoreStoreError> {
        if let Some(news) = self
            .store
            .next_ask_review_news()?
            .filter(|news| news.due_ms <= now)
        {
            if let Some(notice) = self.decide_ask_review_news(&news, now).await? {
                self.send_phone_review_notice(notice).await;
            }
        }
        Ok(())
    }

    pub(super) async fn serve_ask_review_news(self: Arc<Self>) {
        let changed = self.store.change_feed().subscribe(Some(&[
            "ask_review_news",
            "agent_move_freeze",
            "agent_move_kept",
        ]));
        let wake = Arc::new(tokio::sync::Notify::new());
        let notify = Arc::clone(&wake);
        changed.set_waker(Arc::new(move || notify.notify_one()));
        let mut phones = tokio::task::JoinSet::new();
        loop {
            changed.take();
            while phones.try_join_next().is_some() {}
            let now = now_ms();
            let next = match self.store.next_ask_review_news() {
                Ok(next) => next,
                Err(error) => {
                    tracing::warn!(%error, "Cannot read the next ask review notice");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            if let Some(news) = next.as_ref().filter(|news| news.due_ms <= now) {
                match self
                    .run_cadence_pass("ask_review_news", self.decide_ask_review_news(news, now))
                    .await
                {
                    Some(Ok(Some(notice))) => {
                        let runtime = Arc::clone(&self);
                        phones.spawn(async move { runtime.send_phone_review_notice(notice).await });
                    }
                    Some(Ok(None)) => {}
                    Some(Err(error)) => {
                        tracing::warn!(%error, ask = news.request_id, "Cannot record ask review notice");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    None => tokio::time::sleep(Duration::from_secs(1)).await,
                }
                continue;
            }
            let deadline = async {
                if let Some(news) = next {
                    tokio::time::sleep(Duration::from_millis(
                        news.due_ms.saturating_sub(now) as u64
                    ))
                    .await;
                } else {
                    future::pending::<()>().await;
                }
            };
            // A commit wakes this sleep when news moves a deadline or an
            // interrupted Fonso move releases a question back to this store.
            tokio::select! {
                _ = wake.notified() => {},
                _ = deadline => {},
                _ = phones.join_next(), if !phones.is_empty() => {},
            }
        }
    }

    async fn decide_ask_review_news(
        &self,
        news: &PendingReviewNews,
        now: i64,
    ) -> Result<Option<PhoneReviewNotice>, CoreStoreError> {
        if !self.store.ask_review_news_eligible(news, now)? {
            self.store.finish_ask_review_news(news, now, None)?;
            return Ok(None);
        }
        let id = &news.request_id;
        let ask = self
            .store
            .get(id)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        let agent = self.store.ask_presence_agent(id)?.unwrap_or_default();
        let (deliver, _) = self.read_push_presence(id, "ask", &agent, now).await;
        let seq = self.store.finish_ask_review_news(
            news,
            now,
            Some((&agent, crate::presence::delivery_name(deliver))),
        )?;
        let (Some(seq), Some(ask), cortexkit_presence::Deliver::Phone) = (seq, ask, deliver) else {
            return Ok(None);
        };
        let name = self
            .push_agent_attribution(&agent)
            .or_else(|| self.ask_push_attribution(&ask))
            .map_or_else(
                || "Your Fonso".to_owned(),
                |attribution| attribution.agent_name,
            );
        let text = match (news.replied(), news.changed()) {
            (true, true) => format!("{name} answered your notes and changed the document."),
            (true, false) => format!("{name} answered your notes."),
            (false, _) => format!("{name} changed the document."),
        };
        Ok(Some(PhoneReviewNotice {
            ask,
            seq,
            at: now,
            text,
        }))
    }

    async fn send_phone_review_notice(&self, notice: PhoneReviewNotice) {
        let key = format!("ask_review_news:{}:{}", notice.ask.request_id, notice.seq);
        self.push_ask_with_key(
            &notice.ask,
            crate::push_sender::PushKind::ThreadUpdate,
            notice.at,
            now_ms(),
            Some(&key),
            None,
            Some(&notice.text),
            Some(&AskPresenceTarget::ReviewNotice(notice.seq)),
        )
        .await;
    }

    /// Tell the user's apps that the agent replied on a review: one push per
    /// review, collapsed under the review id, naming the agent, the file and
    /// how many notes have a reply from the agent waiting. Never the text.
    pub async fn push_review_replies(&self, review_id: &str, now: i64) {
        let review = match self.store.review_get(review_id) {
            Ok(Some(review)) => review,
            Ok(None) => return,
            Err(error) => {
                eprintln!("[push] review {review_id} read failed: {error}");
                return;
            }
        };
        let replied = crate::reviews::notes_with_agent_reply_waiting(&review);
        if replied == 0 {
            return;
        }
        let attribution = self.push_agent_attribution(&review.agent_id);
        let prepared = self
            .push_sender
            .prepare_review_reply(
                review_id,
                now,
                now,
                attribution.as_ref(),
                &crate::reviews::subject_name(&review),
                replied,
            )
            .await;
        for result in self
            .push_sender
            .deliver(prepared, now, &std::collections::HashSet::new())
            .await
        {
            if result.apns_status != "200" {
                eprintln!(
                    "[push] review {review_id} reply push to {}: {}",
                    result.device, result.apns_status
                );
            }
        }
    }
}
