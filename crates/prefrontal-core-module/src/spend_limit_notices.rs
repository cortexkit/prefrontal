//! Follow budget-owner feeds and deliver still-current limit crossings locally.

use cortexkit_role_budget::SpendLimit;
use prefrontal_core_store::{
    spend_limit_notices::{SpendLimitDelivery, SpendLimitPersonNotice},
    AlfonsoCoreStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::future::Future;

mod subscription;
mod words;
pub use subscription::follow;

const EVENTS: &str = "spend.limits.events";
const SUBSCRIBE: &str = "spend.limits.subscribe";
const PAGE_SIZE: usize = 200;

#[derive(Deserialize)]
struct EventPage {
    rows: Vec<LimitEvent>,
    through: String,
}

#[derive(Deserialize)]
struct LimitEvent {
    cursor: String,
    limit: SpendLimit,
    decision: Decision,
    agent_id: Option<String>,
    // Validate the wire type even though notices don't expose the card identifier.
    #[serde(rename = "card_id")]
    _card_id: Option<String>,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Decision {
    Refuse,
    Pending,
}

#[derive(Deserialize)]
struct WatchFrame {
    events_cursor: String,
}

#[derive(Debug)]
enum ReadError {
    /// The owner doesn't know our cursor: its store was put back to an older copy.
    UnknownCursor,
    Other(String),
}

impl<T: Into<String>> From<T> for ReadError {
    fn from(error: T) -> Self {
        Self::Other(error.into())
    }
}

fn decode_page(bytes: &[u8]) -> Result<EventPage, ReadError> {
    #[derive(Deserialize)]
    struct Reply {
        result: EventPage,
    }
    serde_json::from_slice::<Reply>(bytes)
        .map(|reply| reply.result)
        .map_err(|error| format!("invalid {EVENTS} reply: {error}").into())
}

fn event_params(after: Option<String>) -> Value {
    match after {
        Some(cursor) => json!({"after":cursor,"limit":PAGE_SIZE}),
        None => json!({"limit":PAGE_SIZE}),
    }
}

struct Feed<'a> {
    store: &'a AlfonsoCoreStore,
    owner: &'a str,
}

impl Feed<'_> {
    async fn drain<Page, Wake>(
        &self,
        frame: Option<&[u8]>,
        mut read: impl FnMut(Option<String>) -> Page,
        clock: impl Fn() -> i64,
        mut wake_attention: impl FnMut(i64, i64) -> Wake,
    ) -> Result<(), String>
    where
        Page: Future<Output = Result<EventPage, ReadError>>,
        Wake: Future<Output = ()>,
    {
        if let Some(frame) = frame {
            let frame: WatchFrame = serde_json::from_slice(frame)
                .map_err(|error| format!("invalid {SUBSCRIBE} frame: {error}"))?;
            if frame.events_cursor.is_empty() {
                return Err(format!("empty {SUBSCRIBE} event cursor"));
            }
        }
        let mut after = self
            .store
            .spend_limit_cursor(self.owner)
            .map_err(|error| error.to_string())?;
        // A first follow reads up to the first reply's watermark. Heads still
        // need to know about crossings that refuse work in the current period.
        let mut boot_through = None;
        loop {
            let page = match (read(after.clone()).await, &after) {
                (Ok(page), _) => page,
                (Err(ReadError::UnknownCursor), Some(cursor)) => {
                    // Read all that the owner still has. Limits whose period is
                    // over are skipped, and a crossing told before isn't told again.
                    self.store
                        .forget_spend_limit_cursor(self.owner, cursor)
                        .map_err(|error| error.to_string())?;
                    after = None;
                    continue;
                }
                (Err(ReadError::UnknownCursor), None) => {
                    return Err(format!("{EVENTS} refused a read from the start"));
                }
                (Err(ReadError::Other(error)), _) => return Err(error),
            };
            if after.is_none() {
                boot_through = Some(page.through.clone());
            }
            if page.rows.is_empty() {
                if !page.through.is_empty() && after.as_deref() != Some(page.through.as_str()) {
                    self.checkpoint(after.as_deref(), &page.through)?;
                }
                return Ok(());
            }
            for row in page.rows {
                if row.cursor.is_empty() || after.as_deref() == Some(row.cursor.as_str()) {
                    return Err(format!("{EVENTS} returned a row without a new cursor"));
                }
                let now = clock();
                if let Some(id) = self.deliver(after.as_deref(), &row, now)? {
                    wake_attention(id, now).await;
                }
                after = Some(row.cursor);
                if after == boot_through {
                    // The watch covers crossings that appeared during the boot read.
                    return Ok(());
                }
            }
            // The high watermark can be beyond the last row in this page.
            if after.as_deref() == Some(page.through.as_str()) {
                return Ok(());
            }
        }
    }

    fn checkpoint(&self, after: Option<&str>, cursor: &str) -> Result<(), String> {
        self.store
            .checkpoint_spend_limit_cursor(self.owner, after, cursor)
            .map_err(|error| error.to_string())
    }

    /// The name of the Fonso or project a limit belongs to, if this computer knows it.
    fn owner_name(&self, limit: &SpendLimit) -> Result<Option<String>, String> {
        use cortexkit_role_budget::Scope;
        let Some(id) = limit.id.as_deref() else {
            return Ok(None);
        };
        match limit.scope {
            Scope::Alfonso => self
                .store
                .get_agent_row(id)
                .map(|agent| agent.map(|agent| agent.name))
                .map_err(|error| error.to_string()),
            Scope::Project => self
                .store
                .project_names()
                .map(|mut names| names.remove(id))
                .map_err(|error| error.to_string()),
            _ => Ok(None),
        }
    }

    fn deliver(
        &self,
        after: Option<&str>,
        row: &LimitEvent,
        now: i64,
    ) -> Result<Option<i64>, String> {
        if u64::try_from(now).is_ok_and(|now| row.limit.resets_at_ms <= now) {
            self.checkpoint(after, &row.cursor)?;
            return Ok(None);
        }
        let key = blake3::hash(json!([self.owner, row.cursor]).to_string().as_bytes()).to_hex();
        let resets = words::reset_time(row.limit.resets_at_ms);
        let owner_name = self.owner_name(&row.limit)?;
        let words = words::words(&row.limit, owner_name.as_deref(), &resets);
        let notice = words::person_notice(&row.limit, owner_name.as_deref(), now);
        let head = match row.decision {
            Decision::Refuse => words.refused,
            Decision::Pending => words.pending,
        };
        // One limit is its scope, id and period; its spend amounts change between crossings.
        let limit_key = json!([
            row.limit.scope.as_str(),
            row.limit.id,
            row.limit.period.as_str()
        ])
        .to_string();
        self.store
            .record_spend_limit_delivery(SpendLimitDelivery {
                owner: self.owner,
                after,
                cursor: &row.cursor,
                delivery_key: key.as_str(),
                agent_id: row.agent_id.as_deref(),
                head_text: &head,
                person: (row.decision == Decision::Refuse).then_some(SpendLimitPersonNotice {
                    notice: notice.as_ref(),
                    limit_key: &limit_key,
                    resets_at_ms: i64::try_from(row.limit.resets_at_ms).unwrap_or(i64::MAX),
                }),
                now,
            })
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
mod tests;
