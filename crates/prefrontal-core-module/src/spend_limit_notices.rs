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

fn decode_page(bytes: &[u8]) -> Result<EventPage, String> {
    #[derive(Deserialize)]
    struct Reply {
        result: EventPage,
    }
    serde_json::from_slice::<Reply>(bytes)
        .map(|reply| reply.result)
        .map_err(|error| format!("invalid {EVENTS} reply: {error}"))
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
        Page: Future<Output = Result<EventPage, String>>,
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
            let page = read(after.clone()).await?;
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
        let name = limit_name(&row.limit);
        let limit = dollars(row.limit.limit_nanos);
        let spent = dollars(row.limit.spent_nanos);
        let resets = i64::try_from(row.limit.resets_at_ms)
            .ok()
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|time| time.format("%Y-%m-%d %H:%M UTC").to_string())
            .unwrap_or_else(|| "the end of the period".to_owned());
        let head = match row.decision {
            Decision::Refuse => format!(
                "The {name} of {limit} is reached ({spent} spent). Paid model calls, searches and \
                 media work that would cross it are refused until it resets at {resets}, or until \
                 the person raises it. Work on subscription sign-ins goes on as before. Don't retry \
                 refused paid work in a loop; tell the person if the work matters."
            ),
            Decision::Pending => format!(
                "The {name} of {limit} is reached ({spent} spent). Paid work that would cross it is \
                 paused while an approval card waits for the person. It continues on its own if \
                 they allow it, or when the limit resets at {resets}."
            ),
        };
        let person = format!(
            "The {name} of {limit} is reached ({spent} spent). Paid work that would cross it is \
             refused until it resets at {resets}. You can raise the limit in the spend limit settings."
        );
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
                    title: "Spend limit reached",
                    body: &person,
                    limit_key: &limit_key,
                    resets_at_ms: i64::try_from(row.limit.resets_at_ms).unwrap_or(i64::MAX),
                }),
                now,
            })
            .map_err(|error| error.to_string())
    }
}

/// Names a limit the way the person set it, e.g. "daily overall spend limit".
fn limit_name(limit: &cortexkit_role_budget::SpendLimit) -> String {
    use cortexkit_role_budget::{Period, Scope};
    let period = match &limit.period {
        Period::Day => "daily".to_owned(),
        Period::Month => "monthly".to_owned(),
        other => other.as_str().to_owned(),
    };
    let id = limit.id.as_deref().unwrap_or("unknown");
    match &limit.scope {
        Scope::Overall => format!("{period} overall spend limit"),
        Scope::Alfonso => format!("{period} spend limit for Fonso {id}"),
        Scope::Project => format!("{period} spend limit for project {id}"),
        Scope::SignIn => format!("{period} spend limit for sign-in {id}"),
        other => format!("{period} {} spend limit", other.as_str()),
    }
}

fn dollars(nanos: u64) -> String {
    let mut amount = format!("${}.{:09}", nanos / 1_000_000_000, nanos % 1_000_000_000);
    while amount.ends_with('0')
        && amount
            .split_once('.')
            .is_some_and(|(_, cents)| cents.len() > 2)
    {
        amount.pop();
    }
    amount
}

#[cfg(test)]
mod tests;
