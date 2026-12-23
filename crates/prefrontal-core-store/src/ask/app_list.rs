use prefrontal_core::ask::{store::AskStoreError, types::AskRequest};
use rusqlite::params;

use crate::AlfonsoCoreStore;

use super::{collect_asks, err, row_to_ask};

pub const APP_ASK_PAGE_SIZE: usize = 200;

#[derive(Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AppAskCursor {
    #[serde(rename = "askedAt")]
    pub asked_at: i64,
    #[serde(rename = "requestID")]
    pub request_id: String,
}

pub enum AppAskScope<'a> {
    Caller {
        session: &'a str,
        is_head: bool,
        state: &'a str,
    },
    PendingUser {
        asker_session: Option<&'a str>,
    },
}

impl<'a> AppAskScope<'a> {
    pub(crate) fn query_filter(self) -> (&'static str, Option<&'a str>, bool, &'a str) {
        match self {
            Self::Caller { session, is_head, state } => (
                "(asker_session_id = +?1 OR (?2 AND recipient_kind = 'parent_session' AND parent_session_id = +?1))
                  AND (?3 = 'all'
                    OR (?3 = 'answered' AND (answered_at IS NOT NULL OR auto_proceeded_at IS NOT NULL))
                    OR (?3 = 'open' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL))",
                Some(session), is_head, state),
            Self::PendingUser { asker_session: Some(session) } => (
                "((recipient_kind = 'user' AND asker_session_id = +?1)
                   OR (recipient_kind = 'parent_session' AND parent_session_id = +?1))
                  AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
                Some(session), false, "open"),
            Self::PendingUser { asker_session: None } => (
                "recipient_kind = 'user' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
                None, false, "open"),
        }
    }
}

impl AlfonsoCoreStore {
    pub fn list_asks_for_session(
        &self,
        session: &str,
        is_head: bool,
        state: &str,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|conn| {
            collect_asks(
                conn,
                "SELECT * FROM ask_requests
                 WHERE (asker_session_id = ?1 OR (?2 AND recipient_kind = 'parent_session' AND parent_session_id = ?1))
                   AND (?3 = 'all'
                     OR (?3 = 'answered' AND (answered_at IS NOT NULL OR auto_proceeded_at IS NOT NULL))
                     OR (?3 = 'open' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL))
                 ORDER BY asked_at ASC",
                params![session, is_head, state],
            )
        })
        .map_err(err)
    }

    pub fn list_app_asks_page(
        &self,
        scope: AppAskScope<'_>,
        after: Option<&AppAskCursor>,
    ) -> Result<(Vec<AskRequest>, Option<AppAskCursor>), AskStoreError> {
        self.list_app_asks_window(scope, after, false)
    }

    /// The legacy array and its watch show the newest asks in chronological order.
    pub fn list_app_asks_latest(
        &self,
        scope: AppAskScope<'_>,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        let (mut asks, _) = self.list_app_asks_window(scope, None, true)?;
        asks.reverse();
        Ok(asks)
    }

    fn list_app_asks_window(
        &self,
        scope: AppAskScope<'_>,
        after: Option<&AppAskCursor>,
        newest: bool,
    ) -> Result<(Vec<AskRequest>, Option<AppAskCursor>), AskStoreError> {
        let (predicate, session, is_head, state) = scope.query_filter();
        self.with_read(|conn| {
            let boundary = if after.is_some() {
                "AND (asked_at, request_id) > (?4, ?5)"
            } else {
                ""
            };
            let direction = if newest { "DESC" } else { "ASC" };
            let mut stmt = conn.prepare(&format!(
                "SELECT * FROM ask_requests WHERE ({predicate})
                   {boundary}
                 ORDER BY asked_at {direction}, request_id {direction} LIMIT ?6"
            ))?;
            let mut rows = stmt.query(params![
                session,
                is_head,
                state,
                after.map(|cursor| cursor.asked_at),
                after.map(|cursor| cursor.request_id.as_str()),
                APP_ASK_PAGE_SIZE as i64 + i64::from(!newest),
            ])?;
            let mut asks = Vec::new();
            while asks.len() < APP_ASK_PAGE_SIZE {
                let Some(row) = rows.next()? else { break };
                asks.push(row_to_ask(row)?);
            }
            // Check for another row without decoding it as an ask.
            let more = if !newest && rows.next()?.is_some() {
                asks.last().map(|ask| AppAskCursor {
                    asked_at: ask.asked_at,
                    request_id: ask.request_id.clone(),
                })
            } else {
                None
            };
            Ok((asks, more))
        })
        .map_err(err)
    }
}
