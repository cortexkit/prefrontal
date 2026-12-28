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
                // Find the pending keys in the two session indexes before opening ask
                // bodies. An OR over the table can visit closed, wide asks one by one.
                "request_id IN (
                    SELECT request_id FROM ask_requests
                    WHERE recipient_kind = 'user' AND asker_session_id = ?1
                      AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
                    UNION ALL
                    SELECT request_id FROM ask_requests
                    WHERE recipient_kind = 'parent_session' AND parent_session_id = ?1
                      AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
                 )",
                Some(session), false, "open"),
            Self::PendingUser { asker_session: None } => (
                "recipient_kind = 'user' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
                None, false, "open"),
        }
    }
}

fn window_sql(predicate: &str, after: bool, newest: bool) -> String {
    let boundary = if after {
        "AND (asked_at, request_id) > (?4, ?5)"
    } else {
        ""
    };
    let direction = if newest { "DESC" } else { "ASC" };
    format!(
        "SELECT * FROM ask_requests WHERE ({predicate})
              {boundary}
            ORDER BY asked_at {direction}, request_id {direction} LIMIT ?6"
    )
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
            let mut stmt = conn.prepare(&window_sql(predicate, after.is_some(), newest))?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_read_pages_tests::{cold_read, migrated_store, print_plan};

    #[test]
    fn pending_app_asks_seek_the_open_keys_before_reading_wide_bodies() {
        let store = migrated_store();
        store.with_conn(|conn| conn.execute_batch(
            "BEGIN;
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<255)
             INSERT INTO ask_requests (request_id,recipient_kind,asker_session_id,parent_session_id,
                                       question,asked_at,answered_at)
             SELECT printf('closed-%03d',i),CASE WHEN i%2=0 THEN 'user' ELSE 'parent_session' END,
                'session','session',printf('%.*c',9500,'q'),i,i+1 FROM n;
             INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,question,asked_at)
             VALUES ('first','user','session',NULL,'First',0),
                    ('tie-1','parent_session','worker','session','Escalated',1),
                    ('tie-2','user','session','session','Both',1),
                    ('other-user','user','worker','session','Not this user ask',2),
                    ('other-parent','parent_session','session','other','Not this parent ask',2);
             COMMIT;"
        )).unwrap();
        let scope = || AppAskScope::PendingUser {
            asker_session: Some("session"),
        };
        let old_predicate = "((recipient_kind = 'user' AND asker_session_id = +?1)
            OR (recipient_kind = 'parent_session' AND parent_session_id = +?1))
            AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL";
        let measure = |predicate| {
            let conn = store.open_scan_connection().unwrap().unwrap();
            let sql = window_sql(predicate, false, true);
            let bindings = params!["session", false, "open", None::<i64>, None::<&str>, 200i64];
            print_plan(&conn, &sql, bindings);
            cold_read(&conn, || collect_asks(&conn, &sql, bindings).unwrap())
        };
        let (old, old_pages) = measure(old_predicate);
        let (new, new_pages) = measure(scope().query_filter().0);
        let ids = |rows: Vec<AskRequest>| {
            rows.into_iter()
                .map(|ask| ask.request_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(old), ids(new));
        assert_eq!(
            ids(store.list_app_asks_latest(scope()).unwrap()),
            ["first", "tie-1", "tie-2"]
        );
        let (page, more) = store
            .list_app_asks_page(
                scope(),
                Some(&AppAskCursor {
                    asked_at: 1,
                    request_id: "tie-1".into(),
                }),
            )
            .unwrap();
        assert_eq!(ids(page), ["tie-2"]);
        assert!(more.is_none());
        assert!(
            new_pages * 2 < old_pages,
            "cold scoped ask pages: {old_pages} -> {new_pages}"
        );
        eprintln!("scoped pending list, 256 closed asks: {old_pages} -> {new_pages} pages");
    }
}
