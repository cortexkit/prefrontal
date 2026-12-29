use super::*;

pub const ASK_LIST_LIMIT: usize = 25;
pub const ASK_LIST_EXCERPT_CHARS: usize = 256;
const LIST_ROW_BYTES: usize = 64 * 1024;
const LIST_ARRAY_ITEMS: usize = 8;

#[derive(Clone, Copy)]
pub enum AskListScope<'a> {
    Session { session: &'a str, is_head: bool },
    User { session: &'a str },
    HeadUser { session: &'a str, agent: &'a str },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum AskListTo {
    User,
    Me,
}

#[derive(Clone, Copy, Default)]
pub struct AskListFilter<'a> {
    pub to: Option<AskListTo>,
    pub query: Option<&'a str>,
}

impl AskListFilter<'_> {
    fn words(self) -> rusqlite::Result<Option<String>> {
        let words = self
            .query
            .unwrap_or_default()
            .split_whitespace()
            .map(str::to_lowercase)
            .collect::<Vec<_>>();
        if words.is_empty() {
            return Ok(None);
        }
        serde_json::to_string(&words).map(Some).map_err(json_err)
    }
}

pub(crate) fn register_search_function(conn: &Connection) -> rusqlite::Result<()> {
    use rusqlite::functions::FunctionFlags;
    // SQLite's lower() only handles ASCII; question text can use any script.
    conn.create_scalar_function(
        "ask_list_lower",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            Ok(ctx
                .get::<Option<String>>(0)?
                .unwrap_or_default()
                .to_lowercase())
        },
    )
}

pub struct AskListKey {
    pub asked_at: i64,
    pub request_id: String,
}

pub struct AskListRow {
    pub key: AskListKey,
    pub summary: serde_json::Value,
}

pub struct AskListPage {
    pub rows: Vec<AskListRow>,
    pub has_more: bool,
}

impl AskListPage {
    pub fn into_summaries(self) -> Vec<serde_json::Value> {
        self.rows.into_iter().map(|row| row.summary).collect()
    }
}

/// The sessions whose asks a head's list adds to those of its current session, as
/// JSON arrays. Asks with a stored agent and asks without one are read separately,
/// because each kind has its own range in the list index.
#[derive(Default)]
struct EarlierSessions {
    stored_agent: String,
    no_agent: String,
}

const STORED_AGENT: &str = "asker_agent_id = ?2";
const NO_AGENT: &str = "asker_agent_id IS NULL";

fn state_filter(state: &str) -> &'static str {
    match state {
        "open" => "answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
        "answered" => "(answered_at IS NOT NULL OR auto_proceeded_at IS NOT NULL)",
        "dismissed" => {
            "answered_at IS NULL AND auto_proceeded_at IS NULL AND canceled_at IS NOT NULL"
        }
        "all" => "1",
        _ => "0",
    }
}

fn branch(columns: &str, index: &str, audience: &str, state: &str, boundary: &str) -> String {
    format!(
        "SELECT {columns} FROM ask_requests INDEXED BY {index}
         WHERE {audience} AND {state}{boundary}",
        state = state_filter(state)
    )
}

/// Every form of the query for a head's earlier sessions, for the plan checks.
#[cfg(test)]
pub(crate) fn earlier_sessions_queries() -> Vec<String> {
    [STORED_AGENT, NO_AGENT]
        .into_iter()
        .flat_map(|attribution| {
            ["open", "answered", "dismissed", "all"]
                .map(|state| earlier_sessions_sql(attribution, state))
        })
        .collect()
}

fn earlier_sessions_sql(attribution: &str, state: &str) -> String {
    branch(
        "DISTINCT asker_session_id",
        "ask_requests_list_head_user_idx",
        &format!(
            "asker_session_id != ?1 AND recipient_kind = 'user' AND task_id IS NULL
             AND {attribution}"
        ),
        state,
        "",
    )
}

fn earlier_sessions(
    conn: &Connection,
    scope: AskListScope<'_>,
    state: &str,
) -> rusqlite::Result<EarlierSessions> {
    let AskListScope::HeadUser { session, agent } = scope else {
        return Ok(EarlierSessions::default());
    };
    let owned = |attribution: &str, stored: Option<&str>| {
        let mut statement = conn.prepare(&earlier_sessions_sql(attribution, state))?;
        let filed_from = |row: &rusqlite::Row<'_>| row.get(0);
        let sessions = match stored {
            Some(agent) => statement.query_map([session, agent], filed_from)?,
            None => statement.query_map([session], filed_from)?,
        }
        .collect::<rusqlite::Result<Vec<String>>>()?;
        let mut kept = Vec::new();
        for earlier in sessions {
            if super::ownership::head_owns_session_asks(conn, &earlier, stored, agent)? {
                kept.push(earlier);
            }
        }
        serde_json::to_string(&kept).map_err(json_err)
    };
    Ok(EarlierSessions {
        stored_agent: owned(STORED_AGENT, Some(agent))?,
        no_agent: owned(NO_AGENT, None)?,
    })
}

#[cfg(test)]
pub(crate) fn selection(scope: AskListScope<'_>, state: &str) -> String {
    selection_with_boundary(scope, state, None, "")
}

fn selection_with_boundary(
    scope: AskListScope<'_>,
    state: &str,
    to: Option<AskListTo>,
    boundary: &str,
) -> String {
    let branch = |index: &str, audience: &str| {
        branch("request_id, asked_at", index, audience, state, boundary)
    };
    match scope {
        AskListScope::Session { is_head, .. } => {
            let mut sql = branch("ask_requests_list_asker_idx", "asker_session_id = ?1");
            if is_head {
                sql.push_str(" UNION ALL ");
                sql.push_str(&branch(
                    "ask_requests_list_parent_idx",
                    "parent_session_id = ?1 AND recipient_kind = 'parent_session' AND asker_session_id != ?1",
                ));
            }
            sql
        }
        AskListScope::User { .. } | AskListScope::HeadUser { .. } => {
            let mut branches = Vec::new();
            if to != Some(AskListTo::Me) {
                branches.push(branch(
                    "ask_requests_list_asker_idx",
                    if to == Some(AskListTo::User) {
                        "asker_session_id = ?1 AND recipient_kind = 'user'"
                    } else {
                        "asker_session_id = ?1 AND recipient_kind IN ('user','supervisor')"
                    },
                ));
            }
            if to != Some(AskListTo::User) {
                branches.push(branch(
                    "ask_requests_list_parent_idx",
                    // A closed list of questions to this head has no other branch, so
                    // this one names ?2, which `bindings` passes for every head.
                    if matches!(scope, AskListScope::HeadUser { .. }) {
                        "parent_session_id = ?1 AND recipient_kind = 'parent_session'
                         AND ?2 IS NOT NULL"
                    } else {
                        "parent_session_id = ?1 AND recipient_kind = 'parent_session'"
                    },
                ));
            }
            if matches!(scope, AskListScope::HeadUser { .. }) {
                if to != Some(AskListTo::Me) {
                    for (attribution, sessions) in [(STORED_AGENT, "?3"), (NO_AGENT, "?4")] {
                        branches.push(branch(
                            "ask_requests_list_head_user_idx",
                            &format!(
                                "recipient_kind = 'user' AND task_id IS NULL AND {attribution}
                                 AND asker_session_id IN (SELECT value FROM json_each({sessions}))
                                 AND {}",
                                super::ownership::NOT_PARKED_SQL
                            ),
                        ));
                    }
                }
                // A question of a Fonso that reports to this head waits for the head's
                // answer. Few are open at once, so this branch may sort. Closed ones
                // belong to their filer's list only: finding them here would need an
                // index whose build reads the whole table while the module starts.
                if to != Some(AskListTo::User) && state == "open" {
                    branches.push(branch(
                        "ask_open_supervisor_idx",
                        "supervisor_agent_id = ?2 AND recipient_kind = 'supervisor'
                         AND asker_session_id != ?1",
                    ));
                }
            }
            branches.join(" UNION ALL ")
        }
    }
}

fn session(scope: AskListScope<'_>) -> &str {
    match scope {
        AskListScope::Session { session, .. } => session,
        AskListScope::User { session } => session,
        AskListScope::HeadUser { session, .. } => session,
    }
}

fn bindings<'a>(
    scope: AskListScope<'a>,
    earlier: &'a EarlierSessions,
    after: Option<&'a AskListKey>,
    to: Option<AskListTo>,
    words: Option<&'a str>,
) -> impl rusqlite::Params + 'a {
    use rusqlite::types::{ToSqlOutput, ValueRef};
    let head = match scope {
        AskListScope::HeadUser { agent, .. } if to == Some(AskListTo::Me) => {
            [Some(agent), None, None]
        }
        AskListScope::HeadUser { agent, .. } => [
            agent,
            earlier.stored_agent.as_str(),
            earlier.no_agent.as_str(),
        ]
        .map(Some),
        _ => [None; 3],
    };
    let [agent, stored_agent, no_agent] =
        head.map(|text: Option<&'a str>| text.map(|text| ValueRef::Text(text.as_bytes())));
    rusqlite::params_from_iter(
        [
            Some(ValueRef::Text(session(scope).as_bytes())),
            agent,
            stored_agent,
            no_agent,
            after.map(|key| ValueRef::Integer(key.asked_at)),
            after.map(|key| ValueRef::Text(key.request_id.as_bytes())),
            words.map(|words| ValueRef::Text(words.as_bytes())),
        ]
        .into_iter()
        .flatten()
        .map(ToSqlOutput::Borrowed),
    )
}

fn filtered_selection(
    scope: AskListScope<'_>,
    state: &str,
    to: Option<AskListTo>,
    after: bool,
    search: bool,
) -> String {
    let mut next = match scope {
        AskListScope::HeadUser { .. } if to == Some(AskListTo::Me) => 3,
        AskListScope::HeadUser { .. } => 5,
        _ => 2,
    };
    let mut suffix = String::new();
    if after {
        suffix = format!(" AND (asked_at, request_id) < (?{next}, ?{})", next + 1);
        next += 2;
    }
    if search {
        suffix.push_str(&format!(
            " AND NOT EXISTS (SELECT 1 FROM json_each(?{next}) word
                WHERE instr(ask_list_lower(question), word.value) = 0
                  AND instr(ask_list_lower(form_title), word.value) = 0)"
        ));
    }
    selection_with_boundary(scope, state, to, &suffix)
}

fn list_sql(
    scope: AskListScope<'_>,
    state: &str,
    to: Option<AskListTo>,
    after: bool,
    search: bool,
) -> String {
    format!(
        "{} ORDER BY asked_at DESC, request_id DESC LIMIT {}",
        filtered_selection(scope, state, to, after, search),
        ASK_LIST_LIMIT + 1,
    )
}

#[cfg(test)]
fn listed_asks_in(
    conn: &Connection,
    scope: AskListScope<'_>,
    state: &str,
    after: Option<&AskListKey>,
) -> rusqlite::Result<(Vec<AskRequest>, bool)> {
    listed_asks_filtered_in(conn, scope, state, after, AskListFilter::default())
}

fn listed_asks_filtered_in(
    conn: &Connection,
    scope: AskListScope<'_>,
    state: &str,
    after: Option<&AskListKey>,
    filter: AskListFilter<'_>,
) -> rusqlite::Result<(Vec<AskRequest>, bool)> {
    // Seek within the caller's indexed ranges. Only a text filter needs to
    // read question payloads before we know which rows belong on the page.
    let earlier = if filter.to == Some(AskListTo::Me) {
        EarlierSessions::default()
    } else {
        earlier_sessions(conn, scope, state)?
    };
    let words = filter.words()?;
    let mut statement = conn.prepare(&list_sql(
        scope,
        state,
        filter.to,
        after.is_some(),
        words.is_some(),
    ))?;
    let ids = statement
        .query_map(
            bindings(scope, &earlier, after, filter.to, words.as_deref()),
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let asks = ids
        .iter()
        .take(ASK_LIST_LIMIT)
        .map(|id| get_ask_conn(conn, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows))
        .collect::<rusqlite::Result<_>>()?;
    Ok((asks, ids.len() > ASK_LIST_LIMIT))
}

fn excerpt_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(text) => {
            *text = text.chars().take(ASK_LIST_EXCERPT_CHARS).collect();
        }
        serde_json::Value::Array(items) => {
            items.truncate(LIST_ARRAY_ITEMS);
            items.iter_mut().for_each(excerpt_json);
        }
        serde_json::Value::Object(fields) => fields.values_mut().for_each(excerpt_json),
        _ => {}
    }
}

// Unusually large historical collections also need a byte ceiling: a bounded
// number of rows and string excerpts alone cannot bound arbitrary nested JSON.
// Keep container types and field spellings, dividing the remaining byte budget
// among children. This fallback runs only when the list projection still
// exceeds 64 KiB after its strings and arrays have been excerpted.
fn fit_excerpt(value: &mut serde_json::Value, budget: usize) {
    match value {
        serde_json::Value::String(text) => {
            while serde_json::to_string(text).unwrap().len() > budget {
                text.pop();
            }
        }
        serde_json::Value::Array(items) => {
            items.truncate((budget - 2) / 33);
            let overhead = 2 + items.len().saturating_sub(1);
            let child_budget = (budget - overhead) / items.len().max(1);
            for item in items {
                fit_excerpt(item, child_budget);
            }
        }
        serde_json::Value::Object(fields) => {
            let mut overhead = 2;
            let mut count = 0;
            fields.retain(|key, _| {
                let cost = serde_json::to_string(key).unwrap().len() + 2;
                if overhead + cost + (count + 1) * 32 > budget {
                    return false;
                }
                overhead += cost;
                count += 1;
                true
            });
            let child_budget = (budget - overhead) / count.max(1);
            for child in fields.values_mut() {
                fit_excerpt(child, child_budget);
            }
        }
        _ => {}
    }
}

fn list_projection(mut value: serde_json::Value) -> rusqlite::Result<serde_json::Value> {
    excerpt_json(&mut value);
    if serde_json::to_vec(&value).map_err(json_err)?.len() > LIST_ROW_BYTES {
        fit_excerpt(&mut value, LIST_ROW_BYTES);
    }
    Ok(value)
}

fn kept_questions_sql(scope: AskListScope<'_>) -> String {
    let parent = "parent_session_id = ?1 AND recipient_kind = 'parent_session'";
    let current = "asker_session_id = ?1 AND recipient_kind IN ('user','supervisor')";
    let audience = match scope {
        AskListScope::Session { is_head: false, .. } => "asker_session_id = ?1".into(),
        AskListScope::Session { is_head: true, .. } => {
            format!("asker_session_id = ?1 OR ({parent})")
        }
        AskListScope::User { .. } => format!("({current}) OR ({parent})"),
        AskListScope::HeadUser { .. } => format!(
            "({current}) OR ({parent}) OR (
                asker_session_id != ?1 AND recipient_kind = 'user' AND task_id IS NULL
                AND (asker_agent_id = ?2 OR asker_agent_id IS NULL) AND {}
            )",
            super::ownership::NOT_PARKED_SQL
        ),
    };
    // Kept marks are sparse. Fix the join order so there is no walk over the
    // current or historical questions before looking for marks.
    format!(
        "SELECT k.request_id, asker_session_id, asker_agent_id, recipient_kind = 'user'
         FROM ask_kept_for_later k CROSS JOIN ask_requests USING (request_id)
         WHERE k.by='person' AND ({audience}) AND {}
         ORDER BY asked_at DESC, k.request_id DESC",
        state_filter("open")
    )
}

impl AlfonsoCoreStore {
    pub fn list_ask_summaries(
        &self,
        scope: AskListScope<'_>,
        state: &str,
    ) -> Result<Vec<serde_json::Value>, AskStoreError> {
        self.list_ask_summary_page(scope, state, None)
            .map(AskListPage::into_summaries)
    }

    pub fn list_ask_summary_page(
        &self,
        scope: AskListScope<'_>,
        state: &str,
        after: Option<&AskListKey>,
    ) -> Result<AskListPage, AskStoreError> {
        self.list_filtered_ask_summary_page(scope, state, after, AskListFilter::default())
    }

    pub fn list_filtered_ask_summary_page(
        &self,
        scope: AskListScope<'_>,
        state: &str,
        after: Option<&AskListKey>,
        filter: AskListFilter<'_>,
    ) -> Result<AskListPage, AskStoreError> {
        self.with_read(|conn| {
            let (asks, has_more) = listed_asks_filtered_in(conn, scope, state, after, filter)?;
            let rows = ask_wire_projections_in(conn, &asks, false)?
                .into_iter()
                .zip(asks)
                .map(|(summary, ask)| {
                    Ok(AskListRow {
                        key: AskListKey {
                            asked_at: ask.asked_at,
                            request_id: ask.request_id,
                        },
                        summary: list_projection(summary)?,
                    })
                })
                .collect::<rusqlite::Result<_>>()?;
            Ok(AskListPage { rows, has_more })
        })
        .map_err(err)
    }

    /// The Fonso's open questions the person keeps for later, newest asked first,
    /// at most `limit`. Used by `ask(action="create")` to name what is already kept.
    pub fn list_kept_for_later_asks(
        &self,
        scope: AskListScope<'_>,
        limit: usize,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|conn| {
            let session = session(scope);
            let agent = match scope {
                AskListScope::HeadUser { agent, .. } => Some(agent),
                _ => None,
            };
            let mut statement = conn.prepare(&kept_questions_sql(scope))?;
            let mut rows = statement.query(rusqlite::params_from_iter(
                std::iter::once(session).chain(agent),
            ))?;
            let mut kept = Vec::new();
            while kept.len() < limit {
                let Some(row) = rows.next()? else { break };
                let filed_from: String = row.get(1)?;
                let to_user: bool = row.get(3)?;
                if let Some(agent) = agent.filter(|_| filed_from != session && to_user) {
                    let stored: Option<String> = row.get(2)?;
                    if !super::ownership::head_owns_session_asks(
                        conn,
                        &filed_from,
                        stored.as_deref(),
                        agent,
                    )? {
                        continue;
                    }
                }
                let id: String = row.get(0)?;
                kept.push(get_ask_conn(conn, &id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?);
            }
            Ok(kept)
        })
        .map_err(err)
    }

    pub fn count_ask_list(
        &self,
        scope: AskListScope<'_>,
        state: &str,
    ) -> Result<usize, AskStoreError> {
        self.count_filtered_ask_list(scope, state, AskListFilter::default())
    }

    pub fn count_filtered_ask_list(
        &self,
        scope: AskListScope<'_>,
        state: &str,
        filter: AskListFilter<'_>,
    ) -> Result<usize, AskStoreError> {
        self.with_read(|conn| {
            let earlier = if filter.to == Some(AskListTo::Me) {
                EarlierSessions::default()
            } else {
                earlier_sessions(conn, scope, state)?
            };
            let words = filter.words()?;
            conn.query_row(
                &format!(
                    "SELECT count(*) FROM ({})",
                    filtered_selection(scope, state, filter.to, false, words.is_some())
                ),
                bindings(scope, &earlier, None, filter.to, words.as_deref()),
                |row| crate::sql_int::get(row, 0),
            )
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::tests::{fresh_store, refs_input};

    #[test]
    fn ask_list_caps_nested_history_and_serialized_bytes_but_not_single_reads() {
        let store = fresh_store("ask-list-payload");
        let long = "\u{0001}".repeat(5000);
        let mut input = refs_input("large");
        input.question = long.clone();
        input.context = Some(long.clone());
        input.why_it_matters = Some(long.clone());
        input.default_decision = Some(long.clone());
        input.options = Some(
            serde_json::from_value(serde_json::json!(vec![
                serde_json::json!({"label": long, "recommended": false});
                16
            ]))
            .unwrap(),
        );
        let ask = store.record(&input).unwrap();
        let thread = serde_json::json!(vec![
            serde_json::json!({"who":"agent", "text":long, "atMs":1});
            16
        ]);
        let revisions = serde_json::json!(vec![
            serde_json::json!({
                "revision":1, "question":long, "options":input.options,
                "defaultDecision":long, "supersededAtMs":1
            });
            16
        ]);
        store.with_conn(|conn| {
            conn.execute("UPDATE ask_requests SET thread_json=?1, revisions_json=?2, revision=17 WHERE request_id='large'", params![thread.to_string(), revisions.to_string()])?;
            Ok(())
        }).unwrap();
        let scope = AskListScope::User {
            session: "session-a",
        };
        let listed = store.list_ask_summaries(scope, "all").unwrap();
        assert_eq!(listed.len(), 1);
        let row = &listed[0];
        assert!(serde_json::to_vec(row).unwrap().len() <= LIST_ROW_BYTES);
        assert!(row["question"].as_str().unwrap().chars().count() <= 256);
        assert!(row["options"].as_array().unwrap().len() <= 8);
        assert!(row["thread"].as_array().unwrap().len() <= 8);
        assert!(row["revisions"].as_array().unwrap().len() <= 8);
        let full = store.ask_wire_projection(&ask).unwrap();
        assert_eq!(full["question"], long);
        assert_eq!(full["options"].as_array().unwrap().len(), 16);
        assert_eq!(full["thread"].as_array().unwrap().len(), 16);
        assert_eq!(full["revisions"].as_array().unwrap().len(), 16);
        assert_eq!(
            row.as_object().unwrap().keys().collect::<Vec<_>>(),
            full.as_object().unwrap().keys().collect::<Vec<_>>()
        );
        let page = vec![row; ASK_LIST_LIMIT];
        assert!(serde_json::to_vec(&page).unwrap().len() < 2 * 1024 * 1024);
    }

    #[test]
    fn ask_list_byte_budget_handles_large_nested_objects_and_escaped_keys() {
        let mut value = serde_json::json!({
            "question": "\u{0001}".repeat(10000),
            "objects": (0..100).map(|i| {
                let key = format!("{i}{}", "\u{0001}".repeat(1000));
                serde_json::json!({key: vec!["🦀".repeat(1000); 100]})
            }).collect::<Vec<_>>()
        });
        excerpt_json(&mut value);
        assert!(serde_json::to_vec(&value).unwrap().len() > LIST_ROW_BYTES);
        fit_excerpt(&mut value, LIST_ROW_BYTES);
        assert!(serde_json::to_vec(&value).unwrap().len() <= LIST_ROW_BYTES);
    }

    #[test]
    fn ask_list_pages_count_and_scope_every_state() {
        let store = fresh_store("ask-list-states");
        for i in 0..90 {
            let id = format!("ask-{i:03}");
            let mut input = refs_input(&id);
            input.asked_at = Some(i);
            store.record(&input).unwrap();
            match i % 3 {
                1 => {
                    store
                        .persist_answer_by(&id, "answered", 1000, None)
                        .unwrap();
                }
                2 => {
                    store.mark_auto_proceeded(&id, 1000).unwrap();
                }
                _ => {}
            }
        }
        let mut parent = refs_input("parent");
        parent.recipient_kind = AskRecipientKind::ParentSession;
        parent.asker_session_id = "child".into();
        parent.parent_session_id = Some("session-a".into());
        parent.asked_at = Some(100);
        store.record(&parent).unwrap();
        let mut foreign = refs_input("foreign");
        foreign.asker_session_id = "other".into();
        foreign.asked_at = Some(200);
        store.record(&foreign).unwrap();
        let mut dismissed = refs_input("dismissed");
        dismissed.asked_at = Some(300);
        store.record(&dismissed).unwrap();
        store
            .resolve_user_ask_by("dismissed", "session-a", false, None, 1000)
            .unwrap();

        let scopes = [
            (
                AskListScope::Session {
                    session: "session-a",
                    is_head: false,
                },
                0,
            ),
            (
                AskListScope::Session {
                    session: "session-a",
                    is_head: true,
                },
                1,
            ),
            (
                AskListScope::User {
                    session: "session-a",
                },
                1,
            ),
        ];
        for (scope, parents) in scopes {
            for (state, total, newest) in [
                ("open", 30, "ask-087"),
                ("answered", 60, "ask-089"),
                ("all", 91, "dismissed"),
            ] {
                let extras = if state == "answered" { 0 } else { parents };
                assert_eq!(store.count_ask_list(scope, state).unwrap(), total + extras);
                let (asks, has_more) = store
                    .with_read(|conn| listed_asks_in(conn, scope, state, None))
                    .unwrap();
                assert!(has_more);
                assert_eq!(asks.len(), ASK_LIST_LIMIT);
                let newest = if state == "all" {
                    newest
                } else if parents > 0 && state == "open" {
                    "parent"
                } else {
                    newest
                };
                assert_eq!(asks[0].request_id, newest);
                assert!(
                    asks.windows(2)
                        .all(|a| (a[0].asked_at, &a[0].request_id)
                            > (a[1].asked_at, &a[1].request_id))
                );
            }
        }
        let empty = AskListScope::Session {
            session: "missing",
            is_head: true,
        };
        assert_eq!(store.count_ask_list(empty, "all").unwrap(), 0);
        assert!(store
            .with_read(|conn| listed_asks_in(conn, empty, "all", None))
            .unwrap()
            .0
            .is_empty());
    }

    #[test]
    fn ask_list_ties_are_stable_and_head_branches_do_not_duplicate_rows() {
        let store = fresh_store("ask-list-ties");
        for id in ["a", "z", "self"] {
            let mut input = refs_input(id);
            input.recipient_kind = AskRecipientKind::ParentSession;
            input.parent_session_id = Some("session-a".into());
            if id != "self" {
                input.asker_session_id = "child".into();
            }
            store.record(&input).unwrap();
        }
        for scope in [
            AskListScope::Session {
                session: "session-a",
                is_head: true,
            },
            AskListScope::User {
                session: "session-a",
            },
        ] {
            assert_eq!(store.count_ask_list(scope, "all").unwrap(), 3);
            let ids = store
                .list_ask_summaries(scope, "all")
                .unwrap()
                .iter()
                .map(|a| a["requestID"].as_str().unwrap().to_string())
                .collect::<Vec<_>>();
            assert_eq!(ids, ["z", "self", "a"]);
        }
    }

    #[test]
    fn head_ask_list_seeks_preserve_prior_session_ownership_across_tied_pages() {
        use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};

        let store = fresh_store("ask-list-head-history");
        store
            .register_inbox_test_head("own-head", "opencode", "legacy-session")
            .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "old-worker-task".into(),
                    parent_session_id: Some("legacy-session".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        let task = store.get_task("old-worker-task").unwrap().unwrap();
        store
            .set_task_session("old-worker-task", "old-worker-session", task.row_version, 2)
            .unwrap();

        let seed = |id: &str, session: &str, agent: Option<&str>| {
            let mut input = refs_input(id);
            input.asker_session_id = session.into();
            input.asked_at = Some(1);
            store.record(&input).unwrap();
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE ask_requests SET asker_agent_id=?1 WHERE request_id=?2",
                        params![agent, id],
                    )
                })
                .unwrap();
        };
        seed("z-owned", "older-head-session", Some("own-head"));
        seed("y-unowned", "foreign-session", Some("foreign-head"));
        seed("x-unbound", "unbound-session", None);
        seed("w-worker", "old-worker-session", Some("own-head"));
        seed("a-legacy", "alfonso:legacy-session", None);
        let current = (0..24)
            .rev()
            .map(|index| {
                let id = format!("current-{index:02}");
                seed(&id, "session-a", Some("own-head"));
                id
            })
            .collect::<Vec<_>>();

        let scope = AskListScope::HeadUser {
            session: "session-a",
            agent: "own-head",
        };
        assert_eq!(store.count_ask_list(scope, "open").unwrap(), 26);
        let first = store.list_ask_summary_page(scope, "open", None).unwrap();
        assert!(first.has_more);
        let first_ids = first
            .rows
            .iter()
            .map(|row| row.key.request_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            first_ids,
            std::iter::once("z-owned")
                .chain(current.iter().map(String::as_str))
                .collect::<Vec<_>>()
        );
        let after = &first.rows.last().unwrap().key;
        let last = store
            .list_ask_summary_page(scope, "open", Some(after))
            .unwrap();
        assert!(!last.has_more);
        assert_eq!(last.rows.len(), 1);
        assert_eq!(last.rows[0].key.request_id, "a-legacy");
    }

    #[test]
    fn ask_list_queries_seek_covering_indexes_without_sorting_history() {
        let store = fresh_store("ask-list-plans");
        store
            .with_conn(|conn| {
                let after = AskListKey {
                    asked_at: 25,
                    request_id: "probe".into(),
                };
                for scope in [
                    AskListScope::Session {
                        session: "session-a",
                        is_head: false,
                    },
                    AskListScope::Session {
                        session: "session-a",
                        is_head: true,
                    },
                    AskListScope::User {
                        session: "session-a",
                    },
                    AskListScope::HeadUser {
                        session: "session-a",
                        agent: "agent-probe",
                    },
                ] {
                    for state in ["open", "answered", "all"] {
                        for after in [None, Some(&after)] {
                            let sql = list_sql(scope, state, None, after.is_some(), false);
                            let plan = conn
                                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                                .query_map(
                                    bindings(scope, &EarlierSessions::default(), after, None, None),
                                    |row| row.get::<_, String>(3),
                                )?
                                .collect::<rusqlite::Result<Vec<_>>>()?;
                            assert!(
                                plan.iter()
                                    .any(|s| s.contains("USING COVERING INDEX ask_requests_list_")),
                                "{plan:?}"
                            );
                            assert!(
                                !plan.iter().any(|s| s.starts_with("SCAN ask_requests")),
                                "{plan:?}"
                            );
                            let sorted = plan
                                .iter()
                                .filter(|s| s.contains("TEMP B-TREE") && s.contains("ORDER BY"))
                                .count();
                            let routed = plan
                                .iter()
                                .filter(|s| {
                                    s.contains("ask_open_supervisor_idx (supervisor_agent_id=?")
                                })
                                .count();
                            assert_eq!(
                                (sorted, routed),
                                if state == "open" && matches!(scope, AskListScope::HeadUser { .. })
                                {
                                    (1, 1)
                                } else {
                                    (0, 0)
                                },
                                "only the few open questions routed to a head are sorted: {plan:?}"
                            );
                            if matches!(scope, AskListScope::HeadUser { .. }) {
                                assert_eq!(
                                    plan.iter()
                                        .filter(|s| s.starts_with("SEARCH ask_requests ")
                                            && s.contains(
                                                "ask_requests_list_head_user_idx (asker_agent_id=?"
                                            ))
                                        .count(),
                                    2,
                                    "{plan:?}"
                                );
                                assert!(
                                    !plan.iter().any(|s| s
                                        .contains("sqlite_autoindex_ask_requests_1")
                                        || s.contains("manager_task")
                                        || s.contains("session_scope")
                                        || s.contains("agent_sidekick_work")),
                                    "ownership is decided per session, not in the list: {plan:?}"
                                );
                            } else {
                                assert!(
                                    !plan.iter().any(|s| s.contains("TEMP B-TREE")),
                                    "{plan:?}"
                                );
                            }
                            eprintln!("{state}, after={}: {plan:?}", after.is_some());
                        }
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn ask_list_filtered_queries_seek_caller_ranges_for_rows_and_totals() {
        let store = fresh_store("ask-list-filter-plans");
        let after = AskListKey {
            asked_at: 25,
            request_id: "probe".into(),
        };
        store
            .with_conn(|conn| {
                let scope = AskListScope::HeadUser {
                    session: "session-a",
                    agent: "head",
                };
                for state in ["open", "answered", "all", "dismissed"] {
                    for to in [None, Some(AskListTo::User), Some(AskListTo::Me)] {
                        for words in [None, Some("[\"release\",\"name\"]")] {
                            for (count, after) in
                                [(true, None), (false, None), (false, Some(&after))]
                            {
                                let sql = if count {
                                    format!(
                                        "SELECT count(*) FROM ({})",
                                        filtered_selection(
                                            scope,
                                            state,
                                            to,
                                            false,
                                            words.is_some()
                                        )
                                    )
                                } else {
                                    list_sql(scope, state, to, after.is_some(), words.is_some())
                                };
                                let plan = conn
                                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                                    .query_map(
                                        bindings(
                                            scope,
                                            &EarlierSessions::default(),
                                            after,
                                            to,
                                            words,
                                        ),
                                        |row| row.get::<_, String>(3),
                                    )?
                                    .collect::<rusqlite::Result<Vec<_>>>()?;
                                assert!(
                                    !plan
                                        .iter()
                                        .any(|step| step.starts_with("SCAN ask_requests")),
                                    "{sql}: {plan:?}"
                                );
                                for (index, present) in [
                                    (
                                        "ask_requests_list_asker_idx (asker_session_id=?",
                                        to != Some(AskListTo::Me),
                                    ),
                                    (
                                        "ask_requests_list_head_user_idx (asker_agent_id=?",
                                        to != Some(AskListTo::Me),
                                    ),
                                    (
                                        "ask_requests_list_parent_idx (parent_session_id=?",
                                        to != Some(AskListTo::User),
                                    ),
                                    (
                                        "ask_open_supervisor_idx (supervisor_agent_id=?",
                                        to != Some(AskListTo::User) && state == "open",
                                    ),
                                ] {
                                    assert_eq!(
                                        plan.iter()
                                            .any(|step| step.starts_with("SEARCH ask_requests")
                                                && step.contains(index)),
                                        present,
                                        "{sql}: {plan:?}"
                                    );
                                }
                            }
                        }
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    /// A head's asks from its earlier sessions are kept forever, so a list may do
    /// only a little work for each of them. Finding out whether a session was the
    /// head's own takes several lookups and must happen once per session.
    #[test]
    fn head_ask_list_decides_ownership_once_per_session() {
        let store = fresh_store("ask-list-ownership-steps");
        store
            .register_inbox_test_head("own-head", "opencode", "bound-session")
            .unwrap();
        let add = |from: i64, to: i64, agent: Option<&str>, sessions: [&str; 3]| {
            store
                .with_board_write_for_test(|conn| {
                    let mut insert = conn.prepare(
                        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,
                             asker_agent_id,question,asked_at,answered_at)
                         VALUES (?1,'user',?2,?3,'q',?4,?4)",
                    )?;
                    for n in from..to {
                        let session = sessions[n as usize % sessions.len()];
                        insert.execute(params![format!("ask-{n:05}"), session, agent, n])?;
                    }
                    // Filing fills in a missing agent; asks from before that kept none.
                    conn.execute(
                        "UPDATE ask_requests SET asker_agent_id=?1 WHERE asked_at>=?2",
                        params![agent, from],
                    )?;
                    Ok(())
                })
                .unwrap();
        };
        let scope = AskListScope::HeadUser {
            session: "session-a",
            agent: "own-head",
        };
        let measure = || {
            store
                .with_conn_mut(|conn| {
                    let steps = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0));
                    let seen = steps.clone();
                    conn.progress_handler(
                        1,
                        Some(move || {
                            seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            false
                        }),
                    )?;
                    let earlier = earlier_sessions(conn, scope, "all")?;
                    let count: i64 = conn.query_row(
                        &format!("SELECT count(*) FROM ({})", selection(scope, "all")),
                        bindings(scope, &earlier, None, None, None),
                        |row| row.get(0),
                    )?;
                    conn.progress_handler(0, None::<fn() -> bool>)?;
                    Ok((count, steps.load(std::sync::atomic::Ordering::Relaxed)))
                })
                .unwrap()
        };

        for (agent, sessions, base) in [
            (Some("own-head"), ["first", "second", "third"], 0),
            (
                None,
                ["bound-session", "alfonso:bound-session", "unknown"],
                100_000,
            ),
        ] {
            add(base, base + 90, agent, sessions);
            let (few, few_steps) = measure();
            add(base + 90, base + 990, agent, sessions);
            let (many, many_steps) = measure();
            let added = if agent.is_some() { 900 } else { 600 };
            assert_eq!(many - few, added, "{agent:?}");
            let per_ask = (many_steps - few_steps) / 900;
            assert!(per_ask <= 60, "{per_ask} steps per further ask, {agent:?}");
        }
    }
}
