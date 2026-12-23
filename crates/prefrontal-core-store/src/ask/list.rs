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

pub(crate) fn selection(scope: AskListScope<'_>, state: &str) -> String {
    selection_with_boundary(scope, state, "")
}

fn selection_with_boundary(scope: AskListScope<'_>, state: &str, boundary: &str) -> String {
    let state = match state {
        "open" => "answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
        "answered" => "(answered_at IS NOT NULL OR auto_proceeded_at IS NOT NULL)",
        "all" => "1",
        _ => "0",
    };
    let branch = |index: &str, audience: &str| {
        format!(
            "SELECT request_id, asked_at FROM ask_requests INDEXED BY {index}
             WHERE {audience} AND {state}{boundary}"
        )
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
            let mut sql = format!(
                "{} UNION ALL {}",
                branch(
                    "ask_requests_list_asker_idx",
                    "asker_session_id = ?1 AND recipient_kind IN ('user','supervisor')"
                ),
                branch(
                    "ask_requests_list_parent_idx",
                    "parent_session_id = ?1 AND recipient_kind = 'parent_session'"
                )
            );
            if matches!(scope, AskListScope::HeadUser { .. }) {
                let owns = super::ownership::head_ownership_sql("ask_requests.request_id", "?2");
                for attribution in ["asker_agent_id = ?2", "asker_agent_id IS NULL"] {
                    sql.push_str(" UNION ALL ");
                    sql.push_str(&branch(
                        "ask_requests_list_head_user_idx",
                        &format!(
                            "asker_session_id != ?1 AND recipient_kind = 'user' AND task_id IS NULL
                             AND {attribution} AND ({owns})"
                        ),
                    ));
                }
            }
            sql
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
    after: Option<&'a AskListKey>,
) -> impl rusqlite::Params + 'a {
    use rusqlite::types::{ToSqlOutput, ValueRef};
    let agent = match scope {
        AskListScope::HeadUser { agent, .. } => Some(agent),
        _ => None,
    };
    rusqlite::params_from_iter(
        [
            Some(ValueRef::Text(session(scope).as_bytes())),
            agent.map(|agent| ValueRef::Text(agent.as_bytes())),
            after.map(|key| ValueRef::Integer(key.asked_at)),
            after.map(|key| ValueRef::Text(key.request_id.as_bytes())),
        ]
        .into_iter()
        .flatten()
        .map(ToSqlOutput::Borrowed),
    )
}

fn list_sql(scope: AskListScope<'_>, state: &str, after: bool) -> String {
    let boundary = match (after, scope) {
        (false, _) => "",
        (true, AskListScope::HeadUser { .. }) => " AND (asked_at, request_id) < (?3, ?4)",
        (true, _) => " AND (asked_at, request_id) < (?2, ?3)",
    };
    format!(
        "{} ORDER BY asked_at DESC, request_id DESC LIMIT {}",
        selection_with_boundary(scope, state, boundary),
        ASK_LIST_LIMIT + 1,
    )
}

pub(super) fn listed_asks_in(
    conn: &Connection,
    scope: AskListScope<'_>,
    state: &str,
    after: Option<&AskListKey>,
) -> rusqlite::Result<(Vec<AskRequest>, bool)> {
    // Select only keys from covering indexes before reading the bounded set of
    // full records. The count query never reads question or answer payloads.
    let mut statement = conn.prepare(&list_sql(scope, state, after.is_some()))?;
    let ids = statement
        .query_map(bindings(scope, after), |row| row.get::<_, String>(0))?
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
        self.with_read(|conn| {
            let (asks, has_more) = listed_asks_in(conn, scope, state, after)?;
            let rows = ask_wire_projections_in(conn, &asks)?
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

    pub fn count_ask_list(
        &self,
        scope: AskListScope<'_>,
        state: &str,
    ) -> Result<usize, AskStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("SELECT count(*) FROM ({})", selection(scope, state)),
                bindings(scope, None),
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
                            let sql = list_sql(scope, state, after.is_some());
                            let plan = conn
                                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                                .query_map(bindings(scope, after), |row| row.get::<_, String>(3))?
                                .collect::<rusqlite::Result<Vec<_>>>()?;
                            assert!(
                                plan.iter()
                                    .any(|s| s.contains("USING COVERING INDEX ask_requests_list_")),
                                "{plan:?}"
                            );
                            assert!(
                                !plan.iter().any(|s| s.starts_with("SCAN ask_requests")
                                    || (s.contains("TEMP B-TREE") && s.contains("ORDER BY"))),
                                "{plan:?}"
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
                                assert_eq!(
                                    plan.iter().filter(|s| s.contains("SEARCH a USING INDEX sqlite_autoindex_ask_requests_1 (request_id=?)")).count(),
                                    2,
                                    "{plan:?}"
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
}
