use std::{collections::BTreeMap, fs, path::Path};

use proc_macro2::{Delimiter, TokenStream, TokenTree};
use rusqlite::{config::DbConfig, params_from_iter, types::Value, Connection, StatementStatus};

use crate::manager::delivery_backfill::{
    COMPLETED_TASK_MISSING_DELIVERY_SQL, LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL,
};
use crate::room_hub::wakes::CONCATENATED_WAKE_BATCH_SQL;

fn walk_sources(root: &Path, relative: &Path, visit: &mut impl FnMut(&Path, &str)) {
    for entry in fs::read_dir(root.join(relative)).unwrap() {
        let entry = entry.unwrap();
        let file = relative.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            if entry.file_name() != "tests" {
                walk_sources(root, &file, visit);
            }
        } else if matches!(
            file.extension().and_then(|ext| ext.to_str()),
            Some("rs" | "sql")
        ) && entry.file_name() != "tests.rs"
            && !file.to_string_lossy().ends_with("_tests.rs")
        {
            visit(&file, &fs::read_to_string(entry.path()).unwrap());
        }
    }
}

fn rust_string(token: &TokenTree) -> Option<String> {
    let TokenTree::Literal(lit) = token else {
        return None;
    };
    syn::parse_str::<syn::LitStr>(&lit.to_string())
        .ok()
        .map(|s| s.value())
}

fn visit_literals(tokens: TokenStream, visit: &mut impl FnMut(String)) {
    for token in tokens {
        match token {
            // TokenStream represents Rust doc comments as string attributes.
            TokenTree::Group(group)
                if group.delimiter() == Delimiter::Bracket
                    && matches!(group.stream().into_iter().next(), Some(TokenTree::Ident(ident)) if ident == "doc") =>
                {}
            TokenTree::Group(group) => visit_literals(group.stream(), visit),
            _ => {
                if let Some(sql) = rust_string(&token) {
                    visit(sql);
                }
            }
        }
    }
}

fn constant_initializer(tokens: TokenStream, name: &str) -> Option<TokenStream> {
    let tokens: Vec<_> = tokens.into_iter().collect();
    for (i, token) in tokens.iter().enumerate() {
        if matches!(token, TokenTree::Ident(ident) if ident == "const")
            && matches!(tokens.get(i + 1), Some(TokenTree::Ident(ident)) if ident == name)
        {
            let mut ty = tokens[i + 2..].iter();
            ty.find(|token| matches!(token, TokenTree::Punct(p) if p.as_char() == '='))?;
            return Some(
                ty.take_while(|token| !matches!(token, TokenTree::Punct(p) if p.as_char() == ';'))
                    .cloned()
                    .collect(),
            );
        }
        if let TokenTree::Group(group) = token {
            if let Some(value) = constant_initializer(group.stream(), name) {
                return Some(value);
            }
        }
    }
    None
}

fn string_constant(tokens: TokenStream, name: &str) -> Option<String> {
    rust_string(&constant_initializer(tokens, name)?.into_iter().next()?)
}

fn expand(conn: &Connection, root: &Path, file: &Path, sql: &str) -> Vec<String> {
    let name = file
        .to_str()
        .unwrap()
        .replace(std::path::MAIN_SEPARATOR, "/");
    let constant = |file: &Path, key: &str| {
        let source = fs::read_to_string(root.join(file)).unwrap();
        string_constant(source.parse().unwrap(), key).unwrap_or_else(|| panic!("{file:?}: {key}"))
    };
    let local = |key: &str| constant(file, key);
    let replace_constants = |mut sql: String, keys: &[&str]| {
        for key in keys {
            sql = sql.replace(&format!("{{{key}}}"), &local(key));
        }
        sql
    };
    let one = |keys: &[&str]| vec![replace_constants(sql.to_owned(), keys)];
    match name.as_str() {
        "ask/tool_completion.rs" => one(&["READY"]),
        "awaited_work/retention.rs" => vec![
            sql.replace("{source}", "awaited_work")
                .replace("{eligible}", &local("PRUNABLE_ITEM")),
            sql.replace("{source}", &local("CLEAR_SOURCE"))
                .replace("{eligible}", &local("CLEARABLE_PAYLOAD")),
        ],
        "change_journal/ask_watch.rs" => {
            use crate::AppAskScope::{Caller, PendingUser};
            let select = constant(Path::new("change_journal.rs"), "ASK_TOKEN_SELECT");
            [
                PendingUser {
                    asker_session: None,
                },
                PendingUser {
                    asker_session: Some("session"),
                },
                Caller {
                    session: "session",
                    is_head: true,
                    state: "open",
                },
            ]
            .map(|scope| {
                sql.replace("{predicate}", scope.query_filter().0)
                    .replace("{ASK_TOKEN_SELECT}", &select)
            })
            .to_vec()
        }
        "consult.rs" => one(&["ELIGIBLE"]),
        "consult_stall.rs" => vec![replace_constants(
            sql.replace(
                "{OWNER_PARK_ASK_SQL}",
                crate::spec_decision::OWNER_PARK_ASK_SQL,
            ),
            &["STALL_CANDIDATE", "NAMED_WAIT"],
        )],
        "entorhinal_session_sync.rs" => one(&["BROCA_SESSION_TASK", "SESSION_ENDED_PREDICATE"]),
        // The LIMIT literals are suffixes; check the complete SQL the store prepares.
        "manager/delivery_backfill.rs"
            if LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL.ends_with(sql) =>
        {
            vec![LIST_COMPLETED_WORK_MISSING_DELIVERY_SQL.to_owned()]
        }
        "manager/delivery_backfill.rs" if COMPLETED_TASK_MISSING_DELIVERY_SQL.ends_with(sql) => {
            vec![COMPLETED_TASK_MISSING_DELIVERY_SQL.to_string()]
        }
        "owned_execution_stall/retention.rs" if sql.trim_start().starts_with("FROM") => {
            // Each concat contains a distinct LIMIT-bearing suffix.
            crate::owned_execution_stall::CONCATENATED_PAGE_SQL
                .iter()
                .filter(|query| query.ends_with(sql))
                .map(|query| (*query).to_owned())
                .collect()
        }
        "peer_thread.rs" => crate::peer_thread::cached_page_variants().to_vec(),
        "room_hub/request_retention.rs" => {
            vec![crate::room_hub::request_retention::CANDIDATES_SQL.to_owned()]
        }
        "room_hub/wakes.rs"
            if CONCATENATED_WAKE_BATCH_SQL
                .iter()
                .any(|query| query.ends_with(sql)) =>
        {
            CONCATENATED_WAKE_BATCH_SQL
                .iter()
                .filter(|query| query.ends_with(sql))
                .map(|query| (*query).to_owned())
                .collect()
        }
        "rooms/wait_reads.rs" if sql.contains("{author}") => [
            "NULL".to_owned(),
            crate::room_residence_identity::event_author_agent_sql("e"),
        ]
        .map(|author| sql.replace("{author}", &author))
        .to_vec(),
        "spent_row_retention.rs" => crate::spent_row_retention::CONCATENATED_PAGE_SQL
            .iter()
            .filter(|query| query.ends_with(sql))
            .map(|query| (*query).to_owned())
            .collect(),
        "task_read.rs" if sql.contains("{column}") => crate::task_read::REVISION_SQL.to_vec(),
        _ => crate::forced_index_tests::variants(conn, file, sql),
    }
}

fn cached_literals(
    root: &Path,
    file: &Path,
    tokens: TokenStream,
    source: &TokenStream,
    visit: &mut impl FnMut(String),
) {
    let mut tokens = tokens.into_iter().peekable();
    let mut skip_test_module = false;
    while let Some(token) = tokens.next() {
        if matches!(&token, TokenTree::Ident(ident) if ident == "prepare_cached") {
            if let Some(TokenTree::Group(group)) = tokens.peek() {
                cached_argument(root, file, group.stream(), source, visit);
            }
        }
        if let TokenTree::Group(group) = token {
            if group.delimiter() == Delimiter::Bracket
                && group.stream().to_string().replace(' ', "") == "cfg(test)"
            {
                skip_test_module = true;
            } else if group.delimiter() == Delimiter::Brace && skip_test_module {
                skip_test_module = false;
            } else {
                cached_literals(root, file, group.stream(), source, visit);
            }
        } else if matches!(token, TokenTree::Punct(p) if p.as_char() == ';') {
            skip_test_module = false;
        }
    }
}

fn cached_argument(
    root: &Path,
    file: &Path,
    tokens: TokenStream,
    source: &TokenStream,
    visit: &mut impl FnMut(String),
) {
    let mut tokens = tokens.into_iter();
    while let Some(token) = tokens.next() {
        match token {
            TokenTree::Ident(ident) if ident == "format" => {
                // Rendered helper variants are added separately below.
                return;
            }
            TokenTree::Ident(ident) if ident == "include_str" || ident == "concat" => {
                if let Some(sql) = static_sql(
                    root,
                    file,
                    std::iter::once(TokenTree::Ident(ident))
                        .chain(tokens)
                        .collect(),
                ) {
                    visit(sql);
                }
                return;
            }
            TokenTree::Ident(ident) => {
                let name = ident.to_string();
                if name.starts_with(|c: char| c.is_ascii_uppercase()) {
                    if let Some(sql) = constant_initializer(source.clone(), &name)
                        .and_then(|tokens| static_sql(root, file, tokens))
                    {
                        visit(sql);
                    }
                }
            }
            TokenTree::Group(group) => cached_argument(root, file, group.stream(), source, visit),
            token => {
                if let Some(sql) = rust_string(&token) {
                    visit(sql);
                }
            }
        }
    }
}

fn static_sql(root: &Path, file: &Path, tokens: TokenStream) -> Option<String> {
    let tokens: Vec<_> = tokens.into_iter().collect();
    match tokens.as_slice() {
        [token] => rust_string(token),
        [TokenTree::Ident(name), TokenTree::Punct(bang), TokenTree::Group(args)]
            if bang.as_char() == '!' =>
        {
            if name == "include_str" {
                let path = rust_string(&args.stream().into_iter().next()?)?;
                Some(fs::read_to_string(root.join(file.parent().unwrap()).join(path)).unwrap())
            } else if name == "concat" {
                let args: Vec<_> = args.stream().into_iter().collect();
                args.split(|token| matches!(token, TokenTree::Punct(p) if p.as_char() == ','))
                    .filter(|part| !part.is_empty())
                    .map(|part| static_sql(root, file, part.iter().cloned().collect()))
                    .collect()
            } else {
                None
            }
        }
        _ => None,
    }
}

fn run_cached(conn: &Connection, sql: &str, values: &[Value]) -> rusqlite::Result<(i32, i32)> {
    let mut stmt = conn.prepare_cached(sql)?;
    let writes = !stmt.readonly();
    if writes {
        // Each run sees the same starting data, including writes with RETURNING.
        conn.execute_batch("SAVEPOINT cache_probe")?;
    }
    let result = (|| {
        let mut rows = stmt.query(params_from_iter(values))?;
        while rows.next()?.is_some() {}
        Ok(())
    })();
    if writes {
        conn.execute_batch("ROLLBACK TO cache_probe; RELEASE cache_probe")?;
    }
    match result {
        // Synthetic bindings can violate a write constraint after SQLite has
        // stepped the statement. Still check its run and re-prepare counters.
        Err(rusqlite::Error::SqliteFailure(error, _))
            if writes && error.code == rusqlite::ErrorCode::ConstraintViolation => {}
        other => other?,
    }
    Ok((
        stmt.get_status(StatementStatus::Run),
        stmt.get_status(StatementStatus::RePrepare),
    ))
}

fn plan(conn: &Connection, sql: &str, values: &[Value]) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
    let plan = stmt
        .query_map(params_from_iter(values), |row| row.get(3))?
        .collect();
    plan
}

fn bindings_for(sql: &str, count: usize) -> [Vec<Value>; 4] {
    [5, 23, 7, 29].map(|bound| {
        let mut values = vec![Value::Integer(bound); count];
        if sql.starts_with("WITH ask_window AS") {
            values[0] = Value::Text(format!("session-{bound}"));
            values[1] = Value::Integer(1);
            values[2] = Value::Text("open".into());
        }
        if sql.starts_with("WITH awaited_owners") {
            for (slot, value) in values.iter_mut().zip([
                Value::Text(format!("agent-{bound}")),
                Value::Integer(bound),
                Value::Integer(0),
            ]) {
                *slot = value;
            }
        }
        if sql.contains("FROM inbox_item") && sql.contains("principal=+?1") {
            let (principal, source, kind) = if bound == 5 {
                ("user", "user_message", "head")
            } else {
                ("core", "worker_completion", "worker")
            };
            for (slot, text) in
                values
                    .iter_mut()
                    .zip([principal, source, kind, &format!("test-target-{bound}")])
            {
                *slot = Value::Text(text.into());
            }
        }
        if sql.contains("lane = +?2") {
            values[0] = Value::Text(format!("agent-{bound}"));
            values[1] = Value::Text(if bound == 5 { "status" } else { "artifacts" }.into());
            values[2] = Value::Text("current".into());
            values[3] = Value::Integer(i64::from(bound == 5));
        }
        if sql.contains("LIMIT +:limit") {
            values[0] = Value::Text(format!("from-{bound}"));
            values[1] = Value::Text(format!("to-{bound}"));
            if count > 3 {
                values[3] = Value::Text(format!("anchor-{bound}"));
            }
        }
        if sql.contains("FROM manager_task t") {
            if sql.contains("session_id=+?1") {
                values[0] = Value::Text(format!("cache-session-{bound}"));
            } else if sql.contains("background_task_id=+?1") {
                values[0] = Value::Text(format!("cache-task-{bound}"));
            }
        }
        values
    })
}

fn is_dml(mut sql: &str) -> bool {
    loop {
        let start = sql.trim_start();
        sql = if let Some(comment) = start.strip_prefix("--") {
            comment.split_once('\n').map_or("", |(_, rest)| rest)
        } else if let Some(comment) = start.strip_prefix("/*") {
            comment.split_once("*/").map_or("", |(_, rest)| rest)
        } else {
            break;
        };
    }
    sql.split_whitespace().next().is_some_and(|first| {
        ["SELECT", "WITH", "INSERT", "UPDATE", "DELETE", "REPLACE"]
            .iter()
            .any(|keyword| first.eq_ignore_ascii_case(keyword))
    })
}

fn partial_index_values(conn: &Connection) -> rusqlite::Result<Vec<Value>> {
    let mut values = vec![
        Value::Text("ab%".into()),
        Value::Integer(0),
        Value::Integer(1),
    ];
    let mut indexes =
        conn.prepare("SELECT sql FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL")?;
    for sql in indexes.query_map([], |row| row.get::<_, String>(0))? {
        let sql = sql?;
        let normalized = sql.replace(['\n', '\r', '\t'], " ");
        if let Some(at) = normalized.to_ascii_uppercase().find(" WHERE ") {
            for (i, part) in sql[at + " WHERE ".len()..].split('\'').enumerate() {
                if i % 2 == 1 {
                    let value = Value::Text(part.to_owned());
                    if !values.contains(&value) {
                        values.push(value);
                    }
                } else {
                    for n in part
                        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
                        .filter_map(|word| word.parse::<i64>().ok())
                    {
                        let value = Value::Integer(n);
                        if !values.contains(&value) {
                            values.push(value);
                        }
                    }
                }
            }
        }
    }
    Ok(values)
}

const QPSG: DbConfig = DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG;

fn check_plans(
    conn: &Connection,
    sql: &str,
    bindings: &[Vec<Value>],
    probes: &[Value],
) -> rusqlite::Result<Option<String>> {
    let count = bindings[0].len();
    if count == 0 {
        return Ok(None);
    }
    let probe_bindings = probes.iter().map(|value| vec![value.clone(); count]);
    let cases = bindings.iter().cloned().chain(probe_bindings);
    let configured = conn.db_config(QPSG)?;
    let plans = |enabled| {
        conn.set_db_config(QPSG, enabled)?;
        cases
            .clone()
            .map(|values| plan(conn, sql, &values))
            .collect::<rusqlite::Result<Vec<_>>>()
    };
    let before = plans(false);
    let after = plans(true);
    conn.set_db_config(QPSG, configured)?;
    for (values, (before, after)) in cases.zip(before?.into_iter().zip(after?)) {
        if before != after {
            return Ok(Some(format!(
                "plan changed for {values:?}:\n  before: {before:?}\n  after: {after:?}"
            )));
        }
    }
    Ok(None)
}

#[test]
fn cached_statements_keep_plans_and_do_not_reprepare() {
    let scratch = crate::ScratchDir::new("statement-cache-census");
    let store = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "statement-cache-census",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    store.prepare_archive_payload_indexes().unwrap();
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    store.prepare_sidekick_journal_retention_indexes().unwrap();
    store.prepare_persona_render_age_index().unwrap();
    store.prepare_mason_anchor_index().unwrap();
    store.prepare_consult_snapshot_indexes().unwrap();
    store.prepare_waiting_review_indexes().unwrap();
    store.prepare_room_unread_index().unwrap();
    store
        .with_conn(|conn| {
            let archive = crate::payload_archive::open_archive_for_test(conn)?;
            // A restore reads the store that was on this computer under this name.
            conn.execute(
                "ATTACH DATABASE ?1 AS restore_here",
                [scratch.join("store.db").to_string_lossy()],
            )?;
            conn.execute_batch(
                "INSERT INTO manager_task(background_task_id,session_id,status_snapshot,task_state,time_created,time_updated)
                 VALUES('cache-task-5','cache-session-5','running','running',1,1),
                        ('cache-task-23','cache-session-23','running','running',1,1),
                        ('cache-task-7','cache-session-7','running','running',1,1),
                        ('cache-task-29','cache-session-29','running','running',1,1)",
            )?;
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
            let mut statements = BTreeMap::new();
            let mut errors = Vec::new();
            walk_sources(&root, Path::new(""), &mut |file, source| {
                let mut visit_rendered = |sql: String| {
                    let start = sql.trim_start();
                    if !(sql.contains("LIMIT +?") || sql.contains("LIMIT +:")
                        || ((start.starts_with("SELECT") || start.starts_with("WITH task AS")
                            || start.starts_with("FROM manager_task t JOIN manager_task_run_observation"))
                            && (sql.contains("=+?") || sql.contains("= +?"))))
                    {
                        return;
                    }
                    for sql in expand(conn, &root, file, &sql) {
                        statements.insert(sql.trim().to_owned(), file.to_owned());
                    }
                };
                // Include rendered queries assembled by helpers as well as SQL
                // passed as a literal or constant to prepare_cached.
                if file.extension().is_some_and(|ext| ext == "sql") {
                    visit_rendered(source.to_owned());
                } else if source.contains("LIMIT +") || source.contains("prepare_cached") {
                    let tokens: TokenStream = source.parse().unwrap();
                    visit_literals(tokens.clone(), &mut visit_rendered);
                    cached_literals(&root, file, tokens.clone(), &tokens, &mut |sql| {
                        if is_dml(&sql) {
                            statements.insert(sql.trim().to_owned(), file.to_owned());
                        }
                    });
                }
            });
            let probes = partial_index_values(conn)?;
            assert!(probes.contains(&Value::Text("worktree_retention_notice".into())));
            let mut queries = 0;
            for (sql, file) in statements {
                let check = |conn: &Connection| -> Result<(), String> {
                    let count = conn.prepare(&sql).map_err(|error| error.to_string())?.parameter_count();
                    let bindings = bindings_for(&sql, count);
                    conn.flush_prepared_statement_cache();
                    let mut previous_runs = 0;
                    let mut reprepares = 0;
                    for (pass, values) in (1..=4).zip(&bindings) {
                        let (runs, count) = run_cached(conn, &sql, values).map_err(|error| error.to_string())?;
                        // SQLite counts triggered subprograms too. The run count
                        // must advance each time we retrieve and step the statement.
                        if runs <= previous_runs {
                            return Err(format!("pass {pass}: run count did not advance ({previous_runs} to {runs})"));
                        }
                        previous_runs = runs;
                        reprepares = count;
                    }
                    if reprepares != 0 {
                        return Err(format!("{reprepares} re-prepares in four runs"));
                    }
                    if let Some(change) = check_plans(conn, &sql, &bindings, &probes).map_err(|error| error.to_string())? {
                        return Err(change);
                    }
                    Ok(())
                };
                queries += 1;
                let result = if file == Path::new("board_generations.rs") && conn.prepare(&sql).is_err() {
                    // The historical board code identifies owners by harness and session,
                    // columns no store schema has any more, so it cannot be prepared.
                    Ok(())
                } else if file == Path::new("payload_archive/orphan_sweep.rs")
                    && sql == "DELETE FROM blob WHERE sha256=?1"
                {
                    // The sweep deletes blobs from archive.db, not store.db.
                    check(&archive)
                } else {
                    check(conn)
                };
                if let Err(error) = result {
                    errors.push(format!("{file:?}: {error}\n{}", sql.lines().next().unwrap_or_default()));
                }
            }
            assert!(queries >= 118, "only {queries} cached statements found");
            eprintln!("checked {queries} cached statements, {} partial-index and LIKE probe values", probes.len());
            assert!(
                errors.is_empty(),
                "{}\n{}",
                errors.len(),
                errors.join("\n\n")
            );
            Ok(())
        })
        .unwrap();
}
