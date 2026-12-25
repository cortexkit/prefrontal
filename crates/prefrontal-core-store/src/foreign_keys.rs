//! Migration-scoped boot validation and the one-shot reader validation after boot.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cortexkit_store::{Migration, MigrationOutcome, SqliteStore, StoreError};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::Connection;

use crate::{AlfonsoCoreStore, CoreStoreError};

mod added_column;

#[derive(Clone, Debug, Default)]
pub struct PreStartReport {
    pub tables: BTreeSet<String>,
    pub elapsed: Duration,
    /// Number of per-table checks actually executed, including repeated stages.
    pub checks: usize,
}

/// A successful scan can prove integrity or return offenders. Driver errors
/// remain outside this enum, so an incomplete read cannot become a violation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ForeignKeyScan {
    Clean,
    Violations(CoreStoreError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BackgroundOutcome {
    Clean,
    Violations(String),
    Incomplete(String),
}

#[derive(Clone, Debug)]
pub struct BackgroundReport {
    pub completed_at_ms: i64,
    pub elapsed: Duration,
    pub attempts: usize,
    pub outcome: BackgroundOutcome,
}

impl BackgroundReport {
    pub fn failure_summary(&self) -> Option<String> {
        match &self.outcome {
            BackgroundOutcome::Clean => None,
            BackgroundOutcome::Violations(error) => Some(error.clone()),
            BackgroundOutcome::Incomplete(error) => Some(format!(
                "foreign key check could not finish after {} attempts: {error}",
                self.attempts
            )),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct MigrationChecks {
    written: Arc<Mutex<Writes>>,
    applied: Arc<AtomicBool>,
    report: Arc<Mutex<PreStartReport>>,
}

#[derive(Clone, Default)]
struct Writes {
    tables: BTreeSet<String>,
    updates: BTreeMap<String, BTreeSet<String>>,
    alters: BTreeMap<String, usize>,
}

impl Writes {
    fn record(&mut self, table: &str, column: Option<&str>) {
        let table = table.to_ascii_lowercase();
        if let Some(column) = column {
            self.updates
                .entry(table)
                .or_default()
                .insert(column.to_owned());
        } else {
            self.tables.insert(table);
        }
    }

    fn merge(&mut self, other: Self) {
        self.tables.extend(other.tables);
        // An ALTER whose catalog comparison failed still needs a check.
        self.tables.extend(
            other
                .alters
                .into_keys()
                .map(|name| name.to_ascii_lowercase()),
        );
        for (table, columns) in other.updates {
            self.updates.entry(table).or_default().extend(columns);
        }
    }

    fn tables_to_check(&self, conn: &Connection) -> rusqlite::Result<BTreeSet<String>> {
        // Resolve columns after the migration, against the schema the checks will use.
        let mut whole_tables = self.tables.clone();
        whole_tables.extend(self.alters.keys().map(|name| name.to_ascii_lowercase()));
        let mut schema =
            conn.prepare("SELECT name, sql FROM main.sqlite_schema WHERE type='table'")?;
        let mut keys = conn
            .prepare(r#"SELECT "table", "from", "to" FROM pragma_foreign_key_list(?1, 'main')"#)?;
        let mut updates = BTreeMap::new();
        let mut tables = Vec::new();
        let mut rows = schema.query([])?;
        while let Some(row) = rows.next()? {
            let table = row.get::<_, String>(0)?;
            let name = table.to_ascii_lowercase();
            if !whole_tables.contains(&name) {
                if let Some(columns) = self.updates.get(&name) {
                    // A REPLACE conflict can delete a row without an authorizer DELETE event.
                    if row.get::<_, Option<String>>(1)?.is_some_and(|ddl| {
                        has_sql_keyword_sequence(&ddl, ["ON", "CONFLICT", "REPLACE"])
                    }) {
                        whole_tables.insert(name.clone());
                    } else {
                        updates.insert(
                            name.clone(),
                            UpdatedColumns::resolve(conn, &table, columns)?,
                        );
                    }
                }
            }
            let foreign_keys = keys
                .query_map([&table], ForeignKey::read)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            tables.push((table, name, foreign_keys));
        }

        // An UPDATE can change a generated key without assigning to it directly.
        for (_, child, foreign_keys) in &tables {
            for key in foreign_keys {
                if updates
                    .get(child)
                    .is_some_and(|update| update.generated.contains(&key.child_column))
                {
                    whole_tables.insert(child.clone());
                }
                if let Some(column) = &key.parent_column {
                    if updates
                        .get(&key.parent)
                        .is_some_and(|update| update.generated.contains(column))
                    {
                        whole_tables.insert(key.parent.clone());
                    }
                }
            }
        }

        Ok(tables
            .into_iter()
            .filter_map(|(table, name, foreign_keys)| {
                let own_update = updates.get(&name);
                let check = whole_tables.contains(&name)
                    || foreign_keys.iter().any(|key| {
                        own_update.is_some_and(|update| update.names.contains(&key.child_column))
                            || whole_tables.contains(&key.parent)
                            || updates.get(&key.parent).is_some_and(|update| {
                                match &key.parent_column {
                                    Some(column) => update.names.contains(column),
                                    None => update.primary_key,
                                }
                            })
                    });
                check.then_some(table)
            })
            .collect())
    }
}

struct ForeignKey {
    parent: String,
    child_column: String,
    parent_column: Option<String>,
}

impl ForeignKey {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            parent: row.get::<_, String>(0)?.to_ascii_lowercase(),
            child_column: row.get::<_, String>(1)?.to_ascii_lowercase(),
            parent_column: row
                .get::<_, Option<String>>(2)?
                .map(|column| column.to_ascii_lowercase()),
        })
    }
}

fn has_sql_keyword_sequence(sql: &str, keywords: [&str; 3]) -> bool {
    let mut previous = ["", ""];
    for token in sql_tokens(sql) {
        if previous[0].eq_ignore_ascii_case(keywords[0])
            && previous[1].eq_ignore_ascii_case(keywords[1])
            && token.eq_ignore_ascii_case(keywords[2])
        {
            return true;
        }
        previous = [previous[1], token];
    }
    false
}

fn sql_tokens(mut sql: &str) -> impl Iterator<Item = &str> {
    // Keep quoted text and identifiers intact; comments count as whitespace.
    std::iter::from_fn(move || loop {
        sql = sql.trim_start_matches(|c: char| {
            c.is_ascii_whitespace() || matches!(c, '\x0b' | '\u{feff}')
        });
        if let Some(comment) = sql.strip_prefix("--") {
            sql = comment.split_once('\n').map_or("", |(_, rest)| rest);
        } else if let Some(comment) = sql.strip_prefix("/*") {
            sql = comment.split_once("*/").map_or("", |(_, rest)| rest);
        } else {
            let first = *sql.as_bytes().first()?;
            let end = match first {
                b'\'' | b'"' | b'`' => quoted_token_end(sql, first),
                b'[' => quoted_token_end(sql, b']'),
                _ => {
                    // SQLite identifiers include ASCII word characters, '$', and non-ASCII bytes.
                    sql.bytes()
                        .position(|b| {
                            !(b.is_ascii_alphanumeric()
                                || matches!(b, b'_' | b'$')
                                || !b.is_ascii())
                        })
                        .unwrap_or(sql.len())
                        .max(1)
                }
            };
            let (token, rest) = sql.split_at(end);
            sql = rest;
            return Some(token);
        }
    })
}

fn quoted_token_end(sql: &str, closer: u8) -> usize {
    let mut offset = 1;
    while let Some(end) = sql[offset..].bytes().position(|b| b == closer) {
        offset += end + 1;
        if closer == b']' || sql.as_bytes().get(offset) != Some(&closer) {
            return offset;
        }
        offset += 1;
    }
    sql.len()
}

struct UpdatedColumns {
    names: BTreeSet<String>,
    primary_key: bool,
    generated: BTreeSet<String>,
}

impl UpdatedColumns {
    fn resolve(
        conn: &Connection,
        table: &str,
        columns: &BTreeSet<String>,
    ) -> rusqlite::Result<Self> {
        let mut info =
            conn.prepare("SELECT name, pk, hidden FROM pragma_table_xinfo(?1, 'main')")?;
        let info = info
            .query_map([table], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let pk: BTreeSet<_> = info
            .iter()
            .filter(|(_, position, _)| *position > 0)
            .map(|(name, _, _)| name.to_ascii_lowercase())
            .collect();
        let generated = info
            .iter()
            .filter(|(_, _, hidden)| matches!(*hidden, 2 | 3))
            .map(|(name, _, _)| name.to_ascii_lowercase())
            .collect();
        // SQLite reports any spelling of the hidden rowid as uppercase ROWID.
        // Declared columns keep their schema spelling, including a literal ROWID.
        let mut names: BTreeSet<_> = columns
            .iter()
            .filter(|&column| column != "ROWID" || info.iter().any(|(name, _, _)| name == column))
            .map(|column| column.to_ascii_lowercase())
            .collect();
        if columns.contains("ROWID")
            && pk.len() == 1
            && ["rowid", "oid", "_rowid_"].iter().any(|alias| {
                !info
                    .iter()
                    .any(|(name, _, _)| name.eq_ignore_ascii_case(alias))
            })
        {
            // A rowid-backed primary key has no separate primary-key index.
            let indexed_pk: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_index_list(?1, 'main') WHERE origin='pk')",
                [table],
                |row| row.get(0),
            )?;
            if !indexed_pk {
                names.extend(pk.iter().cloned());
            }
        }
        Ok(Self {
            primary_key: !names.is_disjoint(&pk),
            names,
            generated,
        })
    }
}

/// Only installed while a migration runs, before the store is shared. The
/// authorizer sees trigger writes and truncate deletes that update hooks miss.
/// Removing it also expires prepared statements compiled during migration.
pub(crate) struct Capture<'a> {
    conn: &'a mut Connection,
    before: TableCatalog,
    written: Arc<Mutex<Writes>>,
}
impl Deref for Capture<'_> {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}
impl Capture<'_> {
    pub(crate) fn record_catalog_changes(&self) -> rusqlite::Result<()> {
        let after = table_catalog(self.conn)?;
        let mut written = self.written.lock().unwrap();
        // RENAME reports the old name to the authorizer, but the catalog now
        // has the new name. Check foreign keys that reference either name.
        for (one, other) in [(&self.before, &after), (&after, &self.before)] {
            written.tables.extend(
                one.keys()
                    .filter(|name| !other.contains_key(*name))
                    .map(|name| name.to_ascii_lowercase()),
            );
        }
        for (table, count) in std::mem::take(&mut written.alters) {
            let name = table.to_ascii_lowercase();
            if written.tables.contains(&name) {
                continue;
            }
            let before = self.before.get(&table).and_then(Option::as_deref);
            let after = after.get(&table).and_then(Option::as_deref);
            let only_added_non_key_columns = before.zip(after).is_some_and(|(before, after)| {
                added_column::adds_columns_without_foreign_key(before, after, count)
            });
            if !only_added_non_key_columns {
                written.tables.insert(name);
            }
        }
        Ok(())
    }
}
impl Drop for Capture<'_> {
    fn drop(&mut self) {
        let _ = self
            .conn
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
        let _ = self.record_catalog_changes();
    }
}

#[cfg(test)]
thread_local! { static CATALOG_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

type TableCatalog = BTreeMap<String, Option<String>>;

fn table_catalog(conn: &Connection) -> rusqlite::Result<TableCatalog> {
    #[cfg(test)]
    CATALOG_READS.with(|count| count.set(count.get() + 1));
    conn.prepare_cached(
        "SELECT name, sql FROM main.sqlite_schema WHERE type='table' AND name NOT GLOB 'sqlite_*'",
    )?
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
    .collect()
}

impl MigrationChecks {
    pub(crate) fn capture<'a>(&self, conn: &'a mut Connection) -> rusqlite::Result<Capture<'a>> {
        let before = table_catalog(conn)?;
        self.install(conn)?;
        Ok(Capture {
            conn,
            before,
            written: Arc::clone(&self.written),
        })
    }

    fn install(&self, conn: &mut Connection) -> rusqlite::Result<()> {
        let written = Arc::clone(&self.written);
        conn.authorizer(Some(move |context: AuthContext<'_>| {
            // SQLite supplies the database in the ALTER arguments, not the context.
            if let AuthAction::AlterTable {
                database_name: "main",
                table_name,
            } = context.action
            {
                *written
                    .lock()
                    .unwrap()
                    .alters
                    .entry(table_name.to_owned())
                    .or_default() += 1;
                return Authorization::Allow;
            }
            let (database, table, column) = match context.action {
                AuthAction::Insert { table_name }
                | AuthAction::Delete { table_name }
                | AuthAction::CreateTable { table_name }
                | AuthAction::DropTable { table_name } => (context.database_name, table_name, None),
                AuthAction::Update {
                    table_name,
                    column_name,
                } => (context.database_name, table_name, Some(column_name)),
                _ => return Authorization::Allow,
            };
            if database == Some("main")
                && !table.starts_with("sqlite_")
                && table != "cortexkit_schema_version"
            {
                written.lock().unwrap().record(table, column);
            }
            Authorization::Allow
        }))
    }

    fn merge_writes(&self, other: &Self) {
        let written = std::mem::take(&mut *other.written.lock().unwrap());
        self.written.lock().unwrap().merge(written);
    }

    pub(crate) fn check(&self, conn: &Connection, stage: &str) -> rusqlite::Result<()> {
        let written = self.written.lock().unwrap().clone();
        if written.tables.is_empty() && written.updates.is_empty() && written.alters.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let outcome = (|| {
            let tables = written.tables_to_check(conn)?;
            let mut violations = Vec::new();
            for table in &tables {
                let mut report = self.report.lock().unwrap();
                report.tables.insert(table.clone());
                report.checks += 1;
                drop(report);
                collect(conn, Some(table), &mut violations)?;
            }
            refuse(violations, stage)
        })();
        self.report.lock().unwrap().elapsed += start.elapsed();
        outcome
    }

    pub(crate) fn report(&self) -> PreStartReport {
        self.report.lock().unwrap().clone()
    }
}

/// Keep the existing migration runner and its transactions; capture only the
/// SQL it runs, not the recurring boot maintenance between migrations.
pub(crate) struct MigratingStore {
    inner: SqliteStore,
    pub(crate) checks: MigrationChecks,
    /// Set for the store open, where every migration after the baseline must
    /// be listed in `baseline::AFTER`.
    after_guard: bool,
}

impl From<SqliteStore> for MigratingStore {
    fn from(inner: SqliteStore) -> Self {
        Self {
            inner,
            checks: MigrationChecks::default(),
            after_guard: false,
        }
    }
}

impl MigratingStore {
    /// The migrating store the open uses: it refuses a migration whose
    /// namespace `baseline::AFTER` does not list.
    pub(crate) fn for_open(inner: SqliteStore) -> Self {
        Self {
            after_guard: true,
            ..Self::from(inner)
        }
    }
}
impl Deref for MigratingStore {
    type Target = SqliteStore;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}
impl MigratingStore {
    pub(crate) fn migration(
        &self,
        namespace: &str,
        chain_max: u32,
        f: impl FnOnce(&SqliteStore) -> Result<MigrationOutcome, StoreError>,
    ) -> Result<MigrationOutcome, StoreError> {
        // Every migration after the baseline must be listed in baseline::AFTER,
        // which is what lets the open refuse a store a newer build migrated.
        if self.after_guard && !crate::baseline::may_migrate(namespace) {
            return Err(StoreError::Migration(format!(
                "namespace {namespace} migrates at open but has no baseline::AFTER entry"
            )));
        }
        let writes = MigrationChecks::default();
        let before = self.inner.with_conn_mut(|conn| {
            // This check only decides whether to capture writes. Still run the
            // backend for schema initialization, errors and store-ahead reporting.
            if conn
                .prepare_cached(
                    "SELECT coalesce(max(version), 0) FROM cortexkit_schema_version WHERE namespace=?1",
                )
                .and_then(|mut stmt| stmt.query_row([namespace], |row| row.get::<_, u32>(0)))
                .is_ok_and(|recorded| recorded >= chain_max)
            {
                return Ok(None);
            }
            let before = table_catalog(conn)?;
            writes.install(conn)?;
            Ok(Some(before))
        })?;
        let result = f(&self.inner);
        let Some(before) = before else {
            return result;
        };
        let applied = result.as_ref().is_ok_and(|outcome| outcome.applied > 0);
        let cleared = self.inner.with_conn_mut(|conn| {
            if applied {
                drop(Capture {
                    conn,
                    before,
                    written: Arc::clone(&writes.written),
                });
            } else {
                // Always remove the authorizer. The catalog diff is only used
                // when a successful run applied migrations.
                let _ = conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
            }
            Ok(())
        });
        cleared?;
        let result = result?;
        if applied {
            self.checks.applied.store(true, Ordering::Relaxed);
            self.checks.merge_writes(&writes);
        }
        Ok(result)
    }

    pub(crate) fn migrate(
        &self,
        namespace: &str,
        migrations: &[Migration],
    ) -> Result<MigrationOutcome, StoreError> {
        let chain_max = migrations
            .iter()
            .map(|migration| migration.version)
            .max()
            .unwrap_or(0);
        self.migration(namespace, chain_max, |store| {
            store.migrate(namespace, migrations)
        })
    }

    pub(crate) fn with_migration_conn<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.inner.with_conn_mut(|conn| {
            // The caller's boot maintenance still runs on a current store, but
            // its writes join the FK audit only if a migration has applied.
            if !self.checks.applied.load(Ordering::Relaxed) {
                return f(conn);
            }
            let writes = MigrationChecks::default();
            let capture = writes.capture(conn)?;
            let before = capture.total_changes();
            let schema_before: i64 =
                capture.pragma_query_value(None, "schema_version", |row| row.get(0))?;
            let result = f(&capture)?;
            let schema_after: i64 =
                capture.pragma_query_value(None, "schema_version", |row| row.get(0))?;
            drop(capture);
            if conn.total_changes() != before || schema_before != schema_after {
                self.checks.merge_writes(&writes);
            }
            Ok(result)
        })
    }
}

type Violation = (String, Option<i64>, String);
mod background;

#[cfg(test)]
pub(crate) fn covered_probe_plan_sql(conn: &Connection) -> Vec<String> {
    [
        ("inbox_item", 2),
        ("inbox_receipt", 1),
        ("inbox_attempt", 1),
        ("inbox_attempt_member", 2),
        ("attribution_fact", 1),
        ("llm_attempt_body", 1),
        ("agent_sidekick_task_session", 1),
    ]
    .into_iter()
    .flat_map(|(table, count)| {
        let probes = background::covered_queries(conn, table)
            .unwrap_or_else(|err| panic!("checking covered foreign keys for {table}: {err}"))
            .unwrap_or_else(|| panic!("no covered foreign-key plan for {table}"));
        assert_eq!(probes.len(), count, "covered foreign-key plans for {table}");
        probes
    })
    .collect()
}
#[cfg(test)]
thread_local! { static CHECK_QUERIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

fn collect(
    conn: &Connection,
    table: Option<&str>,
    violations: &mut Vec<Violation>,
) -> rusqlite::Result<()> {
    #[cfg(test)]
    CHECK_QUERIES.with(|count| count.set(count.get() + 1));
    let sql = if table.is_some() {
        "SELECT \"table\", rowid, parent FROM pragma_foreign_key_check(?1)"
    } else {
        "SELECT \"table\", rowid, parent FROM pragma_foreign_key_check"
    };
    let mut stmt = conn.prepare(sql)?;
    let map = |row: &rusqlite::Row<'_>| Ok((row.get(0)?, row.get(1)?, row.get(2)?));
    if let Some(table) = table {
        violations.extend(
            stmt.query_map([table], map)?
                .collect::<rusqlite::Result<Vec<_>>>()?,
        );
    } else {
        violations.extend(
            stmt.query_map([], map)?
                .collect::<rusqlite::Result<Vec<_>>>()?,
        );
    }
    Ok(())
}

pub(crate) fn full_check(conn: &Connection, stage: &str) -> rusqlite::Result<()> {
    let mut violations = Vec::new();
    collect(conn, None, &mut violations)?;
    refuse(violations, stage)
}

fn refuse(violations: Vec<Violation>, stage: &str) -> rusqlite::Result<()> {
    if violations.is_empty() {
        return Ok(());
    }
    const SHOWN: usize = 8;
    let listed = violations
        .iter()
        .take(SHOWN)
        .map(|(table, rowid, parent)| match rowid {
            Some(rowid) => format!("{table} rowid {rowid} -> {parent}"),
            None => format!("{table} -> {parent}"),
        })
        .collect::<Vec<_>>()
        .join(", ");
    let more = violations.len().saturating_sub(SHOWN);
    let suffix = if more > 0 {
        format!(" (+{more} more)")
    } else {
        String::new()
    };
    Err(rusqlite::Error::InvalidParameterName(format!(
        "foreign key check after the {stage} migration found {} violation(s): {listed}{suffix}; the store is refused until the referencing rows are repaired",
        violations.len()
    )))
}

impl AlfonsoCoreStore {
    pub fn pre_start_foreign_key_report(&self) -> PreStartReport {
        match &self.store {
            crate::CoreConnection::ReadWrite(store) => store.checks.report(),
            crate::CoreConnection::ReadOnly(_) => PreStartReport::default(),
        }
    }

    /// Full validation uses a pooled committed read snapshot, never the writer.
    pub fn check_foreign_keys(&self) -> Result<(), CoreStoreError> {
        self.with_read(|conn| crate::refuse_foreign_key_violations(conn, "wake_policy"))
    }

    /// Only offender rows produce `Violations`; acquisition, execution and row
    /// decoding failures remain ordinary errors for the caller to retry.
    ///
    /// The scan reads every row of every table with a foreign key, which took
    /// over a minute on a large store with a cold page cache. It runs on its
    /// own read-only connection, inside one read transaction, so it never holds
    /// one of the pooled readers that serve requests. A store without a file
    /// path (in memory) falls back to a pooled reader.
    pub fn scan_foreign_keys(&self) -> Result<ForeignKeyScan, CoreStoreError> {
        let scan = |conn: &rusqlite::Connection| -> rusqlite::Result<Vec<_>> {
            Ok(background::scan(conn)?
                .into_iter()
                .map(|(table, rowid, parent, _)| (table, rowid, parent))
                .collect())
        };
        let violations = match self.open_scan_connection()? {
            Some(conn) => {
                let snapshot = conn
                    .unchecked_transaction()
                    .map_err(crate::breaker_read_error)?;
                scan(&snapshot).map_err(crate::breaker_read_error)?
            }
            None => self.with_read(scan)?,
        };
        Ok(match refuse(violations, "wake_policy") {
            Ok(()) => ForeignKeyScan::Clean,
            Err(error) => {
                let kind = crate::CoreStoreErrorKind::of_driver_error(&error);
                ForeignKeyScan::Violations(CoreStoreError::from_connection(
                    StoreError::Backend(error.to_string()),
                    Some(kind),
                ))
            }
        })
    }

    pub fn background_foreign_key_report(&self) -> Option<BackgroundReport> {
        self.foreign_key_background.lock().unwrap().clone()
    }

    /// The module calls this once after publishing its serving state. Retaining
    /// the result also makes an integrity failure visible to diagnostics queries.
    pub fn record_background_foreign_key_report(&self, report: BackgroundReport) {
        *self.foreign_key_background.lock().unwrap() = Some(report);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ScratchDir;
    use crate::{dev_descriptor, CoreConnection};
    use proc_macro2::{TokenStream, TokenTree};
    use std::{fs, path::Path};

    fn has_update_replace(sql: &str) -> bool {
        has_sql_keyword_sequence(sql, ["UPDATE", "OR", "REPLACE"])
    }

    fn rust_contains_update_replace(tokens: TokenStream) -> bool {
        tokens.into_iter().any(|token| match token {
            TokenTree::Group(group) => rust_contains_update_replace(group.stream()),
            TokenTree::Literal(literal) => syn::parse_str::<syn::LitStr>(&literal.to_string())
                .is_ok_and(|text| has_update_replace(&text.value())),
            _ => false,
        })
    }

    fn scan_migration_sources(dir: &Path, extension: &str, offenders: &mut Vec<String>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                scan_migration_sources(&path, extension, offenders);
            } else if path.extension().is_some_and(|ext| ext == extension) {
                let source = fs::read_to_string(&path).unwrap();
                let found = if extension == "rs" {
                    rust_contains_update_replace(source.parse().unwrap())
                } else {
                    has_update_replace(&source)
                };
                if found {
                    offenders.push(path.display().to_string());
                }
            }
        }
    }

    #[test]
    fn migration_updates_do_not_override_conflicts_with_replace() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut offenders = Vec::new();
        scan_migration_sources(&root.join("migrations"), "sql", &mut offenders);
        // Inspect all Rust SQL literals so newly added inline migration SQL is covered.
        scan_migration_sources(&root.join("src"), "rs", &mut offenders);
        offenders.sort_unstable();
        assert!(
            offenders.is_empty(),
            "{}\nMigration SQL must not use a REPLACE conflict override on UPDATE: \
             MigrationChecks::install cannot see the implicit REPLACE deletes, \
             so the migration foreign-key check cannot be relied on to catch their orphans.",
            offenders.join("\n")
        );
    }

    #[test]
    fn migration_update_replace_guard_matches_sql_keywords_not_text() {
        let update = "uPdAtE";
        assert!(has_update_replace(&format!(
            "{update}\nOR/* conflict */\tRePlAcE t SET x=1"
        )));
        assert!(!has_update_replace(&format!(
            "SELECT '{update} OR REPLACE';"
        )));
        assert!(!has_update_replace("INSERT OR REPLACE INTO t VALUES (1);"));
    }

    fn check_foreign_key_update(
        schema_and_rows: &str,
        migration: &'static str,
    ) -> (rusqlite::Result<()>, PreStartReport) {
        let scratch = ScratchDir::new("fk-migration-update");
        let descriptor = dev_descriptor(
            "fk-update",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let mut store = MigratingStore::from(cortexkit_store::open_sqlite(&descriptor).unwrap());
        // Create the migration bookkeeping table before measuring the update's checks.
        store
            .migrate(
                "probe",
                &[Migration {
                    version: 1,
                    statements: "SELECT 1;",
                }],
            )
            .unwrap();
        store.checks = MigrationChecks::default();
        store
            .with_conn(|conn| {
                conn.execute_batch(schema_and_rows)?;
                conn.pragma_update(None, "foreign_keys", false)
            })
            .unwrap();
        store
            .migrate(
                "probe",
                &[Migration {
                    version: 2,
                    statements: migration,
                }],
            )
            .unwrap();
        let (result, report) = store
            .with_conn(|conn| {
                Ok((
                    store.checks.check(conn, "wake_policy"),
                    store.checks.report(),
                ))
            })
            .unwrap();
        (result, report)
    }

    #[test]
    fn migration_reads_the_catalog_only_when_it_applies_sql() {
        let scratch = ScratchDir::new("fk-migration-catalog");
        let descriptor = dev_descriptor(
            "fk-catalog",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let mut store = MigratingStore::from(cortexkit_store::open_sqlite(&descriptor).unwrap());
        store
            .with_conn(|conn| conn.pragma_update(None, "foreign_keys", false))
            .unwrap();
        let chain = [
            Migration {
                version: 1,
                statements: "CREATE TABLE parent(id INTEGER PRIMARY KEY);
                             CREATE TABLE original_name(parent_id REFERENCES parent(id));
                             INSERT INTO original_name VALUES(7);",
            },
            Migration {
                version: 2,
                statements: "ALTER TABLE original_name RENAME TO new_name;",
            },
        ];
        assert_eq!(store.migrate("probe", &chain[..1]).unwrap().applied, 1);
        for namespace in ["one", "two", "three"] {
            store
                .migrate(
                    namespace,
                    &[Migration {
                        version: 1,
                        statements: "SELECT 1;",
                    }],
                )
                .unwrap();
        }
        store.checks = MigrationChecks::default();
        CATALOG_READS.with(|count| count.set(0));

        for namespace in ["one", "two", "three"] {
            assert_eq!(
                store
                    .migrate(
                        namespace,
                        &[Migration {
                            version: 1,
                            statements: "SELECT 1;"
                        }]
                    )
                    .unwrap()
                    .applied,
                0
            );
        }
        let ahead = store.migrate("probe", &[]).unwrap();
        assert!(ahead.store_ahead());
        assert_eq!(ahead.recorded, 1);
        assert_eq!(CATALOG_READS.with(|count| count.get()), 0);

        assert_eq!(store.migrate("probe", &chain).unwrap().applied, 1);
        assert_eq!(CATALOG_READS.with(|count| count.replace(0)), 2);
        let error = store
            .with_conn(|conn| store.checks.check(conn, "catalog probe"))
            .unwrap_err();
        assert!(
            error.to_string().contains("new_name rowid 1 -> parent"),
            "{error}"
        );

        assert_eq!(store.migrate("probe", &chain).unwrap().applied, 0);
        assert_eq!(CATALOG_READS.with(|count| count.get()), 0);
    }

    #[test]
    fn current_production_store_reopens_without_copying_the_migration_catalog() {
        let scratch = ScratchDir::new("fk-no-catalog-copies");
        let descriptor = dev_descriptor("fk-catalog", scratch.join("store.db").to_string_lossy());
        drop(AlfonsoCoreStore::open_cut_release(&descriptor).unwrap());
        CATALOG_READS.with(|count| count.set(0));
        let reopened = AlfonsoCoreStore::open_cut_release(&descriptor).unwrap();
        assert_eq!(reopened.pre_start_foreign_key_report().checks, 0);
        assert_eq!(CATALOG_READS.with(|count| count.get()), 0);
    }

    #[test]
    fn migration_updating_non_key_column_checks_neither_parent_nor_child() {
        let (result, report) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY, label TEXT DEFAULT 'ON CONFLICT REPLACE',
                                 unused TEXT AS (label) STORED);
             CREATE TABLE child(parent_id REFERENCES parent(id));
             INSERT INTO parent (id, label) VALUES(7, 'before'); INSERT INTO child VALUES(7);",
            "UPDATE parent SET label='after';",
        );
        result.unwrap();
        assert!(report.tables.is_empty(), "unexpected checks: {report:?}");
        assert_eq!(report.checks, 0);
    }

    #[test]
    fn index_only_migration_does_not_widen_foreign_key_checks() {
        let (result, report) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(parent_id INTEGER REFERENCES parent(id));",
            "CREATE INDEX child_by_parent ON child(parent_id);",
        );
        assert!(result.is_ok());
        assert_eq!(report.checks, 0);
        assert!(report.tables.is_empty());

        let (result, report) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(parent_id INTEGER REFERENCES parent(id));",
            "CREATE INDEX child_by_parent ON child(parent_id);
             INSERT INTO child VALUES (5);",
        );
        assert!(result.is_err());
        assert!(report.tables.contains("child"));
    }

    #[test]
    fn migration_adding_non_key_column_checks_no_existing_rows() {
        let schema = "CREATE TABLE parent(id INTEGER PRIMARY KEY);
            INSERT INTO parent VALUES (1);
            CREATE TABLE child(parent_id INTEGER NOT NULL, CHECK (parent_id > 0),
                FOREIGN KEY (parent_id) REFERENCES parent(id));
            INSERT INTO child VALUES (1);";
        let (result, report) = check_foreign_key_update(
            schema,
            "ALTER TABLE child ADD COLUMN anchor_seq INTEGER NOT NULL DEFAULT 0;",
        );
        assert!(result.is_ok());
        assert_eq!(report.checks, 0);

        let (result, report) = check_foreign_key_update(
            schema,
            "ALTER TABLE child ADD COLUMN hold_id TEXT;
             ALTER TABLE child ADD COLUMN refusal_json TEXT;
             ALTER TABLE child ADD COLUMN anchor_seq INTEGER NOT NULL DEFAULT 0;
             CREATE INDEX child_hold ON child(hold_id) WHERE hold_id IS NOT NULL;",
        );
        assert!(result.is_ok());
        assert_eq!(report.checks, 0);

        for migration in [
            "ALTER TABLE child ADD COLUMN alternate_parent INTEGER DEFAULT 5 REFERENCES parent(id);",
            "ALTER TABLE child ADD COLUMN hold_id TEXT;
             ALTER TABLE child ADD COLUMN alternate_parent INTEGER DEFAULT 5 REFERENCES parent(id);",
        ] {
            let (result, report) = check_foreign_key_update(schema, migration);
            assert!(result.is_err());
            assert!(report.tables.contains("child"));
        }

        // Three ALTERs that leave one new column aren't three plain additions.
        let (_, report) = check_foreign_key_update(
            schema,
            "ALTER TABLE child ADD COLUMN hold_id TEXT;
             ALTER TABLE child ADD COLUMN passing TEXT;
             ALTER TABLE child DROP COLUMN passing;",
        );
        assert!(report.tables.contains("child"));

        let (result, report) = check_foreign_key_update(
            schema,
            "ALTER TABLE child ADD COLUMN anchor_seq INTEGER NOT NULL DEFAULT 0;
             UPDATE child SET parent_id=5;",
        );
        assert!(result.is_err());
        assert!(report.tables.contains("child"));
    }

    #[test]
    fn migration_updating_child_foreign_key_column_refuses_missing_parent() {
        let (result, _) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(parent_id REFERENCES parent(id), label TEXT);
             INSERT INTO parent VALUES(7); INSERT INTO child VALUES(7, 'before');",
            "UPDATE child SET PARENT_ID=8, label='after';",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
    }

    #[test]
    fn migration_updating_explicit_parent_key_refuses_orphaned_child() {
        let (result, _) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY, Code TEXT UNIQUE);
             CREATE TABLE child(parent_code REFERENCES PaReNt(CODE));
             INSERT INTO parent VALUES(7, 'before'); INSERT INTO child VALUES('before');",
            "UPDATE PARENT SET code='after';",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> PaReNt"), "{error}");
    }

    #[test]
    fn migration_updating_implicit_composite_parent_key_refuses_orphaned_child() {
        let (result, _) = check_foreign_key_update(
            "CREATE TABLE parent(tenant TEXT, id INTEGER, PRIMARY KEY (tenant, id)) WITHOUT ROWID;
             CREATE TABLE child(tenant TEXT, id INTEGER, FOREIGN KEY (tenant, id) REFERENCES parent);
             INSERT INTO parent VALUES('a', 7); INSERT INTO child VALUES('a', 7);",
            "UPDATE parent SET id=8;",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
    }

    #[test]
    fn migration_updating_implicit_integer_parent_key_by_name_or_rowid_refuses_orphan() {
        for update in [
            "UPDATE parent SET id=8;",
            "UPDATE parent SET rowid=8;",
            "UPDATE parent SET oid=8;",
            "UPDATE parent SET _rowid_=8;",
        ] {
            let (result, _) = check_foreign_key_update(
                "CREATE TABLE parent(id INTEGER PRIMARY KEY);
                 CREATE TABLE child(parent_id REFERENCES parent);
                 INSERT INTO parent VALUES(7); INSERT INTO child VALUES(7);",
                update,
            );
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains("child rowid 1 -> parent"),
                "{update}: {error}"
            );
        }
    }

    #[test]
    fn migration_updating_rowid_checks_an_explicit_reference_to_its_alias() {
        let (result, _) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY, rowid TEXT);
             CREATE TABLE child(parent_id REFERENCES parent(id));
             INSERT INTO parent VALUES(7, 'shadow'); INSERT INTO child VALUES(7);",
            "UPDATE parent SET oid=8;",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
    }

    #[test]
    fn migration_updating_non_key_rowid_checks_neither_parent_nor_child() {
        for definition in [
            "id INTEGER PRIMARY KEY, rowid TEXT",
            "id INTEGER PRIMARY KEY DESC",
        ] {
            let (result, report) = check_foreign_key_update(
                &format!(
                    "CREATE TABLE parent({definition});
                          CREATE TABLE child(parent_id REFERENCES parent);
                          INSERT INTO parent(id) VALUES(7); INSERT INTO child VALUES(7);"
                ),
                "UPDATE parent SET rowid=8;",
            );
            result.unwrap();
            assert!(report.tables.is_empty(), "{definition}: {report:?}");
            assert_eq!(report.checks, 0, "{definition}");
        }
    }

    #[test]
    fn migration_trigger_from_non_key_update_checks_its_foreign_key_update() {
        let (result, _) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY, label TEXT);
             CREATE TABLE child(parent_id REFERENCES parent(id));
             CREATE TRIGGER fanout AFTER UPDATE OF label ON parent
             BEGIN UPDATE child SET parent_id=8; END;
             INSERT INTO parent VALUES(7, 'before'); INSERT INTO child VALUES(7);",
            "UPDATE parent SET label='after';",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
    }

    #[test]
    fn migration_renaming_updated_key_column_still_checks_referencing_tables() {
        let (result, _) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(parent_id REFERENCES parent(id));
             INSERT INTO parent VALUES(7); INSERT INTO child VALUES(7);",
            "UPDATE parent SET id=8; ALTER TABLE parent RENAME COLUMN id TO new_id;",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
    }

    #[test]
    fn migration_updating_unique_column_with_replace_policy_refuses_orphaned_child() {
        let (result, report) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY, label TEXT,
                                 UNIQUE(label) ON /* unique conflict */ CONFLICT RePlAcE);
             CREATE TABLE child(parent_id REFERENCES parent(id));
             INSERT INTO parent VALUES(7, 'first'), (8, 'second'); INSERT INTO child VALUES(8);",
            "UPDATE parent SET label='second' WHERE id=7;",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
        assert_eq!(
            report.tables,
            BTreeSet::from(["child".into(), "parent".into()])
        );
    }

    #[test]
    fn migration_updating_source_of_generated_child_key_refuses_missing_parent() {
        let (result, _) = check_foreign_key_update(
            "CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(base INTEGER, parent_id INTEGER AS (base + 1) STORED REFERENCES parent);
             INSERT INTO parent VALUES(7); INSERT INTO child (base) VALUES(6);",
            "UPDATE child SET base=7;",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
    }

    #[test]
    fn migration_updating_source_of_generated_parent_key_refuses_orphaned_child() {
        let (result, report) = check_foreign_key_update(
            "CREATE TABLE parent(base INTEGER, code INTEGER AS (base + 1) VIRTUAL UNIQUE);
             CREATE TABLE child(parent_code REFERENCES parent(CODE));
             INSERT INTO parent (base) VALUES(6); INSERT INTO child VALUES(7);",
            "UPDATE parent SET base=7;",
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
        assert_eq!(
            report.tables,
            BTreeSet::from(["child".into(), "parent".into()])
        );
    }

    #[test]
    fn migration_deleting_parent_checks_and_refuses_its_untouched_child() {
        let scratch = ScratchDir::new("fk-migration-child");
        let descriptor = dev_descriptor(
            "fk-child",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let mut store = MigratingStore::from(cortexkit_store::open_sqlite(&descriptor).unwrap());
        store.migrate("probe", &[Migration { version: 1, statements:
            "CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(parent_id INTEGER REFERENCES parent(id)); INSERT INTO parent VALUES(7); INSERT INTO child VALUES(7);" }]).unwrap();
        store.checks = MigrationChecks::default();
        store
            .with_conn(|conn| conn.pragma_update(None, "foreign_keys", false))
            .unwrap();
        store
            .migrate(
                "probe",
                &[Migration {
                    version: 2,
                    statements: "DELETE FROM parent;",
                }],
            )
            .unwrap();
        let error = store
            .with_conn(|conn| store.checks.check(conn, "wake_policy"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
        assert_eq!(
            store.checks.report().tables,
            BTreeSet::from(["parent".to_owned(), "child".to_owned()])
        );
    }

    #[test]
    fn migration_checks_renamed_destinations_and_trigger_writes() {
        let scratch = ScratchDir::new("fk-migration-rename");
        let descriptor = dev_descriptor(
            "fk-rename",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = MigratingStore::from(cortexkit_store::open_sqlite(&descriptor).unwrap());
        store
            .with_conn(|conn| conn.pragma_update(None, "foreign_keys", false))
            .unwrap();
        store.migrate("probe", &[Migration { version: 1, statements:
            "CREATE TABLE parent(id PRIMARY KEY); CREATE TABLE old_name(parent_id REFERENCES parent(id)); CREATE TABLE source(value); CREATE TRIGGER fanout AFTER INSERT ON source BEGIN INSERT INTO old_name VALUES(new.value); END; INSERT INTO source VALUES(99); ALTER TABLE old_name RENAME TO sqliteXrenamed;" }]).unwrap();
        let error = store
            .with_conn(|conn| store.checks.check(conn, "wake_policy"))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("sqliteXrenamed rowid 1 -> parent"),
            "{error}"
        );
        assert!(store.checks.report().tables.contains("sqliteXrenamed"));
    }

    #[test]
    fn migration_renaming_parent_checks_children_referencing_its_old_name() {
        let scratch = ScratchDir::new("fk-rename-parent");
        let descriptor = dev_descriptor(
            "fk-rename-parent",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let mut store = MigratingStore::from(cortexkit_store::open_sqlite(&descriptor).unwrap());
        store.migrate("probe", &[Migration { version: 1, statements:
            "CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(parent_id REFERENCES parent(id)); INSERT INTO parent VALUES(7); INSERT INTO child VALUES(7);" }]).unwrap();
        store.checks = MigrationChecks::default();
        store
            .with_conn(|conn| {
                conn.execute_batch("PRAGMA foreign_keys=OFF; PRAGMA legacy_alter_table=ON;")
            })
            .unwrap();
        store
            .migrate(
                "probe",
                &[Migration {
                    version: 2,
                    statements: "ALTER TABLE parent RENAME TO renamed_parent;",
                }],
            )
            .unwrap();
        let error = store
            .with_conn(|conn| store.checks.check(conn, "wake_policy"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("child rowid 1 -> parent"), "{error}");
        assert!(store.checks.report().tables.contains("child"));
        assert!(store.checks.report().tables.contains("renamed_parent"));
    }

    #[test]
    fn no_applied_migration_runs_no_foreign_key_queries_before_start() {
        let scratch = ScratchDir::new("fk-no-migrations");
        let descriptor = dev_descriptor(
            "fk-no-migrations",
            scratch.path().join("store.db").to_string_lossy(),
        );
        drop(AlfonsoCoreStore::open(&descriptor).unwrap());
        CHECK_QUERIES.with(|count| count.set(0));
        let store = AlfonsoCoreStore::open(&descriptor).unwrap();
        assert_eq!(
            CHECK_QUERIES.with(|count| count.get()),
            0,
            "no full or per-table check may run on a no-migration open"
        );
        assert_eq!(store.pre_start_foreign_key_report().checks, 0);
    }

    #[test]
    fn scan_distinguishes_reader_errors_from_offender_rows() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static DENIED: AtomicUsize = AtomicUsize::new(0);
        let scratch = ScratchDir::new("fk-scan-result");
        let descriptor = dev_descriptor(
            "fk-scan-result",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store.deny_sql_table_read("pragma_foreign_key_check", &DENIED);
        assert!(
            store.scan_foreign_keys().is_err(),
            "a failed reader is not a violation report"
        );
        assert!(DENIED.load(Ordering::SeqCst) > 0);
        store.clear_sql_fault();
        assert_eq!(store.scan_foreign_keys().unwrap(), ForeignKeyScan::Clean);
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "PRAGMA foreign_keys=OFF; CREATE TABLE parent(id PRIMARY KEY);
             CREATE TABLE child(parent_id REFERENCES parent(id)); INSERT INTO child VALUES(7);",
                )
            })
            .unwrap();
        let ForeignKeyScan::Violations(error) = store.scan_foreign_keys().unwrap() else {
            panic!("offender rows must produce a completed violation scan");
        };
        assert!(
            error.to_string().contains("child rowid 1 -> parent"),
            "{error}"
        );
        assert_eq!(
            error.to_string(),
            store.check_foreign_keys().unwrap_err().to_string(),
            "typed scanning must retain the existing offender refusal text"
        );
    }

    #[test]
    fn scan_does_not_need_a_pooled_reader() {
        let scratch = ScratchDir::new("fk-scan-own-connection");
        let descriptor = dev_descriptor(
            "fk-scan-own-connection",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = std::sync::Arc::new(crate::open_migrated_for_tests(&descriptor).unwrap());
        // The first scan learns the store's file path from a pooled reader.
        assert_eq!(store.scan_foreign_keys().unwrap(), ForeignKeyScan::Clean);
        // A scan on a pooled reader would now be refused as a busy store.
        let readers = store.exhaust_read_pool_for_test();
        assert_eq!(store.scan_foreign_keys().unwrap(), ForeignKeyScan::Clean);
        drop(readers);
    }

    #[test]
    fn full_check_uses_reader_and_runtime_read_only_refuses_legacy_writer_calls() {
        let scratch = ScratchDir::new("fk-reader-fence");
        let descriptor = dev_descriptor(
            "fk-reader",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let before = store.writer_access_call_count();
        store.check_foreign_keys().unwrap();
        assert_eq!(store.writer_access_call_count(), before);
        store.with_conn(|conn| conn.execute_batch("CREATE TABLE readonly_probe(value INTEGER); INSERT INTO readonly_probe VALUES(1)")).unwrap();
        store.enter_read_only().unwrap();
        assert!(store.is_read_only());
        let error = store
            .with_conn(|conn| conn.execute("INSERT INTO readonly_probe VALUES(2)", []))
            .unwrap_err();
        assert!(error.to_string().contains("readonly"), "{error}");
        assert_eq!(
            store
                .with_conn(|conn| conn.query_row(
                    "SELECT count(*) FROM readonly_probe",
                    [],
                    |row| row.get::<_, i64>(0)
                ))
                .unwrap(),
            1
        );
        let CoreConnection::ReadWrite(backend) = &store.store else {
            panic!("runtime transition keeps the leased handle");
        };
        assert!(backend
            .with_conn(|conn| conn.execute("INSERT INTO readonly_probe VALUES(3)", []))
            .unwrap_err()
            .to_string()
            .contains("readonly"));
    }
}
