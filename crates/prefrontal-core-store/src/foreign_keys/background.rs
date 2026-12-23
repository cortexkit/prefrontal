//! Index-only foreign-key probes for wide tables on the post-start read snapshot.

use std::ffi::{CStr, CString};
use std::ptr;

use rusqlite::{ffi, params, Connection, OptionalExtension, Params};

pub(super) type Finding = (String, Option<i64>, String, i64);

struct Edge {
    child_key: &'static str,
    child_index: &'static str,
    parent: &'static str,
    parent_key: &'static str,
    partial_ddl: Option<&'static str>,
}

const fn edge(
    child_key: &'static str,
    child_index: &'static str,
    parent: &'static str,
    parent_key: &'static str,
) -> Edge {
    Edge {
        child_key,
        child_index,
        parent,
        parent_key,
        partial_ddl: None,
    }
}

// Every edge on a selected table must qualify. If a post-start index hasn't
// been built yet, the pragma still checks all edges on that table.
fn expected(table: &str) -> Option<(bool, &'static [Edge])> {
    const ITEM: &[Edge] = &[
        Edge {
            partial_ddl: Some(
                "CREATE INDEX inbox_item_by_notice_attempt ON inbox_item(notice_attempt_id)
                               WHERE notice_attempt_id IS NOT NULL",
            ),
            ..edge(
                "notice_attempt_id",
                "inbox_item_by_notice_attempt",
                "inbox_attempt",
                "attempt_id",
            )
        },
        edge(
            "attempt_id",
            "inbox_item_attempt",
            "inbox_attempt",
            "attempt_id",
        ),
    ];
    const RECEIPT: &[Edge] = &[edge(
        "item_id",
        "inbox_receipt_item",
        "inbox_item",
        "item_id",
    )];
    const ATTEMPT: &[Edge] = &[Edge {
        partial_ddl: Some(
            "CREATE INDEX inbox_attempt_release ON inbox_attempt(release_id)
             WHERE release_id IS NOT NULL",
        ),
        ..edge(
            "release_id",
            "inbox_attempt_release",
            "inbox_release",
            "release_id",
        )
    }];
    const ATTEMPT_MEMBER: &[Edge] = &[
        edge(
            "item_id",
            "inbox_attempt_member_by_item",
            "inbox_item",
            "item_id",
        ),
        edge(
            "attempt_id",
            "sqlite_autoindex_inbox_attempt_member_1",
            "inbox_attempt",
            "attempt_id",
        ),
    ];
    const ATTRIBUTION_FACT: &[Edge] = &[Edge {
        partial_ddl: Some(
            "CREATE UNIQUE INDEX attribution_fact_supersedes ON attribution_fact(supersedes)
             WHERE supersedes IS NOT NULL",
        ),
        ..edge(
            "supersedes",
            "attribution_fact_supersedes",
            "attribution_fact",
            "fact_id",
        )
    }];
    const BODY: &[Edge] = &[edge(
        "attempt_id",
        "sqlite_autoindex_llm_attempt_body_1",
        "llm_attempt",
        "attempt_id",
    )];
    const EVIDENCE: &[Edge] = &[
        edge(
            "consult_id",
            "idx_evidence_staging_consult_cascade",
            "consult",
            "consult_id",
        ),
        edge(
            "attempt_id",
            "sqlite_autoindex_evidence_staging_1",
            "llm_attempt",
            "attempt_id",
        ),
    ];
    const RENDER_CACHE: &[Edge] = &[edge(
        "source_revision_hash",
        "sqlite_autoindex_persona_render_cache_1",
        "persona_source_revision",
        "source_revision_hash",
    )];
    // The WITHOUT ROWID primary key appends request_id to the session index.
    const SIDEKICK: &[Edge] = &[edge(
        "request_id",
        "agent_sidekick_task_session_by_session",
        "agent_sidekick_work",
        "request_id",
    )];
    Some(match table {
        "inbox_item" => (false, ITEM),
        "inbox_receipt" => (false, RECEIPT),
        "inbox_attempt" => (false, ATTEMPT),
        "inbox_attempt_member" => (false, ATTEMPT_MEMBER),
        "attribution_fact" => (false, ATTRIBUTION_FACT),
        "llm_attempt_body" => (false, BODY),
        "evidence_staging" => (false, EVIDENCE),
        "persona_render_cache" => (false, RENDER_CACHE),
        "agent_sidekick_task_session" => (true, SIDEKICK),
        _ => return None,
    })
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

// table_xinfo does not report the declared collation. An index can use a
// different collation from the column, so inspecting only the index is unsafe.
fn binary_text(conn: &Connection, table: &str, column: &str) -> bool {
    let table = CString::new(table).expect("static table name");
    let column = CString::new(column).expect("static column name");
    let (mut data_type, mut coll) = (ptr::null(), ptr::null());
    // The arguments are NUL-terminated; SQLite owns the returned strings, and
    // they are read before any other SQLite call on this connection.
    unsafe {
        ffi::sqlite3_table_column_metadata(
            conn.handle(),
            c"main".as_ptr(),
            table.as_ptr(),
            column.as_ptr(),
            &mut data_type,
            &mut coll,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        ) == ffi::SQLITE_OK
            && !data_type.is_null()
            && !coll.is_null()
            && CStr::from_ptr(data_type)
                .to_bytes()
                .eq_ignore_ascii_case(b"TEXT")
            && CStr::from_ptr(coll)
                .to_bytes()
                .eq_ignore_ascii_case(b"BINARY")
    }
}

fn child_index_covers(conn: &Connection, table: &str, edge: &Edge) -> rusqlite::Result<bool> {
    let covers = conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM pragma_index_list(?1,'main') i
            JOIN pragma_index_xinfo(i.name,'main') x
            WHERE i.name=?2 AND i.partial=?3 AND x.name=?4 AND x.coll='BINARY')",
        params![
            table,
            edge.child_index,
            edge.partial_ddl.is_some(),
            edge.child_key
        ],
        |r| r.get::<_, bool>(0),
    )?;
    if let Some(expected) = edge.partial_ddl.filter(|_| covers) {
        let ddl: Option<String> = conn.query_row(
            "SELECT sql FROM main.sqlite_schema WHERE type='index' AND name=?1",
            [edge.child_index],
            |r| r.get(0),
        )?;
        return Ok(ddl.is_some_and(|ddl| {
            ddl.split_ascii_whitespace()
                .eq(expected.split_ascii_whitespace())
        }));
    }
    Ok(covers)
}

fn parent_index(conn: &Connection, edge: &Edge) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT i.name FROM pragma_index_list(?1,'main') i
         JOIN pragma_index_xinfo(i.name,'main') x ON x.key
         WHERE i.[unique] AND NOT i.partial
         GROUP BY i.name HAVING count(*)=1 AND max(x.name=?2 AND x.coll='BINARY')=1
         ORDER BY i.name LIMIT 1",
        params![edge.parent, edge.parent_key],
        |r| r.get(0),
    )
    .optional()
}

pub(super) fn covered_queries(
    conn: &Connection,
    table: &str,
) -> rusqlite::Result<Option<Vec<String>>> {
    let Some((without_rowid, edges)) = expected(table) else {
        return Ok(None);
    };
    let rowid_mode = conn
        .query_row(
            "SELECT wr FROM pragma_table_list(?1) WHERE schema='main' AND type='table'",
            [table],
            |r| r.get::<_, bool>(0),
        )
        .optional()?;
    if rowid_mode != Some(without_rowid) {
        return Ok(None);
    }
    if !without_rowid && conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_xinfo(?1,'main') WHERE name='_rowid_' COLLATE NOCASE)",
        [table],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(None);
    }
    let rowid = if without_rowid { "NULL" } else { "c._rowid_" };

    let foreign_keys = conn.prepare(
        "SELECT id,seq,\"from\",\"table\",\"to\" FROM pragma_foreign_key_list(?1,'main') ORDER BY id,seq",
    )?.query_map([table], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?,
                                 r.get::<_, String>(3)?, r.get::<_, Option<String>>(4)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if foreign_keys.len() != edges.len() {
        return Ok(None);
    }

    let mut queries = Vec::new();
    for (ordinal, (edge, (id, seq, child, parent, key))) in
        edges.iter().zip(foreign_keys).enumerate()
    {
        if id != ordinal as i64
            || seq != 0
            || child != edge.child_key
            || parent != edge.parent
            || key.as_deref() != Some(edge.parent_key)
            || !binary_text(conn, table, edge.child_key)
            || !binary_text(conn, edge.parent, edge.parent_key)
            || !child_index_covers(conn, table, edge)?
        {
            return Ok(None);
        }
        let Some(parent_index) = parent_index(conn, edge)? else {
            return Ok(None);
        };
        // Just as with a foreign key, NULL child keys are exempt and the
        // parent's affinity and collation govern the equality comparison.
        let child_key = quoted(edge.child_key);
        queries.push(format!(
            "SELECT '{table}', {rowid}, '{parent}', {id}
             FROM main.{} AS c INDEXED BY {}
             WHERE c.{child_key} IS NOT NULL AND NOT EXISTS (
                 SELECT 1 FROM main.{} AS p INDEXED BY {} WHERE p.{} = +c.{child_key})",
            quoted(table),
            quoted(edge.child_index),
            quoted(edge.parent),
            quoted(&parent_index),
            quoted(edge.parent_key),
        ));
    }
    Ok(Some(queries))
}

fn collect(
    conn: &Connection,
    sql: &str,
    params: impl Params,
    out: &mut Vec<Finding>,
) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare(sql)?;
    for row in stmt.query_map(params, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))? {
        out.push(row?);
    }
    Ok(())
}

pub(super) fn scan_table(
    conn: &Connection,
    table: &str,
    out: &mut Vec<Finding>,
) -> rusqlite::Result<()> {
    if let Some(queries) = covered_queries(conn, table)? {
        for sql in queries {
            collect(conn, &sql, [], out)?;
        }
    } else {
        collect(
            conn,
            "SELECT \"table\", rowid, parent, fkid FROM pragma_foreign_key_check(?1,'main')",
            [table],
            out,
        )?;
    }
    Ok(())
}

pub(super) fn scan(conn: &Connection) -> rusqlite::Result<Vec<Finding>> {
    let tables = conn
        .prepare(
            "SELECT name FROM main.sqlite_schema s WHERE type='table'
         AND EXISTS (SELECT 1 FROM pragma_foreign_key_list(s.name,'main')) ORDER BY name",
        )?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut out = Vec::new();
    for table in tables {
        scan_table(conn, &table, &mut out)?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
