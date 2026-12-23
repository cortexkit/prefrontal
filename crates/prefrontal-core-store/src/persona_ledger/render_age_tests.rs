use super::render_age_candidates_sql;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::{params, Connection};

#[test]
fn persona_render_age_prune_seeks_covering_index_without_reading_render_bodies() {
    let scratch = ScratchDir::new("persona-render-age");
    let path = scratch.join("store.sqlite");
    let store = open_migrated_for_tests(&dev_descriptor(
        "persona-render-age",
        path.to_string_lossy(),
    ))
    .unwrap();
    let body = "x".repeat(34_320);
    let revision = "a".repeat(64);
    store
        .with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let digest = crate::persona_source_content::put(&tx, "{}")?;
            tx.execute(
                "INSERT INTO persona_source_revision VALUES (?1, 'mason', '{}', ?2, 0)",
                params![revision, digest],
            )?;
            let mut insert =
                tx.prepare("INSERT INTO persona_render_cache VALUES (?1, ?2, 'mat', ?3, ?4)")?;
            for index in 0..2_300 {
                insert.execute(params![
                    revision,
                    format!("ctx-{index:05}"),
                    body,
                    50 + index % 13
                ])?;
            }
            insert.execute(params![revision, "oldest", body, 10])?;
            drop(insert);
            tx.commit()
        })
        .unwrap();

    let measure = || {
        let connection = Connection::open(&path).unwrap();
        let sql = render_age_candidates_sql();
        let values = [20, 2_048];
        let plan = connection
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(values, |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let before = cache_misses(&connection);
        let rows = connection
            .prepare(&sql)
            .unwrap()
            .query_map(values, |row| row.get::<_, i64>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        (plan, rows, cache_misses(&connection) - before)
    };

    let (fallback_plan, fallback_rows, fallback_misses) = measure();
    assert!(
        !fallback_plan
            .iter()
            .any(|line| line.contains("persona_render_cache_by_age")),
        "store open must not build the index: {fallback_plan:?}"
    );
    assert_eq!(fallback_rows, vec![2_301]);
    store.prepare_persona_render_age_index().unwrap();
    let (plan, rows, misses) = measure();
    assert!(
        plan.iter()
            .any(|line| line.contains("SEARCH c USING COVERING INDEX persona_render_cache_by_age")),
        "{plan:?}"
    );
    assert_eq!(rows, fallback_rows);
    println!(
        "persona render candidates: {fallback_misses} fallback misses, {misses} indexed misses"
    );
    assert!(
        misses * 20 < fallback_misses,
        "indexed: {misses}, fallback: {fallback_misses}"
    );
}

fn cache_misses(connection: &Connection) -> i32 {
    let (mut current, mut high) = (0, 0);
    // The connection stays alive and both output pointers are writable.
    let rc = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            connection.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut current,
            &mut high,
            0,
        )
    };
    assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
    current
}
