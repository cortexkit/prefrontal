use super::*;

/// Every plan line of `sql`, bound with placeholder values.
fn plan(c: &rusqlite::Connection, sql: &str, values: &[&dyn rusqlite::ToSql]) -> String {
    c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map(values, |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
        .join("\n")
}

fn filters() -> [ContentListFilter; 5] {
    [
        ContentListFilter::default(),
        ContentListFilter {
            agent_id: Some("agent_aaaaaaaa".into()),
            ..Default::default()
        },
        ContentListFilter {
            project_id: Some("project-a".into()),
            ..Default::default()
        },
        ContentListFilter {
            workspace_id: Some("workspace-a".into()),
            ..Default::default()
        },
        ContentListFilter {
            agent_id: Some("agent_aaaaaaaa".into()),
            project_id: Some("project-a".into()),
            workspace_id: Some("workspace-a".into()),
        },
    ]
}

/// The origin and collapse lookups each artifact row runs must probe an
/// index, never read a whole table: a large artifact table would otherwise be
/// scanned for every row the list passes.
fn check_artifact_lookups(c: &rusqlite::Connection, label: &str) {
    for filter in filters() {
        for cursor in [false, true] {
            for include_all in [false, true] {
                let sql = page_sql(true, &filter, cursor, include_all);
                let plan = plan(
                    c,
                    &sql,
                    rusqlite::params![
                        filter.agent_id,
                        filter.project_id,
                        filter.workspace_id,
                        cursor.then_some(100),
                        cursor.then_some("boundary"),
                        51
                    ],
                );
                println!("{label} filter={filter:?} cursor={cursor} all={include_all}:\n{plan}");
                assert!(!plan.contains("TEMP B-TREE"), "{plan}");
                for table in ["b", "f", "x", "k", "s"] {
                    assert!(
                        !plan
                            .lines()
                            .any(|line| line.trim_start().starts_with(&format!("SCAN {table}"))),
                        "{plan}"
                    );
                }
                for index in [
                    "page_bundle_file_artifact",
                    "review_round_snapshot",
                    "ask_artifact_artifact_idx",
                    "artifact_digest_idx",
                ] {
                    assert!(plan.contains(index), "{index}: {plan}");
                }
            }
        }
    }
    for filter in filters() {
        for include_all in [false, true] {
            let collapsed = plan(
                c,
                &copies_sql(true, &filter, include_all),
                rusqlite::params![
                    "d",
                    "agent_aaaaaaaa",
                    filter.project_id,
                    filter.workspace_id
                ],
            );
            println!("{label} copies filter={filter:?} all={include_all}:\n{collapsed}");
            assert!(collapsed.contains("artifact_digest_idx"), "{collapsed}");
            assert!(
                collapsed.contains("ask_artifact_artifact_idx"),
                "{collapsed}"
            );
            assert!(
                !collapsed
                    .lines()
                    .any(|line| line.trim_start().starts_with("SCAN")),
                "{collapsed}"
            );
            let single = plan(
                c,
                &copies_sql(false, &filter, include_all),
                rusqlite::params!["art"],
            );
            println!("{label} single copy:\n{single}");
            assert!(
                !single
                    .lines()
                    .any(|line| line.trim_start().starts_with("SCAN")),
                "{single}"
            );
        }
    }
}

#[test]
fn content_lists_pages_use_live_schema_chronology_indexes() {
    let scratch = crate::ScratchDir::new("content-list-query-plans");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "content-list-query-plans",
        scratch.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_conn(|c| {
            for artifact in [true, false] {
                for filter in filters() {
                    for cursor in [false, true] {
                        let sql = page_sql(artifact, &filter, cursor, false);
                        let plan = plan(
                            c,
                            &sql,
                            rusqlite::params![
                                filter.agent_id,
                                filter.project_id,
                                filter.workspace_id,
                                cursor.then_some(100),
                                cursor.then_some("boundary"),
                                51
                            ],
                        );
                        println!("artifact={artifact} filter={filter:?} cursor={cursor}:\n{plan}");
                        let index = if artifact {
                            if filter.agent_id.is_some() {
                                "artifact_owner_created_idx"
                            } else if filter.project_id.is_some() {
                                "artifact_project_created_idx"
                            } else {
                                "artifact_list_newest"
                            }
                        } else if filter.agent_id.is_some() {
                            "review_list_by_agent"
                        } else {
                            "review_list_newest"
                        };
                        assert!(plan.contains(index), "{plan}");
                        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
                        if cursor {
                            assert!(plan.contains("created_at"), "{plan}");
                        }
                    }
                }
            }
            check_artifact_lookups(c, "empty store");
            Ok(())
        })
        .unwrap();
}

/// The same plans once the store holds a realistic mix of artifacts and the
/// planner has statistics for it: most rows are page bundle files (up to 64
/// per bundle), with review snapshots, ask attachments and repeated bytes.
#[test]
fn content_lists_artifact_lookups_keep_their_indexes_on_an_analyzed_store() {
    let scratch = crate::ScratchDir::new("content-list-analyzed-plans");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "content-list-analyzed-plans",
        scratch.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_conn(|c| {
            // Ask and review rows are not the subject here; only the rows that
            // point at artifacts matter to the plans.
            c.execute_batch("PRAGMA foreign_keys=OFF")?;
            let tx = c.unchecked_transaction()?;
            for blob in 0..500 {
                tx.execute(
                    "INSERT INTO artifact_blob(digest,byte_count,refcount,created_at) VALUES(?1,10,1,0)",
                    [format!("{blob:064x}")],
                )?;
            }
            for n in 0..6000_i64 {
                tx.execute(
                    "INSERT INTO artifact(artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,digest,byte_count,created_at,sealed_at)
                     VALUES(?1,?2,?3,'page.html','text/html','file',1,?4,10,?5,?5)",
                    rusqlite::params![
                        format!("art_{n:016x}"),
                        format!("agent_{:08}", n % 4),
                        format!("project-{}", n % 3),
                        format!("{:064x}", n % 500),
                        n
                    ],
                )?;
                let id = format!("art_{n:016x}");
                match n % 100 {
                    0 => {
                        tx.execute(
                            "INSERT INTO page_bundle(bundle_id,harness,session,entry,agent_id,file_set_digest,created_at_ms,last_returned_at_ms)
                             VALUES(?1,'opencode','ses','index.html','agent_00000000','d',?2,?2)",
                            rusqlite::params![id, n],
                        )?;
                    }
                    1..=64 => {
                        tx.execute(
                            "INSERT INTO page_bundle_file(bundle_id,path,artifact_id) VALUES(?1,?2,?3)",
                            rusqlite::params![format!("art_{:016x}", n - n % 100), format!("f{n}"), id],
                        )?;
                    }
                    70..=74 => {
                        tx.execute(
                            "INSERT INTO review_round(review_id,number,version,sender_kind,created_at_ms,snapshot_artifact_id)
                             VALUES(?1,1,'v','agent',?2,?3)",
                            rusqlite::params![format!("rev_{n}"), n, id],
                        )?;
                    }
                    80..=89 => {
                        tx.execute(
                            "INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES(?1,0,?2)",
                            rusqlite::params![format!("ask_{n}"), id],
                        )?;
                    }
                    _ => {}
                }
            }
            tx.commit()?;
            c.execute_batch("PRAGMA foreign_keys=ON; ANALYZE;")?;
            check_artifact_lookups(c, "analyzed store");
            Ok(())
        })
        .unwrap();
}
