use super::*;
use crate::agent_registry::{load_agent, load_board_agent, GithubIdentity, LOAD_BOARD_AGENT_SQL};
use crate::residence_session::{
    board_head, primary_board_agent_at_conn, LIVE_BOARD_SESSION_AGENTS_SQL,
};
use rusqlite::ffi;

const BOARDS: usize = 50;
const LIVE: usize = 45;

fn agent(index: usize) -> String {
    format!("ag_board_cover_{index:02}")
}

fn session(index: usize) -> String {
    format!("board-cover-{index:02}")
}

fn terminal(index: usize) -> bool {
    index % 10 == 5
}

fn wide_boards() -> AlfonsoCoreStore {
    let scratch = crate::ScratchDir::new("board-identity-cover");
    let store = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "board-identity-cover",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    let machine = store.ensure_local_machine_binding().unwrap().machine_id;
    let github = serde_json::to_string(&GithubIdentity::UserToken {
        login: "board-owner".into(),
        credential_ref: "keychain:board-test".into(),
        coauthor_line: Some("Co-authored-by: Board Owner <board@example.org>".into()),
    })
    .unwrap();
    let genome = "g".repeat(30_500);
    store
        .with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            for index in (0..BOARDS + 2).rev() {
                let id = agent(index);
                let (reason, at, into) = if index == 45 {
                    (Some("merged"), Some(200), Some(agent(0)))
                } else if terminal(index) {
                    (Some("deleted"), Some(200), None)
                } else {
                    (None, None, None)
                };
                tx.execute(
                    "INSERT INTO agent_identity_replica_agent
                        (agent_id,name,name_version,name_normalization_version,tag,labels_json,
                         role,project_id,avatar_genome,avatar_type,avatar_version,github_identity_json,
                         terminal_reason,terminal_at_ms,merged_into_agent_id,created_at_ms,
                         updated_at_ms,generation,row_json)
                     VALUES(?1,?1,2,1,'fixture','[\"board\"]','head',?1,?2,'fixture-avatar',1,?3,
                            ?4,?5,?6,100,200,7,'{}')",
                    params![id, genome, github, reason, at, into],
                )?;
                tx.execute(
                    "INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,
                         residence_address_json,residence_epoch,residence_state,updated_at_ms)
                     VALUES(?1,?2,'opencode',?3,3,'live',100)",
                    params![id, machine, json!({"server":"local","session":session(index),"version":1}).to_string()],
                )?;
                tx.execute(
                    "INSERT INTO agent_runtime(agent_id,persona_ref,updated_at_ms)
                     VALUES(?1,'persona-board',100)",
                    [&id],
                )?;
                if index < BOARDS {
                    tx.execute("INSERT INTO board(agent) VALUES(?1)", [&id])?;
                }
            }
            tx.commit()
        })
        .unwrap();
    store
}

fn drop_cover(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("DROP INDEX replica_agent_list_cover")?;
    conn.flush_prepared_statement_cache();
    Ok(())
}

fn cold_read<T>(
    store: &AlfonsoCoreStore,
    query: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> (T, i64) {
    store
        .with_read(|conn| {
            conn.flush_prepared_statement_cache();
            // Load the schema before evicting data pages, so the count
            // captures the query rather than reading the SQLite catalog.
            conn.query_row("SELECT count(*) FROM board", [], |row| row.get::<_, i64>(0))?;
            conn.execute_batch("PRAGMA shrink_memory")?;
            let mut misses = 0;
            let mut high = 0;
            let mut status = |reset| unsafe {
                // The connection stays borrowed while SQLite uses its handle.
                ffi::sqlite3_db_status(
                    conn.handle(),
                    ffi::SQLITE_DBSTATUS_CACHE_MISS,
                    &mut misses,
                    &mut high,
                    reset,
                )
            };
            assert_eq!(status(1), ffi::SQLITE_OK);
            let value = query(conn)?;
            assert_eq!(status(0), ffi::SQLITE_OK);
            Ok((value, i64::from(misses)))
        })
        .unwrap()
}

#[test]
fn board_version_eligibility_reads_roles_from_the_covering_index() {
    use crate::app_read_pages_tests::print_plan;

    let store = wide_boards();
    let load = |cut| {
        cold_read(&store, |conn| {
            (0..BOARDS + 2)
                .map(|i| require_board_agent(conn, &agent(i), cut))
                .collect::<rusqlite::Result<Vec<_>>>()
        })
    };
    let (before, before_pages) = load(false);
    let (after, after_pages) = load(true);
    assert_eq!(before, after);
    assert_eq!(after.len(), BOARDS + 2);
    assert!(
        after_pages * 2 < before_pages,
        "board eligibility pages: {before_pages} -> {after_pages}"
    );
    eprintln!(
        "{} initialized and head-default board lookups: {before_pages} -> {after_pages} pages",
        after.len()
    );
    store
        .with_read(|conn| {
            for sql in [LEGACY_BOARD_ROLE_SQL, BOARD_ROLE_SQL] {
                print_plan(conn, sql, [&agent(0)]);
            }
            for cut in [false, true] {
                let missing = require_board_agent(conn, "missing-board", cut).unwrap_err();
                assert!(missing.to_string().contains("only a head has one"));
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn board_watch_seeks_all_generation_keys_in_one_statement() {
    use crate::app_read_pages_tests::{print_plan, traced};

    let store = wide_boards();
    let agents: Vec<_> = (0..BOARDS)
        .rev()
        .map(agent)
        .chain([agent(0), "missing-board".to_owned()])
        .collect();
    let (keys, pages) = cold_read(&store, |conn| {
        let (keys, statements) = traced(conn, || watch_generations_in(conn, &agents));
        assert_eq!(statements.len(), 1, "{statements:?}");
        Ok(keys?)
    });
    let (baseline, baseline_pages) = cold_read(&store, |conn| {
        agents
            .iter()
            .map(|id| {
                Ok((
                    id.clone(),
                    crate::board_generations::agent_validator(conn, id)?,
                ))
            })
            .collect::<rusqlite::Result<Vec<_>>>()
    });
    assert_eq!(keys, baseline);
    assert_eq!(keys[0].0, agent(BOARDS - 1));
    assert_eq!(keys.last().unwrap().1, None);
    eprintln!(
        "{} requested board keys: {baseline_pages} -> {pages} pages; {} -> 1 statements",
        agents.len(),
        agents.len()
    );
    store
        .with_read(|conn| {
            print_plan(
                conn,
                "SELECT s.incarnation || ':board-agent:' || g.generation
              FROM board_owner_generation g JOIN board_generation_state s ON s.singleton=1
              WHERE g.agent=?1",
                [&agents[0]],
            );
            print_plan(
                conn,
                WATCH_GENERATIONS_SQL,
                [serde_json::to_string(&agents).unwrap()],
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn board_identity_cover_avoids_cold_avatar_pages_and_keeps_roster_order() {
    let store = wide_boards();
    let expected: Vec<_> = (0..BOARDS).filter(|&i| !terminal(i)).map(agent).collect();
    let heads = |conn: &Connection| {
        expected
            .iter()
            .map(|id| board_head(conn, id))
            .collect::<rusqlite::Result<Vec<_>>>()
    };
    let (covered_heads, covered_head_pages) = cold_read(&store, heads);
    let (covered_roster, covered_roster_pages) = cold_read(&store, initialized_board_agents);
    let covered_keys = store.board_agent_watch_generations(None).unwrap();

    store.with_conn(drop_cover).unwrap();
    let (view_heads, view_head_pages) = cold_read(&store, heads);
    let (view_roster, view_roster_pages) = cold_read(&store, initialized_board_agents);
    let view_keys = store.board_agent_watch_generations(None).unwrap();

    assert_eq!(covered_heads.len(), LIVE);
    assert!(covered_heads.iter().all(Option::is_some));
    assert_eq!(covered_heads, view_heads);
    assert_eq!(covered_roster, expected);
    assert_eq!(covered_roster, view_roster);
    assert_eq!(covered_keys, view_keys);
    assert_eq!(
        covered_keys.iter().map(|(id, _)| id).collect::<Vec<_>>(),
        expected.iter().collect::<Vec<_>>()
    );
    assert!(covered_keys.iter().all(|(_, key)| key.is_some()));
    eprintln!("{LIVE} boards: heads covered {covered_head_pages}, view {view_head_pages}; roster covered {covered_roster_pages}, view {view_roster_pages} cold pages");
    assert!(
        view_head_pages > 4 * LIVE as i64,
        "view heads: {view_head_pages} pages"
    );
    assert!(
        covered_head_pages < 2 * LIVE as i64,
        "covered heads: {covered_head_pages} pages"
    );
    assert!(
        covered_roster_pages < BOARDS as i64 / 2,
        "covered roster: {covered_roster_pages} pages"
    );
}

#[test]
fn board_identity_cover_preserves_decoding_validation_and_rendering() {
    let store = wide_boards();
    store
        .with_conn(|conn| {
            // Inspect corrupt stored data without committing it through the board
            // dependency reconciler, which itself checks the owner identity.
            let tx = conn.unchecked_transaction()?;
            for (index, address) in [
                (1, r#"{"server":"local","session":"rebound","version":1}"#),
                (
                    2,
                    r#"{"server":"local","session":"board-cover-02","version":99}"#,
                ),
            ] {
                tx.execute(
                    "UPDATE agent_residence SET residence_address_json=?2,residence_epoch=4
                 WHERE agent_id=?1",
                    params![agent(index), address],
                )?;
            }
            tx.execute(
                "UPDATE agent_identity_replica_agent SET tag='' WHERE agent_id=?1",
                [agent(3)],
            )?;
            tx.execute(
                "UPDATE agent_identity_replica_agent SET labels_json='{}' WHERE agent_id=?1",
                [agent(4)],
            )?;

            for index in [0, 1, 2, 3, 5, 45, 99] {
                let id = agent(index);
                assert_eq!(load_board_agent(&tx, &id)?, load_agent(&tx, &id)?, "{id}");
            }
            for load in [load_board_agent, load_agent] {
                assert!(matches!(
                    load(&tx, &agent(4)),
                    Err(rusqlite::Error::FromSqlConversionFailure(..))
                ));
            }

            let check = || -> rusqlite::Result<_> {
                let renders = [0, 1, 2, 3, 4, 5, 45].map(|index| {
                    let id = agent(index);
                    let board = records::get_board(&tx, &id).unwrap().unwrap();
                    store
                        .build_agent_board(&tx, &id, board, false, 0)
                        .map_err(|error| error.to_string())
                });
                let heads = [0, 1, 2, 3, 4, 5, 45]
                    .map(|index| board_head(&tx, &agent(index)).map_err(|error| error.to_string()));
                let primary = |session: &str| primary_board_agent_at_conn(&tx, "opencode", session);
                assert_eq!(primary(&session(0))?, Some(agent(0)));
                assert_eq!(primary("rebound")?, Some(agent(1)));
                assert_eq!(primary(&session(1))?, None, "old session after rebind");
                assert!(matches!(
                    primary(&session(2)),
                    Err(rusqlite::Error::ToSqlConversionFailure(_))
                ));
                assert!(matches!(
                    primary(&session(3)),
                    Err(rusqlite::Error::ToSqlConversionFailure(_))
                ));
                assert!(matches!(
                    primary(&session(4)),
                    Err(rusqlite::Error::FromSqlConversionFailure(..))
                ));
                assert_eq!(primary(&session(5))?, None, "deleted owner");
                assert_eq!(primary(&session(45))?, None, "merged owner");
                Ok((heads, renders))
            };
            let covered = check()?;
            assert_eq!(
                covered.0[0],
                Ok(Some(RoomIdentity::new("opencode", session(0))))
            );
            assert_eq!(
                covered.0[1],
                Ok(Some(RoomIdentity::new("opencode", "rebound")))
            );
            assert_eq!(
                covered.0[2],
                Ok(None),
                "board head skips an unreadable address"
            );
            assert!(
                covered.1[3].is_err(),
                "render must surface validator rejection"
            );
            assert!(
                covered.1[4].is_err(),
                "render must surface row decode failure"
            );
            drop_cover(&tx)?;
            assert_eq!(covered, check()?);
            tx.rollback()
        })
        .unwrap();
}

#[test]
fn board_identity_cover_uses_covering_seeks_for_points_sessions_and_roster() {
    let store = wide_boards();
    store
        .with_read(|conn| {
            let plan = |sql, args: &[&str]| -> rusqlite::Result<Vec<String>> {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(args.iter()), |row| row.get(3))?
                    .collect()
            };
            for (sql, args) in [
                (LOAD_BOARD_AGENT_SQL, &["ag_board_cover_00"][..]),
                (
                    LIVE_BOARD_SESSION_AGENTS_SQL,
                    &["opencode", "board-cover-00"][..],
                ),
                (COVERED_BOARD_ROSTER_SQL, &[][..]),
            ] {
                let steps = plan(sql, args)?;
                assert!(
                    steps.iter().any(|step| {
                        step.starts_with("SEARCH ")
                            && step.contains(
                                "USING COVERING INDEX replica_agent_list_cover (agent_id=?)",
                            )
                    }),
                    "{steps:?}"
                );
                if sql == LIVE_BOARD_SESSION_AGENTS_SQL {
                    assert!(
                        steps
                            .iter()
                            .any(|step| step.contains("agent_residence_session")
                                && step.contains("<expr>=?")),
                        "{steps:?}"
                    );
                }
                if sql == COVERED_BOARD_ROSTER_SQL {
                    assert!(
                        !steps.iter().any(|step| step.contains("TEMP B-TREE")),
                        "{steps:?}"
                    );
                }
            }
            Ok(())
        })
        .unwrap();
}
