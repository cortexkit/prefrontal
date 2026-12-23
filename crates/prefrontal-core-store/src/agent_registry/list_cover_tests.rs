//! Agent list pages on a cut store whose agents carry live-sized avatar
//! genomes. In the replica row the genome sits ahead of the GitHub identity,
//! the clocks and the generation, so a list that reads its columns from the
//! row walks every listed agent's genome.

use rusqlite::{params, Connection};

use super::read::query_agent_page;
use super::*;

/// Representative agent counts exercise list-page reads without walking every
/// agent's avatar genome.
const AGENTS: usize = 69;
const LIVE: usize = 45;
/// A representative avatar genome size exercises the same constraint: list-page
/// reads must not walk every agent's avatar genome.
const GENOME_BYTES: usize = 30_500;
const WORKSPACE: &str = "ws_list_cover";

fn agent_id(index: usize) -> String {
    format!("agent_list_cover_{index:02}")
}

/// A cut store with `AGENTS` replica agents, each with a live-sized genome and
/// GitHub identity, a residence and a runtime row. Every third agent's project
/// is placed in `WORKSPACE`.
fn cut_store() -> AlfonsoCoreStore {
    let scratch = crate::ScratchDir::new("agent-list-cover");
    let path = scratch.path().join("store.sqlite");
    let store = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "agent-list-cover",
        path.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    // Agent rows are written in a board transaction, as the store's own agent
    // writers do (`with_board_input`); plain autocommit inserts of these rows
    // fail a foreign key check.
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
                 VALUES('list-cover-local','local','local')",
                [],
            )?;
            let machine: String = c.query_row(
                "SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1",
                [],
                |row| row.get(0),
            )?;
            for index in 0..AGENTS {
                let agent = agent_id(index);
                let (reason, at) = if index >= LIVE {
                    (Some("deleted"), Some(200))
                } else {
                    (None, None)
                };
                let github = serde_json::to_string(&GithubIdentity::App {
                    app_id: 1_000 + index as i64,
                    app_slug: format!("list-cover-app-{index:02}"),
                    installation_id: Some(42),
                    client_id: Some("Iv1.listcover".into()),
                    credential_ref: format!("keychain:list-cover/{index:02}"),
                    coauthor_line: format!(
                        "Co-authored-by: list-cover-app-{index:02}[bot] <{}@users.noreply.github.com>",
                        "9".repeat(60)
                    ),
                })
                .unwrap();
                c.execute(
                    "INSERT INTO agent_identity_replica_agent (
                         agent_id, name, name_version, name_normalization_version, tag, labels_json,
                         role, project_id, avatar_genome, avatar_type, avatar_version,
                         github_identity_json, terminal_reason, request_key, terminal_at_ms,
                         created_at_ms, updated_at_ms, generation, row_json
                     ) VALUES (?1, ?1, 1, 1, ?2, '[]', 'head', ?1, ?3, 'fixture-avatar', 1, ?4, ?5,
                               ?6, ?7, 1000 + ?8, 2000 + ?8, 3 + ?8, json_object('pad', ?9))",
                    params![
                        agent,
                        "t".repeat(64),
                        format!("{index:02}{}", "g".repeat(GENOME_BYTES - 2)),
                        github,
                        reason,
                        "k".repeat(54),
                        at,
                        index as i64,
                        "p".repeat(30_700),
                    ],
                )?;
                c.execute(
                    "INSERT INTO agent_runtime(agent_id,persona_ref,updated_at_ms)
                     VALUES(?1,'persona-list-cover',100)",
                    params![agent],
                )?;
                c.execute(
                    "INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,
                         residence_address_json,residence_epoch,residence_state,updated_at_ms)
                     VALUES(?1,?2,'opencode',?3,0,'live',100)",
                    params![
                        agent,
                        machine,
                        format!(r#"{{"server":"server","session":"head-{index}","version":1}}"#)
                    ],
                )?;
                if index % 3 == 0 {
                    c.execute(
                        "INSERT INTO agent_placement(project_id,workspace_id,roots_json)
                         VALUES(?1,?2,'[]')",
                        params![agent, WORKSPACE],
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();
    store
}

/// One page of agents, and the pages SQLite read from the file to build it
/// with an empty page cache, as every read after a commit has. `identity_cut`
/// false reads the page through the `agent` view, as every list did before the
/// replica-table read.
fn cold_page(
    store: &AlfonsoCoreStore,
    identity_cut: bool,
    filter: &AgentListFilter,
) -> (AgentListPage, i64) {
    store
        .with_read(|conn: &Connection| {
            // A statement first, so the connection holds the current schema.
            conn.query_row("SELECT COUNT(*) FROM agent_identity_cutover", [], |row| {
                row.get::<_, i64>(0)
            })?;
            conn.execute_batch("PRAGMA shrink_memory")?;
            let (mut misses, mut high) = (0, 0);
            let mut status = |reset| {
                // The connection is borrowed for this closure; SQLite owns the live handle.
                unsafe {
                    rusqlite::ffi::sqlite3_db_status(
                        conn.handle(),
                        rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                        &mut misses,
                        &mut high,
                        reset,
                    )
                }
            };
            assert_eq!(status(1), rusqlite::ffi::SQLITE_OK);
            let page = query_agent_page(conn, identity_cut, filter)?.unwrap();
            assert_eq!(status(0), rusqlite::ffi::SQLITE_OK);
            Ok((page, i64::from(misses)))
        })
        .unwrap()
}

fn filter(limit: usize) -> AgentListFilter {
    AgentListFilter {
        role: None,
        project_id: None,
        workspace_id: None,
        include_gone: false,
        after_agent_id: None,
        limit,
    }
}

/// The default `agent.list` page (50 live agents at most) reads the replica's
/// list columns from `replica_agent_list_cover`, so it never walks an avatar
/// genome: fewer pages than the agents it lists. The same page through the
/// `agent` view walks every listed agent's genome, several pages each.
#[test]
fn an_agent_list_page_reads_index_pages_instead_of_avatar_genomes() {
    let store = cut_store();
    let (through_view, view_pages) = cold_page(&store, false, &filter(50));
    let (from_table, table_pages) = cold_page(&store, true, &filter(50));
    eprintln!("agent list page, {LIVE} live agents: view {view_pages} pages, replica table {table_pages} pages");
    assert_eq!(from_table.rows.len(), LIVE);
    assert_eq!(from_table, through_view);
    // The fixture is only a test of the genome walk while the view still
    // pays for it.
    assert!(
        view_pages > 4 * LIVE as i64,
        "through the view: {view_pages} pages"
    );
    assert!(
        table_pages < LIVE as i64,
        "a list page read {table_pages} pages for {LIVE} agents; it walks the avatar genomes"
    );
}

/// Every list filter returns the same page from the replica table as through
/// the `agent` view: the cursor, role, project, placed workspace, gone rows
/// and the page limit with its next cursor.
#[test]
fn agent_list_pages_from_the_replica_table_match_the_agent_view() {
    let store = cut_store();
    let filters = [
        filter(50),
        filter(200),
        AgentListFilter {
            include_gone: true,
            ..filter(200)
        },
        AgentListFilter {
            include_gone: true,
            after_agent_id: Some(agent_id(40)),
            ..filter(10)
        },
        AgentListFilter {
            after_agent_id: Some(agent_id(10)),
            ..filter(5)
        },
        AgentListFilter {
            role: Some(AgentRole::Head),
            ..filter(200)
        },
        AgentListFilter {
            role: Some(AgentRole::Assistant),
            ..filter(200)
        },
        AgentListFilter {
            project_id: Some(agent_id(7)),
            ..filter(200)
        },
        AgentListFilter {
            project_id: Some(agent_id(50)),
            include_gone: true,
            ..filter(200)
        },
        AgentListFilter {
            workspace_id: Some(WORKSPACE.into()),
            include_gone: true,
            ..filter(200)
        },
    ];
    for filter in &filters {
        let (through_view, _) = cold_page(&store, false, filter);
        let (from_table, _) = cold_page(&store, true, filter);
        assert_eq!(from_table, through_view, "{filter:?}");
    }
    let (gone, _) = cold_page(&store, true, &filters[2]);
    assert_eq!(gone.rows.len(), AGENTS);
    assert!(gone.rows[LIVE..].iter().all(|row| row.terminal.is_some()));
    let (placed, _) = cold_page(&store, true, &filters[9]);
    assert_eq!(placed.rows.len(), AGENTS.div_ceil(3));
    let (short, _) = cold_page(&store, true, &filters[4]);
    assert_eq!(short.next_cursor, Some(agent_id(15)));
}
