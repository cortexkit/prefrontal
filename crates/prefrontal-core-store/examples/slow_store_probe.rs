//! Statement plans and timings for slow store-access labels, without migrations.
//!
//! Run `cargo run -p prefrontal-core-store --example slow_store_probe -- <COPY_DB>`.
//! Use an offline SQLite backup, not the running store. SELECTs use a read-only
//! connection; each write sample uses a separate transaction that is rolled back.
//! Statement timings exclude checkout, Rust row decoding, and transaction commit.
//! Separate Fleet group timings also include the production typed projections.

use std::error::Error;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{params, params_from_iter, types::Value, Connection, OpenFlags, OptionalExtension};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Clone)]
struct Probe {
    label: &'static str,
    name: &'static str,
    sql: String,
    params: Vec<Value>,
    write: bool,
    setup: Vec<Probe>,
    access: &'static str,
}

impl Probe {
    fn read(
        label: &'static str,
        name: &'static str,
        sql: impl Into<String>,
        params: Vec<Value>,
    ) -> Self {
        Self {
            label,
            name,
            sql: sql.into(),
            params,
            write: false,
            setup: vec![],
            access: "read pool",
        }
    }

    fn write(
        label: &'static str,
        name: &'static str,
        sql: impl Into<String>,
        params: Vec<Value>,
    ) -> Self {
        Self {
            write: true,
            access: "writer mutex / SQL write",
            ..Self::read(label, name, sql, params)
        }
    }

    fn writer(mut self) -> Self {
        self.access = if self.write {
            "writer mutex / SQL write"
        } else {
            "writer mutex / read SQL"
        };
        self
    }

    fn after(mut self, setup: &[Probe]) -> Self {
        fn flatten(probe: &Probe, into: &mut Vec<Probe>) {
            for prerequisite in &probe.setup {
                flatten(prerequisite, into);
            }
            let mut probe = probe.clone();
            probe.setup.clear();
            into.push(probe);
        }
        for probe in setup {
            flatten(probe, &mut self.setup);
        }
        self
    }
}

fn explain(conn: &Connection, probe: &Probe) -> Result<()> {
    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {}", probe.sql))?;
    let mut rows = stmt.query(params_from_iter(&probe.params))?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        println!(
            "  plan {} <- {}: {}",
            row.get::<_, i64>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(3)?
        );
        count += 1;
    }
    if count == 0 {
        println!("  plan: (no scan nodes)");
    }
    Ok(())
}

struct TimedRun {
    elapsed: Duration,
    prepare: Duration,
    rows: usize,
}

fn execute(conn: &Connection, probe: &Probe) -> Result<TimedRun> {
    let start = Instant::now();
    let mut stmt = conn.prepare(&probe.sql)?;
    let prepare = start.elapsed();
    let columns = stmt.column_count();
    let mut rows = stmt.query(params_from_iter(&probe.params))?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        for column in 0..columns {
            std::hint::black_box(row.get_ref(column)?);
        }
        count += 1;
    }
    let elapsed = start.elapsed();
    Ok(TimedRun {
        elapsed,
        prepare,
        rows: if probe.write {
            conn.changes() as usize
        } else {
            count
        },
    })
}

fn run_probe(read: &Connection, write: &mut Connection, probe: &Probe) -> Result<()> {
    println!(
        "\nlabel={} statement={} mode={}",
        probe.label,
        probe.name,
        if probe.write {
            "write/rollback"
        } else {
            "read-only"
        }
    );
    println!("production_access: {}", probe.access);
    println!("sql: {}\nparams: {:?}", probe.sql, probe.params);
    for setup in &probe.setup {
        println!(
            "untimed transaction prerequisite {}: {}\nparams: {:?}",
            setup.name, setup.sql, setup.params
        );
    }
    explain(if probe.write { write } else { read }, probe)?;
    let mut durations = Vec::with_capacity(5);
    let mut preparation = Vec::with_capacity(5);
    let mut stepping = Vec::with_capacity(5);
    let mut counts = Vec::with_capacity(5);
    for _ in 0..5 {
        let run = if probe.write {
            let tx = write.transaction()?;
            for setup in &probe.setup {
                execute(&tx, setup)?;
            }
            let result = execute(&tx, probe)?;
            tx.rollback()?;
            result
        } else {
            execute(read, probe)?
        };
        durations.push(run.elapsed);
        preparation.push(run.prepare);
        stepping.push(run.elapsed.saturating_sub(run.prepare));
        counts.push(run.rows);
    }
    durations.sort_unstable();
    preparation.sort_unstable();
    stepping.sort_unstable();
    println!(
        "runs=5 median_ms={:.3} max_ms={:.3} {}={counts:?}",
        durations[2].as_secs_f64() * 1000.0,
        durations[4].as_secs_f64() * 1000.0,
        if probe.write {
            "changed_rows"
        } else {
            "returned_rows"
        }
    );
    println!("prepare_median_ms={:.3} prepare_max_ms={:.3} bind_and_step_median_ms={:.3} bind_and_step_max_ms={:.3}",
        preparation[2].as_secs_f64()*1000.0, preparation[4].as_secs_f64()*1000.0,
        stepping[2].as_secs_f64()*1000.0, stepping[4].as_secs_f64()*1000.0);
    Ok(())
}

#[path = "support/live_stores.rs"]
mod live_stores;

fn copy_path(path: &Path) -> Result<std::path::PathBuf> {
    if path.is_symlink() || !path.is_file() {
        return Err("pass an existing offline database copy, not a symlink".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if std::fs::metadata(path)?.nlink() != 1 {
            return Err("hardlinked database refused; use an independent SQLite backup".into());
        }
    }
    let path = path.canonicalize()?;
    if live_stores::paths().any(|live| live == path) {
        return Err("refusing the live store; use an offline SQLite backup".into());
    }
    Ok(path)
}

/// Read SQL literals from compiled-in production source rather than maintaining
/// a second copy. Dynamic SQL uses the same substitutions as its caller.
fn source_sql(source: &str, function: &str, prefix: &str) -> Result<String> {
    let source = source
        .split_once(function)
        .ok_or_else(|| format!("source function missing: {function}"))?
        .1;
    let start = source
        .find(&format!("\"{prefix}"))
        .ok_or_else(|| format!("SQL prefix missing in {function}: {prefix}"))?
        + 1;
    let mut chars = source[start..].chars().peekable();
    let mut sql = String::new();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => return Ok(sql),
            '\\' => match chars.next().ok_or("unterminated SQL escape")? {
                'n' => sql.push('\n'),
                't' => sql.push('\t'),
                'r' => sql.push('\r'),
                '\\' => sql.push('\\'),
                '"' => sql.push('"'),
                '\n' => {
                    while chars.peek().is_some_and(|ch| ch.is_whitespace()) {
                        chars.next();
                    }
                }
                escape => return Err(format!("unsupported SQL literal escape: {escape}").into()),
            },
            ch => sql.push(ch),
        }
    }
    Err("unterminated SQL literal".into())
}

fn visible_board_work_sql() -> Result<String> {
    let source = include_str!("../src/work_graph.rs");
    let recency = source
        .split_once("const WORK_LANE_RECENCY_COUNT: usize = ")
        .and_then(|(_, tail)| tail.split_once(';'))
        .ok_or("work recency constant missing")?
        .0;
    Ok(source_sql(
        source,
        "static BOARD_VISIBLE_WORK_ITEMS_SQL:",
        "WITH candidates",
    )?
    .replace(
        "{BOARD_WORK_ITEMS_SQL}",
        prefrontal_core_store::BOARD_WORK_ITEMS_SQL,
    )
    .replace("{WORK_LANE_RECENCY_COUNT}", recency.trim()))
}

const ROOMS: &str = include_str!("../src/rooms.rs");
const MANAGER: &str = include_str!("../src/manager.rs");
const SYNC: &str = include_str!("../src/entorhinal_session_sync.rs");
const CONSULT: &str = include_str!("../src/consult.rs");
const USER_PROFILE: &str = include_str!("../src/user_profile.rs");

fn room_list_sql() -> Result<String> {
    let source = include_str!("../src/rooms/listing.rs");
    let project = source_sql(source, "fn listed_rooms_sql()", "(")?;
    let listed = source_sql(source, "fn listed_rooms_sql()", "SELECT room_id, agent_id")?
        .replace("{project_fallback_leg}", &project);
    Ok(
        source_sql(source, "fn room_list_projection_sql(", "SELECT resolved.*")?
            .replace("{listed}", &listed),
    )
}

fn statements(conn: &Connection, now: i64) -> Result<Vec<Probe>> {
    let mut probes = vec![];
    fleet_statements(conn, &mut probes)?;
    agent_details_statements(conn, &mut probes, now)?;
    board_render_statements(conn, &mut probes)?;
    for (label, kind) in [
        ("board.versions_watch", Some("board")),
        ("change_journal::JournalWriter::evaluate (run_writer)", None),
        (
            "change_journal::JournalWriter::evaluate (run_writer)",
            Some("board"),
        ),
    ] {
        probes.push(Probe::read(
            label,
            "list_rooms_for_user",
            room_list_sql()?,
            vec![kind
                .map(|kind| Value::Text(kind.into()))
                .unwrap_or(Value::Null)],
        ));
    }
    probes.push(Probe::read(
        "change_journal::JournalWriter::evaluate (run_writer)",
        "pending_for_any_user_filter",
        source_sql(
            include_str!("../src/ask.rs"),
            "fn pending_for_any_user_filter_in",
            "SELECT * FROM ask_requests",
        )?,
        vec![],
    ));
    probes.push(Probe::read(
        "list_finalized_worktree_tasks (ManagerTaskStore)",
        "list_finalized_worktree_tasks",
        source_sql(MANAGER, "fn list_finalized_worktree_tasks", "SELECT")?,
        vec![],
    ));
    sync_statements(conn, &mut probes, now)?;
    recovery_statements(conn, &mut probes, now)?;
    consult_statements(conn, &mut probes, now)?;
    retention_statements(conn, &mut probes, now)?;
    board_subscription_statements(conn, &mut probes)?;
    outbox_and_observe_statements(conn, &mut probes, now)?;
    waiter_statements(conn, &mut probes)?;
    status_and_profile_statements(conn, &mut probes, now)?;
    // Per-entity probes choose real rows from the copy rather than timing empty
    // lookups with fabricated IDs. Selection queries are not timed workloads.
    room_statements(conn, &mut probes)?;
    ask_statements(conn, &mut probes)?;
    for probe in &mut probes {
        probe.sql =
            prefrontal_core_store::sql_for_deferred_indexes(conn, std::mem::take(&mut probe.sql))?;
    }
    Ok(probes)
}

fn agent_details_statements(conn: &Connection, probes: &mut Vec<Probe>, now: i64) -> Result<()> {
    let agent: Option<String> = conn.query_row(
        "SELECT agent_id FROM work_owner GROUP BY agent_id ORDER BY count(*) DESC,agent_id LIMIT 1",
        [], |r| r.get(0),
    ).optional()?;
    let Some(agent) = agent else {
        println!("SKIP agent.details: no stored work owners");
        return Ok(());
    };
    let agents = serde_json::to_string(&[&agent])?;
    let candidates = include_str!("../src/agent_details_owned_candidates.sql");
    let states = include_str!("../src/agent_details_work_states.sql");
    let work = include_str!("../src/agent_details_owned_work.sql");
    for (name, sql, limit, state) in [
        (
            "active_counts",
            format!(
                "{candidates}{states}{}",
                include_str!("../src/agent_details_active_counts.sql")
            ),
            Value::Null,
            "active",
        ),
        (
            "running_counts",
            format!(
                "{candidates}{states}{}",
                include_str!("../src/agent_details_running_counts.sql")
            ),
            Value::Null,
            "running",
        ),
        (
            "running_page",
            format!(
                "{candidates}{work}{}",
                include_str!("../src/agent_details_running_page.sql")
            ),
            51_i64.into(),
            "running",
        ),
    ] {
        probes.push(Probe::read(
            "agent.details",
            name,
            sql,
            vec![
                agents.clone().into(),
                Value::Null,
                Value::Null,
                Value::Null,
                limit,
                Value::Null,
                state.to_string().into(),
            ],
        ));
    }
    probes.push(Probe::read(
        "agent.details",
        "history_counts",
        include_str!("../src/agent_details_history_counts.sql"),
        vec![agents.clone().into()],
    ));
    probes.push(Probe::read(
        "agent.details",
        "history_page",
        concat!(
            include_str!("../src/agent_details_history_candidates.sql"),
            include_str!("../src/agent_details_owned_work.sql"),
            include_str!("../src/agent_details_work_page.sql"),
        ),
        vec![
            agents.into(),
            Value::Null,
            Value::Null,
            Value::Null,
            21_i64.into(),
            Value::Null,
        ],
    ));
    let source = include_str!("../src/agent_details.rs");
    probes.push(Probe::read(
        "agent.details",
        "closed_asks",
        include_str!("../src/agent_details_closed_asks.sql"),
        vec![
            agent.clone().into(),
            Value::Null,
            Value::Null,
            21_i64.into(),
        ],
    ));
    probes.push(Probe::read(
        "agent.details",
        "status_history",
        source_sql(
            source,
            "fn agent_status_history(",
            "SELECT text,state,at_ms",
        )?,
        vec![
            agent.clone().into(),
            now.saturating_sub(prefrontal_core_store::agent_details::STATUS_MAX_AGE_MS)
                .into(),
        ],
    ));
    let page = concat!(
        include_str!("../src/agent_details_history_candidates.sql"),
        include_str!("../src/agent_details_owned_work.sql"),
        include_str!("../src/agent_details_work_page.sql")
    );
    let requested = conn
        .prepare(page)?
        .query_map(
            params![
                serde_json::to_string(&[&agent])?,
                None::<i64>,
                None::<String>,
                None::<String>,
                21,
                None::<String>
            ],
            |r| Ok(serde_json::json!({"source":r.get::<_,String>(13)?,"id":r.get::<_,String>(1)?})),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    probes.push(Probe::read(
        "agent.details",
        "executions (first work page)",
        include_str!("../src/agent_details_executions.sql"),
        vec![serde_json::to_string(&requested)?.into()],
    ));
    probes.push(Probe::read(
        "agent.details", "timeline.board_log",
        "SELECT seq,ordinal,subject_kind,after_value,occurred_at FROM board_change_log WHERE agent=?1 ORDER BY seq DESC,ordinal DESC LIMIT 256",
        vec![agent.into()],
    ));
    Ok(())
}

fn agent_details_timings(path: &Path) -> Result<()> {
    use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
    let store = AlfonsoCoreStore::open_read_only(&dev_descriptor(
        "slow-store-probe-details",
        path.to_string_lossy(),
    ))?;
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let agent: Option<String> = conn.query_row(
        "SELECT agent_id FROM work_owner GROUP BY agent_id ORDER BY count(*) DESC,agent_id LIMIT 1",[],|r| r.get(0),
    ).optional()?;
    let Some(agent) = agent else { return Ok(()) };
    macro_rules! time {
        ($name:expr, $read:expr) => {{
            let mut times = Vec::new();
            let mut counts = Vec::new();
            for _ in 0..5 {
                let start = Instant::now();
                let rows = $read?;
                times.push(start.elapsed());
                counts.push(rows.len());
            }
            times.sort();
            println!("label=agent.details typed={} agent={} production_access=read-pool runs=5 median_ms={:.3} max_ms={:.3} returned_rows={counts:?}",
                $name, agent, times[2].as_secs_f64()*1000.0,times[4].as_secs_f64()*1000.0);
        }};
    }
    time!(
        "history_page",
        store.agent_details_work_filtered(&agent, None, None, 21)
    );
    time!("history_counts", store.agent_details_work_counts(&agent));
    time!("active_counts", store.agent_details_active_counts(&agent));
    time!("running_counts", store.agent_details_running_counts(&agent));
    time!(
        "running_page",
        store.agent_details_running_work(&agent, None, 51)
    );
    time!(
        "closed_asks",
        store.agent_details_closed_asks(&agent, None, 21)
    );
    time!("timeline", store.agent_timeline(&agent, None, 21));
    let page = store.agent_details_work_filtered(&agent, None, None, 21)?;
    time!("executions", store.agent_details_executions(&page));
    Ok(())
}

fn fleet_statements(conn: &Connection, probes: &mut Vec<Probe>) -> Result<()> {
    let label = "fleet_status::read_fleet_status";
    let source = include_str!("../src/fleet_status.rs");
    let cut: bool = conn.query_row(
        "SELECT type='view' FROM sqlite_schema WHERE name='agent'",
        [],
        |r| r.get(0),
    )?;
    let residence = source_sql(
        source,
        "fn residence_in(",
        if cut {
            "SELECT local.agent_id,a.project_id"
        } else {
            "SELECT local.agent_id,local.project_id"
        },
    )?
    .replace(
        "{RELEASE_JOIN}",
        &source_sql(source, "const RELEASE_JOIN:", "LEFT JOIN")?,
    )
    .replace(
        "{COLUMNS}",
        &source_sql(
            include_str!("../src/released_here.rs"),
            "const COLUMNS:",
            "e.released_at_ms",
        )?,
    );
    probes.push(Probe::read(label, "residence.rows", &residence, vec![]));
    probes.push(Probe::read(
        label,
        "residence.placement_ready",
        source_sql(
            source,
            "fn fleet_status_in(",
            "SELECT 1 FROM agent_placement_state",
        )?,
        vec![],
    ));
    if cut {
        probes.push(Probe::read(
            label,
            "residence.activation",
            source_sql(
                source,
                "fn fleet_status_in(",
                "SELECT state FROM agent_identity_cutover",
            )?,
            vec![],
        ));
        let pair = source_sql(
            include_str!("../src/agent_identity_replica.rs"),
            "fn applied_pair(",
            "SELECT incarnation",
        )?;
        probes.push(Probe::read(label, "residence.applied_pair", &pair, vec![]));
        probes.push(
            Probe::read("agent_identity_applied_pair", "applied_pair", pair, vec![]).writer(),
        );
    }
    let rows = conn
        .prepare(&residence)?
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let ids = rows
        .iter()
        .map(|(id, _, _)| id.as_str())
        .collect::<Vec<_>>();
    for agent in &ids {
        probes.push(Probe::read(
            label,
            "board.live_lanes",
            source_sql(
                include_str!("../src/board_records.rs"),
                "const LIVE_LANES_SQL:",
                "SELECT id, title",
            )?,
            vec![agent.to_string().into()],
        ));
        probes.push(Probe::read(label, "board.status",
            "SELECT props,updated_at FROM board_block WHERE agent=?1 AND lane='status' AND retired_at IS NULL",
            vec![agent.to_string().into()]));
    }
    probes.push(Probe::read(
        label,
        "work.running_counts",
        concat!(
            include_str!("../src/agent_details_owned_candidates.sql"),
            include_str!("../src/agent_details_work_states.sql"),
            include_str!("../src/agent_details_running_counts.sql")
        ),
        vec![
            serde_json::to_string(&ids)?.into(),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            "running".to_string().into(),
        ],
    ));
    // Both production statements bind one JSON array: the placed projects for
    // the roots read, the fleet's agent ids for the pending asks read.
    let projects: String = conn.query_row(
        "SELECT json_group_array(project_id) FROM agent_placement",
        [],
        |r| r.get(0),
    )?;
    for (name, prefix, array) in [
        (
            "asks.placement_roots",
            "SELECT project_id,roots_json",
            projects,
        ),
        (
            "asks.pending",
            "SELECT COALESCE(a.asker_agent_id,a.head_agent_id)",
            serde_json::to_string(&ids)?,
        ),
    ] {
        probes.push(Probe::read(
            label,
            name,
            source_sql(source, "fn asks_in(", prefix)?,
            vec![array.into()],
        ));
    }
    Ok(())
}

fn fleet_group_timings(path: &Path) -> Result<()> {
    use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore, FleetGroup};
    let store = AlfonsoCoreStore::open_read_only(&dev_descriptor(
        "slow-store-probe-fleet",
        path.to_string_lossy(),
    ))?;
    // An initial read establishes the held residence rows. Passing None for
    // every sample would force all four groups and defeat group isolation.
    let baseline = store
        .read_fleet_status(&std::collections::BTreeSet::new(), None)
        .map_err(|e| format!("fleet bootstrap: {e:?}"))?;
    println!("\nFleet group timings include typed row conversion and the shared residence/activation checks. The bootstrap warmed all groups; the offline copy must not change.");
    let mut slowest = ("residence", Duration::ZERO);
    for (name, group) in [
        ("residence", FleetGroup::Residence),
        ("board", FleetGroup::Board),
        ("work", FleetGroup::Work),
        ("asks", FleetGroup::Asks),
    ] {
        let wanted = [group].into_iter().collect();
        let expected: std::collections::BTreeSet<_> =
            [FleetGroup::Residence, group].into_iter().collect();
        let mut timings = vec![];
        for _ in 0..5 {
            let started = Instant::now();
            let read = store
                .read_fleet_status(&wanted, Some(&baseline.agents))
                .map_err(|e| format!("fleet {name}: {e:?}"))?;
            timings.push(started.elapsed());
            if read.groups() != expected {
                return Err(format!("fleet {name}: residence changed or unrequested groups were read; use an offline copy").into());
            }
            std::hint::black_box(read);
        }
        timings.sort_unstable();
        println!("label=fleet_status::read_fleet_status group={name} production_access=read-pool runs=5 median_ms={:.3} max_ms={:.3} over_50ms_budget={}",
            timings[2].as_secs_f64()*1000.0, timings[4].as_secs_f64()*1000.0, timings[4] >= Duration::from_millis(50));
        if timings[2] > slowest.1 {
            slowest = (name, timings[2]);
        }
    }
    println!("fleet slowest_group={} median_ms={:.3}; compare that group's statement plans and SQL timings above", slowest.0, slowest.1.as_secs_f64()*1000.0);
    Ok(())
}

fn board_render_statements(conn: &Connection, probes: &mut Vec<Probe>) -> Result<()> {
    let label = "board.render";
    let owner: Option<(String, String)> = conn.query_row(
        "SELECT b.agent,json_extract(a.residence_address_json,'$.session') FROM board b JOIN agent a ON a.agent_id=b.agent
         WHERE json_valid(a.residence_address_json) AND json_extract(a.residence_address_json,'$.session') IS NOT NULL
         ORDER BY (SELECT count(*) FROM board_item i WHERE i.agent=b.agent AND i.retired_at IS NULL) DESC,b.agent LIMIT 1",
        [], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((agent, session)) = owner else {
        return Ok(());
    };
    for (name, sql) in [
        (
            "show.live_lanes",
            source_sql(
                include_str!("../src/board_records.rs"),
                "const LIVE_LANES_SQL:",
                "SELECT id, title",
            )?,
        ),
        (
            "state.native_blocks",
            source_sql(
                include_str!("../src/board_records.rs"),
                "fn list_blocks(",
                "SELECT block_id",
            )?,
        ),
        (
            "show.generation",
            source_sql(
                include_str!("../src/board_generations/agent.rs"),
                "fn agent_validator(",
                "SELECT s.incarnation",
            )?,
        ),
    ] {
        probes.push(Probe::read(label, name, sql, vec![agent.clone().into()]));
    }
    probes.push(Probe::read(
        label,
        "show.paused_workers",
        source_sql(
            include_str!("../src/worker_pause.rs"),
            "const PAUSED_TASKS_FOR_PARENT_SQL",
            "SELECT p.background_task_id",
        )?,
        vec![session.clone().into()],
    ));
    probes.push(Probe::read(
        label,
        "state.visible_asks",
        source_sql(
            include_str!("../src/ask.rs"),
            "const LIST_BOARD_ASKS_SQL:",
            "SELECT *",
        )?,
        vec![session.clone().into()],
    ));
    let work_source = include_str!("../src/work_graph.rs");
    let work = visible_board_work_sql()?;
    let item: Option<String> = conn
        .query_row(
            &format!("SELECT id FROM ({work}) LIMIT 1"),
            [&session],
            |r| r.get(0),
        )
        .optional()?;
    probes.push(Probe::read(
        label,
        "state.work_scope",
        work,
        vec![session.into()],
    ));
    if let Some(item) = item {
        probes.push(Probe::read(
            label,
            "state.work_readiness (per item)",
            source_sql(work_source, "fn work_ready_conn(", "SELECT EXISTS")?.replace(
                "{READY_PREDICATE}",
                &source_sql(work_source, "const READY_PREDICATE:", "\n")?,
            ),
            vec![item.clone().into()],
        ));
        probes.push(Probe::read(
            label,
            "state.work_blockers (per item)",
            source_sql(ROOMS, "fn project_work_lane(", "SELECT from_id")?,
            vec![item.into()],
        ));
    }
    Ok(())
}

fn sync_statements(conn: &Connection, probes: &mut Vec<Probe>, now: i64) -> Result<()> {
    let ended = prefrontal_core_store::entorhinal_session_sync::SESSION_ENDED_PREDICATE;
    let broca = source_sql(SYNC, "const BROCA_SESSION_TASK", "task.substrate")?;
    for (op, is_ended) in [("end", true), ("runner", false)] {
        let state = if is_ended {
            ended.to_string()
        } else {
            format!("NOT {ended}")
        };
        let position = if is_ended {
            source_sql(
                SYNC,
                "fn task_candidates_sql(",
                "CASE WHEN COALESCE(sync.attempts, 0) > 0",
            )?
        } else {
            "COALESCE(task.finalized_at, task.time_updated)".into()
        };
        let order = if is_ended {
            "retried, position"
        } else {
            "position"
        };
        let sql = source_sql(
            SYNC,
            "fn task_candidates_sql(",
            "WITH selected AS MATERIALIZED",
        )?
        .replace("{BROCA_SESSION_TASK}", &broca)
        .replace("{state}", &state)
        .replace("{position}", &position)
        .replace("{order}", order);
        probes.push(Probe::read(
            "entorhinal_session_sync",
            "task_candidates",
            sql,
            vec![op.to_string().into(), now.into(), 100_i64.into()],
        ));
    }
    probes.push(Probe::read(
        "entorhinal_session_sync",
        "orphan_end_candidates",
        source_sql(
            SYNC,
            "fn entorhinal_orphan_end_candidates(",
            "SELECT sync.background_task_id",
        )?
        .replace("{BROCA_SESSION_TASK}", &broca)
        .replace("{SESSION_ENDED_PREDICATE}", ended),
        vec![now.into(), 100_i64.into()],
    ));
    probes.push(Probe::read(
        "entorhinal_session_sync",
        "ephemeral_end_candidates",
        source_sql(
            SYNC,
            "fn entorhinal_ephemeral_end_candidates(",
            "SELECT e.session",
        )?
        .replace(
            "{EPHEMERAL_ENDED_PREDICATE}",
            prefrontal_core_store::entorhinal_session_sync::EPHEMERAL_ENDED_PREDICATE,
        ),
        vec![
            "slow-store-probe-offline-incarnation".to_string().into(),
            now.into(),
            100_i64.into(),
        ],
    ));
    probes.push(Probe::read(
        "entorhinal_session_sync",
        "rekey_candidates",
        source_sql(
            SYNC,
            "fn rekey_candidates_sql(",
            "WITH selected AS MATERIALIZED",
        )?
        .replace("{BROCA_SESSION_TASK}", &broca)
        .replace("{SESSION_ENDED_PREDICATE}", ended)
        .replace("{BIND_PREFIX}", "alfonso:"),
        vec![50_i64.into(), now.into()],
    ));
    let machine: Option<String> = conn
        .query_row(
            "SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(machine) = machine {
        let source = include_str!("../src/entorhinal_head_registration.rs");
        let mut sql =
            prefrontal_core_store::entorhinal_head_registration::HEAD_REGISTRATION_CANDIDATES_SQL
                .to_owned();
        let is_cut: bool = conn.query_row(
            "SELECT type='view' FROM sqlite_schema WHERE name='agent'",
            [],
            |r| r.get(0),
        )?;
        if is_cut {
            sql = sql.replace(
                "/* create continuation */ NULL",
                &source_sql(source, "const CREATE_ROOT_SQL:", "(")?,
            );
        }
        let has_hosts: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_instance')", [], |r| r.get(0))?;
        if has_hosts {
            sql = sql.replace(
                "/* host root */ NULL",
                &source_sql(source, "if has_hosts {", "(SELECT COALESCE")?,
            );
        }
        probes.push(Probe::read(
            "entorhinal_session_sync",
            "head_candidates (local machine)",
            sql,
            // Parameters: local machine, current time, optional agent, pass limit, runner-head harness JSON.
            vec![
                machine.into(),
                now.into(),
                Value::Null,
                50_i64.into(),
                serde_json::json!(
                    prefrontal_core_store::agent_registry::THALAMUS_RUNNER_HEAD_HARNESSES
                )
                .to_string()
                .into(),
            ],
        ));
    } else {
        println!("SKIP head candidates: no local machine binding on the copy");
    }
    let gathers = Probe::write(
        "entorhinal_session_sync",
        "one_time_ephemeral_backfill_gathers",
        source_sql(
            SYNC,
            "fn backfill_entorhinal_ephemeral_sessions(",
            "INSERT INTO entorhinal_ephemeral_session",
        )?,
        vec![
            now.into(),
            prefrontal_core_store::entorhinal_session_sync::MAX_BIND_SESSION_BYTES.into(),
        ],
    );
    let consults = Probe::write(
        "entorhinal_session_sync",
        "one_time_ephemeral_backfill_consults",
        source_sql(
            SYNC,
            "let consults = tx.execute(",
            "INSERT INTO entorhinal_ephemeral_session",
        )?
        .replace("{BIND_PREFIX}", "alfonso:"),
        vec![
            now.into(),
            prefrontal_core_store::entorhinal_session_sync::MAX_BIND_SESSION_BYTES.into(),
        ],
    )
    .after(std::slice::from_ref(&gathers));
    probes.extend([gathers, consults]);
    Ok(())
}

fn recovery_statements(conn: &Connection, probes: &mut Vec<Probe>, now: i64) -> Result<()> {
    let label = "recovery_loop:store_snapshot";
    let source = include_str!("../src/effects.rs");
    let routing_wait = include_str!("../src/routing_wait.rs");
    let account_wait = source_sql(routing_wait, "const ACCOUNT_WAIT_HELD_CLAUSE:", "(")?;
    let account_reprobe = source_sql(
        routing_wait,
        "const PROVIDER_RETRY_WITH_LIVE_ACCOUNT_REPROBE_CLAUSE:",
        "(",
    )?;
    let sibling = source_sql(
        source,
        "const LOGICAL_DELIVERY_SIBLING_PREDICATE:",
        "sib.effect_id",
    )?;
    let nonterminal = source_sql(
        MANAGER,
        "fn list_non_terminal_tasks(",
        "SELECT * FROM manager_task",
    )?;
    // Reuse the production predicate/order when selecting a representative
    // heartbeat chunk. The discovery itself is not part of its timing.
    let ids = conn
        .prepare(&nonterminal.replace("SELECT *", "SELECT background_task_id"))?
        .query_map([], |r| r.get::<_, String>(0))?
        .take(500)
        .collect::<rusqlite::Result<Vec<_>>>()?;
    probes.push(Probe::read(
        label,
        "list_non_terminal_tasks",
        nonterminal,
        vec![],
    ));
    if !ids.is_empty() {
        let marks = vec!["?"; ids.len()].join(",");
        probes.push(Probe::read(
            label,
            "hydrate_nonterminal_task_heartbeats (first chunk, up to 500)",
            source_sql(
                include_str!("../src/task_run_heartbeat.rs"),
                "fn hydrate_many(",
                "SELECT background_task_id",
            )?
            .replace("{marks}", &marks),
            ids.into_iter().map(Value::Text).collect(),
        ));
    }
    for (function, prefix, name) in [
        (
            "fn count_unsettled_intents(",
            "SELECT ",
            "count_unsettled_intents",
        ),
        (
            "fn list_unsettled_critical_intents(",
            "SELECT effect_id, status",
            "list_unsettled_critical_intents",
        ),
        (
            "fn list_owner_held_intents(",
            "SELECT effect_id, effect_type",
            "list_owner_held_intents",
        ),
        (
            "fn list_host_queued_intents(",
            "SELECT effect_id, host_queued_at",
            "list_host_queued_intents",
        ),
    ] {
        probes.push(Probe::read(
            label,
            name,
            source_sql(source, function, prefix)?
                .replacen("{}", &account_wait, 1)
                .replacen("{}", &account_reprobe, 1)
                .replace("{LOGICAL_DELIVERY_SIBLING_PREDICATE}", &sibling),
            vec![],
        ));
    }
    probes.push(Probe::read(
        label,
        "count_recently_settled_intents",
        source_sql(
            source,
            "fn count_recently_settled_intents(",
            "SELECT COUNT(*)",
        )?,
        vec![now.saturating_sub(600_000).into()],
    ));
    probes.push(Probe::read(
        label,
        "active_room_count",
        source_sql(ROOMS, "fn room_health_counts(", "SELECT COUNT(*)")?,
        vec![],
    ));
    probes.push(Probe::read(
        label,
        "quarantined_room_count",
        source_sql(ROOMS, "fn room_health_counts(", "SELECT COUNT(DISTINCT")?,
        vec![now.saturating_sub(86_400_000).into()],
    ));
    let label = "recovery_loop:intent_preflight";
    probes.push(
        Probe::read(
            label,
            "exhausted_not_sent_candidates",
            source_sql(
                source,
                "fn terminalize_exhausted_not_sent_intents(",
                "SELECT effect_id",
            )?,
            vec![8_i64.into(), now.into()],
        )
        .writer(),
    );
    let label = "recovery_loop:orphaned_terminal_intent_settlement";
    probes.push(
        Probe::read(
            label,
            "orphaned_terminal_intents",
            source_sql(
                source,
                "fn settle_orphaned_terminal_intents(",
                "SELECT effect_id",
            )?,
            vec![],
        )
        .writer(),
    );
    probes.push(Probe::write(
        label,
        "settle_orphaned_terminal_intents",
        source_sql(
            source,
            "fn settle_orphaned_terminal_intents(",
            "UPDATE effect_intent SET settled_at",
        )?,
        vec![now.into()],
    ));
    let undelivered = source_sql(source, "const UNDELIVERED_WAKE_PREDICATE:", "(")?;
    let label = "recovery_loop:terminal_create_orphan_reap";
    let prune = Probe::write(
        label,
        "prune_settled_intents",
        source_sql(
            source,
            "fn prune_settled_intents(",
            "DELETE FROM effect_intent ",
        )?
        .replace("{UNDELIVERED_WAKE_PREDICATE}", &undelivered),
        vec![now.saturating_sub(3_600_000).into()],
    );
    probes.push(prune.clone());
    probes.push(
        Probe::write(
            label,
            "prune_effect_tombstones",
            source_sql(
                source,
                "fn prune_settled_intents(",
                "DELETE FROM effect_intent_tombstone",
            )?,
            vec![now.saturating_sub(3_600_000 + 30 * 86_400_000).into()],
        )
        .after(&[prune]),
    );
    Ok(())
}

fn consult_statements(conn: &Connection, probes: &mut Vec<Probe>, now: i64) -> Result<()> {
    let label = "consult_recovery";
    let attempt = source_sql(CONSULT, "const SELECT_ATTEMPT:", "SELECT attempt_id")?;
    let page = CONSULT
        .split_once("fn list_recovery_page_after(")
        .ok_or("recovery page missing")?
        .1;
    for cursor in [Value::Null, Value::Text("".into())] {
        probes.push(
            Probe::read(
                label,
                "active_consult_recovery_page",
                source_sql(page, "let mut consult_stmt", "SELECT c.consult_id")?.replace("{}", "8"),
                vec![cursor],
            )
            .writer(),
        );
    }
    for (marker, name) in [
        ("let mut cancel_stmt", "canceling_attempt_page"),
        ("let mut due_stmt", "due_attempt_page"),
    ] {
        probes.push(
            Probe::read(
                label,
                name,
                source_sql(page, marker, "{SELECT_ATTEMPT}")?
                    .replace("{SELECT_ATTEMPT}", &attempt)
                    .replace("{}", "8"),
                vec![now.into()],
            )
            .writer(),
        );
    }
    probes.push(Probe::read(
        label,
        "earliest_live_llm_attempt_action_at",
        source_sql(CONSULT, "fn consult_action_minimum(", "SELECT MIN(due)")?,
        vec![now.into(), 86_400_000_i64.into(), 0_i64.into()],
    ));
    probes.push(
        Probe::read(
            label,
            "overdue_canceling_attempts",
            source_sql(
                CONSULT,
                "fn overdue_canceling_attempts_sql(",
                "{SELECT_ATTEMPT}",
            )?
            .replace("{SELECT_ATTEMPT}", &attempt),
            vec![now.into(), (now - 300_000).into()],
        )
        .writer(),
    );
    probes.push(
        Probe::read(
            label,
            "terminal_consults_with_canceling_attempts",
            source_sql(
                CONSULT,
                "fn settle_canceling_attempts_on_terminal_consults(",
                "SELECT DISTINCT a.consult_id",
            )?,
            vec![],
        )
        .writer(),
    );
    let caller: Option<String> = conn
        .query_row(
            "SELECT caller_session FROM consult WHERE phase NOT IN ('done','failed','superseded')
         GROUP BY caller_session ORDER BY count(*) DESC, caller_session LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(caller) = caller {
        probes.push(
            Probe::read(
                "drains",
                "non_terminal_consults_for_caller",
                source_sql(
                    CONSULT,
                    "fn non_terminal_consults_for_caller(",
                    "SELECT c.consult_id",
                )?,
                vec![caller.clone().into()],
            )
            .writer(),
        );
        let consult: String = conn.query_row(
            "SELECT consult_id FROM consult WHERE caller_session=?1 AND phase NOT IN ('done','failed','superseded') ORDER BY updated_at LIMIT 1",
            [&caller], |r| r.get(0))?;
        probes.push(
            Probe::read(
                "drains",
                "campaign_owner_park_asks",
                source_sql(
                    include_str!("../src/campaign.rs"),
                    "fn spec_campaign_owner_parked_conn(",
                    "SELECT request_id",
                )?,
                vec![consult.clone().into()],
            )
            .writer(),
        );
        probes.push(
            Probe::read(
                "drains",
                "spec_dispatch_wait",
                source_sql(
                    include_str!("../src/work_graph.rs"),
                    "fn spec_dispatch_wait_conn(",
                    "SELECT wi.id",
                )?,
                vec![consult.clone().into()],
            )
            .writer(),
        );
        probes.push(
            Probe::read(
                label,
                "per_consult_due_attempts",
                source_sql(CONSULT, "fn list_due_attempts(", "{SELECT_ATTEMPT}")?
                    .replace("{SELECT_ATTEMPT}", &attempt)
                    .replace("{}", "8"),
                vec![consult.into(), now.into()],
            )
            .writer(),
        );
    } else {
        println!("SKIP caller-consult fanout: no nonterminal consults");
    }
    Ok(())
}

fn retention_statements(conn: &Connection, probes: &mut Vec<Probe>, now: i64) -> Result<()> {
    let label = "prune_wake_fire_history";
    let source = include_str!("../src/retention_prune.rs");
    let cutoff = now.saturating_sub(30 * 86_400_000);
    let bus_cutoff = now.saturating_sub(86_400_000);
    let fire = conn
        .query_row(
            &source_sql(
                source,
                "const WAKE_HISTORY_CANDIDATES_SQL",
                "SELECT fire_id",
            )?,
            params![cutoff, 1],
            |row| row.get::<_, Value>(0),
        )
        .optional()?
        .unwrap_or(Value::Null);
    let tombstone = conn.query_row(
        "SELECT fire_id FROM wake_fire_tombstone WHERE deleted_at<?1 ORDER BY deleted_at,fire_id LIMIT 1",
        [cutoff.min(bus_cutoff)], |row| row.get::<_, Value>(0),
    ).optional()?.unwrap_or(Value::Null);
    let tombstones = Probe::write(
        label,
        "expire_tombstones",
        source_sql(
            source,
            "fn prune_wake_fire_history(",
            "DELETE FROM wake_fire_tombstone",
        )?,
        vec![tombstone, cutoff.min(bus_cutoff).into(), bus_cutoff.into()],
    );
    let evidence = Probe::write(
        label,
        "insert_tombstones",
        source_sql(
            source,
            "const WAKE_HISTORY_TOMBSTONES_SQL",
            "INSERT INTO wake_fire_tombstone",
        )?,
        vec![cutoff.into(), fire.clone(), now.into()],
    );
    let delete = Probe::write(
        label,
        "delete_history",
        source_sql(
            source,
            "const WAKE_HISTORY_DELETE_SQL",
            "DELETE FROM wake_fire WHERE",
        )?,
        vec![cutoff.into(), fire],
    );
    probes.push(tombstones.clone());
    probes.push(evidence.clone().after(std::slice::from_ref(&tombstones)));
    probes.push(delete.after(&[tombstones, evidence]));
    Ok(())
}

fn board_subscription_statements(conn: &Connection, probes: &mut Vec<Probe>) -> Result<()> {
    let label = "board_generations::agent::finish";
    let source = include_str!("../src/board_generations/agent.rs");
    probes.push(Probe::read(
        label,
        "pending_check",
        source_sql(
            source,
            "fn finish(",
            "SELECT agent FROM board_generation_dirty_owner",
        )?,
        vec![],
    ));
    let agent: Option<String> = conn
        .query_row(
            "SELECT agent FROM board_owner_generation ORDER BY agent LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(agent) = agent {
        let params = vec![agent.into()];
        probes.push(Probe::read(
            label,
            "owner_dependencies",
            source_sql(
                source,
                "fn finish(",
                "SELECT kind,object_key FROM board_dependency",
            )?,
            params.clone(),
        ));
        probes.push(Probe::read(
            label,
            "generation_validator",
            source_sql(source, "fn agent_validator(", "SELECT s.incarnation")?,
            params,
        ));
    }
    Ok(())
}
fn outbox_and_observe_statements(
    conn: &Connection,
    probes: &mut Vec<Probe>,
    now: i64,
) -> Result<()> {
    let label = "bus.outbox_publish";
    let source = include_str!("../src/bus_outbox.rs");
    let columns = source_sql(source, "const COLUMNS:", "outbox_seq")?;
    let pending = source_sql(source, "fn pending_family_sql()", "SELECT {COLUMNS}")?
        .replace("{COLUMNS}", &columns);
    for family in prefrontal_core_store::bus_outbox::OUTBOX_FAMILIES {
        probes.push(Probe::read(
            label,
            "pending",
            &pending,
            vec![Value::Text(family.into())],
        ));
    }
    let rows = conn.prepare(
        "SELECT outbox_seq,family,object_key,object_key2,subject FROM bus_outbox
         WHERE outbox_seq IN (SELECT COALESCE(min(CASE WHEN published_at IS NULL AND quarantined_at IS NULL THEN outbox_seq END),max(outbox_seq)) FROM bus_outbox GROUP BY family)
         ORDER BY outbox_seq")?.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?,
            r.get::<_, String>(2)?, r.get::<_, Option<String>>(3)?, r.get::<_, Option<String>>(4)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (seq, family, key, key2, subject) in rows {
        let digest = match family.as_str() {
            "room" => (
                "SELECT kind,author_kind",
                vec![
                    key.clone().into(),
                    key2.clone().map(Value::Text).unwrap_or(Value::Null),
                ],
            ),
            "wake" => ("SELECT fire_id,agent_id", vec![key.clone().into()]),
            "peer" => (
                "SELECT canonical_request_hash",
                vec![
                    key.clone().into(),
                    key2.map(Value::Text).unwrap_or(Value::Null),
                ],
            ),
            "event" => (
                "SELECT digest FROM digest_delivered_event",
                vec![key.clone().into()],
            ),
            _ => continue,
        };
        probes.push(
            Probe::read(
                label,
                "record_digest",
                source_sql(source, "fn record_digest(", digest.0)?,
                digest.1,
            )
            .writer(),
        );
        let kind = if family == "room" { "room" } else { "session" };
        let raw_token: Option<String> = conn
            .query_row(
                "SELECT raw_id FROM bus_subject_token WHERE kind=?1 ORDER BY raw_id LIMIT 1",
                [kind],
                |r| r.get(0),
            )
            .optional()?;
        probes.push(
            Probe::read(
                label,
                "subject_token",
                source_sql(source, "fn bus_subject_token(", "SELECT token")?,
                vec![kind.to_string().into(), raw_token.unwrap_or(key).into()],
            )
            .writer(),
        );
        let address = Probe::write(
            label,
            "address",
            source_sql(source, "fn bus_address(", "UPDATE bus_outbox SET subject")?,
            vec![
                seq.into(),
                subject.unwrap_or_else(|| "probe.offline".into()).into(),
            ],
        );
        probes.push(address.clone());
        let stamp = Probe::write(
            label,
            "stamp_outbox",
            source_sql(
                source,
                "fn bus_stamp(",
                "UPDATE bus_outbox SET published_at",
            )?,
            vec![seq.into(), now.into(), 1_i64.into()],
        )
        .after(&[address]);
        for (function, prefix, name, params) in [
            (
                "fn bus_attempt(",
                "UPDATE bus_outbox SET attempts",
                "attempt",
                vec![seq.into(), Value::Null],
            ),
            (
                "fn bus_record_error(",
                "UPDATE bus_outbox SET last_error",
                "record_error",
                vec![seq.into(), "probe".to_string().into()],
            ),
        ] {
            probes.push(Probe::write(
                label,
                name,
                source_sql(source, function, prefix)?,
                params,
            ));
        }
        probes.push(stamp.clone());
        probes.push(
            Probe::write(
                label,
                "stamp_digest_event",
                source_sql(
                    source,
                    "const STAMP_DIGEST_EVENT_SQL:",
                    "UPDATE digest_delivered_event SET published_at",
                )?,
                vec![seq.into()],
            )
            .after(&[stamp]),
        );
        let quarantine = Probe::write(
            label,
            "quarantine_evidence",
            source_sql(
                source,
                "fn bus_quarantine_outbox(",
                "INSERT INTO bus_quarantine",
            )?,
            vec![
                seq.into(),
                "outbox_invalid_body".to_string().into(),
                now.into(),
            ],
        );
        probes.push(quarantine.clone());
        probes.push(
            Probe::write(
                label,
                "quarantine_outbox",
                source_sql(
                    source,
                    "fn bus_quarantine_outbox(",
                    "UPDATE bus_outbox SET quarantined_at",
                )?,
                vec![
                    seq.into(),
                    now.into(),
                    "quarantined:outbox_invalid_body: offline probe"
                        .to_string()
                        .into(),
                ],
            )
            .after(&[quarantine]),
        );
    }
    let observe = include_str!("../src/observe.rs");
    let record: Option<(String, String)> = conn
        .query_row(
            "SELECT kind,run_key FROM observe_runs ORDER BY ordinal DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (kind, key) = record.unwrap_or_else(|| ("oneshot".into(), "probe-missing-run".into()));
    probes.push(
        Probe::read(
            "observe_run",
            "observe_run",
            source_sql(observe, "fn observe_run(", "SELECT ordinal,kind")?,
            vec![kind.into(), key.into()],
        )
        .writer(),
    );
    Ok(())
}

fn waiter_statements(conn: &Connection, probes: &mut Vec<Probe>) -> Result<()> {
    let source = include_str!("../src/ask.rs");
    let task: Option<String> = conn
        .query_row(
            "SELECT task_id FROM ask_requests WHERE task_id IS NOT NULL
         GROUP BY task_id ORDER BY count(*) DESC,task_id LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let task = task.unwrap_or_else(|| "probe-missing-task".into());
    for (label, function, prefix) in [
        (
            "ask::list_pending_parent_asks_for_task",
            "fn list_pending_parent_asks_for_task(",
            "SELECT * FROM ask_requests",
        ),
        (
            "ask::latest_resolved_ask_at",
            "fn latest_resolved_ask_at_conn(",
            "SELECT MAX",
        ),
    ] {
        probes.push(
            Probe::read(
                label,
                label,
                source_sql(source, function, prefix)?,
                vec![task.clone().into()],
            )
            .writer(),
        );
    }
    let attempt: Option<(String, String)> = conn.query_row(
        "SELECT session_id,send_id FROM llm_attempt ORDER BY state='prepared' DESC,created_at DESC LIMIT 1",
        [], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
    let (session, send) =
        attempt.unwrap_or_else(|| ("probe-missing-session".into(), "probe-missing-send".into()));
    probes.push(Probe::write(
        "consult::record_attempt_pending_broca_request",
        "pending_broca_request",
        source_sql(
            CONSULT,
            "fn record_attempt_pending_broca_request(",
            "UPDATE llm_attempt",
        )?,
        vec![
            session.into(),
            send.into(),
            "{\"probe\":true}".to_string().into(),
        ],
    ));
    let consult: Option<String> = conn
        .query_row(
            "SELECT consult_id FROM consult ORDER BY updated_at DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    probes.push(
        Probe::read(
            "consult_fire_ready",
            "consult_fire_ready",
            source_sql(CONSULT, "fn consult_fire_ready(", "SELECT fire_state")?,
            vec![consult
                .unwrap_or_else(|| "probe-missing-consult".into())
                .into()],
        )
        .writer(),
    );
    Ok(())
}

fn status_and_profile_statements(
    conn: &Connection,
    probes: &mut Vec<Probe>,
    now: i64,
) -> Result<()> {
    // Older store copies predate the profile cache; never migrate them to probe it.
    if conn
        .prepare(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='entorhinal_user_profile'",
        )?
        .exists([])?
    {
        probes.push(
            Probe::read(
                "user_profile_contexts",
                "cached_profile_contexts",
                "SELECT context, reply_json FROM entorhinal_user_profile ORDER BY context",
                vec![],
            )
            .writer(),
        );
    } else {
        println!("SKIP user_profile_contexts: copy predates entorhinal_user_profile");
    }
    let task: Option<(String,Option<String>,Option<String>)> = conn.query_row(
        "SELECT background_task_id,session_id,substrate_run_json FROM manager_task ORDER BY time_updated DESC LIMIT 1",
        [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    ).optional()?;
    let Some((task, session, run)) = task else {
        return Ok(());
    };
    let label = "manager.status_sweep";
    println!("manager.status_sweep is branch-dependent: probing keyed task/status SQL, not replaying provider calls or lifecycle transitions");
    probes.push(Probe::read(
        label,
        "task_by_id",
        source_sql(MANAGER, "fn get_task(", "SELECT * FROM manager_task")?,
        vec![task.clone().into()],
    ));
    if let Some(session) = session {
        probes.push(Probe::read(
            label,
            "task_by_session",
            source_sql(
                MANAGER,
                "fn get_task_by_session(",
                "SELECT * FROM manager_task",
            )?,
            vec![session.into()],
        ));
    }
    let heartbeat = include_str!("../src/task_run_heartbeat.rs");
    probes.push(Probe::read(
        label,
        "previous_run_payload",
        source_sql(
            heartbeat,
            "fn compare_run_payload(",
            "SELECT background_task_id,substrate_run_json",
        )?,
        vec![task.clone().into()],
    ));
    probes.push(Probe::write(
        label,
        "run_payload_update (only when run identity changes)",
        source_sql(
            heartbeat,
            "fn write_run_structure(",
            "UPDATE manager_task SET substrate_run_json",
        )?,
        vec![
            task.into(),
            run.map(Value::Text).unwrap_or(Value::Null),
            now.into(),
        ],
    ));
    Ok(())
}

fn room_statements(conn: &Connection, probes: &mut Vec<Probe>) -> Result<()> {
    // Start with the room with the most unread history, where the repeated
    // post traversal is most visible. Retain the copy's actual read sequence.
    let room = conn.query_row(
        "SELECT r.room_id, COALESCE(p.read_seq, 0) FROM rooms r
         LEFT JOIN room_operator_read_position p ON p.room_id=r.room_id
         ORDER BY (SELECT count(*) FROM room_events e
                   WHERE e.room_id=r.room_id AND e.kind='post'
                     AND e.seq>COALESCE(p.read_seq, 0)) DESC, r.room_id LIMIT 1",
        [],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
    );
    match room {
        Ok((room_id, after)) => {
            let person = prefrontal_core_store::operator_identity();
            for label in [
                "board.versions_watch",
                "change_journal::JournalWriter::evaluate (run_writer)",
            ] {
                probes.push(Probe::read(
                    label,
                    "unread_and_mention_posts (same SQL, two traversals per room)",
                    source_sql(ROOMS, "fn count_person_posts_after(", "SELECT body_json")?,
                    vec![
                        room_id.clone().into(),
                        after.into(),
                        person.harness.clone().into(),
                        person.session_id.clone().into(),
                    ],
                ));
            }
            let label = "change_journal::JournalWriter::evaluate (run_writer)";
            for (function, prefix, name) in [
                ("fn load_room(", "SELECT * FROM rooms", "permission_room"),
                (
                    "fn load_events(",
                    "SELECT * FROM room_events",
                    "meeting_permission_history",
                ),
                (
                    "fn load_presence_events(",
                    "SELECT * FROM room_events",
                    "channel_presence_history",
                ),
            ] {
                probes.push(Probe::read(
                    label,
                    name,
                    source_sql(ROOMS, function, prefix)?,
                    vec![room_id.clone().into()],
                ));
            }
            let members = source_sql(ROOMS, "const ROOM_MEMBER_SELECT:", "SELECT room_members.*")?;
            probes.push(Probe::read(
                label,
                "permission_members",
                source_sql(ROOMS, "fn load_members(", "{select}")?.replace("{select}", &members),
                vec![room_id.into()],
            ));
        }
        Err(rusqlite::Error::QueryReturnedNoRows) => println!("SKIP per-room probes: no rooms"),
        Err(error) => return Err(error.into()),
    }
    for label in [
        "board.versions_watch",
        "change_journal::JournalWriter::evaluate (run_writer)",
    ] {
        probes.push(Probe::read(
            label,
            "person_profile (once per listed room)",
            // The room person's name comes from the cached Entorhinal profile reply.
            source_sql(USER_PROFILE, "fn cached_reply(", "SELECT reply_json")?,
            vec!["".to_string().into()],
        ));
    }
    Ok(())
}

fn ask_statements(conn: &Connection, probes: &mut Vec<Probe>) -> Result<()> {
    let label = "change_journal::JournalWriter::evaluate (run_writer)";
    let source = include_str!("../src/ask.rs");
    let ask: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT request_id,parent_session_id FROM ask_requests
         ORDER BY (answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL) DESC,
                  parent_session_id IS NOT NULL DESC, asked_at, request_id LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((request, parent)) = ask else {
        println!("SKIP ask projection fanout: no asks");
        return Ok(());
    };
    for (function, prefix, name) in [
        (
            "fn ask_extras_conn_with_json_mode(",
            "SELECT attachments_json",
            "ask_extras",
        ),
        (
            "fn ask_artifacts_conn(",
            "SELECT artifact_id",
            "ask_artifact_ids",
        ),
        (
            "fn ask_wire_projection_in(",
            "SELECT head_agent_id",
            "ask_head",
        ),
        (
            "fn ask_reminder_state_conn(",
            "SELECT reminder_count",
            "ask_reminder_state",
        ),
        (
            "fn ask_by_id_in(",
            "SELECT * FROM ask_requests",
            "departed_ask_key",
        ),
    ] {
        probes.push(Probe::read(
            label,
            name,
            source_sql(source, function, prefix)?,
            vec![request.clone().into()],
        ));
    }
    probes.push(Probe::read(
        label,
        "ask_form",
        source_sql(
            include_str!("../src/ask/forms.rs"),
            "fn get_form_conn(",
            "SELECT form_title",
        )?,
        vec![request.clone().into()],
    ));
    probes.push(Probe::read(
        label,
        "ask_review",
        source_sql(
            include_str!("../src/reviews.rs"),
            "fn review_id_for_ask(",
            "SELECT review_id",
        )?,
        vec![request.clone().into()],
    ));
    if let Some(parent) = parent {
        let framing: Option<String> = conn
            .query_row(
                "SELECT json_extract(source_json,'$.framing_key') FROM inbox_item
             WHERE family IN ('ask_wake','parent_question_reminder')
               AND json_extract(source_json,'$.key')=?1
             ORDER BY created_at_ms DESC LIMIT 1",
                [&request],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        println!("Parent-receipt probe uses a recorded framing key, or a miss when the copy has no receipt; it does not reconstruct ask framing.");
        probes.push(Probe::read(
            label,
            "parent_notice_receipt",
            source_sql(
                source,
                "fn ask_wire_projection_in(",
                "SELECT MIN(delivered_at)",
            )?,
            vec![
                request.into(),
                parent.into(),
                framing
                    .unwrap_or_else(|| "probe-no-recorded-framing".into())
                    .into(),
            ],
        ));
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or("usage: slow_store_probe <COPY_DB>")?;
    if args.next().is_some() {
        return Err("usage: slow_store_probe <COPY_DB>".into());
    }
    let path = copy_path(Path::new(&path))?;
    let read = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut write = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    write.pragma_update(None, "foreign_keys", true)?;
    prefrontal_core_store::bus_peer::register_functions(&write)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
    println!(
        "slow_store_probe sqlite={} now_ms={now} samples=5",
        rusqlite::version()
    );
    println!(
        "No migrations, ANALYZE, or committed writes. SQL timings only; first run may be cold."
    );
    let probes = statements(&read, now)?;
    let mut failed = 0;
    for probe in &probes {
        if let Err(error) = run_probe(&read, &mut write, probe) {
            eprintln!(
                "ERROR label={} statement={}: {error}",
                probe.label, probe.name
            );
            failed += 1;
        }
    }
    if let Err(error) = fleet_group_timings(&path) {
        eprintln!("ERROR fleet group timings: {error}");
        failed += 1;
    }
    if let Err(error) = agent_details_timings(&path) {
        eprintln!("ERROR agent.details typed timings: {error}");
        failed += 1;
    }
    println!(
        "\nprobe summary: statements={} failed={failed}",
        probes.len()
    );
    if failed != 0 {
        return Err(format!("{failed} statement probes failed").into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_literal_extraction_keeps_rust_escape_semantics() -> Result<()> {
        assert_eq!(
            source_sql(
                "fn f() { \"SELECT 'a'\\nFROM t\\\n    WHERE x=\\\"y\\\"\" }",
                "fn f()",
                "SELECT"
            )?,
            "SELECT 'a'\nFROM tWHERE x=\"y\""
        );
        assert!(source_sql("fn f() {}", "fn missing()", "SELECT").is_err());
        assert!(source_sql("fn f() {}", "fn f()", "SELECT").is_err());
        let list_sql = room_list_sql()?;
        assert!(!list_sql.contains("{project_fallback_leg}"));
        assert!(!list_sql.contains("{listed}"));
        Ok(())
    }

    #[test]
    fn recovery_statement_labels_name_phases() -> Result<()> {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("recovery-store-probe-labels");
        let path = scratch.join("copy.db");
        let _store = open_migrated_for_tests(&dev_descriptor(
            "recovery-store-probe-labels",
            path.to_string_lossy(),
        ))?;
        let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut probes = Vec::new();
        recovery_statements(&conn, &mut probes, 90 * 86_400_000)?;
        for (name, label) in [
            ("list_non_terminal_tasks", "recovery_loop:store_snapshot"),
            (
                "exhausted_not_sent_candidates",
                "recovery_loop:intent_preflight",
            ),
            (
                "orphaned_terminal_intents",
                "recovery_loop:orphaned_terminal_intent_settlement",
            ),
            (
                "settle_orphaned_terminal_intents",
                "recovery_loop:orphaned_terminal_intent_settlement",
            ),
            (
                "prune_settled_intents",
                "recovery_loop:terminal_create_orphan_reap",
            ),
            (
                "prune_effect_tombstones",
                "recovery_loop:terminal_create_orphan_reap",
            ),
        ] {
            let probe = probes.iter().find(|probe| probe.name == name).unwrap();
            assert_eq!(probe.label, label, "wrong phase for {name}");
        }
        Ok(())
    }

    fn seed_probe_board(store: &prefrontal_core_store::AlfonsoCoreStore) -> Result<()> {
        use prefrontal_core::rooms::RoomIdentity;
        store.with_board_write_for_test(|c| c.execute("UPDATE agent SET role='head', project_id='project_fixture' WHERE agent_id='agent_cccccccc'", []))?;
        let owner = RoomIdentity::new("opencode", "head-c");
        let post = serde_json::from_value(
            serde_json::json!({"lane":"status","kind":"status","blockId":"status.main","props":{"text":"Probe board"},"sendId":"probe-seed","now":1000}),
        )?;
        store.board_owner_post(&owner, &post)?;
        Ok(())
    }

    #[test]
    fn board_subscription_probes_execute_on_migrated_and_cut_schemas() -> Result<()> {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("board-subscription-probe");
        let path = scratch.join("copy.db");
        let store =
            open_migrated_for_tests(&dev_descriptor("board-probe", path.to_string_lossy()))?;
        store.ensure_local_machine_binding()?;
        prefrontal_core_store::agent_details_fixtures::seed_running(&store)?;
        seed_probe_board(&store)?;
        Connection::open(&path)?.execute_batch("INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional)
            VALUES('head-c','/fixture',1000,'/fixture','project_fixture',0)")?;
        for cut in [false, true] {
            if cut {}
            let read = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            let mut write = Connection::open(&path)?;
            let before = database_rows(&read)?;
            let mut probes = vec![];
            board_subscription_statements(&read, &mut probes)?;
            for name in [
                "pending_check",
                "owner_dependencies",
                "generation_validator",
            ] {
                assert!(probes.iter().any(|p| p.name == name), "missing {name}");
            }
            for probe in &probes {
                run_probe(&read, &mut write, probe)?;
                assert!(write.is_autocommit());
            }
            assert_eq!(database_rows(&read)?, before);
        }
        Ok(())
    }

    #[test]
    fn head_candidates_include_runner_head_harnesses() -> Result<()> {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("slow-store-probe-runner-heads");
        let path = scratch.join("copy.db");
        let store = open_migrated_for_tests(&dev_descriptor(
            "slow-store-probe-runner-heads",
            path.to_string_lossy(),
        ))?;
        store.ensure_local_machine_binding()?;
        prefrontal_core_store::agent_details_fixtures::seed_running(&store)?;
        let conn = Connection::open(&path)?;
        conn.execute(
            "INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional)
             VALUES('head-c','/fixture',1000,'/fixture','project_fixture',0)",
            [],
        )?;
        for harness in ["opencode2", "claude-code"] {
            conn.execute(
                "UPDATE agent SET residence_harness=?1 WHERE agent_id='agent_cccccccc'",
                [harness],
            )?;
            let mut probes = vec![];
            sync_statements(&conn, &mut probes, 1_000)?;
            let candidates = probes
                .iter()
                .find(|probe| probe.name == "head_candidates (local machine)")
                .ok_or("head candidates probe missing")?;
            let mut statement = conn.prepare(&candidates.sql)?;
            let agents = statement
                .query_map(params_from_iter(&candidates.params), |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(agents, ["agent_cccccccc"], "harness={harness}");
        }
        Ok(())
    }

    #[test]
    fn probe_statements_execute_on_migrated_and_cut_schemas() -> Result<()> {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("slow-store-probe");
        let path = scratch.join("copy.db");
        let store =
            open_migrated_for_tests(&dev_descriptor("slow-store-probe", path.to_string_lossy()))?;
        store.ensure_local_machine_binding()?;
        prefrontal_core_store::agent_details_fixtures::seed_running(&store)?;
        seed_probe_board(&store)?;
        store.start_observe_run("oneshot", "probe-run", "head-c", "/fixture", "model", 1_000)?;
        {
            let fixture = Connection::open(&path)?;
            prefrontal_core_store::bus_peer::register_functions(&fixture)?;
            fixture.execute_batch("UPDATE ask_requests SET parent_session_id='head-c',task_id='bg_c_asking' WHERE request_id='ask_c_open';
                UPDATE work_items SET claimed_by='head-c' WHERE id='wi_bg_c_running';
                INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional)
                VALUES('head-c','/fixture',1000,'/fixture','project_fixture',0);
                CREATE TABLE IF NOT EXISTS entorhinal_user_profile(context TEXT PRIMARY KEY,reply_json TEXT);
                INSERT OR REPLACE INTO entorhinal_user_profile VALUES ('','{\"user\":{\"name\":\"Test\"}}')")?;
        }
        fleet_group_timings(&path)?;
        agent_details_timings(&path)?;
        for cut in [false, true] {
            if cut {}
            let read = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            let mut write = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            write.pragma_update(None, "foreign_keys", true)?;
            prefrontal_core_store::bus_peer::register_functions(&write)?;
            assert!(read.execute("DELETE FROM observe_runs", []).is_err());
            let before = database_rows(&read)?;
            let probes = statements(&read, 90 * 86_400_000)?;
            assert!(
                probes.len() > 50,
                "populated fixture must exercise per-entity branches"
            );
            for name in [
                "parent_notice_receipt",
                "record_digest",
                "head_candidates (local machine)",
                "generation_validator",
                "owner_dependencies",
                "spec_dispatch_wait",
                "closed_asks",
                "executions (first work page)",
                "cached_profile_contexts",
                "task_by_id",
            ] {
                assert!(
                    probes.iter().any(|p| p.name == name),
                    "missing probe: {name}"
                );
            }
            for probe in &probes {
                run_probe(&read, &mut write, probe).map_err(|e| {
                    format!(
                        "cut={cut} label={} statement={}: {e}",
                        probe.label, probe.name
                    )
                })?;
                assert!(write.is_autocommit());
            }
            assert_eq!(
                database_rows(&read)?,
                before,
                "all five write samples must roll back"
            );
        }
        Ok(())
    }

    fn database_rows(conn: &Connection) -> Result<Vec<(String, Vec<String>)>> {
        let tables = conn.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")?
            .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut snapshot = vec![];
        for table in tables {
            let mut statement =
                conn.prepare(&format!("SELECT * FROM \"{}\"", table.replace('"', "\"\"")))?;
            let columns = statement.column_count();
            let mut rows = statement
                .query_map([], |r| {
                    let values = (0..columns)
                        .map(|column| r.get::<_, Value>(column))
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    Ok(format!("{values:?}"))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows.sort();
            snapshot.push((table, rows));
        }
        Ok(snapshot)
    }

    #[test]
    fn write_samples_are_rolled_back_even_on_error() -> Result<()> {
        let read = Connection::open_in_memory()?;
        let mut write = Connection::open_in_memory()?;
        write.execute_batch(
            "CREATE TABLE sample (id INTEGER PRIMARY KEY); INSERT INTO sample VALUES (1)",
        )?;
        let probe = Probe::write("probe_test", "delete", "DELETE FROM sample", vec![]);
        run_probe(&read, &mut write, &probe)?;
        let first = Probe::write(
            "probe_test",
            "first",
            "INSERT INTO sample VALUES (2)",
            vec![],
        );
        let middle = Probe::write(
            "probe_test",
            "middle",
            "UPDATE sample SET id=20 WHERE id=2",
            vec![],
        )
        .after(&[first]);
        let last = Probe::write("probe_test", "last",
            "INSERT INTO sample SELECT CASE WHEN EXISTS(SELECT 1 FROM sample WHERE id=20) THEN 30 ELSE 1 END", vec![]).after(&[middle]);
        run_probe(&read, &mut write, &last)?;
        assert_eq!(
            write.query_row("SELECT count(*) FROM sample", [], |r| r.get::<_, i64>(0))?,
            1
        );

        let probe = Probe::write(
            "probe_test",
            "partial_insert_error",
            "INSERT INTO sample VALUES (2), (1)",
            vec![],
        );
        assert!(run_probe(&read, &mut write, &probe).is_err());
        assert_eq!(
            write.query_row("SELECT sum(id) FROM sample", [], |r| r.get::<_, i64>(0))?,
            1
        );
        assert!(write.is_autocommit());
        Ok(())
    }
}
