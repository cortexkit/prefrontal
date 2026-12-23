//! Disposable-copy measurements of the production board cache. Build with
//! --release --features test-support and pass one clone named board-generation-bench.db.
#[cfg(feature = "test-support")]
mod bench {
    use prefrontal_core::rooms::BoardStateInput;
    use prefrontal_core_store::{
        open_production_copy, production_descriptor, AgentBoardStateReply, AlfonsoCoreStore,
    };
    use rusqlite::{params, Connection};
    use serde_json::{json, Value};
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn connect(path: &Path) -> Result<Connection> {
        let c = Connection::open(path)?;
        c.busy_timeout(Duration::from_secs(30))?;
        c.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=NORMAL;")?;
        Ok(c)
    }

    // Use nearest-rank quantiles, separately committed SQL write primitives,
    // and twenty unrelated writers to measure contention without input changes.
    fn stats(mut values: Vec<f64>) -> Value {
        values.sort_by(f64::total_cmp);
        let q = |p: f64| values[((values.len() - 1) as f64 * p).ceil() as usize];
        json!({"n":values.len(),"p50_ms":q(0.5),"p90_ms":q(0.9),"p99_ms":q(0.99),"max_ms":q(1.0)})
    }
    fn time(mut f: impl FnMut() -> Result<()>, n: usize) -> Result<Value> {
        let mut samples = Vec::new();
        for _ in 0..n {
            let start = Instant::now();
            f()?;
            samples.push(start.elapsed().as_secs_f64() * 1000.0);
        }
        Ok(stats(samples))
    }

    struct Noise {
        stop: Arc<AtomicBool>,
        commits: Arc<AtomicU64>,
        threads: Vec<std::thread::JoinHandle<()>>,
    }
    impl Noise {
        fn start(path: &Path, c: &Connection) -> Result<Self> {
            c.execute_batch("CREATE TABLE IF NOT EXISTS board_bench_unrelated(id INTEGER PRIMARY KEY,n INTEGER NOT NULL); INSERT OR IGNORE INTO board_bench_unrelated VALUES(1,0);")?;
            let mut noise = Self {
                stop: Arc::new(AtomicBool::new(false)),
                commits: Arc::new(AtomicU64::new(0)),
                threads: Vec::new(),
            };
            for _ in 0..20 {
                let path = path.to_path_buf();
                let stop = noise.stop.clone();
                let commits = noise.commits.clone();
                noise.threads.push(std::thread::spawn(move || {
                    let c = connect(&path).unwrap();
                    while !stop.load(Ordering::Relaxed) {
                        c.execute("UPDATE board_bench_unrelated SET n=n+1 WHERE id=1", [])
                            .unwrap();
                        commits.fetch_add(1, Ordering::Relaxed);
                        std::thread::park_timeout(Duration::from_millis(200));
                    }
                }));
            }
            Ok(noise)
        }
        fn finish(mut self) -> u64 {
            self.stop.store(true, Ordering::Relaxed);
            for thread in self.threads.drain(..) {
                thread.join().unwrap();
            }
            self.commits.load(Ordering::Relaxed)
        }
    }
    impl Drop for Noise {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            for thread in self.threads.drain(..) {
                let _ = thread.join();
            }
        }
    }

    fn mutate_work(c: &Connection, ids: &[String], n: usize) -> Result<()> {
        assert_eq!(
            c.execute(
                "UPDATE work_items SET title=?2 WHERE id=?1",
                params![
                    ids[n % ids.len()],
                    format!("Owner generation benchmark {n}")
                ]
            )?,
            1
        );
        Ok(())
    }
    fn mixed(c: &Connection, ids: &[String], n: usize) -> Result<()> {
        let changed = match n%6 {
            0|1 => { mutate_work(c,ids,n)?; 1 },
            2 => c.execute("UPDATE peer_messages SET read_at=coalesce(read_at,0)+1 WHERE id=(SELECT id FROM peer_messages ORDER BY id LIMIT 1)",[])?,
            3 => c.execute("UPDATE board_enforcement_state SET last_idle_transition_ms=coalesce(last_idle_transition_ms,0)+1 WHERE session_id=(SELECT session_id FROM board_enforcement_state LIMIT 1)",[])?,
            4 => c.execute("UPDATE ask_requests SET updated_at=coalesce(updated_at,0)+1 WHERE request_id=(SELECT request_id FROM ask_requests ORDER BY request_id LIMIT 1)",[])?,
            _ => c.execute("UPDATE board_block SET props=json_set(props,'$.text',?1) WHERE (agent,block_id)=(SELECT agent,block_id FROM board_block WHERE lane='status' AND block_id='status.main' AND retired_at IS NULL ORDER BY agent LIMIT 1)",[format!("Live generation burst {n}")])?,
        };
        assert_eq!(changed, 1, "mixed burst must execute a real input write");
        Ok(())
    }

    fn write_bench(c: &Connection, store: &AlfonsoCoreStore, ids: &[String]) -> Result<()> {
        let dirty: i64 = c.query_row(
            "SELECT (SELECT count(*) FROM board_generation_dirty_owner) + (SELECT count(*) FROM board_generation_pending)",
            [],
            |r| r.get(0),
        )?;
        println!("{}", json!({"phase":"write_setup","queued_inputs":dirty}));
        assert_eq!(
            dirty, 0,
            "write measurement starts from a complete registry"
        );
        let triggers = c.prepare("SELECT name,sql FROM sqlite_schema WHERE type='trigger' AND name LIKE 'board_generation_%'")?.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
        let mut samples = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        for round in 0..7 {
            for production in if round % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            } {
                for (name, _) in &triggers {
                    c.execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))?;
                }
                if production {
                    for (_, sql) in &triggers {
                        c.execute_batch(sql)?;
                    }
                }
                for mixed_burst in [false, true] {
                    c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
                    let start = Instant::now();
                    for n in 0..200 {
                        let n = n
                            + (round * 4 + usize::from(production) * 2 + usize::from(mixed_burst))
                                * 200;
                        store.with_board_write_for_test(|writer| {
                            let result = if mixed_burst {
                                mixed(writer, ids, n)
                            } else {
                                mutate_work(writer, ids, n)
                            };
                            result.map_err(|e| {
                                rusqlite::Error::ToSqlConversionFailure(Box::new(
                                    std::io::Error::other(e.to_string()),
                                ))
                            })
                        })?;
                    }
                    samples[usize::from(production) * 2 + usize::from(mixed_burst)]
                        .push(start.elapsed().as_secs_f64() * 1000.0);
                }
            }
        }
        for (name, _) in &triggers {
            c.execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))?;
        }
        for (_, sql) in &triggers {
            c.execute_batch(sql)?;
        }
        // The no-trigger write control leaves counters behind the data. Bump
        // every owner and rebuild subscriptions before using a cache again.
        store.with_board_write_for_test(|writer| writer.execute_batch("INSERT OR IGNORE INTO board_generation_dirty_owner SELECT agent FROM board_generation_owners"))?;
        for (i, values) in samples.into_iter().enumerate() {
            println!(
                "{}",
                json!({"phase":"write","boundary":"store_transaction","production":i/2==1,"mixed":i%2==1,"operations":200,"stats":stats(values)})
            );
        }
        Ok(())
    }

    fn stale_hunt(path: &Path, owners: &[String], ids: &[String]) -> Result<()> {
        let store =
            AlfonsoCoreStore::open_read_only(&production_descriptor(path.to_string_lossy()))?;
        let mut previous = BTreeMap::new();
        for owner in owners {
            previous.insert(
                owner.clone(),
                store.board_agent_versions(&[owner])?.pop().unwrap()?,
            );
        }
        let stop = Arc::new(AtomicBool::new(false));
        let commits = Arc::new(AtomicU64::new(0));
        let worker_stop = stop.clone();
        let worker_commits = commits.clone();
        let worker_path = path.to_path_buf();
        let ids = ids.to_vec();
        let start = Instant::now();
        let writer = std::thread::spawn(move || -> std::result::Result<(), String> {
            let store = open_production_copy(
                worker_path.to_string_lossy(),
                AlfonsoCoreStore::open_cut_release,
            )
            .map_err(|e| e.to_string())?;
            let mut n = 100_000;
            while !worker_stop.load(Ordering::Relaxed) {
                for _ in 0..10 {
                    store
                        .with_board_write_for_test(|c| {
                            mixed(c, &ids, n).map_err(|e| {
                                rusqlite::Error::ToSqlConversionFailure(Box::new(
                                    std::io::Error::other(e.to_string()),
                                ))
                            })
                        })
                        .map_err(|e| e.to_string())?;
                    worker_commits.fetch_add(1, Ordering::Relaxed);
                    n += 1;
                }
                std::thread::park_timeout(Duration::from_millis(20));
            }
            Ok(())
        });
        let mut observed_changes = 0;
        let comparisons = 200;
        let result = (|| -> Result<()> {
            for n in 0..comparisons {
                let owner = &owners[n % owners.len()];
                for retired in [false, true] {
                    let AgentBoardStateReply::State(state) = store.board_agent_state(
                        owner,
                        &BoardStateInput {
                            include_retired: retired,
                            ..Default::default()
                        },
                    )?
                    else {
                        unreachable!()
                    };
                    let version = state.version;
                    if !retired
                        && previous.insert(owner.clone(), version.clone()).as_ref()
                            != Some(&version)
                    {
                        observed_changes += 1;
                    }
                }
            }
            Ok(())
        })();
        stop.store(true, Ordering::Relaxed);
        writer
            .join()
            .map_err(|_| "stale hunt writer panicked")?
            .map_err(std::io::Error::other)?;
        result?;
        let commits = commits.load(Ordering::Relaxed);
        assert!(
            commits > 0 && observed_changes > 0,
            "stale hunt must reach changing rendered inputs"
        );
        println!(
            "{}",
            json!({"phase":"stale_hunt","commits":commits,"comparisons":comparisons*2,"observed_changes":observed_changes,"elapsed_ms":start.elapsed().as_secs_f64()*1000.0})
        );
        Ok(())
    }

    pub fn run() -> Result<()> {
        let path = std::env::args_os()
            .nth(1)
            .ok_or("pass the disposable clone path")?;
        let path = Path::new(&path);
        if path.file_name().and_then(|n| n.to_str()) != Some("board-generation-bench.db")
            || !path.is_file()
            || path.is_symlink()
        {
            return Err(
                "only an existing disposable clone named board-generation-bench.db is allowed"
                    .into(),
            );
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if std::fs::metadata(path)?.nlink() != 1 {
                return Err("hardlinked database refused".into());
            }
        }
        let descriptor = production_descriptor(path.to_string_lossy());
        let start = Instant::now();
        let migrated =
            open_production_copy(path.to_string_lossy(), AlfonsoCoreStore::open_cut_release)?;
        println!(
            "{}",
            json!({"phase":"migration_and_store_boot","elapsed_ms":start.elapsed().as_secs_f64()*1000.0,"file_bytes":std::fs::metadata(path)?.len(),"sqlite":rusqlite::version()})
        );
        let owners = migrated.board_agent_watch_ids()?;
        drop(migrated);
        let c = connect(path)?;
        let busiest: Vec<(String, i64)> = c.prepare("SELECT b.agent, count(i.id) AS n FROM board b LEFT JOIN board_item i ON i.agent=b.agent AND i.retired_at IS NULL GROUP BY b.agent ORDER BY n DESC LIMIT 3")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
        let ids = c
            .prepare("SELECT id FROM work_items ORDER BY id LIMIT 200")?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(ids.len(), 200);
        assert!(
            owners.len() > 64,
            "all-board measurement must exercise two capped calls"
        );
        let noise = Noise::start(path, &c)?;
        let read_start = Instant::now();
        let store = AlfonsoCoreStore::open_read_only(&descriptor)?;
        for (agent, count) in &busiest {
            let version = store.board_agent_versions(&[agent])?.pop().unwrap()?;
            let input = BoardStateInput {
                now: Some(0),
                if_version: Some(version),
                ..Default::default()
            };
            let stats = time(
                || {
                    assert!(matches!(
                        store.board_agent_state(agent, &input)?,
                        AgentBoardStateReply::Unchanged { .. }
                    ));
                    Ok(())
                },
                1000,
            )?;
            println!(
                "{}",
                json!({"phase":"warm_state","agent":agent,"items":count,"stats":stats})
            );
        }
        let chunks = owners
            .chunks(64)
            .map(|chunk| chunk.iter().map(String::as_str).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        for ids in &chunks {
            store
                .board_agent_versions(ids)?
                .into_iter()
                .collect::<std::result::Result<Vec<_>, _>>()?;
        }
        let stats = time(
            || {
                for ids in &chunks {
                    let versions = store
                        .board_agent_versions(ids)?
                        .into_iter()
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    std::hint::black_box(serde_json::to_vec(&versions)?);
                }
                Ok(())
            },
            1000,
        )?;
        println!(
            "{}",
            json!({"phase":"all_versions","boards":owners.len(),"chunk_sizes":chunks.iter().map(Vec::len).collect::<Vec<_>>(),"stats":stats})
        );
        println!(
            "{}",
            json!({"phase":"unrelated_noise","writers":20,"commits":noise.finish(),"elapsed_ms":read_start.elapsed().as_secs_f64()*1000.0})
        );
        let writer = AlfonsoCoreStore::open_cut_release(&descriptor)?;
        write_bench(&c, &writer, &ids)?;
        drop(writer);
        // The no-trigger write control left counters behind the data. Reopen to
        // refresh subscriptions before testing concurrent production reads.
        drop(AlfonsoCoreStore::open_cut_release(&descriptor)?);
        stale_hunt(path, &owners, &ids)?;
        Ok(())
    }
}

#[cfg(feature = "test-support")]
fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    bench::run()
}

#[cfg(not(feature = "test-support"))]
fn main() {
    panic!("build this measurement harness with --features test-support");
}
