use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    env, fs,
    io::BufReader,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use prefrontal_core_store::knowhow_vectors::PieceKind;
use rusqlite::{Connection, OpenFlags};
use tokio::time::timeout;

use super::{embed_query, fuse, has_fusion_inputs, QueryShape, MAX_RESULTS, PROVIDER_WAIT};
use crate::{
    catalog_follower::CatalogConsumer,
    knowhow::{
        cache::CurrentVector,
        fill::{BatchError, FillProvider, MAX_CORRECTIVE_RETRIES},
        load_catalog, pieces,
        provider::SynapseSettings,
        synapse::SynapseClient,
        SearchPlan, Skill,
    },
};

mod judgments;
mod metrics;
mod scope;

use judgments::{load_set, Probe, Source};
use metrics::{Summary, TopScores};

const STORE_ENV: &str = "PREFRONTAL_KNOWHOW_EVAL_STORE";
const SET_ENV: &str = "PREFRONTAL_KNOWHOW_EVAL_SET";
const CONNECTION_ENV: &str = "PREFRONTAL_KNOWHOW_EVAL_CONNECTION";
const REPORT_DIR: &str = ".cortexkit/internal-docs/research/knowhow-eval";
const DOCUMENT_WAIT: Duration = Duration::from_secs(30);
const RERANK_WAIT: Duration = Duration::from_millis(1500);
const RERANK_WINDOW: usize = 20;
const RERANK_PAIR_SPECIAL_TOKENS: usize = 3;
const RERANK_PASSAGE_TOKEN_LIMIT: usize = 300;
const NO_RERANK_LANE: &str = "no rerank lane";

type Groups = BTreeMap<Option<PathBuf>, Vec<Probe>>;
type Summaries = BTreeMap<Source, Summary>;

fn open_copy(path: &Path, live_dirs: &[&Path]) -> Result<Connection, Box<dyn std::error::Error>> {
    let path = path.canonicalize()?;
    for live_dir in live_dirs {
        let live_dir = match live_dir.canonicalize() {
            Ok(path) => path,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        if path.starts_with(&live_dir) || is_live_store_alias(&path, &live_dir)? {
            return Err(
                "PREFRONTAL_KNOWHOW_EVAL_STORE must not refer to the live data folder or store"
                    .into(),
            );
        }
    }
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    if Path::new(&wal).try_exists()? {
        return Err("evaluation needs a standalone SQLite backup without a WAL sidecar".into());
    }
    let uri = reqwest::Url::from_file_path(path)
        .map_err(|_| "could not represent the evaluation store copy as a SQLite file URI")?;
    // A standalone snapshot needs neither a WAL nor an SHM file, even when its header is in WAL mode.
    let store = Connection::open_with_flags(
        format!("{uri}?immutable=1"),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    Ok(store)
}

#[cfg(unix)]
fn is_live_store_alias(path: &Path, live_dir: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    let copy = fs::metadata(path)?;
    for name in ["store.db", "prefrontal.db", "prefrontal-core.db"] {
        match fs::metadata(live_dir.join(name)) {
            Ok(live) if (copy.dev(), copy.ino()) == (live.dev(), live.ino()) => return Ok(true),
            Ok(_) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

#[cfg(not(unix))]
fn is_live_store_alias(_path: &Path, _live_dir: &Path) -> std::io::Result<bool> {
    Ok(false)
}

fn managed_live_dirs() -> Result<Vec<PathBuf>, &'static str> {
    let home = env::home_dir().ok_or("cannot locate the home directory to check the store path")?;
    let share = home.join(".local/share/cortexkit");
    let data = crate::worktree::data_home().join("cortexkit");
    Ok([share, data]
        .iter()
        .flat_map(|base| [base.join("prefrontal"), base.join("prefrontal-core")])
        .collect())
}

#[derive(Debug, PartialEq, Eq)]
struct RecordedPair {
    session: String,
    query: String,
    expected: String,
}

fn read_judgments(store: &Connection) -> rusqlite::Result<Vec<RecordedPair>> {
    let mut statement = store.prepare(
        "SELECT session_ref, kind, value FROM knowhow_recording ORDER BY session_ref, seq",
    )?;
    let mut rows = statement.query([])?;
    let mut pending: Option<(String, String)> = None;
    let mut judgments = Vec::new();
    while let Some(row) = rows.next()? {
        let session: String = row.get(0)?;
        let kind: String = row.get(1)?;
        let value: String = row.get(2)?;
        // A new search supersedes the previous one, and only the first get can answer it.
        match (kind.as_str(), pending.take()) {
            ("search", _) => pending = Some((session, value)),
            ("get", Some((search_session, query))) if search_session == session => {
                judgments.push(RecordedPair {
                    session,
                    query,
                    expected: value,
                });
            }
            _ => {}
        }
    }
    Ok(judgments)
}

fn group_recorded_pairs(
    store: &Connection,
    judgments: Vec<RecordedPair>,
    groups: &mut Groups,
    summary: &mut Summary,
) -> rusqlite::Result<()> {
    let mut scopes = HashMap::new();
    for judgment in judgments {
        let resolved = match scopes.entry(judgment.session.clone()) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(scope::for_session(store, &judgment.session)?)
            }
        };
        match resolved {
            scope::Scope::Disk(root) => groups.entry(Some(root.clone())).or_default().push(Probe {
                source: Source::Recorded,
                line: None,
                query: judgment.query,
                expected: vec![judgment.expected.trim().to_owned()],
            }),
            scope::Scope::Installed => summary.installed_catalog += 1,
            scope::Scope::Unresolved => summary.unresolved_scope += 1,
        }
    }
    Ok(())
}

fn group_synthetic_set(path: &Path, groups: &mut Groups) -> Result<(), String> {
    let file = fs::File::open(path).map_err(|error| error.to_string())?;
    let entries = load_set(BufReader::new(file))?;
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .ok_or("cannot locate the directory containing the repository")?;
    for (line, entry) in entries {
        let (root, probe) = entry.into_scoped_probe(line, workspace)?;
        groups.entry(root).or_default().push(probe);
    }
    Ok(())
}

struct Document<'a> {
    skill: &'a Skill,
    kind: PieceKind,
    text: String,
    retries: u8,
}

async fn embed_documents(
    provider: &FillProvider,
    settings: &SynapseSettings,
    catalog: &[Skill],
    unembedded_pieces: &mut usize,
) -> Result<Vec<CurrentVector>, String> {
    let mut documents = catalog.iter().flat_map(|skill| {
        pieces::KINDS.map(|kind| Document {
            skill,
            kind,
            text: pieces::text(skill, kind, settings.embedding.max_input_tokens),
            retries: 0,
        })
    });
    let mut recovery = VecDeque::<Vec<Document<'_>>>::new();
    let mut vectors = Vec::new();
    let batch_size = provider.embed_batch_size();
    let cause = loop {
        let mut batch = recovery
            .pop_front()
            .unwrap_or_else(|| documents.by_ref().take(batch_size).collect());
        if batch.is_empty() {
            return Ok(vectors);
        }
        let inputs: Vec<_> = batch
            .iter()
            .map(|document| document.text.as_str())
            .collect();
        match timeout(DOCUMENT_WAIT, provider.embed(&inputs)).await {
            Ok(Ok(reply)) => {
                vectors.extend(batch.into_iter().zip(reply).filter_map(|(item, values)| {
                    if !values.iter().any(|&value| value != 0.0) {
                        *unembedded_pieces += 1;
                        return None;
                    }
                    Some(CurrentVector {
                        skill_id: item.skill.id.clone(),
                        kind: item.kind,
                        values,
                    })
                }))
            }
            Ok(Err(BatchError::UnnamedInput)) => {
                recovery.extend(batch.into_iter().map(|item| vec![item]));
            }
            Ok(Err(BatchError::TooLong { index, shorter })) => {
                let mut refused = batch.remove(index);
                if !batch.is_empty() {
                    recovery.push_front(batch);
                }
                match shorter.filter(|_| refused.retries < MAX_CORRECTIVE_RETRIES) {
                    Some(bytes) => {
                        refused.text.truncate(bytes);
                        refused.retries += 1;
                        recovery.push_front(vec![refused]);
                    }
                    None => *unembedded_pieces += 1,
                }
            }
            Ok(Err(BatchError::DimensionsChanged)) => break "embedding_dimensions_changed".into(),
            Ok(Err(BatchError::Provider(cause))) => break cause,
            Err(error) => {
                tracing::warn!(code = "timeout", %error, "Synapse embed.batch failed");
                break "timeout".into();
            }
        }
    };
    Err(format!(
        "Synapse document embedding unavailable ({cause}); no comparison was made"
    ))
}

pub(super) async fn rerank(
    provider: &FillProvider,
    query: &str,
    candidates: &mut [&Skill],
) -> Result<f32, String> {
    let FillProvider::Synapse { client, settings } = provider else {
        return Err("evaluation requires Synapse".to_owned());
    };
    let lane = settings.rerank.as_ref().ok_or(NO_RERANK_LANE)?;
    let len = candidates
        .len()
        .min(RERANK_WINDOW)
        .min(lane.inline_budget.max_items.get());
    if len == 0 {
        return Err("no rerank candidates".to_owned());
    }
    // Share the call budget without exceeding the limit for any single pair.
    let pair_limit = (lane.inline_budget.max_tokens.get() / len).min(lane.max_input_tokens.get());
    // The inline budget counts the query and special tokens once per pair.
    // As with embedding batches, budget one token per UTF-8 byte rather than an average.
    let pair_overhead = query.len().saturating_add(RERANK_PAIR_SPECIAL_TOKENS);
    let passage_bytes = pair_limit
        .checked_sub(pair_overhead)
        .filter(|&bytes| bytes > 0)
        .ok_or("rerank_query_exhausts_budget")?
        .min(RERANK_PASSAGE_TOKEN_LIMIT);
    let window = &mut candidates[..len];
    // Send just the title and summary so the reranker scores the introduction to each skill.
    let documents: Vec<_> = window
        .iter()
        .map(|skill| pieces::text_at_byte_limit(skill, PieceKind::TitleAndSummary, passage_bytes))
        .collect();
    let inputs: Vec<_> = documents.iter().map(String::as_str).collect();
    let reply = timeout(RERANK_WAIT, client.rerank_score(settings, query, &inputs))
        .await
        .map_err(|_| format!("timeout ({} ms)", RERANK_WAIT.as_millis()))?
        .map_err(|error| error.cause())?
        .ok_or(NO_RERANK_LANE)?;
    let mut reranked: Vec<_> = window.iter().copied().zip(reply.scores).collect();
    reranked.sort_by(|a, b| b.1.total_cmp(&a.1));
    let top_score = reranked[0].1;
    for (slot, (skill, _)) in window.iter_mut().zip(reranked) {
        *slot = skill;
    }
    Ok(top_score)
}

async fn evaluate_project(
    provider: &FillProvider,
    settings: &SynapseSettings,
    root: Option<&Path>,
    mut judgments: Vec<Probe>,
    summaries: &mut Summaries,
    unembedded_pieces: &mut usize,
) -> Result<(), String> {
    let catalog = load_catalog(root);
    judgments.retain(|judgment| {
        let exists = judgment.expected.is_empty()
            || catalog
                .iter()
                .any(|skill| judgment.expected.contains(&skill.id));
        summaries.entry(judgment.source).or_default().missing_skill += usize::from(!exists);
        exists
    });
    if judgments.is_empty() {
        return Ok(());
    }
    let vectors = embed_documents(provider, settings, &catalog, unembedded_pieces).await?;
    for judgment in judgments {
        let summary = summaries.entry(judgment.source).or_default();
        let query = judgment.query.trim();
        let expected = &judgment.expected;
        let no_answer_line = judgment.line.filter(|_| expected.is_empty());
        let plan = SearchPlan::from_entries(catalog.clone(), query);
        let words_order = || plan.lexical_order().map(String::as_str);
        let words_top: Vec<&str> = words_order().take(MAX_RESULTS).collect();
        if !has_fusion_inputs(&plan, &vectors) {
            summary.observe_rankings(expected, &words_top, &words_top, &words_top);
            summary.record_scores(no_answer_line, TopScores::default());
            continue;
        }
        let Ok(Ok(query_vector)) = timeout(PROVIDER_WAIT, embed_query(provider, query)).await
        else {
            return Err("Synapse query embedding unavailable; no comparison was made".into());
        };
        if !query_vector.iter().any(|&value| value != 0.0) {
            return Err("Synapse returned a zero query vector; no comparison was made".into());
        }
        if vectors
            .iter()
            .any(|vector| vector.values.len() != query_vector.len())
        {
            return Err(
                "Synapse document and query dimensions differed; no comparison was made".into(),
            );
        }
        let shape = QueryShape::classify(query);
        let (mut candidates, fused_score, _) = fuse(&plan, query, shape, &query_vector, &vectors);
        let pins = || plan.pinned_ids.iter().map(String::as_str);
        let fused_top: Vec<&str> = pins()
            .chain(candidates.iter().map(|skill| skill.id.as_str()))
            .take(MAX_RESULTS)
            .collect();
        summary.reached_fusion += 1;
        let rerank_score = if shape == QueryShape::NaturalLanguage && !candidates.is_empty() {
            summary.observe_rerank(rerank(provider, query, &mut candidates).await)
        } else {
            None
        };
        let reranked_top: Vec<&str> = pins()
            .chain(candidates.iter().map(|skill| skill.id.as_str()))
            .take(MAX_RESULTS)
            .collect();
        summary.observe_rankings(expected, &words_top, &fused_top, &reranked_top);
        // Pins come before scored candidates and have neither a fusion nor a rerank score.
        let scores = if plan.pinned_ids.is_empty() {
            TopScores {
                fused: fused_score,
                reranked: rerank_score,
            }
        } else {
            TopScores::default()
        };
        summary.record_scores(no_answer_line, scores);
    }
    Ok(())
}

fn make_report(
    settings: &SynapseSettings,
    summaries: &Summaries,
    unembedded_pieces: usize,
) -> String {
    let rerank_lane = settings.rerank.as_ref().map_or_else(
        || "not available; the rerank column uses fallback order".to_owned(),
        |lane| format!("`{}` (fingerprint `{}`)", lane.id, lane.fingerprint),
    );
    let mut report = format!(
        "# Knowhow ranking evaluation\n\n\
         Corpus: today's on-disk project, user, and shared skills, not historical skill text.\n\
         Synapse embedding lane: `{}` (fingerprint `{}`, table epoch {}).\n\
         Synapse rerank lane: {rerank_lane}.\n\
         Skill pieces without an embedding across all evaluated catalogs: {unembedded_pieces}.\n\n\
         Mean reciprocal rank (MRR) averages the reciprocal rank of the first expected hit\n\
         in the top eight, counting a miss as zero. MRR and hit rates exclude no-answer queries.\n\
         A wrong answer is any hit returned for a no-answer query. None of the three rankings\n\
         has a relevance cutoff today: words returns even zero-match entries and fusion and\n\
         rerank change the order, not whether to abstain. A nonempty catalog therefore returns a hit.\n\
         When fusion does not run, both semantic variants use words order. Rerank counts\n\
         natural-language queries with fused candidates, including those with no rerank lane.\n\
         Without scores, rerank keeps the fused order. Each evaluation rerank call can wait up to\n\
         {} ms; live search uses the fused order without reranking. The score tables show\n\
         reciprocal rank fusion (RRF) and raw Synapse scores for the top result.\n\
         They omit pins and fallback scores rather than\n\
         treating them as zero.\n\n\
         Weights in title/summary words, body words, title/summary vector, whole-skill vector order:\n\
         - Natural language: {:?}\n\
         - Identifier: {:?}\n",
        settings.embedding.id,
        settings.embedding.fingerprint,
        settings.table_epoch,
        RERANK_WAIT.as_millis(),
        QueryShape::NaturalLanguage.weights(),
        QueryShape::Identifier.weights(),
    );
    for (source, summary) in summaries {
        let name = match source {
            Source::Recorded => "Recorded search-then-get pairs",
            Source::Synthetic => "Synthetic judgments",
        };
        summary.write_section(&mut report, name);
    }
    report
}

/// Owner-only evaluation. CI must not run this test. Leave fusion off until the owner
/// checks that fused mean reciprocal rank in the top eight is at least the words-only
/// baseline. Compare weight changes on the same judgments, catalog, and models.
///
/// Set `PREFRONTAL_KNOWHOW_EVAL_SET` to JSON lines with `query`, `expected` (one or more
/// skill IDs, or `[]` for no answer), and `scope` (`global` or a repository directory
/// name next to this checkout). `global` uses only user and shared skills.
/// Optionally add `PREFRONTAL_KNOWHOW_EVAL_STORE` for recorded search-then-get pairs, or
/// set only that variable to run without the synthetic set. Use a standalone SQLite
/// backup (e.g. SQLite `.backup`, not a copy of a live WAL database file) outside the
/// live data directory. The harness reads today's skills and sends text only to local
/// Synapse. From the repository root:
///
/// ```text
/// PREFRONTAL_KNOWHOW_EVAL_SET="$PWD/crates/prefrontal-ground/src/knowhow/ranking/testdata/synthetic.jsonl" \
/// PREFRONTAL_KNOWHOW_EVAL_CONNECTION=/path/to/subc-connection.json \
/// cargo test --locked -p prefrontal-ground --lib \
///   knowhow::ranking::evaluation::owner_knowhow_evaluation -- --exact --ignored --nocapture
/// ```
/// The aggregate report goes under `.cortexkit/internal-docs/research/knowhow-eval/`.
/// Do not commit the backup or report.
#[tokio::test]
#[ignore = "owner-only: requires an evaluation set or private store backup and live local Synapse"]
async fn owner_knowhow_evaluation() {
    let mut summaries = Summaries::new();
    let mut groups = Groups::new();
    if let Some(path) = env::var_os(SET_ENV).filter(|path| !path.is_empty()) {
        group_synthetic_set(Path::new(&path), &mut groups).unwrap_or_else(|error| {
            panic!(
                "load {SET_ENV} from {}: {error}",
                Path::new(&path).display()
            )
        });
        summaries.entry(Source::Synthetic).or_default();
    }
    if let Some(path) = env::var_os(STORE_ENV).filter(|path| !path.is_empty()) {
        let live_dirs = managed_live_dirs().expect("locate managed data folders");
        let live_dirs = live_dirs.iter().map(PathBuf::as_path).collect::<Vec<_>>();
        let store =
            open_copy(Path::new(&path), &live_dirs).expect("open the evaluation store backup");
        let judgments = read_judgments(&store).expect("read knowhow_recording from the backup");
        group_recorded_pairs(
            &store,
            judgments,
            &mut groups,
            summaries.entry(Source::Recorded).or_default(),
        )
        .expect("resolve recorded projects");
    }
    if summaries.is_empty() {
        eprintln!(
            "knowhow evaluation skipped: set {SET_ENV} to a JSONL set or {STORE_ENV} to a standalone store backup",
        );
        return;
    }
    let Some(connection) = env::var_os(CONNECTION_ENV).filter(|path| !path.is_empty()) else {
        eprintln!(
            "knowhow evaluation skipped: set {CONNECTION_ENV} to the local Subc connection file"
        );
        return;
    };
    let Ok(Ok(consumer)) = timeout(
        PROVIDER_WAIT,
        CatalogConsumer::connect(Path::new(&connection), Default::default()),
    )
    .await
    else {
        eprintln!(
            "knowhow evaluation skipped: cannot connect to the local Subc daemon for Synapse"
        );
        return;
    };
    let client = SynapseClient::from_subc(Arc::new(consumer));
    let Ok(Ok(models)) = timeout(PROVIDER_WAIT, client.models_list()).await else {
        eprintln!("knowhow evaluation skipped: cannot list Synapse models");
        return;
    };
    let Some(settings) = models.select().map(Arc::new) else {
        eprintln!("knowhow evaluation skipped: no admitted Synapse embedding lane");
        return;
    };
    let provider = FillProvider::Synapse {
        client,
        settings: settings.clone(),
    };
    let mut unembedded_pieces = 0;
    for (root, judgments) in groups {
        if let Err(reason) = evaluate_project(
            &provider,
            &settings,
            root.as_deref(),
            judgments,
            &mut summaries,
            &mut unembedded_pieces,
        )
        .await
        {
            eprintln!("knowhow evaluation skipped: {reason}");
            return;
        }
    }
    let report = make_report(&settings, &summaries, unembedded_pieces);
    let output = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(REPORT_DIR);
    fs::create_dir_all(&output).expect("create the ignored evaluation report directory");
    fs::write(output.join("results.md"), &report).expect("write the evaluation report");
    print!("{report}");
}

#[tokio::test]
async fn metal_document_failure_explains_why_evaluation_skipped() {
    use crate::knowhow::synapse::SynapseTransport;
    use futures_util::future::BoxFuture;
    use serde_json::{json, Value};
    use subc_client_rs::CallError;

    struct Replay;

    impl SynapseTransport for Replay {
        fn request(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
            // Replay wire samples so this test does not need a live daemon or GPU.
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                if request == json!({"method": "models.list", "params": {}}) {
                    return Ok(include_bytes!(concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/test-vectors/synapse-knowhow-ranking-2ca7525f/replies/models-list.json"
                    ))
                    .to_vec());
                }
                assert_eq!(
                    request,
                    json!({"method": "embed.batch", "params": {
                        "model": "qwen3-embedding-0.6b-metal",
                        "items": [
                            {"id": "0", "text": "Title\nSummary"},
                            {"id": "1", "text": "Title\nSummary\n\nBody"}
                        ]
                    }})
                );
                let refusal = serde_json::from_slice(include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../test-vectors/synapse-embed-result-v1/local/prefrontal-job-missing-key.json"
                )))
                .unwrap();
                Err(CallError::Module(refusal))
            })
        }
    }

    let client = SynapseClient::new(Arc::new(Replay));
    let settings = Arc::new(client.models_list().await.unwrap().select().unwrap());
    let provider = FillProvider::Synapse {
        client,
        settings: settings.clone(),
    };
    let skill = Skill {
        id: "sample".into(),
        name: None,
        title: "Title".into(),
        oneliner: "Summary".into(),
        keywords: vec![],
        body: "Body".into(),
        source: "project".into(),
        root: PathBuf::new(),
    };
    let reason = embed_documents(&provider, &settings, &[skill], &mut 0)
        .await
        .err()
        .expect("a channel refusal must skip the comparison");
    assert_eq!(
        reason,
        "Synapse document embedding unavailable (invalid_request); no comparison was made"
    );
}

#[test]
fn pairs_only_the_next_get_per_session_in_sequence_order() {
    let store = Connection::open_in_memory().unwrap();
    store
        .execute_batch(
            "CREATE TABLE knowhow_recording (
                 seq INTEGER PRIMARY KEY, session_ref TEXT, recorded_at_ms INTEGER, kind TEXT, value TEXT
             );
             INSERT INTO knowhow_recording VALUES
                 (9, 'a', 4, 'get', 'not the first get'),
                 (1, 'b', 5, 'get', 'no search yet'),
                 (7, 'a', 4, 'get', 'skill-a'),
                 (2, 'a', 5, 'search', 'superseded'),
                 (4, 'b', 5, 'search', 'query-b'),
                 (5, 'a', 5, 'search', 'query-a'),
                 (8, 'b', 5, 'get', 'skill-b'),
                 (10, 'b', 5, 'search', 'unanswered'),
                 (11, 'c', 5, 'get', 'another session');",
        )
        .unwrap();
    assert_eq!(
        read_judgments(&store).unwrap(),
        [
            RecordedPair {
                session: "a".into(),
                query: "query-a".into(),
                expected: "skill-a".into(),
            },
            RecordedPair {
                session: "b".into(),
                query: "query-b".into(),
                expected: "skill-b".into(),
            },
        ]
    );
}

#[test]
fn store_copy_is_read_only_and_rejects_the_live_directory() {
    use prefrontal_test_support::ScratchDir;

    let scratch = ScratchDir::new("knowhow-eval-store");
    let live = scratch.path().join("live");
    fs::create_dir(&live).unwrap();
    let live_store = live.join("store.db");
    let backup = scratch.path().join("backup.db");
    let store = Connection::open(&live_store).unwrap();
    store.execute_batch("CREATE TABLE example(a);").unwrap();
    drop(store);
    assert!(open_copy(&live_store, &[&live]).is_err());
    #[cfg(unix)]
    {
        let alias = scratch.path().join("alias.db");
        std::os::unix::fs::symlink(&live_store, &alias).unwrap();
        assert!(open_copy(&alias, &[&live]).is_err());
        let hard_link = scratch.path().join("link.db");
        fs::hard_link(&live_store, &hard_link).unwrap();
        assert!(open_copy(&hard_link, &[&live]).is_err());
    }
    fs::copy(live_store, &backup).unwrap();
    let copy = open_copy(&backup, &[&live]).unwrap();
    assert!(copy.prepare("SELECT * FROM example").is_ok());
    assert_eq!(
        copy.execute("INSERT INTO example VALUES (1)", [])
            .unwrap_err()
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::ReadOnly),
    );
}
