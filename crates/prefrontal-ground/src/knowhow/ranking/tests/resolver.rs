use super::*;
use crate::core_config::applied::{fixtures::view, AppliedSettings};
use crate::knowhow::openai::{HttpReply, OpenAiClient, OpenAiTransport, TransportUnavailable};
use crate::knowhow::{cache::load_cached_catalog, load_catalog, LEGACY_SKILLS_DIR};
use cortexkit_claustrum_client::{
    CredentialResolver, CredentialResolverError, CredentialResolverFuture, ResolvedCredential,
};
use prefrontal_test_support::ScratchDir;
use reqwest::{header::HeaderValue, StatusCode, Url};
use std::{
    cell::Cell,
    fs,
    future::{pending, ready},
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
};

mod bootstrap;
mod qualified;

struct Fixture {
    scratch: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    fills: FillCoordinator,
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("knowhow-ranking");
        // The skills of the person who runs the tests must not join the ranking.
        std::env::set_var(
            prefrontal_test_support::NATIVE_USER_HOME_ENV,
            scratch.path().join("home"),
        );
        let descriptor = prefrontal_core_store::dev_descriptor(
            "knowhow-ranking-test",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
        Self {
            scratch,
            store: Arc::new(store),
            fills: FillCoordinator::default(),
        }
    }

    fn root(&self) -> Option<&Path> {
        Some(self.scratch.path())
    }

    fn directory(&self) -> PathBuf {
        fs::canonicalize(self.scratch.path())
            .unwrap()
            .join(LEGACY_SKILLS_DIR)
    }

    fn write(&self, id: &str, heading: &str) {
        let bundle = self.directory().join(id);
        fs::create_dir_all(&bundle).unwrap();
        fs::write(
            bundle.join("SKILL.md"),
            format!("---\n{heading}\ndescription: Summary\n---\nBody"),
        )
        .unwrap();
    }

    fn resolver(&self) -> SearchResolver<'_> {
        SearchResolver::new(self.store.clone(), &self.fills)
    }

    fn warm(&self, provider: &FillProvider, id: &str) {
        let catalog = load_cached_catalog(
            &self.store,
            self.root(),
            &provider.identity(),
            NonZeroUsize::new(4096).unwrap(),
        )
        .unwrap();
        let missing: Vec<_> = catalog
            .missing
            .into_iter()
            .filter(|piece| piece.key().skill_id == id)
            .collect();
        assert_eq!(missing.len(), 2);
        for piece in missing {
            assert!(piece.save_if_current(&self.store, &[1.0, 0.0]).unwrap());
        }
    }

    fn words(&self, query: &str) -> String {
        SearchPlan::from_entries(load_catalog(self.root()), query).lexical_text()
    }
}

#[derive(Default)]
struct VaultSpy(AtomicUsize);

impl CredentialResolver for VaultSpy {
    fn resolve<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("ranker uses scoped vault reads")
    }

    fn get_scoped<'a>(
        &'a self,
        id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        assert_eq!(id, "apikey:ranker");
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(ready(Ok(ResolvedCredential::new(
            b"test-key".to_vec(),
            "1".into(),
            None,
        ))))
    }
}

struct HttpSpy {
    dims: usize,
    calls: Mutex<Vec<(String, Value)>>,
}

impl OpenAiTransport for HttpSpy {
    fn post<'a>(
        &'a self,
        url: &'a Url,
        _: HeaderValue,
        body: Value,
    ) -> BoxFuture<'a, Result<HttpReply, TransportUnavailable>> {
        self.calls.lock().unwrap().push((url.path().into(), body));
        assert_eq!(url.path(), "/embeddings");
        let response = json!({"data": [{"index": 0, "embedding": vec![1.0; self.dims]}]});
        Box::pin(ready(Ok(HttpReply {
            status: StatusCode::OK,
            body: serde_json::to_vec(&response).unwrap(),
        })))
    }
}

fn remote_config() -> Value {
    json!({"knowhow": {
        "provider": "openai-compatible", "model": "embed-model",
        "endpoint": "https://example.invalid/embeddings",
        "api_key": {"vault_ref": "apikey:ranker"}, "max_input_tokens": 4096
    }})
}

fn remote(applied: &AppliedSettings, dims: usize) -> (FillProvider, Arc<VaultSpy>, Arc<HttpSpy>) {
    let ProviderSettings::OpenAiCompatible(settings) =
        ProviderSettings::for_search(Some(applied), None)
    else {
        panic!("expected remote provider");
    };
    let vault = Arc::new(VaultSpy::default());
    let http = Arc::new(HttpSpy {
        dims,
        calls: Mutex::default(),
    });
    let provider = FillProvider::OpenAiCompatible {
        client: OpenAiClient::new(http.clone()),
        settings: Arc::from(settings),
        vault: vault.clone(),
        dimensions: NonZeroUsize::new(2).unwrap(),
    };
    (provider, vault, http)
}

#[tokio::test(start_paused = true)]
async fn generated_tool_skill_ranks_by_meaning_beside_file_skills() {
    let fixture = Fixture::new();
    let query = "How can I navigate the internet?";
    fixture.write("a-words", &format!("title: {query}"));
    let mut entry = skill("tool-browser-use-v1", "Browser automation");
    entry.oneliner = "Inspect web pages".into();
    entry.body = "Open a web page using the provider's browser tool.".into();
    entry.source = "tool".into();
    let entries = [entry];
    let (provider, mut calls) = synapse();
    let identity = provider.identity();
    let load_tools = |entries| {
        crate::knowhow::cache::load_with_tools(
            &fixture.store,
            [],
            entries,
            &identity,
            NonZeroUsize::new(4096).unwrap(),
            |_| None,
        )
        .unwrap()
    };
    let catalog = load_tools(&entries);
    assert_eq!(catalog.missing.len(), 2);
    for piece in catalog.missing {
        assert!(piece.save_if_current(&fixture.store, &[1.0, 0.0]).unwrap());
    }

    let mut other_selection = entries.clone();
    other_selection[0].body = "Use the provider's screenshot tool.".into();
    let variant = load_tools(&other_selection);
    assert_eq!(
        variant.missing.len(),
        1,
        "share the unchanged title and summary vector"
    );
    assert!(variant.missing[0]
        .save_if_current(&fixture.store, &[0.0, 1.0])
        .unwrap());
    assert!(
        load_tools(&entries).missing.is_empty(),
        "another selection must not evict this version"
    );
    assert!(load_tools(&other_selection).missing.is_empty());

    let resolver = fixture.resolver().with_tool_skills(&entries);
    let words = resolver
        .resolve_search(
            fixture.root(),
            query,
            ProviderSettings::Off,
            |_| ready(Ok(provider.clone())),
            pending(),
        )
        .await;
    let SearchResolution::Respond(words) = words else {
        panic!("expected a search reply")
    };
    assert!(words.starts_with("id=a-words\t"));

    let search = resolver.resolve_search(
        fixture.root(),
        query,
        ProviderSettings::Synapse,
        |_| ready(Ok(provider)),
        pending(),
    );
    tokio::pin!(search);
    assert!(poll!(search.as_mut()).is_pending());
    calls.try_recv().unwrap().embedded(query);
    let std::task::Poll::Ready(SearchResolution::Respond(text)) = poll!(search.as_mut()) else {
        panic!("expected a search reply as soon as the query vector arrives");
    };
    assert_eq!(text.lines().next(), Some("id=tool-browser-use-v1\ttitle=Browser automation\toneliner=Inspect web pages\tsource=tool"));
}

#[tokio::test]
async fn the_first_search_after_a_start_marks_its_vectors_in_one_write_after_the_answer() {
    let Fixture {
        scratch,
        store,
        fills,
    } = Fixture::new();
    let query = "How can I navigate the internet?";
    let entries = ["tool-browser-use-v1", "tool-computer-use-v1"].map(|id| {
        let mut entry = skill(id, id);
        entry.source = "tool".into();
        entry
    });
    let (provider, mut calls) = synapse();
    let catalog = crate::knowhow::cache::load_with_tools(
        &store,
        [],
        &entries,
        &provider.identity(),
        NonZeroUsize::new(4096).unwrap(),
        |_| None,
    )
    .unwrap();
    assert_eq!(catalog.missing.len(), 4);
    for piece in catalog.missing {
        assert!(piece.save_if_current(&store, &[1.0, 0.0]).unwrap());
    }
    drop(store);
    let path = scratch.path().join("store.db");
    let observer = rusqlite::Connection::open(&path).unwrap();
    observer
        .execute("UPDATE knowhow_vector SET last_used_at = 1", [])
        .unwrap();
    let marked = || -> i64 {
        observer
            .query_row(
                "SELECT COUNT(*) FROM knowhow_vector WHERE last_used_at > 1",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };

    // A new process knows of no use yet.
    let descriptor =
        prefrontal_core_store::dev_descriptor("knowhow-ranking-test", path.to_string_lossy());
    let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
    let writes = store.writer_access_call_count();
    let resolver = SearchResolver::new(store.clone(), &fills).with_tool_skills(&entries);
    let search = resolver.resolve_search(
        Some(scratch.path()),
        query,
        ProviderSettings::Synapse,
        |_| ready(Ok(provider)),
        pending(),
    );
    tokio::pin!(search);
    assert!(poll!(search.as_mut()).is_pending());
    calls.try_recv().unwrap().embedded(query);
    assert_eq!(store.writer_access_call_count(), writes);
    assert_eq!(marked(), 0);
    assert!(matches!(search.await, SearchResolution::Respond(_)));

    tokio::time::timeout(Duration::from_secs(5), async {
        while marked() < 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the vectors that the search read are marked");
    assert_eq!(store.writer_access_call_count(), writes + 1);
}

#[tokio::test]
async fn user_and_project_opt_outs_do_not_select_read_a_key_or_touch_vectors() {
    let fixture = Fixture::new();
    let applied = AppliedSettings::new();
    applied.publish(view(Some(remote_config()), None));
    applied.publish(view(
        None,
        Some(("private", json!({"knowhow": {"semantic_ranking": false}}))),
    ));
    let (provider, vault, http) = remote(&applied, 2);
    let private = ProviderSettings::for_search(Some(&applied), Some("private"));
    assert!(matches!(private, ProviderSettings::Off));
    applied.publish(view(Some(json!({"knowhow": {"provider": "off"}})), None));
    let explicit_off = ProviderSettings::for_search(Some(&applied), None);
    assert!(matches!(explicit_off, ProviderSettings::Off));

    fixture.write("deleted-guide", "name: Old guide");
    fixture.warm(&provider, "deleted-guide");
    let directory = fixture.directory();
    let stored = fixture.store.knowhow_list_pieces(&directory).unwrap();
    assert_eq!(stored.len(), 2);
    fs::remove_dir_all(directory.join("deleted-guide")).unwrap();
    fixture.write("a-unpinned", &format!("title: {QUESTION}"));
    fixture.write("z-pinned", &format!("name: {QUESTION}"));

    for settings in [explicit_off, private] {
        let selected = Cell::new(false);
        let actual = fixture
            .resolver()
            .resolve_search(
                fixture.root(),
                QUESTION,
                settings,
                |_| {
                    selected.set(true);
                    ready(Ok(provider.clone()))
                },
                pending(),
            )
            .await;
        let SearchResolution::Respond(text) = actual else {
            unreachable!()
        };
        assert_eq!(text, fixture.words(QUESTION));
        assert_eq!(ids(&text).first(), Some(&"z-pinned"));
        assert!(!selected.get());
        assert_eq!(
            fixture.store.knowhow_list_pieces(&directory).unwrap(),
            stored
        );
        tokio::task::yield_now().await;
        assert_eq!(vault.0.load(Ordering::Relaxed), 0);
        assert!(http.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn no_usable_synapse_model_adds_the_missing_model_notice() {
    let fixture = Fixture::new();
    fixture.write("word-guide", &format!("title: {QUESTION}"));
    let (provider, mut calls) = synapse();
    let FillProvider::Synapse { client, .. } = provider else {
        unreachable!()
    };
    let resolver = fixture.resolver();
    let search = resolver.resolve_search(
        fixture.root(),
        QUESTION,
        ProviderSettings::Synapse,
        |settings| resolver.select_provider(fixture.root(), settings, ready(Some(client)), || None),
        pending(),
    );
    let mut search = std::pin::pin!(search);
    assert!(poll!(search.as_mut()).is_pending());
    let request = calls.try_recv().unwrap();
    assert_eq!(request.method, "models.list");
    request.respond(json!({"table_epoch": 1, "models": []}));
    assert_eq!(
        search.await,
        SearchResolution::Respond(format!("{}\n{EXPECTED_MISSING}", fixture.words(QUESTION)))
    );
    assert!(calls.try_recv().is_err());
}

struct FailingSynapse {
    absent: Option<bool>,
    probes: AtomicUsize,
}

impl SynapseTransport for FailingSynapse {
    fn request(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["method"], "models.list");
        Box::pin(ready(Ok(b"not a model list".to_vec())))
    }

    fn module_missing(&self) -> BoxFuture<'_, bool> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        match self.absent {
            Some(absent) => Box::pin(ready(absent)),
            None => Box::pin(pending()),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn model_list_failure_checks_for_absence_and_briefly_caches_a_confirmed_miss() {
    for (absent, notice) in [
        (Some(true), EXPECTED_MISSING),
        (Some(false), EXPECTED_FAILED),
        (None, EXPECTED_FAILED),
    ] {
        let fixture = Fixture::new();
        fixture.write("word-guide", &format!("title: {QUESTION}"));
        let resolver = fixture.resolver();
        let transport = Arc::new(FailingSynapse {
            absent,
            probes: AtomicUsize::new(0),
        });
        let search = || {
            let client = SynapseClient::new(transport.clone());
            resolver.resolve_search(
                fixture.root(),
                QUESTION,
                ProviderSettings::Synapse,
                |settings| {
                    resolver.select_provider(fixture.root(), settings, ready(Some(client)), || None)
                },
                pending(),
            )
        };
        let expected = SearchResolution::Respond(format!("{}\n{notice}", fixture.words(QUESTION)));
        let start = Instant::now();
        assert_eq!(search().await, expected);
        assert_eq!(transport.probes.load(Ordering::Relaxed), 1);
        if absent.is_none() {
            assert_eq!(start.elapsed(), Duration::from_millis(500));
        }
        assert_eq!(search().await, expected);
        let checks = if absent == Some(true) { 1 } else { 2 };
        assert_eq!(transport.probes.load(Ordering::Relaxed), checks);
        advance(Duration::from_secs(3)).await;
        assert_eq!(search().await, expected);
        assert_eq!(transport.probes.load(Ordering::Relaxed), checks + 1);
    }
}

#[tokio::test]
async fn a_cache_without_current_vectors_fills_without_embedding_the_search_query() {
    let fixture = Fixture::new();
    let (mut old_provider, _) = synapse();
    let FillProvider::Synapse { settings, .. } = &mut old_provider else {
        unreachable!()
    };
    Arc::get_mut(settings).unwrap().table_epoch = 99;
    fixture.write("a-words", &format!("title: {QUESTION}"));
    fixture.warm(&old_provider, "a-words");
    let (provider, mut calls) = synapse();
    let search = fixture
        .resolver()
        .resolve_search(
            fixture.root(),
            QUESTION,
            ProviderSettings::Synapse,
            |_| ready(Ok(provider)),
            pending(),
        )
        .await;
    assert_eq!(
        search,
        SearchResolution::Respond(format!("{}\n{EXPECTED_FILLING}", fixture.words(QUESTION)))
    );
    let batch = tokio::time::timeout(Duration::from_secs(5), calls.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch.method, "embed.batch");
    assert!(calls.try_recv().is_err());
    // Drop the fill while its test transport is waiting for the batch reply.
    fixture
        .fills
        .load_for_search(fixture.store.clone(), fixture.root(), None)
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn cancellation_during_embedding_produces_no_response_and_drops_the_call() {
    let fixture = Fixture::new();
    let (provider, mut calls) = synapse();
    fixture.write("word-guide", &format!("title: {QUESTION}"));
    fixture.warm(&provider, "word-guide");
    let resolver = fixture.resolver();
    let (cancel, cancelled) = oneshot::channel();
    let search = resolver.resolve_search(
        fixture.root(),
        QUESTION,
        ProviderSettings::Synapse,
        |_| ready(Ok(provider)),
        async { cancelled.await.unwrap() },
    );
    tokio::pin!(search);
    assert!(poll!(search.as_mut()).is_pending());
    let request = calls.try_recv().unwrap();
    assert_eq!(request.method, "embed.query");
    cancel.send(()).unwrap();
    let start = Instant::now();
    assert_eq!(search.await, SearchResolution::CallerCancelled);
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(request.reply.is_closed());
    assert!(calls.try_recv().is_err());
}

#[tokio::test]
async fn selected_openai_provider_fuses_only_with_the_current_dimensions() {
    let applied = AppliedSettings::new();
    applied.publish(view(Some(remote_config()), None));
    let (plan, vectors) = word_and_vector_choices(QUESTION);
    let (provider, vault, http) = remote(&applied, 2);
    // Fusion puts the skill with the query's meaning ahead of the one with its words.
    assert_eq!(
        rank(&plan, QUESTION, &vectors, &provider).await.render(),
        "id=z-vector\ttitle=Rank\toneliner=Summary\tsource=project\n\
         id=a-words\ttitle=How do I rank skills?\toneliner=Summary\tsource=project"
    );
    let calls = http.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "/embeddings");
    assert_eq!(
        calls[0].1["input"][0],
        format!("{QUERY_INSTRUCTION}{QUESTION}")
    );
    assert_eq!(vault.0.load(Ordering::Relaxed), 1);

    let (wrong_dimensions, _, http) = remote(&applied, 3);
    assert_eq!(
        rank(&plan, QUESTION, &vectors, &wrong_dimensions)
            .await
            .render(),
        format!("{}\n{EXPECTED_FAILED}", plan.lexical_text())
    );
    let calls = http.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "/embeddings");
}
