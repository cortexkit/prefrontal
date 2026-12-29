use super::*;
use crate::knowhow::provider::ModelIdentity;
use prefrontal_core_store::knowhow_vectors::PieceKind;

const QUERY: &str = "How do I fix a compiler error?";
const FIRST: &str = "000-zebras";
const LEXICAL: &str = "000a-compiler";
const LIMIT: NonZeroUsize = NonZeroUsize::new(4096).unwrap();

struct Requests(mpsc::UnboundedSender<Request>);

struct Request {
    inputs: Vec<String>,
    reply: oneshot::Sender<HttpReply>,
}

impl OpenAiTransport for Requests {
    fn post<'a>(
        &'a self,
        url: &'a Url,
        _: HeaderValue,
        body: Value,
    ) -> BoxFuture<'a, Result<HttpReply, TransportUnavailable>> {
        assert_eq!(url.path(), "/embeddings");
        let (reply, response) = oneshot::channel();
        self.0
            .send(Request {
                inputs: serde_json::from_value(body["input"].clone()).unwrap(),
                reply,
            })
            .unwrap();
        Box::pin(async move { response.await.map_err(|_| TransportUnavailable) })
    }
}

impl Request {
    fn embed(self, vector: &[f32]) {
        let data: Vec<_> = (0..self.inputs.len())
            .map(|index| json!({"index": index, "embedding": vector}))
            .collect();
        assert!(self
            .reply
            .send(HttpReply {
                status: StatusCode::OK,
                body: serde_json::to_vec(&json!({"data": data})).unwrap(),
            })
            .is_ok());
    }
}

struct Remote {
    config: AppliedSettings,
    client: OpenAiClient,
    vault: Arc<VaultSpy>,
}

impl Remote {
    fn new() -> (Self, mpsc::UnboundedReceiver<Request>) {
        let config = AppliedSettings::new();
        config.publish(view(Some(remote_config()), None));
        let (sender, receiver) = mpsc::unbounded_channel();
        (
            Self {
                config,
                client: OpenAiClient::new(Arc::new(Requests(sender))),
                vault: Arc::new(VaultSpy::default()),
            },
            receiver,
        )
    }

    fn settings(&self) -> ProviderSettings {
        ProviderSettings::for_search(Some(&self.config), None)
    }

    fn identity(&self) -> ModelIdentity {
        let ProviderSettings::OpenAiCompatible(settings) = self.settings() else {
            panic!("expected the remote provider");
        };
        settings.model_identity(NonZeroUsize::new(2).unwrap())
    }

    async fn search(&self, resolver: &SearchResolver<'_>, fixture: &Fixture) -> SearchResolution {
        resolver
            .resolve_search(
                fixture.root(),
                QUERY,
                self.settings(),
                |settings| {
                    resolver.select_provider(fixture.root(), settings, ready(None), || {
                        Some((self.client.clone(), self.vault.clone()))
                    })
                },
                pending(),
            )
            .await
    }

    async fn wait_for_vector(&self, fixture: &Fixture, value: f32) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let cache =
                    load_cached_catalog(&fixture.store, fixture.root(), &self.identity(), LIMIT)
                        .unwrap();
                if cache.vectors.iter().any(|vector| {
                    vector.skill_id == FIRST
                        && vector.kind == PieceKind::TitleAndSummary
                        && vector.values == [value, 0.0]
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("bootstrap should save the first title-and-summary vector");
    }
}

fn catalog() -> Fixture {
    let fixture = Fixture::new();
    fixture.write(LEXICAL, "title: Compiler error");
    fixture.write(FIRST, "title: Zebras");
    fixture
}

fn first(resolution: SearchResolution, id: &str) {
    let SearchResolution::Respond(text) = resolution else {
        panic!("expected a search response");
    };
    assert!(text.starts_with(&format!("id={id}\t")), "{text}");
}

fn has_hits_without_fallback(text: &str) -> bool {
    !text.is_empty() && text.lines().all(|line| line.starts_with("id="))
}

async fn next(requests: &mut mpsc::UnboundedReceiver<Request>) -> Request {
    tokio::time::timeout(Duration::from_secs(5), requests.recv())
        .await
        .expect("expected an embedding request")
        .unwrap()
}

#[tokio::test]
async fn cold_search_uses_one_background_document_then_the_next_search_ranks() {
    let fixture = catalog();
    let resolver = fixture.resolver();
    let (remote, mut requests) = Remote::new();

    assert_eq!(
        remote.search(&resolver, &fixture).await,
        SearchResolution::Respond(format!("{}\n{EXPECTED_FILLING}", fixture.words(QUERY)))
    );
    let bootstrap = next(&mut requests).await;
    assert_eq!(bootstrap.inputs, ["Zebras\nSummary"]);
    first(remote.search(&resolver, &fixture).await, LEXICAL);
    tokio::task::yield_now().await;
    assert!(requests.try_recv().is_err());
    bootstrap.embed(&[1.0, 0.0]);
    remote.wait_for_vector(&fixture, 1.0).await;

    let mut search = std::pin::pin!(remote.search(&resolver, &fixture));
    assert!(poll!(search.as_mut()).is_pending());
    let query = requests.try_recv().unwrap();
    assert_eq!(query.inputs, [format!("{QUERY_INSTRUCTION}{QUERY}")]);
    query.embed(&[1.0, 0.0]);
    // The skill with the only vector joins the hits. The other one has none yet and is
    // ranked by its words, which are the query's.
    let SearchResolution::Respond(text) = search.await else {
        panic!("expected a search response");
    };
    assert!(has_hits_without_fallback(&text), "{text}");
    assert_eq!(ids(&text), [LEXICAL, FIRST]);

    let fill = next(&mut requests).await;
    assert!(!fill.inputs.iter().any(|input| input == "Zebras\nSummary"));
    fixture
        .fills
        .load_for_search(fixture.store.clone(), fixture.root(), None)
        .unwrap();
    drop(fill);
}

#[tokio::test]
async fn restart_with_warm_vectors_bootstraps_one_piece_without_refilling() {
    let fixture = catalog();
    let resolver = fixture.resolver();
    let (remote, mut requests) = Remote::new();
    let previous =
        load_cached_catalog(&fixture.store, fixture.root(), &remote.identity(), LIMIT).unwrap();
    for piece in previous.missing {
        let vector = if piece.key().skill_id == FIRST {
            [1.0, 0.0]
        } else {
            [-1.0, 0.0]
        };
        assert!(piece.save_if_current(&fixture.store, &vector).unwrap());
    }

    first(remote.search(&resolver, &fixture).await, LEXICAL);
    let bootstrap = next(&mut requests).await;
    assert_eq!(bootstrap.inputs, ["Zebras\nSummary"]);
    bootstrap.embed(&[2.0, 0.0]);
    remote.wait_for_vector(&fixture, 2.0).await;

    let mut search = std::pin::pin!(remote.search(&resolver, &fixture));
    assert!(poll!(search.as_mut()).is_pending());
    let query = requests.try_recv().unwrap();
    assert_eq!(query.inputs, [format!("{QUERY_INSTRUCTION}{QUERY}")]);
    query.embed(&[1.0, 0.0]);
    assert!(matches!(search.await, SearchResolution::Respond(_)));
    tokio::task::yield_now().await;
    assert!(
        requests.try_recv().is_err(),
        "warm vectors should not be filled again"
    );
}

#[tokio::test(start_paused = true)]
async fn search_recovers_when_an_embedding_alias_changes_dimensions() {
    let fixture = catalog();
    let resolver = fixture.resolver();
    let (remote, mut requests) = Remote::new();
    let previous =
        load_cached_catalog(&fixture.store, fixture.root(), &remote.identity(), LIMIT).unwrap();
    for piece in previous.missing {
        let vector = if piece.key().skill_id == FIRST {
            [1.0, 0.0]
        } else {
            [-1.0, 0.0]
        };
        assert!(piece.save_if_current(&fixture.store, &vector).unwrap());
    }

    first(remote.search(&resolver, &fixture).await, LEXICAL);
    next(&mut requests).await.embed(&[2.0, 0.0]);
    remote.wait_for_vector(&fixture, 2.0).await;
    let mut warm = std::pin::pin!(remote.search(&resolver, &fixture));
    assert!(poll!(warm.as_mut()).is_pending());
    next(&mut requests).await.embed(&[1.0, 0.0]);
    let SearchResolution::Respond(warm) = warm.await else {
        panic!("expected a search response");
    };
    assert!(has_hits_without_fallback(&warm), "{warm}");

    let mut last = String::new();
    // The new vectors are saved on another thread, which the paused clock doesn't wait for.
    for _ in 0..100 {
        let mut search = std::pin::pin!(remote.search(&resolver, &fixture));
        let result = loop {
            tokio::select! {
                result = search.as_mut() => break result,
                request = requests.recv() => request.unwrap().embed(&[1.0, 0.0, 0.0]),
            }
        };
        let SearchResolution::Respond(text) = result else {
            panic!("expected a search response");
        };
        if has_hits_without_fallback(&text) {
            return;
        }
        last = text;
        tokio::task::yield_now().await;
        while let Ok(request) = requests.try_recv() {
            request.embed(&[1.0, 0.0, 0.0]);
        }
        std::thread::sleep(Duration::from_millis(20));
        advance(Duration::from_secs(61)).await;
    }
    panic!("search did not resume semantic ranking with the new vector size: {last}");
}

#[tokio::test]
async fn document_fill_dimension_change_reopens_discovery_without_replacing_old_vectors() {
    let fixture = catalog();
    let resolver = fixture.resolver();
    let (remote, mut requests) = Remote::new();
    first(remote.search(&resolver, &fixture).await, LEXICAL);
    next(&mut requests).await.embed(&[1.0, 0.0]);
    remote.wait_for_vector(&fixture, 1.0).await;

    let select = || {
        resolver.select_provider(fixture.root(), remote.settings(), ready(None), || {
            Some((remote.client.clone(), remote.vault.clone()))
        })
    };
    let provider = select().await.unwrap();
    fixture
        .fills
        .load_for_search(fixture.store.clone(), fixture.root(), Some(provider))
        .unwrap();
    let fill = next(&mut requests).await;
    assert!(fill
        .inputs
        .iter()
        .any(|input| input.starts_with("Compiler error")));
    fill.embed(&[1.0, 0.0, 0.0]);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match select().await {
                Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(SemanticFallback::VectorsFilling) => break,
                Err(_) => panic!("a size change should rediscover without a failure cooldown"),
            }
        }
    })
    .await
    .expect("document fill should invalidate discovery");
    let bootstrap = next(&mut requests).await;
    assert_eq!(bootstrap.inputs, ["Zebras\nSummary"]);
    bootstrap.embed(&[1.0, 0.0, 0.0]);

    let recovered = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(provider) = select().await {
                break provider.identity();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the provider should bootstrap at its new size");
    let old =
        load_cached_catalog(&fixture.store, fixture.root(), &remote.identity(), LIMIT).unwrap();
    let new = load_cached_catalog(&fixture.store, fixture.root(), &recovered, LIMIT).unwrap();
    assert_eq!(old.vectors.len(), 1);
    assert_eq!(old.vectors[0].values, [1.0, 0.0]);
    assert_eq!(new.vectors.len(), 1);
    assert_eq!(new.vectors[0].values, [1.0, 0.0, 0.0]);
}

#[tokio::test(start_paused = true)]
async fn failed_bootstrap_retries_only_on_search_after_a_minute() {
    let fixture = catalog();
    let resolver = fixture.resolver();
    let (remote, mut requests) = Remote::new();

    first(remote.search(&resolver, &fixture).await, LEXICAL);
    next(&mut requests).await.embed(&[]);
    tokio::task::yield_now().await;

    for elapsed in [0, 59] {
        advance(Duration::from_secs(elapsed)).await;
        assert_eq!(
            remote.search(&resolver, &fixture).await,
            SearchResolution::Respond(format!("{}\n{EXPECTED_FAILED}", fixture.words(QUERY)))
        );
        tokio::task::yield_now().await;
        assert!(requests.try_recv().is_err());
        assert!(fixture
            .store
            .knowhow_list_pieces(&fixture.directory())
            .unwrap()
            .is_empty());
    }

    advance(Duration::from_secs(1)).await;
    assert!(
        requests.try_recv().is_err(),
        "the retry must be search-driven"
    );
    first(remote.search(&resolver, &fixture).await, LEXICAL);
    let retry = next(&mut requests).await;
    assert_eq!(retry.inputs, ["Zebras\nSummary"]);
    retry.embed(&[1.0, 0.0]);
    remote.wait_for_vector(&fixture, 1.0).await;
}

#[tokio::test(start_paused = true)]
async fn one_overlong_document_does_not_disable_semantic_search() {
    let fixture = catalog();
    let title = format!("Zebras {}", "ranges ".repeat(200).trim_end());
    fixture.write(FIRST, &format!("title: {title}"));
    let resolver = fixture.resolver();
    let (remote, mut requests) = Remote::new();
    let refused_document = format!("{title}\nSummary");
    let refusal_count = Arc::new(AtomicUsize::new(0));
    let observed_refusals = refusal_count.clone();
    let serve = tokio::spawn(async move {
        while let Some(request) = requests.recv().await {
            if request.inputs.contains(&refused_document) {
                observed_refusals.fetch_add(1, Ordering::Relaxed);
            }
            if request.inputs.iter().any(|input| input.len() > 350) {
                let _ = request.reply.send(HttpReply {
                    status: StatusCode::BAD_REQUEST,
                    body: br#"{"error":{"code":"context_length_exceeded"}}"#.to_vec(),
                });
            } else {
                request.embed(&[1.0, 0.0]);
            }
        }
    });

    // Let background bootstrap and embedding requests settle between searches,
    // advancing past the provider backoff without waiting real minutes.
    for _ in 0..4 {
        let SearchResolution::Respond(text) = remote.search(&resolver, &fixture).await else {
            panic!("expected a search response");
        };
        if has_hits_without_fallback(&text) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            serve.abort();
            assert_eq!(
                refusal_count.load(Ordering::Relaxed),
                1,
                "the refused title and summary should not be submitted again by ordinary fill"
            );
            return;
        }
        tokio::time::sleep(Duration::from_secs(61)).await;
    }
    serve.abort();
    panic!("one overlong skill kept all shorter skills out of semantic ranking");
}

#[tokio::test]
async fn switching_off_discards_a_bootstrap_reply() {
    let fixture = catalog();
    let resolver = fixture.resolver();
    let (remote, mut requests) = Remote::new();
    first(remote.search(&resolver, &fixture).await, LEXICAL);
    let bootstrap = next(&mut requests).await;

    let off = resolver
        .resolve_search(
            fixture.root(),
            QUERY,
            ProviderSettings::Off,
            |_| ready(Err(SemanticFallback::ProviderMissing)),
            pending(),
        )
        .await;
    assert_eq!(off, SearchResolution::Respond(fixture.words(QUERY)));
    // The transport may deliver a reply before the spawned task observes cancellation.
    let _ = bootstrap.reply.send(HttpReply {
        status: StatusCode::OK,
        body: br#"{"data":[{"index":0,"embedding":[1.0,0.0]}]}"#.to_vec(),
    });
    first(remote.search(&resolver, &fixture).await, LEXICAL);
    let next_bootstrap = next(&mut requests).await;
    assert_eq!(next_bootstrap.inputs, ["Zebras\nSummary"]);
    assert!(fixture
        .store
        .knowhow_list_pieces(&fixture.directory())
        .unwrap()
        .is_empty());
    next_bootstrap.embed(&[2.0, 0.0]);
    remote.wait_for_vector(&fixture, 2.0).await;
}
