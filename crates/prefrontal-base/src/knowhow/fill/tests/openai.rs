use super::*;
use crate::core_config::applied::{fixtures::view, AppliedSettings};
use crate::knowhow::{
    openai::{HttpReply, OpenAiClient, OpenAiTransport, TransportUnavailable},
    provider::ProviderSettings,
};
use cortexkit_claustrum_client::{
    CredentialResolver, CredentialResolverError, CredentialResolverFuture, ResolvedCredential,
};
use reqwest::{header::HeaderValue, StatusCode, Url};

enum Vault {
    Ready,
    Unavailable,
    Paused(mpsc::UnboundedSender<oneshot::Sender<()>>),
}

impl CredentialResolver for Vault {
    fn resolve<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("expected a scoped read")
    }

    fn get_scoped<'a>(
        &'a self,
        _: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            match self {
                Self::Ready => (),
                Self::Unavailable => {
                    return Err(CredentialResolverError::transport("test vault unavailable"))
                }
                Self::Paused(started) => {
                    let (resume, wait) = oneshot::channel();
                    assert!(started.send(resume).is_ok());
                    wait.await.unwrap();
                }
            }
            Ok(ResolvedCredential::new(
                b"test-key".to_vec(),
                "1".into(),
                None,
            ))
        })
    }
}

struct Spy(mpsc::UnboundedSender<Post>);

impl OpenAiTransport for Spy {
    fn post<'a>(
        &'a self,
        _: &'a Url,
        _: HeaderValue,
        body: Value,
    ) -> BoxFuture<'a, Result<HttpReply, TransportUnavailable>> {
        let input = serde_json::from_value(body["input"].clone()).unwrap();
        let (reply, response) = oneshot::channel();
        assert!(self.0.send(Post { input, reply }).is_ok());
        Box::pin(async move { Ok(response.await.unwrap()) })
    }
}

struct Post {
    input: Vec<String>,
    reply: oneshot::Sender<HttpReply>,
}

impl Post {
    fn respond(self, status: u16, body: Value) {
        assert!(self
            .reply
            .send(HttpReply {
                status: StatusCode::from_u16(status).unwrap(),
                body: serde_json::to_vec(&body).unwrap(),
            })
            .is_ok());
    }
}

fn provider(spy: Arc<Spy>, vault: impl CredentialResolver + 'static) -> FillProvider {
    let settings = AppliedSettings::new();
    settings.publish(view(
        Some(json!({"knowhow": {
            "provider": "openai-compatible",
            "endpoint": "https://embed.example.invalid/embeddings",
            "model": "test-embed",
            "max_input_tokens": 100,
            "api_key": {"vault_ref": "apikey:knowhow-test"}
        }})),
        None,
    ));
    let ProviderSettings::OpenAiCompatible(settings) =
        ProviderSettings::for_search(Some(&settings), None)
    else {
        panic!("expected configured test provider");
    };
    FillProvider::OpenAiCompatible {
        client: OpenAiClient::new(spy),
        settings: settings.into(),
        vault: Arc::new(vault),
        dimensions: NonZeroUsize::MIN,
    }
}

async fn next(requests: &mut mpsc::UnboundedReceiver<Post>) -> Post {
    tokio::time::timeout(Duration::from_secs(5), requests.recv())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn vault_rate_limit_and_server_failures_leave_the_whole_batch_retryable() {
    let f = Fixture::new();
    f.write_skill(0, "foo", "body");
    let (spy, mut requests) = mpsc::unbounded_channel();
    let spy = Arc::new(Spy(spy));
    let (_, vault_failure) = f.load(provider(spy.clone(), Vault::Unavailable));
    vault_failure.unwrap().await.unwrap();
    assert!(matches!(
        requests.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    for status in [429, 503, 200] {
        let (catalog, task) = f.load(provider(spy.clone(), Vault::Ready));
        assert!(catalog.vectors.is_empty());
        let request = next(&mut requests).await;
        assert_eq!(request.input, ["foo\nSummary", "foo\nSummary\n\nbody"]);
        let response = if status == 200 {
            json!({"data": [{"index": 0, "embedding": [1]}, {"index": 1, "embedding": [2]}]})
        } else {
            // HTTP status wins even if the response body resembles a piece refusal.
            json!({"error": {"code": "input_too_long", "index": 1}})
        };
        request.respond(status, response);
        task.unwrap().await.unwrap();
        assert!(matches!(
            requests.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
    assert_eq!(f.load(provider(spy, Vault::Ready)).0.vectors.len(), 2);
}

#[tokio::test]
async fn recognized_remote_refusal_halves_only_the_failed_piece() {
    let f = Fixture::new();
    f.write_skill(0, "foo", "abcdefghijk");
    let (spy, mut requests) = mpsc::unbounded_channel();
    let spy = Arc::new(Spy(spy));
    let settings = provider(spy.clone(), Vault::Ready);
    let identity = settings.identity();
    let (_, task) = f.load(settings);
    let request = next(&mut requests).await;
    assert_eq!(
        request.input,
        ["foo\nSummary", "foo\nSummary\n\nabcdefghijk"]
    );
    request.respond(
        400,
        json!({"error": {"code": "context_length_exceeded", "index": 1}}),
    );
    let retry = next(&mut requests).await;
    assert_eq!(retry.input, ["foo\nSummary\n"]);
    retry.respond(200, json!({"data": [{"index": 0, "embedding": [2]}]}));
    let rest = next(&mut requests).await;
    assert_eq!(rest.input, ["foo\nSummary"]);
    rest.respond(200, json!({"data": [{"index": 0, "embedding": [1]}]}));
    task.unwrap().await.unwrap();
    assert_eq!(
        f.read("foo", PieceKind::WholeSkill, &identity, "foo\nSummary\n"),
        Some(vec![2.])
    );
    assert_eq!(f.load(provider(spy, Vault::Ready)).0.vectors.len(), 2);
}

#[tokio::test]
async fn off_during_a_vault_read_prevents_the_http_request() {
    let f = Fixture::new();
    f.write_skill(0, "foo", "body");
    let (spy, mut requests) = mpsc::unbounded_channel();
    let spy = Arc::new(Spy(spy));
    let (vault_reads, mut started) = mpsc::unbounded_channel();
    let (_, task) = f.load(provider(spy.clone(), Vault::Paused(vault_reads)));
    let resume = tokio::time::timeout(Duration::from_secs(5), started.recv())
        .await
        .unwrap()
        .unwrap();
    f.off();
    let _ = resume.send(());
    task.unwrap().await.unwrap();
    assert!(matches!(
        requests.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}
