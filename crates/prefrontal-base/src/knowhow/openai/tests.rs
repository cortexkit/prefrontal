use super::*;
use crate::core_config::applied::{fixtures::view, AppliedSettings};
use crate::knowhow::{pieces::cut_at_input_limit, provider::ProviderSettings};
use cortexkit_claustrum_client::{
    CredentialResolverError, CredentialResolverFuture, ResolvedCredential,
};
use std::{collections::VecDeque, sync::Mutex};

const EMBEDDINGS: &str = "https://embed.example.invalid/custom/embeddings?tenant=example";
const KEY: &str = "sentinel-api-key-not-for-diagnostics";

fn settings(endpoint: &str) -> Box<OpenAiSettings> {
    let remote = json!({
        "provider": "openai-compatible",
        "endpoint": endpoint,
        "model": "embed-model",
        "max_input_tokens": 4,
        "api_key": {"vault_ref": "apikey:knowhow-test"}
    });
    let applied = AppliedSettings::new();
    applied.publish(view(Some(json!({"knowhow": remote})), None));
    let ProviderSettings::OpenAiCompatible(settings) =
        ProviderSettings::for_search(Some(&applied), None)
    else {
        panic!("expected remote settings");
    };
    settings
}

#[derive(Default)]
struct Vault {
    refuse: bool,
    invalid_key: bool,
    reads: Mutex<Vec<String>>,
}

impl CredentialResolver for Vault {
    fn resolve<'a>(
        &'a self,
        _: &'a str,
        _: Option<u64>,
        _: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        panic!("API key resolution must use the scoped read");
    }

    fn get_scoped<'a>(
        &'a self,
        id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        self.reads.lock().unwrap().push(id.into());
        Box::pin(async move {
            if self.refuse {
                return Err(CredentialResolverError::transport(KEY));
            }
            let key = if self.invalid_key {
                format!("{KEY}\r\n")
            } else {
                KEY.into()
            };
            Ok(ResolvedCredential::new(key.into_bytes(), "1".into(), None))
        })
    }
}

#[derive(Default)]
struct Spy {
    requests: Mutex<Vec<(String, Value)>>,
    replies: Mutex<VecDeque<Result<HttpReply, TransportUnavailable>>>,
}

impl Spy {
    fn queue(&self, status: u16, body: Value) {
        self.replies.lock().unwrap().push_back(Ok(HttpReply {
            status: StatusCode::from_u16(status).unwrap(),
            body: serde_json::to_vec(&body).unwrap(),
        }));
    }
}

impl OpenAiTransport for Spy {
    fn post<'a>(
        &'a self,
        url: &'a Url,
        authorization: HeaderValue,
        body: Value,
    ) -> BoxFuture<'a, Result<HttpReply, TransportUnavailable>> {
        assert!(authorization.is_sensitive());
        assert!(!format!("{authorization:?}").contains(KEY));
        assert!(authorization.as_bytes() == format!("Bearer {KEY}").as_bytes());
        self.requests.lock().unwrap().push((url.to_string(), body));
        Box::pin(async move {
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected POST")
        })
    }
}

#[tokio::test]
async fn sends_only_to_configured_url_and_returns_embeddings_in_input_order() {
    let settings = settings(EMBEDDINGS);
    let spy = Arc::new(Spy::default());
    let client = OpenAiClient::new(spy.clone());
    let vault = Vault::default();
    spy.queue(200, json!({"data": [{"index": 0, "embedding": [3, 4]}]}));
    spy.queue(
        200,
        json!({"data": [
            {"index": 1, "embedding": [9, 8]},
            {"index": 0, "embedding": [1, 2]}
        ]}),
    );

    let query = "Find a recipe";
    let result = client.embed_query(&settings, &vault, query).await.unwrap();
    assert_eq!(result.dimensions.get(), 2);
    assert_eq!(result.vectors, [vec![3., 4.]]);
    let whole_skill = "Title\nAbout\né and the rest of the skill";
    let input = cut_at_input_limit(whole_skill, settings.max_input_tokens);
    let result = client
        .embed_batch(&settings, &vault, &["Summary", input])
        .await
        .unwrap();
    assert_eq!(result.dimensions.get(), 2);
    assert_eq!(result.vectors, [vec![1., 2.], vec![9., 8.]]);
    assert_eq!(
        *spy.requests.lock().unwrap(),
        [
            (
                EMBEDDINGS.into(),
                json!({
                    "model": "embed-model",
                    "input": ["Instruct: Given a question about how to do a task in a software project, find the how-to guide that answers it\nQuery: Find a recipe"],
                    "encoding_format": "float"
                })
            ),
            (
                EMBEDDINGS.into(),
                json!({
                    "model": "embed-model", "input": ["Summary", "Title\nAbout\n"], "encoding_format": "float"
                })
            ),
        ]
    );
    assert_eq!(*vault.reads.lock().unwrap(), ["apikey:knowhow-test"; 2]);
}

#[tokio::test]
async fn only_recognized_input_refusals_have_a_piece_recovery_hint() {
    let settings = settings(EMBEDDINGS);
    let spy = Arc::new(Spy::default());
    let client = OpenAiClient::new(spy.clone());
    let vault = Vault::default();
    let refusal = json!({"error": {"code": "context_length_exceeded", "index": 1}});
    for (status, body, expected) in [
        (
            400,
            refusal.clone(),
            OpenAiError::InputTooLong(InputTooLong { index: Some(1) }),
        ),
        (
            422,
            json!({"detail": "Input is too long: 8001 tokens."}),
            OpenAiError::InputTooLong(InputTooLong { index: None }),
        ),
        (
            400,
            json!({"error": {"message": "This model's maximum context length is 8192 tokens."}}),
            OpenAiError::InputTooLong(InputTooLong { index: None }),
        ),
        (
            400,
            json!({"error": {"code": "input_too_long", "index": 99}}),
            OpenAiError::InputTooLong(InputTooLong { index: None }),
        ),
        (429, refusal.clone(), OpenAiError::Refused),
        (413, refusal.clone(), OpenAiError::Refused),
        (500, refusal.clone(), OpenAiError::Unavailable),
        (503, refusal.clone(), OpenAiError::Unavailable),
        (401, refusal.clone(), OpenAiError::Unavailable),
        (
            400,
            json!({"error": {"code": "invalid_model", "index": 1}}),
            OpenAiError::Refused,
        ),
    ] {
        spy.queue(status, body);
        let result = client
            .embed_batch(&settings, &vault, &["first", "abcédef"])
            .await
            .unwrap_err();
        assert_eq!(result, expected);
        if let OpenAiError::InputTooLong(refused) = result {
            assert_eq!(refused.shorter_text("abcédef"), Some("abc"));
            assert_eq!(refused.shorter_text("x"), None);
        }
    }
    assert_eq!(spy.requests.lock().unwrap().len(), 10);
}

#[tokio::test]
async fn sentinel_key_is_absent_from_logged_fields_and_errors() {
    let capture = crate::log_capture::LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(capture.clone());
    tracing::info!("capture active");
    let settings = settings(EMBEDDINGS);
    let spy = Arc::new(Spy::default());
    let client = OpenAiClient::new(spy.clone());

    for vault in [
        Vault {
            refuse: true,
            ..Vault::default()
        },
        Vault {
            invalid_key: true,
            ..Vault::default()
        },
    ] {
        let error = client
            .embed_batch(&settings, &vault, &["piece"])
            .await
            .unwrap_err();
        assert_eq!(error, OpenAiError::Unavailable);
        assert!(!format!("{error:?}").contains(KEY));
        assert_eq!(*vault.reads.lock().unwrap(), ["apikey:knowhow-test"]);
    }
    assert!(spy.requests.lock().unwrap().is_empty());
    let vault = Vault::default();
    for (status, payload, expected) in [
        (
            200,
            json!({"data": [{"index": 0, "embedding": [KEY]}]}),
            OpenAiError::InvalidReply,
        ),
        (
            422,
            json!({"error": {"code": "sequence_too_long", "index": 0, "message": KEY}}),
            OpenAiError::InputTooLong(InputTooLong { index: Some(0) }),
        ),
        (
            503,
            json!({"error": {"message": KEY}}),
            OpenAiError::Unavailable,
        ),
        (
            413,
            json!({"error": {"message": KEY}}),
            OpenAiError::Refused,
        ),
    ] {
        spy.queue(status, payload);
        let error = client
            .embed_batch(&settings, &vault, &["piece"])
            .await
            .unwrap_err();
        assert_eq!(error, expected);
        assert!(!format!("{error:?}").contains(KEY));
    }
    spy.replies
        .lock()
        .unwrap()
        .push_back(Err(TransportUnavailable));
    assert_eq!(
        client
            .embed_batch(&settings, &vault, &["piece"])
            .await
            .unwrap_err(),
        OpenAiError::Unavailable
    );
    assert_eq!(spy.requests.lock().unwrap().len(), 5);
    let entries = capture.entries();
    assert!(entries
        .iter()
        .any(|(_, fields)| fields.contains("capture active")));
    assert!(entries.iter().all(|(_, fields)| !fields.contains(KEY)));
}

#[tokio::test]
async fn http_transport_prefers_hybrid_tls_with_x25519_fallback() {
    use rustls::{crypto::aws_lc_rs, server::Acceptor, NamedGroup};
    use std::time::Duration;
    use tokio::{io::AsyncReadExt, net::TcpListener};

    let _ = aws_lc_rs::default_provider().install_default();
    assert!(aws_lc_rs::default_provider().install_default().is_err());

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let settings = settings(&format!("https://{address}/custom"));
    let client = OpenAiClient::from_http().unwrap();
    let vault = Vault::default();
    let inputs = ["piece"];

    let inspect_hello = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut acceptor = Acceptor::default();
        let mut buf = [0; 4096];
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            assert_ne!(n, 0, "client closed before sending its ClientHello");
            let mut chunk = &buf[..n];
            while !chunk.is_empty() {
                assert_ne!(acceptor.read_tls(&mut chunk).unwrap(), 0);
                if let Some(accepted) = acceptor.accept().unwrap() {
                    let hello = accepted.client_hello();
                    let groups = hello.named_groups().expect("advertised TLS groups");
                    assert_eq!(groups.first(), Some(&NamedGroup::X25519MLKEM768));
                    assert!(groups.contains(&NamedGroup::X25519));
                    return;
                }
            }
        }
    };

    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            _ = inspect_hello => (),
            reply = client.embed_batch(&settings, &vault, &inputs) => {
                panic!("request finished before inspection of ClientHello: {reply:?}");
            }
        }
    })
    .await
    .expect("received the embedding client's ClientHello");
}

#[tokio::test]
async fn http_transport_does_not_follow_a_redirect_to_another_url() {
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let settings = settings(&format!("http://{address}/custom"));
    let serve = async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        assert_eq!(line, "POST /custom HTTP/1.1\r\n");
        let mut auth_seen = false;
        let mut len = None;
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("authorization") {
                assert!(value.trim() == format!("Bearer {KEY}"));
                auth_seen = true;
            }
            if name.eq_ignore_ascii_case("content-length") {
                len = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        assert!(auth_seen);
        let mut body = vec![0; len.unwrap()];
        stream.read_exact(&mut body).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["input"],
            json!(["piece"])
        );
        stream.write_all(b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /unconfigured\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        let _unexpected = listener.accept().await.unwrap();
        panic!("followed an HTTP redirect to an unconfigured URL");
    };
    let client = OpenAiClient::from_http().unwrap();
    let vault = Vault::default();
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = client.embed_batch(&settings, &vault, &["piece"]) => result,
            never = serve => never,
        }
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap_err(), OpenAiError::Unavailable);
}
