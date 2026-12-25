use std::{io, sync::Arc, time::Duration};

use prefrontal_test_support::{current_test_exe, fenced_command, ScratchDir};
use rustls::{
    pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
    ServerConfig,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

const CASE: &str = "PREFRONTAL_INTERNET_TLS_TEST_CASE";
const TEST: &str = "internet_http::tests::computer_roots_do_not_bypass_hostname_verification";

#[tokio::test]
async fn computer_roots_do_not_bypass_hostname_verification() {
    if let Ok(case) = std::env::var(CASE) {
        check_request("127.0.0.1", case == "trusted").await;
        check_request("localhost", false).await;
        return;
    }

    let scratch = ScratchDir::new("internet-tls");
    let empty_cert_dir = scratch.path().join("empty");
    std::fs::create_dir(&empty_cert_dir).unwrap();
    let ca = scratch.path().join("test-ca.pem");
    std::fs::write(&ca, include_bytes!("fixtures/test-ca.pem")).unwrap();
    // Each child gets its own certificate list. The empty directory keeps the
    // untrusted case independent of the operating system's certificate store.
    for (case, roots) in [("untrusted", None), ("trusted", Some(&ca))] {
        let mut child = fenced_command(current_test_exe().unwrap(), scratch.path());
        child
            .args(["--exact", TEST])
            .env(CASE, case)
            .env("SSL_CERT_DIR", &empty_cert_dir)
            .env_remove("SSL_CERT_FILE");
        if let Some(roots) = roots {
            child.env("SSL_CERT_FILE", roots);
        }
        let output = child.output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{case}: {stdout}\n{}",
            String::from_utf8_lossy(&output.stderr),
        );
    }
}

async fn check_request(host: &str, succeeds: bool) {
    // The test CA's leaf names only 127.0.0.1. Its public fixture key is for
    // this loopback server and must never be used by a deployed service.
    let cert = CertificateDer::from_pem_slice(include_bytes!("fixtures/loopback.pem")).unwrap();
    let key = PrivateKeyDer::from_pem_slice(include_bytes!("fixtures/loopback-key.pem")).unwrap();
    let mut tls = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert], key)
    .unwrap();
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = super::client_builder()
        .unwrap()
        .no_proxy()
        .resolve("localhost", address)
        .build()
        .unwrap();
    let request = client.get(format!("https://{host}:{}/", address.port()));
    let serve = async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(acceptor.accept(stream).await?);
        assert_eq!(
            stream.get_ref().get_ref().1.alpn_protocol(),
            Some(&b"http/1.1"[..])
        );
        let mut line = String::new();
        loop {
            assert_ne!(stream.read_line(&mut line).await?, 0);
            if line == "\r\n" {
                break;
            }
            line.clear();
        }
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
            .await?;
        stream.shutdown().await
    };
    let (reply, served) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(request.send(), serve)
    })
    .await
    .expect("TLS request and server did not finish");
    if succeeds {
        let response = reply.unwrap().error_for_status().unwrap();
        assert_eq!(response.bytes().await.unwrap(), "OK");
        served.unwrap();
    } else {
        assert!(reply.unwrap_err().is_connect());
        // A TLS alert proves the refusal came from the handshake, not DNS,
        // proxy selection, a connection error or the HTTP fixture.
        let error = served.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
        assert!(
            matches!(
                error
                    .get_ref()
                    .and_then(|e| e.downcast_ref::<rustls::Error>()),
                Some(rustls::Error::AlertReceived(
                    rustls::AlertDescription::UnknownCA | rustls::AlertDescription::BadCertificate
                ))
            ),
            "expected a certificate alert, got {error:?}"
        );
    }
}

const PROXY_TEST: &str = "internet_http::tests::a_request_asks_the_proxy_and_says_what_it_refused";

/// The proxy variables belong to the whole process, so the request runs in a
/// process of its own.
#[tokio::test]
async fn a_request_asks_the_proxy_and_says_what_it_refused() {
    if std::env::var(CASE).as_deref() == Ok("proxy") {
        let error = super::client_builder()
            .unwrap()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap()
            .get("https://skills.example/archive")
            .send()
            .await
            .unwrap_err();
        let told = super::proxy_error(&error).unwrap().to_string();
        assert!(told.contains("127.0.0.1"), "{told}");
        assert!(!told.contains("s3cret"), "{told}");
        return;
    }

    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = proxy.local_addr().unwrap().port();
    let asked = tokio::spawn(async move {
        let (mut client, _) = proxy.accept().await.unwrap();
        let mut lines = BufReader::new(&mut client).lines();
        let first = lines.next_line().await.unwrap().unwrap();
        while !lines.next_line().await.unwrap().unwrap().is_empty() {}
        client
            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        first
    });
    let scratch = ScratchDir::new("internet-proxy");
    let mut child = fenced_command(current_test_exe().unwrap(), scratch.path());
    child
        .args(["--exact", PROXY_TEST])
        .env(CASE, "proxy")
        .env(
            "HTTPS_PROXY",
            format!("http://somebody:s3cret@127.0.0.1:{port}"),
        )
        .env_remove("NO_PROXY")
        .env_remove("no_proxy");
    let output = tokio::task::spawn_blocking(move || child.output().unwrap())
        .await
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr),
    );
    assert_eq!(asked.await.unwrap(), "CONNECT skills.example:443 HTTP/1.1");
}
