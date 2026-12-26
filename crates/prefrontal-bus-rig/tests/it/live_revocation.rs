use std::{
    collections::BTreeMap,
    net::TcpListener,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use async_nats::{Client, ConnectOptions, Event};
use futures_util::StreamExt;
use nats_jwt_rs::{account::Account, operator::Operator, types::SigningKey, user::User};
use nkeys::KeyPair;
use tempfile::TempDir;
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::{sleep, timeout},
};

const DEADLINE: Duration = Duration::from_secs(8);
const SUBJECT: &str = "rig.revocation";

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

struct Fixture {
    _directory: TempDir,
    config: std::path::PathBuf,
    binary: std::path::PathBuf,
    child: Option<Child>,
    url: String,
    operator: KeyPair,
    account: KeyPair,
    signing: KeyPair,
    system: KeyPair,
    system_user: KeyPair,
}

impl Fixture {
    async fn start() -> Self {
        use prefrontal_bus_rig::ServerDiscovery;
        let server = match ServerDiscovery::discover() {
            ServerDiscovery::Available(server) => server,
            ServerDiscovery::Skipped(skip) => {
                panic!("revocation test needs nats-server: {}", skip.reason)
            }
        };
        let directory = tempfile::Builder::new()
            .tempdir_in(prefrontal_test_support::scratch_root())
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let operator = KeyPair::new_operator();
        let account = KeyPair::new_account();
        let signing = KeyPair::new_account();
        let system = KeyPair::new_account();
        let system_user = KeyPair::new_user();
        let mut operator_claims = Operator::new_claims("rig".into(), operator.public_key());
        operator_claims.nats.system_account = Some(system.public_key());
        let operator_jwt = operator_claims.encode(&operator).unwrap();
        let system_jwt = Account::new_claims("SYS".into(), system.public_key())
            .encode(&operator)
            .unwrap();
        let application_jwt = Self::account_jwt(&operator, &account, &signing, BTreeMap::new());
        let operator_path = directory.path().join("operator.jwt");
        std::fs::write(&operator_path, operator_jwt).unwrap();
        let resolver = directory.path().join("resolver");
        std::fs::create_dir(&resolver).unwrap();
        let config = directory.path().join("nats.conf");
        std::fs::write(&config, format!(
            "listen: 127.0.0.1:{port}\noperator: {:?}\nsystem_account: {}\nresolver: {{ type: full, dir: {:?} }}\nresolver_preload: {{ {}: {:?}, {}: {:?} }}\n",
            operator_path, system.public_key(), resolver, system.public_key(), system_jwt, account.public_key(), application_jwt
        )).unwrap();
        let mut fixture = Self {
            _directory: directory,
            config,
            binary: server.binary.into(),
            child: None,
            url: format!("127.0.0.1:{port}"),
            operator,
            account,
            signing,
            system,
            system_user,
        };
        fixture.spawn().await;
        eprintln!("revocation resolver: full (nats-based), preloaded SYS and application account; config {:?}", fixture.config);
        fixture
    }

    fn account_jwt(
        operator: &KeyPair,
        account: &KeyPair,
        signing: &KeyPair,
        revocations: BTreeMap<String, u64>,
    ) -> String {
        let mut claims = Account::new_claims("APP".into(), account.public_key());
        claims.nats.signing_keys = Some(
            [SigningKey {
                key: signing.public_key(),
                scope: None,
            }]
            .into_iter()
            .collect(),
        );
        if !revocations.is_empty() {
            claims.nats.revocations = Some(revocations);
        }
        claims.encode(operator).unwrap()
    }

    async fn spawn(&mut self) {
        let child = Command::new(&self.binary)
            .arg("-c")
            .arg(&self.config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        self.child = Some(child);
        let deadline = Instant::now() + DEADLINE;
        while TcpStream::connect(&self.url).await.is_err() {
            if Instant::now() >= deadline {
                let mut child = self.child.take().unwrap();
                let _ = child.kill();
                panic!("full resolver server did not start");
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    async fn restart(&mut self) {
        self.stop();
        self.spawn().await;
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop();
    }
}

fn user_jwt(account: &KeyPair, signing: &KeyPair, user: &KeyPair, expiry: Option<i64>) -> String {
    let mut claims = User::new_claims("rig-user".into(), user.public_key());
    claims.nats.issuer_account = Some(account.public_key());
    claims
        .nats
        .permissions
        .permissions
        .publish
        .allow
        .push(SUBJECT.into());
    claims
        .nats
        .permissions
        .permissions
        .subscribe
        .allow
        .push(SUBJECT.into());
    claims.exp = expiry;
    claims.encode(signing).unwrap()
}

fn options(
    jwt: String,
    seed: Arc<Mutex<Option<KeyPair>>>,
    events: mpsc::UnboundedSender<Event>,
) -> ConnectOptions {
    ConnectOptions::with_jwt(jwt, move |nonce| {
        let seed = seed.clone();
        async move {
            seed.lock()
                .unwrap()
                .as_ref()
                .ok_or_else(|| {
                    async_nats::AuthError::new(std::io::Error::other("signer unavailable"))
                })?
                .sign(&nonce)
                .map_err(async_nats::AuthError::new)
        }
    })
    .event_callback(move |event| {
        let tx = events.clone();
        async move {
            let _ = tx.send(event);
        }
    })
    .connection_timeout(Duration::from_secs(2))
}

async fn connect(
    url: &str,
    jwt: &str,
    seed: Arc<Mutex<Option<KeyPair>>>,
) -> (Client, mpsc::UnboundedReceiver<Event>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let client = timeout(DEADLINE, options(jwt.into(), seed, tx).connect(url))
        .await
        .unwrap()
        .expect("JWT user connects");
    (client, rx)
}

async fn roundtrip(sender: &Client, receiver: &mut async_nats::Subscriber) {
    // Other probes can still be queued on a long-lived subscription. A unique
    // reply subject proves this publish arrived, rather than an older message.
    let probe = sender.new_inbox();
    sender
        .publish_with_reply(SUBJECT, probe.clone(), "alive".into())
        .await
        .unwrap();
    sender.flush().await.unwrap();
    let message = timeout(Duration::from_secs(2), async {
        loop {
            let message = receiver.next().await.expect("subscription remains open");
            if message.reply.as_deref() == Some(probe.as_str()) {
                break message;
            }
        }
    })
    .await
    .expect("current roundtrip probe arrives");
    assert_eq!(message.payload.as_ref(), b"alive");
}

async fn disconnected(events: &mut mpsc::UnboundedReceiver<Event>, label: &str) -> Instant {
    timeout(DEADLINE, async {
        loop {
            match events.recv().await {
                Some(Event::Disconnected) => break,
                Some(_) => (),
                None => panic!("{label} event channel closed"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{label} was not disconnected within {DEADLINE:?}"));
    Instant::now()
}

async fn refused(url: &str, jwt: &str, seed: Arc<Mutex<Option<KeyPair>>>, label: &str) {
    let (tx, _rx) = mpsc::unbounded_channel();
    let result = timeout(DEADLINE, options(jwt.into(), seed, tx).connect(url))
        .await
        .expect("bounded connect");
    let error = result
        .err()
        .unwrap_or_else(|| panic!("{label} connected despite revocation/expiry"));
    assert!(
        format!("{error:?}")
            .to_lowercase()
            .contains("authorization"),
        "{label}: expected authorization refusal, got {error:?}"
    );
}

#[tokio::test]
async fn full_resolver_live_user_revocation_expiry_and_signer_loss() {
    let mut fixture = Fixture::start().await;
    let mut sys_claims = User::new_claims("rig-system".into(), fixture.system_user.public_key());
    sys_claims
        .nats
        .permissions
        .permissions
        .publish
        .allow
        .push("$SYS.REQ.CLAIMS.UPDATE".into());
    sys_claims
        .nats
        .permissions
        .permissions
        .subscribe
        .allow
        .push("_INBOX.>".into());
    let sys_jwt = sys_claims.encode(&fixture.system).unwrap();
    let (sys, _sys_events) = connect(
        &fixture.url,
        &sys_jwt,
        Arc::new(Mutex::new(Some(fixture.system_user.clone()))),
    )
    .await;
    let a = KeyPair::new_user();
    let b = KeyPair::new_user();
    let a_seed = Arc::new(Mutex::new(Some(a.clone())));
    let b_seed = Arc::new(Mutex::new(Some(b.clone())));
    let a_jwt = user_jwt(&fixture.account, &fixture.signing, &a, None);
    let b_jwt = user_jwt(&fixture.account, &fixture.signing, &b, None);
    let (a_client, mut a_events) = connect(&fixture.url, &a_jwt, a_seed.clone()).await;
    let (b_client, mut b_events) = connect(&fixture.url, &b_jwt, b_seed.clone()).await;
    let mut b_sub = b_client.subscribe(SUBJECT).await.unwrap();
    b_client.flush().await.unwrap();
    eprintln!("B roundtrip before update");
    roundtrip(&b_client, &mut b_sub).await;

    let mut revoked = BTreeMap::new();
    revoked.insert(a.public_key(), now());
    let update = Fixture::account_jwt(
        &fixture.operator,
        &fixture.account,
        &fixture.signing,
        revoked,
    );
    let subject = "$SYS.REQ.CLAIMS.UPDATE";
    let start = Instant::now();
    let a_wait = tokio::spawn(async move { disconnected(&mut a_events, "revoked A").await });
    let response = timeout(DEADLINE, sys.request(subject, update.into()))
        .await
        .expect("claims update deadline")
        .expect("claims update response");
    let response_json: serde_json::Value =
        serde_json::from_slice(&response.payload).expect("claims update JSON");
    assert!(
        response_json.get("error").is_none(),
        "claims update rejected: {response_json}"
    );
    sleep(Duration::from_millis(250)).await;
    while let Ok(event) = b_events.try_recv() {
        assert!(
            !matches!(event, Event::Disconnected),
            "B disconnected on A revocation: {event:?}"
        );
    }
    eprintln!("B roundtrip after update");
    roundtrip(&b_client, &mut b_sub).await;
    let a_disconnected_at = a_wait.await.unwrap();
    eprintln!(
        "full resolver: A revocation disconnect {:?} after update request",
        a_disconnected_at.duration_since(start)
    );
    drop(a_client);
    refused(&fixture.url, &a_jwt, a_seed, "revoked A").await;
    let (fresh_b, _) = connect(&fixture.url, &b_jwt, b_seed.clone()).await;
    let mut fresh_sub = fresh_b.subscribe(SUBJECT).await.unwrap();
    fresh_b.flush().await.unwrap();
    // Flush drains the client's write buffer, not a server-side SUB
    // acknowledgment. Receive a same-connection probe first: NATS must process
    // that connection's SUB before its PUB. Only then publish from the old B.
    roundtrip(&fresh_b, &mut fresh_sub).await;
    eprintln!("fresh B roundtrip");
    roundtrip(&b_client, &mut fresh_sub).await;

    let c = KeyPair::new_user();
    let expiry = now() as i64 + 4;
    let c_jwt = user_jwt(&fixture.account, &fixture.signing, &c, Some(expiry));
    let c_seed = Arc::new(Mutex::new(Some(c)));
    let (c_client, mut c_events) = connect(&fixture.url, &c_jwt, c_seed.clone()).await;
    let expiry_start = Instant::now();
    let c_disconnected_at = disconnected(&mut c_events, "expired C").await;
    eprintln!("full resolver: C expired at {expiry}, disconnected {:?} after connect (wall clock offset {}s)", c_disconnected_at.duration_since(expiry_start), now() as i64 - expiry);
    assert!(
        expiry_start.elapsed() >= Duration::from_secs(2),
        "C disconnected before JWT expiry"
    );
    drop(c_client);
    sleep(Duration::from_secs(1)).await;
    refused(&fixture.url, &c_jwt, c_seed, "expired C").await;

    *b_seed.lock().unwrap() = None;
    roundtrip(&b_client, &mut b_sub).await;
    eprintln!("signer gone: existing B connection still publishes and subscribes");
    fixture.restart().await;
    let reconnect_failure = timeout(DEADLINE, async {
        loop {
            match b_events.recv().await {
                Some(Event::ClientError(error))
                    if format!("{error:?}").contains("failed signing nonce") =>
                {
                    break format!("{error:?}")
                }
                Some(Event::ClientError(_)) => (),
                Some(_) => (),
                None => panic!("B event stream closed"),
            }
        }
    })
    .await
    .expect("reconnect without signer must fail");
    assert!(reconnect_failure.contains("failed signing nonce"));
    eprintln!("signer gone: B reconnect failed: {reconnect_failure}");
    *b_seed.lock().unwrap() = Some(b);
    timeout(Duration::from_secs(20), async {
        loop {
            if matches!(b_events.recv().await, Some(Event::Connected)) {
                break;
            }
        }
    })
    .await
    .expect("B reconnects when signer returns");
    let mut restored_sub = b_client.subscribe(SUBJECT).await.unwrap();
    b_client.flush().await.unwrap();
    roundtrip(&b_client, &mut restored_sub).await;
    eprintln!("signer restored: B reconnect succeeds after server restart");
}
