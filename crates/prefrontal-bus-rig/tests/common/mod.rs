use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use async_nats::ConnectOptions;
use cortexkit_bus_naming::{
    bus_permissions, participant_permissions, system_permissions, AllowEntry, Operation,
};
use prefrontal_bus_rig::{FProvPlan, ServerDiscovery};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::time::{sleep, Instant};

pub struct TestServer {
    child: Option<Child>,
    _directory: TempDir,
    pub url: String,
}

impl TestServer {
    pub async fn start(plan: &FProvPlan, bus_can_publish_inbox: bool) -> Result<Self, String> {
        let server = match ServerDiscovery::discover() {
            ServerDiscovery::Available(server) => server,
            ServerDiscovery::Skipped(skip) => return Err(skip.reason),
        };
        let listener = TcpListener::bind("127.0.0.1:0").expect("reserve NATS port");
        let port = listener.local_addr().expect("reserved address").port();
        drop(listener);
        let directory = tempfile::Builder::new()
            .tempdir_in(prefrontal_test_support::scratch_root())
            .expect("temporary NATS directory");
        let config = render_config(plan, port, &directory, bus_can_publish_inbox);
        let config_path = directory.path().join("nats.conf");
        std::fs::write(&config_path, config).expect("write NATS config");
        let child = Command::new(server.binary)
            .arg("-c")
            .arg(config_path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start discovered nats-server");
        let url = format!("127.0.0.1:{port}");
        let deadline = Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(&url).await.is_err() {
            assert!(Instant::now() < deadline, "nats-server did not listen");
            sleep(Duration::from_millis(20)).await;
        }
        Ok(Self {
            child: Some(child),
            _directory: directory,
            url,
        })
    }

    pub fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.stop();
    }
}

pub async fn connect_user(url: &str, user: &str) -> async_nats::Client {
    ConnectOptions::with_user_and_password(user.to_owned(), user.to_owned())
        .custom_inbox_prefix(format!("_INBOX.{user}"))
        .connect(url)
        .await
        .expect("connect fixture user")
}

fn render_config(
    plan: &FProvPlan,
    port: u16,
    directory: &TempDir,
    bus_can_publish_inbox: bool,
) -> String {
    let bus_credential = plan
        .credentials
        .iter()
        .find(|credential| credential.kind == prefrontal_bus_rig::CredentialKind::BusModule)
        .expect("bus credential");
    let mut bus =
        bus_permissions(&plan.account, &bus_credential.credential_public).expect("bus permissions");
    if !bus_can_publish_inbox {
        let inbox = format!("_INBOX.{}.>", bus_credential.credential_public);
        bus.retain(|entry| !(entry.operation == Operation::Publish && entry.subject == inbox));
    }

    let mut users = vec![render_user(&bus_credential.credential_public, &bus)];
    for credential in plan
        .credentials
        .iter()
        .filter(|credential| credential.kind == prefrontal_bus_rig::CredentialKind::Process)
    {
        let rooms = credential
            .bound_rooms
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        // The producer fixture represents prefrontal-core, the delivery authority; other fixtures only consume agent deliveries.
        let grant = if credential.credential_public == "participant_gold_a" {
            cortexkit_bus_naming::delivery_authority_permissions
        } else {
            participant_permissions
        };
        let permissions = grant(
            &plan.account,
            &credential.credential_public,
            &credential.module_id,
            &rooms,
        )
        .expect("participant permissions");
        users.push(render_user(&credential.credential_public, &permissions));
    }
    users.push(render_user(
        "basal",
        &cortexkit_bus_naming::flow_engine_permissions(&plan.account, "basal", "basal").unwrap(),
    ));
    users.push(render_user(
        "system_fixture",
        &system_permissions("system_fixture").unwrap(),
    ));
    // A read-only wire tap records JetStream consumer-creation requests and client flow-control replies.
    users.push("{ user: wire_observer, password: wire_observer, permissions: { publish: { allow: [] }, subscribe: { allow: [\"$JS.API.CONSUMER.CREATE.>\", \"$JS.FC.>\"] } } }".to_owned());
    let store = directory.path().join("store");
    format!(
        "port: {port}\njetstream {{ store_dir: {:?} }}\nauthorization {{ users: [\n{}\n] }}\n",
        store,
        users.join(",\n")
    )
}

fn render_user(user: &str, permissions: &[AllowEntry]) -> String {
    let publish = permission_subjects(permissions, Operation::Publish);
    let subscribe = permission_subjects(permissions, Operation::Subscribe);
    format!(
        "{{ user: {:?}, password: {:?}, permissions: {{ publish: {{ allow: [{}] }}, subscribe: {{ allow: [{}] }} }} }}",
        user,
        user,
        publish.join(", "),
        subscribe.join(", ")
    )
}

fn permission_subjects(permissions: &[AllowEntry], operation: Operation) -> Vec<String> {
    permissions
        .iter()
        .filter(|entry| entry.operation == operation)
        .map(|entry| format!("{:?}", entry.subject))
        .collect()
}
