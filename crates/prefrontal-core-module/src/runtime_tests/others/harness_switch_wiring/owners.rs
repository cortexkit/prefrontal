use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    },
    time::Duration,
};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::{net::TcpStream, sync::Notify, task::JoinHandle};

use super::*;

const KEY: [u8; 32] = [0x53; 32];
const DAEMON: [u8; 16] = [0x57; 16];

#[derive(Debug, Clone)]
pub(super) struct Call {
    pub owner: String,
    pub method: String,
    pub params: Value,
    pub route: Value,
    /// The request as it arrived.
    pub body: Vec<u8>,
}

/// Answers a call instead of the default below, or leaves it with `None`.
type Script = Box<dyn FnMut(&Call) -> Option<Reply> + Send>;

pub(super) enum Reply {
    Answer(Result<Value, Value>),
    /// Take the call and never answer.
    Silence,
}

#[derive(Default)]
pub(super) struct Owners {
    calls: Mutex<Vec<Call>>,
    script: Mutex<Option<Script>>,
    /// Magic Context can follow a chat with sealed parts.
    pub follows_sealed_history: AtomicBool,
    /// Both runners and Magic Context declare that a head can compact.
    pub compacts: AtomicBool,
    thalamus_describes: Mutex<BTreeMap<String, Value>>,
    broca_release_reply: Mutex<Option<Result<Value, Value>>>,
    source_release_reply: Mutex<Option<Result<Value, Value>>>,
    pub drop_next_broca_release_reply: AtomicBool,
    pub settle_release: Notify,
}

impl Owners {
    pub fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    pub fn script(&self, script: impl FnMut(&Call) -> Option<Reply> + Send + 'static) {
        *self.script.lock().unwrap() = Some(Box::new(script));
    }

    pub fn describe_thalamus(&self, harness: &str, describe: Value) {
        self.thalamus_describes
            .lock()
            .unwrap()
            .insert(harness.into(), describe);
    }

    pub fn reply_to_broca_release(&self, reply: Result<Value, Value>) {
        *self.broca_release_reply.lock().unwrap() = Some(reply);
    }

    pub fn reply_to_source_release(&self, reply: Result<Value, Value>) {
        *self.source_release_reply.lock().unwrap() = Some(reply);
    }

    pub fn switch_calls(&self) -> Vec<Call> {
        self.calls()
            .into_iter()
            .filter(|call| {
                matches!(
                    call.method.as_str(),
                    "harness_move.freeze"
                        | "wrapup.start"
                        | "move.check"
                        | "agent_data.copy_session"
                        | "move.run"
                        | "session.install_view"
                        | "harness.host_start"
                        | "session.adopt"
                        | "session.send"
                        | "agent.register_session"
                        | "agent.end_session"
                        | "session.release"
                        | "harness_move.abort"
                )
            })
            .collect()
    }

    pub async fn start(self: &Arc<Self>, connection: &Path) -> JoinHandle<()> {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        prefrontal_base::private_state::write_private_file(connection, &json!({
            "schema":1, "endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
            "key":KEY, "daemon_id":DAEMON, "pid":std::process::id(), "daemon_ver":"0.50.32"
        }).to_string().into_bytes()).unwrap();
        let owners = self.clone();
        tokio::spawn(async move {
            let mut peers = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (peer, _) = accepted.unwrap();
                        peers.spawn(owners.clone().serve(peer));
                    }
                    Some(peer) = peers.join_next(), if !peers.is_empty() => peer.unwrap(),
                }
            }
        })
    }

    async fn serve(self: Arc<Self>, mut peer: TcpStream) {
        authenticate_server(&mut peer, &KEY, &DAEMON, "test", Duration::from_secs(5))
            .await
            .unwrap();
        let mut routes = BTreeMap::<u16, Value>::new();
        let mut next_channel = 1u16;
        while let Ok(Some(frame)) = read_frame(&mut peer).await {
            let h = frame.header;
            let (ty, response) = match h.ty {
                FrameType::Ping => (FrameType::Pong, Vec::new()),
                FrameType::Request => {
                    let request: Value = serde_json::from_slice(&frame.body).unwrap();
                    let response = if h.channel == 0 {
                        match request["op"].as_str() {
                            Some("catalog.list") => {
                                let mut catalog = owner_catalog();
                                if self.follows_sealed_history.load(Ordering::SeqCst) {
                                    catalog["modules"][1]["capabilities"] =
                                        json!({"provides":["compaction-sealed-history/v1"]});
                                }
                                if self.compacts.load(Ordering::SeqCst) {
                                    for runner in [0, 2] {
                                        catalog["modules"][runner]["capabilities"] =
                                            json!({"provides":["compaction-runner/v1"]});
                                    }
                                    catalog["modules"][1]["capabilities"] = json!({"provides":[
                                        "tool-provider/v1", "compaction-provider/v2",
                                        "compaction-sealed-history/v1"
                                    ]});
                                }
                                catalog["modules"].as_array_mut().unwrap().extend([
                                    json!({"module_id":"striatum", "roles":[], "control_ops":[], "capabilities":{"provides":["routing/v1"]}}),
                                ]);
                                catalog["op"] = json!("catalog.list");
                                catalog["subc_ops"] = json!(["catalog.list"]);
                                Ok(catalog)
                            }
                            Some("route.open") => {
                                routes.insert(next_channel, request);
                                let reply = json!({"op":"route.open","route_channel":next_channel,"route_epoch":1});
                                next_channel += 1;
                                Ok(reply)
                            }
                            Some("route.close") => Ok(json!({"op":"route.close"})),
                            _ => Err(
                                json!({"code":"unknown_op","message":"not served by the fake daemon"}),
                            ),
                        }
                    } else {
                        if request["method"] == "session.release"
                            && routes[&h.channel]["target"]["module_id"] == "broca"
                            && self
                                .drop_next_broca_release_reply
                                .swap(false, Ordering::SeqCst)
                        {
                            self.record_call(
                                &routes[&h.channel],
                                "session.release",
                                &request["params"],
                                &frame.body,
                            );
                            break;
                        }
                        self.answer(&routes[&h.channel], &request, &frame.body)
                            .await
                    };
                    match response {
                        Ok(body) => (FrameType::Response, serde_json::to_vec(&body).unwrap()),
                        Err(body) => (FrameType::Error, serde_json::to_vec(&body).unwrap()),
                    }
                }
                _ => continue,
            };
            let reply = Frame::build_with_version(
                h.ver,
                ty,
                Flags::new(false, Priority::Interactive, false),
                h.channel,
                h.epoch,
                h.corr,
                response,
            )
            .unwrap();
            if write_frame(&mut peer, &reply).await.is_err() {
                break;
            }
        }
    }

    fn record_call(&self, route: &Value, method: &str, params: &Value, body: &[u8]) -> Call {
        let call = Call {
            owner: route["target"]["module_id"]
                .as_str()
                .unwrap_or("unknown")
                .into(),
            method: method.to_owned(),
            params: params.clone(),
            route: route.clone(),
            body: body.into(),
        };
        self.calls.lock().unwrap().push(call.clone());
        call
    }

    async fn answer(&self, route: &Value, request: &Value, body: &[u8]) -> Result<Value, Value> {
        let owner = route["target"]["module_id"].as_str().unwrap_or("unknown");
        let method = request["method"]
            .as_str()
            .or_else(|| request["op"].as_str())
            .or_else(|| request["name"].as_str())
            .unwrap_or("unknown");
        let params = &request["params"];
        let call = self.record_call(route, method, params, body);
        let scripted = self
            .script
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|script| script(&call));
        match scripted {
            Some(Reply::Answer(answer)) => return answer,
            Some(Reply::Silence) => future::pending().await,
            None => {}
        }
        let result = match (owner, method) {
            ("aft", "agent_data.copy_session") => json!({"done": {
                "undo_files": 1, "undo_entries": 2, "checkpoints": 3,
                "dropped": {}, "already_done": false
            }}),
            ("aft", "role.describe") => {
                return Ok(json!({
                    "majors":[{"version":"tool-provider/v1","ops":["role.describe","tool.catalog"],"stability":"alpha"}],
                    "implementation_version":"switch-fixture", "capabilities":[]
                }))
            }
            ("aft", "tool.catalog") => {
                let mut catalog =
                    json!({"tools":[{"name":"read","capabilities":["code.read/v1"]}]});
                if request["arguments"]["preset"].is_null() {
                    catalog["presets"] = json!(["head"]);
                }
                return Ok(catalog);
            }
            ("magic-context", "role.describe") => {
                return Ok(serde_json::from_str(include_str!(
                    "../../../../tests/fixtures/role_describe.magic_context.ae7315da25.json"
                ))
                .unwrap())
            }
            ("magic-context", "tool.catalog") => {
                return Ok(prefrontal_core_module::fetch_plan::synthetic_role_catalog(
                    json!({"tools":[{"name":"ctx_memory","capabilities":[]}], "system_text":"memory"}),
                    &request["arguments"],
                ))
            }
            ("entorhinal", "agent.where") => {
                json!({"known":true,"status":"unclaimed","epoch":0,"holder":null,"stale":false})
            }
            ("striatum", "route.head_choices") => {
                json!({"models":[{"provider":"anthropic","model":"claude","variants":[]}]})
            }
            ("thalamus-harness", "harness_move.freeze") => json!({"frozen":true,"busy":false}),
            ("magic-context", "wrapup.start") => {
                json!({"outcome":"nothing_to_do","through_message_id":"summarized"})
            }
            ("magic-context", "move.check") => json!({"ok":true,"messages":1,"summaries":1}),
            ("magic-context", "move.run") => {
                json!({"view":{"checkpoint":"moved"},"tag_checkpoint":1,"source_advanced":false})
            }
            ("broca", "session.install_view") => json!({"version":1,"checksum":"moved-view"}),
            ("thalamus-harness", "role.describe") => {
                let harness = route["identity"]["harness"].as_str().unwrap();
                self.thalamus_describes.lock().unwrap().get(harness).cloned().unwrap_or_else(|| json!({
                    "capabilities":["plans","adopt","session_retention"],
                    "majors":[{"version":"llm-runner/v1","ops":["session.baseline","session.adopt"]}],
                    "extensions":["harness.host_start"]
                }))
            }
            ("thalamus-harness", "run.status") => json!({"state":"idle"}),
            ("broca", "role.describe") => {
                return Ok(serde_json::from_slice(include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../test-vectors/broca-head-selection-v2/after/role.describe.json"
                )))
                .unwrap())
            }
            ("thalamus-harness", "harness.host_start" | "session.adopt") => {
                let digest =
                    prefrontal_core_module::fetch_plan::plan::plan_identity(&params["plan"])
                        .unwrap();
                json!({"applied_plan_digest": digest})
            }
            ("broca", "session.send") => {
                json!({"state":"active","run_id":"first-turn"})
            }
            ("entorhinal", "agent.register_session") => params.clone(),
            ("entorhinal", "agent.end_session") => json!({"found":true,"ended_at_ms":1}),
            ("thalamus-harness", "session.release") => {
                if route["identity"]["session"] == app::tests::OLD {
                    if let Some(reply) = self.source_release_reply.lock().unwrap().take() {
                        return reply;
                    }
                }
                self.settle_release.notified().await;
                json!({"state":"deleted"})
            }
            ("broca", "session.release") => {
                if let Some(reply) = self.broca_release_reply.lock().unwrap().take() {
                    return reply;
                }
                json!({"state":"deleted"})
            }
            ("thalamus-harness", "harness_move.abort") => json!({"aborted":true}),
            _ => {
                return Err(
                    json!({"code":"unknown_op","message":format!("{owner} does not serve {method}")}),
                )
            }
        };
        Ok(json!({"result":result}))
    }
}
