use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use super::*;
use crate::test_support::runner::{consumer_with_raw_call_transport, ScriptedBroca};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

const EXCHANGES: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/broca-reader-checks/adopt-open-uploads-v1.1/exchanges.jsonl"
));

#[derive(Clone, Deserialize)]
struct Exchange {
    channel: u64,
    request: Value,
    reply: Value,
}

fn session(channel: u64) -> &'static str {
    match channel {
        7 => "campaign-seat",
        9 | 10 => "panel-seat",
        23 => "unknown-campaign-seat",
        _ => panic!("unexpected capture channel: {channel}"),
    }
}

struct Replay {
    remaining: Mutex<VecDeque<(usize, Exchange)>>,
    description: Value,
}

type WireReply<'a> = Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>;

impl super::super::RawCallTransport for Replay {
    fn call<'a>(
        &'a self,
        target: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> WireReply<'a> {
        self.call_scoped(target, bind, None, body, options)
    }

    fn call_scoped<'a>(
        &'a self,
        _: RouteTarget,
        bind: BindIdentity,
        scope: Option<&ScopeSelector>,
        body: Vec<u8>,
        _: CallOptions,
    ) -> WireReply<'a> {
        let scope_ref = scope.map(|scope| scope.scope_ref.clone());
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let mut rows = self.remaining.lock().unwrap();
            if request["method"] == "role.describe"
                && !rows.front().is_some_and(|(line, _)| *line == 1)
            {
                // A newly created consumer can rediscover capabilities before its first send.
                return Ok(serde_json::to_vec(&self.description).unwrap());
            }
            let (line, row) = rows.pop_front().expect("extra call");
            assert_eq!(request, row.request, "FAIL exchanges.jsonl:{line} request");
            if line != 1 {
                assert_eq!(
                    bind.session,
                    format!("alfonso:{}", session(row.channel)),
                    "FAIL exchanges.jsonl:{line} binding"
                );
                assert_eq!(
                    scope_ref.as_deref(),
                    if row.channel == 9 {
                        None
                    } else {
                        Some("head-1")
                    },
                    "FAIL exchanges.jsonl:{line} scope"
                );
            }
            if row.reply.get("result").is_some() {
                Ok(serde_json::to_vec(&row.reply).unwrap())
            } else {
                Err(CallError::Module(
                    serde_json::from_value(row.reply).unwrap(),
                ))
            }
        })
    }
}

#[tokio::test]
async fn broca_adopt_open_requires_the_group_not_the_operations() {
    for (capabilities, expected) in [
        (vec!["adopt", "attachments"], false),
        (vec!["adopt", "attachments", "adopt_open"], true),
    ] {
        let transport = ScriptedBroca::new(Arc::new(|_, request| {
            panic!("a feature check must not open a session: {request}")
        }));
        *transport.description.lock().unwrap() = json!({
            "majors":[{"version":"llm-runner/v1","ops":["session.adopt","session.upload_begin","session.upload_commit","session.upload_append","session.upload_status"]}],
            "capabilities": capabilities,
        });
        assert_eq!(transport.consumer().adopt_open_advertised().await, expected);
    }
}

#[tokio::test]
async fn broca_adopt_open_uploads_replays_every_captured_exchange() {
    let rows: Vec<Exchange> = EXCHANGES
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 37);
    let replay = Arc::new(Replay {
        remaining: Mutex::new(
            rows.iter()
                .cloned()
                .enumerate()
                .map(|(i, row)| (i + 1, row))
                .collect(),
        ),
        description: rows[0].reply.clone(),
    });
    let scope = ScopeSelector::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        "head-1",
        Some(1),
    );
    let mut consumer = consumer_with_raw_call_transport(replay.clone());
    let mut uploads: Vec<String> = Vec::new();
    let mut run_id = String::new();
    for (index, row) in rows.iter().enumerate() {
        let line = index + 1;
        if line == 12 {
            consumer = consumer_with_raw_call_transport(replay.clone());
        }
        let seat = PictureSession {
            consumer: &consumer,
            root: Path::new("/synthetic"),
            session: session(row.channel),
            scope: &scope,
        };
        let method = row.request["method"].as_str().unwrap();
        let params = &row.request["params"];
        let string = |field: &str| params[field].as_str().unwrap();
        let integer = |field: &str| params[field].as_u64().unwrap();
        let tracked = |line: usize| -> &str {
            &uploads[match line {
                6 | 7 | 20 => 0,
                9 | 10 | 21 => 1,
                17 | 19 => 2,
                18 => 3,
                24 | 25 => 4,
                _ => unreachable!(),
            }]
        };
        let result = match method {
            "role.describe" => {
                assert!(consumer.adopt_open_advertised().await);
                Ok(consumer
                    .role_description(consumer.connection_epoch())
                    .await
                    .unwrap()
                    .as_ref()
                    .clone())
            }
            "session.adopt" if row.channel == 9 => {
                consumer
                    .call_typed(seat.root, seat.session, method, params.clone())
                    .await
            }
            "session.adopt" => seat
                .open(
                    string("send_id"),
                    &params["plan"],
                    params.get("retention_policy"),
                )
                .await
                .map(|reply| json!(reply)),
            "session.upload_begin" => seat
                .begin(string("mime"), integer("bytes"), string("sha256"))
                .await
                .map(|reply| {
                    assert!(
                        !uploads.contains(&reply.upload_id),
                        "FAIL exchanges.jsonl:{line} replayed an upload_begin ID"
                    );
                    uploads.push(reply.upload_id.clone());
                    json!(reply)
                }),
            "session.upload_append" => seat
                .append(
                    tracked(line),
                    integer("offset"),
                    &STANDARD.decode(string("data")).unwrap(),
                )
                .await
                .map(|reply| json!(reply)),
            "session.upload_commit" => seat.commit(tracked(line)).await.map(|reply| json!(reply)),
            "session.upload_status" if line == 15 => seat.call(method, params.clone()).await,
            "session.upload_status" => seat
                .status(if line == 16 {
                    string("upload_id")
                } else {
                    tracked(line)
                })
                .await
                .map(|reply| json!(reply)),
            "session.send" => {
                let mut send = params.clone();
                // BROCA captured raw user turns; don't project Core's default
                // notice attribution onto their wire requests.
                send[crate::message_marks::USER_TURN] = json!(true);
                let ids = match line {
                    22 => &uploads[3..4],
                    26 => &uploads[4..5],
                    28 => &uploads[..2],
                    _ => &[],
                };
                if !ids.is_empty() {
                    send["content"] =
                        json!(ids.iter().map(|id| upload_content(id)).collect::<Vec<_>>());
                }
                seat.call::<Value>(method, send)
                    .await
                    .inspect(|reply| run_id = reply["run_id"].as_str().unwrap().to_owned())
            }
            "run.admission" => seat.call(method, json!({"run_id": run_id})).await,
            "session.send_status" => {
                seat.call(method, json!({"send_id":string("send_id")}))
                    .await
            }
            "session.plan_view" => seat.plan_view().await,
            _ => panic!("unexpected capture method: {method}"),
        };
        let reply = match result {
            Ok(reply) => json!({"result":reply}),
            Err(LlmRunnerConsumerError::Module {
                code,
                message,
                detail,
                ..
            }) => serde_json::to_value(subc_protocol::ErrorBody {
                code,
                message,
                detail,
            })
            .unwrap(),
            Err(error) => panic!("FAIL exchanges.jsonl:{line} {method}: {error}"),
        };
        assert_eq!(reply, row.reply, "FAIL exchanges.jsonl:{line} {method}");
        eprintln!("PASS exchanges.jsonl:{line} {method}");
    }
    assert!(replay.remaining.lock().unwrap().is_empty());
}
