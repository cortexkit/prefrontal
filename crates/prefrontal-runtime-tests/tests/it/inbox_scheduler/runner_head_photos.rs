use super::runner_head_status::adopt_runner_head;
use super::*;
use base64::Engine;
use cortexkit_role_llm_runner::{attachments::*, ops};
use prefrontal_core_module::inbox::runner_head::{RunnerHeadAdapter, RunnerHeadSender};
use std::sync::atomic::{AtomicBool, Ordering};
use subc_protocol::ErrorBody;
use tokio::sync::Notify;

#[derive(Default)]
struct Uploads {
    calls: Vec<(String, Value)>,
    bodies: HashMap<String, Vec<u8>>,
    metadata: HashMap<String, UploadBeginRequest>,
    committed: HashSet<String>,
}

struct PhotoRunner {
    describe: Value,
    recorded_pi: bool,
    state: Mutex<Uploads>,
    sends: Mutex<Vec<Value>>,
    refuse: Mutex<Option<&'static str>>,
    upload_refuse: Mutex<Option<(&'static str, &'static str)>>,
    crash: AtomicBool,
    appended: Notify,
    sent: Notify,
}

impl Default for PhotoRunner {
    fn default() -> Self {
        Self {
            describe: json!({"capabilities":["attachments"]}),
            recorded_pi: false,
            state: Mutex::default(),
            sends: Mutex::default(),
            refuse: Mutex::default(),
            upload_refuse: Mutex::default(),
            crash: AtomicBool::default(),
            appended: Notify::default(),
            sent: Notify::default(),
        }
    }
}

#[async_trait::async_trait]
impl RunnerHeadSender for PhotoRunner {
    async fn supports_attachments(&self, _: &str) -> Result<bool, ErrorBody> {
        Ok(prefrontal_core_module::runner_head::declares_group(
            &self.describe,
            cortexkit_role_llm_runner::capabilities::ATTACHMENTS,
        ))
    }

    async fn send(&self, _: &str, request: Value) -> Result<Value, ErrorBody> {
        self.sends.lock().unwrap().push(request.clone());
        if request.get("content").is_some() {
            if let Some(code) = *self.refuse.lock().unwrap() {
                return Err(ErrorBody::new(code, "fixture refusal"));
            }
        }
        self.sent.notify_one();
        Ok(json!({"state":"pending"}))
    }

    async fn upload(&self, _: &str, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let (reply, crash) = {
            let mut s = self.state.lock().unwrap();
            s.calls.push((method.into(), params.clone()));
            if let Some((refused_method, code)) = *self.upload_refuse.lock().unwrap() {
                if method == refused_method {
                    return Err(ErrorBody::new(code, "unsupported method")
                        .with_detail(json!({"field":"method"})));
                }
            }
            let reply = match method {
                ops::SESSION_UPLOAD_BEGIN => {
                    let req: UploadBeginRequest = serde_json::from_value(params).unwrap();
                    req.check().unwrap();
                    let id = if self.recorded_pi {
                        pi_body("upload-begin")["upload_id"]
                            .as_str()
                            .unwrap()
                            .to_owned()
                    } else {
                        format!("up-{}", s.metadata.len() + 1)
                    };
                    s.bodies.insert(id.clone(), Vec::new());
                    s.metadata.insert(id.clone(), req);
                    serde_json::to_value(UploadBeginReply::new(id)).unwrap()
                }
                ops::SESSION_UPLOAD_STATUS => {
                    let req: UploadStatusRequest = serde_json::from_value(params).unwrap();
                    let state = if !s.bodies.contains_key(&req.upload_id) {
                        states::GONE
                    } else if s.committed.contains(&req.upload_id) {
                        states::COMMITTED
                    } else {
                        states::OPEN
                    };
                    serde_json::to_value(UploadStatusReply::new(
                        state,
                        s.bodies
                            .get(&req.upload_id)
                            .map_or(0, |bytes| bytes.len() as u64),
                    ))
                    .unwrap()
                }
                ops::SESSION_UPLOAD_APPEND => {
                    let req: UploadAppendRequest = serde_json::from_value(params).unwrap();
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(req.data)
                        .unwrap();
                    check_chunk_size(bytes.len()).unwrap();
                    let body = s.bodies.get_mut(&req.upload_id).unwrap();
                    assert_eq!(body.len() as u64, req.offset);
                    body.extend(bytes);
                    serde_json::to_value(UploadAppendReply::new(body.len() as u64)).unwrap()
                }
                ops::SESSION_UPLOAD_COMMIT => {
                    let req: UploadCommitRequest = serde_json::from_value(params).unwrap();
                    let meta = s.metadata[&req.upload_id].clone();
                    assert_eq!(s.bodies[&req.upload_id].len() as u64, meta.bytes);
                    assert_eq!(
                        cortexkit_role_llm_runner::content_digest::sha256_hex(
                            &s.bodies[&req.upload_id]
                        ),
                        meta.sha256
                    );
                    s.committed.insert(req.upload_id);
                    serde_json::to_value(UploadCommitReply::new(
                        states::COMMITTED,
                        meta.sha256,
                        meta.mime,
                        meta.bytes,
                    ))
                    .unwrap()
                }
                _ => panic!("unexpected method {method}"),
            };
            let reply = if self.recorded_pi {
                let name = match method {
                    ops::SESSION_UPLOAD_BEGIN => "upload-begin",
                    ops::SESSION_UPLOAD_APPEND => "upload-append",
                    ops::SESSION_UPLOAD_STATUS => "upload-status",
                    ops::SESSION_UPLOAD_COMMIT => "upload-commit",
                    _ => unreachable!(),
                };
                let recorded = pi_body(name);
                assert_eq!(
                    reply, recorded,
                    "recorded {method} differs from upload state"
                );
                recorded
            } else {
                reply
            };
            (
                reply,
                method == ops::SESSION_UPLOAD_APPEND && self.crash.swap(false, Ordering::SeqCst),
            )
        };
        if crash {
            self.appended.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(reply)
    }
}

fn pi_body(name: &str) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/thalamus-pi-attachments-v1")
        .join(format!("{name}.json"));
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn pi_photo(f: &Fixture) -> String {
    let body = pi_body("media-read");
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(body["data"].as_str().unwrap())
        .unwrap();
    let artifact = prefrontal_core_module::artifacts_v2::store_core_file(
        &f.store,
        HEAD,
        "answer.png",
        "image/png",
        &bytes,
    )
    .unwrap();
    let id = f.post("photo-answer", Attention::Wake);
    f.conn.execute("UPDATE inbox_item SET family='user_answer',source_json=?2 WHERE item_id=?1", rusqlite::params![id,
        json!({"key":"ask-photos","file_parts":[{"type":"file","artifact_id":artifact,"attachment_id":"att_1234567890abcdef","mime":"image/png","filename":"answer.png"}]}).to_string()]).unwrap();
    id
}

fn scheduler(f: &Fixture, runner: Arc<PhotoRunner>) -> InboxScheduler {
    f.scheduler().with_adapter(
        TargetKind::Head,
        RUNNER_HEAD_ADAPTER,
        Arc::new(RunnerHeadAdapter::new(f.store.clone(), runner)),
    )
}

fn photo(f: &Fixture, bytes: &[u8]) -> String {
    let artifact = prefrontal_core_module::artifacts_v2::store_core_file(
        &f.store,
        HEAD,
        "answer.png",
        "image/png",
        bytes,
    )
    .unwrap();
    let second = prefrontal_core_module::artifacts_v2::store_core_file(
        &f.store,
        HEAD,
        "detail.jpg",
        "image/jpeg",
        b"second photo",
    )
    .unwrap();
    let id = f.post("photo-answer", Attention::Wake);
    f.conn.execute("UPDATE inbox_item SET family='user_answer',source_json=?2 WHERE item_id=?1",rusqlite::params![id,
        json!({"key":"ask-photos","file_parts":[{"type":"file","artifact_id":artifact,"attachment_id":"att_1234567890abcdef","mime":"image/png","filename":"answer.png"},{"type":"file","artifact_id":second,"attachment_id":"att_fedcba0987654321","mime":"image/jpeg","filename":"detail.jpg"}]}).to_string()]).unwrap();
    id
}

async fn landed(f: &Fixture, id: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while f.item(id).state != cortexkit_role_agent_inbox::read::ItemState::Landed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn assert_host_text_fallback(request: &Value) {
    assert!(request.get("content").is_none());
    assert!(request.get("_core_media").is_none());
    let prompt = request["prompt"].as_str().unwrap();
    assert!(prompt.contains("photo-answer"));
    for index in 1..=2 {
        assert!(prompt.contains(&format!(
            "Photo {index} of 2 wasn't delivered: this agent's host can't receive files yet."
        )));
    }
    assert!(!prompt.contains("Photo 1 of 2, attached"));
    assert!(!prompt.contains("Photo 2 of 2, attached"));
}

#[tokio::test]
async fn runner_head_photos_without_attachments_delivers_text_without_uploading() {
    let f = Fixture::new();
    adopt_runner_head(&f, "pi");
    let id = photo(&f, b"photo");
    let runner = Arc::new(PhotoRunner {
        describe: json!({"capabilities":["delivery_order"]}),
        ..Default::default()
    });
    let scheduler = scheduler(&f, runner.clone());
    scheduler.run_pass(10).unwrap();
    landed(&f, &id).await;
    scheduler.run_pass(20).unwrap();
    assert!(runner.state.lock().unwrap().calls.is_empty());
    let sends = runner.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_host_text_fallback(&sends[0]);
}

#[tokio::test]
async fn runner_head_photos_invalid_params_upload_delivers_text_after_one_refusal() {
    for method in [
        ops::SESSION_UPLOAD_BEGIN,
        ops::SESSION_UPLOAD_APPEND,
        ops::SESSION_UPLOAD_COMMIT,
    ] {
        let f = Fixture::new();
        adopt_runner_head(&f, "opencode");
        let id = photo(&f, b"photo");
        let runner = Arc::new(PhotoRunner::default());
        *runner.upload_refuse.lock().unwrap() = Some((method, "invalid_params"));
        let scheduler = scheduler(&f, runner.clone());
        scheduler.run_pass(10).unwrap();
        landed(&f, &id).await;
        scheduler.run_pass(20).unwrap();
        let state = runner.state.lock().unwrap();
        assert_eq!(state.calls.iter().filter(|(op, _)| op == method).count(), 1);
        assert_eq!(state.calls.last().unwrap().0, method);
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_host_text_fallback(&sends[0]);
    }
}

#[tokio::test]
async fn runner_head_photos_with_attachments_uploads_and_delivers_media() {
    let f = Fixture::new();
    adopt_runner_head(&f, "opencode");
    let id = photo(&f, b"photo");
    let runner = Arc::new(PhotoRunner::default());
    scheduler(&f, runner.clone()).run_pass(10).unwrap();
    landed(&f, &id).await;
    let state = runner.state.lock().unwrap();
    assert_eq!(state.committed.len(), 2);
    assert_eq!(state.bodies["up-1"], b"photo");
    assert_eq!(state.bodies["up-2"], b"second photo");
    let sends = runner.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(
        sends[0]["content"],
        json!([{"type":"upload","upload_id":"up-1"},{"type":"upload","upload_id":"up-2"}])
    );
    assert!(!sends[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("wasn't delivered"));
    assert!(sends[0].get("_core_media").is_none());
}

#[tokio::test]
async fn runner_head_photos_upload_in_order_and_resume_after_crash_without_reappending() {
    for gone in [false, true] {
        let f = Fixture::new();
        adopt_runner_head(&f, "opencode");
        let bytes = vec![42; CHUNK_MAX + 17];
        let id = photo(&f, &bytes);
        let runner = Arc::new(PhotoRunner::default());
        runner.crash.store(true, Ordering::SeqCst);
        scheduler(&f, runner.clone()).run_pass(10).unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            runner.appended.notified(),
        )
        .await
        .unwrap();
        let attempts = f.store.inbox_recover_attempts(11).unwrap();
        assert_eq!(attempts.len(), 1);
        assert_eq!(
            attempts[0].wire_request.as_ref().unwrap()["_core_media"]["uploads"]["0"],
            "up-1"
        );
        if gone {
            runner.state.lock().unwrap().bodies.clear();
        }
        let resumed = RunnerHeadAdapter::new(f.store.clone(), runner.clone());
        resumed.send(&attempts[0]);
        tokio::time::timeout(std::time::Duration::from_secs(5), runner.sent.notified())
            .await
            .unwrap();
        landed(&f, &id).await;
        let s = runner.state.lock().unwrap();
        let uploads = s
            .calls
            .iter()
            .filter(|(method, _)| method == ops::SESSION_UPLOAD_BEGIN)
            .count();
        assert_eq!(uploads, if gone { 3 } else { 2 });
        assert!(s
            .calls
            .iter()
            .any(|(method, _)| method == ops::SESSION_UPLOAD_STATUS));
        let chosen = if gone { "up-2" } else { "up-1" };
        assert_eq!(s.bodies[chosen], bytes);
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        let second = if gone { "up-3" } else { "up-2" };
        assert_eq!(
            sends[0]["content"],
            json!([{"type":"upload","upload_id":chosen},{"type":"upload","upload_id":second}])
        );
        assert_eq!(sends[0]["send_id"], attempts[0].send_id);
        assert!(sends[0]["prompt"]
            .as_str()
            .unwrap()
            .contains("Photo 1 of 2, attached to the user's answer on ask-photos."));
        assert!(sends[0].get("_core_media").is_none());
    }
}

#[tokio::test]
async fn runner_head_photos_model_refusal_sends_text_once_under_a_new_send_id() {
    for code in [
        cortexkit_role_llm_runner::errors::MEDIA_UNSUPPORTED,
        cortexkit_role_llm_runner::errors::MEDIA_TOO_LARGE,
    ] {
        let f = Fixture::new();
        adopt_runner_head(&f, "opencode");
        let id = photo(&f, b"photo");
        let runner = Arc::new(PhotoRunner::default());
        *runner.refuse.lock().unwrap() = Some(code);
        let scheduler = scheduler(&f, runner.clone());
        scheduler.run_pass(10).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), runner.sent.notified())
            .await
            .unwrap();
        landed(&f, &id).await;
        scheduler.run_pass(20).unwrap();
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 2);
        assert!(sends[0].get("content").is_some());
        assert!(sends[1].get("content").is_none());
        assert_ne!(sends[0]["send_id"], sends[1]["send_id"]);
        assert!(sends[1]["prompt"].as_str().unwrap().contains(&format!(
            "Photo 1 of 2 couldn't be shown to this model: {code}."
        )));
        assert_eq!(sends[0]["model"], sends[1]["model"]);
    }
}

#[tokio::test]
async fn runner_head_photos_pi_recorded_upload_and_resume() {
    for resume in [false, true] {
        let f = Fixture::new();
        adopt_runner_head(&f, "pi");
        let id = pi_photo(&f);
        let runner = Arc::new(PhotoRunner {
            describe: pi_body("role-describe"),
            recorded_pi: true,
            ..Default::default()
        });
        assert!(runner.supports_attachments("pi").await.unwrap());
        runner.crash.store(resume, Ordering::SeqCst);
        scheduler(&f, runner.clone()).run_pass(10).unwrap();
        if resume {
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                runner.appended.notified(),
            )
            .await
            .unwrap();
            let attempts = f.store.inbox_recover_attempts(11).unwrap();
            assert_eq!(attempts.len(), 1);
            RunnerHeadAdapter::new(f.store.clone(), runner.clone()).send(&attempts[0]);
        }
        landed(&f, &id).await;
        let state = runner.state.lock().unwrap();
        let calls: Vec<&str> = state
            .calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect();
        let mut expected = vec![ops::SESSION_UPLOAD_BEGIN, ops::SESSION_UPLOAD_APPEND];
        if resume {
            expected.push(ops::SESSION_UPLOAD_STATUS);
        }
        expected.push(ops::SESSION_UPLOAD_COMMIT);
        assert_eq!(calls, expected);
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(
            sends[0]["content"],
            json!([{"type":"upload","upload_id": pi_body("upload-begin")["upload_id"]}])
        );
        assert!(sends[0]["prompt"]
            .as_str()
            .unwrap()
            .contains("photo-answer"));
        assert!(sends[0]["prompt"]
            .as_str()
            .unwrap()
            .contains("Photo 1 of 1, attached"));
    }
}

#[tokio::test]
async fn runner_head_photos_pi_upload_begin_refusals_fall_back() {
    for code in ["media_unsupported", "invalid_params"] {
        let f = Fixture::new();
        adopt_runner_head(&f, "pi");
        let id = pi_photo(&f);
        let runner = Arc::new(PhotoRunner {
            describe: pi_body("role-describe"),
            ..Default::default()
        });
        *runner.upload_refuse.lock().unwrap() = Some((ops::SESSION_UPLOAD_BEGIN, code));
        scheduler(&f, runner.clone()).run_pass(10).unwrap();
        landed(&f, &id).await;
        let state = runner.state.lock().unwrap();
        assert_eq!(state.calls.len(), 1);
        let sends = runner.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert!(sends[0].get("content").is_none());
        let prompt = sends[0]["prompt"].as_str().unwrap();
        assert!(prompt.contains("photo-answer"));
        let note = if code == "invalid_params" {
            "Photo 1 of 1 wasn't delivered: this agent's host can't receive files yet."
        } else {
            "Photo 1 of 1 couldn't be shown to this model: media_unsupported."
        };
        assert!(prompt.contains(note), "{prompt}");
    }
}
