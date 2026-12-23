use crate::inbox::runner_head::{final_refusal, verdict, Verdict};
use crate::llm_runner_consumer::{
    contract_read_reply, decode_send_reply_envelope, full_message, is_permanent_send_refusal,
    mapped_module_error, parse_envelope, read_snapshot_from_wire_value, LlmRunnerConsumer,
    LlmRunnerSendResponse, RawCallTransport, OP_SESSION_READ, OP_SESSION_SEND,
};
use cortexkit_role_llm_runner::{capabilities, delivery_order, describe::check_describe};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../../test-vectors/broca-notice-keep-1122/",
            $name
        ))
    };
}

const ROOT: &str = "/work/repo";
const SEND: &[u8] = sample!("keep-send.json");
const DESCRIBE: &[u8] = sample!("role-describe.json");
const READ: &[u8] = sample!("keep-read.json");
const DEFAULT_READ: &[u8] = sample!("keep-default-read.json");
const WORDS: &str = "the person's words";
const USER_MID: &str = "g0624da2af1cb59fa.7";

struct CapturedReply {
    method: &'static str,
    reply: &'static [u8],
    read_display_facts: bool,
}

impl RawCallTransport for CapturedReply {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        bytes: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            if self.method == OP_SESSION_READ && request["method"] == "role.describe" {
                return Ok(if self.read_display_facts {
                    DESCRIBE.to_vec()
                } else {
                    br#"{"result":{"majors":[{"version":"llm-runner/v1"}],"capabilities":[]}}"#
                        .to_vec()
                });
            }
            assert_eq!(request["method"], self.method);
            if self.method == OP_SESSION_READ {
                if request["params"]["include_display_facts"] == true {
                    assert!(self.read_display_facts);
                    return Ok(READ.to_vec());
                }
                assert!(request["params"].get("include_display_facts").is_none());
            }
            Ok(self.reply.to_vec())
        })
    }
}

fn consumer(method: &'static str, reply: &'static [u8]) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReply {
        method,
        reply,
        read_display_facts: false,
    }))
}

pub(crate) fn captured_read_consumer(read_display_facts: bool) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReply {
        method: OP_SESSION_READ,
        reply: DEFAULT_READ,
        read_display_facts,
    }))
}

#[test]
fn broca_notice_keep_send_reply_is_admitted_without_a_delivery_receipt() {
    let raw = parse_envelope(OP_SESSION_SEND, SEND).unwrap();
    assert_eq!(verdict(&Ok(raw)), Verdict::Landed);
    let reply = decode_send_reply_envelope(OP_SESSION_SEND, SEND).unwrap();
    assert_eq!(
        reply.response,
        LlmRunnerSendResponse::Active {
            run_id: "run-sid-Example0000000000003e8".into(),
        }
    );
    assert!(reply.delivered.is_none());
    assert_eq!(
        crate::inbox::broca::reply_verdict(&reply),
        crate::inbox::broca::BrocaVerdict::InCustody
    );
}

fn assert_send_refusal(bytes: &[u8], code: &str, field: &str) {
    let body: ErrorBody = serde_json::from_slice(bytes).unwrap();
    assert_eq!(body.code, code);
    assert_eq!(body.detail, Some(json!({"field":field})));
    let reply = Err(body.clone());
    assert_eq!(
        verdict(&reply),
        Verdict::Refused(format!("{code}: {}", body.message))
    );
    assert_eq!(final_refusal(&reply), Some(&body));
    assert!(is_permanent_send_refusal(&mapped_module_error(
        OP_SESSION_SEND,
        body.clone()
    )));
    assert_eq!(crate::message_marks::refused_field(&body), None);
}

#[test]
fn broca_notice_keep_refused_keep_is_final_not_a_message_marks_retry() {
    assert_send_refusal(sample!("keep-refused-keep.json"), "invalid_params", "keep");
}

#[test]
fn broca_notice_keep_refused_delivery_is_final_not_a_message_marks_retry() {
    assert_send_refusal(
        sample!("keep-refused-delivery.json"),
        "invalid_params",
        "delivery",
    );
}

#[test]
fn broca_notice_keep_reuse_is_final_not_a_message_marks_retry() {
    assert_send_refusal(sample!("keep-reuse.json"), "send_id_reuse", "keep");
}

#[tokio::test]
async fn broca_notice_keep_role_description_declares_the_capability() {
    let core = consumer("role.describe", DESCRIBE);
    let describe = core.read_role_description().await.unwrap();
    let groups = describe["capabilities"].as_array().unwrap();
    assert!(groups.windows(2).any(|pair| pair
        == [
            json!(capabilities::NOTICE_WITH_SPEAKS_FOR),
            json!(capabilities::NOTICE_KEEP),
        ]));
    assert!(crate::runner_head::declares_group(
        &describe,
        capabilities::NOTICE_KEEP
    ));
    assert!(
        core.mode3_feature_advertised(capabilities::NOTICE_KEEP)
            .await
    );
    assert!(check_describe(&describe)
        .unwrap()
        .declares(capabilities::NOTICE_KEEP));
}

#[test]
fn broca_notice_keep_plan_validation_and_send_delivery_are_separate_checks() {
    use cortexkit_role_llm_runner::send::SendRequest;

    let describe: Value = parse_envelope("role.describe", DESCRIBE).unwrap();
    let groups: Vec<String> = serde_json::from_value(describe["capabilities"].clone()).unwrap();
    let plan = json!({"senders":[delivery_order::PlanSender::new("core")]});
    assert_eq!(
        delivery_order::check_plan(plan.as_object().unwrap(), &groups),
        Ok(())
    );
    let wire = crate::runner_head::core_send_request(
        json!({"send_id":"kept-words", "prompt":WORDS, "_core_inbox_delivery":"r", "_core_inbox_keep":true}),
        &describe,
    );
    assert_eq!(wire["notice"], true);
    assert_eq!(wire["keep"], true);
    assert_eq!(wire["delivery"], json!(["steer", "idle_start"]));
    let checked: SendRequest = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(
        checked.check_notice_keep(true, Some("core"), "core"),
        Ok(true)
    );
    assert_eq!(
        checked.check_notice_keep(true, Some("core"), "other"),
        Err("keep")
    );
    let mut invalid = wire;
    invalid["delivery"] = json!(["tool_result", "idle_start"]);
    let checked: SendRequest = serde_json::from_value(invalid).unwrap();
    let refusal: ErrorBody = serde_json::from_slice(sample!("keep-refused-delivery.json")).unwrap();
    assert_eq!(
        checked.check_notice_keep(true, Some("core"), "core"),
        Err(refusal.detail.as_ref().unwrap()["field"].as_str().unwrap())
    );
}

#[test]
fn broca_notice_keep_runner_without_steer_projects_idle_start() {
    use cortexkit_role_llm_runner::send::SendRequest;

    let mut describe: Value = parse_envelope("role.describe", DESCRIBE).unwrap();
    describe["delivery_order_modes"]
        .as_array_mut()
        .unwrap()
        .retain(|mode| mode != "steer");
    let wire = crate::runner_head::core_send_request(
        json!({"send_id":"kept-words", "prompt":WORDS, "_core_inbox_delivery":"r", "_core_inbox_keep":true}),
        &describe,
    );
    assert_eq!(wire["delivery"], json!(["idle_start"]));
    let checked: SendRequest = serde_json::from_value(wire).unwrap();
    assert_eq!(
        checked.check_notice_keep(true, Some("core"), "core"),
        Ok(true)
    );
}

#[test]
fn broca_notice_keep_read_facts_stay_notices_in_transcript_and_quote_projections() {
    use cortexkit_role_llm_runner::read::ReadPage;

    let raw: Value = parse_envelope(OP_SESSION_READ, READ).unwrap();
    let typed: ReadPage = serde_json::from_value(raw.clone()).unwrap();
    for (index, entry) in typed.messages.iter().enumerate() {
        assert_eq!((entry.notice, entry.keep), (index < 2, index < 2));
        assert_eq!(
            raw["messages"][index].get("keep"),
            (index < 2).then_some(&Value::Bool(true))
        );
    }
    let page = contract_read_reply(raw.clone()).unwrap();
    let full = full_message::message_page(&page.messages, 2).unwrap();
    let transcript = crate::manager_runtime::runner_transcript_page(page);
    let snapshot = read_snapshot_from_wire_value(raw).unwrap();
    assert!(snapshot.messages[1].notice);
    assert!(!snapshot.messages[2].notice);
    assert_eq!(transcript["messages"][1]["messageId"], USER_MID);
    assert_eq!(transcript["messages"][1]["role"], "user");
    assert_eq!(transcript["messages"][1]["notice"], true);
    assert_eq!(transcript["messages"][1]["text"], WORDS);
    assert!(transcript["messages"][2].get("notice").is_none());
    assert_eq!(full["messages"][0]["role"], "user");
    assert_eq!(full["messages"][0]["notice"], true);
    assert_eq!(
        full["messages"][0]["parts"],
        json!([{"type":"text", "text":WORDS}])
    );
}

#[tokio::test]
async fn broca_notice_keep_attest_does_not_treat_kept_text_as_a_typed_message() {
    use crate::attestation::{resolve_user_message, TagReadPort, TagReadReply, TagReadRequest};
    use cortexkit_role_llm_runner::read::{ReadMessage, ReadPage};

    struct Port {
        entry: ReadMessage,
        description: Value,
        plan: Value,
    }

    #[async_trait::async_trait]
    impl TagReadPort for Port {
        fn description(&self) -> &Value {
            &self.description
        }

        fn plan(&self) -> &Value {
            &self.plan
        }

        async fn read_tag(&self, request: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
            assert_eq!(request.tag, 7);
            assert_eq!(request.call_key, "sample-call");
            Ok(TagReadReply::new(self.entry.clone(), 0))
        }
    }

    let page: ReadPage = parse_envelope(OP_SESSION_READ, READ).unwrap();
    let mut port = Port {
        entry: page.messages[1].clone(),
        description: parse_envelope("role.describe", DESCRIBE).unwrap(),
        plan: json!({"senders":[{"module":"phone", "person":true}]}),
    };
    assert!(port.entry.notice && port.entry.keep);
    assert!(matches!(
        resolve_user_message(7, Some("sample-call"), Some(&port)).await,
        Err(body) if body.code == "attest_not_person_message"
    ));

    // Even a sender trusted to carry typed messages may not attest a notice.
    port.plan["senders"][0]["module"] = json!("prefrontal-core");
    assert!(matches!(
        resolve_user_message(7, Some("sample-call"), Some(&port)).await,
        Err(body) if body.code == "attest_marked_message"
    ));
}

#[tokio::test]
async fn broca_notice_keep_default_read_negotiates_display_facts() {
    let root = Path::new(ROOT);
    let raw: Value = parse_envelope(OP_SESSION_READ, DEFAULT_READ).unwrap();
    let marked: Value = parse_envelope(OP_SESSION_READ, READ).unwrap();
    assert_eq!(raw["history_version"], marked["history_version"]);
    for (index, row) in raw["messages"].as_array().unwrap().iter().enumerate() {
        assert_eq!(row["message"], marked["messages"][index]["message"]);
        assert!(row.get("notice").is_none());
        assert!(row.get("keep").is_none());
    }
    let scope = subc_client_rs::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        "notice-keep",
        Some(1),
    );
    for advertised in [false, true] {
        let core = captured_read_consumer(advertised);
        let page = core.read_page(root, "sample", None, 100).await.unwrap();
        let scoped = core
            .read_page_in(root, "sample", Some(2), 1, Some(&scope))
            .await
            .unwrap();
        let full = full_message::broca_message(&core, root, "sample", 2)
            .await
            .unwrap();
        assert_eq!(page.history_version, Some(1));
        assert_eq!(page.messages[1].notice, advertised);
        assert_eq!(scoped.messages[1].notice, advertised);
        let transcript = crate::manager_runtime::runner_transcript_page(page);
        let expected = advertised.then_some(&Value::Bool(true));
        assert_eq!(transcript["messages"][1]["messageId"], USER_MID);
        assert_eq!(transcript["messages"][1]["role"], "user");
        assert_eq!(transcript["messages"][1]["text"], WORDS);
        assert_eq!(transcript["messages"][1].get("notice"), expected);
        assert_eq!(full["messages"][0].get("notice"), expected);
    }
}

#[tokio::test]
async fn broca_notice_keep_raw_history_preserves_notice_and_keep() {
    use cortexkit_role_llm_runner::history::HistoryEntry;

    let bytes = sample!("keep-history-raw.json");
    let page: Value = consumer("session.history", bytes)
        .call_typed(
            Path::new(ROOT),
            "sample",
            "session.history",
            json!({"form":"raw"}),
        )
        .await
        .unwrap();
    let entries: Vec<HistoryEntry> = serde_json::from_value(page["messages"].clone()).unwrap();
    let user = &entries[1];
    assert_eq!(user.mid, USER_MID);
    assert_eq!(user.role.as_deref(), Some("user"));
    assert!(user.notice && user.keep);
    assert_eq!(user.message["content"][0]["text"], WORDS);
    assert!(page["messages"][2].get("keep").is_none());
}

#[tokio::test]
async fn broca_notice_keep_display_history_preserves_marks_and_reports_no_tool_results() {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
    use cortexkit_role_llm_runner::display::DisplayRow;

    struct Port(LlmRunnerConsumer);

    #[async_trait::async_trait]
    impl RunnerHeadPort for Port {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, "session.history");
            assert_eq!(params["form"], "display");
            Ok(self
                .0
                .call_typed(Path::new(ROOT), "sample", method, params)
                .await
                .unwrap())
        }
    }

    let bytes = sample!("keep-history-display.json");
    let port = Port(consumer("session.history", bytes));
    let page = port
        .call("session.history", json!({"form":"display"}))
        .await
        .unwrap();
    let user: DisplayRow = serde_json::from_value(page["messages"][1]["row"].clone()).unwrap();
    assert_eq!(page["messages"][1]["mid"], USER_MID);
    assert!(user.notice && user.keep);
    assert_eq!(page["messages"][1]["row"]["text"], WORDS);
    assert!(page["messages"][2]["row"].get("keep").is_none());
    let scan = RunnerSource {
        session_id: "sample".into(),
        source_key: "runner:sample".into(),
        port: &port,
        max_bytes: 64 * 1024,
    }
    .scan(json!({"next_ordinal":1}), 8)
    .await
    .unwrap();
    assert!(scan.rows.is_empty());
    assert_eq!(scan.cursor["next_ordinal"], 4);
}

fn assert_compaction_entry(bytes: &[u8], keep: bool) {
    use cortexkit_role_compaction::read::{entry_digest, Entry, Role};

    let raw: Value = serde_json::from_slice(bytes).unwrap();
    let entry: Entry = serde_json::from_slice(bytes).unwrap();
    let notice = entry.notice.as_ref().unwrap();
    assert_eq!(entry.role, Role::User);
    assert_eq!(entry.mid, "m0");
    assert_eq!(notice.sender, "core");
    assert_eq!(notice.keep, keep);
    assert_eq!(
        entry.digest,
        entry_digest(entry.role.clone(), Some(notice), &entry.parts)
    );
    assert_eq!(serde_json::to_value(entry).unwrap(), raw);
}

#[test]
fn broca_notice_keep_compaction_entry_carries_retention_in_its_digest() {
    assert_compaction_entry(sample!("entry-kept-notice.json"), true);
    use cortexkit_role_compaction::read::{entry_digest, Entry};
    let entry: Entry = serde_json::from_slice(sample!("entry-kept-notice.json")).unwrap();
    let mut origin = entry.notice.unwrap();
    origin.keep = false;
    assert_ne!(
        entry.digest,
        entry_digest(entry.role, Some(&origin), &entry.parts)
    );
}

#[test]
fn broca_notice_keep_compaction_entry_without_retention_uses_old_shape() {
    assert_compaction_entry(sample!("entry-notice.json"), false);
}

#[test]
fn tool_result_cut_v1_decodes_with_the_compaction_contract_entry_type() {
    use cortexkit_role_compaction::read::Entry;

    for (bytes, status) in [
        (include_bytes!("../../../../../test-vectors/broca-reader-checks/tool-result-cut-v1/cut-on.session-entries.json").as_slice(), "completed"),
        (include_bytes!("../../../../../test-vectors/broca-reader-checks/tool-result-cut-v1/cut-off.session-entries.json").as_slice(), "error"),
    ] {
        let page: Value = serde_json::from_slice(bytes).unwrap();
        let entries: Vec<Entry> = serde_json::from_value(page["entries"].clone()).unwrap();
        assert_eq!(entries.len(), 4, "{status}");
        let part = &serde_json::to_value(&entries[1]).unwrap()["parts"][0];
        assert_eq!(part["call_id"], "cut-fixture", "{status}");
        assert_eq!(part["status"], status, "{status}");
        let output = part["output"].as_str().unwrap();
        assert_eq!(Some(output), page["entries"][1]["parts"][0]["output"].as_str(), "{status}");
    }
}
