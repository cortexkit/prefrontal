use super::*;
use crate::knowhow::fill::{BatchError, FillProvider};
use std::sync::Mutex;
use subc_protocol::ErrorBody;
use tracing::instrument::WithSubscriber;

macro_rules! sample {
    ($kind:literal, $name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/synapse-knowhow-ranking-2ca7525f/",
            $kind,
            "/",
            $name,
            ".json"
        ))
    };
}

macro_rules! embed_result_sample {
    ($path:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/synapse-embed-result-v1/",
            $path
        ))
    };
}

macro_rules! inline_budget_sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/synapse-inline-budget-6d8ee77f/",
            $name
        ))
    };
}

const MODELS: &[u8] = sample!("replies", "models-list");
const MARKED_MODELS: &[u8] = include_bytes!("testdata/models-list-marked.json");
const DEFAULT_V1_BOTH: &[u8] =
    include_bytes!("testdata/models-list-default-v1/both-tasks-marked.json");
const DEFAULT_V1_ONE_PAIR: &[u8] =
    include_bytes!("testdata/models-list-default-v1/one-pair-installed.json");
const DEFAULT_V1_NOTHING: &[u8] =
    include_bytes!("testdata/models-list-default-v1/nothing-installed.json");
const DEFAULT_V1_MANIFEST: &[u8] = include_bytes!("testdata/models-list-default-v1/SHA256SUMS");
const QUERY: &str = "how do I start a spec campaign";

#[test]
fn inline_budget_samples_match_the_capture_checksums() {
    use sha2::{Digest, Sha256};

    let manifest = inline_budget_sample!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "c9db8ef989d2f26dd625075f69e755f052bfbcefd46373cc89767cd1e7b567a7"
    );
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/synapse-inline-budget-6d8ee77f");
    for line in std::str::from_utf8(manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest, "{name}");
    }
}

/// Decode a `models-list-default-v1` capture through the real `ModelsList`
/// decoder. The captures wrap the handler reply in a request/response envelope,
/// so only the response carries the `models.list` result.
fn decode_default_v1(sample: &[u8]) -> ModelsList {
    let envelope: Value = serde_json::from_slice(sample).unwrap();
    let response = serde_json::to_vec(&envelope["response"]).unwrap();
    wire::decode_result::<ModelsList>(&response).unwrap()
}

#[test]
fn default_v1_samples_match_the_capture_checksums() {
    use sha2::{Digest, Sha256};

    assert_eq!(
        format!("{:x}", Sha256::digest(DEFAULT_V1_MANIFEST)),
        "b9482e16bc04ee17fb8ea49575d95862e3c945fdfc3106361c2041e57ec5108e"
    );
    let mut digests = std::collections::HashMap::new();
    for line in std::str::from_utf8(DEFAULT_V1_MANIFEST).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        digests.insert(name.to_owned(), digest.to_owned());
    }
    for (bytes, name) in [
        (DEFAULT_V1_BOTH, "./both-tasks-marked.json"),
        (DEFAULT_V1_ONE_PAIR, "./one-pair-installed.json"),
        (DEFAULT_V1_NOTHING, "./nothing-installed.json"),
    ] {
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            digests[name],
            "{name}"
        );
    }
}

#[test]
fn default_v1_both_tasks_marked_selects_the_marked_lanes() {
    let models = decode_default_v1(DEFAULT_V1_BOTH);
    assert_eq!(models.table_epoch, 2);
    let selected = models.select().unwrap();
    assert_eq!(selected.embedding.id, "qwen3-embedding-0.6b-metal");
    assert_eq!(
        selected.rerank.unwrap().id,
        "gte-reranker-modernbert-base-metal"
    );
}

#[test]
fn default_v1_one_pair_installed_selects_the_gte_pair() {
    let models = decode_default_v1(DEFAULT_V1_ONE_PAIR);
    let selected = models.select().unwrap();
    assert_eq!(selected.embedding.id, "gte-modernbert-base-metal");
    assert_eq!(
        selected.rerank.unwrap().id,
        "gte-reranker-modernbert-base-metal"
    );
}

#[test]
fn default_v1_nothing_installed_selects_no_lane() {
    let models = decode_default_v1(DEFAULT_V1_NOTHING);
    assert!(models.models.is_empty());
    assert!(models.select().is_none());
}

struct Fixture {
    request: Value,
    reply: Result<Vec<u8>, ErrorBody>,
}

impl SynapseTransport for Fixture {
    fn request(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        Box::pin(async move {
            assert_eq!(value(&body), self.request);
            self.reply.clone().map_err(CallError::Module)
        })
    }
}

fn value(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn client(request: Value, reply: &[u8]) -> SynapseClient {
    SynapseClient::new(Arc::new(Fixture {
        request,
        reply: Ok(reply.to_vec()),
    }))
}

fn settings() -> SynapseSettings {
    wire::decode_result::<ModelsList>(MODELS)
        .unwrap()
        .select()
        .unwrap()
}

fn captured_embedding_settings(request: &Value) -> SynapseSettings {
    let models = wire::decode_result::<ModelsList>(MODELS).unwrap();
    let mut settings = models.select().unwrap();
    // The historical embedding captures use the Neural Engine. The listing predates
    // task defaults, so replay that identity instead of the legacy Metal selection.
    let row = models
        .models
        .iter()
        .find(|row| request["params"]["model"] == row.model_id)
        .unwrap();
    settings.embedding.id = row.model_id.clone();
    settings.embedding.fingerprint = row.fingerprints[0].clone();
    settings
}

#[tokio::test]
async fn a_prepared_whole_skill_uses_the_synapse_lane_limit_and_wire_text() {
    use crate::knowhow::pieces::cut_at_input_limit;

    let mut settings = settings();
    settings.embedding.max_input_tokens = std::num::NonZeroUsize::new(4).unwrap();
    let text = cut_at_input_limit(
        "Title\nAbout\né and the rest of the skill",
        settings.embedding.max_input_tokens,
    );
    let wire = json!({"method": "embed.batch", "params": {
        "model": settings.embedding.id,
        "items": [{"id": "chapter", "text": "Title\nAbout\n"}]
    }});
    let result = client(wire, sample!("replies", "embed-batch"))
        .embed_batch(
            &settings,
            &[EmbedItem {
                id: "chapter",
                text,
            }],
        )
        .await;
    assert!(matches!(result, Err(SynapseError::Refused(_))));
}

#[test]
fn synapse_correction_uses_measured_overage_and_a_utf8_boundary() {
    let refusal = SequenceTooLong {
        item_id: Some("piece"),
        max_tokens: 8,
        tokens: 10,
    };
    assert_eq!(refusal.shorter_text("0123456789"), Some("0123456"));
    assert_eq!(refusal.shorter_text("012345é89"), Some("012345"));
    assert_eq!(refusal.shorter_text("x"), None);
    assert_eq!(
        SequenceTooLong {
            tokens: 0,
            ..refusal
        }
        .shorter_text("text"),
        None
    );
}

#[tokio::test]
async fn unmarked_models_list_reads_epoch_and_admission_and_uses_legacy_ids() {
    let request = value(sample!("requests", "models-list"));
    let models = client(request.clone(), MODELS).models_list().await.unwrap();
    assert_eq!(models.table_epoch, 2);

    let ane = &models.models[1];
    assert_eq!(ane.model_id, "qwen3-embedding-0.6b-ane");
    assert_eq!(ane.serving_admission.as_deref(), Some("enabled"));
    assert_eq!(ane.self_check.as_ref().unwrap().state, "passed");
    assert_eq!(ane.state, "ready");
    assert_eq!(
        ane.fingerprints,
        ["5f7ac7cdbf63e71f04405b2130b2bde8eb7b307e5d929419bcd747b129806a6b"]
    );

    let selected = models.select().unwrap();
    assert_eq!(selected.embedding.id, "qwen3-embedding-0.6b-metal");
    assert_eq!(selected.embedding.max_input_tokens.get(), 8192);
    assert_eq!(
        selected.rerank.unwrap().id,
        "gte-reranker-modernbert-base-metal"
    );

    let mut changed = value(MODELS);
    changed["result"]["models"][1]["serving_admission"] = json!("disabled");
    let models = client(request, &serde_json::to_vec(&changed).unwrap())
        .models_list()
        .await
        .unwrap();
    assert_eq!(models.models[2].state, "unloaded");
    assert_eq!(
        models.select().unwrap().embedding.id,
        "qwen3-embedding-0.6b-metal"
    );
}

#[tokio::test]
async fn models_list_marks_override_legacy_ids_and_preserve_both_lane_budgets() {
    let request = value(sample!("requests", "models-list"));
    let selected = client(request, MARKED_MODELS)
        .models_list()
        .await
        .unwrap()
        .select()
        .unwrap();
    let rerank = selected.rerank.unwrap();
    for (lane, id, fingerprint, input, items, tokens) in [
        (
            selected.embedding,
            "gte-embedding-modernbert-base-metal",
            "gte-embed-fingerprint",
            1024,
            1,
            1024,
        ),
        (
            rerank,
            "qwen3-reranker-0.6b-metal",
            "qwen-rerank-fingerprint",
            2048,
            3,
            512,
        ),
    ] {
        assert_eq!(lane.id, id);
        assert_eq!(lane.fingerprint, fingerprint);
        assert_eq!(lane.max_input_tokens.get(), input);
        assert_eq!(lane.inline_budget.max_items.get(), items);
        assert_eq!(lane.inline_budget.max_tokens.get(), tokens);
    }
}

fn select_models(reply: &Value) -> Option<SynapseSettings> {
    wire::decode_result::<ModelsList>(&serde_json::to_vec(reply).unwrap())
        .unwrap()
        .select()
}

#[test]
fn models_list_ignores_unknown_marks_and_falls_back_per_task() {
    let mut reply = value(MARKED_MODELS);
    for mark in [json!("future_task"), json!(false), json!({"task": "embed"})] {
        reply["result"]["models"][2]["default_for_task"] = mark;
        let selected = select_models(&reply).unwrap();
        assert_eq!(selected.embedding.id, "qwen3-embedding-0.6b-metal");
        assert_eq!(selected.rerank.unwrap().id, "qwen3-reranker-0.6b-metal");
    }
}

#[test]
fn models_list_honors_a_mark_on_the_neural_engine_lane() {
    let mut reply = value(MARKED_MODELS);
    reply["result"]["models"][2]
        .as_object_mut()
        .unwrap()
        .remove("default_for_task");
    reply["result"]["models"][4]["default_for_task"] = json!("embed");
    let selected = select_models(&reply).unwrap();
    assert_eq!(selected.embedding.id, "qwen3-embedding-0.6b-ane");
    assert_eq!(selected.embedding.fingerprint, "ane-fingerprint");
}

#[test]
fn models_list_can_select_a_gte_only_installation_but_not_an_empty_one() {
    let mut reply = value(MARKED_MODELS);
    let rows = reply["result"]["models"].as_array_mut().unwrap();
    rows[1]["default_for_task"] = json!("rerank");
    rows.retain(|row| row["model_id"].as_str().unwrap().starts_with("gte-"));
    let selected = select_models(&reply).unwrap();
    assert_eq!(selected.embedding.id, "gte-embedding-modernbert-base-metal");
    assert_eq!(
        selected.rerank.unwrap().id,
        "gte-reranker-modernbert-base-metal"
    );

    reply["result"]["models"] = json!([]);
    assert!(select_models(&reply).is_none());
}

#[test]
fn models_list_does_not_replace_an_unusable_default_with_a_legacy_id() {
    let mut reply = value(MARKED_MODELS);
    reply["result"]["models"][2]
        .as_object_mut()
        .unwrap()
        .remove("max_tokens");
    assert!(select_models(&reply).is_none());
}

#[test]
fn models_list_reads_inline_budgets_from_the_capture() {
    let models =
        wire::decode_result::<ModelsList>(inline_budget_sample!("models-list.json")).unwrap();
    assert_eq!(models.models.len(), 3);
    for row in &models.models {
        let budget = row.inline_budget.unwrap();
        assert_eq!(
            (budget.max_items.get(), budget.max_tokens.get()),
            (64, 8_192)
        );
    }
}

#[test]
fn models_list_defaults_inline_budgets_when_older_rows_omit_them() {
    let models = wire::decode_result::<ModelsList>(MODELS).unwrap();
    assert!(models.models.iter().all(|row| row.inline_budget.is_none()));
    let selected = models.select().unwrap();
    for lane in [selected.embedding, selected.rerank.unwrap()] {
        let budget = lane.inline_budget;
        assert_eq!(
            (budget.max_items.get(), budget.max_tokens.get()),
            (64, 8_192)
        );
    }
}

#[tokio::test]
async fn embed_query_pins_the_approved_instruction_and_decodes_the_captured_vector() {
    let mut expected = value(sample!("requests", "embed-query"));
    let bytes = sample!("replies", "embed-query");
    let historical: EmbedResult = client(expected.clone(), bytes)
        .call("embed.query", expected["params"].clone())
        .await
        .unwrap();
    let settings = captured_embedding_settings(&expected);
    let captured_text = expected["params"]["text"].as_str().unwrap();
    validate_embeddings(&historical, &settings, [("query", captured_text)]).unwrap();
    assert_eq!(historical.real_token_counts, [26]);

    let mut reply = value(bytes);
    let row = &mut reply["result"]["vectors"][0];

    // The captured request uses a shorter instruction. Reuse its response
    // shape and vector, changing only the text hashes in the mock reply.
    let text = "Instruct: Given a question about how to do a task in a software project, find the how-to guide that answers it\nQuery: how do I start a spec campaign";
    expected["params"]["text"] = json!(text);
    assert!(matches!(
        client(expected.clone(), bytes)
            .embed_query(&settings, QUERY)
            .await,
        Err(SynapseError::InvalidReply)
    ));
    let hash = sha256_hex(text.as_bytes());
    row["submitted_sha256"] = json!(hash);
    row["content_sha256"] = json!(hash);
    let parsed = client(expected, &serde_json::to_vec(&reply).unwrap())
        .embed_query(&settings, QUERY)
        .await
        .unwrap();
    assert_eq!(parsed.dims.get(), 1024);
    assert_eq!(parsed.vectors[0].id, "query");
    assert_eq!(parsed.vectors[0].vector, historical.vectors[0].vector);
}

fn batch_items(request: &Value) -> Vec<EmbedItem<'_>> {
    request["params"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| EmbedItem {
            id: item["id"].as_str().unwrap(),
            text: item["text"].as_str().unwrap(),
        })
        .collect()
}

#[tokio::test]
async fn embed_batch_sends_plain_text_and_receives_vectors_keyed_by_id() {
    let request = value(sample!("requests", "embed-batch-ok"));
    let bytes = sample!("replies", "embed-batch-ok");
    let items = batch_items(&request);
    let settings = captured_embedding_settings(&request);
    let parsed = client(request.clone(), bytes)
        .embed_batch(&settings, &items)
        .await
        .unwrap();
    let ids: Vec<_> = parsed.vectors.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(
        ids,
        ["spec-campaigns", "turnstile-spin", "codemode-automation"]
    );
    assert_eq!(parsed.real_token_counts, [23, 15, 16]);
    assert_eq!(parsed.dims.get(), 1024);

    let mut reordered = items;
    reordered.reverse();
    let mut reordered_request = request.clone();
    reordered_request["params"]["items"]
        .as_array_mut()
        .unwrap()
        .reverse();
    client(reordered_request, bytes)
        .embed_batch(&settings, &reordered)
        .await
        .unwrap();

    let mut changed = value(bytes);
    changed["result"]["table_epoch"] = json!(3);
    assert!(matches!(
        client(request.clone(), &serde_json::to_vec(&changed).unwrap())
            .embed_batch(&settings, &batch_items(&request))
            .await,
        Err(SynapseError::IdentityChanged)
    ));
}

#[tokio::test]
async fn embed_batch_reads_the_result_refusal_not_a_channel_error() {
    let mut request = value(sample!("requests", "embed-batch"));
    let rows = request["params"]["items"].as_array_mut().unwrap();
    // The oversized item goes alone, but Synapse's named refusal still applies.
    drop(rows.drain(..3));
    let bytes = sample!("replies", "embed-batch");
    let items = batch_items(&request);
    let settings = captured_embedding_settings(&request);
    let SynapseError::Refused(refusal) = client(request.clone(), bytes)
        .embed_batch(&settings, &items)
        .await
        .unwrap_err()
    else {
        panic!("expected a typed Synapse refusal");
    };
    assert_eq!(refusal.code, "sequence_too_long");
    assert_eq!(refusal.class, RefusalClass::Permanent);
    assert_eq!(
        refusal.message,
        "composed input exceeds the catalog lane's context limit"
    );
    assert!(!refusal.safe_to_retry_same_request);
    assert_eq!(
        refusal.sequence_too_long(),
        Some(SequenceTooLong {
            item_id: Some("too-long"),
            max_tokens: 8192,
            tokens: 9002,
        })
    );

    let channel = SynapseClient::new(Arc::new(Fixture {
        request: request.clone(),
        reply: Err(ErrorBody {
            code: refusal.code.clone(),
            message: refusal.message.clone(),
            detail: None,
        }),
    }));
    assert!(matches!(
        channel.embed_batch(&settings, &items).await,
        Err(SynapseError::Channel(CallError::Module(_)))
    ));
}

struct InlineEcho {
    settings: SynapseSettings,
    requests: Mutex<Vec<Vec<String>>>,
}

impl SynapseTransport for InlineEcho {
    fn request(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        Box::pin(async move {
            let body = value(&body);
            assert_eq!(body["method"], "embed.batch");
            assert!(body["params"].get("request_key").is_none());
            let items = batch_items(&body);
            self.requests
                .lock()
                .unwrap()
                .push(items.iter().map(|item| item.id.to_owned()).collect());
            let vectors: Vec<_> = items.iter().map(|item| {
                let hash = sha256_hex(item.text.as_bytes());
                json!({"id": item.id, "vector": [1], "content_sha256": hash, "submitted_sha256": hash})
            }).collect();
            Ok(json!({"result": {
                "fingerprint": self.settings.embedding.fingerprint,
                "table_epoch": self.settings.table_epoch,
                "dims": 1,
                "vectors": vectors,
                "real_token_counts": vec![1; items.len()],
                "truncation_disclosures": vec![json!({"submitted_tokens": 1, "effective_tokens": 1, "truncated": false}); items.len()],
            }}).to_string().into_bytes())
        })
    }
}

async fn assert_inline_batches(
    settings: SynapseSettings,
    texts: &[&str],
    expected_sizes: &[usize],
) {
    let ids: Vec<_> = (0..texts.len()).map(|index| index.to_string()).collect();
    let items: Vec<_> = ids
        .iter()
        .zip(texts)
        .map(|(id, text)| EmbedItem { id, text })
        .collect();
    let echo = Arc::new(InlineEcho {
        settings,
        requests: Mutex::default(),
    });
    let result = SynapseClient::new(echo.clone())
        .embed_batch(&echo.settings, &items)
        .await
        .unwrap();
    let requests = echo.requests.lock().unwrap();
    assert_eq!(
        requests.iter().map(Vec::len).collect::<Vec<_>>(),
        expected_sizes
    );
    assert_eq!(
        requests.iter().flatten().collect::<Vec<_>>(),
        ids.iter().collect::<Vec<_>>()
    );
    assert!(result.vectors.iter().map(|row| &row.id).eq(&ids));
    assert_eq!(result.real_token_counts, vec![1; texts.len()]);
    assert_eq!(result.truncation_disclosures.len(), texts.len());
}

#[tokio::test]
async fn embed_batch_splits_at_the_inline_token_budget() {
    let text = "é".repeat(2048);
    assert_inline_batches(settings(), &[&text, &text, "short"], &[1, 2]).await;

    let exact = "é".repeat(2047);
    assert_inline_batches(settings(), &[&exact, &exact, "short"], &[2, 1]).await;
}

#[tokio::test]
async fn embed_batch_splits_sixty_five_short_items() {
    assert_inline_batches(settings(), &["short"; 65], &[64, 1]).await;
}

#[tokio::test]
async fn embed_batch_sends_an_oversized_item_alone() {
    let oversized = "x".repeat(8_193);
    assert_inline_batches(settings(), &["before", &oversized, "after"], &[1, 1, 1]).await;
}

#[tokio::test]
async fn embed_batch_splits_at_both_advertised_limits_of_the_selected_lane() {
    let mut reply = value(inline_budget_sample!("models-list.json"));
    reply["result"]["models"][2]["inline_budget"] = json!({"max_items": 2, "max_tokens": 20});
    let settings = wire::decode_result::<ModelsList>(&serde_json::to_vec(&reply).unwrap())
        .unwrap()
        .select()
        .unwrap();
    assert_inline_batches(
        settings,
        &["a", "b", "0123456789", "abcdefghij", "d"],
        &[2, 1, 2],
    )
    .await;
}

#[derive(Clone, Default)]
struct BatchLog(Arc<Mutex<Vec<(tracing::Level, String, String)>>>);

impl tracing::Subscriber for BatchLog {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        #[derive(Default)]
        struct Fields {
            code: String,
            message: String,
        }
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                match field.name() {
                    "code" => self.code = value.to_owned(),
                    "synapse_message" => self.message = value.to_owned(),
                    _ => (),
                }
            }
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), fields.code, fields.message));
    }
}

impl BatchLog {
    fn assert_warning(&self, code: &str, message: &str) {
        assert_eq!(
            *self.0.lock().unwrap(),
            [(tracing::Level::WARN, code.to_owned(), message.to_owned())]
        );
    }
}

#[tokio::test]
async fn metal_fill_dispatches_and_rejects_a_mismatched_fingerprint() {
    const METAL: &str = "qwen3-embedding-0.6b-metal";
    const FINGERPRINT: &str = "62b20d3a03d6e17a6022925dc3c5da4766bc89b1e11233d8c5c10d146871b37c";

    let settings = Arc::new(settings());
    assert_eq!(settings.embedding.id, METAL);
    assert_eq!(settings.embedding.fingerprint, FINGERPRINT);

    // Keep the captured texts, hashes and vector shape, but synthesize a Metal
    // reply so the fill test doesn't depend on a live Synapse or GPU.
    let mut request = value(sample!("requests", "embed-batch-ok"));
    request["params"]["model"] = json!(METAL);
    let mut reply = value(sample!("replies", "embed-batch-ok"));
    let items = request["params"]["items"].as_array_mut().unwrap();
    let rows = reply["result"]["vectors"].as_array_mut().unwrap();
    for (index, (item, row)) in items.iter_mut().zip(rows).enumerate() {
        item["id"] = json!(index.to_string());
        row["id"] = item["id"].clone();
    }
    let items = batch_items(&request);
    let inputs: Vec<_> = items.iter().map(|item| item.text).collect();
    let provider = |reply: &Value| FillProvider::Synapse {
        client: client(request.clone(), reply.to_string().as_bytes()),
        settings: settings.clone(),
    };
    let log = BatchLog::default();
    assert!(matches!(
        provider(&reply).embed(&inputs).with_subscriber(log.clone()).await,
        Err(BatchError::Provider(cause)) if cause == "identity_changed"
    ));
    log.assert_warning("identity_changed", "Synapse model identity changed");

    reply["result"]["fingerprint"] = json!(FINGERPRINT);
    let Ok(vectors) = provider(&reply).embed(&inputs).await else {
        panic!("the Metal fill must accept the matching identity");
    };
    assert_eq!(vectors.iter().map(Vec::len).collect::<Vec<_>>(), [1024; 3]);
}

#[tokio::test]
async fn embed_batch_logs_the_missing_key_channel_refusal_once() {
    let settings = settings();
    let request = json!({"method": "embed.batch", "params": {
        "model": settings.embedding.id, "items": [{"id": "piece", "text": "text"}],
    }});
    let error = serde_json::from_slice(embed_result_sample!(
        "local/prefrontal-job-missing-key.json"
    ))
    .unwrap();
    let client = SynapseClient::new(Arc::new(Fixture {
        request: request.clone(),
        reply: Err(error),
    }));
    let log = BatchLog::default();
    let failure = client
        .embed_batch(&settings, &batch_items(&request))
        .with_subscriber(log.clone())
        .await
        .unwrap_err();
    let SynapseError::Channel(CallError::Module(error)) = failure else {
        panic!("{failure:?}");
    };
    assert_eq!(error.code, "invalid_request");
    log.assert_warning(
        "invalid_request",
        "job-shaped embed.batch requires a non-empty request_key",
    );
}

#[tokio::test]
async fn embed_batch_logs_an_unexpected_job_reply_once() {
    let sample = value(embed_result_sample!("batch-job.json"));
    let mut request = sample["request"].clone();
    // The sample request took the durable path. Prefrontal never sends a request_key.
    request["params"]
        .as_object_mut()
        .unwrap()
        .remove("request_key");
    let mut settings = settings();
    settings.embedding.id = request["params"]["model"].as_str().unwrap().to_owned();
    let log = BatchLog::default();
    let failure = client(request.clone(), sample["response"].to_string().as_bytes())
        .embed_batch(&settings, &batch_items(&request))
        .with_subscriber(log.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(failure, SynapseError::UnexpectedJobReply { job_id } if job_id == "job-paged-sample")
    );
    log.assert_warning(
        "unexpected_job_reply",
        "Expected an inline embedding reply, not a job",
    );
}

#[tokio::test]
async fn rerank_reads_one_score_per_candidate_and_the_extra_query_token_count() {
    let request = value(sample!("requests", "rerank-score"));
    let bytes = sample!("replies", "rerank-score");
    let candidates: Vec<_> = request["params"]["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|candidate| candidate.as_str().unwrap())
        .collect();
    let settings = settings();
    let parsed = client(request.clone(), bytes)
        .rerank_score(&settings, QUERY, &candidates)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        parsed.scores,
        [0.97640187, 0.57779545, 0.6178755, 0.37052152, 0.62723976]
    );
    assert_eq!(parsed.real_token_counts, [7, 23, 19, 17, 15, 20]);

    let mut without_reranker = settings;
    without_reranker.rerank = None;
    assert!(client(Value::Null, b"")
        .rerank_score(&without_reranker, QUERY, &candidates)
        .await
        .unwrap()
        .is_none());
}

#[test]
fn rerank_capture_with_inline_budget_decodes_scores() {
    let reply: RerankResult =
        wire::decode_result(inline_budget_sample!("rerank-score-ok.json")).unwrap();
    assert_eq!(reply.scores, [0.88705945, 0.06272745]);
    assert_eq!(reply.real_token_counts, [6, 11, 4]);
}

#[test]
fn rerank_budget_refusal_captures_are_permanent_and_keep_their_details() {
    for (bytes, details, cause) in [
        (
            inline_budget_sample!("rerank-score-request-too-large-tokens.json").as_slice(),
            json!({"candidates": 5, "max_candidates": 64, "max_tokens": 8192, "tokens": 10050}),
            "request_too_large (candidates=5, max_candidates=64, max_tokens=8192, tokens=10050)",
        ),
        (
            inline_budget_sample!("rerank-score-request-too-large-candidates.json").as_slice(),
            json!({"candidates": 65, "max_candidates": 64, "max_tokens": 8192}),
            "request_too_large (candidates=65, max_candidates=64, max_tokens=8192)",
        ),
    ] {
        let error = wire::decode_result::<RerankResult>(bytes).unwrap_err();
        let SynapseError::Refused(refusal) = &error else {
            panic!("expected a refusal, got {error:?}");
        };
        assert_eq!(refusal.code, "request_too_large");
        assert_eq!(refusal.class, RefusalClass::Permanent);
        assert_eq!(refusal.retry_after_ms, None);
        assert!(!refusal.safe_to_retry_same_request);
        assert_eq!(refusal.details.as_ref(), details.as_object());
        assert_eq!(error.cause(), cause);
    }
}

#[tokio::test]
async fn rerank_explains_which_reply_check_failed() {
    let request = value(sample!("requests", "rerank-score"));
    let bytes = sample!("replies", "rerank-score");
    let candidates: Vec<_> = request["params"]["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|candidate| candidate.as_str().unwrap())
        .collect();
    let settings = settings();
    for (field, replacement, expected) in [
        ("fingerprint", json!("stale"), "identity_changed"),
        ("table_epoch", json!(0), "identity_changed"),
        ("scores", json!([0.5]), "rerank_score_count_mismatch"),
        (
            "real_token_counts",
            json!([23, 19, 17, 15, 20]),
            "rerank_token_count_mismatch",
        ),
        // A number outside the f32 range cannot be decoded into a score.
        (
            "scores",
            json!([1e100, 0.5, 0.5, 0.5, 0.5]),
            "invalid_reply",
        ),
    ] {
        let mut reply = value(bytes);
        reply["result"][field] = replacement;
        let error = client(request.clone(), &serde_json::to_vec(&reply).unwrap())
            .rerank_score(&settings, QUERY, &candidates)
            .await
            .unwrap_err();
        assert_eq!(error.cause(), expected, "changed {field}");
    }
}
