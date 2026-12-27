use super::{evaluation::rerank, *};
use crate::digest_hex::sha256_hex;
use crate::knowhow::{
    pieces,
    provider::{SelectedSynapseLane, SynapseSettings, QUERY_INSTRUCTION},
    synapse::{ModelsList, SynapseClient, SynapseTransport},
};
use futures_util::{future::BoxFuture, poll};
use serde_json::{json, Value};
use std::num::NonZeroUsize;
use subc_client_rs::CallError;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{advance, Instant};

mod online_catalog;
mod resolver;

const QUESTION: &str = "How do I rank skills?";
const EXPECTED_MISSING: &str =
    "Matched by words only: no search-by-meaning model is set up on this computer.";
const EXPECTED_FAILED: &str = "Matched by words only: the search-by-meaning model didn't answer.";
const EXPECTED_FILLING: &str = "Matched by words only: the skill index is still being built.";

struct SynapseSpy(mpsc::UnboundedSender<Request>);

struct Request {
    method: String,
    params: Value,
    reply: oneshot::Sender<Vec<u8>>,
}

impl SynapseTransport for SynapseSpy {
    fn request(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let method = body["method"].as_str().unwrap().to_owned();
        assert!(matches!(
            method.as_str(),
            "models.list" | "embed.query" | "rerank.score" | "embed.batch"
        ));
        let params = body["params"].clone();
        assert!(params.get("deadline_ms").is_none());
        let (reply, response) = oneshot::channel();
        self.0
            .send(Request {
                method,
                params,
                reply,
            })
            .unwrap();
        Box::pin(async move { Ok(response.await.unwrap()) })
    }
}

impl Request {
    fn respond(self, result: Value) {
        self.reply
            .send(serde_json::to_vec(&json!({"result": result})).unwrap())
            .unwrap();
    }

    fn embedded(self, query: &str) {
        assert_eq!(self.method, "embed.query");
        assert_eq!(self.params["text"], format!("{QUERY_INSTRUCTION}{query}"));
        let hash = sha256_hex(self.params["text"].as_str().unwrap().as_bytes());
        self.respond(json!({
            "fingerprint": "emb", "table_epoch": 1, "dims": 2,
            "vectors": [{"id": "query", "vector": [1.0, 0.0],
                "content_sha256": hash, "submitted_sha256": hash}],
            "real_token_counts": [1],
            "truncation_disclosures": [{"submitted_tokens": 1, "effective_tokens": 1, "truncated": false}]
        }));
    }

    fn reranked(self, scores: Vec<f32>) {
        assert_eq!(self.method, "rerank.score");
        self.respond(json!({
            "fingerprint": "rr", "table_epoch": 1,
            "real_token_counts": vec![1; scores.len() + 1],
            "scores": scores
        }));
    }

    fn refuse(self) {
        self.refuse_with("queue_full");
    }

    fn refuse_with(self, code: &str) {
        self.refuse_with_message(code, "busy");
    }

    fn refuse_with_message(self, code: &str, message: &str) {
        self.respond(json!({"error": {
            "code": code, "message": message, "class": "transient",
            "safe_to_retry_same_request": true
        }}));
    }
}

fn synapse() -> (FillProvider, mpsc::UnboundedReceiver<Request>) {
    let lane = |id: &str, fingerprint: &str, limit: usize| SelectedSynapseLane {
        id: id.into(),
        fingerprint: fingerprint.into(),
        max_input_tokens: NonZeroUsize::new(limit).unwrap(),
        inline_budget: Default::default(),
    };
    synapse_with_settings(SynapseSettings {
        embedding: lane("embed-lane", "emb", 4096),
        rerank: Some(lane("rerank-lane", "rr", 8192)),
        table_epoch: 1,
    })
}

fn synapse_with_settings(
    settings: SynapseSettings,
) -> (FillProvider, mpsc::UnboundedReceiver<Request>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let provider = FillProvider::Synapse {
        client: SynapseClient::new(Arc::new(SynapseSpy(sender))),
        settings: Arc::new(settings),
    };
    (provider, receiver)
}

fn skill(id: &str, title: &str) -> Skill {
    Skill {
        id: id.into(),
        name: None,
        title: title.into(),
        oneliner: "Summary".into(),
        body: "é".repeat(300),
        keywords: vec![],
        source: "project".into(),
        root: Default::default(),
    }
}

fn vectors_for(skill_id: &str) -> [CurrentVector; 2] {
    pieces::KINDS.map(|kind| CurrentVector {
        skill_id: skill_id.into(),
        kind,
        values: vec![1.0, 0.0],
    })
}

fn ids(text: &str) -> Vec<&str> {
    text.lines()
        .map(|line| {
            line.strip_prefix("id=")
                .unwrap()
                .split('\t')
                .next()
                .unwrap()
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn evaluation_reranks_only_twenty_candidates() {
    let (provider, mut calls) = synapse();
    let entries: Vec<_> = (1..=24)
        .map(|i| {
            let id = format!("guide-{i:02}");
            let mut entry = skill(&id, &format!("{QUESTION} {id}"));
            if i == 2 {
                entry.oneliner = format!("Résumé: {}", "é".repeat(300));
            }
            entry
        })
        .collect();
    let mut candidates: Vec<_> = entries.iter().collect();
    {
        let ranking = rerank(&provider, QUESTION, &mut candidates);
        tokio::pin!(ranking);
        assert!(poll!(ranking.as_mut()).is_pending());
        let request = calls.try_recv().unwrap();
        assert_eq!(request.method, "rerank.score");
        assert_eq!(request.params["query"], QUESTION);
        let documents = request.params["candidates"].as_array().unwrap();
        assert_eq!(documents.len(), 20);
        for (i, text) in documents.iter().enumerate() {
            let text = text.as_str().unwrap();
            if i == 1 {
                let prefix = format!("{QUESTION} guide-02\nRésumé: ");
                assert_eq!(text, format!("{prefix}{}", "é".repeat(129)));
                assert_eq!(text.len(), 299, "the next character would cross the cap");
            } else {
                assert_eq!(text, format!("{QUESTION} guide-{:02}\nSummary", i + 1));
            }
        }
        let mut scores = vec![0.0; 20];
        scores[11] = 1.0;
        advance(Duration::from_millis(700)).await;
        request.reranked(scores);
        assert_eq!(ranking.await.unwrap(), 1.0);
    }
    assert_eq!(candidates[0].id, "guide-12");
    assert!(candidates[1..12]
        .iter()
        .map(|skill| &skill.id)
        .eq(entries[..11].iter().map(|skill| &skill.id)));
    assert!(candidates[12..]
        .iter()
        .map(|skill| &skill.id)
        .eq(entries[12..].iter().map(|skill| &skill.id)));
    assert!(calls.try_recv().is_err());
}

#[tokio::test]
async fn twenty_passages_fit_the_inline_budget_with_a_long_query() {
    let (mut provider, mut calls) = synapse();
    let FillProvider::Synapse { settings, .. } = &mut provider else {
        unreachable!();
    };
    // A lane can advertise a larger sequence size than the inline call budget.
    Arc::get_mut(settings)
        .unwrap()
        .rerank
        .as_mut()
        .unwrap()
        .max_input_tokens = NonZeroUsize::new(16_384).unwrap();
    let query = "x ".repeat(120);
    let mut entry = skill("guide", "Guide");
    entry.oneliner = "y ".repeat(500);
    let mut candidates = [&entry; 20];
    let ranking = rerank(&provider, &query, &mut candidates);
    tokio::pin!(ranking);
    assert!(poll!(ranking.as_mut()).is_pending());
    let request = calls.try_recv().unwrap();
    let submitted_query = request.params["query"].as_str().unwrap();
    assert_eq!(submitted_query, query);
    let documents = request.params["candidates"].as_array().unwrap();
    assert_eq!(documents.len(), 20);
    let pair_tokens: usize = documents
        .iter()
        .map(|text| submitted_query.len() + text.as_str().unwrap().len() + 3)
        .sum();
    assert_eq!(pair_tokens, 8_180, "twenty pairs must fit in 8192 tokens");
    request.reranked(vec![0.5; 20]);
    assert_eq!(ranking.await.unwrap(), 0.5);
}

#[tokio::test]
async fn rerank_sizes_requests_by_the_advertised_call_and_pair_limits() {
    for (max_tokens, expected_pair_tokens) in [(180, 90), (400, 110)] {
        let (mut provider, mut calls) = synapse();
        let FillProvider::Synapse { settings, .. } = &mut provider else {
            unreachable!();
        };
        let lane = Arc::get_mut(settings).unwrap().rerank.as_mut().unwrap();
        lane.max_input_tokens = NonZeroUsize::new(110).unwrap();
        lane.inline_budget.max_items = NonZeroUsize::new(2).unwrap();
        lane.inline_budget.max_tokens = NonZeroUsize::new(max_tokens).unwrap();

        let mut entry = skill("guide", "Guide");
        entry.oneliner = "x".repeat(500);
        let mut candidates = [&entry; 3];
        let ranking = rerank(&provider, QUESTION, &mut candidates);
        tokio::pin!(ranking);
        assert!(poll!(ranking.as_mut()).is_pending());
        let request = calls.try_recv().unwrap();
        let documents = request.params["candidates"].as_array().unwrap();
        assert_eq!(documents.len(), 2);
        for document in documents {
            assert_eq!(
                QUESTION.len() + document.as_str().unwrap().len() + 3,
                expected_pair_tokens
            );
        }
        request.reranked(vec![0.5; 2]);
        assert_eq!(ranking.await.unwrap(), 0.5);
    }
}

#[tokio::test]
async fn skips_rerank_when_the_query_leaves_no_passage_budget() {
    let (provider, mut calls) = synapse();
    let entry = skill("guide", "Guide");
    let mut candidates = [&entry; 20];
    assert_eq!(
        rerank(&provider, &"x ".repeat(203), &mut candidates)
            .await
            .unwrap_err(),
        "rerank_query_exhausts_budget"
    );
    assert!(calls.try_recv().is_err());
}

#[tokio::test]
async fn pinned_synapse_scores_decode_and_reorder_title_and_summary_passages() {
    let models: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/synapse-knowhow-ranking-2ca7525f/replies/models-list.json"
    ))
    .unwrap();
    let settings = serde_json::from_value::<ModelsList>(models["result"].clone())
        .unwrap()
        .select()
        .unwrap();
    let (provider, mut calls) = synapse_with_settings(settings);
    let captured: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/synapse-knowhow-ranking-2ca7525f/requests/rerank-score.json"
    ))
    .unwrap();
    let params = &captured["params"];
    let query = params["query"].as_str().unwrap();
    let entries: Vec<_> = params["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|text| {
            let (title, summary) = text.as_str().unwrap().split_once(": ").unwrap();
            let mut entry = skill(title, title);
            entry.oneliner = summary.into();
            entry
        })
        .collect();
    let mut candidates: Vec<_> = entries.iter().collect();
    {
        let ranking = rerank(&provider, query, &mut candidates);
        tokio::pin!(ranking);
        assert!(poll!(ranking.as_mut()).is_pending());
        let request = calls.try_recv().unwrap();
        assert_eq!(request.method, captured["method"].as_str().unwrap());
        assert_eq!(request.params["query"], params["query"]);
        assert_eq!(request.params["model"], params["model"]);
        request
            .reply
            .send(
                include_bytes!(
                    "../../../test-vectors/synapse-knowhow-ranking-2ca7525f/replies/rerank-score.json"
                )
                .to_vec(),
            )
            .unwrap();
        assert_eq!(ranking.await.unwrap(), 0.976_401_87);
    }
    assert_eq!(
        candidates
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<Vec<_>>(),
        [
            "spec-campaigns",
            "athena-consults",
            "codemode-automation",
            "turnstile-spin",
            "board-hygiene",
        ]
    );
}

#[tokio::test]
async fn identifier_uses_words_over_vectors_and_never_calls_rerank() {
    let query = "spec-campaigns";
    let (provider, mut calls) = synapse();
    let (plan, vectors) = word_and_vector_choices(query);
    let search = rank(&plan, query, &vectors, &provider);
    tokio::pin!(search);
    assert!(poll!(search.as_mut()).is_pending());
    calls.try_recv().unwrap().embedded(query);
    assert_eq!(
        search.await.render(),
        "id=a-words\ttitle=spec-campaigns\toneliner=Summary\tsource=project\n\
         id=z-vector\ttitle=Rank\toneliner=Summary\tsource=project"
    );
    assert!(calls.try_recv().is_err());
}

#[tokio::test]
async fn pinned_only_results_need_neither_vectors_nor_a_notice() {
    let (provider, mut calls) = synapse();
    let plan = SearchPlan::from_entries(vec![skill("exact-guide", "Guide")], "exact-guide");
    let text = rank(&plan, "exact-guide", &[], &provider).await.render();
    assert_eq!(ids(&text), ["exact-guide"]);
    assert!(calls.try_recv().is_err());
}

/// One skill has the query's words, the other its meaning. Both have vectors: a skill
/// without them is ranked by its words alone, which would hide what the vectors do.
fn word_and_vector_choices(query: &str) -> (SearchPlan, Vec<CurrentVector>) {
    let plan = SearchPlan::from_entries(
        vec![skill("a-words", query), skill("z-vector", "Rank")],
        query,
    );
    let far_off = vectors_for("a-words").map(|vector| CurrentVector {
        values: vec![-1.0, 0.0],
        ..vector
    });
    let vectors = vectors_for("z-vector").into_iter().chain(far_off).collect();
    (plan, vectors)
}

#[tokio::test(start_paused = true)]
async fn embedding_wait_ends_at_1500_ms_drops_the_future_and_next_search_retries() {
    let (provider, mut calls) = synapse();
    let (plan, vectors) = word_and_vector_choices(QUESTION);
    let start = Instant::now();
    let search = rank(&plan, QUESTION, &vectors, &provider);
    tokio::pin!(search);
    assert!(poll!(search.as_mut()).is_pending());
    let embedding = calls.try_recv().unwrap();
    assert_eq!(embedding.method, "embed.query");
    advance(Duration::from_millis(1499)).await;
    assert!(poll!(search.as_mut()).is_pending());
    assert!(!embedding.reply.is_closed());
    advance(Duration::from_millis(1)).await;
    assert_eq!(
        search.await.render(),
        format!("{}\n{EXPECTED_FAILED}", plan.lexical_text())
    );
    assert_eq!(start.elapsed(), Duration::from_millis(1500));
    assert!(embedding.reply.is_closed());
    assert!(calls.try_recv().is_err());

    let retry = rank(&plan, QUESTION, &vectors, &provider);
    tokio::pin!(retry);
    assert!(poll!(retry.as_mut()).is_pending());
    let retry_start = Instant::now();
    let embedding = calls.try_recv().unwrap();
    assert_eq!(embedding.method, "embed.query");
    embedding.refuse_with("request_too_large");
    assert_eq!(
        retry.await.render(),
        format!("{}\n{EXPECTED_FAILED}", plan.lexical_text())
    );
    assert_eq!(retry_start.elapsed(), Duration::ZERO);
    assert!(calls.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn live_natural_language_search_returns_fused_order_without_reranking() {
    let (provider, mut calls) = synapse();
    let (plan, vectors) = word_and_vector_choices(QUESTION);
    assert_eq!(ids(&plan.lexical_text()), ["a-words", "z-vector"]);
    let search = rank(&plan, QUESTION, &vectors, &provider);
    tokio::pin!(search);
    assert!(poll!(search.as_mut()).is_pending());
    calls.try_recv().unwrap().embedded(QUESTION);
    let std::task::Poll::Ready(reply) = poll!(search.as_mut()) else {
        panic!("search must complete as soon as the query vector arrives");
    };
    assert!(calls.try_recv().is_err());
    assert_eq!(ids(&reply.render()), ["z-vector", "a-words"]);
}

#[test]
fn a_words_only_notice_without_hits_is_one_line() {
    let reply = SearchReply {
        hits: String::new(),
        ranking: RankingOutcome::WordsOnly(SemanticFallback::ProviderMissing),
        catalog: String::new(),
    };
    assert_eq!(reply.render(), EXPECTED_MISSING);
}

#[tokio::test(start_paused = true)]
async fn rerank_preserves_refusal_timeout_and_missing_lane_causes() {
    let (mut provider, mut calls) = synapse();
    let first = skill("first", "First");
    let second = skill("second", "Second");
    let mut candidates = [&first, &second];
    for (response, expected) in [(true, "queue_full"), (false, "timeout (1500 ms)")] {
        let score = rerank(&provider, QUESTION, &mut candidates);
        tokio::pin!(score);
        assert!(poll!(score.as_mut()).is_pending());
        let request = calls.try_recv().unwrap();
        assert_eq!(request.method, "rerank.score");
        if response {
            request.refuse();
        } else {
            advance(Duration::from_millis(1500)).await;
        }
        assert_eq!(score.await.unwrap_err(), expected);
    }
    let FillProvider::Synapse { settings, .. } = &mut provider else {
        unreachable!();
    };
    Arc::get_mut(settings).unwrap().rerank = None;
    assert_eq!(
        rerank(&provider, QUESTION, &mut candidates)
            .await
            .unwrap_err(),
        "no rerank lane"
    );
    assert!(calls.try_recv().is_err());
    assert_eq!(
        candidates.map(|skill| skill.id.as_str()),
        ["first", "second"]
    );
}

#[tokio::test]
async fn rerank_reports_legacy_synapse_budget_refusal_without_retrying() {
    let (provider, mut calls) = synapse();
    let entry = skill("guide", "Guide");
    let mut candidates = [&entry];
    let ranking = rerank(&provider, QUESTION, &mut candidates);
    tokio::pin!(ranking);
    assert!(poll!(ranking.as_mut()).is_pending());
    calls.try_recv().unwrap().refuse_with_message(
        "queue_full",
        "rerank.score token budget 8312 exceeds inline budget 8192",
    );
    assert_eq!(ranking.await.unwrap_err(), "rerank_token_budget_exceeded");
    assert!(calls.try_recv().is_err());
}

#[tokio::test]
async fn evaluation_rerank_reports_permanent_budget_refusal_without_retrying() {
    let (provider, mut calls) = synapse();
    let entry = skill("guide", "Guide");
    let mut candidates = [&entry];
    let ranking = rerank(&provider, QUESTION, &mut candidates);
    tokio::pin!(ranking);
    assert!(poll!(ranking.as_mut()).is_pending());
    let request = calls.try_recv().unwrap();
    assert_eq!(request.method, "rerank.score");
    request.reply.send(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/synapse-inline-budget-6d8ee77f/rerank-score-request-too-large-candidates.json"
    )).to_vec()).unwrap();
    assert_eq!(
        ranking.await.unwrap_err(),
        "request_too_large (candidates=65, max_candidates=64, max_tokens=8192)"
    );
    assert!(calls.try_recv().is_err());
}
