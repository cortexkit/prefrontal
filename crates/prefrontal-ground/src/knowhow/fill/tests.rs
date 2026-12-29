use super::*;
use crate::digest_hex::sha256_hex;
use crate::knowhow::{
    provider::{SelectedSynapseLane, SynapseSettings},
    synapse::{ModelsList, SynapseClient, SynapseTransport},
};
use futures_util::future::BoxFuture;
use prefrontal_core_store::knowhow_vectors::{Piece, PieceKind};
use prefrontal_test_support::ScratchDir;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, num::NonZeroUsize, time::Duration};
use subc_client_rs::CallError;
use tokio::sync::mpsc;

mod openai;

struct Fixture {
    _scratch: ScratchDir,
    sources: Vec<SkillSourceDirectory>,
    store: Arc<AlfonsoCoreStore>,
    fills: FillCoordinator,
    transport: Arc<SynapseSpy>,
    requests: mpsc::UnboundedReceiver<Request>,
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("knowhow-fill");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "knowhow-fill-test",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
        let sources = ["project", "user"].map(|origin| SkillSourceDirectory {
            directory: scratch.path().join(origin),
            origin: origin.into(),
        });
        let (transport, requests) = mpsc::unbounded_channel();
        Self {
            _scratch: scratch,
            sources: sources.into(),
            store: Arc::new(store),
            fills: FillCoordinator::default(),
            transport: Arc::new(SynapseSpy(transport)),
            requests,
        }
    }

    fn write_skill(&self, source: usize, id: &str, body: &str) {
        let dir = self.sources[source].directory.join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("SKILL.md"),
            format!("---\nname: {id}\ndescription: Summary\n---\n{body}"),
        )
        .unwrap();
    }

    fn search(&self, lane: &str, limit: usize) -> (CachedCatalog, Option<JoinHandle<()>>) {
        self.load(self.provider(lane, limit))
    }

    fn load(&self, provider: FillProvider) -> (CachedCatalog, Option<JoinHandle<()>>) {
        self.fills
            .load_from_sources(self.store.clone(), || self.sources.clone(), Some(provider))
            .unwrap()
            .unwrap()
    }

    fn provider(&self, lane: &str, limit: usize) -> FillProvider {
        FillProvider::Synapse {
            client: SynapseClient::new(self.transport.clone()),
            settings: Arc::new(SynapseSettings {
                embedding: SelectedSynapseLane {
                    id: lane.into(),
                    fingerprint: "test-fingerprint".into(),
                    max_input_tokens: NonZeroUsize::new(limit).unwrap(),
                    inline_budget: Default::default(),
                },
                rerank: None,
                table_epoch: 1,
            }),
        }
    }

    fn off(&self) {
        assert!(self
            .fills
            .load_from_sources(
                self.store.clone(),
                || panic!("off must not load the cache"),
                None
            )
            .unwrap()
            .is_none());
    }

    async fn next(&mut self) -> Request {
        tokio::time::timeout(Duration::from_secs(5), self.requests.recv())
            .await
            .unwrap()
            .unwrap()
    }

    fn assert_no_request(&mut self) {
        assert!(matches!(
            self.requests.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    fn read(
        &self,
        id: &str,
        kind: PieceKind,
        identity: &ModelIdentity,
        text: &str,
    ) -> Option<Vec<f32>> {
        let piece = Piece {
            directory: &self.sources[0].directory,
            skill_id: id,
            kind,
        };
        self.store
            .knowhow_read_vector(
                piece,
                &serde_json::to_string(identity).unwrap(),
                &Sha256::digest(text.as_bytes()).into(),
            )
            .unwrap()
    }
}

struct SynapseSpy(mpsc::UnboundedSender<Request>);

impl SynapseTransport for SynapseSpy {
    fn request(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["method"], "embed.batch");
        assert!(body["params"].get("deadline_ms").is_none());
        let items = body["params"]["items"].as_array().unwrap().clone();
        let lane = body["params"]["model"].as_str().unwrap().to_owned();
        let (reply, response) = oneshot::channel();
        assert!(self.0.send(Request { lane, items, reply }).is_ok());
        Box::pin(async move { response.await.unwrap() })
    }
}

struct Request {
    lane: String,
    items: Vec<Value>,
    reply: oneshot::Sender<Result<Vec<u8>, CallError>>,
}

impl Request {
    fn texts(&self) -> Vec<&str> {
        self.items
            .iter()
            .map(|item| item["text"].as_str().unwrap())
            .collect()
    }

    fn success(self) -> bool {
        self.success_with_fingerprint("test-fingerprint")
    }

    fn success_with_fingerprint(self, fingerprint: &str) -> bool {
        let rows: Vec<_> = self.items.iter().enumerate().rev().map(|(index, item)| {
            let hash = sha256_hex(item["text"].as_str().unwrap().as_bytes());
            json!({"id": item["id"], "vector": [index + 1], "content_sha256": hash, "submitted_sha256": hash})
        }).collect();
        self.respond(json!({"result": {
            "fingerprint": fingerprint, "table_epoch": 1, "dims": 1,
            "real_token_counts": vec![1; rows.len()],
            "truncation_disclosures": vec![json!({"submitted_tokens": 1, "effective_tokens": 1, "truncated": false}); rows.len()],
            "vectors": rows
        }}))
    }

    fn too_long(self, index: Option<usize>) {
        let mut details = json!({"max_tokens": 50, "tokens": 100});
        if let Some(index) = index {
            details["item_id"] = self.items[index]["id"].clone();
        }
        assert!(self.refuse("sequence_too_long", details));
    }

    fn refuse(self, code: &str, details: Value) -> bool {
        self.respond(json!({"result": {"error": {
            "code": code, "class": "permanent", "message": "test refusal", "details": details,
            "safe_to_retry_same_request": false
        }}}))
    }

    fn respond(self, body: Value) -> bool {
        self.reply
            .send(Ok(serde_json::to_vec(&body).unwrap()))
            .is_ok()
    }
}

#[tokio::test]
async fn later_search_fills_the_remaining_pieces_without_timers_or_shadowed_text() {
    let mut f = Fixture::new();
    for i in 0..260 {
        f.write_skill(0, &format!("skill-{i:03}"), "project body");
    }
    f.write_skill(1, "skill-000", "do not embed shadowed user text");
    let (cold, first) = f.search("lane-a", 100);
    assert_eq!(cold.entries.len(), 260);
    assert!(cold.vectors.is_empty());
    for _ in 0..8 {
        let batch = f.next().await;
        assert_eq!(batch.items.len(), 64);
        assert!(batch.texts().iter().all(|text| !text.contains("shadowed")));
        assert!(batch.success());
    }
    first.unwrap().await.unwrap();
    f.assert_no_request();
    let (partially_warm, second) = f.search("lane-a", 100);
    assert_eq!(partially_warm.vectors.len(), 512);
    let remainder = f.next().await;
    assert_eq!(remainder.items.len(), 8);
    assert!(remainder.success());
    second.unwrap().await.unwrap();
    let (warm, finished) = f.search("lane-a", 100);
    assert_eq!(warm.vectors.len(), 520);
    assert!(finished.is_none());
    f.assert_no_request();
}

#[tokio::test]
async fn marked_embedding_lane_rekeys_warm_vectors_and_starts_one_refill() {
    let mut f = Fixture::new();
    f.write_skill(0, "intro", "body");
    let marked: Value = serde_json::from_slice(include_bytes!(
        "../synapse/testdata/models-list-marked.json"
    ))
    .unwrap();
    let mut legacy = marked.clone();
    for row in legacy["result"]["models"].as_array_mut().unwrap() {
        row.as_object_mut().unwrap().remove("default_for_task");
    }
    let client = SynapseClient::new(f.transport.clone());
    let provider = |mut reply: Value| FillProvider::Synapse {
        client: client.clone(),
        settings: Arc::new(
            serde_json::from_value::<ModelsList>(reply["result"].take())
                .unwrap()
                .select()
                .unwrap(),
        ),
    };

    let legacy = provider(legacy);
    let (_, first_fill) = f.load(legacy.clone());
    let batch = f.next().await;
    assert_eq!(batch.lane, "qwen3-embedding-0.6b-metal");
    assert_eq!(batch.items.len(), 2);
    assert!(batch.success());
    first_fill.unwrap().await.unwrap();
    let (warm, fill) = f.load(legacy);
    assert_eq!(warm.vectors.len(), 2);
    assert!(fill.is_none());

    let marked = provider(marked);
    let (cold, refill) = f.load(marked.clone());
    assert!(cold.vectors.is_empty());
    let refill = refill.unwrap();
    let batch = f.next().await;
    let (pending, duplicate) = f.load(marked.clone());
    assert!(pending.vectors.is_empty());
    assert!(duplicate.is_none());
    assert_eq!(batch.lane, "gte-embedding-modernbert-base-metal");
    assert_eq!(batch.items.len(), 1);
    assert!(batch.success_with_fingerprint("gte-embed-fingerprint"));
    let batch = f.next().await;
    assert_eq!(batch.lane, "gte-embedding-modernbert-base-metal");
    assert_eq!(batch.items.len(), 1);
    assert!(batch.success_with_fingerprint("gte-embed-fingerprint"));
    refill.await.unwrap();

    let (warm, fill) = f.load(marked);
    assert_eq!(warm.vectors.len(), 2);
    assert!(fill.is_none());
    f.assert_no_request();
}

#[tokio::test]
async fn fill_can_use_an_advertised_item_budget_above_the_legacy_limit() {
    let mut f = Fixture::new();
    for i in 0..33 {
        f.write_skill(0, &format!("skill-{i:03}"), "project body");
    }
    let mut provider = f.provider("lane-a", 100);
    let FillProvider::Synapse { settings, .. } = &mut provider else {
        unreachable!();
    };
    Arc::get_mut(settings)
        .unwrap()
        .embedding
        .inline_budget
        .max_items = NonZeroUsize::new(65).unwrap();
    let (_, fill) = f.load(provider);
    for expected in [65, 1] {
        let batch = f.next().await;
        assert_eq!(batch.items.len(), expected);
        assert!(batch.success());
    }
    fill.unwrap().await.unwrap();
    f.assert_no_request();
}

#[tokio::test(start_paused = true)]
async fn search_returns_before_the_fill_and_deduplicates_while_it_waits_past_the_query_budget() {
    let mut f = Fixture::new();
    f.write_skill(0, "intro", "body");
    let (catalog, first) = f.search("lane-a", 100);
    assert_eq!(catalog.entries.len(), 1);
    assert!(catalog.vectors.is_empty());
    let first = first.unwrap();
    let request = f.next().await;
    tokio::time::advance(Duration::from_secs(6)).await;
    let (catalog, second) = f.search("lane-a", 100);
    assert!(catalog.vectors.is_empty());
    assert!(second.is_none());
    assert!(!first.is_finished());
    f.assert_no_request();
    assert!(request.success());
    first.await.unwrap();
    let (warm, task) = f.search("lane-a", 100);
    assert_eq!(warm.vectors.len(), 2);
    assert_eq!(warm.vectors[0].values, [1.]);
    assert_eq!(warm.vectors[1].values, [2.]);
    assert!(task.is_none());
}

#[tokio::test]
async fn both_piece_kinds_are_cut_before_the_batch() {
    let mut f = Fixture::new();
    f.write_skill(0, "abcdeéfg", "long body");
    let (_, task) = f.search("lane-a", 2);
    let request = f.next().await;
    assert_eq!(request.texts(), ["abcde", "abcde"]);
    assert!(request.success());
    task.unwrap().await.unwrap();
}

#[tokio::test]
async fn named_refusal_saves_the_second_corrective_cut_under_its_exact_hash() {
    let mut f = Fixture::new();
    let body = "a".repeat(105);
    f.write_skill(0, "foo", &body);
    let model = f.provider("lane-a", 100).identity();
    let (_, task) = f.search("lane-a", 100);
    let batch = f.next().await;
    let original = format!("foo\nSummary\n\n{body}");
    assert_eq!(batch.texts(), ["foo\nSummary", &original]);
    batch.too_long(Some(1));

    let retry = f.next().await;
    assert_eq!(retry.texts(), [&original[..53]]);
    retry.too_long(Some(0));
    let retry = f.next().await;
    assert_eq!(retry.texts(), [&original[..23]]);
    assert!(retry.success());
    let remainder = f.next().await;
    assert_eq!(remainder.texts(), ["foo\nSummary"]);
    assert!(remainder.success());
    task.unwrap().await.unwrap();

    assert_eq!(
        f.read("foo", PieceKind::WholeSkill, &model, &original[..23]),
        Some(vec![1.])
    );
    assert_eq!(
        f.read("foo", PieceKind::WholeSkill, &model, &original),
        None
    );
    let (warm, task) = f.search("lane-a", 100);
    assert_eq!(warm.vectors.len(), 2);
    assert!(task.is_none());

    // Only the suffix changed. Its matching prefix cannot make the vector current.
    f.write_skill(0, "foo", &format!("{body} edit"));
    let (changed, task) = f.search("lane-a", 100);
    assert_eq!(changed.vectors.len(), 1);
    let request = f.next().await;
    assert_eq!(request.texts(), [format!("{original} edit")]);
    assert!(request.success());
    task.unwrap().await.unwrap();
}

#[tokio::test]
async fn suppresses_only_the_exhausted_piece_version_until_restart() {
    let mut f = Fixture::new();
    let body = "still too long".repeat(10);
    f.write_skill(0, "foo", &body);
    let (_, first) = f.search("lane-a", 100);
    f.next().await.too_long(Some(1));
    for _ in 0..2 {
        let retry = f.next().await;
        assert_eq!(retry.items.len(), 1);
        retry.too_long(Some(0));
    }
    let remainder = f.next().await;
    assert_eq!(remainder.texts(), ["foo\nSummary"]);
    assert!(remainder.success());
    first.unwrap().await.unwrap();
    let (partial, task) = f.search("lane-a", 100);
    assert_eq!(partial.vectors.len(), 1);
    assert!(task.is_none());
    f.assert_no_request();

    f.write_skill(0, "foo", &format!("{body} edit"));
    let (_, edited) = f.search("lane-a", 100);
    let request = f.next().await;
    assert_eq!(request.texts(), [format!("foo\nSummary\n\n{body} edit")]);
    assert!(request.success());
    edited.unwrap().await.unwrap();

    f.write_skill(0, "foo", &body);
    let (_, task) = f.search("lane-a", 100);
    assert!(task.is_none());
    f.fills = FillCoordinator::default();
    let (_, fresh) = f.search("lane-a", 100);
    let next = f.next().await;
    assert_eq!(next.texts(), [format!("foo\nSummary\n\n{body}")]);
    assert!(next.success());
    fresh.unwrap().await.unwrap();
}

#[tokio::test]
async fn unnamed_input_refusal_isolates_the_batch_and_cuts_the_singleton_that_fails() {
    let mut f = Fixture::new();
    f.write_skill(0, "foo", "a whole skill body");
    let (_, task) = f.search("lane-a", 100);
    let request = f.next().await;
    assert_eq!(request.items.len(), 2);
    request.too_long(None);
    let title = f.next().await;
    assert_eq!(title.texts(), ["foo\nSummary"]);
    assert!(title.success());
    let whole = f.next().await;
    assert_eq!(whole.texts(), ["foo\nSummary\n\na whole skill body"]);
    whole.too_long(None);
    let retry = f.next().await;
    assert_eq!(retry.texts(), ["foo\nSummary\n\n"]);
    assert!(retry.success());
    task.unwrap().await.unwrap();
    assert_eq!(f.search("lane-a", 100).0.vectors.len(), 2);
    f.assert_no_request();
}

#[tokio::test]
async fn synapse_provider_failures_leave_the_whole_batch_retryable() {
    let mut f = Fixture::new();
    f.write_skill(0, "foo", "body");
    for refusal in [None, Some("not_admitted"), Some("queue_full")] {
        let (catalog, task) = f.search("lane-a", 100);
        assert!(catalog.vectors.is_empty());
        let batch = f.next().await;
        assert_eq!(batch.texts(), ["foo\nSummary", "foo\nSummary\n\nbody"]);
        match refusal {
            Some(code) => assert!(batch.refuse(code, json!({"item_id": "1"}))),
            None => assert!(batch
                .reply
                .send(Err(CallError::NotSent("unreachable".into())))
                .is_ok()),
        }
        task.unwrap().await.unwrap();
        f.assert_no_request();
    }
    let (catalog, task) = f.search("lane-a", 100);
    assert!(catalog.vectors.is_empty());
    let batch = f.next().await;
    assert_eq!(batch.items.len(), 2);
    assert!(batch.success());
    task.unwrap().await.unwrap();
    assert_eq!(f.search("lane-a", 100).0.vectors.len(), 2);
}

#[tokio::test]
async fn opt_out_does_not_wait_for_skill_file_revalidation() {
    let mut f = Fixture::new();
    f.write_skill(0, "skill-a", "body");
    let (reading, wait_until_reading) = tokio::sync::oneshot::channel();
    let (release_read, wait_to_read) = std::sync::mpsc::channel();
    crate::knowhow::cache::pause_next_revalidation(move || {
        reading.send(()).unwrap();
        wait_to_read.recv_timeout(Duration::from_secs(5)).unwrap();
    });
    let (_, fill) = f.search("lane-a", 100);
    assert!(f.next().await.success());
    tokio::time::timeout(Duration::from_secs(5), wait_until_reading)
        .await
        .unwrap()
        .unwrap();

    let stop = tokio::task::spawn_blocking(move || {
        f.off();
        f
    });
    let stopped = tokio::time::timeout(Duration::from_secs(1), stop).await;
    release_read.send(()).unwrap();
    let f = stopped
        .expect("opt-out must finish while file I/O is paused")
        .unwrap();
    fill.unwrap().await.unwrap();
    assert!(f
        .store
        .knowhow_list_pieces(&f.sources[0].directory)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn switch_identity_or_off_cancels_a_paused_batch_and_prevents_any_further_request() {
    for switch_off in [false, true] {
        let mut f = Fixture::new();
        for i in 0..33 {
            f.write_skill(0, &format!("skill-{i:03}"), "body");
        }
        let old_identity = f.provider("lane-a", 100).identity();
        let (_, first) = f.search("lane-a", 100);
        let old_batch = f.next().await;
        assert_eq!(old_batch.items.len(), 64);

        let new_fill = if switch_off {
            f.off();
            None
        } else {
            f.search("lane-b", 100).1
        };
        // The reply may race with local cancellation; either way it must not commit.
        old_batch.success();
        first.unwrap().await.unwrap();
        assert_eq!(
            f.read(
                "skill-000",
                PieceKind::TitleAndSummary,
                &old_identity,
                "skill-000\nSummary"
            ),
            None
        );
        assert!(f
            .store
            .knowhow_list_pieces(&f.sources[0].directory)
            .unwrap()
            .is_empty());
        if let Some(new_fill) = new_fill {
            for size in [64, 2] {
                let request = f.next().await;
                assert_eq!(request.lane, "lane-b");
                assert_eq!(request.items.len(), size);
                assert!(request.success());
            }
            new_fill.await.unwrap();
            assert_eq!(f.search("lane-b", 100).0.vectors.len(), 66);
        }
        f.assert_no_request();
    }
}

#[tokio::test]
async fn late_reply_for_deleted_piece_does_not_restore_it() {
    let mut f = Fixture::new();
    f.write_skill(0, "foo", "delete me");
    f.write_skill(0, "keep", "keep me");
    let (_, task) = f.search("lane-a", 100);
    let batch = f.next().await;
    assert_eq!(batch.items.len(), 4);
    fs::remove_dir_all(f.sources[0].directory.join("foo")).unwrap();
    let (catalog, second) = f.search("lane-a", 100);
    assert_eq!(catalog.entries.len(), 1);
    assert!(second.is_none());
    assert!(batch.success());
    task.unwrap().await.unwrap();
    let stored = f
        .store
        .knowhow_list_pieces(&f.sources[0].directory)
        .unwrap();
    assert_eq!(stored.len(), 2);
    assert!(stored.iter().all(|piece| piece.skill_id == "keep"));
}
