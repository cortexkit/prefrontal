//! Withdrawal, recovery and upgrade of the shared catalog copy, driven through
//! the recorder's price and budget readers with a scripted Fusiform and trust
//! file. All ids and rows here are synthetic.
use super::trust::{TrustFile, TrustRecord};
use super::*;
use std::collections::VecDeque;
use std::io;
use std::sync::Mutex;

type Reply = Result<Vec<u8>, RoutingCallError>;
type Hook = Box<dyn FnOnce() + Send>;

const SEC: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);

#[derive(Clone)]
enum TrustReading {
    Missing,
    Unreadable,
    Record(TrustRecord),
}

/// A scripted trust file. `reads` counts how often it was read.
struct File {
    reading: Mutex<TrustReading>,
    reads: Mutex<usize>,
    /// Runs once, after a read has taken its value and before it returns it.
    during_read: Mutex<Option<Hook>>,
}

impl File {
    fn set(&self, value: Value) {
        *self.reading.lock().unwrap() = TrustReading::Record(TrustRecord::parse(&value).unwrap());
    }
    fn set_raw(&self, reading: TrustReading) {
        *self.reading.lock().unwrap() = reading;
    }
    fn reads(&self) -> usize {
        *self.reads.lock().unwrap()
    }
}

impl TrustFile for File {
    fn read(&self) -> BoxFuture<'_, io::Result<TrustRecord>> {
        *self.reads.lock().unwrap() += 1;
        let reading = self.reading.lock().unwrap().clone();
        if let Some(hook) = self.during_read.lock().unwrap().take() {
            hook();
        }
        Box::pin(async {
            match reading {
                TrustReading::Missing => Err(io::ErrorKind::NotFound.into()),
                TrustReading::Unreadable => Err(io::ErrorKind::InvalidData.into()),
                TrustReading::Record(record) => Ok(record),
            }
        })
    }
}

#[derive(Default)]
struct Peer {
    catalog: Mutex<VecDeque<(Option<Hook>, Reply)>>,
    routing: Mutex<VecDeque<(Option<Hook>, Reply)>>,
    asked: Mutex<Vec<String>>,
}

impl Peer {
    fn push(&self, reply: Reply) {
        self.catalog.lock().unwrap().push_back((None, reply));
    }
    /// Queue a reply that runs `hook` while its request is outstanding.
    fn push_during(&self, hook: impl FnOnce() + Send + 'static, reply: Reply) {
        self.catalog
            .lock()
            .unwrap()
            .push_back((Some(Box::new(hook)), reply));
    }
    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
    fn answer(queue: &Mutex<VecDeque<(Option<Hook>, Reply)>>) -> Reply {
        let (hook, reply) = queue
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| (None, Err(offline())));
        if let Some(hook) = hook {
            hook();
        }
        reply
    }
}

impl RoutingLink for Peer {
    fn call(&self, _: Vec<u8>) -> BoxFuture<'_, Reply> {
        Box::pin(async { Self::answer(&self.routing) })
    }
    fn fusiform_call(&self, body: Vec<u8>) -> BoxFuture<'_, Reply> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        self.asked
            .lock()
            .unwrap()
            .push(body["name"].as_str().unwrap().to_owned());
        Box::pin(async { Self::answer(&self.catalog) })
    }
    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async { Err(offline()) })
    }
}

struct Dialer(Arc<Peer>);

impl RoutingDialer for Dialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let peer: Arc<dyn RoutingLink> = self.0.clone();
        Box::pin(async { Ok(peer) })
    }
}

fn offline() -> RoutingCallError {
    RoutingCallError::Transport("offline".into())
}

fn ok(value: Value) -> Reply {
    Ok(serde_json::to_vec(&json!({ "result": value })).unwrap())
}

/// The trust id these tests write as one hexadecimal digit.
fn full(id: &str) -> String {
    id.repeat(32)
}

fn trust(state: &str, id: &str, since_ms: i64) -> Value {
    json!({"format":"cortexkit-catalog-trust/v1","state":state,"id":full(id),"since_ms":since_ms,"key_list_seq":0,"reason":""})
}

fn status(version: i64, trust: Value) -> Reply {
    let mut trust = trust;
    if trust.is_object() {
        trust["proof_pending"] = json!(false);
    }
    ok(json!({"source":"models.dev","trust":trust,"catalog_version":version}))
}

/// One page of version 1, resolved at 10, whose only row costs `rate` dollars.
fn page(id: Option<&str>, rate: i64) -> Value {
    let mut page = json!({"source":"models.dev","catalog_version":1,"resolved_at_ms":10,"models":{"a/m":{
        "existence":"present","limit.context":200_000,"limit.output":32_000,
        "rate.input":{"state":"priced","currency":"USD","units":rate,"exponent":0}
    }}});
    if let Some(id) = id {
        page["trust_id"] = json!(full(id));
    }
    page
}

fn withdrawn_refusal(id: &str) -> Reply {
    Err(RoutingCallError::Module {
        code: "catalog_withdrawn".into(),
        message: "withdrawn".into(),
        detail: Some(json!({"trust":trust("withdrawn", id, 5)})),
    })
}

fn setup(reading: TrustReading) -> (LazyRoutingCooldownRecorder, Arc<Peer>, Arc<File>) {
    let peer = Arc::new(Peer::default());
    let file = Arc::new(File {
        reading: Mutex::new(reading),
        reads: Mutex::default(),
        during_read: Mutex::default(),
    });
    let mut reader = LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(peer.clone())));
    reader.facts = Arc::new(CatalogCache::over(file.clone()));
    (reader, peer, file)
}

/// A recorder holding a copy fetched and verified under id "a".
async fn verified() -> (LazyRoutingCooldownRecorder, Arc<Peer>, Arc<File>) {
    let (reader, peer, file) = setup(TrustReading::Missing);
    file.set(trust("verified", "a", 100));
    peer.push(status(1, trust("verified", "a", 100)));
    peer.push(ok(page(Some("a"), 3)));
    assert_eq!(price(&reader).await, Some(3.0));
    assert!(budget(&reader).is_some());
    assert_eq!(peer.asked(), ["catalog.status", "catalog.get"]);
    (reader, peer, file)
}

async fn price(reader: &LazyRoutingCooldownRecorder) -> Option<f64> {
    reader.call_price("a/m", None, "decision").await?.input
}

/// The context window from the synchronous budget reader.
fn budget(reader: &LazyRoutingCooldownRecorder) -> Option<u64> {
    let fact = reader.cached_budget_fact("a/m").unwrap();
    assert_eq!(fact.known, fact.context_window.is_some());
    assert_eq!(fact.known, fact.max_output_tokens.is_some());
    fact.context_window
}

#[tokio::test(start_paused = true)]
async fn trusted_copy_survives_an_ordinary_outage() {
    let (reader, peer, _) = verified().await;
    let held = reader.catalog_snapshot().await.unwrap();
    for _ in 0..3 {
        tokio::time::advance(MINUTE).await;
        // Nothing is scripted, so every request fails as if Fusiform were down.
        assert_eq!(price(&reader).await, Some(3.0));
        assert_eq!(budget(&reader), Some(200_000));
        assert!(reader.force_catalog_refresh().await.is_err());
    }
    assert!(Arc::ptr_eq(
        &held,
        &reader.catalog_snapshot().await.unwrap()
    ));
    assert_eq!(peer.asked(), ["catalog.status"; 6]);
}

#[tokio::test(start_paused = true)]
async fn withdrawal_in_the_file_stops_both_readers_without_a_request() {
    let (reader, peer, file) = verified().await;
    file.set(trust("withdrawn", "b", 200));
    tokio::time::advance(SEC * 2).await;
    assert_eq!(budget(&reader), None, "no recent read vouches for the copy");
    assert_eq!(price(&reader).await, None);
    assert_eq!(budget(&reader), None);
    reader.force_catalog_refresh().await.unwrap();
    tokio::time::advance(MINUTE * 2).await;
    assert_eq!(price(&reader).await, None);
    assert_eq!(peer.asked(), [""; 0], "only the file can end a withdrawal");
    // The old file coming back, as after a restore, can't bring the copy back.
    file.set(trust("verified", "a", 100));
    tokio::time::advance(SEC * 2).await;
    assert_eq!(price(&reader).await, None);
    assert_eq!(budget(&reader), None);
}

#[tokio::test(start_paused = true)]
async fn withdrawn_replies_drop_both_copies_even_while_the_file_lags() {
    // How the withdrawal arrives: a refused read, a refusal without readable
    // detail, or the trust in a status reply.
    let refusals: [fn() -> Vec<Reply>; 4] = [
        || vec![status(2, Value::Null), withdrawn_refusal("b")],
        || {
            vec![
                status(2, Value::Null),
                ok(
                    json!({"code":"catalog_withdrawn","message":"","detail":{"trust":trust("withdrawn", "b", 5)}}),
                ),
            ]
        },
        || vec![ok(json!({"error":{"code":"catalog_withdrawn"}}))],
        || vec![status(1, trust("withdrawn", "b", 5))],
    ];
    for replies in refusals {
        for forced in [false, true] {
            let (reader, peer, file) = verified().await;
            replies().into_iter().for_each(|reply| peer.push(reply));
            tokio::time::advance(MINUTE).await;
            if forced {
                reader.force_catalog_refresh().await.unwrap();
            }
            assert_eq!(price(&reader).await, None);
            assert_eq!(budget(&reader), None);
            tokio::time::advance(MINUTE).await;
            assert_eq!(price(&reader).await, None, "file still names the old id");
            assert_eq!(budget(&reader), None);
            // Recovery: same version and resolve time, new id and price.
            file.set(trust("verified", "c", 300));
            peer.catalog.lock().unwrap().clear();
            peer.push(status(1, trust("verified", "c", 300)));
            peer.push(ok(page(Some("c"), 7)));
            tokio::time::advance(SEC * 2).await;
            assert_eq!(price(&reader).await, Some(7.0));
            assert_eq!(budget(&reader), Some(200_000));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn recovery_replaces_a_copy_with_the_same_version_and_resolve_time() {
    for forced in [false, true] {
        let (reader, peer, file) = verified().await;
        file.set(trust("verified", "c", 300));
        peer.push(status(1, trust("verified", "c", 300)));
        peer.push(ok(page(Some("c"), 7)));
        // Well inside the minute between status requests.
        tokio::time::advance(SEC * 2).await;
        if forced {
            reader.force_catalog_refresh().await.unwrap();
        }
        assert_eq!(price(&reader).await, Some(7.0));
        assert_eq!(peer.asked(), ["catalog.status", "catalog.get"]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_while_routing_answers_leaves_the_call_unpriced() {
    let (reader, peer, file) = verified().await;
    let watched = reader.clone();
    peer.routing.lock().unwrap().push_back((
        Some(Box::new(move || {
            file.set(trust("withdrawn", "b", 200));
            // As if another task had read the file in the meantime.
            watched
                .facts
                .catalog
                .heard(watched.facts.catalog.revision(), &Err(refusal("b")));
        })),
        ok(json!({"candidates":[]})),
    ));
    assert_eq!(price(&reader).await, None);
}

fn refusal(id: &str) -> RoutingCallError {
    withdrawn_refusal(id).unwrap_err()
}

#[tokio::test(start_paused = true)]
async fn a_slow_answer_from_routing_rereads_the_file_before_pricing() {
    let (reader, _, file) = verified().await;
    let held = reader.catalog_snapshot().await.unwrap();
    file.set(trust("withdrawn", "b", 200));
    tokio::time::advance(SEC + Duration::from_millis(1)).await;
    assert!(!reader.catalog_still_trusted(&held).await);
    // A copy taken before the withdrawal stays refused after a recovery.
    file.set(trust("verified", "c", 300));
    tokio::time::advance(SEC * 2).await;
    assert!(!reader.catalog_still_trusted(&held).await);
}

#[tokio::test(start_paused = true)]
async fn trust_that_changes_during_a_fetch_keeps_its_pages_out() {
    let (reader, peer, file) = setup(TrustReading::Missing);
    file.set(trust("verified", "a", 100));
    peer.push(status(1, trust("verified", "a", 100)));
    let writer = file.clone();
    peer.push_during(
        move || writer.set(trust("withdrawn", "b", 200)),
        ok(page(Some("a"), 3)),
    );
    assert_eq!(price(&reader).await, None);
    assert_eq!(budget(&reader), None);
}

#[tokio::test(start_paused = true)]
async fn upgrade_keeps_the_copy_without_an_id_only_until_trust_changes() {
    for (since_ms, kept) in [(0, true), (100, false)] {
        let (reader, peer, file) = setup(TrustReading::Missing);
        peer.push(status(1, Value::Null));
        peer.push(ok(page(None, 3)));
        assert_eq!(price(&reader).await, Some(3.0));
        file.set(trust("verified", "a", since_ms));
        tokio::time::advance(SEC * 2).await;
        assert_eq!(price(&reader).await, kept.then_some(3.0));
        assert_eq!(budget(&reader), kept.then_some(200_000));
        file.set(trust("verified", "c", 0));
        tokio::time::advance(SEC * 2).await;
        assert_eq!(price(&reader).await, None);
        // A page without an id is no better once trust has changed.
        peer.push(status(1, trust("verified", "c", 0)));
        peer.push(ok(page(None, 3)));
        assert!(reader.force_catalog_refresh().await.is_err());
        assert_eq!(price(&reader).await, None);
    }
}

#[tokio::test(start_paused = true)]
async fn an_older_fusiform_keeps_its_last_good_copy_without_a_trust_file() {
    let (reader, peer, _) = setup(TrustReading::Missing);
    peer.push(status(1, Value::Null));
    peer.push(ok(page(None, 3)));
    assert_eq!(price(&reader).await, Some(3.0));
    for _ in 0..3 {
        tokio::time::advance(MINUTE).await;
        assert_eq!(budget(&reader), Some(200_000));
        assert_eq!(price(&reader).await, Some(3.0));
    }
}

#[tokio::test(start_paused = true)]
async fn a_missing_file_alone_does_not_show_an_older_fusiform() {
    let (reader, peer, _) = setup(TrustReading::Missing);
    let copy = || serde_json::from_value::<Snapshot>(page(None, 3)).unwrap();
    reader.facts.catalog.check().await;
    assert!(!reader.facts.catalog.install(copy(), true));
    assert_eq!(price(&reader).await, None, "status can't answer");
    assert_eq!(peer.asked(), ["catalog.status"]);
    assert!(!reader.facts.catalog.install(copy(), true));
    peer.push(status(1, Value::Null));
    peer.push(ok(page(None, 3)));
    tokio::time::advance(MINUTE).await;
    assert_eq!(price(&reader).await, Some(3.0));
}

#[tokio::test(start_paused = true)]
async fn one_id_can_lose_trust_but_never_regain_it() {
    let (reader, peer, file) = verified().await;
    file.set(trust("withdrawn", "a", 200));
    tokio::time::advance(SEC * 2).await;
    assert_eq!(price(&reader).await, None);
    assert_eq!(budget(&reader), None);
    // A recovery always brings a new id, so this record can't be one, even
    // when Fusiform would serve the same catalog under it.
    file.set(trust("verified", "a", 300));
    for forced in [false, true] {
        peer.push(status(1, trust("verified", "a", 300)));
        peer.push(ok(page(Some("a"), 3)));
        tokio::time::advance(MINUTE).await;
        if forced {
            assert!(reader.force_catalog_refresh().await.is_err());
        }
        assert_eq!(price(&reader).await, None);
        assert_eq!(budget(&reader), None);
        peer.catalog.lock().unwrap().clear();
    }
}

#[tokio::test(start_paused = true)]
async fn a_withdrawn_file_that_disappears_keeps_refusing() {
    let (reader, peer, file) = verified().await;
    file.set(trust("withdrawn", "b", 200));
    tokio::time::advance(SEC * 2).await;
    assert_eq!(price(&reader).await, None);
    file.set_raw(TrustReading::Missing);
    for id in [None, Some("a")] {
        peer.push(status(1, Value::Null));
        peer.push(ok(page(id, 3)));
        tokio::time::advance(MINUTE).await;
        assert_eq!(price(&reader).await, None);
        assert_eq!(budget(&reader), None);
        peer.catalog.lock().unwrap().clear();
    }
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_ends_the_older_rules_even_if_later_replies_name_no_trust() {
    for refusal in [
        withdrawn_refusal("b"),
        ok(json!({"code":"catalog_withdrawn"})),
    ] {
        let (reader, peer, _) = setup(TrustReading::Missing);
        peer.push(status(1, Value::Null));
        peer.push(ok(page(None, 3)));
        assert_eq!(price(&reader).await, Some(3.0));
        peer.push(refusal);
        assert_eq!(reader.force_catalog_refresh().await, Ok(()));
        assert_eq!(price(&reader).await, None);
        for _ in 0..2 {
            peer.push(status(1, Value::Null));
            peer.push(ok(page(None, 3)));
            assert!(reader.force_catalog_refresh().await.is_err());
            assert_eq!(price(&reader).await, None);
            assert_eq!(budget(&reader), None);
            peer.catalog.lock().unwrap().clear();
            tokio::time::advance(MINUTE).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_or_unreadable_file_suspends_the_copy_until_it_reads_again() {
    for bad in [TrustReading::Missing, TrustReading::Unreadable] {
        let (reader, _, file) = verified().await;
        file.set_raw(bad);
        tokio::time::advance(SEC * 2).await;
        assert_eq!(price(&reader).await, None);
        assert_eq!(budget(&reader), None);
        file.set(trust("verified", "a", 100));
        tokio::time::advance(SEC * 2).await;
        assert_eq!(price(&reader).await, Some(3.0));
    }
}

#[tokio::test(start_paused = true)]
async fn first_release_pending_supplies_nothing_and_ends_with_the_first_release() {
    let (reader, peer, file) = setup(TrustReading::Missing);
    file.set(trust("first_release_pending", "e", 100));
    assert_eq!(price(&reader).await, None);
    assert_eq!(budget(&reader), None);
    assert_eq!(peer.asked(), [""; 0]);
    file.set(trust("verified", "a", 200));
    peer.push(status(1, trust("verified", "a", 200)));
    peer.push(ok(page(Some("a"), 3)));
    tokio::time::advance(SEC * 2).await;
    assert_eq!(price(&reader).await, Some(3.0));
}

#[tokio::test(start_paused = true)]
async fn a_status_that_disagrees_with_the_file_stops_estimates_until_they_agree() {
    let (reader, peer, file) = verified().await;
    peer.push(status(1, trust("verified", "c", 300)));
    tokio::time::advance(MINUTE).await;
    assert_eq!(price(&reader).await, None);
    assert_eq!(budget(&reader), None);
    file.set(trust("verified", "c", 300));
    peer.push(status(1, trust("verified", "c", 300)));
    peer.push(ok(page(Some("c"), 7)));
    tokio::time::advance(SEC * 2).await;
    assert_eq!(price(&reader).await, Some(7.0));
}

#[tokio::test(start_paused = true)]
async fn late_replies_and_file_reads_do_not_undo_a_newer_change() {
    // A status sent before the recovery, answered after another task saw it.
    let (reader, peer, file) = verified().await;
    let (watched, writer) = (reader.facts.catalog.clone(), file.clone());
    tokio::time::advance(MINUTE).await;
    peer.push_during(
        move || {
            writer.set(trust("verified", "c", 300));
            // The scripted file answers at once, so this poll finishes the read.
            let mut check = Box::pin(async move { watched.recheck().await });
            let waker = std::task::Waker::noop();
            assert!(check
                .as_mut()
                .poll(&mut std::task::Context::from_waker(waker))
                .is_ready());
        },
        status(1, trust("verified", "a", 100)),
    );
    peer.push(ok(page(Some("c"), 7)));
    assert_eq!(price(&reader).await, Some(7.0));
    // An answer about trust the file has already moved past.
    peer.push(status(1, trust("withdrawn", "a", 100)));
    tokio::time::advance(MINUTE).await;
    assert_eq!(price(&reader).await, Some(7.0));

    // A file read that took its value before a withdrawal was heard.
    let (reader, _, file) = verified().await;
    let watched = reader.facts.catalog.clone();
    file.set(trust("verified", "d", 150));
    *file.during_read.lock().unwrap() = Some(Box::new(move || {
        watched.heard(watched.revision(), &Err(refusal("b")));
    }));
    let reads = file.reads();
    tokio::time::advance(SEC * 2).await;
    reader.facts.catalog.check().await;
    assert_eq!(file.reads(), reads + 2, "the overlapped read is repeated");
    assert_eq!(budget(&reader), None);
}

#[tokio::test(start_paused = true)]
async fn the_budget_reader_never_waits_and_refreshes_trust_in_the_background() {
    let (reader, peer, file) = verified().await;
    let reads = file.reads();
    assert_eq!(budget(&reader), Some(200_000));
    tokio::time::advance(SEC * 2).await;
    assert_eq!(budget(&reader), None);
    assert_eq!(file.reads(), reads, "the caller itself reads no file");
    tokio::task::yield_now().await;
    assert_eq!(file.reads(), reads + 1);
    assert_eq!(budget(&reader), Some(200_000));
    assert_eq!(peer.asked(), [""; 0]);
}

#[tokio::test(start_paused = true)]
async fn a_malformed_status_trust_ends_the_older_rules_for_a_copy_without_an_id() {
    let (reader, peer, _) = setup(TrustReading::Missing);
    peer.push(status(1, Value::Null));
    peer.push(ok(page(None, 3)));
    assert_eq!(price(&reader).await, Some(3.0));
    peer.push(status(1, trust("some_later_state", "a", 0)));
    tokio::time::advance(MINUTE).await;
    assert_eq!(price(&reader).await, None);
    assert_eq!(budget(&reader), None);
}

fn write_trust(data_dir: &Path, bytes: impl AsRef<[u8]>) {
    let path = data_dir.join("fusiform").join("catalog-trust.json");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_trust_file_on_disk_decides_whether_the_copy_is_used() {
    let data = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let peer = Arc::new(Peer::default());
    let mut reader = LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(peer.clone())));
    reader.facts = Arc::new(CatalogCache::trusting(data.path()));
    // No file and a status without trust: an older Fusiform.
    peer.push(status(1, Value::Null));
    peer.push(ok(page(None, 2)));
    assert_eq!(price(&reader).await, Some(2.0));

    write_trust(data.path(), trust("verified", "a", 0).to_string());
    tokio::time::advance(SEC * 2).await;
    assert_eq!(
        price(&reader).await,
        Some(2.0),
        "the same catalog, upgraded"
    );

    write_trust(data.path(), trust("withdrawn", "b", 200).to_string());
    tokio::time::advance(SEC * 2).await;
    assert_eq!(price(&reader).await, None);

    write_trust(data.path(), trust("verified", "c", 300).to_string());
    tokio::time::advance(SEC * 2).await;
    peer.push(status(1, trust("verified", "c", 300)));
    peer.push(ok(page(Some("c"), 3)));
    assert_eq!(price(&reader).await, Some(3.0));

    write_trust(data.path(), "{");
    tokio::time::advance(SEC * 2).await;
    assert_eq!(
        price(&reader).await,
        None,
        "a damaged file confirms nothing"
    );
}

#[tokio::test(start_paused = true)]
async fn a_damaged_first_trust_file_stops_a_copy_from_an_older_fusiform() {
    let data = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let peer = Arc::new(Peer::default());
    let mut reader = LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(peer.clone())));
    reader.facts = Arc::new(CatalogCache::trusting(data.path()));
    peer.push(status(1, Value::Null));
    peer.push(ok(page(None, 2)));
    assert_eq!(price(&reader).await, Some(2.0));
    // Only a Fusiform that publishes trust writes this file, so an unreadable
    // one must not pass as the missing file of an older version.
    write_trust(data.path(), "{");
    tokio::time::advance(SEC * 2).await;
    assert_eq!(price(&reader).await, None);
}

#[tokio::test]
async fn a_production_recorder_reads_the_file_in_its_data_directory() {
    let data = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    write_trust(data.path(), trust("withdrawn", "b", 200).to_string());
    let recorder = |data_dir| {
        LazyRoutingCooldownRecorder::new(data.path().join("none"), data.path().into(), data_dir)
    };
    let reading = recorder(Some(data.path()));
    reading.facts.catalog.check().await;
    assert_eq!(reading.facts.catalog.trust_id(), Some(full("b")));
    let without = recorder(None);
    without.facts.catalog.check().await;
    assert_eq!(without.facts.catalog.trust_id(), None);
}

#[test]
fn trust_records_need_a_known_format_state_and_id() {
    assert!(TrustRecord::parse(&trust("verified", "a", 0)).is_some());
    for (field, value) in [
        ("format", json!("cortexkit-catalog-trust/v2")),
        ("state", json!("other")),
        ("id", json!("")),
        ("id", json!("a".repeat(31))),
        ("id", json!("A".repeat(32))),
        ("since_ms", json!("0")),
    ] {
        let mut record = trust("verified", "a", 0);
        record[field] = value;
        assert!(TrustRecord::parse(&record).is_none(), "accepted {field}");
    }
}

/// Fetch with pages whose trust ids are `ids`, and return the outcome with the
/// tokens requested. Every page but those marked `last` names a next page.
async fn paged(ids: &[(Option<&str>, bool)]) -> (Result<Snapshot, RoutingCallError>, usize) {
    let peer = Peer::default();
    for (index, (id, last)) in ids.iter().enumerate() {
        let mut page = page(*id, 1);
        page["models"] = json!({format!("m/{index}"):{"existence":"present"}});
        if !last {
            page["next_page_token"] = json!(format!("t{index}"));
        }
        peer.push(ok(page));
    }
    let result = get(&peer).await;
    (result, peer.asked().len())
}

#[tokio::test]
async fn pages_with_different_trust_restart_from_page_one_a_bounded_number_of_times() {
    for (first, second) in [(Some("a"), Some("b")), (None, Some("b")), (Some("a"), None)] {
        // The restarted fetch keeps nothing from the abandoned one.
        let (result, asked) = paged(&[
            (first, false),
            (second, true),
            (second, false),
            (second, true),
        ])
        .await;
        let snapshot = result.unwrap();
        assert_eq!(snapshot.trust_id, second.map(full));
        assert_eq!(snapshot.models.keys().collect::<Vec<_>>(), ["m/2", "m/3"]);
        assert_eq!(asked, 4);
        let (result, asked) = paged(&[(first, false), (second, true)].repeat(6)).await;
        assert!(result.is_err());
        assert_eq!(asked, 8, "one fetch and three restarts");
    }
}
