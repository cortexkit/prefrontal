use super::*;

const DAY: i64 = 86_400_000;
const NOW: i64 = 40 * DAY;

fn store(label: &str) -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new(label);
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir)
}

fn session(id: &str, parent: Option<Subject>, at: i64) -> Fact {
    session_fact(
        session_subject("broca", "claude-code", id),
        None,
        parent,
        "head",
        None,
        None,
        at,
        at,
    )
}

fn write(store: &AlfonsoCoreStore, facts: impl IntoIterator<Item = Fact>) {
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for fact in facts {
                assert!(insert(&tx, fact)?);
            }
            tx.commit()
        })
        .unwrap();
}

#[test]
fn attribution_retention_keeps_recent_descendants_and_unacknowledged_subjects() {
    let store = store("attribution-retention-activity-and-cursor");
    let head = session("head", None, 0);
    let consult = session("consult", Some(head.subject.clone()), 0);
    let mut run = session("run", Some(consult.subject.clone()), NOW - 2 * DAY);
    run.subject = run_subject(&consult.subject, "recent-run");
    let expired = session("expired", None, 0);
    let gone = expired.subject.clone();
    write(
        &store,
        [
            head,
            consult,
            expired,
            run,
            session("unacknowledged", None, 0),
            session("tail", None, NOW),
        ],
    );
    let before = store.attribution_read(0, 100).unwrap();
    store.acknowledge_attribution_cursor(NOW + 1).unwrap();
    assert_eq!(
        store.prune_attribution_facts(NOW).unwrap(),
        0,
        "a position this store doesn't have says nothing about its facts"
    );
    let run_seq = NOW - 2 * DAY;
    store.acknowledge_attribution_cursor(run_seq).unwrap();

    assert_eq!(store.prune_attribution_facts(NOW).unwrap(), 1);
    let page = store.attribution_read(0, 100).unwrap();
    assert_eq!(
        page.facts.iter().map(|f| f.seq).collect::<Vec<_>>(),
        [1, 2, run_seq, run_seq + 1, NOW]
    );
    assert_eq!((page.next, page.through), (NOW.to_string(), NOW));
    assert_eq!(
        serde_json::to_vec(&page.facts[3]).unwrap(),
        serde_json::to_vec(&before.facts[4]).unwrap()
    );
    store
        .with_read(|conn| {
            assert!(!conn
                .prepare("SELECT 1 FROM attribution_subject_activity WHERE subject_key=?1")?
                .exists([key(&gone)?])?);
            Ok(())
        })
        .unwrap();
}

#[test]
fn attribution_retention_uses_age_alone_without_acknowledgment_and_keeps_watermark() {
    let store = store("attribution-retention-watermark");
    write(
        &store,
        [
            session("old", None, 0),
            session("exactly-thirty-days", None, NOW - 30 * DAY),
            session("last", None, 0),
        ],
    );
    assert_eq!(store.prune_attribution_facts(NOW).unwrap(), 1);
    let remaining = store.attribution_read(0, 100).unwrap();
    assert_eq!(
        remaining.facts.iter().map(|f| f.seq).collect::<Vec<_>>(),
        [NOW - 30 * DAY, NOW - 30 * DAY + 1]
    );
    write(&store, [session("new", None, NOW)]);
    assert_eq!(
        store
            .attribution_read(remaining.through, 100)
            .unwrap()
            .facts[0]
            .seq,
        NOW
    );
    assert_eq!(store.prune_attribution_facts(NOW).unwrap(), 1);
}

#[test]
fn attribution_retention_deletes_whole_same_subject_supersession_chains() {
    let store = store("attribution-retention-supersession");
    let first = session("corrected", None, 0);
    write(&store, [first.clone()]);
    let previous = store.attribution_read(0, 100).unwrap().facts[0]
        .fact_id
        .clone();
    let mut wrong_subject = session("wrong", None, 1);
    wrong_subject.supersedes = Some(previous.clone());
    assert!(store.with_conn(|conn| insert(conn, wrong_subject)).is_err());

    let mut correction = first;
    correction.supersedes = Some(previous);
    correction.recorded_at_ms = 1;
    write(&store, [correction, session("tail", None, NOW)]);
    store.acknowledge_attribution_cursor(1).unwrap();
    assert_eq!(store.prune_attribution_facts(NOW).unwrap(), 0);
    store.acknowledge_attribution_cursor(2).unwrap();
    assert_eq!(store.prune_attribution_facts(NOW).unwrap(), 2);
    assert_eq!(store.attribution_read(0, 100).unwrap().facts[0].seq, NOW);
}

fn data_version(conn: &rusqlite::Connection) -> i64 {
    conn.query_row("PRAGMA data_version", [], |row| row.get(0))
        .unwrap()
}

#[test]
fn a_retention_walk_that_finds_nothing_writes_nothing_and_then_waits_a_day() {
    let dir = crate::ScratchDir::new("attribution-retention-idle-walk");
    let path = dir.join("store.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "attribution-retention-idle-walk",
        path.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    write(
        &store,
        (0..600).map(|n| session(&format!("fresh-{n:03}"), None, NOW)),
    );
    // Another connection's data version changes with every commit to the store.
    let observer = rusqlite::Connection::open(&path).unwrap();
    let before = data_version(&observer);
    let mut walk = RetentionWalk::default();
    let mut passes = 0;
    while walk.is_due(NOW) {
        assert_eq!(
            store.walk_attribution_subjects(&mut walk, NOW, 40).unwrap(),
            0
        );
        passes += 1;
        assert!(passes < 10, "the walk over 600 subjects never ended");
    }
    assert!(passes > 1, "the walk must continue where a pass stopped");
    assert_eq!(
        data_version(&observer),
        before,
        "a walk that deletes nothing must not commit"
    );
    assert!(!walk.is_due(NOW + DAY - 1));
    assert!(walk.is_due(NOW + DAY));
    assert!(walk.is_due(NOW - 1), "a clock set back must not stop walks");
}

#[test]
fn scheduled_attribution_retention_walks_once_a_day() {
    let store = store("attribution-retention-schedule");
    write(
        &store,
        [session("old", None, 0), session("tail", None, NOW)],
    );
    assert_eq!(store.prune_scheduled_attribution_facts(NOW).unwrap(), 1);
    assert_eq!(store.prune_scheduled_attribution_facts(NOW).unwrap(), 0);
    write(
        &store,
        [session("old-2", None, 0), session("tail-2", None, NOW)],
    );
    assert_eq!(
        store
            .prune_scheduled_attribution_facts(NOW + DAY - 1)
            .unwrap(),
        0,
        "the last walk ended less than a day ago"
    );
    assert_eq!(
        store.prune_scheduled_attribution_facts(NOW + DAY).unwrap(),
        1
    );
}

/// A pass stops when its writes are used up. The next one must go on with the
/// subject after the last judged one, although the page held more.
#[test]
fn attribution_retention_resumes_inside_a_page_of_expired_subjects() {
    let store = store("attribution-retention-resume");
    write(
        &store,
        (0..2_500)
            .map(|n| session(&format!("old-{n:04}"), None, 0))
            .chain([session("tail", None, NOW)]),
    );
    let mut walk = RetentionWalk::default();
    let mut deleted = Vec::new();
    while walk.is_due(NOW) {
        deleted.push(
            store
                .walk_attribution_subjects(&mut walk, NOW, 10_000)
                .unwrap(),
        );
        assert!(deleted.len() < 10, "the walk never ended: {deleted:?}");
    }
    assert_eq!(deleted, [2_048, 452]);
    let left = store.attribution_read(0, 100).unwrap();
    assert_eq!(left.facts.iter().map(|f| f.seq).collect::<Vec<_>>(), [NOW]);
}

/// Between the read of a page and the delete, a subject can become active again, here
/// through a new child. The delete judges it once more and keeps its facts.
#[test]
fn attribution_retention_keeps_a_subject_that_became_active_after_the_read() {
    let store = store("attribution-retention-recheck");
    let revived = session("revived", None, 0);
    let parent = revived.subject.clone();
    write(
        &store,
        [
            revived,
            session("idle", None, 0),
            session("tail", None, NOW),
        ],
    );
    let cutoff = NOW - 30 * DAY;
    let page = store
        .with_read(|conn| retention::walk_page(conn, "", cutoff, 100))
        .unwrap();
    assert_eq!(page.due.len(), 2);
    write(&store, [session("child", Some(parent), NOW - DAY)]);

    let (deleted, judged) = store
        .with_conn(|conn| retention::delete_due(conn, &page.due, cutoff))
        .unwrap();
    assert_eq!((deleted, judged), (1, 2));
    let left = store.attribution_read(0, 100).unwrap();
    assert_eq!(
        left.facts.iter().map(|f| f.seq).collect::<Vec<_>>(),
        [1, NOW, NOW + 1],
        "the revived subject keeps its fact"
    );
}
