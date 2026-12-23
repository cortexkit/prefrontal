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
    store.acknowledge_attribution_cursor(4).unwrap();

    assert_eq!(store.prune_attribution_facts(NOW).unwrap(), 1);
    let page = store.attribution_read(0, 100).unwrap();
    assert_eq!(
        page.facts.iter().map(|f| f.seq).collect::<Vec<_>>(),
        [1, 2, 4, 5, 6]
    );
    assert_eq!((page.next.as_str(), page.through), ("6", 6));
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
        [2, 3]
    );
    write(&store, [session("new", None, NOW)]);
    assert_eq!(store.attribution_read(3, 100).unwrap().facts[0].seq, 4);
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
    assert_eq!(store.attribution_read(0, 100).unwrap().facts[0].seq, 3);
}
