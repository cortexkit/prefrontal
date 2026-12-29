use super::{cached_containment, CommitKeyedCache, ContainmentVerdict};
use crate::git_policy::work_list_git::{with_deadline, GitFailure};
use std::sync::{mpsc, Mutex, OnceLock};
use std::time::{Duration, Instant};

#[test]
fn delivery_probe_defers_while_reclaim_computes_the_same_verdict() {
    static CACHE: OnceLock<Mutex<CommitKeyedCache<ContainmentVerdict>>> = OnceLock::new();
    let (entered, computing) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let (answered, result) = mpsc::channel();
    let tip = "a".repeat(40);
    let target = "b".repeat(40);
    std::thread::scope(|scope| {
        let (tip, target) = (tip.as_str(), target.as_str());
        scope.spawn(move || {
            cached_containment(&CACHE, "flight-fixture", tip, target, None, |_, _, _| {
                entered.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(3)).unwrap();
                Ok(None)
            })
            .unwrap()
        });
        computing.recv_timeout(Duration::from_secs(2)).unwrap();
        scope.spawn(move || {
            let (_, failure) = with_deadline(Instant::now() + Duration::from_secs(1), || {
                cached_containment(&CACHE, "flight-fixture", tip, target, None, |_, _, _| {
                    panic!("a list probe must not duplicate a live computation")
                })
            });
            answered.send(failure).unwrap();
        });
        let before_reclaim = result.recv_timeout(Duration::from_secs(1));
        release.send(()).unwrap();
        assert!(matches!(before_reclaim, Ok(Some(GitFailure::TimedOut))));
    });
}
