use super::{reaper::Root, ChildTree, NativeChild, Reap, StopPolicy, TermStep};
use std::{
    io,
    process::ExitStatus,
    thread,
    time::{Duration, Instant},
};

pub(crate) fn new_unix<C: NativeChild>(child: C, kill_on_drop: bool) -> ChildTree<C> {
    ChildTree {
        pid: child.pid(),
        child: Root::new(child, kill_on_drop),
        status: None,
    }
}

pub(super) fn process_is_alive(pid: u32) -> bool {
    // Do not reinterpret a value outside pid_t's range as a process group.
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return true;
    };
    // SAFETY: signal 0 only probes liveness.
    (unsafe { libc::kill(pid, 0) == 0 })
        || io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

fn signal(pid: libc::pid_t, signal: libc::c_int) -> io::Result<()> {
    // SAFETY: callers pass a checked positive pid or its negation for a group.
    if unsafe { libc::kill(pid, signal) } == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        return Ok(());
    }
    Err(error)
}

fn positive_pid(pid: u32) -> io::Result<libc::pid_t> {
    libc::pid_t::try_from(pid)
        .ok()
        .filter(|pid| *pid > 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid process ID"))
}

fn wait_until(
    bound: Duration,
    poll: Duration,
    mut ready: impl FnMut() -> io::Result<bool>,
) -> io::Result<bool> {
    let start = Instant::now();
    loop {
        if ready()? {
            return Ok(true);
        }
        let remaining = bound.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return Ok(false);
        }
        thread::sleep(remaining.min(poll));
    }
}

pub(super) fn root_exited<C>(tree: &ChildTree<C>) -> io::Result<bool> {
    if tree.status.is_some() {
        return Ok(true);
    }
    let pid = positive_pid(tree.pid)?;
    loop {
        // The kernel may leave siginfo untouched if there is no status to report.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: info is writable storage and pid identifies the direct child.
        // WNOWAIT observes exit without releasing the pid for reuse.
        let waited = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if waited == 0 {
            return Ok(info.si_signo != 0);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

fn signal_group<C>(tree: &ChildTree<C>, sig: libc::c_int) -> io::Result<()> {
    // A cached native wait status means the group number is no longer ours to
    // signal. Callers that may have to kill descendants use root_exited().
    if tree.status.is_some() {
        return Ok(());
    }
    // Fail closed rather than signaling if waitid says this is not our child.
    root_exited(tree)?;
    let group = positive_pid(tree.pid)?;
    let result = signal(-group, sig);
    #[cfg(target_os = "macos")]
    if result
        .as_ref()
        .is_err_and(|error| error.raw_os_error() == Some(libc::EPERM))
        && macos_group_has_only_zombies(tree.pid)
    {
        // The macOS kernel (XNU) skips zombies when signaling a group. If no
        // process receives the signal, EPERM can mean zombies or a real denial.
        return Ok(());
    }
    result
}

#[cfg(target_os = "macos")]
fn macos_group_has_only_zombies(group: u32) -> bool {
    // XNU's <sys/proc_info.h> defines this selector; libc does not expose it.
    const PROC_PGRP_ONLY: u32 = 2;
    const PID_SIZE: libc::c_int = size_of::<libc::pid_t>() as libc::c_int;
    // SAFETY: a null buffer asks libproc for a size in bytes.
    let capacity = unsafe { libc::proc_listpids(PROC_PGRP_ONLY, group, std::ptr::null_mut(), 0) };
    if capacity <= 0 || capacity % PID_SIZE != 0 {
        return false;
    }
    let mut members = vec![0 as libc::pid_t; (capacity / PID_SIZE) as usize];
    // SAFETY: members is writable for capacity bytes.
    let read = unsafe {
        libc::proc_listpids(PROC_PGRP_ONLY, group, members.as_mut_ptr().cast(), capacity)
    };
    // Zero can mean a failed query. A full buffer might omit other members.
    if read <= 0 || read >= capacity || read % PID_SIZE != 0 {
        return false;
    }
    members[..(read / PID_SIZE) as usize].iter().all(|&pid| {
        let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
        let size = size_of::<libc::proc_bsdinfo>() as libc::c_int;
        // SAFETY: info is writable for size bytes; arg=1 includes zombies.
        let read = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                1,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if read != size {
            return false;
        }
        // SAFETY: libproc returned a complete proc_bsdinfo.
        let info = unsafe { info.assume_init() };
        info.pbi_pgid == group && info.pbi_status == libc::SZOMB
    })
}

pub(super) fn request_term<C>(tree: &ChildTree<C>) -> io::Result<()> {
    signal_group(tree, libc::SIGTERM)
}

pub(super) fn stop<C: NativeChild>(
    tree: ChildTree<C>,
    policy: StopPolicy,
) -> io::Result<Option<ExitStatus>> {
    if let Some(status) = tree.status {
        return Ok(Some(status));
    }
    run_stop(tree, policy)
}

trait StopTarget {
    fn signal_group(&self, signal: libc::c_int) -> io::Result<()>;
    fn sleep(&self, time: Duration);
    fn wait_for_root(&self, bound: Duration, poll: Duration) -> io::Result<()>;
    fn kill_root(&mut self) -> io::Result<()>;
    fn reap(self, reap: Reap) -> io::Result<Option<ExitStatus>>;
}

fn run_stop(mut tree: impl StopTarget, policy: StopPolicy) -> io::Result<Option<ExitStatus>> {
    let term_result = (|| -> io::Result<()> {
        match policy.term {
            TermStep::None => (),
            TermStep::Sleep(time) => {
                tree.signal_group(libc::SIGTERM)?;
                tree.sleep(time);
            }
            TermStep::Wait { bound, poll } => {
                tree.signal_group(libc::SIGTERM)?;
                tree.wait_for_root(bound, poll)?;
            }
        }
        Ok(())
    })();
    let group_kill = tree.signal_group(libc::SIGKILL);
    let root_kill = if policy.kill_root {
        // A child can have moved into another group. Try the native kill
        // even if the group signal failed.
        tree.kill_root()
    } else {
        Ok(())
    };
    if let Err(error) = root_kill.and(group_kill) {
        // A failed signal does not release wait ownership. The root may
        // already be waitable, or may still be alive if signaling was denied.
        let _ = tree.reap(Reap::Detached);
        return Err(error);
    }
    let status = tree.reap(policy.reap)?;
    term_result?;
    Ok(status)
}

impl<C: NativeChild> StopTarget for ChildTree<C> {
    fn signal_group(&self, signal: libc::c_int) -> io::Result<()> {
        signal_group(self, signal)
    }
    fn sleep(&self, time: Duration) {
        thread::sleep(time);
    }
    fn wait_for_root(&self, bound: Duration, poll: Duration) -> io::Result<()> {
        wait_until(bound, poll, || root_exited(self)).map(|_| ())
    }
    fn kill_root(&mut self) -> io::Result<()> {
        // Do not signal the native child's stored pid if waitid can no
        // longer establish that it belongs to an unreaped child of ours.
        root_exited(self)?;
        match self.child.kill() {
            Err(e) if e.raw_os_error() == Some(libc::ESRCH) => Ok(()),
            result => result,
        }
    }
    fn reap(mut self, reap: Reap) -> io::Result<Option<ExitStatus>> {
        match reap {
            Reap::Unbounded => return self.child.wait_blocking().map(Some),
            Reap::Bounded { bound, poll } => {
                if wait_until(bound, poll, || {
                    self.status = self.child.try_wait()?;
                    Ok(self.status.is_some())
                })? {
                    return Ok(self.status);
                }
            }
            Reap::Detached => (),
        }
        self.child.reap_later();
        Ok(None)
    }
}

// These tests pin the signal ordering and wait bounds of the named Unix callers.
#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::RefCell, sync::mpsc};

    #[derive(Debug, PartialEq, Eq)]
    enum Event {
        TermGroup,
        Sleep(Duration),
        WaitWithoutReaping(Duration, Duration),
        KillGroup,
        KillRoot,
        Reap(Reap),
    }

    struct Recorder<'a>(&'a RefCell<Vec<Event>>);

    impl StopTarget for Recorder<'_> {
        fn signal_group(&self, signal: libc::c_int) -> io::Result<()> {
            self.0.borrow_mut().push(match signal {
                libc::SIGTERM => Event::TermGroup,
                libc::SIGKILL => Event::KillGroup,
                signal => panic!("unexpected group signal {signal}"),
            });
            Ok(())
        }
        fn sleep(&self, time: Duration) {
            self.0.borrow_mut().push(Event::Sleep(time));
        }
        fn wait_for_root(&self, bound: Duration, poll: Duration) -> io::Result<()> {
            self.0
                .borrow_mut()
                .push(Event::WaitWithoutReaping(bound, poll));
            Ok(())
        }
        fn kill_root(&mut self) -> io::Result<()> {
            self.0.borrow_mut().push(Event::KillRoot);
            Ok(())
        }
        fn reap(self, reap: Reap) -> io::Result<Option<ExitStatus>> {
            self.0.borrow_mut().push(Event::Reap(reap));
            Ok(None)
        }
    }

    fn pin(site: &str, policy: StopPolicy, expected: &[Event]) {
        let events = RefCell::new(Vec::new());
        run_stop(Recorder(&events), policy).unwrap();
        assert_eq!(events.into_inner(), expected, "{site}");
    }

    #[test]
    fn worktree_git_stop_reaps_even_when_group_signal_fails() {
        // Darwin can return EPERM when the only member of a group is a
        // zombie. Inject that error to cover the case where the system can't
        // confirm that all group members have exited.
        struct GroupDenied(ChildTree<std::process::Child>);
        impl StopTarget for GroupDenied {
            fn signal_group(&self, signal: libc::c_int) -> io::Result<()> {
                assert_eq!(signal, libc::SIGKILL);
                Err(io::Error::from_raw_os_error(libc::EPERM))
            }
            fn sleep(&self, _: Duration) {
                unreachable!();
            }
            fn wait_for_root(&self, _: Duration, _: Duration) -> io::Result<()> {
                unreachable!();
            }
            fn kill_root(&mut self) -> io::Result<()> {
                // The Git root was observed to exit, so no signal is needed.
                assert!(self.0.root_exited()?);
                Ok(())
            }
            fn reap(self, policy: Reap) -> io::Result<Option<ExitStatus>> {
                self.0.reap(policy)
            }
        }

        let git = crate::Command::git()
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .spawn_tree()
            .unwrap();
        let pid = git.pid;
        assert!(
            wait_until(Duration::from_secs(5), Duration::from_millis(5), || {
                git.root_exited()
            })
            .unwrap()
        );
        let error = run_stop(GroupDenied(git), StopPolicy::BOUNDED_PROCESS).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EPERM));
        assert!(no_child(pid).unwrap(), "Git child {pid} is still waitable");
    }

    fn no_child(pid: u32) -> io::Result<bool> {
        let mut info = std::mem::MaybeUninit::uninit();
        // This checks the recorded child's wait ownership without reaping it.
        let result = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                info.as_mut_ptr(),
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if result == 0 {
            return Ok(false);
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::ECHILD) => Ok(true),
            Some(libc::EINTR) => Ok(false),
            _ => Err(error),
        }
    }

    #[test]
    fn dropping_live_git_root_reaps_it_after_stdin_closes() {
        let child = crate::Command::git()
            .arg("hash-object")
            .arg("--stdin")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .spawn_tree()
            .unwrap();
        let pid = child.pid;
        assert!(!child.root_exited().unwrap(), "Git must be waiting for EOF");
        drop(child);

        assert!(
            wait_until(Duration::from_secs(5), Duration::from_millis(5), || {
                no_child(pid)
            })
            .unwrap(),
            "Git child {pid} was not reaped"
        );
    }

    #[cfg(target_os = "macos")] // Darwin's group signal treats a zombie-only group as EPERM.
    #[test]
    fn macos_stops_and_reaps_a_zombie_only_group() {
        let child = crate::Command::new("/usr/bin/false").spawn_tree().unwrap();
        assert!(
            wait_until(Duration::from_secs(5), Duration::from_millis(5), || {
                child.root_exited()
            })
            .unwrap(),
            "root did not exit"
        );

        // Leave the root waitable so it still holds the group's ID. The
        // fixture starts no other processes, so only its zombie can remain.
        let term = child.request_term();
        let status = child.stop(StopPolicy::HARNESS);
        term.expect("SIGTERM to the zombie-only group should be a no-op");
        assert_eq!(status.unwrap().unwrap().code(), Some(1));
    }

    #[test]
    fn unix_stop_policies_pin_previous_call_sites() {
        use Event::*;

        for site in [
            "bounded_process",
            "changed_text/capture",
            "worker_liveness/stall_watchdog",
            "module_bash",
            "legacy_bash",
            "worktree git supervision",
        ] {
            pin(
                site,
                StopPolicy::BOUNDED_PROCESS,
                &[
                    KillGroup,
                    KillRoot,
                    Reap(super::Reap::Bounded {
                        bound: Duration::from_millis(500),
                        poll: Duration::from_millis(5),
                    }),
                ],
            );
        }
        pin(
            "command_deadline",
            StopPolicy::COMMAND_DEADLINE,
            &[
                TermGroup,
                Sleep(Duration::from_millis(100)),
                KillGroup,
                KillRoot,
                Reap(super::Reap::Unbounded),
            ],
        );
        pin(
            "forwarding_provider/reader_tools",
            StopPolicy::READER_TOOLS,
            &[KillGroup, KillRoot, Reap(super::Reap::Unbounded)],
        );
        pin(
            "worktree_prepare",
            StopPolicy::WORKTREE_PREPARE,
            &[KillGroup, Reap(super::Reap::Unbounded)],
        );
        pin(
            "graceful stop",
            StopPolicy::HARNESS,
            &[
                TermGroup,
                WaitWithoutReaping(Duration::from_secs(2), Duration::from_millis(25)),
                KillGroup,
                KillRoot,
                Reap(super::Reap::Unbounded),
            ],
        );
        pin(
            "test daemon",
            StopPolicy::TEST_DAEMON,
            &[
                TermGroup,
                WaitWithoutReaping(Duration::from_secs(5), Duration::from_millis(10)),
                KillGroup,
                KillRoot,
                Reap(super::Reap::Detached),
            ],
        );
    }

    #[test]
    fn unix_bounded_reap_counts_an_unreaped_child_until_it_exits() {
        struct Wedged(mpsc::Receiver<()>);
        impl NativeChild for Wedged {
            fn pid(&self) -> u32 {
                1
            }
            fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
                use std::os::unix::process::ExitStatusExt;
                Ok(self.0.try_recv().ok().map(|()| ExitStatus::from_raw(0)))
            }
            fn kill(&mut self) -> io::Result<()> {
                Ok(())
            }
            fn wait_blocking(&mut self) -> io::Result<ExitStatus> {
                unreachable!("bounded reaping polls without blocking")
            }
            fn close_pipes(&mut self) {}
        }

        assert_eq!(crate::unreaped_children(), 0);
        let (exit, exited) = mpsc::channel();
        assert_eq!(
            new_unix(Wedged(exited), false)
                .reap(Reap::Bounded {
                    bound: Duration::from_millis(20),
                    poll: Duration::from_millis(5),
                })
                .unwrap(),
            None
        );
        assert_eq!(crate::unreaped_children(), 1);
        exit.send(()).unwrap();
        assert!(
            wait_until(Duration::from_secs(5), Duration::from_millis(5), || {
                Ok(crate::unreaped_children() == 0)
            })
            .unwrap()
        );
    }
}
