use std::{
    io,
    process::ExitStatus,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

#[cfg(unix)]
mod reaper;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;
#[cfg(unix)]
pub(crate) use unix::new_unix;
#[cfg(windows)]
pub(crate) use windows::{new_windows, Job};

/// What to do before forcing the tree to stop. On Windows there is no
/// equivalent of the Unix group SIGTERM; only the sleep or wait is applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TermStep {
    None,
    Sleep(Duration),
    Wait { bound: Duration, poll: Duration },
}

/// How long to wait synchronously after forcing the tree to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reap {
    Unbounded,
    Bounded { bound: Duration, poll: Duration },
    Detached,
}

/// Stop timing and whether Unix also kills the root via its native handle.
/// `command_deadline`, `forwarding_provider::reader_tools` and
/// `worktree_prepare` wait without a reap bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StopPolicy {
    pub term: TermStep,
    pub kill_root: bool,
    pub reap: Reap,
}

impl StopPolicy {
    /// Also used by changed-text capture, stall-watchdog probes, `module_bash`,
    /// `legacy_bash`, and worktree git supervision.
    pub const BOUNDED_PROCESS: Self = Self {
        term: TermStep::None,
        kill_root: true,
        reap: Reap::Bounded {
            bound: Duration::from_millis(500),
            poll: Duration::from_millis(5),
        },
    };
    pub const COMMAND_DEADLINE: Self = Self {
        term: TermStep::Sleep(Duration::from_millis(100)),
        // A private group is enough for tree shutdown, but unlike a session
        // leader the root can move groups. Signal it separately if needed.
        kill_root: true,
        reap: Reap::Unbounded,
    };
    pub const READER_TOOLS: Self = Self {
        term: TermStep::None,
        kill_root: true,
        reap: Reap::Unbounded,
    };
    pub const WORKTREE_PREPARE: Self = Self {
        term: TermStep::None,
        kill_root: false,
        reap: Reap::Unbounded,
    };
    /// Lets the tree end by itself before it is forced to stop.
    pub const HARNESS: Self = Self {
        term: TermStep::Wait {
            bound: Duration::from_secs(2),
            poll: Duration::from_millis(25),
        },
        kill_root: true,
        reap: Reap::Unbounded,
    };
    pub const TEST_DAEMON: Self = Self {
        term: TermStep::Wait {
            bound: Duration::from_secs(5),
            poll: Duration::from_millis(10),
        },
        kill_root: true,
        reap: Reap::Detached,
    };
}

/// A process tree with a standard or Tokio native child as its root.
/// On Windows, dropping the tree closes its job and ends surviving members.
/// On Unix, dropping a tree reaps its root without signaling the group. Tokio
/// still kills the root if the caller explicitly selected `kill_on_drop`.
#[derive(Debug)]
pub struct ChildTree<C> {
    // On Windows close the job before dropping the root child handle.
    #[cfg(windows)]
    job: Job,
    #[cfg(windows)]
    child: C,
    #[cfg(unix)]
    child: reaper::Root<C>,
    #[cfg(unix)]
    pid: u32,
    status: Option<ExitStatus>,
}

static UNREAPED: AtomicUsize = AtomicUsize::new(0);

/// Number of stopped trees still being reaped by background waiters.
pub fn unreaped_children() -> usize {
    UNREAPED.load(Ordering::Acquire)
}

struct Counted;

impl Counted {
    fn new() -> Self {
        UNREAPED.fetch_add(1, Ordering::AcqRel);
        Self
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        UNREAPED.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(windows)]
fn reap_in_background(wait: impl FnOnce() + Send + 'static) -> io::Result<()> {
    let counted = Counted::new();
    std::thread::Builder::new()
        .name("process-tree-reaper".into())
        .spawn(move || {
            let _counted = counted;
            wait();
        })?;
    Ok(())
}

/// A failed or inconclusive probe keeps the pid protected.
pub fn process_is_alive(pid: u32) -> bool {
    #[cfg(unix)]
    return unix::process_is_alive(pid);
    #[cfg(windows)]
    return super::windows::process_is_alive(pid);
}

pub(crate) trait NativeChild: Send + 'static {
    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>>;
    #[cfg(unix)]
    fn pid(&self) -> u32;
    fn kill(&mut self) -> io::Result<()>;
    #[cfg(unix)]
    fn wait_blocking(&mut self) -> io::Result<ExitStatus>;
    #[cfg(unix)]
    fn close_pipes(&mut self);
    #[cfg(windows)]
    fn process_handle(&self) -> Option<std::os::windows::io::BorrowedHandle<'_>>;
}

impl NativeChild for std::process::Child {
    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.try_wait()
    }
    #[cfg(unix)]
    fn pid(&self) -> u32 {
        self.id()
    }
    fn kill(&mut self) -> io::Result<()> {
        self.kill()
    }
    #[cfg(unix)]
    fn wait_blocking(&mut self) -> io::Result<ExitStatus> {
        self.wait()
    }
    #[cfg(unix)]
    fn close_pipes(&mut self) {
        drop(self.stdin.take());
        drop(self.stdout.take());
        drop(self.stderr.take());
    }
    #[cfg(windows)]
    fn process_handle(&self) -> Option<std::os::windows::io::BorrowedHandle<'_>> {
        use std::os::windows::io::AsHandle;
        Some(self.as_handle())
    }
}

impl NativeChild for tokio::process::Child {
    fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        self.try_wait()
    }
    #[cfg(unix)]
    fn pid(&self) -> u32 {
        self.id().expect("new Tokio child has a pid")
    }
    fn kill(&mut self) -> io::Result<()> {
        self.start_kill()
    }
    #[cfg(unix)]
    fn wait_blocking(&mut self) -> io::Result<ExitStatus> {
        // Unlike wait().await, try_wait needs no reactor on the caller's thread.
        loop {
            if let Some(status) = self.try_wait()? {
                return Ok(status);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    #[cfg(unix)]
    fn close_pipes(&mut self) {
        drop(self.stdin.take());
        drop(self.stdout.take());
        drop(self.stderr.take());
    }
    #[cfg(windows)]
    fn process_handle(&self) -> Option<std::os::windows::io::BorrowedHandle<'_>> {
        // SAFETY: Tokio owns the handle until the child is reaped and the
        // borrow prevents a reaping call while the handle is in use.
        self.raw_handle()
            .map(|handle| unsafe { std::os::windows::io::BorrowedHandle::borrow_raw(handle) })
    }
}

impl ChildTree<std::process::Child> {
    pub fn id(&self) -> u32 {
        self.child.id()
    }
    pub fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.child.wait()?;
        self.status = Some(status);
        Ok(status)
    }
}

impl ChildTree<tokio::process::Child> {
    pub fn id(&self) -> Option<u32> {
        self.child.id()
    }
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.child.wait().await?;
        self.status = Some(status);
        Ok(status)
    }
}

// Expose the native pipes and waits, not &mut Child: a wait outside these
// methods could release the Unix root PID without retiring our group ID.
macro_rules! child_tree {
    ($native:ident) => {
        impl ChildTree<$native::Child> {
            pub fn child(&self) -> &$native::Child {
                &self.child
            }
            pub fn stdin(&mut self) -> &mut Option<$native::ChildStdin> {
                &mut self.child.stdin
            }
            pub fn stdout(&mut self) -> &mut Option<$native::ChildStdout> {
                &mut self.child.stdout
            }
            pub fn stderr(&mut self) -> &mut Option<$native::ChildStderr> {
                &mut self.child.stderr
            }
            pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
                let status = self.child.try_wait()?;
                self.status = status;
                Ok(status)
            }
            /// Observe root exit without reaping it or giving up the right to
            /// signal its Unix group. Use if descendants might still be alive.
            pub fn root_exited(&self) -> io::Result<bool> {
                #[cfg(unix)]
                return unix::root_exited(self);
                #[cfg(windows)]
                return windows::root_exited(self, Duration::ZERO);
            }
            /// Request graceful group termination on Unix. Windows has no
            /// corresponding job operation; close the child's stdin if it
            /// uses EOF as a cooperative shutdown request.
            pub fn request_term(&self) -> io::Result<()> {
                #[cfg(unix)]
                unix::request_term(self)?;
                Ok(())
            }
            /// Force the tree to stop after the caller's grace policy. On Unix
            /// this needs an unreaped root to safely signal its group; use
            /// `root_exited` rather than `try_wait` before stopping. A timed-out
            /// Unix reap returns `Ok(None)` and continues in the background.
            /// On Windows, stop works after reaping the root and returns an
            /// error if job members do not exit within the reap bound.
            pub fn stop(self, policy: StopPolicy) -> io::Result<Option<ExitStatus>> {
                #[cfg(unix)]
                return unix::stop(self, policy);
                #[cfg(windows)]
                return windows::stop(self, policy);
            }
        }
    };
}

use std::process as std_process;
use tokio::process as tokio_process;
child_tree!(std_process);
child_tree!(tokio_process);
