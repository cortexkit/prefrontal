use prefrontal_process::ChildTree;
use std::io;
use std::process::Child;
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::fd::{FromRawFd, OwnedFd};

// Pipe readiness normally wakes the supervisor. The timeout bounds the delay
// before it sees cancellation (whose callbacks have no wakeup signal).
#[cfg(unix)]
const CHECK_INTERVAL: Duration = Duration::from_millis(100);

fn wait_time(deadline: Option<Instant>, interval: Duration) -> Duration {
    deadline.map_or(interval, |deadline| {
        deadline
            .saturating_duration_since(Instant::now())
            .min(interval)
    })
}

#[cfg(unix)]
pub(super) type Interest = libc::pollfd;

#[cfg(unix)]
pub(super) const NO_PIPE: Interest = Interest {
    fd: -1,
    events: 0,
    revents: 0,
};

#[cfg(unix)]
pub(super) fn readable(pipe: &impl AsRawFd, eof: bool) -> Interest {
    if eof {
        NO_PIPE
    } else {
        Interest {
            fd: pipe.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        }
    }
}

#[cfg(unix)]
pub(super) fn writable(pipe: Option<&impl AsRawFd>) -> Interest {
    pipe.map_or(NO_PIPE, |pipe| Interest {
        fd: pipe.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    })
}

#[derive(Default)]
pub(super) struct Ready {
    #[cfg(target_os = "linux")]
    pidfd: std::cell::OnceCell<Option<OwnedFd>>,
    #[cfg(target_os = "macos")]
    queue: Option<OwnedFd>,
}

#[cfg(unix)]
impl Ready {
    pub(super) fn idle(
        &mut self,
        child: &ChildTree<Child>,
        deadline: Option<Instant>,
        stdout: Interest,
        stderr: Interest,
        stdin: Interest,
    ) -> io::Result<()> {
        let timeout = wait_time(deadline, CHECK_INTERVAL);
        // Until both streams are drained, pipe readiness is sufficient. The
        // supervisor must not reap the root while descendants can hold its pipes.
        if stdout.fd != -1 || stderr.fd != -1 {
            return poll([stdout, stderr, stdin], timeout);
        }
        self.exit_or_input(child, stdin, timeout)
    }
}

#[cfg(unix)]
fn poll(mut pipes: [Interest; 3], timeout: Duration) -> io::Result<()> {
    let millis = timeout.as_nanos().div_ceil(1_000_000) as libc::c_int;
    // SAFETY: poll may write revents in the three valid array entries.
    let result = unsafe { libc::poll(pipes.as_mut_ptr(), pipes.len() as libc::nfds_t, millis) };
    wait_result(result)
}

#[cfg(unix)]
fn wait_result(result: libc::c_int) -> io::Result<()> {
    if result < 0 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
impl Ready {
    fn exit_or_input(
        &self,
        child: &ChildTree<Child>,
        stdin: Interest,
        timeout: Duration,
    ) -> io::Result<()> {
        let pidfd = self.pidfd.get_or_init(|| {
            // SAFETY: The unreaped child still owns this pid. Zero requests no flags.
            let fd =
                unsafe { libc::syscall(libc::SYS_pidfd_open, child.id() as libc::pid_t, 0u32) };
            // SAFETY: A successful pidfd_open returns a new close-on-exec fd.
            (fd >= 0).then(|| unsafe { OwnedFd::from_raw_fd(fd as libc::c_int) })
        });
        // Older kernels and some sandboxes lack pidfd_open. Keep the bounded
        // cancellation check (and try_wait) even when no exit fd is available.
        let exit = pidfd.as_ref().map_or(NO_PIPE, |fd| readable(fd, false));
        poll([exit, stdin, NO_PIPE], timeout)
    }
}

#[cfg(target_os = "macos")]
impl Ready {
    fn exit_or_input(
        &mut self,
        child: &ChildTree<Child>,
        stdin: Interest,
        timeout: Duration,
    ) -> io::Result<()> {
        if self.queue.is_none() {
            // SAFETY: kqueue takes no arguments and returns a fresh descriptor on success.
            let fd = unsafe { libc::kqueue() };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: fd was just opened and is owned by this scope.
            let queue = unsafe { OwnedFd::from_raw_fd(fd) };
            if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
                return Err(io::Error::last_os_error());
            }
            let watch = event(child.id() as usize, libc::EVFILT_PROC, libc::NOTE_EXIT);
            // SAFETY: watch is a valid change entry. With no output array, this only registers it.
            if unsafe { libc::kevent(fd, &watch, 1, std::ptr::null_mut(), 0, std::ptr::null()) } < 0
            {
                let error = io::Error::last_os_error();
                // The child can exit between try_wait and registration. Let the supervisor reap it.
                return match error.raw_os_error() {
                    Some(libc::ESRCH | libc::EINTR) => Ok(()),
                    _ => Err(error),
                };
            }
            self.queue = Some(queue);
        }
        let fd = self
            .queue
            .as_ref()
            .expect("exit queue initialized")
            .as_raw_fd();
        let input = event(stdin.fd as usize, libc::EVFILT_WRITE, 0);
        let mut ready = std::mem::MaybeUninit::<libc::kevent>::uninit();
        let timeout = libc::timespec {
            tv_sec: timeout.as_secs() as libc::time_t,
            tv_nsec: timeout.subsec_nanos().into(),
        };
        // SAFETY: input and ready each have storage for one entry; no input change if stdin is closed.
        let result = unsafe {
            libc::kevent(
                fd,
                &input,
                i32::from(stdin.fd != -1),
                ready.as_mut_ptr(),
                1,
                &timeout,
            )
        };
        wait_result(result)
    }
}

#[cfg(target_os = "macos")]
fn event(ident: usize, filter: i16, fflags: u32) -> libc::kevent {
    libc::kevent {
        ident,
        filter,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags,
        data: 0,
        udata: std::ptr::null_mut(),
    }
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
impl Ready {
    fn exit_or_input(
        &self,
        _child: &ChildTree<Child>,
        stdin: Interest,
        timeout: Duration,
    ) -> io::Result<()> {
        poll([stdin, NO_PIPE, NO_PIPE], timeout)
    }
}

#[cfg(windows)]
pub(super) struct Interest;

#[cfg(windows)]
pub(super) const NO_PIPE: Interest = Interest;

#[cfg(windows)]
pub(super) fn readable(_pipe: &impl io::Read, _eof: bool) -> Interest {
    NO_PIPE
}

#[cfg(windows)]
impl Ready {
    pub(super) fn idle(
        &mut self,
        _child: &ChildTree<Child>,
        deadline: Option<Instant>,
        _stdout: Interest,
        _stderr: Interest,
        _stdin: Interest,
    ) -> io::Result<()> {
        // Windows anonymous pipes still use the blocking reader/writer threads.
        std::thread::sleep(wait_time(deadline, Duration::from_millis(5)));
        Ok(())
    }
}
