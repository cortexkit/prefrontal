//! Run a short-lived child process with a hard deadline.
//!
//! Probes that read the machine (`ps`, `lsof`, `git`) can hang: a wedged kernel or a process
//! leak has left `ps -ax` stuck machine-wide before. A caller that waits on such a child
//! without a deadline waits forever, and so does everything that awaits the caller. This
//! runs the child in its own tree, reads its stdout without blocking the supervisor, and on the
//! deadline stops the whole tree. A tree that does not stop within the reap bound is handed
//! to a detached waiter instead of being waited on, so
//! the caller always returns by the deadline plus a short grace.
//!
//! The technique is the one `forwarding_provider::reader_tools` uses for its `git_history`
//! reader, generalised to any program and a caller-chosen output cap.

pub use prefrontal_process::unreaped_children;
use prefrontal_process::{ChildTree, Command, StopPolicy};
use std::collections::VecDeque;
use std::io::{self, Read, Write};
#[cfg(unix)]
use std::os::fd::AsRawFd;
use std::process::{Child, ChildStdin, Stdio};
use std::time::Instant;

mod wait;

/// Inserted between the retained head and tail when output exceeds its byte budget.
pub const OUTPUT_TRUNCATION_MARKER: &str = "\n[the middle of the output is left out]\n";

/// Captured stdout followed by stderr.
#[derive(Debug)]
pub struct CapturedOutput {
    pub output: Vec<u8>,
    pub exit_code: Option<i32>,
    pub success: bool,
    pub timed_out: bool,
    pub truncated: bool,
    pub observed_bytes: u64,
}

/// A stream retains at most `cap` bytes, even if the child writes forever. Separate
/// stream buffers preserve stdout-then-stderr ordering without starving either pipe.
struct HeadTail {
    head: Vec<u8>,
    tail: VecDeque<u8>,
    cap: usize,
    observed: u64,
}

impl HeadTail {
    fn new(cap: usize) -> Self {
        Self {
            head: Vec::with_capacity(cap / 2),
            tail: VecDeque::with_capacity(cap - cap / 2),
            cap,
            observed: 0,
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        self.observed = self.observed.saturating_add(bytes.len() as u64);
        let head_bytes = bytes.len().min(self.cap / 2 - self.head.len());
        self.head.extend_from_slice(&bytes[..head_bytes]);
        let tail_cap = self.cap - self.cap / 2;
        let rest = &bytes[head_bytes..];
        if rest.len() >= tail_cap {
            self.tail.clear();
            self.tail.extend(&rest[rest.len() - tail_cap..]);
        } else {
            let discard = (self.tail.len() + rest.len()).saturating_sub(tail_cap);
            self.tail.drain(..discard);
            self.tail.extend(rest);
        }
    }

    fn prefix(&self, count: usize, output: &mut Vec<u8>) {
        output.extend(self.head.iter().chain(self.tail.iter()).take(count));
    }

    fn suffix(&self, count: usize, output: &mut Vec<u8>) {
        let retained = self.head.len() + self.tail.len();
        output.extend(
            self.head
                .iter()
                .chain(self.tail.iter())
                .skip(retained - count),
        );
    }
}

fn captured_output(
    stdout: &HeadTail,
    stderr: &HeadTail,
    cap: usize,
    status: Option<std::process::ExitStatus>,
    timed_out: bool,
) -> CapturedOutput {
    let observed_bytes = stdout.observed.saturating_add(stderr.observed);
    let truncated = observed_bytes > cap as u64;
    let mut output = Vec::with_capacity(cap.min(observed_bytes as usize));
    if truncated {
        let payload_cap = cap - OUTPUT_TRUNCATION_MARKER.len();
        let head = payload_cap / 2;
        let tail = payload_cap - head;
        let stdout_head = head.min(stdout.observed as usize);
        stdout.prefix(stdout_head, &mut output);
        stderr.prefix(head - stdout_head, &mut output);
        output.extend_from_slice(OUTPUT_TRUNCATION_MARKER.as_bytes());
        let stderr_tail = tail.min(stderr.observed as usize);
        stdout.suffix(tail - stderr_tail, &mut output);
        stderr.suffix(stderr_tail, &mut output);
    } else {
        stdout.prefix(stdout.observed as usize, &mut output);
        stderr.prefix(stderr.observed as usize, &mut output);
    }
    CapturedOutput {
        output,
        exit_code: status.and_then(|status| status.code()),
        success: !timed_out && status.is_some_and(|status| status.success()),
        timed_out,
        truncated,
        observed_bytes,
    }
}

#[cfg(unix)]
fn nonblocking(pipe: &impl AsRawFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_GETFL) };
    if flags == -1
        || unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } == -1
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(unix)]
pub(crate) fn polling_reader(pipe: impl Read + AsRawFd) -> io::Result<impl Read + AsRawFd> {
    nonblocking(&pipe)?;
    Ok(pipe)
}

#[cfg(windows)]
pub(crate) fn polling_reader(mut pipe: impl Read + Send + 'static) -> io::Result<impl Read> {
    use std::sync::mpsc::{self, TryRecvError};

    struct PipeReader {
        chunks: mpsc::Receiver<io::Result<Vec<u8>>>,
        pending: io::Cursor<Vec<u8>>,
        eof: bool,
    }

    impl Read for PipeReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if buf.is_empty() || self.eof {
                return Ok(0);
            }
            let n = self.pending.read(buf)?;
            if n != 0 {
                return Ok(n);
            }
            match self.chunks.try_recv() {
                Ok(Ok(bytes)) if bytes.is_empty() => {
                    self.eof = true;
                    Ok(0)
                }
                Ok(Ok(bytes)) => {
                    self.pending = io::Cursor::new(bytes);
                    self.pending.read(buf)
                }
                Ok(Err(error)) => Err(error),
                Err(TryRecvError::Empty) => Err(io::ErrorKind::WouldBlock.into()),
                Err(TryRecvError::Disconnected) => Err(io::Error::other("output reader stopped")),
            }
        }
    }

    // Anonymous pipes on Windows block. Each reader can hold only a few chunks ahead
    // of the supervisor. Ending the tree closes its pipes; dropping the receiver also
    // releases readers blocked trying to send a chunk.
    let (send, chunks) = mpsc::sync_channel(4);
    std::thread::Builder::new().spawn(move || {
        let mut buffer = [0; 16 * 1024];
        loop {
            let chunk = match pipe.read(&mut buffer) {
                Ok(n) => Ok(buffer[..n].to_vec()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => Err(error),
            };
            let last = chunk.as_ref().map_or(true, Vec::is_empty);
            if send.send(chunk).is_err() || last {
                break;
            }
        }
    })?;
    Ok(PipeReader {
        chunks,
        pending: io::Cursor::default(),
        eof: false,
    })
}

#[cfg(unix)]
struct InputWriter<'a> {
    pipe: Option<ChildStdin>,
    bytes: &'a [u8],
    written: usize,
}

#[cfg(unix)]
impl<'a> InputWriter<'a> {
    fn new(pipe: Option<ChildStdin>, bytes: &'a [u8]) -> io::Result<Self> {
        if let Some(pipe) = &pipe {
            nonblocking(pipe)?;
        }
        Ok(Self {
            pipe: pipe.filter(|_| !bytes.is_empty()),
            bytes,
            written: 0,
        })
    }

    fn poll(&mut self) -> io::Result<bool> {
        let Some(pipe) = &mut self.pipe else {
            return Ok(false);
        };
        match pipe.write(&self.bytes[self.written..]) {
            Ok(count) => {
                self.written += count;
                if self.written == self.bytes.len() {
                    // Closing stdin is how the child learns the input is complete.
                    self.pipe = None;
                }
                Ok(count > 0)
            }
            Err(error) if is_pending(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn interest(&self) -> wait::Interest {
        wait::writable(self.pipe.as_ref())
    }
}

#[cfg(windows)]
struct InputWriter(Option<std::sync::mpsc::Receiver<io::Result<()>>>);

#[cfg(windows)]
impl InputWriter {
    fn new(pipe: Option<ChildStdin>, bytes: &[u8]) -> io::Result<Self> {
        let Some(mut pipe) = pipe.filter(|_| !bytes.is_empty()) else {
            return Ok(Self(None));
        };
        let bytes = bytes.to_vec();
        let (send, done) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new().spawn(move || {
            let result = pipe.write_all(&bytes);
            drop(pipe);
            let _ = send.send(result);
        })?;
        Ok(Self(Some(done)))
    }

    fn poll(&mut self) -> io::Result<bool> {
        use std::sync::mpsc::TryRecvError;
        let Some(done) = &self.0 else {
            return Ok(false);
        };
        match done.try_recv() {
            Ok(result) => {
                self.0 = None;
                result.map(|()| true)
            }
            Err(TryRecvError::Empty) => Ok(false),
            Err(TryRecvError::Disconnected) => Err(io::Error::other("input writer stopped")),
        }
    }

    fn interest(&self) -> wait::Interest {
        wait::NO_PIPE
    }
}

pub(crate) fn is_pending(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}

/// Drain both streams until exit or deadline, retaining their combined head and
/// tail within `cap` bytes (including the marker). Unlike the probe helper, an
/// output overflow does not stop the command: its final diagnostics remain useful.
/// Memory is bounded by two `cap`-byte stream buffers, one `cap`-byte result and a
/// fixed read buffer; it never depends on how many bytes the child produces.
pub fn run_bounded_capture(
    mut command: Command,
    deadline: Instant,
    cap: usize,
) -> Result<CapturedOutput, String> {
    if cap < OUTPUT_TRUNCATION_MARKER.len() {
        return Err("output cap is smaller than the truncation marker".into());
    }
    let mut stdout_bytes = HeadTail::new(cap);
    let mut stderr_bytes = HeadTail::new(cap);
    if Instant::now() >= deadline {
        return Ok(captured_output(
            &stdout_bytes,
            &stderr_bytes,
            cap,
            None,
            true,
        ));
    }
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn_tree()
        .map_err(|e| e.to_string())?;
    let (mut stdout, mut stderr) =
        match polling_reader(child.stdout().take().expect("piped stdout")).and_then(|stdout| {
            polling_reader(child.stderr().take().expect("piped stderr"))
                .map(|stderr| (stdout, stderr))
        }) {
            Ok(pipes) => pipes,
            Err(error) => {
                kill_and_reap(child);
                return Err(format!("could not bound output: {error}"));
            }
        };
    let mut stdout_eof = false;
    let mut stderr_eof = false;
    let mut wait = wait::Ready::default();
    let mut buffer = [0u8; 16 * 1024];
    loop {
        if Instant::now() >= deadline {
            kill_and_reap(child);
            return Ok(captured_output(
                &stdout_bytes,
                &stderr_bytes,
                cap,
                None,
                true,
            ));
        }
        // One read per stream per iteration keeps a noisy stdout from hiding
        // stderr or postponing the deadline check indefinitely.
        let mut progress = false;
        for (pipe, bytes, eof) in [
            (
                &mut stdout as &mut dyn Read,
                &mut stdout_bytes,
                &mut stdout_eof,
            ),
            (
                &mut stderr as &mut dyn Read,
                &mut stderr_bytes,
                &mut stderr_eof,
            ),
        ] {
            if *eof {
                continue;
            }
            match pipe.read(&mut buffer) {
                Ok(0) => *eof = true,
                Ok(count) => {
                    bytes.push(&buffer[..count]);
                    progress = true;
                }
                Err(error) if is_pending(&error) => {}
                Err(error) => {
                    kill_and_reap(child);
                    return Err(error.to_string());
                }
            }
        }
        // Descendants can still hold the pipes. Keep the Unix group ID reserved
        // until both streams reach EOF, in case the tree must be stopped first.
        if stdout_eof && stderr_eof {
            match child.try_wait() {
                Ok(Some(status)) => {
                    return Ok(captured_output(
                        &stdout_bytes,
                        &stderr_bytes,
                        cap,
                        Some(status),
                        false,
                    ));
                }
                Ok(None) => {}
                Err(error) => {
                    kill_and_reap(child);
                    return Err(error.to_string());
                }
            }
        }
        if !progress {
            if let Err(error) = wait.idle(
                &child,
                Some(deadline),
                wait::readable(&stdout, stdout_eof),
                wait::readable(&stderr, stderr_eof),
                wait::NO_PIPE,
            ) {
                kill_and_reap(child);
                return Err(error.to_string());
            }
        }
    }
}

/// A bounded run whose stdout and stderr were kept apart, for callers that parse stdout as
/// data and read stderr only as a diagnostic.
#[derive(Debug)]
pub struct SeparatedOutput {
    /// The child's exit status. `None` when the run was stopped instead: at the deadline,
    /// or when stdout passed its cap.
    pub status: Option<std::process::ExitStatus>,
    pub stdout: Vec<u8>,
    /// The first bytes of stderr, up to the caller's stderr cap.
    pub stderr: Vec<u8>,
    pub timed_out: bool,
    /// Stdout passed its cap, so the child was killed and `stdout` is incomplete.
    pub stdout_overflowed: bool,
}

/// Run `command` in its own tree until it exits or `deadline` passes, writing
/// `stdin` to it (its stdin is closed when `None`) and keeping stdout and stderr apart.
///
/// Stdout is treated as data: once it passes `stdout_cap` bytes the run is stopped, because a
/// partial listing must never be mistaken for a complete one. Stderr is only a diagnostic: its
/// first `stderr_cap` bytes are kept and the rest is read and dropped, so a chatty child never
/// blocks on a full pipe. At the deadline or on overflow the tree is stopped.
pub fn run_bounded_output(
    command: Command,
    stdin: Option<&[u8]>,
    deadline: Instant,
    stdout_cap: usize,
    stderr_cap: usize,
) -> Result<SeparatedOutput, String> {
    run_supervised_output(command, stdin, Some(deadline), stdout_cap, stderr_cap)
}

pub(crate) fn run_supervised_output(
    command: Command,
    stdin: Option<&[u8]>,
    deadline: Option<Instant>,
    stdout_cap: usize,
    stderr_cap: usize,
) -> Result<SeparatedOutput, String> {
    let mut stdout = Vec::new();
    let run = run_streamed(command, stdin, deadline, stderr_cap, |bytes| {
        stdout.extend_from_slice(bytes);
        let fits = stdout.len() <= stdout_cap;
        stdout.truncate(stdout_cap);
        fits
    })?;
    Ok(SeparatedOutput {
        status: match run.end {
            StreamEnd::Exited(status) => Some(status),
            StreamEnd::TimedOut | StreamEnd::Stopped => None,
        },
        stdout,
        stderr: run.stderr,
        timed_out: matches!(run.end, StreamEnd::TimedOut),
        stdout_overflowed: matches!(run.end, StreamEnd::Stopped),
    })
}

/// How a run whose stdout was read along ended.
#[derive(Debug)]
pub enum StreamEnd {
    Exited(std::process::ExitStatus),
    /// The deadline passed; the tree was stopped.
    TimedOut,
    /// The reader wanted no more output; the tree was stopped.
    Stopped,
}

#[derive(Debug)]
pub struct StreamedOutput {
    pub end: StreamEnd,
    /// The first bytes of stderr, up to the caller's stderr cap.
    pub stderr: Vec<u8>,
}

/// Like [`run_bounded_output`], but hands stdout to `read` piece by piece instead of keeping
/// it, so its size doesn't matter. The run is stopped as soon as `read` returns false.
pub fn run_streamed(
    mut command: Command,
    stdin: Option<&[u8]>,
    deadline: Option<Instant>,
    stderr_cap: usize,
    mut read: impl FnMut(&[u8]) -> bool,
) -> Result<StreamedOutput, String> {
    crate::call_keepalive::blocking::check().map_err(|e| e.to_string())?;
    let ended = |end: StreamEnd, stderr: Vec<u8>| StreamedOutput { end, stderr };
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Ok(ended(StreamEnd::TimedOut, Vec::new()));
    }
    let mut child = command
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn_tree()
        .map_err(|e| e.to_string())?;
    let setup = (|| {
        let stdout = polling_reader(child.stdout().take().expect("piped stdout"))?;
        let stderr = polling_reader(child.stderr().take().expect("piped stderr"))?;
        let input = InputWriter::new(child.stdin().take(), stdin.unwrap_or_default())?;
        Ok::<_, io::Error>((stdout, stderr, input))
    })();
    let (mut stdout, mut stderr, mut input) = match setup {
        Ok(pipes) => pipes,
        Err(error) => {
            kill_and_reap(child);
            return Err(format!("could not bound pipes: {error}"));
        }
    };
    let mut err = Vec::new();
    let mut stdout_eof = false;
    let mut stderr_eof = false;
    let mut wait = wait::Ready::default();
    let mut buffer = [0u8; 16 * 1024];
    loop {
        if let Err(error) = crate::call_keepalive::blocking::check() {
            kill_and_reap(child);
            return Err(error.to_string());
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            kill_and_reap(child);
            return Ok(ended(StreamEnd::TimedOut, err));
        }
        let mut progress = match input.poll() {
            Ok(progress) => progress,
            Err(error) => {
                kill_and_reap(child);
                return Err(format!("write stdin: {error}"));
            }
        };
        if !stdout_eof {
            match stdout.read(&mut buffer) {
                Ok(0) => stdout_eof = true,
                Ok(count) => {
                    if !read(&buffer[..count]) {
                        kill_and_reap(child);
                        return Ok(ended(StreamEnd::Stopped, err));
                    }
                    progress = true;
                }
                Err(error) if is_pending(&error) => {}
                Err(error) => {
                    kill_and_reap(child);
                    return Err(error.to_string());
                }
            }
        }
        if !stderr_eof {
            match stderr.read(&mut buffer) {
                Ok(0) => stderr_eof = true,
                Ok(count) => {
                    let keep = count.min(stderr_cap.saturating_sub(err.len()));
                    err.extend_from_slice(&buffer[..keep]);
                    progress = true;
                }
                Err(error) if is_pending(&error) => {}
                Err(error) => {
                    kill_and_reap(child);
                    return Err(error.to_string());
                }
            }
        }
        let output_done = stdout_eof && stderr_eof;
        // A Windows writer can complete after the reader threads report EOF.
        #[cfg(windows)]
        let output_done = output_done && input.0.is_none();
        if output_done {
            match child.try_wait() {
                Ok(Some(status)) => {
                    #[cfg(unix)]
                    if input.pipe.is_some() {
                        // The answer cannot cover input that could not be written.
                        return Err(format!(
                            "write stdin: child exited ({status}) after reading {} of {} bytes",
                            input.written,
                            input.bytes.len()
                        ));
                    }
                    return Ok(ended(StreamEnd::Exited(status), err));
                }
                Ok(None) => {}
                Err(error) => {
                    kill_and_reap(child);
                    return Err(error.to_string());
                }
            }
        }
        if !progress {
            if let Err(error) = wait.idle(
                &child,
                deadline,
                wait::readable(&stdout, stdout_eof),
                wait::readable(&stderr, stderr_eof),
                input.interest(),
            ) {
                kill_and_reap(child);
                return Err(error.to_string());
            }
        }
    }
}

/// How a bounded run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundedOutput {
    /// The bounded run ended before its deadline. `success` is true only when the child exited
    /// successfully; if output passed the cap, the child was killed without a successful exit
    /// being observed and `stdout` holds the first `cap` bytes.
    Exited {
        success: bool,
        stdout: Vec<u8>,
        truncated: bool,
    },
    /// The deadline passed; the tree was stopped.
    TimedOut,
    /// The program could not be started or its output could not be read.
    Failed(String),
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static LSOF_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Read only by the macOS process-probe tests in worker_liveness/stall_watchdog.rs.
#[cfg(all(any(test, feature = "test-support"), target_os = "macos"))]
pub fn lsof_probe_count() -> usize {
    LSOF_PROBES.with(|count| count.get())
}

/// Run `command` (its stdin closed, stderr discarded) until it exits or `deadline` passes,
/// keeping at most `cap` bytes of stdout.
pub fn run_bounded(mut command: Command, deadline: Instant, cap: usize) -> BoundedOutput {
    if Instant::now() >= deadline {
        return BoundedOutput::TimedOut;
    }
    #[cfg(any(test, feature = "test-support"))]
    if std::path::Path::new(command.get_program())
        .file_name()
        .is_some_and(|name| name == "lsof")
    {
        LSOF_PROBES.with(|count| count.set(count.get() + 1));
    }
    let mut child = match command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn_tree()
    {
        Ok(child) => child,
        Err(error) => return BoundedOutput::Failed(error.to_string()),
    };
    let Some(stdout) = child.stdout().take() else {
        kill_and_reap(child);
        return BoundedOutput::Failed("missing stdout".into());
    };
    let mut stdout = match polling_reader(stdout) {
        Ok(stdout) => stdout,
        Err(error) => {
            kill_and_reap(child);
            return BoundedOutput::Failed(format!("could not bound stdout: {error}"));
        }
    };
    let mut bytes = Vec::new();
    let mut eof = false;
    let mut wait = wait::Ready::default();
    let mut buffer = [0u8; 16 * 1024];
    loop {
        if Instant::now() >= deadline {
            kill_and_reap(child);
            return BoundedOutput::TimedOut;
        }
        if !eof {
            let length = buffer.len().min((cap - bytes.len()).saturating_add(1));
            match stdout.read(&mut buffer[..length]) {
                Ok(0) => eof = true,
                Ok(read) => {
                    bytes.extend_from_slice(&buffer[..read]);
                    if bytes.len() > cap {
                        kill_and_reap(child);
                        bytes.truncate(cap);
                        return BoundedOutput::Exited {
                            success: false,
                            stdout: bytes,
                            truncated: true,
                        };
                    }
                    continue;
                }
                Err(error) if is_pending(&error) => {}
                Err(error) => {
                    kill_and_reap(child);
                    return BoundedOutput::Failed(error.to_string());
                }
            }
        }
        if eof {
            match child.try_wait() {
                Ok(Some(status)) => {
                    return BoundedOutput::Exited {
                        success: status.success(),
                        stdout: bytes,
                        truncated: false,
                    };
                }
                Ok(None) => {}
                Err(error) => {
                    kill_and_reap(child);
                    return BoundedOutput::Failed(error.to_string());
                }
            }
        }
        if let Err(error) = wait.idle(
            &child,
            Some(deadline),
            wait::readable(&stdout, eof),
            wait::NO_PIPE,
            wait::NO_PIPE,
        ) {
            kill_and_reap(child);
            return BoundedOutput::Failed(error.to_string());
        }
    }
}

/// Stop the whole tree; the shared reaper takes over if the reap bound expires.
pub(crate) fn kill_and_reap(child: ChildTree<Child>) {
    let _ = child.stop(StopPolicy::BOUNDED_PROCESS);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    mod readiness;

    fn shell(script: &str) -> Command {
        let mut command = crate::shell_command::test_sh("sh", script);
        // The shell does not inherit the runner's macOS privacy permissions for the checkout.
        command.current_dir(prefrontal_test_support::scratch_root());
        command
    }

    #[test]
    fn head_tail_storage_stays_bounded_while_draining_large_streams() {
        let mut stdout = HeadTail::new(1024);
        let mut stderr = HeadTail::new(1024);
        stdout.push(b"START");
        for _ in 0..10_000 {
            stdout.push(&[b'x'; 4096]);
            stderr.push(&[b'y'; 4096]);
            for stream in [&stdout, &stderr] {
                assert!(stream.head.len() + stream.tail.len() <= 1024);
                assert!(stream.head.capacity() + stream.tail.capacity() <= 1024);
            }
        }
        stderr.push(b"END");
        let result = captured_output(&stdout, &stderr, 1024, None, true);
        assert!(result.truncated);
        assert!(result.timed_out);
        assert_eq!(result.output.len(), 1024);
        assert!(result.output.starts_with(b"START"));
        assert!(result.output.ends_with(b"END"));
    }

    #[test]
    fn capture_keeps_the_combined_head_and_tail_when_either_stream_dominates() {
        for (stdout_len, stderr_len) in [(100, 0), (0, 100), (10, 100), (100, 10), (33, 33)] {
            let stdout_raw = vec![b'x'; stdout_len];
            let stderr_raw = vec![b'y'; stderr_len];
            let expected = [stdout_raw.as_slice(), stderr_raw.as_slice()].concat();
            let mut stdout = HeadTail::new(65);
            let mut stderr = HeadTail::new(65);
            stdout.push(&stdout_raw);
            stderr.push(&stderr_raw);
            let result = captured_output(&stdout, &stderr, 65, None, false);
            let marker = b"\n[the middle of the output is left out]\n";
            let head = (65 - marker.len()) / 2;
            let tail = 65 - marker.len() - head;
            assert_eq!(
                result.output,
                [
                    &expected[..head],
                    marker,
                    &expected[expected.len() - tail..]
                ]
                .concat()
            );
        }
    }

    #[test]
    fn a_quick_command_returns_its_output() {
        let command = shell("printf 'hello'");
        assert_eq!(
            run_bounded(command, Instant::now() + Duration::from_secs(10), 1024),
            BoundedOutput::Exited {
                success: true,
                stdout: b"hello".to_vec(),
                truncated: false
            }
        );
    }

    #[cfg(unix)] // Checks disappearance of a Unix process group member by PID.
    #[test]
    fn a_hung_command_is_killed_with_its_children_at_the_deadline() {
        // The shell forks a sleeping child that inherits stdout: killing only the shell would
        // leave the pipe open and the child running.
        let marker = prefrontal_test_support::scratch_root().join(format!(
            "bounded-process-child-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let command = shell(&format!(
            "sleep 30 & echo $! > '{}'; sleep 30; echo never",
            marker.display()
        ));
        let started = Instant::now();
        let outcome = run_bounded(command, started + Duration::from_millis(500), 1024);
        let elapsed = started.elapsed();
        assert_eq!(outcome, BoundedOutput::TimedOut);
        assert!(
            elapsed < Duration::from_secs(3),
            "returned after {elapsed:?}"
        );
        let grandchild: libc::pid_t = std::fs::read_to_string(&marker)
            .expect("the shell wrote its child's pid")
            .trim()
            .parse()
            .unwrap();
        let _ = std::fs::remove_file(&marker);
        // Give the kernel a moment to deliver the group SIGKILL, then the child must be gone.
        let gone_by = Instant::now() + Duration::from_secs(2);
        while unsafe { libc::kill(grandchild, 0) } == 0 && Instant::now() < gone_by {
            std::thread::sleep(Duration::from_millis(20));
        }
        let alive = unsafe { libc::kill(grandchild, 0) } == 0;
        if alive {
            unsafe {
                libc::kill(grandchild, libc::SIGKILL);
            }
        }
        assert!(
            !alive,
            "the deadline kill must reach the whole process group"
        );
    }

    #[cfg(unix)] // Checks Unix group SIGKILL and the diagnostic retained at timeout.
    #[test]
    fn separated_output_kills_a_hung_child_and_its_group_at_the_deadline() {
        let marker = prefrontal_test_support::scratch_root().join(format!(
            "bounded-output-child-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let command = shell(&format!(
            "echo diagnostic >&2; sleep 30 & echo $! > '{}'; sleep 30",
            marker.display()
        ));
        let started = Instant::now();
        let outcome = run_bounded_output(
            command,
            None,
            started + Duration::from_millis(500),
            1024,
            1024,
        )
        .unwrap();
        let elapsed = started.elapsed();
        assert!(outcome.timed_out && outcome.status.is_none());
        assert!(
            elapsed < Duration::from_secs(3),
            "returned after {elapsed:?}"
        );
        assert_eq!(outcome.stderr, b"diagnostic\n");
        let grandchild: libc::pid_t = std::fs::read_to_string(&marker)
            .expect("the shell wrote its child's pid")
            .trim()
            .parse()
            .unwrap();
        let _ = std::fs::remove_file(&marker);
        let gone_by = Instant::now() + Duration::from_secs(2);
        while unsafe { libc::kill(grandchild, 0) } == 0 && Instant::now() < gone_by {
            std::thread::sleep(Duration::from_millis(20));
        }
        let alive = unsafe { libc::kill(grandchild, 0) } == 0;
        if alive {
            unsafe {
                libc::kill(grandchild, libc::SIGKILL);
            }
        }
        assert!(
            !alive,
            "the deadline kill must reach the whole process group"
        );
    }

    #[test]
    fn separated_output_stops_a_child_whose_stdout_passes_the_cap() {
        let command = shell("while :; do printf '%01024d' 0; done");
        let outcome = run_bounded_output(
            command,
            None,
            Instant::now() + Duration::from_secs(10),
            4096,
            1024,
        )
        .unwrap();
        assert!(outcome.stdout_overflowed && !outcome.timed_out);
        assert!(
            outcome.status.is_none(),
            "a child killed at the cap has no exit status to report"
        );
        assert_eq!(outcome.stdout.len(), 4096);
    }

    #[test]
    fn streamed_output_passes_every_byte_along_until_the_reader_stops_it() {
        let mut bytes = 0;
        let run = run_streamed(
            shell("head -c 3000000 /dev/zero; echo diagnostic >&2"),
            None,
            Some(Instant::now() + Duration::from_secs(10)),
            1024,
            |piece| {
                bytes += piece.len();
                true
            },
        )
        .unwrap();
        assert!(matches!(run.end, StreamEnd::Exited(status) if status.success()));
        assert_eq!(bytes, 3_000_000);
        assert_eq!(run.stderr, b"diagnostic\n");

        let run = run_streamed(
            shell("while :; do printf '%01024d' 0; done"),
            None,
            Some(Instant::now() + Duration::from_secs(10)),
            1024,
            |_| false,
        )
        .unwrap();
        assert!(matches!(run.end, StreamEnd::Stopped));
    }

    #[test]
    fn separated_output_feeds_large_stdin_and_drains_stderr_past_its_cap() {
        // More input than a pipe buffer holds, and more stderr than the cap keeps: neither
        // may stall the child.
        let input = vec![b'x'; 1024 * 1024];
        let command = shell("wc -c; yes err | head -c 200000 >&2");
        let outcome = run_bounded_output(
            command,
            Some(&input),
            Instant::now() + Duration::from_secs(10),
            1024,
            100,
        )
        .unwrap();
        assert!(outcome.status.is_some_and(|status| status.success()));
        assert_eq!(String::from_utf8_lossy(&outcome.stdout).trim(), "1048576");
        assert_eq!(outcome.stderr.len(), 100);
    }

    #[test]
    fn output_past_the_cap_is_cut_and_the_child_stopped() {
        let command = shell("while :; do printf '%01024d' 0; done");
        match run_bounded(command, Instant::now() + Duration::from_secs(10), 4096) {
            BoundedOutput::Exited {
                success,
                stdout,
                truncated,
            } => {
                assert!(truncated);
                assert!(
                    !success,
                    "killing a child at the output cap cannot prove a successful exit"
                );
                assert_eq!(stdout.len(), 4096);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn separated_output_round_trips_more_than_64_kibibytes_through_both_pipes() {
        let input = b"0123456789abcdef".repeat(8192);
        let output = run_bounded_output(
            shell("exec cat"),
            Some(&input),
            Instant::now() + Duration::from_secs(10),
            input.len(),
            1024,
        )
        .unwrap();
        assert!(!output.timed_out && !output.stdout_overflowed);
        assert!(output.status.is_some_and(|status| status.success()));
        assert_eq!(output.stdout, input);
        assert!(output.stderr.is_empty());
    }

    #[test]
    fn separated_output_keeps_only_the_stderr_prefix_and_the_successful_exit() {
        let output = run_bounded_output(
            shell("printf START >&2; head -c 200000 /dev/zero >&2 && printf END >&2"),
            None,
            Instant::now() + Duration::from_secs(10),
            32,
            8,
        )
        .unwrap();
        assert!(!output.timed_out && !output.stdout_overflowed);
        assert_eq!(output.status.and_then(|status| status.code()), Some(0));
        assert!(output.stdout.is_empty());
        assert_eq!(output.stderr, b"START\0\0\0");
    }

    #[test]
    fn capture_keeps_the_first_and_last_bytes_across_pipe_chunks() {
        let output = run_bounded_capture(
            shell("printf START; head -c 80000 /dev/zero; head -c 90000 /dev/zero >&2; printf END >&2"),
            Instant::now() + Duration::from_secs(10),
            OUTPUT_TRUNCATION_MARKER.len() + 16,
        )
        .unwrap();
        assert!(output.success && output.truncated && !output.timed_out);
        assert_eq!(output.observed_bytes, 170_008);
        assert_eq!(
            output.output,
            [
                b"START\0\0\0",
                OUTPUT_TRUNCATION_MARKER.as_bytes(),
                b"\0\0\0\0\0END"
            ]
            .concat()
        );
    }
}
