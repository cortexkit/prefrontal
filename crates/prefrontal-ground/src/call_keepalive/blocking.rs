//! Cancellation and keepalive pulses (the signals that tell a long call's
//! caller the work is still advancing) are local to the supervised blocking
//! job. A job stalled inside a file operation cannot send them from another task.

use super::*;
use std::cell::RefCell;
use std::io;

#[cfg(test)]
mod tests;

struct BlockingCall {
    deadline: Option<std::time::Instant>,
    stopped: watch::Receiver<()>,
    pulses: Option<tokio::sync::mpsc::Sender<()>>,
    next: Instant,
}

std::thread_local! {
    static ACTIVE: RefCell<Option<BlockingCall>> = const { RefCell::new(None) };
}

pub(crate) fn deadline() -> Option<std::time::Instant> {
    ACTIVE.with_borrow(|call| call.as_ref().and_then(|call| call.deadline))
}

pub(crate) fn active() -> bool {
    ACTIVE.with_borrow(Option::is_some)
}

pub fn check() -> io::Result<()> {
    ACTIVE.with_borrow_mut(|call| {
        if let Some(call) = call {
            if call
                .deadline
                .is_some_and(|deadline| std::time::Instant::now() >= deadline)
            {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "The tool call reached its reply deadline, so the work was stopped.",
                ));
            }
            if call.stopped.has_changed().is_err() {
                return Err(io::Error::other(
                    "The tool call was cancelled, so the work was stopped.",
                ));
            }
            let now = Instant::now();
            if let Some(pulses) = call.pulses.as_ref().filter(|_| now >= call.next) {
                // Only a checkpoint can queue a pulse. The request task will
                // drop it if the work finishes before it can be sent.
                let _ = pulses.try_send(());
                call.next = now + INTERVAL;
            }
        }
        Ok(())
    })
}

/// Mixed blocking/async work can use this with `Handle::block_on` on its
/// blocking thread to interrupt an await without relying on the next sync check.
pub async fn cancelled() {
    let stopped = ACTIVE.with_borrow(|call| call.as_ref().map(|call| call.stopped.clone()));
    match stopped {
        Some(mut stopped) => {
            let _ = stopped.changed().await;
        }
        None => std::future::pending().await,
    }
}

pub fn output(mut command: prefrontal_process::Command) -> io::Result<std::process::Output> {
    if active() {
        supervised_output(command, None, deadline())
    } else {
        command.output()
    }
}

pub fn output_with_input(
    command: prefrontal_process::Command,
    input: &[u8],
) -> io::Result<std::process::Output> {
    supervised_output(command, Some(input), deadline())
}

pub(crate) fn supervised_output(
    command: prefrontal_process::Command,
    input: Option<&[u8]>,
    deadline: Option<std::time::Instant>,
) -> io::Result<std::process::Output> {
    let result = crate::bounded_process::run_supervised_output(
        command,
        input,
        deadline,
        usize::MAX - 1,
        usize::MAX,
    )
    .map_err(io::Error::other)?;
    let Some(status) = result.status else {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "The tool call reached its reply deadline, so the work was stopped.",
        ));
    };
    Ok(std::process::Output {
        status,
        stdout: result.stdout,
        stderr: result.stderr,
    })
}

pub enum Failure {
    Deadline,
    Join(tokio::task::JoinError),
}

pub async fn run<T: Send + 'static>(
    limit: Duration,
    sender: Option<Arc<dyn Keepalive>>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Failure> {
    run_inner(Some(limit), sender, true, work).await
}

pub async fn run_until_cancel<T: Send + 'static>(
    sender: Option<Arc<dyn Keepalive>>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    match run_inner(None, sender, true, work).await {
        Ok(output) => Ok(output),
        Err(Failure::Join(error)) => Err(error),
        Err(Failure::Deadline) => unreachable!("no deadline was set"),
    }
}

/// Runs work that must finish once started, such as a settle that has already
/// claimed its item: the spawned task completes it even if the caller goes
/// away. While the caller is still connected, each checkpoint the work reaches
/// still sends a keepalive.
pub async fn run_committed<T: Send + 'static>(
    sender: Option<Arc<dyn Keepalive>>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    match tokio::spawn(run_inner(None, sender, false, work)).await? {
        Ok(output) => Ok(output),
        Err(Failure::Join(error)) => Err(error),
        Err(Failure::Deadline) => unreachable!("no deadline was set"),
    }
}

async fn run_inner<T: Send + 'static>(
    limit: Option<Duration>,
    sender: Option<Arc<dyn Keepalive>>,
    cancel_if_request_ends: bool,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Failure> {
    let (running, stopped) = watch::channel(());
    let deadline = limit.map(|limit| std::time::Instant::now() + limit);
    let (pulses, mut ready) = tokio::sync::mpsc::channel(1);
    let pulses = sender.as_ref().map(|_| pulses);
    let next = sender.as_deref().and_then(Keepalive::next_due);
    let mut job = tokio::task::spawn_blocking(move || {
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) {
                ACTIVE.with_borrow_mut(|call| *call = None);
            }
        }
        ACTIVE.with_borrow_mut(|call| {
            *call = Some(BlockingCall {
                deadline,
                stopped,
                pulses,
                next: next.unwrap_or_else(|| Instant::now() + INTERVAL),
            })
        });
        let _clear = Clear;
        work()
    });
    let receive = async move {
        let mut running = Some(running);
        if let Some(sender) = sender {
            loop {
                tokio::select! {
                    biased;
                    result = &mut job => return result,
                    pulse = ready.recv() => if pulse.is_none() { break; },
                }
                tokio::select! {
                    biased;
                    result = &mut job => return result,
                    sent = sender.push(keepalive_body()) => if sent.is_err() {
                        if cancel_if_request_ends {
                            drop(running.take());
                        }
                        break;
                    },
                }
            }
        }
        let result = job.await;
        drop(running);
        result
    };
    let result = match deadline {
        Some(deadline) => tokio::time::timeout_at(Instant::from_std(deadline), receive)
            .await
            .map_err(|_| Failure::Deadline)?,
        None => receive.await,
    };
    result.map_err(Failure::Join)
}
