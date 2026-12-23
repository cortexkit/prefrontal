//! Bounded queues for supervising blocking Windows anonymous pipes.

use std::{
    io::{self, Read, Write},
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
};

const CHUNK_SIZE: usize = 16 * 1024;
const CHANNEL_CAPACITY: usize = 4;

/// A blocking pipe reader feeding a bounded queue. Drop the reader to stop
/// accepting data; stop the child tree to release a blocked read.
pub struct PipeReader {
    chunks: Receiver<io::Result<Vec<u8>>>,
    done: bool,
}

impl PipeReader {
    pub fn spawn(mut pipe: impl Read + Send + 'static) -> io::Result<Self> {
        let (send, chunks) = mpsc::sync_channel(CHANNEL_CAPACITY);
        thread::Builder::new()
            .name("process-pipe-reader".into())
            .spawn(move || {
                let mut buffer = [0; CHUNK_SIZE];
                loop {
                    match pipe.read(&mut buffer) {
                        Ok(0) => break,
                        Ok(n) if send.send(Ok(buffer[..n].to_vec())).is_ok() => (),
                        Ok(_) => break,
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                        Err(error) => {
                            let _ = send.send(Err(error));
                            break;
                        }
                    }
                }
            })?;
        Ok(Self {
            chunks,
            done: false,
        })
    }

    /// Consume up to one queue's worth of chunks without blocking. Return
    /// whether any bytes arrived. The callback can reject a chunk (for
    /// example, on crossing a stdout cap) to end the drain immediately.
    pub fn drain(&mut self, mut push: impl FnMut(&[u8]) -> io::Result<()>) -> io::Result<bool> {
        let mut progress = false;
        for _ in 0..CHANNEL_CAPACITY {
            match self.chunks.try_recv() {
                Ok(Ok(chunk)) => {
                    push(&chunk)?;
                    progress = true;
                }
                Ok(Err(error)) => {
                    self.done = true;
                    return Err(error);
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    self.done = true;
                    break;
                }
            }
        }
        Ok(progress)
    }

    pub fn is_done(&self) -> bool {
        self.done
    }
}

/// Writes stdin concurrently with output draining, closing stdin after the
/// last write to give the child EOF. No method waits for the writer thread.
pub struct PipeWriter(Receiver<io::Result<()>>);

impl PipeWriter {
    pub fn spawn(mut pipe: impl Write + Send + 'static, input: &[u8]) -> io::Result<Self> {
        let (send, result) = mpsc::sync_channel(1);
        let input = input.to_vec();
        thread::Builder::new()
            .name("process-pipe-writer".into())
            .spawn(move || {
                let result = pipe.write_all(&input);
                drop(pipe);
                let _ = send.send(result);
            })?;
        Ok(Self(result))
    }

    /// Check once for completion. After receiving a result, drop the writer.
    pub fn try_finish(&self) -> io::Result<bool> {
        match self.0.try_recv() {
            Ok(result) => result.map(|()| true),
            Err(TryRecvError::Empty) => Ok(false),
            Err(TryRecvError::Disconnected) => {
                Err(io::Error::other("pipe writer did not report completion"))
            }
        }
    }
}
